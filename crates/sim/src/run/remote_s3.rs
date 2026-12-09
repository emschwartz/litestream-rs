//! The replica on the S3 store ([`crate::remote`]): the run's switch, and the provider faults a
//! history draws for it ([`crate::Op::HttpFault`]).

use super::{Opts, Runner};

/// The refusal a drawn fault must come back as, when it is one.
const fn expected(fault: HttpFault) -> Option<Denied> {
    match fault {
        HttpFault::Denied(_, code) => Some(crate::remote::expected_denial(code)),
        HttpFault::DenyDeletes => Some(Denied::Permission),
        HttpFault::SlowDown(_)
        | HttpFault::TooManyRequests(_)
        | HttpFault::Internal(_)
        | HttpFault::RequestTimeout(_)
        | HttpFault::AfterPublish(_)
        | HttpFault::TruncateBody(_)
        | HttpFault::WrongEtag(_)
        | HttpFault::BodyMismatch(_)
        | HttpFault::ConnectionReset(_)
        | HttpFault::Hang(_)
        | HttpFault::LandsLate(_) => None,
    }
}
use lsr_store_s3::{Fault, Shape};

use lsr_core::{
    CorruptCause, Degraded, DegradedCause, Denied, Event, Fault as EngineFault, Stall, StopCause,
    StoreError, Task, Tick, Waits,
};

use crate::failstop::{Fired, fired};
use crate::generate::{HttpFault, PartsOp};
use crate::oracle::Violation;
use crate::world::TickEnd;

impl Runner {
    /// Puts the replica on S3 when `opts` asks, before the first boot.
    pub(super) fn with_remote_s3(mut self, opts: &Opts) -> Self {
        if opts.remote_s3 {
            self.w.use_s3_remote(opts.remote_parts);
            self.report.reach.bump("remote_s3.runs");
            if opts.remote_parts.is_some() {
                self.report.reach.bump("remote_s3.parts.runs");
            }
        }
        self
    }

    /// A scenario's step on the parts the S3 store has started; a step with nothing to act on
    /// when the run does not send in parts, or when no part is started at the index.
    pub(super) fn parts(&mut self, op: PartsOp) -> Result<(), Violation> {
        let landing = self.w.remote_s3.as_ref().and_then(|s3| s3.landing());
        let done = landing.is_some_and(|landing| match op {
            PartsOp::ByHand => {
                landing.by_hand(true);
                true
            }
            PartsOp::BySeed => {
                landing.by_hand(false);
                true
            }
            PartsOp::Land(at) => landing.land(usize::from(at)),
        });
        self.scenario_bool("Parts", done)
    }

    /// The S3 bucket's own account of its multipart uploads, which no object listing shows:
    /// no part arrived for an upload that was already completed or aborted (S3 may keep such
    /// a part, and bill for it, with nothing left that names it; one sent before the end that only
    /// arrived after it is excused), and a sweep of abandoned
    /// uploads that succeeded left none open.
    ///
    /// # Errors
    /// [`Violation::PartAfterTheEnd`] or [`Violation::UploadsLeftBySweep`].
    pub(super) fn judge_parts(&mut self) -> Result<(), Violation> {
        let Some(wire) = self.w.remote_raw.wire() else {
            return Ok(());
        };
        let sent = wire.inner().parts_after_the_end();
        if let parts @ 1.. = sent.saturating_sub(self.late_parts) {
            return Err(Violation::PartAfterTheEnd { parts });
        }
        match self.w.remote_s3.as_ref().map_or(0, |s3| s3.left_by_sweep()) {
            0 => Ok(()),
            open => Err(Violation::UploadsLeftBySweep { open }),
        }
    }

    pub(super) fn tally_parts(&mut self) {
        let Some(counts) = self
            .w
            .remote_s3
            .as_ref()
            .and_then(|s3| s3.landing())
            .map(crate::remote::Landing::counts)
        else {
            return;
        };
        let reach = &mut self.report.reach;
        for (key, count) in [
            ("parts.landed", counts.landed),
            ("parts.landed.out_of_order", counts.out_of_order),
            ("parts.landed.faulted", counts.faulted),
            ("parts.left_started", counts.left_started),
            ("parts.full", counts.full),
            ("parts.at_exit.landed", counts.landed_at_exit),
            ("parts.at_exit.lost", counts.lost_at_exit),
        ] {
            reach.add(key, count);
        }
        let open = self
            .w
            .remote_raw
            .wire()
            .map_or(0, |wire| wire.inner().open_uploads());
        reach.add(
            "parts.uploads_open_at_the_end",
            u64::try_from(open).unwrap_or(u64::MAX),
        );
    }

    /// Pushes `fault` onto the S3 store's fault layer; a step with nothing to act on on
    /// `MemStore`.
    pub(super) fn http_fault(&mut self, fault: HttpFault) -> Result<(), Violation> {
        let pushed = match self.w.remote_raw.wire() {
            Some(wire) => {
                match crate::remote::provider_fault(fault) {
                    Some(provider) => wire.push(provider),
                    None => self.w.remote_raw.deny_deletes(),
                }
                if let Some(why) = expected(fault) {
                    self.expect(StopCause::StoreDenied(why));
                }
                true
            }
            None => false,
        };
        self.scenario_bool("HttpFault", pushed)
    }

    /// The provider faults a listing, a HEAD or a GET has met so far: each cut a read short,
    /// as an object-level read fault does.
    pub(super) fn http_read_faults(&self) -> u32 {
        let fired = self
            .w
            .remote_raw
            .wire()
            .map_or_else(Vec::new, |wire| wire.fired());
        let reads = fired
            .iter()
            .filter(|fault| matches!(fault.on(), Shape::List | Shape::Head | Shape::Get))
            .count();
        u32::try_from(reads).unwrap_or(u32::MAX)
    }

    /// The failed requests of the sync and the upload task the fault layers logged so far, as
    /// `(sync, upload)`, each told by the key it was for: a level-0 key is a commit's way to the
    /// replica, any other (a compaction's or a snapshot's output, a scratch snapshot) is
    /// maintenance's. The sync task's are its staging writes of level-0 files and the WAL reads
    /// SQLite failed; the upload task's are its reads of staged level-0 files and its puts of
    /// level-0 files to the replica, by the object store's faults and the wire's. A wait a task
    /// announces is kept only past one of its own (`docs/decisions/D461.md`).
    pub(super) fn task_faults(&self) -> (u64, u64) {
        use crate::generate::Target;
        use lsr_core::StoreOp;
        let failed = (self.w.staging_faults.failed().into_iter())
            .map(|(op, key)| (Target::Staging, op, key))
            .chain(
                (self.w.remote_faults.failed().into_iter())
                    .map(|(op, key)| (Target::Remote, op, key)),
            );
        // A put or multipart request the wire failed is the store's upload of the key it named.
        let wire = self.w.remote_raw.wire().map_or_else(Vec::new, |wire| {
            (wire.fired().iter().zip(wire.fired_paths()))
                .filter(|(fault, _)| {
                    matches!(
                        fault.on(),
                        Shape::Put | Shape::CreateMultipart | Shape::UploadPart | Shape::Complete
                    )
                })
                .map(|(_, path)| {
                    (
                        Target::Remote,
                        StoreOp::Upload,
                        crate::remote::key_of_path(&path),
                    )
                })
                .collect()
        });
        let taken = self.w.sqlite.taken_injections().len();
        let (mut sync, mut upload) = (u64::try_from(taken).unwrap_or(u64::MAX), 0_u64);
        for (store, op, key) in failed.chain(wire) {
            match super::task_of_failure(store, op, key) {
                Some(Task::Sync) => sync = sync.saturating_add(1),
                Some(Task::Upload) => upload = upload.saturating_add(1),
                Some(Task::Checkpoint | Task::Prune | Task::Maintenance) | None => {}
            }
        }
        (sync, upload)
    }

    /// The replica's fault fires for the fail-stop judge (`crate::failstop::fired`): the
    /// object-level layer's, and the provider faults the S3 store's requests met. A provider
    /// fault is doubtful when the bucket took the write before the answer went wrong, and a
    /// refusal when it denied the request (or a policy refused a key inside a delete).
    pub(super) fn remote_fired(&self) -> Fired {
        let object = fired(&self.w.remote_faults);
        let provider = self
            .w
            .remote_raw
            .wire()
            .map_or_else(Vec::new, |wire| wire.fired());
        let refused_deletes = self.w.remote_raw.refused_deletes();
        let object = Fired {
            all: object.all.saturating_add(refused_deletes),
            refused: object.refused.saturating_add(refused_deletes),
            doubtful: object.doubtful,
        };
        provider.iter().fold(object, |was, fault| {
            let refused = crate::remote::denial_of(fault).is_some();
            let doubtful = matches!(
                fault,
                Fault::AfterPublish { .. } | Fault::TruncateBody { on: Shape::Put, .. }
            );
            Fired {
                all: was.all.saturating_add(1),
                refused: was.refused.saturating_add(u64::from(refused)),
                doubtful: was.doubtful.saturating_add(u64::from(doubtful)),
            }
        })
    }

    /// Where the refusal judge starts counting, taken just before a tick so that a refusal met
    /// by the simulator's own reads between ticks is not charged to the engine.
    pub(super) fn denials_baseline(&mut self) {
        self.degraded_before = Task::ALL
            .iter()
            .filter_map(|task| self.actor.degraded(*task).map(|degraded| (*task, degraded)))
            .collect();
        self.denials_unbooted = !self.actor.booted();
        if let Some(wire) = self.w.remote_raw.wire() {
            let (fired_now, refused, others) = self.denial_counts(wire);
            self.denials_seen = (fired_now.len(), refused, others);
            self.requests_seen = wire.request_count();
        }
        self.create_only_seen = self.w.remote_recorder.counts().create_only_refused;
        self.fault_hits_seen = [self.w.remote_faults.hits(), self.w.staging_faults.hits()];
    }

    fn denial_counts(&self, wire: &crate::remote::Wire) -> (Vec<Fault>, u64, u64) {
        let others = crate::failstop::fired(&self.w.remote_faults)
            .all
            .saturating_add(crate::failstop::fired(&self.w.staging_faults).all);
        (wire.fired(), self.w.remote_raw.refused_deletes(), others)
    }

    /// A refusal the S3 replica answered in the tick must come back as the engine's report of
    /// it: a task degraded with it, or a stop for it (the engine takes any store refusal as
    /// persistent); of several in one tick, at least one. A refusal reported as another, or as a
    /// fault to retry, tells the operator to fix the wrong thing.
    ///
    /// # Errors
    /// [`Violation::DenialMisreported`].
    pub(super) fn judge_denials(&mut self, ended: &TickEnd<Tick>) -> Result<(), Violation> {
        self.judge_carried_denial(ended)?;
        let Some(owed) = self.owed_denials() else {
            return Ok(());
        };
        if owed.sweep > 0 {
            // The one exemption, as narrow as docs/decisions/D206.md: a permission refusal of
            // the boot's sweep of open uploads is skipped, so the engine reports no refusal for
            // it, but it must have noted the skip, which it reports once per process.
            self.report.reach.bump("http_fault.sweep_denied");
            if owed.sweep > 1 || !self.actor.scratch_sweep_denied() {
                return Err(Violation::SweepDenialMishandled {
                    refusals: owed.sweep,
                    noted: self.actor.scratch_sweep_denied(),
                });
            }
        }
        let Some(first) = owed.first else {
            return Ok(());
        };
        if owed.masked || matches!(ended, TickEnd::Crashed { .. }) {
            self.report.reach.bump("http_fault.denial_masked");
            return Ok(());
        }
        let mut reported: Vec<DegradedCause> = Task::ALL
            .iter()
            .filter_map(|task| self.actor.degraded(*task).map(|degraded| degraded.cause))
            .collect();
        if let TickEnd::Done(Tick::Stopped(cause)) = ended {
            reported.extend(DegradedCause::of(*cause));
        }
        // A task standing degraded on the WAL or the database says nothing of a request the
        // store refused in this tick: a read-ahead HEAD (maintenance's created-at reads) the
        // engine drops by design is not a failure the engine owed a report of.
        //
        // A degradation that stood unchanged since before the tick (the same cause, the same
        // count of failures) is no failure of this tick's requests: a later tick that only reads
        // ahead must still be allowed to drop its refused HEAD while an earlier, unrelated
        // refusal keeps a task degraded.
        let failed = fresh_causes(&self.degraded_before, |task| self.actor.degraded(task))
            .into_iter()
            .any(|cause| !says_nothing_of_requests(cause))
            || matches!(
                ended,
                TickEnd::Done(Tick::Ran {
                    event: Event::Retrying { .. },
                    ..
                })
            )
            || matches!(
                ended,
                TickEnd::Done(Tick::Ran {
                    event: Event::Degraded { cause, .. },
                    ..
                }) if !says_nothing_of_requests(*cause)
            );
        if owed.may_drop && !failed {
            self.report.reach.bump("http_fault.denial_read_ahead");
            return Ok(());
        }
        // A part's request is sent while the upload goes on: its refusal reaches the engine when
        // the upload is next polled, which this tick has not done when it ended with the upload
        // still sending or in another task's step. The refusal stays owed.
        if owed.parts_only
            && !failed
            && let TickEnd::Done(Tick::Ran { event, .. }) = ended
            && polls_no_send(event, owed.part_paths.iter().all(|path| level_zero(path)))
        {
            self.report
                .reach
                .bump(if matches!(event, Event::Sending { .. }) {
                    "http_fault.denial_in_flight"
                } else {
                    "http_fault.denial_in_flight.other_step"
                });
            self.denial_in_flight.extend(owed.kinds.iter().copied());
            return Ok(());
        }
        // The engine ends a send in flight whenever the file it plans next is another (`take_for`
        // in `upload.rs`), so a tick that publishes a file while a part of another upload was
        // refused has no refusal to report: the refused upload was over before its answer
        // mattered, and the next upload of that size meets the refusal afresh. What the judge
        // saw is that every part request of the tick belonged to another file than the one
        // published.
        if owed.parts_only
            && !failed
            && let TickEnd::Done(Tick::Ran {
                event: Event::Uploaded(lsr_core::Did::Put(info)),
                ..
            }) = ended
            && !owed.part_paths.is_empty()
            && owed
                .part_paths
                .iter()
                .all(|path| !path.ends_with(&info.key.to_string()))
        {
            self.report.reach.bump("http_fault.denial_ended_upload");
            return Ok(());
        }
        // A stop that ends the tick while the part was in flight is the report: the engine took
        // the stop before it polled the upload, and the next upload meets the refusal afresh.
        if owed.parts_only && stops_for_an_operator(ended) {
            self.report.reach.bump("http_fault.denial_overtaken");
            return Ok(());
        }
        // Requests sent as one batch can meet several refusals; the engine reports the first.
        if owed
            .kinds
            .iter()
            .any(|why| reported.contains(&DegradedCause::StoreDenied(*why)))
        {
            self.report.reach.bump("http_fault.denial_reported");
            return Ok(());
        }
        Err(Violation::DenialMisreported {
            expected: first,
            got: format!("{reported:?}"),
        })
    }

    /// A part's refusal carried from an earlier tick ends when the engine reports it, when a stop
    /// or a crash overtakes it (the stop is the report, and the next upload meets the refusal
    /// afresh), and is wrong when the engine publishes a file instead: the refused part belongs
    /// to the upload that file would have completed.
    ///
    /// # Errors
    /// [`Violation::DenialMisreported`].
    fn judge_carried_denial(&mut self, ended: &TickEnd<Tick>) -> Result<(), Violation> {
        let Some(&carried) = self.denial_in_flight.first() else {
            return Ok(());
        };
        // Refusals carried from several ticks: the engine reports one, as it does for a batch.
        let reported = Task::ALL.iter().any(|task| {
            self.actor.degraded(*task).is_some_and(|degraded| {
                self.denial_in_flight
                    .iter()
                    .any(|why| degraded.cause == DegradedCause::StoreDenied(*why))
            })
        });
        let others = self.other_failures();
        let polled = upload_failure(ended).is_some();
        match carried_end(ended, reported, &others) {
            CarriedEnd::Owed => return Ok(()),
            CarriedEnd::Settled(counter) => {
                if polled {
                    self.report.reach.bump("http_fault.denial_carried.judged");
                }
                self.report.reach.bump(counter);
            }
            CarriedEnd::Excused => self.report.reach.bump("http_fault.denial_carried.excused"),
            CarriedEnd::Wrong(got) => {
                if polled {
                    self.report.reach.bump("http_fault.denial_carried.judged");
                }
                return Err(Violation::DenialMisreported {
                    expected: carried,
                    got,
                });
            }
        }
        self.denial_in_flight.clear();
        Ok(())
    }

    /// The failures the tick met besides the refusals carried into it, as what each could make
    /// the upload step report instead (`OtherFailures`): the provider faults that fired, deletes
    /// a policy refused, the object-level faults on the replica and on staging, and create-only
    /// commits the bucket refused.
    fn other_failures(&self) -> OtherFailures {
        let mut others = OtherFailures {
            create_only: self.w.remote_recorder.counts().create_only_refused
                > self.create_only_seen,
            ..OtherFailures::default()
        };
        if let Some(wire) = self.w.remote_raw.wire() {
            for fault in wire.fired().get(self.denials_seen.0..).unwrap_or_default() {
                match crate::remote::denial_of(fault) {
                    Some(why) => others.persistent.push(DegradedCause::StoreDenied(why)),
                    // Every other provider fault the simulator draws is a throttle, a server
                    // error, a timeout, a reset, a cut body, a wrong ETag or a body the store
                    // refused against its checksum: each a retry (UP-5, UP-8).
                    None => others.transient = true,
                }
            }
        }
        if self.w.remote_raw.refused_deletes() > self.denials_seen.1 {
            others
                .persistent
                .push(DegradedCause::StoreDenied(Denied::Permission));
        }
        let [remote_seen, staging_seen] = &self.fault_hits_seen;
        for shape in new_hits(remote_seen, &self.w.remote_faults.hits()) {
            others.add_remote(&shape);
        }
        // Every staging failure is a retry: the engine reads any error of the staging store as
        // a local one (`LocalIo`, `LocalDiskFull`, `StagedLost`, `LocalFsyncFailed`).
        if new_hits(staging_seen, &self.w.staging_faults.hits())
            .next()
            .is_some()
        {
            others.transient = true;
        }
        others
    }

    /// At the end of a history, after every fault healed and the engine drained, no refusal may
    /// still be carried: an engine that dropped it without a report, a stop or a publish over
    /// it would otherwise pass for ever (the judge waits for one of those three).
    ///
    /// # Errors
    /// [`Violation::DenialMisreported`].
    pub(super) fn denial_unresolved(&self) -> Result<(), Violation> {
        match self.denial_in_flight.first() {
            Some(&expected) => Err(Violation::DenialMisreported {
                expected,
                got: "nothing: a refused part was never reported, overtaken or published over"
                    .to_owned(),
            }),
            None => Ok(()),
        }
    }

    /// The refusals met since [`Self::denials_baseline`], and moves the baseline past them.
    fn owed_denials(&mut self) -> Option<Owed> {
        let wire = self.w.remote_raw.wire()?;
        let (fired_now, refused, others) = self.denial_counts(wire);
        let new = fired_now.get(self.denials_seen.0..).unwrap_or_default();
        let deletes_refused = refused > self.denials_seen.1;
        // The start-up sweep of open uploads is the only sender of ListMultipartUploads, and of
        // the aborts in the boot's phase: a permission refusal of either is D206's skip. Any
        // other refusal, of another operation, in another phase or of another kind, is owed.
        let sweeping = self.denials_unbooted;
        let sweep = |fault: &Fault| {
            sweeping
                && matches!(
                    fault,
                    Fault::Status {
                        on: Shape::ListUploads | Shape::Abort,
                        ..
                    }
                )
                && crate::remote::denial_of(fault) == Some(Denied::Permission)
        };
        let swept = new.iter().filter(|fault| sweep(fault)).count();
        let denials: Vec<&Fault> = new
            .iter()
            .filter(|fault| !sweep(fault) && crate::remote::denial_of(fault).is_some())
            .collect();
        let mut kinds: Vec<Denied> = denials
            .iter()
            .filter_map(|fault| crate::remote::denial_of(fault))
            .collect();
        if deletes_refused {
            kinds.push(Denied::Permission);
        }
        // A HEAD may be a created-at time read ahead, whose failure is dropped by design (see
        // `lsr_core::created_at`): it may go unreported, never misreported.
        let may_drop = !deletes_refused
            && denials.iter().all(|fault| {
                matches!(
                    fault,
                    Fault::Status {
                        on: Shape::Head,
                        ..
                    }
                )
            });
        // Another fault met in the same tick may be the one the engine reports: it reports the
        // first failure a step meets, and which request fails first is not the judge's to pin.
        let masked =
            others > self.denials_seen.2 || new.len() > denials.len().saturating_add(swept);
        self.denials_seen = (fired_now.len(), refused, others);
        if kinds.is_empty() && swept == 0 {
            return None;
        }
        let part_paths: Vec<String> = wire
            .requests_from(self.requests_seen)
            .iter()
            .filter(|request| request.shape == Some(Shape::UploadPart))
            .map(|request| request.path.clone())
            .collect();
        let parts_only = !denials.is_empty()
            && denials.iter().all(|fault| {
                matches!(
                    fault,
                    Fault::Status {
                        on: Shape::UploadPart,
                        ..
                    }
                )
            });
        Some(Owed {
            first: kinds.first().copied(),
            parts_only,
            part_paths,
            sweep: swept,
            kinds,
            may_drop,
            masked,
        })
    }

    pub(super) fn http_faults_pending(&self) -> usize {
        self.w.remote_raw.wire().map_or(0, |wire| wire.pending())
    }
}

/// The causes tasks stand degraded with now that were not already standing, unchanged, when the
/// tick began: a task that failed again (another cause, another failure count) or began failing
/// in the tick counts, one that kept the state it had does not.
fn fresh_causes(
    before: &[(Task, Degraded)],
    now: impl Fn(Task) -> Option<Degraded>,
) -> Vec<DegradedCause> {
    Task::ALL
        .iter()
        .filter_map(|task| {
            let degraded = now(*task)?;
            let stood = before
                .iter()
                .any(|(was, state)| was == task && *state == degraded);
            (!stood).then_some(degraded.cause)
        })
        .collect()
}

/// Whether a degraded cause cannot come from a refused request, so that a task standing on it is
/// no failure of one: the local WAL or database, and a store with no conditional writes (a 501 on
/// a create-only write, which stands for the rest of the process whatever else the store later
/// refuses), and staging held at the cap on pending files.
const fn says_nothing_of_requests(cause: DegradedCause) -> bool {
    match cause {
        DegradedCause::WalCorrupt
        | DegradedCause::WalTruncated
        | DegradedCause::WalUnlinked
        | DegradedCause::WalSyncFailed
        | DegradedCause::PageSizeChanged { .. }
        | DegradedCause::DatabasePageMismatch { .. }
        | DegradedCause::ConditionalWritesUnsupported
        // The count of pending staged files, whatever kept them from going up.
        | DegradedCause::PendingCapReached
        // What a listing shows of the history, whatever removed the file.
        | DegradedCause::ReplicaHole => true,
        DegradedCause::StoreDenied(_)
        | DegradedCause::StoreRefused
        | DegradedCause::RemoteCorrupt
        | DegradedCause::RootRefused(_)
        | DegradedCause::OtherWriter
        | DegradedCause::RemoteRegressed
        | DegradedCause::Bug
        | DegradedCause::Stalled(_) => false,
    }
}

/// Whether a tick that ended on `event` left unpolled the upload a refused part belongs to, so
/// that the refusal has not yet reached the engine (docs/decisions/D340.md,
/// docs/decisions/D457.md): the send is still going, or the tick's step was a sync, a checkpoint
/// or a prune, which poll no upload, or maintenance while every part request of the tick was a
/// level-0 file's (`level_zero_parts`), which only the upload step polls. A maintenance step
/// polls its own job's parts, and the upload step its own: those ticks are judged in the tick.
const fn polls_no_send(event: &Event, level_zero_parts: bool) -> bool {
    match event {
        Event::Sending { .. }
        | Event::Synced { .. }
        | Event::Checkpointed { .. }
        | Event::CheckpointDeferred { .. }
        | Event::CheckpointHeldBack { .. }
        | Event::WritesHeld { .. } => true,
        Event::Maintained { .. } => level_zero_parts,
        Event::Degraded { task, .. } => match task {
            Task::Sync | Task::Checkpoint | Task::Prune => true,
            Task::Maintenance => level_zero_parts,
            Task::Upload => false,
        },
        Event::Booted { .. }
        | Event::CounterUncompared { .. }
        | Event::Uploaded(_)
        | Event::Idle
        | Event::Retrying { .. }
        | Event::Resnapshot(_)
        | Event::Clamped(_)
        | Event::TakeoverWanted(_)
        | Event::CheckingIdentity { .. }
        | Event::StagingShort { .. }
        | Event::Replaced { .. }
        | Event::CorruptInput { .. } => false,
    }
}

/// Whether a request path names a level-0 file (`<db>/0000/<range>.ltx`): the upload task's,
/// never a maintenance job's output.
fn level_zero(path: &str) -> bool {
    path.rsplit('/').nth(1) == Some("0000")
}

/// What a tick did to the part refusals carried into it ([`Runner::judge_carried_denial`],
/// docs/decisions/D340.md, docs/decisions/D457.md).
#[derive(Debug, PartialEq, Eq)]
enum CarriedEnd {
    /// Nothing answered them: they stay owed.
    Owed,
    /// The engine reported one of them, or a crash or a stop overtook them; the counter says
    /// which.
    Settled(&'static str),
    /// The upload step failed with an answer another failure of the tick explains. The step
    /// reports the first failure it meets and ends the send, which drops the refused part's
    /// answer with it: nothing is owed any more, and a later send of the file meets a lasting
    /// refusal afresh.
    Excused,
    /// The engine answered them wrongly: what it did instead.
    Wrong(String),
}

/// The upload step's failure a tick ended on: the upload task degraded, or retrying.
#[derive(Debug, PartialEq, Eq)]
enum UploadFailure {
    /// Degraded with this cause.
    Degraded(DegradedCause),
    /// Retrying after this fault.
    Retry(EngineFault),
}

impl std::fmt::Display for UploadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Degraded(cause) => write!(f, "{cause:?}"),
            Self::Retry(fault) => write!(f, "a retry of {fault:?}"),
        }
    }
}

fn upload_failure(ended: &TickEnd<Tick>) -> Option<UploadFailure> {
    match ended {
        TickEnd::Done(Tick::Ran {
            event:
                Event::Degraded {
                    task: Task::Upload,
                    cause,
                    ..
                },
            ..
        }) => Some(UploadFailure::Degraded(*cause)),
        TickEnd::Done(Tick::Ran {
            event:
                Event::Retrying {
                    waits: Waits::Task(Task::Upload) | Waits::AtOnce(Task::Upload),
                    fault,
                    ..
                },
            ..
        }) => Some(UploadFailure::Retry(*fault)),
        TickEnd::Done(_) | TickEnd::Crashed { .. } => None,
    }
}

/// What the failures a tick met besides the carried refusals could make the upload step report
/// in their place (docs/decisions/D457.md). The step reports the first failure it meets, so an
/// answer one of them explains excuses the poll; any other answer is a misreport.
#[derive(Debug, Default, PartialEq, Eq)]
struct OtherFailures {
    /// A fault the engine answers with a retry: a throttle, a server error, a timeout or a reset,
    /// a body refused against its checksum (UP-8), a commit taken at another size, a staging
    /// failure.
    transient: bool,
    /// The bucket refused a create-only commit (UP-18).
    create_only: bool,
    /// The persistent causes faults in the tick name: a new refusal (UP-4), a refused or
    /// corrupt object.
    persistent: Vec<DegradedCause>,
}

impl OtherFailures {
    /// An object-level fault of the replica's store.
    fn add_remote(&mut self, shape: &crate::store::FaultShape) {
        use crate::store::FaultShape;
        match shape {
            FaultShape::Error(err)
            | FaultShape::ErrorAfterPublish(err)
            | FaultShape::Rate { err, .. } => self.add_store_error(err),
            FaultShape::SizeMismatch
            | FaultShape::ChecksumMismatch
            | FaultShape::CorruptPublish
            | FaultShape::Hang
            | FaultShape::HangAfterPublish
            | FaultShape::HangEvery
            | FaultShape::Scratch(_) => self.transient = true,
            // A flipped read is retried, or found as a rotten object.
            FaultShape::FlipByteOnRead { .. } => {
                self.transient = true;
                self.persistent.push(DegradedCause::RemoteCorrupt);
            }
        }
    }

    /// A store error, as the response table names it (docs/BEHAVIOR.md: UP-4 for a refusal of
    /// access, UP-5 and UP-8 for retries, UP-18 for create-only writes, UP-21 for a refused
    /// object).
    fn add_store_error(&mut self, err: &StoreError) {
        match err {
            StoreError::Transient { .. }
            | StoreError::Throttled { .. }
            | StoreError::NotFound { .. }
            | StoreError::AlreadyExists { .. }
            | StoreError::ScratchExhausted { .. } => self.transient = true,
            StoreError::Denied { why, .. } => {
                self.persistent.push(DegradedCause::StoreDenied(*why));
            }
            StoreError::Refused { .. } | StoreError::ObjectTooLarge { .. } => {
                self.persistent.push(DegradedCause::StoreRefused);
            }
            StoreError::CreateOnlyUnsupported { .. } => self.create_only = true,
            StoreError::Corrupt { cause, .. } => match cause {
                CorruptCause::CommitSizeMismatch { .. }
                | CorruptCause::ChecksumMismatch { .. }
                | CorruptCause::PartCountMismatch { .. } => self.transient = true,
                CorruptCause::NotARegularFile
                | CorruptCause::TimestampOutOfRange
                | CorruptCause::BadCreatedAt => self.persistent.push(DegradedCause::RemoteCorrupt),
            },
            StoreError::RootRefused { why } => {
                self.persistent.push(DegradedCause::RootRefused(*why));
            }
        }
    }

    /// Whether one of these failures explains `failure`: a retry of a transient fault, or a
    /// stall that retries reached, for a transient; the unsupported-write cause, for a refused
    /// create-only commit; the persistent cause a fault names. Exhaustive, so a new cause or
    /// fault is placed here before it builds.
    fn excuse(&self, failure: &UploadFailure) -> bool {
        match failure {
            UploadFailure::Retry(fault) => match fault {
                EngineFault::StoreTransient
                | EngineFault::StoreThrottled { .. }
                | EngineFault::RemoteObjectMissing
                | EngineFault::UploadAmbiguous
                | EngineFault::UploadChecksumMismatch
                | EngineFault::StagedLost
                | EngineFault::LocalDiskFull
                | EngineFault::LocalIo
                | EngineFault::LocalFsyncFailed => self.transient,
                EngineFault::CreateOnlyUnsupported => self.create_only,
                EngineFault::StoreDenied(_)
                | EngineFault::StoreRefused
                | EngineFault::RemoteCorrupt
                | EngineFault::RootRefused(_)
                | EngineFault::RemoteAheadOfLocal
                | EngineFault::BridgeIdTaken
                | EngineFault::OwnFileReplaced
                | EngineFault::RemoteRegressed
                | EngineFault::WalSyncFailed
                | EngineFault::SqliteBusy
                | EngineFault::ReadersHeld
                | EngineFault::WritesHeld
                | EngineFault::WalMoved
                | EngineFault::WalIndexInconsistent
                | EngineFault::WalChangedUnderRead
                | EngineFault::NothingToSnapshot
                | EngineFault::ReadTxLost
                | EngineFault::PageSizeChanged { .. }
                | EngineFault::WalCorruptBelowCommitted
                | EngineFault::WalTruncatedBelowCommitted
                | EngineFault::WalUnlinked
                | EngineFault::DatabasePageMismatch { .. }
                | EngineFault::ShutdownDeadline
                | EngineFault::Bug(_) => false,
            },
            UploadFailure::Degraded(cause) => match cause {
                DegradedCause::ConditionalWritesUnsupported => self.create_only,
                DegradedCause::Stalled(stall) => {
                    self.transient
                        && match stall {
                            Stall::StoreTransient
                            | Stall::StoreThrottled
                            | Stall::RemoteObjectMissing
                            | Stall::UploadAmbiguous
                            | Stall::UploadChecksumMismatch
                            | Stall::StagedLost
                            | Stall::LocalDiskFull
                            | Stall::LocalIo
                            | Stall::LocalFsyncFailed => true,
                            Stall::SqliteBusy
                            | Stall::ReadersHeld
                            | Stall::WalMoved
                            | Stall::WalIndexInconsistent
                            | Stall::WalChangedUnderRead
                            | Stall::NothingToSnapshot
                            | Stall::ReadTxLost => false,
                        }
                }
                DegradedCause::StoreDenied(_)
                | DegradedCause::StoreRefused
                | DegradedCause::RemoteCorrupt
                | DegradedCause::RootRefused(_) => self.persistent.contains(cause),
                DegradedCause::OtherWriter
                | DegradedCause::RemoteRegressed
                | DegradedCause::WalCorrupt
                | DegradedCause::WalTruncated
                | DegradedCause::WalUnlinked
                | DegradedCause::WalSyncFailed
                | DegradedCause::PageSizeChanged { .. }
                | DegradedCause::DatabasePageMismatch { .. }
                | DegradedCause::PendingCapReached
                | DegradedCause::ReplicaHole
                | DegradedCause::Bug => false,
            },
        }
    }
}

/// The shapes of the object-level faults whose hits grew from `seen` to `now`, once per
/// shape (two scheduled entries of one shape are summed).
fn new_hits<'a>(
    seen: &'a [(lsr_core::StoreOp, crate::store::FaultShape, u32)],
    now: &'a [(lsr_core::StoreOp, crate::store::FaultShape, u32)],
) -> impl Iterator<Item = crate::store::FaultShape> + 'a {
    let total = |list: &[(lsr_core::StoreOp, crate::store::FaultShape, u32)],
                 op: lsr_core::StoreOp,
                 shape: &crate::store::FaultShape| {
        list.iter()
            .filter(|(at, held, _)| *at == op && held == shape)
            .map(|(_, _, hits)| u64::from(*hits))
            .sum::<u64>()
    };
    now.iter()
        .filter(move |(op, shape, _)| total(now, *op, shape) > total(seen, *op, shape))
        .map(|(_, shape, _)| shape.clone())
}

/// The verdict on refusals carried into a tick that ended `ended`: `reported` when a task
/// stands degraded with one of them, `others` the other failures the tick met. An upload step
/// that failed with an answer none of them explains answered the refusal wrongly (UP-4: a
/// refusal is reported as the access it names).
fn carried_end(ended: &TickEnd<Tick>, reported: bool, others: &OtherFailures) -> CarriedEnd {
    if reported {
        return CarriedEnd::Settled("http_fault.denial_reported_later");
    }
    if let Some(failure) = upload_failure(ended) {
        return if others.excuse(&failure) {
            CarriedEnd::Excused
        } else {
            CarriedEnd::Wrong(format!("{failure} at the upload's next poll"))
        };
    }
    match ended {
        TickEnd::Crashed { .. } => CarriedEnd::Settled("http_fault.denial_overtaken"),
        _ if stops_for_an_operator(ended) => CarriedEnd::Settled("http_fault.denial_overtaken"),
        TickEnd::Done(Tick::Ran {
            event: Event::Uploaded(lsr_core::Did::Put(_)),
            ..
        }) => CarriedEnd::Wrong("a file published over the refused part".to_owned()),
        TickEnd::Done(_) => CarriedEnd::Owed,
    }
}

/// Whether a tick ended in a stop that tells an operator what to fix: the stop is itself the
/// report that overtakes a refusal still in flight. The shutdown deadline and a bug tell an
/// operator nothing of a refused part, and a finished drain is no stop at all.
fn stops_for_an_operator(ended: &TickEnd<Tick>) -> bool {
    matches!(
        ended,
        TickEnd::Done(Tick::Stopped(cause))
            if !matches!(cause, lsr_core::StopCause::Shutdown | lsr_core::StopCause::Bug)
    )
}

/// The refusals one tick met, as [`Runner::judge_denials`] weighs them.
struct Owed {
    first: Option<Denied>,
    /// Permission refusals of the boot's sweep of open uploads.
    sweep: usize,
    kinds: Vec<Denied>,
    may_drop: bool,
    masked: bool,
    /// Every refusal was of a part request, whose answer the engine meets at its next poll.
    parts_only: bool,
    /// The paths of the part requests the tick sent: which uploads they belonged to.
    part_paths: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload_degraded(cause: DegradedCause) -> TickEnd<Tick> {
        let at = lsr_ltx::Timestamp::from_unix_millis(1_700_000_057_000);
        TickEnd::Done(Tick::Ran {
            event: Event::Degraded {
                task: Task::Upload,
                cause,
                since: at,
                until: at,
            },
            next: lsr_core::Next::Now,
        })
    }

    fn upload_retry(fault: lsr_core::Fault) -> TickEnd<Tick> {
        TickEnd::Done(Tick::Ran {
            event: Event::Retrying {
                waits: Waits::Task(Task::Upload),
                fault,
                until: lsr_ltx::Timestamp::from_unix_millis(1_700_000_057_000),
            },
            next: lsr_core::Next::Now,
        })
    }

    /// The checker can fail: a refusal carried into a tick whose upload step reports another
    /// cause is a misreport unless another failure of the tick explains that cause; an excused
    /// answer is no longer owed; the engine's own report settles it.
    #[test]
    fn a_carried_refusal_answered_with_another_cause_at_the_poll_fails() {
        let none = OtherFailures::default();
        let transient = OtherFailures {
            transient: true,
            ..OtherFailures::default()
        };
        let create_only = OtherFailures {
            create_only: true,
            ..OtherFailures::default()
        };
        let refused_object = OtherFailures {
            persistent: vec![DegradedCause::StoreRefused],
            ..OtherFailures::default()
        };
        let refused = upload_degraded(DegradedCause::StoreRefused);
        let wrong = || CarriedEnd::Wrong("StoreRefused at the upload's next poll".to_owned());
        assert_eq!(carried_end(&refused, false, &none), wrong());
        // A transient fault in the tick explains no persistent cause.
        assert_eq!(carried_end(&refused, false, &transient), wrong());
        assert_eq!(carried_end(&refused, false, &create_only), wrong());
        // A refused object in the tick explains the refused-object cause.
        assert_eq!(
            carried_end(&refused, false, &refused_object),
            CarriedEnd::Excused
        );
        let retry = upload_retry(lsr_core::Fault::StoreTransient);
        assert_eq!(carried_end(&retry, false, &transient), CarriedEnd::Excused);
        assert!(matches!(
            carried_end(&retry, false, &create_only),
            CarriedEnd::Wrong(_)
        ));
        let stalled = upload_degraded(DegradedCause::Stalled(lsr_core::Stall::StoreThrottled));
        assert_eq!(
            carried_end(&stalled, false, &transient),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&stalled, false, &none),
            CarriedEnd::Wrong(_)
        ));
        let unsupported = upload_degraded(DegradedCause::ConditionalWritesUnsupported);
        assert_eq!(
            carried_end(&unsupported, false, &create_only),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&unsupported, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        let unsupported_retry = upload_retry(lsr_core::Fault::CreateOnlyUnsupported);
        assert_eq!(
            carried_end(&unsupported_retry, false, &create_only),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&unsupported_retry, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        // A new refusal in the tick explains the access it names, and only that one.
        let new_refusal = OtherFailures {
            persistent: vec![DegradedCause::StoreDenied(Denied::Credentials)],
            ..OtherFailures::default()
        };
        let credentials = upload_degraded(DegradedCause::StoreDenied(Denied::Credentials));
        assert_eq!(
            carried_end(&credentials, false, &new_refusal),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&credentials, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        let right = upload_degraded(DegradedCause::StoreDenied(Denied::Permission));
        assert_eq!(
            carried_end(&right, true, &none),
            CarriedEnd::Settled("http_fault.denial_reported_later")
        );
        let idle = TickEnd::Done(Tick::Ran {
            event: Event::Idle,
            next: lsr_core::Next::Now,
        });
        assert_eq!(carried_end(&idle, false, &transient), CarriedEnd::Owed);
    }

    /// A store without conditional writes stands degraded for the whole process; a refused
    /// read-ahead HEAD in a later tick must not be judged against that standing cause.
    #[test]
    fn a_standing_unsupported_create_only_is_no_failure_of_a_refused_request() {
        assert!(says_nothing_of_requests(
            DegradedCause::ConditionalWritesUnsupported
        ));
        assert!(!says_nothing_of_requests(DegradedCause::StoreDenied(
            Denied::Permission
        )));
        assert!(!says_nothing_of_requests(DegradedCause::StoreRefused));
    }

    fn degraded(cause: DegradedCause, retries: u32) -> Degraded {
        Degraded {
            cause,
            since: lsr_ltx::Timestamp::from_unix_millis(1_700_000_057_000),
            retries,
        }
    }

    /// A maintenance step that failed on a refused upload stands degraded through the next
    /// ticks. A tick that only reads ahead and meets a refused HEAD owes no report of it, and
    /// the standing state is no failure of that tick; a task that failed again in the tick is.
    #[test]
    fn a_standing_degradation_is_no_failure_of_a_later_tick() {
        let standing = degraded(DegradedCause::StoreDenied(Denied::BucketMissing), 1);
        let before = [(Task::Maintenance, standing)];
        let unchanged = |task| (task == Task::Maintenance).then_some(standing);
        assert!(fresh_causes(&before, unchanged).is_empty());

        let again = degraded(DegradedCause::StoreDenied(Denied::BucketMissing), 2);
        assert_eq!(
            fresh_causes(&before, |task| (task == Task::Maintenance).then_some(again)),
            [DegradedCause::StoreDenied(Denied::BucketMissing)]
        );
        let other = degraded(DegradedCause::StoreDenied(Denied::Permission), 1);
        assert_eq!(
            fresh_causes(&before, |task| match task {
                Task::Maintenance => Some(standing),
                Task::Upload => Some(other),
                Task::Sync | Task::Checkpoint | Task::Prune => None,
            }),
            [DegradedCause::StoreDenied(Denied::Permission)]
        );
    }
}
