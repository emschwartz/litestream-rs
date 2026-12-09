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

use lsr_core::{Degraded, DegradedCause, Denied, Event, StopCause, Task, Tick, Waits};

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
        let met_another = self.met_another_failure();
        if upload_failure(ended).is_some() && (reported || !met_another) {
            self.report.reach.bump("http_fault.denial_carried.judged");
        }
        match carried_end(ended, reported, met_another) {
            CarriedEnd::Owed => return Ok(()),
            CarriedEnd::Settled(counter) => self.report.reach.bump(counter),
            CarriedEnd::Excused => self.report.reach.bump("http_fault.denial_carried.excused"),
            CarriedEnd::Wrong(got) => {
                return Err(Violation::DenialMisreported {
                    expected: carried,
                    got,
                });
            }
        }
        self.denial_in_flight.clear();
        Ok(())
    }

    /// Whether the tick met a failure besides the refusals carried into it: a fault that fired
    /// (a provider fault, a refused delete, an object-level fault on the replica or staging), or
    /// a create-only commit the bucket refused.
    fn met_another_failure(&self) -> bool {
        let create_only =
            self.w.remote_recorder.counts().create_only_refused > self.create_only_seen;
        let faults = self.w.remote_raw.wire().is_some_and(|wire| {
            let (fired, refused, others) = self.denial_counts(wire);
            fired.len() > self.denials_seen.0
                || refused > self.denials_seen.1
                || others > self.denials_seen.2
        });
        create_only || faults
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
    /// The upload step failed on another cause in a tick that met another failure. The step
    /// reports the first failure it meets and ends the send, which drops the refused part's
    /// answer with it: nothing is owed any more, and a later send of the file meets a lasting
    /// refusal afresh.
    Excused,
    /// The engine answered them wrongly: what it did instead.
    Wrong(String),
}

/// The upload step's failure a tick ended on, as the refusal judge names it: the upload task
/// degraded, or retrying.
fn upload_failure(ended: &TickEnd<Tick>) -> Option<String> {
    match ended {
        TickEnd::Done(Tick::Ran {
            event:
                Event::Degraded {
                    task: Task::Upload,
                    cause,
                    ..
                },
            ..
        }) => Some(format!("{cause:?}")),
        TickEnd::Done(Tick::Ran {
            event:
                Event::Retrying {
                    waits: Waits::Task(Task::Upload) | Waits::AtOnce(Task::Upload),
                    fault,
                    ..
                },
            ..
        }) => Some(format!("a retry of {fault:?}")),
        TickEnd::Done(_) | TickEnd::Crashed { .. } => None,
    }
}

/// The verdict on refusals carried into a tick that ended `ended`: `reported` when a task
/// stands degraded with one of them, `met_another` when the tick met another failure
/// ([`Runner::met_another_failure`]). An upload step that failed on another cause with nothing
/// else met answered the refusal wrongly (UP-4: a refusal is reported as the access it names).
fn carried_end(ended: &TickEnd<Tick>, reported: bool, met_another: bool) -> CarriedEnd {
    if reported {
        return CarriedEnd::Settled("http_fault.denial_reported_later");
    }
    if let Some(got) = upload_failure(ended) {
        return if met_another {
            CarriedEnd::Excused
        } else {
            CarriedEnd::Wrong(format!("{got} at the upload's next poll"))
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

    /// The checker can fail: a refusal carried into a tick whose upload step reports another
    /// cause, with no other failure met, is a misreport; with another failure met it is excused
    /// and no longer owed; the engine's own report settles it.
    #[test]
    fn a_carried_refusal_answered_with_another_cause_at_the_poll_fails() {
        let refused = upload_degraded(DegradedCause::StoreRefused);
        assert_eq!(
            carried_end(&refused, false, false),
            CarriedEnd::Wrong("StoreRefused at the upload's next poll".to_owned())
        );
        assert_eq!(carried_end(&refused, false, true), CarriedEnd::Excused);
        let right = upload_degraded(DegradedCause::StoreDenied(Denied::Permission));
        assert_eq!(
            carried_end(&right, true, false),
            CarriedEnd::Settled("http_fault.denial_reported_later")
        );
        let idle = TickEnd::Done(Tick::Ran {
            event: Event::Idle,
            next: lsr_core::Next::Now,
        });
        assert_eq!(carried_end(&idle, false, false), CarriedEnd::Owed);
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
