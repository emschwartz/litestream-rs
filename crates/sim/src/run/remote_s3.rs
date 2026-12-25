//! The replica on the S3 store ([`crate::remote`]): the run's switch, and the provider faults a
//! history draws for it ([`crate::Op::HttpFault`]).

use super::{Opts, Runner};

/// Whether a drawn fault is a refusal, which the engine must report as one.
const fn refuses(fault: HttpFault) -> bool {
    match fault {
        HttpFault::Denied(..) | HttpFault::DenyDeletes => true,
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
        | HttpFault::LandsLate(_) => false,
    }
}
use lsr_store_s3::{Fault, Shape};

use lsr_core::{
    CorruptCause, Degraded, DegradedCause, Did, Event, Fault as EngineFault, FileKey, Stall,
    StopCause, StoreError, Task, Tick, Waits,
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
                if refuses(fault) {
                    self.expect(DegradedCause::StoreDenied);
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
    /// SQLite failed; the upload task's are its reads of level-0 files, staged or on the replica
    /// (it reads its own upload back when an answer could not be trusted), and its puts of
    /// level-0 files to the replica, by the object store's faults and the wire's. A wait a task
    /// announces is kept only past one of its own (`docs/decisions/D461.md`). The third count is
    /// the failed listings of either store, which name no key: a boot attempt's, while the engine
    /// has not booted, back the wait it announces (`docs/decisions/D583.md`).
    pub(super) fn task_faults(&self) -> (u64, u64, u64) {
        use crate::generate::Target;
        use lsr_core::StoreOp;
        let failed = (self.w.staging_faults.failed().into_iter())
            .map(|(op, key)| (Target::Staging, op, key))
            .chain(
                (self.w.remote_faults.failed().into_iter())
                    .map(|(op, key)| (Target::Remote, op, key)),
            );
        // A put or multipart request the wire failed is the store's upload of the key it named,
        // and a GET or HEAD its read of it.
        let wire = self.w.remote_raw.wire().map_or_else(Vec::new, |wire| {
            (wire.fired().iter().zip(wire.fired_paths()))
                .filter_map(|(fault, path)| {
                    let op = match fault.on() {
                        Shape::Put
                        | Shape::CreateMultipart
                        | Shape::UploadPart
                        | Shape::Complete => StoreOp::Upload,
                        Shape::Get | Shape::Head => StoreOp::Read,
                        Shape::List => StoreOp::List,
                        Shape::Abort | Shape::DeleteObjects | Shape::ListUploads => {
                            return None;
                        }
                    };
                    Some((Target::Remote, op, crate::remote::key_of_path(&path)))
                })
                .collect()
        });
        let taken = self.w.sqlite.taken_injections().len();
        let (mut sync, mut upload) = (u64::try_from(taken).unwrap_or(u64::MAX), 0_u64);
        let mut lists = 0_u64;
        for (store, op, key) in failed.chain(wire) {
            if op == StoreOp::List {
                lists = lists.saturating_add(1);
            }
            match super::task_of_failure(store, op, key) {
                Some(Task::Sync) => sync = sync.saturating_add(1),
                Some(Task::Upload) => upload = upload.saturating_add(1),
                Some(Task::Checkpoint | Task::Prune | Task::Maintenance) | None => {}
            }
        }
        (sync, upload, lists)
    }

    /// The replica's fault fires for the fail-stop judge (`crate::failstop::fired`): the
    /// object-level layer's, and the provider faults the S3 store's requests met. A provider
    /// fault is doubtful when the bucket took the write before the answer went wrong: a lost
    /// acknowledgement, or an answer the engine rejects on a request that publishes the object
    /// (a single PUT, or the CompleteMultipartUpload of an upload in parts). It is a refusal when the bucket
    /// denied the request (or a policy refused a key inside a delete).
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
            let refused = crate::remote::refuses(fault);
            // Every variant named, so a new one must be classified here.
            let doubtful = match fault {
                Fault::AfterPublish { .. } => true,
                // The engine reads a failure: a body cut short, or an ETag naming another part
                // count (`lsr_store_s3`'s complete check).
                Fault::TruncateBody { on, .. } | Fault::WrongPartCount { on } => {
                    matches!(on, Shape::Put | Shape::Complete)
                }
                // The engine takes this answer as it comes, or settles it with a HEAD.
                Fault::WrongEtag { .. } | Fault::SpentAfterPublish { .. } => false,
                // Never reached the bucket, or a timeout, which says nothing of whether the
                // request landed.
                Fault::Status { .. }
                | Fault::ErrorInOkBody { .. }
                | Fault::Pass { .. }
                | Fault::Transport { .. }
                | Fault::LandsLate { .. } => false,
            };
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

    /// Adds the tick to the trace of a run that keeps one: how it ended and, when requests of
    /// it met provider faults, which ones, among all the requests it sent.
    pub(super) fn trace_tick(&mut self, ended: &TickEnd<Tick>) {
        if !self.trace {
            return;
        }
        self.report.trace.push(format!("    tick: {ended:?}"));
        let Some(wire) = self.w.remote_raw.wire() else {
            return;
        };
        let met: Vec<(Fault, String)> = (wire.fired().into_iter())
            .zip(wire.fired_paths())
            .skip(self.denials_seen.0)
            .collect();
        if met.is_empty() {
            return;
        }
        let sent: Vec<(Option<Shape>, String)> = wire
            .requests_from(self.requests_seen)
            .into_iter()
            .map(|request| (request.shape, request.path))
            .collect();
        self.report
            .trace
            .push(format!("    faults met: {met:?}, of requests: {sent:?}"));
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
        if owed.refusals == 0 {
            return Ok(());
        }
        if owed.masked || matches!(ended, TickEnd::Crashed { .. }) {
            self.report.reach.bump("http_fault.denial_masked");
            return Ok(());
        }
        let mut reported: Vec<DegradedCause> = Task::ALL
            .iter()
            .filter_map(|task| self.actor.degraded(*task).map(|degraded| degraded.cause))
            .collect();
        if let TickEnd::Done(Tick::Stopped(cause)) = ended {
            reported
                .extend((*cause == StopCause::OtherWriter).then_some(DegradedCause::OtherWriter));
        }
        // A task standing degraded on the WAL or the database says nothing of a request the
        // store refused in this tick.
        //
        // A degradation that stood unchanged since before the tick (the same cause, the same
        // count of failures) is no failure of this tick's requests: an earlier, unrelated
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
        // A part's request is sent while the upload goes on: its refusal reaches the engine when
        // the upload is next polled, which this tick has not done when it ended with the upload
        // still sending or in another task's step, or idle with the part answered after the
        // upload's last poll (docs/decisions/D780.md). The refusal stays owed.
        if owed.parts_only
            && !failed
            && let TickEnd::Done(Tick::Ran { event, .. }) = ended
            && polls_no_send(
                event,
                owed.part_paths.iter().all(|path| level_zero(path)),
                owed.unpolled,
            )
        {
            self.report
                .reach
                .bump(if matches!(event, Event::Sending { .. }) {
                    "http_fault.denial_in_flight"
                } else if matches!(event, Event::Idle) {
                    "http_fault.denial_in_flight.idle"
                } else {
                    "http_fault.denial_in_flight.other_step"
                });
            self.denial_in_flight.extend(owed.refused_parts);
            return Ok(());
        }
        // The engine ends a send in flight whenever the file it plans next is another (`take_for`
        // in `upload.rs`), so a tick that publishes a file while a part of another upload was
        // refused has no refusal to report: the refused upload was over before its answer
        // mattered, and the next upload of that size meets the refusal afresh. What the judge
        // saw is that every refused part of the tick belonged to another file than the one
        // published. That holds for the upload task's own sends: a maintenance job's upload goes
        // on past a level-0 publish, so its refused parts stay owed (docs/decisions/D752.md).
        // No upload step polls a job's upload, whether or not it published, so those parts stay
        // owed past one that did not too. The tick may have polled the job, in its slice before
        // the upload step (`crates/core/src/actor/drive.rs`): the event does not say
        // (docs/decisions/D768.md).
        if owed.parts_only
            && !failed
            && let TickEnd::Done(Tick::Ran {
                event: Event::Uploaded(did),
                ..
            }) = ended
            && let Some(live) = owed_past_upload_step(did, &owed.refused_parts)
        {
            self.report.reach.bump(match did {
                Did::Put(_) if live.is_empty() => "http_fault.denial_ended_upload",
                Did::Put(_) => "http_fault.denial_in_flight.past_publish",
                Did::Nothing | Did::Listed { .. } | Did::AlreadyPut(_) | Did::Diverged { .. } => {
                    "http_fault.denial_in_flight.past_no_publish"
                }
            });
            self.denial_in_flight.extend(live);
            return Ok(());
        }
        // A stop that ends the tick while the part was in flight is the report: the engine took
        // the stop before it polled the upload, and the next upload meets the refusal afresh.
        if owed.parts_only && stops_for_an_operator(ended) {
            self.report.reach.bump("http_fault.denial_overtaken");
            return Ok(());
        }
        // Requests sent as one batch can meet several refusals; the engine reports the first.
        if reported.contains(&DegradedCause::StoreDenied) {
            self.report.reach.bump("http_fault.denial_reported");
            return Ok(());
        }
        Err(Violation::DenialMisreported {
            got: format!("{reported:?}"),
        })
    }

    /// A part's refusal carried from an earlier tick ends when the engine reports it, when a stop
    /// or a crash overtakes it (the stop is the report, and the next upload meets the refusal
    /// afresh), or when the maintenance job it belonged to aborts its upload; it is wrong when
    /// the engine publishes its file over it, or when the upload step answers a level-0 part with
    /// another failure. Each carried part is judged against its own file ([`CarriedPart`]), so a
    /// snapshot's refused part is never judged at the level-0 upload (docs/decisions/D464.md).
    ///
    /// # Errors
    /// [`Violation::DenialMisreported`].
    fn judge_carried_denial(&mut self, ended: &TickEnd<Tick>) -> Result<(), Violation> {
        if self.denial_in_flight.is_empty() {
            return Ok(());
        }
        // Refusals carried from several ticks: the engine reports one, as it does for a batch.
        let reported = Task::ALL.iter().any(|task| {
            self.actor.degraded(*task).is_some_and(|degraded| {
                self.denial_in_flight
                    .iter()
                    .any(|_| degraded.cause == DegradedCause::StoreDenied)
            })
        });
        let others = self.other_failures();
        // A job that ends before its step met a part's answer aborts the part's upload: a drain,
        // which runs no maintenance (`end_sliced` in `crates/core/src/actor/maintain.rs`), a failure of
        // the job on something else, or a replan. An abort does not prove that. The S3 store sends
        // none when a job ends on a failure it already collected, but the next upload's begin
        // aborts that upload as an orphan (`crates/store-s3/src/orphans.rs`), and this judge
        // cannot tell the two aborts apart: an engine that collects a job's refusal and drops it,
        // or tries again without a report, can pass here (docs/decisions/D768.md).
        let aborted: Vec<String> = match self.w.remote_raw.wire() {
            Some(wire) => wire
                .requests_from(self.requests_seen)
                .into_iter()
                .filter(|request| request.shape == Some(Shape::Abort))
                .map(|request| request.path)
                .collect(),
            None => Vec::new(),
        };
        let polled = upload_failure(ended).is_some()
            && self
                .denial_in_flight
                .iter()
                .any(|part| part.owner() == Task::Upload);
        if polled {
            self.report.reach.bump("http_fault.denial_carried.judged");
        }
        let mut owed = Vec::new();
        for part in std::mem::take(&mut self.denial_in_flight) {
            let ended_job = aborted.contains(&part.path);
            match carried_end(ended, &part, reported, ended_job, &others) {
                CarriedEnd::Owed => owed.push(part),
                CarriedEnd::Settled(counter) => self.report.reach.bump(counter),
                CarriedEnd::Excused => self.report.reach.bump("http_fault.denial_carried.excused"),
                CarriedEnd::Wrong(got) => {
                    return Err(Violation::DenialMisreported { got });
                }
            }
        }
        self.denial_in_flight = owed;
        Ok(())
    }

    /// The failures the tick met besides the refusals carried into it, as what each could make
    /// the upload step report instead (`OtherFailures`): the provider faults that fired, deletes
    /// a policy refused, the object-level faults on the replica and on staging, and create-only
    /// commits the bucket refused.
    fn other_failures(&self) -> OtherFailures {
        let seen = usize::try_from(self.create_only_seen).unwrap_or(usize::MAX);
        let mut others = OtherFailures {
            create_only_of: (self.w.remote_recorder.create_only_refusals())
                .get(seen..)
                .unwrap_or_default()
                .iter()
                .map(|refusal| refusal.key)
                .collect(),
            ..OtherFailures::default()
        };
        if let Some(wire) = self.w.remote_raw.wire() {
            for fault in wire.fired().get(self.denials_seen.0..).unwrap_or_default() {
                if crate::remote::refuses(fault) {
                    others.persistent.push(DegradedCause::StoreDenied);
                } else {
                    // Every other provider fault the simulator draws is a throttle, a server
                    // error, a timeout, a reset, a cut body, a wrong ETag or a body the store
                    // refused against its checksum: each a retry (UP-5, UP-8).
                    others.transient = true;
                }
            }
        }
        if self.w.remote_raw.refused_deletes() > self.denials_seen.1 {
            others.persistent.push(DegradedCause::StoreDenied);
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
            Some(_) => Err(Violation::DenialMisreported {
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
        let fired_paths = wire.fired_paths();
        let new_paths = fired_paths.get(self.denials_seen.0..).unwrap_or_default();
        let deletes_refused = refused > self.denials_seen.1;
        // The start-up sweep of open uploads is the only sender of ListMultipartUploads, and of
        // the aborts in the boot's phase: a refusal of either is D206's skip. Any
        // other refusal, of another operation or in another phase, is owed.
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
                && crate::remote::refuses(fault)
        };
        let swept = new.iter().filter(|fault| sweep(fault)).count();
        let denials: Vec<&Fault> = new
            .iter()
            .filter(|fault| !sweep(fault) && crate::remote::refuses(fault))
            .collect();
        // Each refused part with the file its upload was writing: the transport logs the path of
        // the request each fault met.
        // With it, whether that upload told the engine of its answers since.
        let landing = self.w.remote_s3.as_ref().and_then(|s3| s3.landing());
        let parts_told: Vec<(CarriedPart, bool)> = (new.iter().zip(new_paths).enumerate())
            .filter(|(_, (fault, _))| {
                fault.on() == Shape::UploadPart && crate::remote::refuses(fault)
            })
            .map(|(at, (_, path))| {
                let at = self.denials_seen.0.saturating_add(at);
                let told = landing.is_some_and(|landing| landing.asked_since(path, at));
                (CarriedPart { path: path.clone() }, told)
            })
            .collect();
        let unpolled = unseen_by_an_idle_tick(&parts_told);
        let refused_parts = parts_told.into_iter().map(|(part, _)| part).collect();
        let refusals = denials.len().saturating_add(usize::from(deletes_refused));
        // Another fault met in the same tick may be the one the engine reports: it reports the
        // first failure a step meets, and which request fails first is not the judge's to pin.
        let masked =
            others > self.denials_seen.2 || new.len() > denials.len().saturating_add(swept);
        self.denials_seen = (fired_now.len(), refused, others);
        if refusals == 0 && swept == 0 {
            return None;
        }
        let part_paths: Vec<String> = wire
            .requests_from(self.requests_seen)
            .iter()
            .filter(|request| request.shape == Some(Shape::UploadPart))
            .map(|request| request.path.clone())
            .collect();
        // A refused delete has no part to wait for: its tick owes the report.
        let parts_only = !denials.is_empty()
            && !deletes_refused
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
            parts_only,
            part_paths,
            refused_parts,
            unpolled,
            sweep: swept,
            refusals,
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
        | DegradedCause::ConditionalWritesUnsupported
        // What a listing shows of the history, whatever removed the file.
        | DegradedCause::ReplicaHole => true,
        DegradedCause::StoreDenied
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
/// level-0 file's (`level_zero_parts`), which only the upload step polls. An idle tick may have
/// polled every upload, so it is excused only for refusals a correct engine cannot have seen
/// (`unpolled`, [`unseen_by_an_idle_tick`]). A maintenance step
/// polls its own job's parts, and the upload step its own: neither is excused here. What an
/// upload step leaves of a job's parts is [`owed_past_upload_step`]'s to say.
const fn polls_no_send(event: &Event, level_zero_parts: bool, unpolled: bool) -> bool {
    match event {
        Event::Sending { .. }
        | Event::Synced { .. }
        | Event::Checkpointed { .. }
        | Event::CheckpointDeferred { .. }
        | Event::CheckpointHeldBack { .. }
        | Event::WritesHeld { .. } => true,
        Event::Maintained { .. } => level_zero_parts,
        Event::Idle => unpolled,
        Event::Degraded { task, .. } => match task {
            Task::Sync | Task::Checkpoint | Task::Prune => true,
            Task::Maintenance => level_zero_parts,
            Task::Upload => false,
        },
        Event::Booted { .. }
        | Event::CounterUncompared { .. }
        | Event::Uploaded(_)
        | Event::Retrying { .. }
        | Event::Resnapshot(_)
        | Event::Clamped(_)
        | Event::TakeoverWanted(_)
        | Event::Replaced { .. }
        | Event::CorruptInput { .. } => false,
    }
}

/// What stays owed of a tick's refused parts when its upload step, ended on `did`, reported
/// none of them: the maintenance jobs' parts. `None` when the tick owes the report, since one
/// of them is of a send the step may have polled (docs/decisions/D768.md).
fn owed_past_upload_step(did: &Did, refused: &[CarriedPart]) -> Option<Vec<CarriedPart>> {
    // The upload task sends level-0 files, and the initial base straight to level 9.
    let base = FileKey::snapshot(lsr_ltx::Txid::MIN);
    let unreported = |part: &CarriedPart| match did {
        // A publish of another file ended the send before its answer mattered.
        Did::Put(info) => !part.names(&info.key),
        Did::Nothing | Did::Listed { .. } | Did::AlreadyPut(_) | Did::Diverged { .. } => {
            part.owner() == Task::Maintenance && !part.names(&base)
        }
    };
    if refused.is_empty() || !refused.iter().all(unreported) {
        return None;
    }
    let jobs = refused
        .iter()
        .filter(|part| part.owner() == Task::Maintenance);
    Some(jobs.cloned().collect())
}

/// Whether a correct engine that ended a tick idle has seen none of the parts refused in it, each
/// given with whether its upload told the engine of its answers since (docs/decisions/D780.md).
/// The tick asks the level-0 upload before the job part-way, whose question can land the
/// level-0 part, and does not ask a finished snapshot that waits for its level-0 file. A merge
/// (levels 1 to 8) it always asks last, so an idle tick that did not has skipped it.
fn unseen_by_an_idle_tick(refused: &[(CarriedPart, bool)]) -> bool {
    refused.iter().all(|(part, told)| {
        let level = part.path.rsplit('/').nth(1);
        !told && (level == Some("0000") || level == Some("0009"))
    })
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
    /// The engine reported one of them, a crash or a stop overtook them, or the maintenance job
    /// the part belonged to aborted its upload; the counter says which.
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
    /// A create-only commit was refused by an injected fault (UP-18).
    create_only: bool,
    /// The files whose create-only commit the bucket refused (UP-18). Each explains the
    /// unsupported-write cause except at a carried part's own file: that commit is sent only
    /// once every part of the send was answered, so the refused part was retried over or
    /// dropped unpolled, as a publish over it would show (`published_over`).
    create_only_of: Vec<lsr_core::FileKey>,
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
            StoreError::Denied { .. } => {
                self.persistent.push(DegradedCause::StoreDenied);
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
    /// create-only commit of a file other than `part`'s; the persistent cause a fault names.
    /// Exhaustive, so a new cause or fault is placed here before it builds.
    fn excuse(&self, failure: &UploadFailure, part: &CarriedPart) -> bool {
        let create_only =
            self.create_only || self.create_only_of.iter().any(|key| !part.names(key));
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
                EngineFault::CreateOnlyUnsupported => create_only,
                EngineFault::StoreDenied
                | EngineFault::StoreRefused
                | EngineFault::RemoteCorrupt
                | EngineFault::RootRefused(_)
                | EngineFault::RemoteAheadOfLocal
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
                | EngineFault::ShutdownDeadline
                | EngineFault::Bug(_) => false,
            },
            UploadFailure::Degraded(cause) => match cause {
                DegradedCause::ConditionalWritesUnsupported => create_only,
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
                DegradedCause::StoreDenied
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

/// The verdict on one refused part carried into a tick that ended `ended`: `reported` when a
/// task stands degraded with one of the carried refusals, `aborted` when the tick aborted the
/// part's own upload, `others` the other failures the tick met. An upload step that failed with
/// an answer none of them explains answered a level-0 part's refusal wrongly (UP-4: a refusal
/// is reported as the access it names); it says nothing of a maintenance job's part.
fn carried_end(
    ended: &TickEnd<Tick>,
    part: &CarriedPart,
    reported: bool,
    aborted: bool,
    others: &OtherFailures,
) -> CarriedEnd {
    if reported {
        return CarriedEnd::Settled("http_fault.denial_reported_later");
    }
    match part.owner() {
        Task::Upload => {
            if let Some(failure) = upload_failure(ended) {
                return if others.excuse(&failure, part) {
                    CarriedEnd::Excused
                } else {
                    CarriedEnd::Wrong(format!("{failure} at the upload's next poll"))
                };
            }
        }
        // A job that ended before its step met the part's answer (a drain, a failure on
        // something else, a replan) aborted the part's upload: the next job meets a lasting
        // refusal afresh, as after a restart.
        Task::Maintenance if aborted => {
            return CarriedEnd::Settled("http_fault.denial_carried.job_ended");
        }
        Task::Maintenance | Task::Sync | Task::Checkpoint | Task::Prune => {}
    }
    match ended {
        TickEnd::Crashed { .. } => CarriedEnd::Settled("http_fault.denial_overtaken"),
        _ if stops_for_an_operator(ended) => CarriedEnd::Settled("http_fault.denial_overtaken"),
        TickEnd::Done(Tick::Ran { event, .. }) if published_over(event, part) => {
            CarriedEnd::Wrong("a file published over the refused part".to_owned())
        }
        TickEnd::Done(_) => CarriedEnd::Owed,
    }
}

/// Whether `event` publishes over a refused part: for a level-0 part, any level-0 upload (the
/// upload task sends one file at a time and polls that send before it plans another, so a file
/// published while the part is carried completed the refused send or dropped it unpolled); for
/// a maintenance job's part, that job's own output, by its key.
fn published_over(event: &Event, part: &CarriedPart) -> bool {
    if let Event::Uploaded(lsr_core::Did::Put(_)) = event {
        return part.owner() == Task::Upload;
    }
    if let Event::Maintained {
        event:
            lsr_core::MaintainedEvent::Compacted(info) | lsr_core::MaintainedEvent::Snapshot(info),
        ..
    } = event
    {
        return part.owner() == Task::Maintenance && part.names(&info.key);
    }
    false
}

/// Whether a tick ended in a stop that tells an operator what to fix: the stop is itself the
/// report that overtakes a refusal still in flight. The shutdown deadline tells an operator
/// nothing of a refused part, and a finished drain is no stop at all.
fn stops_for_an_operator(ended: &TickEnd<Tick>) -> bool {
    matches!(ended, TickEnd::Done(Tick::Stopped(StopCause::OtherWriter)))
}

/// The refusals one tick met, as [`Runner::judge_denials`] weighs them.
struct Owed {
    /// Refusals other than the boot sweep's, as the tick's requests met them.
    refusals: usize,
    /// Refusals of the boot's sweep of open uploads.
    sweep: usize,
    masked: bool,
    /// Every refusal was of a part request, whose answer the engine meets at its next poll.
    parts_only: bool,
    /// The paths of the part requests the tick sent: which uploads they belonged to.
    part_paths: Vec<String>,
    /// The refused part requests, each with the file it belonged to.
    refused_parts: Vec<CarriedPart>,
    /// A correct engine that ended the tick idle has seen none of the refusals
    /// ([`unseen_by_an_idle_tick`]).
    unpolled: bool,
}

/// A part refusal carried to a later tick: what it refused, and the request path of the file
/// its upload was writing, which says whose step polls it: the upload task's for a level-0
/// file, a maintenance job's for any other (docs/decisions/D464.md).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CarriedPart {
    path: String,
}

impl CarriedPart {
    /// The task whose step polls this part's upload, as its level says it. The upload task's
    /// initial base goes to level 9 and so reads as a job's here.
    fn owner(&self) -> Task {
        if level_zero(&self.path) {
            Task::Upload
        } else {
            Task::Maintenance
        }
    }

    /// Whether this part belongs to the send of `key`.
    fn names(&self, key: &lsr_core::FileKey) -> bool {
        self.path.ends_with(&key.to_string())
    }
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

    fn part(path: &str) -> CarriedPart {
        CarriedPart {
            path: path.to_owned(),
        }
    }

    fn ran(event: Event) -> TickEnd<Tick> {
        TickEnd::Done(Tick::Ran {
            event,
            next: lsr_core::Next::Now,
        })
    }

    /// A refused part of a maintenance job (here a snapshot's, level 9) is judged against that
    /// job only: the level-0 upload's poll and publish say nothing of it, the job's own output
    /// published over it fails, and the job's abort of its upload ends it (#691).
    #[test]
    fn a_carried_snapshot_part_is_judged_against_its_own_job() {
        let snapshot = "/sim/db/0009/0000000000000001-0000000000000003.ltx";
        let job_part = part(snapshot);
        let none = OtherFailures::default();
        let info = |level: u8, min: u64, max: u64| {
            let range = lsr_ltx::Txid::new(min)
                .zip(lsr_ltx::Txid::new(max))
                .and_then(|(min, max)| lsr_ltx::TxidRange::new(min, max))
                .expect("a range");
            lsr_core::FileInfo {
                key: lsr_core::FileKey::new(lsr_core::Level::new(level).expect("a level"), range),
                size: 164,
                listed: lsr_core::ListedTime::LastModified(lsr_ltx::Timestamp::from_unix_millis(0)),
            }
        };
        let level_zero = ran(Event::Uploaded(lsr_core::Did::Put(info(0, 4, 4))));
        assert_eq!(
            carried_end(&level_zero, &job_part, false, false, &none),
            CarriedEnd::Owed
        );
        let upload_refused = upload_degraded(DegradedCause::StoreRefused);
        assert_eq!(
            carried_end(&upload_refused, &job_part, false, false, &none),
            CarriedEnd::Owed
        );
        let snapshot_put = ran(Event::Maintained {
            event: lsr_core::MaintainedEvent::Snapshot(info(9, 1, 3)),
        });
        assert!(matches!(
            carried_end(&snapshot_put, &job_part, false, false, &none),
            CarriedEnd::Wrong(_)
        ));
        let other_snapshot = ran(Event::Maintained {
            event: lsr_core::MaintainedEvent::Snapshot(info(9, 1, 9)),
        });
        assert_eq!(
            carried_end(&other_snapshot, &job_part, false, false, &none),
            CarriedEnd::Owed
        );
        let at = lsr_ltx::Timestamp::from_unix_millis(1_700_000_057_000);
        let job_refused = ran(Event::Degraded {
            task: Task::Maintenance,
            cause: DegradedCause::StoreRefused,
            since: at,
            until: at,
        });
        // The job failed on something else first: the part stays owed until the job's abort.
        assert_eq!(
            carried_end(&job_refused, &job_part, false, false, &none),
            CarriedEnd::Owed
        );
        assert_eq!(
            carried_end(&job_refused, &job_part, false, true, &none),
            CarriedEnd::Settled("http_fault.denial_carried.job_ended")
        );
        let idle = ran(Event::Idle);
        assert_eq!(
            carried_end(&idle, &job_part, false, true, &none),
            CarriedEnd::Settled("http_fault.denial_carried.job_ended")
        );
        // An abort ends no level-0 part: the upload step polls its send before another.
        let upload_part = part("/sim/db/0000/0000000000000004-0000000000000004.ltx");
        assert_eq!(
            carried_end(&idle, &upload_part, false, true, &none),
            CarriedEnd::Owed
        );
        assert!(matches!(
            carried_end(&level_zero, &upload_part, false, false, &none),
            CarriedEnd::Wrong(_)
        ));
    }

    /// The checker can fail: a refusal carried into a tick whose upload step reports another
    /// cause is a misreport unless another failure of the tick explains that cause; an excused
    /// answer is no longer owed; the engine's own report settles it.
    #[test]
    fn a_carried_refusal_answered_with_another_cause_at_the_poll_fails() {
        let upload_part = part("/sim/db/0000/0000000000000004-0000000000000004.ltx");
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
        assert_eq!(
            carried_end(&refused, &upload_part, false, false, &none),
            wrong()
        );
        // A transient fault in the tick explains no persistent cause.
        assert_eq!(
            carried_end(&refused, &upload_part, false, false, &transient),
            wrong()
        );
        assert_eq!(
            carried_end(&refused, &upload_part, false, false, &create_only),
            wrong()
        );
        // A refused object in the tick explains the refused-object cause.
        assert_eq!(
            carried_end(&refused, &upload_part, false, false, &refused_object),
            CarriedEnd::Excused
        );
        let retry = upload_retry(lsr_core::Fault::StoreTransient);
        assert_eq!(
            carried_end(&retry, &upload_part, false, false, &transient),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&retry, &upload_part, false, false, &create_only),
            CarriedEnd::Wrong(_)
        ));
        let stalled = upload_degraded(DegradedCause::Stalled(lsr_core::Stall::StoreThrottled));
        assert_eq!(
            carried_end(&stalled, &upload_part, false, false, &transient),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&stalled, &upload_part, false, false, &none),
            CarriedEnd::Wrong(_)
        ));
        let unsupported = upload_degraded(DegradedCause::ConditionalWritesUnsupported);
        assert_eq!(
            carried_end(&unsupported, &upload_part, false, false, &create_only),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&unsupported, &upload_part, false, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        let unsupported_retry = upload_retry(lsr_core::Fault::CreateOnlyUnsupported);
        assert_eq!(
            carried_end(&unsupported_retry, &upload_part, false, false, &create_only),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&unsupported_retry, &upload_part, false, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        // A new refusal in the tick explains the access it names, and only that one.
        let new_refusal = OtherFailures {
            persistent: vec![DegradedCause::StoreDenied],
            ..OtherFailures::default()
        };
        let credentials = upload_degraded(DegradedCause::StoreDenied);
        assert_eq!(
            carried_end(&credentials, &upload_part, false, false, &new_refusal),
            CarriedEnd::Excused
        );
        assert!(matches!(
            carried_end(&credentials, &upload_part, false, false, &transient),
            CarriedEnd::Wrong(_)
        ));
        let right = upload_degraded(DegradedCause::StoreDenied);
        assert_eq!(
            carried_end(&right, &upload_part, true, false, &none),
            CarriedEnd::Settled("http_fault.denial_reported_later")
        );
        let idle = TickEnd::Done(Tick::Ran {
            event: Event::Idle,
            next: lsr_core::Next::Now,
        });
        assert_eq!(
            carried_end(&idle, &upload_part, false, false, &transient),
            CarriedEnd::Owed
        );
    }

    /// The checker can fail: a create-only commit refused at the carried part's own file is no
    /// excuse for the unsupported-write cause, since that commit follows the part's answer: the
    /// engine retried the refused part, or dropped it unpolled. Another file's refused commit
    /// still excuses it.
    #[test]
    fn a_refused_commit_of_the_carried_parts_own_file_excuses_nothing() {
        let upload_part = part("/sim/db/0000/0000000000000004-0000000000000004.ltx");
        let key = |n: u64| {
            let txid = lsr_ltx::Txid::new(n).expect("a txid");
            let range = lsr_ltx::TxidRange::new(txid, txid).expect("a range");
            lsr_core::FileKey::new(lsr_core::Level::ZERO, range)
        };
        assert!(upload_part.names(&key(4)) && !upload_part.names(&key(5)));
        let own = OtherFailures {
            create_only_of: vec![key(4)],
            ..OtherFailures::default()
        };
        let other = OtherFailures {
            create_only_of: vec![key(5)],
            ..OtherFailures::default()
        };
        for answer in [
            upload_degraded(DegradedCause::ConditionalWritesUnsupported),
            upload_retry(lsr_core::Fault::CreateOnlyUnsupported),
        ] {
            assert!(matches!(
                carried_end(&answer, &upload_part, false, false, &own),
                CarriedEnd::Wrong(_)
            ));
            assert_eq!(
                carried_end(&answer, &upload_part, false, false, &other),
                CarriedEnd::Excused
            );
        }
    }

    /// A store without conditional writes stands degraded for the whole process; a refused
    /// read-ahead HEAD in a later tick must not be judged against that standing cause.
    #[test]
    fn a_standing_unsupported_create_only_is_no_failure_of_a_refused_request() {
        assert!(says_nothing_of_requests(
            DegradedCause::ConditionalWritesUnsupported
        ));
        assert!(!says_nothing_of_requests(DegradedCause::StoreDenied));
        assert!(!says_nothing_of_requests(DegradedCause::StoreRefused));
    }

    /// An upload step that published nothing polled no maintenance job's upload, so a job's
    /// part refused while it ran has not reached the engine and stays owed
    /// (docs/decisions/D768.md).
    #[test]
    fn a_maintenance_part_is_owed_past_an_upload_step_that_published_nothing() {
        let compaction = part("/sim/db/0001/0000000000000008-0000000000000008.ltx");
        for did in [Did::Listed { newest: None }, Did::Nothing] {
            assert_eq!(
                owed_past_upload_step(&did, std::slice::from_ref(&compaction)),
                Some(vec![compaction.clone()])
            );
        }
    }

    /// The checker can fail: an upload step that polls a refused part's upload and reports
    /// nothing is judged in its tick, also beside a job's part. It polls its level-0 send, and
    /// its send of the initial base, which goes to level 9 and whose path reads as a job's.
    #[test]
    fn an_upload_step_owes_the_report_of_a_part_it_polls() {
        let compaction = part("/sim/db/0001/0000000000000008-0000000000000008.ltx");
        let staged = part("/sim/db/0000/0000000000000009-0000000000000009.ltx");
        let base = part("/sim/db/0009/0000000000000001-0000000000000001.ltx");
        let listed = Did::Listed { newest: None };
        for polled in [staged, base] {
            assert_eq!(
                owed_past_upload_step(&listed, std::slice::from_ref(&polled)),
                None
            );
            assert_eq!(
                owed_past_upload_step(&listed, &[compaction.clone(), polled]),
                None
            );
        }
        // `polls_no_send` still excuses no upload step by itself.
        assert!(!polls_no_send(&Event::Uploaded(listed), false, true));
    }

    /// An idle tick is excused for a level-0 part and a snapshot's that no upload told the engine
    /// of. The checker can fail: a merge's part is owed in the tick, since every idle tick asks a
    /// merge last, and so is any part the engine was told of, also beside one it was not
    /// (docs/decisions/D780.md).
    #[test]
    fn an_idle_tick_owes_a_merges_part_and_any_part_it_was_told_of() {
        let staged = part("/sim/db/0000/0000000000000009-0000000000000009.ltx");
        let merged = part("/sim/db/0001/0000000000000002-0000000000000008.ltx");
        let snapshot = part("/sim/db/0009/0000000000000001-0000000000000009.ltx");
        let unseen = [(staged.clone(), false), (snapshot, false)];
        assert!(unseen_by_an_idle_tick(&unseen));
        assert!(!unseen_by_an_idle_tick(&[(merged.clone(), false)]));
        assert!(!unseen_by_an_idle_tick(&[
            (staged.clone(), false),
            (merged, false)
        ]));
        assert!(!unseen_by_an_idle_tick(&[(staged.clone(), true)]));
        assert!(!unseen_by_an_idle_tick(&[
            (staged.clone(), false),
            (staged, true)
        ]));
        assert!(polls_no_send(&Event::Idle, true, true));
        assert!(!polls_no_send(&Event::Idle, true, false));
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
        let standing = degraded(DegradedCause::StoreDenied, 1);
        let before = [(Task::Maintenance, standing)];
        let unchanged = |task| (task == Task::Maintenance).then_some(standing);
        assert!(fresh_causes(&before, unchanged).is_empty());

        let again = degraded(DegradedCause::StoreDenied, 2);
        assert_eq!(
            fresh_causes(&before, |task| (task == Task::Maintenance).then_some(again)),
            [DegradedCause::StoreDenied]
        );
        let other = degraded(DegradedCause::StoreDenied, 1);
        assert_eq!(
            fresh_causes(&before, |task| match task {
                Task::Maintenance => Some(standing),
                Task::Upload => Some(other),
                Task::Sync | Task::Checkpoint | Task::Prune => None,
            }),
            [DegradedCause::StoreDenied]
        );
    }
}
