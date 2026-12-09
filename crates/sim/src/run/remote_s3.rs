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

use lsr_core::{Degraded, DegradedCause, Denied, Event, StopCause, Task, Tick};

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
        // the upload is next polled, which this tick, ending with the upload still sending, has
        // not done. The refusal stays owed.
        if owed.parts_only
            && !failed
            && matches!(
                ended,
                TickEnd::Done(Tick::Ran {
                    event: Event::Sending { .. },
                    ..
                })
            )
        {
            self.report.reach.bump("http_fault.denial_in_flight");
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
        match ended {
            _ if reported => self.report.reach.bump("http_fault.denial_reported_later"),
            TickEnd::Crashed { .. } => self.report.reach.bump("http_fault.denial_overtaken"),
            _ if stops_for_an_operator(ended) => {
                self.report.reach.bump("http_fault.denial_overtaken");
            }
            TickEnd::Done(Tick::Ran {
                event: Event::Uploaded(lsr_core::Did::Put(_)),
                ..
            }) => {
                return Err(Violation::DenialMisreported {
                    expected: carried,
                    got: "a file published over the refused part".to_owned(),
                });
            }
            TickEnd::Done(_) => return Ok(()),
        }
        self.denial_in_flight.clear();
        Ok(())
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
