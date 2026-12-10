//! The fail-stop judge's place in the run loop (`crate::failstop`): after every tick it learns
//! what fired, whether the replica now holds everything, and judges the engine's trip.

use lsr_core::{Did, Event, RestoreTarget, Tick};
use lsr_ltx::Timestamp;

use super::Runner;
use crate::failstop::{Excused, Fired, TickSeen, data_path, fired};
use crate::generate::Op;
use crate::history::{image_digest, restored_digest};
use crate::oracle::Violation;
use crate::world::TickEnd;

impl Runner {
    /// Judges the engine's trip after the tick that began at `began` and whose reads ended at
    /// `settled`; `fired0` is what the stores' faults had fired before it.
    pub(super) fn judge_fail_stop(
        &mut self,
        (began, settled): (Timestamp, Timestamp),
        fired0: (Fired, Fired),
        ended: &TickEnd<Tick>,
    ) -> Result<(), Violation> {
        let checkpointed = matches!(
            ended,
            TickEnd::Done(Tick::Ran {
                event: Event::Checkpointed { .. },
                ..
            })
        );
        self.fail_stop_commits(checkpointed);
        let (remote, staging) = (self.remote_fired(), fired(&self.w.staging_faults));
        let reported_failure = match ended {
            TickEnd::Done(Tick::Ran { event, .. }) => match event {
                // A step that waited on held writes did not move its commits either.
                Event::Retrying { .. } | Event::WritesHeld { .. } => true,
                Event::Degraded { task, .. } => data_path(*task),
                Event::Booted { .. }
                | Event::Synced { .. }
                | Event::Checkpointed { .. }
                | Event::CheckpointHeldBack { .. }
                // The tick's sync ran; only its checkpoint waits for the write lock.
                | Event::CheckpointDeferred { .. }
                | Event::Uploaded(_)
                | Event::Sending { .. }
                | Event::Maintained { .. }
                | Event::Idle
                | Event::Resnapshot(_)
                | Event::Clamped(_)
                | Event::TakeoverWanted(_)
                | Event::CounterUncompared { .. }
                | Event::CheckingIdentity { .. }
                | Event::StagingShort { .. }
                | Event::Replaced { .. } | Event::CorruptInput { .. } => false,
            },
            TickEnd::Done(_) | TickEnd::Crashed { .. } => false,
        };
        // A failure in the tick came at the end of the call that failed, which a hang puts a
        // timeout after the tick began: the tick is dated where its reads ended.
        // After a step back the engine's time holds and slews ahead of the wall clock by at
        // most the slew's lead past the time it held (`super::slew_after`).
        let engine_at = self.slew.map_or(settled, |(held, slack)| {
            settled
                .max(held)
                .saturating_add(std::time::Duration::from_millis(slack))
        });
        let tick = TickSeen {
            began,
            at: settled,
            true_at: settled.unix_millis().saturating_sub(self.jumped),
            engine_at,
            fault_fired: remote.all > fired0.0.all || staging.all > fired0.1.all,
            reported_failure,
            refusal_fired: remote.refused > fired0.0.refused,
            read_wal: matches!(
                ended,
                TickEnd::Done(Tick::Ran {
                    event: Event::Booted { .. }
                        | Event::Synced { .. }
                        | Event::Resnapshot(_)
                        | Event::Checkpointed { .. }
                        | Event::CheckpointHeldBack { .. }
                        | Event::CheckpointDeferred { .. },
                    ..
                })
            ),
            reads_lying: self.reads_lying,
        };
        self.fail_stop.saw(tick);
        let booted_now = matches!(
            ended,
            TickEnd::Done(Tick::Ran {
                event: Event::Booted { .. },
                ..
            })
        );
        let engine = self.w.model.commits().iter().rev().find(|rec| rec.engine);
        self.fail_stop.bumps_and_boot(
            engine.map(|rec| rec.id),
            began,
            booted_now.then_some(settled),
        );
        if self.fail_stop.awaits_earlier_bump() {
            let held = self.w.replica_newest_commit();
            self.fail_stop.replica_holds(held);
        }
        let believed = matches!(
            ended,
            TickEnd::Done(Tick::Ran {
                event: Event::Uploaded(Did::Put(_)),
                ..
            })
        );
        self.fail_stop
            .put(remote.doubtful > fired0.0.doubtful, believed);
        self.fail_stop_caught_up()?;
        let trip = self.actor.trip();
        if self.report.trips.last().map(|(_, was)| *was) != Some(trip) {
            self.report.trips.push((began, trip));
        }
        let bound = self.actor_bound();
        let booted = self.booted;
        let excused = self.fail_stop.excused();
        let unstaged_only = matches!(trip, Some(lsr_core::Trip::UnreplicatedTooLong { .. }))
            && self.w.sqlite.mx_frame() > 0
            && self.nothing_staged_waits();
        self.fail_stop.engine_clock(self.actor.unreplicated_since());
        // The replica's newest is listed only while reads lie: after the lie, what the engine
        // has confirmed is all the judge needs.
        let replica = self.reads_lying.then(|| self.w.remote_newest()).flatten();
        let confirmed = self.actor.replicated().map(lsr_ltx::Txid::get);
        self.fail_stop.confirmed(replica, confirmed, settled);
        let rewound = |cause: Option<lsr_core::SnapshotCause>| {
            matches!(cause, Some(lsr_core::SnapshotCause::LocalRewound { .. }))
        };
        let booted_rewound = matches!(
            ended,
            TickEnd::Done(Tick::Ran { event: Event::Booted { cause }, .. }) if rewound(*cause)
        );
        self.fail_stop.rewind(
            booted_rewound || rewound(self.actor.pending_snapshot()),
            || self.w.newest_staged_stamp(),
            confirmed,
        );
        // Read only when it can matter: an age trip over a replica the judge sees whole.
        let unplaced = (matches!(trip, Some(lsr_core::Trip::UnreplicatedTooLong { .. }))
            && !self.fail_stop.behind())
        .then(|| self.w.unplaced_staged(&self.staged_at_start))
        .flatten();
        self.fail_stop.unplaced(unplaced);
        let judged = self
            .fail_stop
            .judge(trip, tick, bound, booted, unstaged_only);
        self.count_excused(excused);
        judged
    }

    /// Counts each exemption the judge used since it had excused `was`, under its own key.
    fn count_excused(&mut self, was: Excused) {
        let now = self.fail_stop.excused();
        if now.unread_wal > was.unread_wal {
            self.report.reach.bump("failstop.excused.unread_wal");
        }
        if now.lying_reads > was.lying_reads {
            self.report.reach.bump("failstop.excused.lying_reads");
        }
        if now.lie_hid > was.lie_hid {
            self.report.reach.bump("failstop.excused.lie_hid");
        }
        if now.unplaced_file > was.unplaced_file {
            self.report.reach.bump("failstop.excused.unplaced_file");
        }
        if now.rewind_snapshot > was.rewind_snapshot {
            self.report.reach.bump("failstop.excused.rewind_snapshot");
        }
        if now.earlier_bump > was.earlier_bump {
            self.report.reach.bump("failstop.excused.earlier_bump");
        }
    }

    /// When the replica changed while the judge thinks something is off it, restores
    /// `Latest` and compares it with the model's newest image. A restore that fails says the
    /// replica may not hold everything: the judge stays behind, which only makes it lenient. So
    /// does a restore that reached a transaction another writer's files taint: the newest state
    /// may be that writer's copy, which the engine cannot count as its own (`crate::taint`).
    fn fail_stop_caught_up(&mut self) -> Result<(), Violation> {
        let len = self.w.remote_recorder.len();
        if !self.fail_stop.behind() || len == self.fail_stop_seen {
            return Ok(());
        }
        self.fail_stop_seen = len;
        let want = image_digest(&self.w.model.newest_image());
        let span = self.w.taint.span(&self.w.remote_recorder);
        if let Ok((got, reached)) = restored_digest(&self.w.remote_raw, RestoreTarget::Latest)?
            && got == want
            && !span.is_some_and(|span| span.holds(reached))
        {
            let owed = self
                .actor
                .pending_snapshot()
                .is_some_and(crate::failstop::finds_commits)
                || !self.nothing_staged_waits();
            self.fail_stop.caught_up(want, owed);
        }
        Ok(())
    }

    /// Whether every level-0 file in staging ends at or before the replica's newest
    /// transaction: nothing staged waits to be uploaded (a staging put back from an older
    /// backup is behind it). A store that cannot be listed says nothing waits not.
    pub(super) fn nothing_staged_waits(&self) -> bool {
        let staged = match self.w.newest_staged() {
            Ok(staged) => staged.map(|info| info.key.range().max().get()),
            Err(_) => return false,
        };
        staged.is_none_or(|staged| {
            self.w
                .remote_newest()
                .is_some_and(|remote| staged <= remote)
        })
    }

    /// Something outside the engine is about to change the replica: the judge cannot tell
    /// which commits it took, so it is lenient until it next sees the replica whole.
    pub(super) fn fail_stop_outside(&mut self, op: &Op) {
        if matches!(op, Op::Remote(_) | Op::SecondWriter { .. }) {
            self.fail_stop.replica_changed_outside();
            self.fail_stop_seen = usize::MAX;
        }
    }

    /// Tells the judge of every commit the model gained since it last looked (the app's, a
    /// vacuum's, one inside a tick), dated at the start of the operation that made it: never
    /// later than the commit, so the age the judge measures is never short.
    ///
    /// Not the engine's own commits made in a checkpoint's tick (`checkpointed`), when they leave
    /// the image as it was: the checkpoint's write to restart the WAL changes no page, and the
    /// same tick stages the seal as a file that changes none (D81). Counted, it would date lag
    /// the replica can never clear while the store refuses uploads, since the judge only looks
    /// at the replica when it changes (D355). An app commit that rewrites the same bytes, and an
    /// engine commit made elsewhere (a drain), is still counted: the engine counts frames it
    /// has not staged, and a table that lacks page 1 counts its bump as a change.
    pub(super) fn fail_stop_commits(&mut self, checkpointed: bool) {
        let at = self.op_began;
        let new = self
            .w
            .model
            .commits()
            .get(self.fail_stop_commits..)
            .unwrap_or_default();
        // One at a time: a batch whose commits rewrite one image would count as a single change.
        for commit in new {
            let after = image_digest(&commit.image);
            let before = std::mem::replace(&mut self.fail_stop_image, after);
            if checkpointed && commit.engine && before == after {
                continue;
            }
            self.fail_stop.committed(
                at,
                at.unix_millis().saturating_sub(self.jumped),
                before,
                after,
            );
        }
        self.fail_stop_commits = self.w.model.commits().len();
    }

    /// The bound the engines of this run are built with.
    fn actor_bound(&self) -> std::time::Duration {
        lsr_core::MaxUnreplicatedAge::DEFAULT.get()
    }
}
