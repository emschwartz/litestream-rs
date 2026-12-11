//! The checkpoint a sync step's decision asked for, and the wait after the write lock was busy.
//! They are apart from `actor.rs` because they run one task, whose state is the checkpoint gate
//! and the page checksum table, and share nothing else with the rest of the tick.

use super::*;
use crate::fault::role::{Local, Remote};

impl Actor {
    /// The checkpoint `decision` asked for, on the proof this tick's sync left.
    pub(super) async fn checkpoint_unit<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Local,
        R: Remote,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        proof: SyncedThrough,
        decision: Decision,
        mode: CheckpointMode,
        now: Timestamp,
    ) -> Tick {
        let done = checkpoint(
            proof,
            mode,
            &mut *env.wal,
            &mut *env.db,
            &mut self.engine.pages,
            &mut *env.ck,
            env.staging,
            &self.kept.cfg.checkpoint,
            self.engine.checkpoint.blocked().and_then(|was| was.bumped),
            env.clock,
        )
        .await;
        let run = match &done {
            Ok(done) => done.run,
            Err(failed) => failed.run,
        };
        let after = env.wal.committed().ok();
        self.kept.app.ours(after, run);
        let skips = self.engine.lock_busy.take();
        let done = match done {
            Ok(done) => done,
            Err(CheckpointFailed { fault, staged, .. }) => {
                self.took(staged);
                return self.fault(Task::Checkpoint, fault, now);
            }
        };
        let position = self.took(done.staged);
        if done.outcome == CheckpointOutcome::LockBusy {
            return self.lock_busy(skips, now);
        }
        let observed = Observed::of(now, &position, true);
        let (state, next) = after_checkpoint(
            self.engine.checkpoint,
            decision,
            &done.outcome,
            &observed,
            &self.kept.cfg.checkpoint,
        );
        self.engine.checkpoint = state;
        self.engine.gate = next;
        self.kept.tasks.get_mut(Task::Checkpoint).succeed();
        // An overtaken checkpoint did not look at the WAL again: SQLite's own word stands.
        let busy = match done.outcome {
            CheckpointOutcome::Busy | CheckpointOutcome::Blocked { .. } => true,
            CheckpointOutcome::Overtaken => run.is_some_and(|run| run.busy),
            CheckpointOutcome::HeldBack => {
                return self.ran(Event::CheckpointHeldBack { mode }, now);
            }
            CheckpointOutcome::LockBusy
            | CheckpointOutcome::NotRestarted
            | CheckpointOutcome::Restarted
            | CheckpointOutcome::Truncated => false,
        };
        if mode == CheckpointMode::Passive
            && matches!(
                done.outcome,
                CheckpointOutcome::Busy | CheckpointOutcome::NotRestarted
            )
        {
            self.note_own_frame(after.map(|read| read.end()));
        }
        self.ran(Event::Checkpointed { mode, busy }, now)
    }

    /// The write lock was busy when a checkpoint asked for its barrier, for the time after
    /// `skips` in a row before it: the checkpoint gate holds for [`lock_busy_wait`], capped
    /// at the retry interval. The checkpoint task counts no failure, so an application that
    /// is writing never backs the checkpoint off or degrades it.
    fn lock_busy(&mut self, skips: Option<NonZeroU32>, now: Timestamp) -> Tick {
        let skips = skips.map_or(NonZeroU32::MIN, |skips| skips.saturating_add(1));
        self.engine.lock_busy = Some(skips);
        let until = now.saturating_add(lock_busy_wait(skips, self.kept.cfg.retry_interval));
        self.engine.gate = Next::At(until);
        self.ran(Event::CheckpointDeferred { until }, now)
    }
}
