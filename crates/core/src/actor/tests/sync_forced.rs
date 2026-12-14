//! What makes a drain step the WAL when no commit is new (the `forced` condition of the sync
//! unit): a sync that failed stands until a step runs, and a drain must not end on it.

use super::*;

/// A drain after a sync that failed on a quiet WAL: the failure (a committed read that was
/// refused) stands, no commit is new, and the drain steps anyway, because a step with nothing new
/// is what clears the failure and lets the drain finish.
#[test]
fn a_drain_steps_over_a_failed_sync_though_no_commit_is_new() {
    let (mut rig, mut actor) = caught_up();
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    let failed = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { .. })),
        "{failed:?}"
    );
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 100_000)));
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { .. })),
        "{seen:?}"
    );
    assert_eq!(actor.degraded(Task::Sync), None, "{seen:?}");
}

/// A drain with nothing standing and no new commit does not step the WAL: a sync fault planted
/// for the next step is still there when the drain ends.
#[test]
fn a_drain_with_no_failure_and_no_new_commit_does_not_step() {
    let (mut rig, mut actor) = caught_up();
    rig.wal.inject(SourceOp::Sync, SourceError::FsyncFailed);
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 100_000)));
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { .. })),
        "{seen:?}"
    );
    assert_eq!(actor.degraded(Task::Sync), None, "{seen:?}");
    assert!(
        seen.iter().all(|t| !matches!(
            event(t),
            Some(Event::Degraded { .. } | Event::Retrying { .. })
        )),
        "{seen:?}"
    );
}
