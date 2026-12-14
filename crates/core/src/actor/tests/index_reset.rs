//! A wal-index reset ahead of the WAL header (#26): SQLite restarted the log in
//! the index, and the header write that would follow (a truncate, a header
//! write, a recovery that read none) has not happened. The actor waits for the
//! next commit, drains, and runs no checkpoint on a proof the reset never gave.

use super::*;

/// The index after a restart in the index only: the next generation, no frame.
pub(super) fn reset(wal: &FakeWal) -> CommittedRead {
    let salts = wal.salts();
    let next = Salts {
        salt1: salts.salt1.wrapping_add(1),
        salt2: 77,
    };
    CommittedRead::new(lsr_wal::CommittedEnd::new(0, next, PS), 0, wal.epoch()).unwrap()
}

/// Checkpoints that a reset would make due were it to give a proof.
fn eager() -> ActorConfig {
    ActorConfig {
        checkpoint: CheckpointConfig {
            interval: Some(Duration::from_secs(1)),
            min_pages: NonZeroU32::new(1),
            truncate_pages: None,
        },
        ..cfg()
    }
}

fn caught_up_eager() -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(eager());
    rig.follow(&mut actor, T0, 50);
    (rig, actor)
}

fn retried_wal_moved(seen: &[Tick]) -> bool {
    seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Retrying {
                fault: Fault::WalMoved,
                ..
            })
        )
    })
}

#[test]
fn an_idle_database_under_a_reset_index_settles_with_no_checkpoint() {
    let (mut rig, mut actor) = caught_up_eager();
    rig.wal.script_committed(Some(reset(&rig.wal)));
    let checkpoints = rig.ck.calls().len();
    let seen = rig.follow(&mut actor, T0 + 60_000, 50);
    assert!(!retried_wal_moved(&seen), "{seen:?}");
    assert_eq!(rig.ck.calls().len(), checkpoints, "{seen:?}");
    let last = seen.last().unwrap();
    assert_eq!(next_of(last), Some(Next::OnWalChange), "{seen:?}");
    let (staging, remote, _) = rig.io();
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 70_000)),
        Some(&Event::Idle)
    );
    assert_eq!(rig.io().0, staging);
    assert_eq!(rig.io().1, remote);
}

#[test]
fn a_drain_under_a_reset_index_finishes() {
    let (mut rig, mut actor) = caught_up();
    rig.wal.script_committed(Some(reset(&rig.wal)));
    actor.begin_shutdown(actor.shutdown_deadline(ts(T0 + 10)));
    let seen = rig.follow(&mut actor, T0 + 10, 20);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { .. })),
        "{seen:?}"
    );
}

#[test]
fn a_commit_after_the_position_under_a_reset_index_is_a_snapshot() {
    let (mut rig, mut actor) = caught_up();
    // Committed and backfilled before the reset: only the database file holds it now.
    rig.commit(2);
    rig.wal.script_committed(Some(reset(&rig.wal)));
    let seen = rig.settle(&mut actor, T0 + 10);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Resnapshot(SnapshotCause::GenerationChanged))),
        "{seen:?}"
    );
}

/// The reset gives no read lock: a position the checkpoint protocol left unpinned
/// stays unpinned, so the header the next commit writes is an unproven restart.
#[test]
fn the_next_commit_after_a_reset_with_the_read_transaction_retaken_is_a_snapshot() {
    let (mut rig, mut actor) = caught_up();
    rig.wal.set_epoch(rig.wal.epoch().next());
    rig.wal.script_committed(Some(reset(&rig.wal)));
    rig.follow(&mut actor, T0 + 10, 20);
    rig.wal.script_committed(None);
    rig.wal.force_restart();
    rig.commit(2);
    let seen = rig.settle(&mut actor, T0 + 20);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Resnapshot(SnapshotCause::GenerationChanged))),
        "{seen:?}"
    );
}

/// Pinned through the reset by the same read transaction, the position proves the
/// restart the next commit makes, as it did before the reset.
#[test]
fn the_next_commit_after_a_reset_under_the_same_read_transaction_continues() {
    let (mut rig, mut actor) = caught_up();
    rig.wal.script_committed(Some(reset(&rig.wal)));
    rig.follow(&mut actor, T0 + 10, 20);
    rig.wal.script_committed(None);
    rig.wal.force_restart();
    rig.commit(2);
    let seen = rig.settle(&mut actor, T0 + 20);
    assert!(
        !seen
            .iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "{seen:?}"
    );
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Synced { files: 1 })),
        "{seen:?}"
    );
}

/// Boots under a reset index whose WAL file still holds the old header and frames, and runs the
/// actor, at the pace it asks for, until engine time passes `until`. Returns the ticks with
/// the time each ran at.
///
/// SQLite leaves that state only through a fault: a TRUNCATE checkpoint whose truncate failed
/// (it resets the index, then truncates the file), or a writer whose first header write failed
/// (it resets the index, then writes the header with its first frame). A RESTART checkpoint
/// alone resets nothing: the next writer does.
fn idle_under_a_reset_from_boot(
    rig: &mut Rig,
    until: i64,
    after_boot: impl FnOnce(&mut Actor),
) -> (Actor, Vec<(i64, Tick)>) {
    rig.wal.script_committed(Some(reset(&rig.wal)));
    let mut actor = Actor::new(cfg());
    let mut after_boot = Some(after_boot);
    let mut now = T0 + 2;
    let mut seen = Vec::new();
    let mut snapshots = 0_usize;
    // A loop of snapshots ends the run early: the caller's count says so.
    while now < until && snapshots < 5 {
        assert!(seen.len() < 20_000, "the clock stopped at {now}");
        let tick = rig.tick(&mut actor, now);
        if matches!(event(&tick), Some(Event::Booted { .. }))
            && let Some(run) = after_boot.take()
        {
            run(&mut actor);
        }
        snapshots = snapshots.saturating_add(usize::from(matches!(
            event(&tick),
            Some(Event::Resnapshot(_))
        )));
        let ran = now;
        now = match next_of(&tick) {
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::OnWalChange) => now.saturating_add(3_600_000),
            Some(Next::Now) | None => now,
        };
        seen.push((ran, tick));
    }
    (actor, seen)
}

fn resnapshots(seen: &[(i64, Tick)]) -> usize {
    seen.iter()
        .filter(|(_, tick)| matches!(event(tick), Some(Event::Resnapshot(_))))
        .count()
}

const DAY: i64 = 86_400_000;

/// The boot's snapshot is the only one: the daily snapshot comes due, finds no proof, and waits
/// for the next commit, reading nothing and staging nothing, on every wake after.
#[test]
fn an_idle_database_under_a_reset_index_is_snapshotted_at_most_once() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let snapshots = Rig::files(&rig.remote, Level::SNAPSHOT).len();
    let (actor, seen) = idle_under_a_reset_from_boot(&mut rig, 3 * DAY, |_| {});
    // The daily snapshot's step ran past its boundary and waited for the next commit.
    let waited = seen.iter().any(|(at, tick)| {
        *at >= DAY
            && matches!(
                event(tick),
                Some(Event::Maintained {
                    event: MaintainedEvent::Waiting { .. },
                    ..
                })
            )
    });
    assert!(waited, "the daily snapshot never came due");
    assert_eq!(resnapshots(&seen), 0, "snapshots after the boot's own");
    assert_eq!(ranges(&rig.remote).last(), Some(&(4, 4)));
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), snapshots);
    assert_eq!(actor.degraded(Task::Maintenance), None);
}

/// A snapshot of the database that is owed (the one a merge over a damaged input falls back to)
/// needs a proof, which a reset index never gives: it waits for the next commit and is taken
/// once then, and the replica stays restorable meanwhile.
#[test]
fn an_owed_snapshot_under_a_reset_index_is_taken_once_after_the_next_commit() {
    let (mut rig, actor) = super::rejected_snapshot::before_first_snapshot();
    drop(actor);
    let (mut actor, seen) = idle_under_a_reset_from_boot(&mut rig, 2 * DAY, |actor| {
        actor.engine.maintain.state.refuse_seed();
    });
    assert_eq!(resnapshots(&seen), 0);
    assert!(Rig::files(&rig.remote, Level::SNAPSHOT).is_empty());
    assert_eq!(actor.degraded(Task::Maintenance), None);
    rig.wal.script_committed(None);
    rig.wal.force_restart();
    rig.commit(2);
    let after = rig.follow(&mut actor, 2 * DAY, 400);
    let [snapshot] = Rig::files(&rig.remote, Level::SNAPSHOT)[..] else {
        panic!("exactly one level-9 snapshot after the commit: {after:?}");
    };
    let newest = ranges(&rig.remote).last().map(|range| range.1);
    assert_eq!(
        Some(snapshot.key.range().max().get()),
        newest,
        "the snapshot holds the commit"
    );
    assert_eq!(restored(&rig), 2, "a restore returns the commit's pages");
    assert_eq!(
        resnapshots(&after.into_iter().map(|tick| (0, tick)).collect::<Vec<_>>()),
        1,
        "the commit's own unproven restart is the only level-0 snapshot"
    );
}

/// A snapshot step under any other read leaves no memory behind: a generation change that a
/// restart the position cannot prove brings is snapshotted whatever the step before read.
#[test]
fn a_generation_change_outside_a_reset_index_still_takes_its_snapshot() {
    let (mut rig, mut actor) = caught_up();
    actor.request_snapshot();
    rig.settle(&mut actor, T0 + 10);
    assert_eq!(actor.engine.snapshot_read, None);
    rig.wal.set_epoch(rig.wal.epoch().next());
    rig.wal.force_restart();
    rig.commit(2);
    let seen = rig.settle(&mut actor, T0 + 20);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Resnapshot(SnapshotCause::GenerationChanged))),
        "{seen:?}"
    );
}
