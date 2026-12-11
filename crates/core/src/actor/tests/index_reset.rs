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

/// A boot under a reset index whose WAL file still holds the old generation's frames (a
/// RESTART checkpoint while the engine was down) snapshots once. The daily snapshot then has no
/// proof to build on until the next commit and waits for it; it neither reads the database nor
/// stages a file again.
#[test]
fn an_idle_database_under_a_reset_index_is_snapshotted_at_most_once() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.wal.script_committed(Some(reset(&rig.wal)));
    let mut actor = Actor::new(cfg());
    let mut now = T0 + 2;
    let mut seen = Vec::new();
    // Past the snapshot interval (a day), at the pace the actor asks for.
    while now < 3 * 86_400_000 && seen.len() < 400 {
        let tick = rig.tick(&mut actor, now);
        now = match next_of(&tick) {
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::OnWalChange) => now + 15_000,
            Some(Next::Now) | None => now,
        };
        seen.push(tick);
    }
    let snapshots = seen
        .iter()
        .filter(|tick| matches!(event(tick), Some(Event::Resnapshot(_))))
        .count();
    assert_eq!(snapshots, 0, "{snapshots} snapshots after the boot's own");
    assert_eq!(ranges(&rig.remote).last(), Some(&(4, 4)));
}
