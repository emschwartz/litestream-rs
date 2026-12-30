//! The database file replaced with its WAL left in place: the WAL continues the staged files, and
//! the driver's word ([`Actor::database_replaced`]) is all that says the pages below it are
//! another file's.

use super::local::{bound, down, is_local, run};
use super::*;

/// A replica caught up through transaction 2, the engine down, and another file at the path:
/// page 2 differs, and the application has committed on it into the same WAL.
fn replaced() -> Rig {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.db.write_page(pg(2), &vec![0x77; PS.bytes()]);
    rig.commit(3);
    rig
}

/// The first byte of page `n` in the replica's newest state.
fn newest(rig: &Rig, n: u32) -> u8 {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    sink.published().unwrap().page(n).unwrap()[0]
}

fn told() -> Actor {
    let mut actor = Actor::new(cfg());
    actor.database_replaced();
    actor
}

const BOOTED: Event = Event::Booted {
    cause: Some(SnapshotCause::DatabaseReplaced),
};

/// The boot snapshots the file that is there instead of staging its frames on the old file's
/// pages, and the driver's word is spent once that snapshot is staged.
#[test]
fn a_replaced_database_is_snapshotted_though_its_wal_continues() {
    let mut rig = replaced();
    let mut actor = told();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&BOOTED), "{boot:?}");
    assert!(actor.awaits_replacing_snapshot(), "nothing is staged yet");
    rig.settle(&mut actor, T0 + 2);
    assert!(!actor.awaits_replacing_snapshot());
    assert_eq!(newest(&rig, 2), 0x77);
    // One snapshot, and then the WAL is followed as ever.
    commit_and_settle(&mut rig, &mut actor, 4, T0 + 3);
    assert_eq!((newest(&rig, 1), newest(&rig, 2)), (4, 0x77));
    let kind = crate::SnapshotCauseKind::DatabaseReplaced;
    assert_eq!(actor.snapshots().get(kind), 1);
    assert_eq!(actor.snapshots().total(), 1);
}

/// The working folder's staged files gone too: the WAL vouches for the replica's newest file,
/// which is the old database's as well.
#[test]
fn a_replaced_database_with_nothing_staged_is_snapshotted() {
    let mut rig = replaced();
    rig.staging = Counting::default();
    let mut actor = told();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&BOOTED), "{boot:?}");
    rig.settle(&mut actor, T0 + 2);
    assert_eq!(newest(&rig, 2), 0x77);
}

/// A panic between the start and its snapshot: the engine built after it still knows.
#[test]
fn a_rebuilt_engine_still_snapshots_the_replaced_database() {
    let mut rig = replaced();
    let mut actor = told();
    rig.tick(&mut actor, T0 + 2);
    let mut actor = actor.rebuilt();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&BOOTED), "{boot:?}");
    rig.settle(&mut actor, T0 + 2);
    assert_eq!(newest(&rig, 2), 0x77);
}

/// A boot that needs a snapshot anyway keeps its own cause, and that snapshot answers.
#[test]
fn another_causes_snapshot_answers_the_replacement() {
    let mut rig = replaced();
    rig.wal.force_restart();
    rig.commit(4);
    let mut actor = told();
    let boot = rig.tick(&mut actor, T0 + 2);
    let own = Event::Booted {
        cause: Some(SnapshotCause::GenerationChanged),
    };
    assert_eq!(event(&boot), Some(&own), "{boot:?}");
    rig.settle(&mut actor, T0 + 2);
    assert!(!actor.awaits_replacing_snapshot());
    assert_eq!(newest(&rig, 2), 0x77);
}

/// With the store down past the bound a start stages from local state alone, which only
/// continues: over a replaced database it stages nothing until the replica was listed.
#[test]
fn a_replaced_database_stages_nothing_while_the_store_is_down() {
    let mut rig = replaced();
    let before = staged(&rig);
    down(&rig);
    let mut actor = told();
    let at = (T0 + 1_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 1_000, at.saturating_add(60_000));
    assert!(!is_local(&actor));
    assert_eq!(staged(&rig), before);
}

/// A copy smaller than the file it replaced: the WAL's commits count more pages than the file
/// holds, which only a checkpoint mends, and the snapshot must not wait for one that never comes.
#[test]
fn a_replaced_database_shorter_than_its_wal_says_is_snapshotted() {
    let mut rig = replaced();
    let whole = rig.db.page_count().unwrap();
    rig.db.set_page_count(1);
    assert!(rig.db.page_count().unwrap() < whole);
    let mut actor = told();
    rig.tick(&mut actor, T0 + 2);
    let short = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(
            event(&short),
            Some(Event::Retrying {
                fault: Fault::LocalIo,
                ..
            })
        ),
        "{short:?}"
    );
    rig.settle(&mut actor, T0 + 60_000);
    assert!(!actor.awaits_replacing_snapshot());
    assert_eq!(rig.db.page_count().unwrap(), whole);
}
