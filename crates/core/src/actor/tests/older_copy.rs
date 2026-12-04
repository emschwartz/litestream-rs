//! A boot over a brand-new meta directory whose database is an older copy of the replica's:
//! the replicator's counter in it is below the replica's, so it is not the replica plus more and
//! the boot stops (`crate::identity`, `docs/decisions/D214.md`). The ordinary histories still
//! carry on: the database ahead of the replica, and one whose counter cannot be compared.

use super::*;
use crate::identity::counter::build::{counter_page, empty_counter_page, schema_page};
use crate::{SnapshotCauseKind, TakeoverRecord};

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

const TIP_SEQ: u32 = 5;

/// When the replica's newest file was written: the tick that staged it.
const TIP_WRITTEN: i64 = T0 + 1;

/// A replica through transaction 4 holding a six-page database in the shape SQLite's: page 1 the
/// schema naming the counter's root, page 2, which holds [`TIP_SEQ`]; pages 3 to 6 data. Then a
/// redeploy that loses the meta directory: staging empty, no takeover record, the WAL
/// restarted. The database file is the replica's state at 4, `written` after its newest file.
fn redeployed() -> Rig {
    redeployed_with(counter_page(PS, TIP_SEQ))
}

/// [`redeployed`] with `two` as page 2 of the replica's state (and of the file, to start with).
fn redeployed_with(two: Vec<u8>) -> Rig {
    let (mut rig, mut actor) = caught_up();
    let fill = |n: u8| vec![n; PS.bytes()];
    rig.wal.append_tx(
        &[
            (pg(1), schema_page(PS, 2)),
            (pg(4), fill(4)),
            (pg(5), fill(5)),
            (pg(6), fill(6)),
        ],
        nz(6),
    );
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.wal.append_tx(&[(pg(2), two.clone())], nz(6));
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.wal.append_tx(&[(pg(3), fill(0x33))], nz(6));
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.staging = Counting::default();
    rig.wal.force_restart();
    rig.db.set_page_count(6);
    rig.db.write_page(pg(1), &schema_page(PS, 2));
    rig.db.write_page(pg(2), &two);
    rig.db.write_page(pg(3), &fill(0x33));
    for n in 4..=6 {
        rig.db.write_page(pg(n), &fill(u8::try_from(n).unwrap()));
    }
    rig.wal.set_modified(Some(ts(T0 + 2)));
    rig
}

fn stops(rig: &mut Rig) {
    let mut actor = Actor::new(go_like());
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(4)));
    assert_eq!(actor.snapshots().get(SnapshotCauseKind::AheadOfReplica), 0);
}

fn carries_on(rig: &mut Rig) {
    let mut actor = Actor::new(go_like());
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), None);
    assert_eq!(actor.snapshots().get(SnapshotCauseKind::AheadOfReplica), 1);
}

/// The older copy: one data page and the counter are as the replica had them some commits ago,
/// the rest are its pages, and the file was copied after the replica's newest file (a copy tool
/// that sets the time anew). It reads as the replica minus commits, so it stops.
#[test]
fn an_older_copy_with_a_lower_counter_stops() {
    let mut rig = redeployed();
    rig.db.write_page(pg(2), &counter_page(PS, TIP_SEQ - 1));
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    stops(&mut rig);
}

/// A copy of a database that was never bumped has an empty counter table, which reads 0.
#[test]
fn an_older_copy_with_an_empty_counter_table_stops() {
    let mut rig = redeployed();
    rig.db.write_page(pg(2), &empty_counter_page(PS));
    stops(&mut rig);
}

/// The ordinary history (issue 329): the application wrote on after the replica's last upload,
/// so its counter is the replica's or higher. Both carry on with a snapshot above the replica.
#[test]
fn a_database_with_a_counter_at_or_above_the_replicas_carries_on() {
    for local in [TIP_SEQ, TIP_SEQ + 1] {
        let mut rig = redeployed();
        rig.db.write_page(pg(2), &counter_page(PS, local));
        rig.db.write_page(pg(3), &vec![0x44; PS.bytes()]);
        carries_on(&mut rig);
    }
}

/// The window the rule leaves: a backup taken after the replica's last counter bump, before
/// the commits that followed it, holds the replica's counter and older data, and carries on.
/// This test pins that: what a copy that late costs is in `docs/decisions/D214.md`.
#[test]
fn an_older_copy_taken_after_the_last_bump_carries_on() {
    let mut rig = redeployed();
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    carries_on(&mut rig);
}

/// No counter to read locally (the schema names none): the rule has no evidence and the two
/// older tests decide, as they did before.
#[test]
fn a_database_whose_schema_names_no_counter_is_judged_as_before() {
    let mut rig = redeployed();
    rig.db.write_page(pg(1), &vec![1; PS.bytes()]);
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    carries_on(&mut rig);
}

/// The counter's page is not a counter in the replica (its root moved): no evidence either.
#[test]
fn a_replica_whose_page_is_not_the_counter_gives_no_evidence() {
    let mut rig = redeployed_with(vec![9; PS.bytes()]);
    rig.db.write_page(pg(2), &counter_page(PS, TIP_SEQ - 1));
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    carries_on(&mut rig);
}

/// A takeover record short of the replica still stops whatever the counter says.
#[test]
fn a_takeover_record_short_of_the_replica_still_stops() {
    let mut rig = redeployed();
    let mut actor = Actor::new(go_like());
    actor.remember_takeover(TakeoverRecord::through(tx(2)));
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// The replica through transaction 4 as [`redeployed`] builds it, with the counter at
/// [`TIP_SEQ`], but the engine keeps its working folder (staging). While it is down the WAL is
/// removed and the database file holds `two` as page 2 (the counter's root) and `three` as
/// page 3, the rest as the replica has them.
fn kept_with(two: Vec<u8>, three: Vec<u8>) -> Rig {
    let rig = kept_until_down(two, three);
    rig.wal.remove_file();
    rig
}

/// [`kept_with`] with the WAL left as the engine left it.
fn kept_until_down(two: Vec<u8>, three: Vec<u8>) -> Rig {
    let (mut rig, mut actor) = caught_up();
    let fill = |n: u8| vec![n; PS.bytes()];
    rig.wal.append_tx(
        &[
            (pg(1), schema_page(PS, 2)),
            (pg(4), fill(4)),
            (pg(5), fill(5)),
            (pg(6), fill(6)),
        ],
        nz(6),
    );
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.wal
        .append_tx(&[(pg(2), counter_page(PS, TIP_SEQ))], nz(6));
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.wal.append_tx(&[(pg(3), fill(0x33))], nz(6));
    rig.settle(&mut actor, TIP_WRITTEN);
    rig.db.set_page_count(6);
    rig.db.write_page(pg(1), &schema_page(PS, 2));
    rig.db.write_page(pg(2), &two);
    rig.db.write_page(pg(3), &three);
    for n in 4..=6 {
        rig.db.write_page(pg(n), &fill(u8::try_from(n).unwrap()));
    }
    rig.wal.set_modified(Some(ts(T0 + 2)));
    rig
}

/// The first tick of a new engine: the boot.
fn boot(rig: &mut Rig, actor: &mut Actor) -> Tick {
    rig.tick(actor, T0 + 2)
}

/// Issue 541: the working folder is kept, the database is put back from an older copy and its
/// WAL removed while the engine is down. The copy's counter is below the replica's, so it is an
/// ancestor, not the replica plus more, and the start stops as a brand-new working folder's
/// does (`docs/decisions/D397.md`). Before, it took a `WalMissing` snapshot of the older state
/// as the newest. The walk reads at most four replica files and lists nothing more.
#[test]
fn an_older_copy_with_the_working_folder_kept_stops() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 2), vec![3; PS.bytes()]);
    let mut actor = Actor::new(go_like());
    let (reads, lists) = (rig.remote.reads.lock().unwrap().len(), rig.remote.lists());
    let tick = boot(&mut rig, &mut actor);
    assert_eq!(tick, Tick::Stopped(StopCause::OtherWriter));
    assert_eq!(actor.refused_through(), Some(tx(4)));
    // Staging still holds the counter's newest copy: the replica read is the boot's own read
    // of its newest level-0 file, and the listing is the boot's own.
    assert_eq!(rig.remote.reads.lock().unwrap().len() - reads, 1);
    assert_eq!(rig.remote.lists() - lists, BOOT_LISTS);
    assert!(rig.uncompared.is_empty());
}

/// The listings one boot makes: one per level.
const BOOT_LISTS: u32 = 10;

/// The same with the staged files that held the counter pruned, as they are once level 1 holds
/// them: the walk reads the replica's newest files, at most [`COUNTER_FILES`] reads more than
/// the boot makes anyway, and no listing more.
///
/// [`COUNTER_FILES`]: crate::identity::COUNTER_FILES
#[test]
fn an_older_copy_kept_stops_when_only_the_replica_holds_the_counter() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 2), vec![3; PS.bytes()]);
    let pruned: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max() < tx(4))
        .collect();
    assert!(!pruned.is_empty());
    block_on(rig.staging.inner.delete(&pruned)).unwrap();
    let mut actor = Actor::new(go_like());
    let (reads, lists) = (rig.remote.reads.lock().unwrap().len(), rig.remote.lists());
    let tick = boot(&mut rig, &mut actor);
    assert_eq!(tick, Tick::Stopped(StopCause::OtherWriter));
    let read = rig.remote.reads.lock().unwrap().len() - reads;
    assert!(
        (2..=1 + crate::identity::COUNTER_FILES).contains(&read),
        "{read} reads"
    );
    assert_eq!(rig.remote.lists() - lists, BOOT_LISTS);
}

/// A WAL in a new generation instead of none (a checkpoint by the application restarted it,
/// then it wrote): the same check, the same stop for an older copy, and no stop for the
/// ordinary history where the counter is the replica's.
#[test]
fn a_kept_start_over_a_new_wal_generation_checks_the_counter_too() {
    for (local, stops) in [(TIP_SEQ - 2, true), (TIP_SEQ, false)] {
        let mut rig = kept_until_down(counter_page(PS, local), vec![0x44; PS.bytes()]);
        rig.wal.force_restart();
        rig.wal.append_tx(&[(pg(6), vec![0x66; PS.bytes()])], nz(6));
        let mut actor = Actor::new(go_like());
        let tick = boot(&mut rig, &mut actor);
        if stops {
            assert_eq!(tick, Tick::Stopped(StopCause::OtherWriter));
        } else {
            assert_eq!(
                tick,
                Tick::Ran {
                    event: Event::Booted {
                        cause: Some(SnapshotCause::GenerationChanged)
                    },
                    next: Next::Now,
                }
            );
        }
    }
}

/// The ordinary history the check must not stop (BOOT-7, issue 316): the application's last
/// connection checkpointed its commits into the file and deleted the WAL. Its data is newer
/// than the replica's and its counter is the replica's, or one above after a bump.
#[test]
fn the_applications_last_close_with_the_working_folder_kept_carries_on() {
    for local in [TIP_SEQ, TIP_SEQ + 1] {
        let mut rig = kept_with(counter_page(PS, local), vec![0x44; PS.bytes()]);
        let mut actor = Actor::new(go_like());
        let tick = boot(&mut rig, &mut actor);
        assert_eq!(
            tick,
            Tick::Ran {
                event: Event::Booted {
                    cause: Some(SnapshotCause::WalMissing)
                },
                next: Next::Now,
            }
        );
        assert!(rig.uncompared.is_empty(), "{local}");
    }
}

/// An operator who answers the stop with `lsr trust-local` (a takeover record through the
/// replica's newest transaction) gets the snapshot the start took before.
#[test]
fn trust_local_answers_the_stop_for_an_older_copy_kept() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 2), vec![3; PS.bytes()]);
    let mut actor = Actor::new(go_like());
    actor.remember_takeover(TakeoverRecord::through(tx(4)));
    let tick = boot(&mut rig, &mut actor);
    assert!(
        matches!(
            tick,
            Tick::Ran {
                event: Event::Booted {
                    cause: Some(SnapshotCause::WalMissing)
                },
                ..
            }
        ),
        "{tick:?}"
    );
}

/// A database whose schema names no counter gives no evidence: the start goes on as before and
/// says so at debug level.
#[test]
fn a_kept_start_with_no_local_counter_carries_on_and_says_so() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 2), vec![3; PS.bytes()]);
    rig.db.write_page(pg(1), &vec![1; PS.bytes()]);
    let mut actor = Actor::new(go_like());
    let tick = boot(&mut rig, &mut actor);
    assert!(!matches!(tick, Tick::Stopped(_)), "{tick:?}");
    assert_eq!(rig.uncompared, [tx(4)]);
}

/// Nothing bumps the counter before the check reads it: the engine's own bump for a missing WAL
/// comes in the first sync after the boot, and neither SQLite's open nor the engine's writes
/// one before. So a copy only one bump behind still reads as below the replica and stops.
#[test]
fn an_older_copy_one_bump_behind_with_the_working_folder_kept_stops() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 1), vec![3; PS.bytes()]);
    let mut actor = Actor::new(go_like());
    assert_eq!(
        boot(&mut rig, &mut actor),
        Tick::Stopped(StopCause::OtherWriter)
    );
}

/// A disk that lies about the engine's WAL sync and then loses power drops frames the replica
/// already holds, the counter bump among them, while the database file never got it. The WAL's
/// header survives (it was synced when its generation began), so the boot finds a rewind
/// (`LocalRewound`) and snapshots, as before: it never reaches the counter check.
#[test]
fn a_lying_disk_that_loses_the_bump_frame_is_a_rewind_not_an_older_copy() {
    let mut rig = kept_until_down(counter_page(PS, TIP_SEQ - 1), vec![3; PS.bytes()]);
    let frames = rig.wal.committed().unwrap().end().offset().frame_index();
    rig.wal.lose_frames_from(frames - 2);
    let mut actor = Actor::new(go_like());
    let tick = boot(&mut rig, &mut actor);
    assert!(
        matches!(
            tick,
            Tick::Ran {
                event: Event::Booted {
                    cause: Some(SnapshotCause::LocalRewound { .. })
                },
                ..
            }
        ),
        "{tick:?}"
    );
    assert!(rig.uncompared.is_empty());
}
