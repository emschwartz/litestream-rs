//! A boot over a brand-new meta directory is judged by the replicator's counter alone
//! (`crate::identity`, `docs/decisions/D609.md`): below the replica's, or no counter table at
//! all, is an older copy or another database and the boot stops; at or above it carries on with
//! a snapshot, and so does a counter that cannot be compared. A kept working folder over a lost
//! WAL is not checked: it follows the database file, as Go does.

use super::*;
use crate::identity::counter::build::{
    counter_page, empty_counter_page, empty_schema_page, schema_page,
};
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
    let mut actor = Actor::new(cfg());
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
    let mut actor = Actor::new(cfg());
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

/// A redeploy reads the replica's newest file for two questions, whether the WAL still holds it
/// and whether it holds the counter's page, and downloads it once for both.
#[test]
fn a_redeploy_reads_the_replicas_newest_file_once() {
    let mut rig = redeployed();
    let mark = rig.remote.reads_made();
    let boot = boot(&mut rig, &mut Actor::new(cfg()));
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::AheadOfReplica { tip: tx(4) })
        })
    );
    // The counter's page is in the file below it.
    assert_eq!(
        rig.remote.reads_from(&FileKey::staged(tx(4)), mark).len(),
        1
    );
    assert_eq!(
        rig.remote.reads_from(&FileKey::staged(tx(3)), mark).len(),
        1
    );
}

/// The snapshot above the replica holds the database as it is: the latest restore reads the
/// commits the replica never got,.
#[test]
fn the_snapshot_above_the_replica_restores_the_database_as_it_is() {
    let mut rig = redeployed();
    rig.db.write_page(pg(2), &counter_page(PS, TIP_SEQ + 1));
    rig.db.write_page(pg(3), &vec![0x44; PS.bytes()]);
    let mut actor = Actor::new(cfg());
    rig.follow(&mut actor, T0 + 2, 50);
    let page_three = |target| {
        let sink = MemSink::new();
        block_on(restore(&rig.remote.inner, target, sink.clone())).unwrap();
        sink.published().unwrap().page(3).unwrap()[0]
    };
    assert_eq!(page_three(RestoreTarget::Latest), 0x44);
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

/// Another database, or an empty one: its schema names no counter table, so it is not the
/// replica's database and the boot stops. So does a file with no pages at all.
#[test]
fn a_database_with_no_counter_table_stops() {
    let mut rig = redeployed();
    rig.db.write_page(pg(1), &empty_schema_page(PS));
    stops(&mut rig);
    let mut rig = redeployed();
    rig.wal.remove_file();
    rig.db.set_page_count(0);
    stops(&mut rig);
}

/// A schema page the walk does not understand gives no evidence: the boot carries on, says so,
/// and snapshots above the replica.
#[test]
fn a_database_whose_schema_cannot_be_read_gives_no_evidence() {
    let mut rig = redeployed();
    rig.db.write_page(pg(1), &vec![1; PS.bytes()]);
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    carries_on(&mut rig);
    assert_eq!(rig.uncompared, [tx(4)]);
}

/// A local read that fails while the boot reads the database's counter is a fault the boot
/// retries, not a counter that says nothing: carrying on would snapshot an older copy above the
/// replica (here, after an I/O error on a page read, the restart stops as it would without one).
#[test]
fn a_failed_read_of_the_local_counter_is_retried_never_taken_as_no_evidence() {
    let mut rig = redeployed();
    rig.db.write_page(pg(2), &counter_page(PS, TIP_SEQ - 1));
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    rig.db
        .inject(SourceOp::ReadPage, SourceError::Io(ErrorKind::Other));
    stops(&mut rig);
    assert!(rig.uncompared.is_empty());
}

/// The counter's page is not a counter in the replica (its root moved): no evidence either.
#[test]
fn a_replica_whose_page_is_not_the_counter_gives_no_evidence() {
    let mut rig = redeployed_with(vec![9; PS.bytes()]);
    rig.db.write_page(pg(2), &counter_page(PS, TIP_SEQ - 1));
    rig.db.write_page(pg(3), &vec![3; PS.bytes()]);
    carries_on(&mut rig);
}

/// The file below the replica's newest, which holds the counter's page, does not verify. A boot
/// answers for the newest file alone, so this one is no evidence.
#[test]
fn an_older_replica_file_that_does_not_verify_gives_no_evidence() {
    let mut rig = redeployed();
    super::witness::put_l0(&rig.remote.inner, 3, &[0x5a; 200]);
    carries_on(&mut rig);
    assert_eq!(rig.uncompared, [tx(4)]);
}

/// A takeover record short of the replica still stops whatever the counter says.
#[test]
fn a_takeover_record_short_of_the_replica_still_stops() {
    let mut rig = redeployed();
    let mut actor = Actor::new(cfg());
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

/// Issue 541, as Go treats it: the working folder is kept, the database is put back from an
/// older copy and its WAL removed while the engine is down. The start follows the database file
/// with a `WalMissing` snapshot, with no counter check and no request for one
/// (`docs/decisions/D609.md`). So does a WAL in a new generation instead of none.
#[test]
fn an_older_copy_with_the_working_folder_kept_follows_the_database_file() {
    let mut rig = kept_with(counter_page(PS, TIP_SEQ - 2), vec![3; PS.bytes()]);
    let mut actor = Actor::new(cfg());
    let mark = rig.remote.reads_made();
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
    // Only the boot's own read of the end of the replica's newest level-0 file.
    assert_eq!(rig.remote.reads_made() - mark, 1);
    assert!(rig.uncompared.is_empty());
    let mut rig = kept_until_down(counter_page(PS, TIP_SEQ - 2), vec![0x44; PS.bytes()]);
    rig.wal.force_restart();
    rig.wal.append_tx(&[(pg(6), vec![0x66; PS.bytes()])], nz(6));
    let tick = boot(&mut rig, &mut Actor::new(cfg()));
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

/// The ordinary history the check must not stop (BOOT-7, issue 316): the application's last
/// connection checkpointed its commits into the file and deleted the WAL. Its data is newer
/// than the replica's and its counter is the replica's, or one above after a bump.
#[test]
fn the_applications_last_close_with_the_working_folder_kept_carries_on() {
    for local in [TIP_SEQ, TIP_SEQ + 1] {
        let mut rig = kept_with(counter_page(PS, local), vec![0x44; PS.bytes()]);
        let mut actor = Actor::new(cfg());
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

/// A disk that lies about the engine's WAL sync and then loses power drops frames the replica
/// already holds, the counter bump among them, while the database file never got it. The WAL's
/// header survives (it was synced when its generation began), so the boot finds a rewind
/// (`LocalRewound`) and snapshots, as before: it never reaches the counter check.
#[test]
fn a_lying_disk_that_loses_the_bump_frame_is_a_rewind_not_an_older_copy() {
    let mut rig = kept_until_down(counter_page(PS, TIP_SEQ - 1), vec![3; PS.bytes()]);
    let frames = rig.wal.committed().unwrap().end().offset().frame_index();
    rig.wal.lose_frames_from(frames - 2);
    let mut actor = Actor::new(cfg());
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
