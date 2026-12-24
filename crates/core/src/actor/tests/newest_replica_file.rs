//! A boot whose staging directory holds no level-0 file continues from the replica's newest
//! level-0 file when the WAL still matches it.

use super::local::run;
use super::*;
use crate::identity::counter::build::{counter_page, empty_schema_page, schema_page};
use crate::store::WriteMode;

/// Caught up through transaction 2, then the staging directory is gone and a
/// new actor starts.
fn wiped() -> (Rig, Actor) {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2)]);
    rig.staging = Counting::default();
    (rig, Actor::new(cfg()))
}

fn newest_staged_file_key() -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::single(Txid::new(2).unwrap()))
}

#[test]
fn with_staging_gone_boot_continues_from_the_replicas_newest_staged_file() {
    let (mut rig, mut actor) = wiped();
    // Under one read's length, so the boot's one read of the file is the whole object.
    let size = Rig::files(&rig.remote, Level::ZERO)[0].size;
    assert!(size < 1 << 20, "{size}");
    let before = rig.remote.calls();
    let reads_before = rig.remote.reads_of(&newest_staged_file_key());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let calls = rig.remote.calls() - before;
    // The upload task's listing (one page per level), then one read of the newest file, which
    // verifies it and compares it with the WAL.
    let levels = u32::try_from(Level::ALL.len()).unwrap();
    assert_eq!(calls, levels + 1);
    assert_eq!(
        rig.remote.reads_of(&newest_staged_file_key()) - reads_before,
        1
    );
    rig.commit(3);
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
    assert_eq!(snapshots(&rig), vec![1]);
    assert_eq!(restored(&rig), 3);
}

#[test]
fn with_staging_gone_and_level_zero_retained_away_boot_is_a_first_sync() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    // Advance past a snapshot window so a maintenance level-9 snapshot (with no WAL origin)
    // covers transaction 2, then delete level 0 as retention does.
    let later = T0 + 86_400_000 + 10;
    rig.settle(&mut actor, later);
    assert!(
        Rig::files(&rig.remote, Level::SNAPSHOT)
            .iter()
            .any(|f| f.key.range().max().get() == 2)
    );
    let two = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(2).unwrap()));
    block_on(rig.remote.inner.delete(&[two])).unwrap();
    rig.staging = Counting::default();
    rig.wal.force_restart();
    // No level-0 file for the WAL to vouch for, and the database is not the
    // replica's state (its schema names no counter table): nothing
    // local tells these files from another writer's, so the boot stops.
    rig.db.write_page(pg(1), &empty_schema_page(PS));
    let mut actor = Actor::new(cfg());
    assert_eq!(
        rig.tick(&mut actor, later + 2),
        Tick::Stopped(StopCause::OtherWriter)
    );
    assert_eq!(actor.refused_through(), Some(Txid::new(2).unwrap()));
    // An operator's takeover through the replica's newest lets it snapshot.
    let mut actor = Actor::new(cfg());
    actor.remember_takeover(crate::TakeoverRecord::through(Txid::new(2).unwrap()));
    let boot = rig.tick(&mut actor, later + 3);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::FirstSync)
        })
    );
}

#[test]
fn with_staging_gone_a_wal_that_restarted_snapshots_as_a_staged_newest_staged_file_would() {
    let (mut rig, mut actor) = wiped();
    rig.wal.force_restart();
    rig.db.write_page(pg(1), &empty_schema_page(PS));
    // The WAL no longer holds the replica's newest file, so it cannot vouch
    // for it: a stop, until a takeover covers it.
    assert_eq!(
        rig.tick(&mut actor, T0 + 2),
        Tick::Stopped(StopCause::OtherWriter)
    );
    let mut actor = Actor::new(cfg());
    actor.remember_takeover(crate::TakeoverRecord::through(Txid::new(2).unwrap()));
    let boot = rig.tick(&mut actor, T0 + 3);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::GenerationChanged)
        })
    );
}

#[test]
fn with_staging_gone_a_replica_newest_staged_file_naming_another_transaction_stops_corrupt() {
    let (mut rig, mut actor) = wiped();
    // The newest staged file whose header names transaction 1 under key 2. The upload task's
    // read-back judges the newest key first, as it did before the newest staged file was read.
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let one = FileKey::snapshot(Txid::MIN);
    let bytes = block_on(rig.remote.inner.read(&one, 0, all)).unwrap();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&newest_staged_file_key(), ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    let seen = rig.follow(&mut actor, T0 + 2, 5);
    assert!(
        seen.iter()
            .any(|tick| super::degraded_by(tick, DegradedCause::RemoteCorrupt)),
        "{seen:?}"
    );
}

/// Staging is gone and the boot's one read of the replica's newest file comes back bad: the
/// boot fails on it and decides nothing, and the next one reads it well and continues.
#[test]
fn with_nothing_staged_a_bad_read_of_the_replicas_newest_file_fails_the_boot_and_no_more() {
    let (mut rig, mut actor) = wiped();
    rig.remote
        .other_bytes_on_read(newest_staged_file_key(), 1, vec![0x5a; 200]);
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        super::degraded_by(&boot, DegradedCause::RemoteCorrupt),
        "{boot:?}"
    );
    assert_eq!(rig.remote.reads_of(&newest_staged_file_key()), 1);
    let seen = rig.follow(&mut actor, T0 + 2, 10);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Booted { cause: None })),
        "{seen:?}"
    );
}

/// Caught up through transaction 2, then staging as an older backup of it holds it:
/// transaction 1 alone.
fn staging_put_back() -> Rig {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    // Staging holds transaction 1 alone: its copy of the replica's first file.
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let one_remote = FileKey::snapshot(Txid::MIN);
    let one_staged = FileKey::staged(Txid::MIN);
    let bytes = block_on(rig.remote.inner.read(&one_remote, 0, all)).unwrap();
    block_on(rig.staging.inner.delete(&[newest_staged_file_key()])).unwrap();
    block_on(async {
        let mut up = rig
            .staging
            .inner
            .begin_upload(&one_staged, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    assert_eq!(staged(&rig), vec![1]);
    rig
}

/// The replica is a transaction past the newest staged file, the WAL still holds that
/// transaction, and the boot's one read of its file comes back bad. That read says nothing of
/// whose file it is: the boot fails on it, where a stop for another writer would be final, and
/// the next one reads it well and continues.
#[test]
fn with_staging_behind_a_bad_read_of_the_replicas_newest_file_is_never_another_writer() {
    let mut rig = staging_put_back();
    rig.remote
        .other_bytes_on_read(newest_staged_file_key(), 1, vec![0x5a; 200]);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        super::degraded_by(&boot, DegradedCause::RemoteCorrupt),
        "{boot:?}"
    );
    assert_eq!(staged(&rig), vec![1]);
    let seen = rig.follow(&mut actor, T0 + 2, 10);
    no_stop(&seen);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Booted { cause: None })),
        "{seen:?}"
    );
}

/// Page `n`'s bytes, which no compressor shrinks.
fn noise(n: u32) -> Vec<u8> {
    let mut state = u64::from(n).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..PS.bytes())
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_be_bytes()[0]
        })
        .collect()
}

/// One read of a file the boot verifies.
const ONE_READ: u64 = 1 << 20;

/// [`wiped`] over a transaction 2 whose file is longer than one read; its size.
fn wiped_over_a_large_file() -> (Rig, Actor, u64) {
    let (mut rig, mut actor) = caught_up();
    let pages: Vec<_> = (1..=2_400).map(|n| (pg(n), noise(n))).collect();
    rig.wal.append_tx(&pages, nz(2_400));
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2)]);
    let size = Rig::files(&rig.remote, Level::ZERO)[0].size;
    assert!(size > ONE_READ, "{size}");
    rig.staging = Counting::default();
    (rig, Actor::new(cfg()), size)
}

/// The bytes read of the replica's newest file from the `from`th read on.
fn bytes_of_newest(rig: &Rig, from: usize) -> u64 {
    rig.remote
        .reads_from(&newest_staged_file_key(), from)
        .iter()
        .map(|(_, len)| len)
        .sum()
}

/// Staging is gone and the WAL holds no frame of the replica's newest file, since it restarted
/// or was removed: no page of that file can change what the boot decides, so a file that can be
/// the whole database is not downloaded for it. The boot reads its first piece and its header
/// once more. The database names no counter that could be compared with the file's.
#[test]
fn a_large_newest_file_the_wal_no_longer_holds_is_not_read_whole_at_boot() {
    for lose_the_wal in [FakeWal::force_restart, FakeWal::remove_file] {
        let (mut rig, mut actor, _) = wiped_over_a_large_file();
        lose_the_wal(&rig.wal);
        let mark = rig.remote.reads_made();
        let boot = rig.tick(&mut actor, T0 + 2);
        assert_eq!(
            event(&boot),
            Some(&Event::Booted {
                cause: Some(SnapshotCause::AheadOfReplica {
                    tip: Txid::new(2).unwrap()
                })
            })
        );
        let read = bytes_of_newest(&rig, mark);
        assert!(read <= ONE_READ + 100, "{read} bytes read");
    }
}

/// A redeploy: staging is gone, the WAL restarted, and both the replica's newest file, 2, and the
/// database hold the replicator's counter, at 5 and at `local`. The file is longer than one read
/// and short enough for the counter walk; its size.
fn redeployed_over_a_large_file(local: u32) -> (Rig, u64) {
    let (mut rig, mut actor) = caught_up();
    let mut pages = vec![(pg(1), schema_page(PS, 2)), (pg(2), counter_page(PS, 5))];
    pages.extend((3..=2_400).map(|n| (pg(n), noise(n))));
    rig.wal.append_tx(&pages, nz(2_400));
    rig.settle(&mut actor, T0 + 1);
    let size = Rig::files(&rig.remote, Level::ZERO)[0].size;
    assert!(
        size > ONE_READ && size <= crate::identity::COUNTER_FILE_BYTES,
        "{size}"
    );
    for (n, page) in &pages {
        rig.db.write_page(*n, page);
    }
    rig.db.write_page(pg(2), &counter_page(PS, local));
    rig.staging = Counting::default();
    rig.wal.force_restart();
    (rig, size)
}

/// Where that file ended in the WAL is in its first piece and its header. Its counter takes the
/// whole file: no checksum covered the piece, so the counter walk does not use it. Three reads.
#[test]
fn a_large_newest_file_that_holds_the_counter_is_read_whole_for_it() {
    let (mut rig, size) = redeployed_over_a_large_file(5);
    let mark = rig.remote.reads_made();
    let boot = rig.tick(&mut Actor::new(cfg()), T0 + 2);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::AheadOfReplica {
                tip: Txid::new(2).unwrap()
            })
        })
    );
    assert!(rig.uncompared.is_empty());
    assert_eq!(
        rig.remote.reads_from(&newest_staged_file_key(), mark),
        [(0, ONE_READ), (0, 100), (0, size)]
    );
}

/// The same file damaged, under an older copy of the database. The counter walk is the first to
/// read the file whole, and the boot fails on it, as it does when recovery meets the damage. Taken
/// for a file with no counter in it, the older copy would go up above the replica.
#[test]
fn damage_the_counter_walk_finds_in_the_newest_file_fails_the_boot() {
    let (mut rig, _) = redeployed_over_a_large_file(4);
    damage_halfway(&rig, &newest_staged_file_key());
    let seen = rig.follow(&mut Actor::new(cfg()), T0 + 2, 6);
    assert!(
        seen.iter()
            .any(|tick| super::degraded_by(tick, DegradedCause::RemoteCorrupt)),
        "{seen:?}"
    );
    assert!(rig.uncompared.is_empty());
    assert!(staged(&rig).is_empty());
    assert_eq!(ranges(&rig.remote), [(1, 1), (2, 2)]);
}

/// The same file with the WAL still holding it: the boot reads it whole, once, to compare it
/// with the WAL, and continues.
#[test]
fn a_large_newest_file_the_wal_still_holds_is_read_whole_once_at_boot() {
    let (mut rig, mut actor, size) = wiped_over_a_large_file();
    let mark = rig.remote.reads_made();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!(bytes_of_newest(&rig, mark), size);
}

/// The first read of the large file comes back with another WAL generation in its header, which
/// no checksum covers until the whole file is read. Taken at its word, the boot would find that
/// the WAL does not hold the file and snapshot above it. A second read of the header disagrees,
/// so the boot fails and runs again, and continues.
#[test]
fn one_wrong_header_read_of_a_large_newest_file_decides_nothing() {
    let (mut rig, mut actor, _) = wiped_over_a_large_file();
    let piece = ReadLen::new(u32::try_from(ONE_READ).unwrap()).unwrap();
    let mut wrong = block_on(rig.remote.inner.read(&newest_staged_file_key(), 0, piece)).unwrap();
    // The header's first WAL salt.
    wrong[64] ^= 1;
    rig.remote
        .other_bytes_on_read(newest_staged_file_key(), 1, wrong);
    let seen = rig.follow(&mut actor, T0 + 2, 10);
    no_stop(&seen);
    let booted = seen.iter().find_map(|tick| match event(tick) {
        Some(Event::Booted { cause }) => Some(*cause),
        Some(_) | None => None,
    });
    assert_eq!(booted, Some(None), "{seen:?}");
}

/// Transaction 3 waits in staging and the replica's newest file, 2, was pruned from it. The
/// boot needs only where file 2 ends in the WAL, which its header says.
#[test]
fn a_pending_file_above_a_pruned_newest_file_costs_one_header_read() {
    let mut rig = pending_above_a_missing_copy();
    assert_eq!(staged(&rig).last(), Some(&3));
    let mark = rig.remote.reads_made();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!(
        rig.remote.reads_from(&newest_staged_file_key(), mark),
        [(0, 100)]
    );
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
    assert_eq!(restored(&rig), 3);
}

/// The same with file 2's header unreadable on the replica: nothing says whether file 3 follows
/// it, so the boot waits, and deletes nothing it could not judge.
#[test]
fn a_pending_file_above_a_newest_file_that_does_not_read_stays_staged() {
    let mut rig = pending_above_a_missing_copy();
    super::witness::put_l0(&rig.remote.inner, 2, &[0x5a; 200]);
    let before = staged(&rig);
    let mut actor = Actor::new(cfg());
    let seen = rig.follow(&mut actor, T0 + 2, 6);
    assert!(
        seen.iter()
            .any(|tick| super::degraded_by(tick, DegradedCause::RemoteCorrupt)),
        "{seen:?}"
    );
    assert_eq!(staged(&rig), before);
}

/// The same with one bit of the WAL salts in file 2's header changed on the replica: the header
/// still decodes, and says that file 3 does not follow it. No checksum covers a header read on its
/// own, so only the whole file, which does not verify, may refuse file 3.
#[test]
fn a_replica_header_with_other_salts_refuses_no_pending_file() {
    let mut rig = pending_above_a_missing_copy();
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut bytes = block_on((rig.remote.inner).read(&newest_staged_file_key(), 0, all)).unwrap();
    // The first byte of the first salt.
    bytes[64] ^= 1;
    super::witness::put_l0(&rig.remote.inner, 2, &bytes);
    let before = staged(&rig);
    let mut actor = Actor::new(cfg());
    let seen = rig.follow(&mut actor, T0 + 2, 6);
    assert!(
        seen.iter()
            .any(|tick| super::degraded_by(tick, DegradedCause::RemoteCorrupt)),
        "{seen:?}"
    );
    assert_eq!(staged(&rig), before);
}

/// Staging put back from before the replica's newest file, over a WAL that restarted, under a
/// takeover record that lets the boot go on. The boot asks the replica for its page size, and
/// already holds the listing that names the newest files.
#[test]
fn a_boot_with_staging_behind_the_replica_lists_each_level_once() {
    let mut rig = staging_put_back();
    rig.wal.force_restart();
    let mut actor = Actor::new(cfg());
    actor.remember_takeover(crate::TakeoverRecord::through(Txid::new(2).unwrap()));
    let lists = rig.remote.lists();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::BehindRemote { local: Txid::MIN })
        })
    );
    assert_eq!(
        rig.remote.lists() - lists,
        u32::try_from(Level::ALL.len()).unwrap()
    );
}

/// Staging holds a file with a gap before it, which the boot drops once a takeover record
/// through the replica's newest file is durable. The record's reach comes from the boot's own
/// listing: two attempts, one before the record and one after, list each level once apiece.
#[test]
fn a_boot_that_drops_staged_files_lists_each_level_once_an_attempt() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    stage_held(&mut rig, &mut actor, &[3, 4], T0 + 1);
    let three = FileKey::staged(Txid::new(3).unwrap());
    block_on(rig.staging.inner.delete(&[three])).unwrap();
    assert_eq!(staged(&rig).last(), Some(&4));
    let lists = rig.remote.lists();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!(
        rig.takeover,
        Some(crate::TakeoverRecord::through(Txid::new(2).unwrap()))
    );
    assert_eq!(
        rig.remote.lists() - lists,
        2 * u32::try_from(Level::ALL.len()).unwrap()
    );
}

/// Transaction 3 waits in staging, which no longer holds 2, the replica's newest file.
fn pending_above_a_missing_copy() -> Rig {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    stage_held(&mut rig, &mut actor, &[3], T0 + 1);
    block_on(rig.staging.inner.delete(&[newest_staged_file_key()])).unwrap();
    rig
}

/// Changes one bit of the replica's `key` halfway from its header to its end.
fn damage_halfway(rig: &Rig, key: &FileKey) {
    let mut bytes = Vec::new();
    loop {
        let at = u64::try_from(bytes.len()).unwrap();
        let piece = block_on(rig.remote.inner.read(key, at, ReadLen::CHUNK)).unwrap();
        bytes.extend_from_slice(&piece);
        if u64::try_from(piece.len()).unwrap() < ReadLen::CHUNK.get() {
            break;
        }
    }
    let body = bytes.len().midpoint(lsr_ltx::HEADER_LEN);
    bytes[body] ^= 1;
    super::second_writer::put_whole(&rig.remote.inner, key, &bytes);
}

/// Restores the latest state.
fn latest(rig: &Rig) -> Result<MemSink, crate::restore::RestoreError> {
    let sink = MemSink::new();
    let target = RestoreTarget::Latest;
    block_on(restore(&rig.remote.inner, target, sink.clone())).map(|_| sink)
}

/// Starts over a replica whose newest file, `key`, is damaged where the start does not read it
/// (docs/decisions/D766.md). The start goes on: every commit reaches the replica, and the tasks
/// report no more than `reports`. A restore of the latest state is refused, naming the file, never
/// wrong. The next level-9 snapshot, within a day, makes it work again and ends the report, with no
/// operator.
fn a_start_passes_over_damage(mut rig: Rig, key: FileKey, reports: &[(Task, DegradedCause)]) {
    damage_halfway(&rig, &key);
    let reported = |actor: &Actor| -> Vec<(Task, DegradedCause)> {
        let cause = |task| actor.degraded(task).map(|degraded| (task, degraded.cause));
        TASKS.into_iter().filter_map(cause).collect()
    };

    let mut actor = Actor::new(cfg());
    no_stop(&run(&mut rig, &mut actor, T0 + 1_000, T0 + 30_000));
    rig.commit(40);
    no_stop(&run(&mut rig, &mut actor, T0 + 30_001, T0 + 60_000));
    let sent = ranges(&rig.remote).last().map(|(_, newest)| *newest);
    assert_eq!(staged(&rig).last().copied(), sent);
    assert_eq!(reported(&actor), reports);
    let Err(crate::restore::RestoreError::File { key: refused, .. }) = latest(&rig) else {
        panic!("the restore of the latest state was not refused for a file");
    };
    assert_eq!(refused, key);

    no_stop(&run(&mut rig, &mut actor, T0 + 86_000_000, T0 + 86_400_000));
    assert_eq!(restored(&rig), 40);
    assert_eq!(reported(&actor), []);
}

/// A later transaction's file: the first level-1 merge reads it, so maintenance reports it until
/// the snapshot.
#[test]
fn a_start_goes_on_past_damage_it_does_not_read_and_maintenance_reports_it() {
    let reports = [(Task::Maintenance, DegradedCause::RemoteCorrupt)];
    let two = newest_staged_file_key();
    a_start_passes_over_damage(pending_above_a_missing_copy(), two, &reports);
    let (rig, _, _) = wiped_over_a_large_file();
    rig.wal.force_restart();
    a_start_passes_over_damage(rig, two, &reports);
}

/// The replica's first snapshot, the only file it holds: no merge reads it, so nothing reports it,
/// as nothing does under Go.
#[test]
fn a_start_goes_on_past_damage_in_the_first_snapshot_and_nothing_reports_it() {
    let one = FileKey::snapshot(Txid::MIN);
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2], T0 + 1);
    block_on(rig.staging.inner.delete(&[FileKey::staged(Txid::MIN)])).unwrap();
    a_start_passes_over_damage(rig, one, &[]);

    let mut rig = Rig::new();
    let pages: Vec<_> = (1..=2_400).map(|n| (pg(n), noise(n))).collect();
    rig.wal.append_tx(&pages, nz(2_400));
    rig.settle(&mut Actor::new(cfg()), T0);
    assert_eq!(ranges(&rig.remote), [(1, 1)]);
    rig.staging = Counting::default();
    rig.wal.force_restart();
    a_start_passes_over_damage(rig, one, &[]);
}

/// The first snapshot of a larger database, under the copy of the whole database that a start
/// takes when the WAL no longer continues the replica. Above a snapshot of 16 MiB or more a restore
/// looks for such a copy and starts from it, so the latest state restores at once; Go's restore
/// always starts from the snapshot. Below that size the restore reads the snapshot and is refused.
#[test]
fn a_whole_copy_above_a_damaged_first_snapshot_restores_when_the_snapshot_is_large() {
    let one = FileKey::snapshot(Txid::MIN);
    for (pages, large) in [(28_000, false), (33_000, true)] {
        let mut rig = Rig::new();
        let database: Vec<_> = (1..=pages).map(|n| (pg(n), noise(n))).collect();
        rig.wal.append_tx(&database, nz(pages));
        no_stop(&run(&mut rig, &mut Actor::new(cfg()), T0, T0));
        let size = Rig::files(&rig.remote, Level::SNAPSHOT)[0].size;
        assert_eq!(size >= crate::plan::WHOLE_BASE_MIN_BYTES, large, "{size}");
        for (n, page) in &database {
            rig.db.write_page(*n, page);
        }
        rig.staging = Counting::default();
        rig.wal.force_restart();
        damage_halfway(&rig, &one);

        no_stop(&run(
            &mut rig,
            &mut Actor::new(cfg()),
            T0 + 1_000,
            T0 + 10_000,
        ));
        assert_eq!(ranges(&rig.remote), [(1, 1), (2, 2)]);
        match latest(&rig) {
            Ok(sink) => {
                assert!(large, "the restore did not read the snapshot");
                assert_eq!(sink.published().unwrap().page(2), Some(noise(2)));
            }
            Err(crate::restore::RestoreError::File { key: refused, .. }) => {
                assert_eq!((refused, large), (one, false));
            }
            Err(other) => panic!("{other:?}"),
        }
    }
}
