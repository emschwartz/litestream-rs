//! A staged file reaches the replica only with a witness bound to its bytes
//! (`crate::witness`): made by this process, or matched against the live WAL
//! at boot. A whole, valid file put in its place is refused.

use lsr_ltx::Encoder;

use super::*;
use crate::witness::Witnesses;

/// Rewrites staged `n` as a whole, valid LTX file under the same key and
/// header, with page 1 filled with `fill`: what a staging backup put back,
/// or any replacement that verifies, leaves. Returns its bytes.
fn replace_staged(rig: &Rig, n: u64, fill: u8) -> Vec<u8> {
    replace_staged_page(rig, n, 1, fill)
}

/// As [`replace_staged`], with page `pgno` filled instead.
fn replace_staged_page(rig: &Rig, n: u64, pgno: u32, fill: u8) -> Vec<u8> {
    let store = &rig.staging.inner;
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let bytes = block_on(store.read(&key, 0, all)).unwrap();
    let mut decoder = ReadDecoder::new(&bytes[..]);
    let mut pages = Vec::new();
    while let Some(event) = decoder.next_event().unwrap() {
        if let lsr_ltx::Event::Page(page) = event {
            let mut data = page.data().to_vec();
            if page.pgno() == pg(pgno) {
                data.fill(fill);
            }
            pages.push((page.pgno(), data));
        }
    }
    let header = *decoder.finish().unwrap().header();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for (pgno, data) in &pages {
        encoder.write_page(*pgno, data).unwrap();
    }
    let other = encoder.finish(None).unwrap().0;
    assert_ne!(other, bytes);
    block_on(async {
        let mut up = store
            .begin_upload(&key, ts(T0), crate::store::WriteMode::Replace)
            .await
            .unwrap();
        up.write(&other).await.unwrap();
        up.commit().await.unwrap();
    });
    other
}

/// Puts staged 2 under key 3: a whole, valid file, but one that starts where the file before
/// transaction 2 ended, not where the replica's file for 2 ended, so it does not chain.
fn misplace_staged_tail(rig: &Rig) {
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(4).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let two = block_on(rig.staging.inner.read(&key, 0, all)).unwrap();
    put_l0(&rig.staging.inner, 5, &relabelled(&two, 5));
}

/// Whether the replica's level-0 object that ends at `n` is `bytes`.
fn replica_holds(rig: &Rig, n: u64, bytes: &[u8]) -> bool {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .filter(|info| info.key.range().max().get() == n)
        .any(|info| {
            block_on(rig.remote.inner.read(&info.key, 0, all)).is_ok_and(|held| held == bytes)
        })
}

/// A file staged by this engine and replaced, while it waits for its upload,
/// by another valid file under the same key: the upload's own read does not
/// match the witness, the file is dropped like a lost one, and a snapshot
/// takes its place.
#[test]
fn a_staged_file_replaced_under_a_running_engine_is_never_uploaded() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2], T0 + 1);
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3)]);
    let other = replace_staged(&rig, 4, 0xEE);
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    no_stop(&seen);
    assert!(!replica_holds(&rig, 4, &other), "{seen:?}");
    assert!(seen.iter().any(|tick| matches!(
        event(tick),
        Some(Event::Resnapshot(SnapshotCause::NewestStagedFileUnreadable))
    )));
    // Maintenance may have compacted level 0 meanwhile.
    assert_eq!(restored(&rig), 2);
}

/// A plain crash with files pending in the live WAL: every one is witnessed
/// and uploaded with the bytes the engine before the crash staged.
#[test]
fn pending_files_in_the_live_wal_are_uploaded_as_staged() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let before: Vec<Vec<u8>> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| block_on(rig.staging.inner.read(&info.key, 0, all)).unwrap())
        .collect();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3), (4, 4), (5, 5)]);
    assert!(replica_holds(&rig, 4, &before[0]));
    assert!(replica_holds(&rig, 5, &before[1]));
    assert_eq!(snapshots(&rig), vec![2]);
}

/// A boot reads each pending staged file once: the bytes it reads from staging are the
/// pending files' own, not four reads each. The replica is empty here, so
/// every staged file is pending and the first is the whole database.
#[test]
fn a_boot_reads_each_pending_staged_file_once() {
    let mut rig = Rig::new();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    for n in [2, 3] {
        rig.commit(n);
        rig.settle(&mut actor, T0 + 1);
    }
    assert!(ranges(&rig.remote).is_empty());
    let pending = Rig::files(&rig.staging, Level::ZERO);
    assert_eq!(pending.len(), 4);
    let size: u64 = pending.iter().map(|info| info.size).sum();
    let reads: Vec<usize> = pending
        .iter()
        .map(|info| rig.staging.reads_of(&info.key))
        .collect();
    let before = rig.staging.read_bytes();
    let mut restarted = Actor::new(cfg());
    let boot = rig.tick(&mut restarted, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!(rig.staging.read_bytes() - before, size);
    for (info, before) in pending.iter().zip(reads) {
        assert_eq!(rig.staging.reads_of(&info.key) - before, 1, "{info:?}");
    }
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    let seen = rig.settle(&mut restarted, T0 + 2);
    no_stop(&seen);
    assert_eq!(restored(&rig), 3);
}

/// With a file the replica confirmed and staging no longer holds, the boot reads each
/// pending file once from staging, and the confirmed file once from the replica, for the
/// link the first pending file must follow.
#[test]
fn a_boot_after_a_confirmed_upload_reads_each_pending_staged_file_once() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    let staged = Rig::files(&rig.staging, Level::ZERO);
    assert_eq!(staged.len(), 2);
    let tail = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(3).unwrap()));
    let tail_reads = rig.remote.reads_of(&tail);
    let reads: Vec<usize> = staged
        .iter()
        .map(|info| rig.staging.reads_of(&info.key))
        .collect();
    let before = rig.staging.read_bytes();
    let mut restarted = Actor::new(cfg());
    let boot = rig.tick(&mut restarted, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let again: Vec<usize> = staged
        .iter()
        .zip(reads)
        .map(|(info, before)| rig.staging.reads_of(&info.key) - before)
        .collect();
    assert_eq!(again, vec![1, 1]);
    let size: u64 = staged.iter().map(|info| info.size).sum();
    assert_eq!(rig.staging.read_bytes() - before, size);
    // The listing verifies the replica's newest file, the pass reads it for its link and
    // the seed reads its header: none of them a read of staging.
    assert_eq!(rig.remote.reads_of(&tail) - tail_reads, 3);
}

/// A pending file that is torn, with a whole file after it, is never uploaded: the boot
/// reads it whole, finds it does not verify, and drops it with the file after it. The
/// WAL, which holds their frames, stages them again.
#[test]
fn a_torn_pending_file_is_not_uploaded_and_is_staged_again() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(4).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut torn = block_on(rig.staging.inner.read(&key, 0, all)).unwrap();
    torn.truncate(torn.len() / 2);
    put_l0(&rig.staging.inner, 4, &torn);
    let mut actor = Actor::new(cfg());
    // The boot's sweep meets the torn file first and doubts that one read, so the boot
    // retries before it goes on.
    rig.tick(&mut actor, T0 + 2);
    let seen = rig.settle(&mut actor, T0 + 1_002);
    no_stop(&seen);
    assert!(!replica_holds(&rig, 4, &torn));
    assert_eq!(restored(&rig), 3);
}

/// The replica's tail and the pending file were staged in a WAL generation
/// the application has since checkpointed away. The pending file holds
/// commits the application made, so it is uploaded as staged, as Go uploads
/// it, and the boot's snapshot (the generation changed) follows it.
#[test]
fn pending_files_from_a_gone_generation_are_uploaded_before_the_snapshot() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2], T0 + 1);
    rig.wal.force_restart();
    rig.commit(3);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::GenerationChanged)
        })
    );
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert!(ranges(&rig.remote).contains(&(4, 4)));
    assert_eq!(restored(&rig), 3);
}

/// The replica's newest level-0 object is torn and its staged copy, which
/// boot's listing would upload over it, does not chain to the file before it: the object stays as
/// listed and is confirmed, and the snapshot starts at the transaction after it, never the
/// listed one.
#[test]
fn a_refused_copy_of_a_torn_tail_leaves_the_listed_key_to_the_replica() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    assert_eq!(staged(&rig), vec![4, 5]);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut torn = block_on(rig.remote.inner.read(&key, 0, all)).unwrap();
    torn.truncate(torn.len() / 2);
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&key, ts(T0), crate::store::WriteMode::Replace)
            .await
            .unwrap();
        up.write(&torn).await.unwrap();
        up.commit().await.unwrap();
    });
    misplace_staged_tail(&rig);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::StagedUnverified {
                from: Txid::new(5).unwrap()
            })
        })
    );
    rig.settle(&mut actor, T0 + 2);
    assert!(replica_holds(&rig, 5, &torn));
    // The snapshot took 4 and 5, since the staged tail that never chained says nothing of a put
    // of 4 (the torn object keeps a full decode of every level-0 file from running here).
    assert!(
        ranges(&rig.remote).contains(&(6, 7)),
        "{:?}",
        ranges(&rig.remote)
    );
}

/// A torn tail behind a listing that lags and leaves its key out, its staged copy not
/// chaining to the file before it, so the boot refuses that copy. Only a read can tell the key is still on the replica; a
/// listing that left it out freed the key for the transactions committed since
/// ("transaction 16 covers commit 45 and then commit 57").
#[test]
fn a_tail_checkpointed_away_behind_a_lagging_listing_leaves_the_key_to_the_replica() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut torn = block_on(rig.remote.inner.read(&key, 0, all)).unwrap();
    torn.truncate(torn.len() / 2);
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&key, ts(T0), crate::store::WriteMode::Replace)
            .await
            .unwrap();
        up.write(&torn).await.unwrap();
        up.commit().await.unwrap();
    });
    rig.remote.hidden.lock().unwrap().push(key);
    misplace_staged_tail(&rig);
    rig.wal.force_restart();
    rig.commit(4);
    let mut actor = Actor::new(cfg());
    rig.tick(&mut actor, T0 + 2);
    rig.settle(&mut actor, T0 + 2);
    assert!(
        replica_holds(&rig, 5, &torn),
        "new content took the replica's key"
    );
}

/// The takeover kept before the boot drops a refused staged copy covers the replica's
/// newest key: reads that came back wrong judged that tail torn, so it is not the confirmed
/// position, and a record capped at the confirmed transaction stopped one short of it, so a
/// later boot refused the engine's own upload.
#[test]
fn the_takeover_before_a_refused_copy_drop_covers_a_torn_looking_tail() {
    // Enough wrong reads of the tail that every read the boot makes of it comes back wrong.
    const FLIPS: usize = 10;
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    for _ in 0..FLIPS {
        rig.remote.flip_next_read(key);
    }
    misplace_staged_tail(&rig);
    rig.wal.force_restart();
    rig.commit(4);
    let mut actor = Actor::new(go_like());
    rig.tick(&mut actor, T0 + 2);
    rig.settle(&mut actor, T0 + 2);
    let record = rig.takeover.expect("a takeover was kept before the drop");
    assert!(
        record.covers(Txid::new(5).unwrap()),
        "the record {record:?} stops short of the replica's newest key"
    );
}

/// Every staged file's bytes, by transaction.
fn staged_bytes(rig: &Rig) -> Vec<(u64, Vec<u8>)> {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| {
            let bytes = block_on(rig.staging.inner.read(&info.key, 0, all)).unwrap();
            (info.key.range().max().get(), bytes)
        })
        .collect()
}

/// A crash with the first snapshot staged and not yet uploaded: the boot
/// checks it whole against the live WAL and database file and uploads it
/// as staged, with no snapshot of its own.
#[test]
fn a_pending_snapshot_the_wal_proves_is_uploaded_as_staged() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.settle(&mut actor, T0);
    assert_eq!(ranges(&rig.remote), vec![]);
    let before = staged_bytes(&rig);
    assert_eq!(before.len(), 2, "the bridge and its cap");
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 1);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, T0 + 1);
    no_stop(&seen);
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3)]);
    assert!(replica_holds(&rig, 2, &before[0].1));
    assert_eq!(restored(&rig), 1);
}

/// The same crash, but the application then commits a page the snapshot
/// took from the database file: the snapshot is still uploaded as staged,
/// the replica gets exactly one, and the commit follows it.
#[test]
fn a_pending_snapshot_is_uploaded_as_staged_when_the_application_has_committed_since() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.settle(&mut actor, T0);
    let before = staged_bytes(&rig);
    rig.wal.append_tx(&[(pg(2), vec![9; PS.bytes()])], nz(3));
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 1);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, T0 + 1);
    no_stop(&seen);
    assert!(replica_holds(&rig, 2, &before[0].1));
    assert_eq!(snapshots(&rig), vec![2]);
    assert_eq!(ranges(&rig.remote).first(), Some(&(1, 2)));
    assert_eq!(restored_page(&rig, 2), 9);
}

/// `bytes` re-encoded as the file for transaction `n`, pages and the rest of
/// the header unchanged.
pub(super) fn relabelled(bytes: &[u8], n: u64) -> Vec<u8> {
    let mut decoder = ReadDecoder::new(bytes);
    let mut pages = Vec::new();
    while let Some(event) = decoder.next_event().unwrap() {
        if let lsr_ltx::Event::Page(page) = event {
            pages.push((page.pgno(), page.data().to_vec()));
        }
    }
    let mut fields = decoder.finish().unwrap().header().fields();
    fields.txids = TxidRange::single(Txid::new(n).unwrap());
    let mut encoder = Encoder::new(Vec::new(), lsr_ltx::Header::new(fields).unwrap()).unwrap();
    for (pgno, data) in &pages {
        encoder.write_page(*pgno, data).unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// A power loss under `synchronous=NORMAL` dropped the frames of a staged,
/// unpublished transaction: SQLite's committed end is back before them,
/// although they still sit in the file and verify. The staged file holds a
/// commit the application made and the disk lost; it is uploaded as staged,
/// as Go uploads it, and the boot's snapshot of the database follows.
#[test]
fn a_staged_file_the_disk_lost_the_frames_of_is_uploaded_before_the_snapshot() {
    let (mut rig, mut actor) = caught_up();
    let before = rig.wal.committed_end();
    stage_held(&mut rig, &mut actor, &[2], T0 + 1);
    let pending = staged_bytes(&rig);
    let two = pending.iter().find(|(n, _)| *n == 4).unwrap().1.clone();
    // The wal-index after recovery: the commit of transaction 2 is gone.
    let read = CommittedRead::new(before, 0, rig.wal.epoch()).unwrap();
    rig.wal.script_committed(Some(read));
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(
            event(&boot),
            Some(Event::Booted {
                cause: Some(SnapshotCause::LocalRewound { .. })
            })
        ),
        "{boot:?}"
    );
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert!(replica_holds(&rig, 4, &two));
    assert_eq!(snapshots(&rig), vec![2, 5]);
}

/// Writes `bytes` under level-0 key `n` in `store`, replacing what is there.
pub(super) fn put_l0(store: &MemStore, n: u64, bytes: &[u8]) {
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()));
    block_on(async {
        let mut up = store
            .begin_upload(&key, ts(T0), crate::store::WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

/// A pending file must start where the file before it ended. One that
/// names the next transaction but whose range starts further on (here the
/// file for transaction 4, put back under transaction 3) skips a commit,
/// though the WAL holds every page of its own range: it is refused, and the
/// WAL stages the skipped commit again.
#[test]
fn a_pending_file_that_skips_a_range_is_refused() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    stage_held(&mut rig, &mut actor, &[3, 4], T0 + 1);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let four = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(6).unwrap()));
    let bytes = block_on(rig.staging.inner.read(&four, 0, all)).unwrap();
    block_on(rig.staging.inner.delete(&[four])).unwrap();
    let skipping = relabelled(&bytes, 5);
    put_l0(&rig.staging.inner, 5, &skipping);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert!(!replica_holds(&rig, 5, &skipping));
    assert_eq!(restored(&rig), 4);
}

/// A pending snapshot that reaches exactly as far as the replica's newest
/// file (an operator's snapshot with nothing committed since) is the same
/// state, not an earlier one: it is proven and uploaded as staged.
#[test]
fn a_pending_snapshot_as_far_as_the_replicas_newest_is_uploaded() {
    let (mut rig, mut actor) = caught_up();
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    actor.request_snapshot();
    rig.settle(&mut actor, T0 + 1);
    let pending = staged_bytes(&rig);
    let (n, snapshot) = pending.last().unwrap().clone();
    assert_eq!(n, 4);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert!(replica_holds(&rig, 4, &snapshot));
}

/// `bytes` re-encoded with `edit` applied to every page and then `fields`.
fn reencoded(
    bytes: &[u8],
    mut fields_edit: impl FnMut(&mut lsr_ltx::HeaderFields),
    extra: &[(PageNo, Vec<u8>)],
) -> Vec<u8> {
    let mut decoder = ReadDecoder::new(bytes);
    let mut pages = Vec::new();
    while let Some(event) = decoder.next_event().unwrap() {
        if let lsr_ltx::Event::Page(page) = event {
            pages.push((page.pgno(), page.data().to_vec()));
        }
    }
    pages.extend_from_slice(extra);
    pages.sort_by_key(|(pgno, _)| *pgno);
    let mut fields = decoder.finish().unwrap().header().fields();
    fields_edit(&mut fields);
    let mut encoder = Encoder::new(Vec::new(), lsr_ltx::Header::new(fields).unwrap()).unwrap();
    for (pgno, data) in &pages {
        encoder.write_page(*pgno, data).unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// A pending file that neither starts where the file before it ended nor
/// at the live generation's first frame is refused, whatever it holds: here
/// an incremental filled out to every page, each the database's.
#[test]
fn a_full_file_that_neither_follows_nor_starts_the_generation_is_refused() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    stage_held(&mut rig, &mut actor, &[3, 4], T0 + 1);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let four = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(6).unwrap()));
    let bytes = block_on(rig.staging.inner.read(&four, 0, all)).unwrap();
    block_on(rig.staging.inner.delete(&[four])).unwrap();
    let rest: Vec<(PageNo, Vec<u8>)> = (2..=3)
        .map(|n| (pg(n), vec![u8::try_from(n).unwrap(); PS.bytes()]))
        .collect();
    let full = reencoded(
        &bytes,
        |fields| fields.txids = TxidRange::single(Txid::new(5).unwrap()),
        &rest,
    );
    put_l0(&rig.staging.inner, 5, &full);
    let mut actor = Actor::new(cfg());
    rig.tick(&mut actor, T0 + 2);
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert!(!replica_holds(&rig, 5, &full));
    assert_eq!(restored(&rig), 4);
}

/// A WAL restart is no rewrite: staged files of the old generation that are still in staging
/// below a newest file that matches the live WAL are not compared with it, so an ordinary boot
/// takes no snapshot.
#[test]
fn staged_files_of_an_earlier_generation_below_a_matching_newest_cost_no_snapshot() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.wal.force_restart();
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 2);
    assert_eq!(staged(&rig), vec![4, 5]);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 3);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
}

/// The first byte of page `pgno` in the replica's newest state.
fn restored_page(rig: &Rig, pgno: u32) -> u8 {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    sink.published().unwrap().page(pgno).unwrap()[0]
}

/// A power loss on a disk that lies about the engine's WAL barrier drops the frames of the
/// replica's newest file (still in staging) and of the pending file after it. The application
/// comes back and writes other bytes into the first file's frames, then the second job again
/// verbatim. The newest staged file matches the WAL, but the file below it does not: the
/// boot compares it too, takes a snapshot, and a restore returns what the database holds.
#[test]
fn a_staged_file_below_the_newest_that_the_wal_rewrote_costs_a_snapshot() {
    let (mut rig, mut actor) = caught_up();
    let kept = rig.wal.committed_end().frame_count();
    rig.wal.append_tx(&[(pg(2), vec![0xA0; PS.bytes()])], nz(3));
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3), (4, 4)]);
    let job = [(pg(1), vec![0xC0; PS.bytes()])];
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    rig.wal.append_tx(&job, nz(3));
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(staged(&rig).last(), Some(&5));
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3), (4, 4)]);
    rig.wal.lose_frames_from(kept);
    rig.wal.append_tx(&[(pg(2), vec![0xB0; PS.bytes()])], nz(3));
    rig.wal.append_tx(&job, nz(3));
    let mut actor = Actor::new(cfg());
    rig.tick(&mut actor, T0 + 2);
    let seen = rig.settle(&mut actor, T0 + 2);
    no_stop(&seen);
    assert_eq!(
        (restored_page(&rig, 1), restored_page(&rig, 2)),
        (0xC0, 0xB0)
    );
    // The snapshot answered the rewrite: the next boot over the same staged files takes none.
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 3);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
}

/// A replica outage longer than the witness cap: the engine stops staging at
/// the cap and holds its position (the WAL keeps the frames) instead of
/// staging a file no token vouches for, which the uploader would refuse and a
/// snapshot would replace. When the replica returns, the pending files drain,
/// staging resumes from the held position, and nothing is snapshotted.
#[test]
fn a_replica_outage_past_the_witness_cap_holds_the_position_and_costs_no_snapshot() {
    let (mut rig, mut actor) = caught_up();
    let cap = crate::witness::MAX_WITNESSED;
    // The last commit's byte appears nowhere else, so restoring it proves it reached the replica.
    let mut commits: Vec<u8> = (0..cap.saturating_add(5))
        .map(|n| u8::try_from(n % 200).unwrap().saturating_add(2))
        .collect();
    commits.push(255);
    stage_held(&mut rig, &mut actor, &commits, T0 + 1);
    assert!(staged(&rig).len() <= cap, "{} staged", staged(&rig).len());
    assert!(actor.engine.witnesses.len() <= cap);
    let last = *commits.last().unwrap();
    let mut seen = Vec::new();
    let mut now = T0 + 10_000;
    while restored(&rig) != last {
        let more = rig.follow(&mut actor, now, 20_000);
        assert!(!more.is_empty());
        seen.extend(more);
        now = now.saturating_add(10_000);
        assert!(now < T0 + 10_000_000, "never drained: {:?}", seen.last());
    }
    no_stop(&seen);
    assert_eq!(restored(&rig), last);
    assert!(
        !seen.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Resnapshot(_) | Event::Booted { .. })
        )),
        "{:?}",
        seen.iter()
            .filter(|tick| matches!(event(tick), Some(Event::Resnapshot(_))))
            .collect::<Vec<_>>()
    );
}

/// Staging held at the witness cap is reported on the sync task as `PendingCapReached`, dated
/// from the first step it held, while new commits stay in the WAL. The report ends as soon as
/// uploads make room, before the next step stages (`docs/decisions/D403.md`).
#[test]
fn staging_held_at_the_cap_is_reported_until_the_backlog_drains_below_it() {
    let (mut rig, mut actor) = caught_up();
    let cap = crate::witness::MAX_WITNESSED;
    let fill = |n: usize| u8::try_from(n % 200).unwrap().saturating_add(2);
    // Room for one more tick's files: the step after these still stages.
    let below: Vec<u8> = (0..cap.saturating_sub(MOST_STAGED_PER_TICK))
        .map(fill)
        .collect();
    stage_held(&mut rig, &mut actor, &below, T0 + 1);
    assert_eq!(actor.degraded(Task::Sync), None, "below the cap");
    rig.commit(2);
    rig.settle(&mut actor, T0 + 2);
    assert!(!actor.staging_has_room(), "the last step filled the cap");
    assert_eq!(actor.degraded(Task::Sync), None, "no step has held yet");
    let staged_before = staged(&rig).len();
    for (n, now) in [(3, T0 + 3), (4, T0 + 4)] {
        rig.commit(n);
        rig.settle(&mut actor, now);
        let held = actor.degraded(Task::Sync);
        assert_eq!(
            held.map(|held| (held.cause, held.since)),
            Some((DegradedCause::PendingCapReached, ts(T0 + 3))),
            "{held:?}"
        );
    }
    assert_eq!(
        staged(&rig).len(),
        staged_before,
        "the held commits stayed in the WAL"
    );
    let mut now = T0 + 10_000;
    while actor.degraded(Task::Sync).is_some() {
        assert!(!actor.staging_has_room(), "reported with room to stage");
        rig.tick(&mut actor, now);
        now = now.saturating_add(1_000);
        assert!(now < T0 + 10_000_000, "never drained");
    }
    assert!(actor.staging_has_room());
}

/// A staging directory holding more pending files than the witness cap (left
/// by Go, which has no cap): boot witnesses up to the
/// cap and deletes the rest as it deletes a file the WAL does not vouch for.
/// The WAL still holds their frames, so they are staged again once uploads
/// make room, and nothing is snapshotted.
#[test]
fn pending_files_past_the_cap_at_boot_are_regenerated_from_the_wal() {
    let (mut rig, mut actor) = caught_up();
    let cap = crate::witness::MAX_WITNESSED;
    let fill = |n: usize| u8::try_from(n % 200).unwrap().saturating_add(2);
    let first: Vec<u8> = (0..cap).map(fill).collect();
    stage_held(&mut rig, &mut actor, &first, T0 + 1);
    // Forget the tokens, so staging goes past the cap as it would without them.
    actor.engine.witnesses = Witnesses::new();
    let more: Vec<u8> = (0..10).map(fill).chain([255]).collect();
    stage_held(&mut rig, &mut actor, &more, T0 + 1);
    let pending = staged(&rig).len().saturating_sub(1);
    assert!(pending > cap, "{pending} pending");
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert!(actor.engine.witnesses.len() <= cap);
    assert!(staged(&rig).len() <= cap.saturating_add(1));
    let mut seen = Vec::new();
    let mut now = T0 + 10_000;
    while restored(&rig) != 255 {
        seen.extend(rig.follow(&mut actor, now, 20_000));
        now = now.saturating_add(10_000);
        assert!(now < T0 + 10_000_000, "never drained: {:?}", seen.last());
    }
    no_stop(&seen);
    assert!(
        !seen
            .iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "a snapshot was taken"
    );
}

/// One read of a pending file that answers with another valid file, one that does not start
/// where the file before it ended (a lying read; the stored bytes are the engine's): the
/// boot's pass refuses the file and a second pass accepts it. Passes that disagree prove
/// nothing, so the boot deletes nothing and retries (`LocalIo`); the next boot reads the
/// stored bytes and uploads them.
#[test]
fn witness_passes_that_disagree_retry_the_boot() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let stored = block_on(rig.staging.inner.read(&key, 0, all)).unwrap();
    let before = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(4).unwrap()));
    let two = block_on(rig.staging.inner.read(&before, 0, all)).unwrap();
    // The pass's read of the file is the boot's first from its start.
    rig.staging.other_bytes_on_read(key, 1, relabelled(&two, 5));
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(
            event(&boot),
            Some(Event::Retrying {
                fault: Fault::LocalIo,
                ..
            })
        ),
        "{boot:?}"
    );
    assert_eq!(rig.staging.reads_of(&key), 2, "the boot ran two passes");
    assert_eq!(staged(&rig), vec![4, 5], "the boot deleted nothing");
    let seen = rig.settle(&mut actor, T0 + 1_002);
    no_stop(&seen);
    assert!(replica_holds(&rig, 5, &stored));
}

/// Pending files 2 and 3 staged and held; the boot's one read of staged 3 answers with
/// another valid file, the stored bytes untouched. Returns the rig, the boot's first
/// tick, the boot's later ticks and the stored bytes of 3.
fn boot_with_one_lying_read() -> (Rig, Tick, Vec<Tick>, Vec<u8>) {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let stored = block_on(rig.staging.inner.read(&key, 0, all)).unwrap();
    let other = replace_staged(&rig, 5, 0xEE);
    put_l0(&rig.staging.inner, 5, &stored);
    rig.staging.other_bytes_on_read(key, 1, other);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(rig.staging.reads_of(&key), 1, "the boot read the file once");
    assert_eq!(staged(&rig), vec![4, 5], "the boot deleted nothing");
    let seen = rig.settle(&mut actor, T0 + 1_002);
    (rig, boot, seen, stored)
}

/// The boot reads the newest staged file once, and recovery judges its pages from that read.
/// One lie there (a whole, valid file with another page) makes its last page disagree with
/// the WAL's, and a boot that believed it snapshotted (`LastPageMismatch`) on one read. That
/// read is doubted: the boot fails with `StagedLost`, the next boot reads the stored bytes,
/// continues without a snapshot and uploads them. A lie that tears the file is the pass's own
/// suspect (`one_bad_read_of_a_staged_file_at_boot_drops_nothing`).
#[test]
fn one_lying_read_of_the_newest_staged_pages_retries_the_boot() {
    let (rig, boot, seen, stored) = boot_with_one_lying_read();
    let retried = matches!(
        event(&boot),
        Some(Event::Retrying {
            fault: Fault::StagedLost,
            ..
        })
    );
    assert!(retried, "{boot:?}");
    no_stop(&seen);
    let booted = seen.iter().find_map(|tick| match event(tick) {
        Some(Event::Booted { cause }) => Some(*cause),
        Some(_) | None => None,
    });
    assert_eq!(booted, Some(None), "the next boot continues: {seen:?}");
    assert!(replica_holds(&rig, 5, &stored));
}

/// Staged 4, 5 and 6 over a replica that holds through 3. A test then makes the boot's one read
/// of the newest file left answer with another valid file, whose last page disagrees with the
/// WAL's: on its own that makes the boot doubt the read (`StagedLost`).
fn staged_4_5_6() -> Rig {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3, 4], T0 + 1);
    assert_eq!(staged(&rig), vec![4, 5, 6]);
    rig
}

/// A boot that deleted staged files already has the reason for its snapshot: the one read of
/// the newest file left that disagrees with the WAL is not doubted on top of it. Here 5 stays
/// torn on the second boot's read, so it goes with 6, and the read of 4 lies.
#[test]
fn a_boot_that_dropped_a_torn_file_does_not_doubt_the_newest_read_left() {
    let mut rig = staged_4_5_6();
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(4).unwrap()));
    tear(&rig, 5, truncated);
    let mut actor = Actor::new(cfg());
    let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
    let other = replace_staged(&rig, 4, 0xEE);
    let nth = rig.staging.reads_of(&key) + 1;
    rig.staging.other_bytes_on_read(key, nth, other);
    let boot = rig.tick(&mut actor, again);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        }),
        "{boot:?}"
    );
    assert_eq!(staged(&rig), vec![4]);
}

/// As above for a pending file the boot refuses (it does not follow the one before it) rather
/// than one it drops as torn: the refusal explains the snapshot, so the read of the newest file
/// left is not doubted. File 6 is put back under 7, which skips 6.
#[test]
fn a_boot_that_refused_a_pending_file_does_not_doubt_the_newest_read_left() {
    let mut rig = staged_4_5_6();
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let six = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(6).unwrap()));
    let bytes = block_on(rig.staging.inner.read(&six, 0, all)).unwrap();
    block_on(rig.staging.inner.delete(&[six])).unwrap();
    put_l0(&rig.staging.inner, 7, &relabelled(&bytes, 7));
    let five = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(5).unwrap()));
    let other = replace_staged(&rig, 5, 0xEE);
    rig.staging.other_bytes_on_read(five, 1, other);
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::StagedUnverified {
                from: Txid::new(7).unwrap()
            })
        }),
        "{boot:?}"
    );
}
