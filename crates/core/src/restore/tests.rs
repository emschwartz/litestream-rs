//! Restore tests: hand-built chains for each semantic, then a model oracle.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::Ordering;
use std::time::Duration;

use lsr_ltx::{
    DbChecksum, DbPages, Encoder, Header, HeaderFields, PageChecksum, PageNo, PageRef, PageSize,
    Section, Timestamp, Txid, TxidRange, lock_page,
};
use proptest::prelude::*;

use super::*;
use crate::conformance::block_on;
use crate::layout::Level;
use crate::mem::MemStore;
use crate::mem::wrapped::Wrapped;
use crate::store::WriteMode;
use crate::store::{StoreOp, Upload};

mod created_ahead;
mod lookahead;
mod tail;
mod window;

fn txid(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn range(min: u64, max: u64) -> TxidRange {
    TxidRange::new(txid(min), txid(max)).unwrap()
}

fn key(level: u8, min: u64, max: u64) -> FileKey {
    FileKey::new(Level::new(level).unwrap(), range(min, max))
}

fn size(bytes: u32) -> PageSize {
    PageSize::new(bytes).unwrap()
}

fn page_of(ps: PageSize, seed: u8) -> Vec<u8> {
    vec![seed; ps.bytes()]
}

fn checksum(ps: PageSize, state: &BTreeMap<u32, u8>) -> DbChecksum {
    state.iter().fold(DbChecksum::EMPTY, |acc, (pgno, seed)| {
        acc.toggle(PageChecksum::of(
            PageNo::new(*pgno, ps).unwrap(),
            &page_of(ps, *seed),
        ))
    })
}

/// One LTX file to encode: every page is one byte value repeated.
#[derive(Clone)]
struct Spec {
    tracked: bool,
    ps: PageSize,
    commit: u32,
    min: u64,
    max: u64,
    pre: Option<DbChecksum>,
    post: Option<DbChecksum>,
    pages: Vec<(u32, u8)>,
}

impl Spec {
    fn plain(ps: u32, commit: u32, min: u64, max: u64, pages: &[(u32, u8)]) -> Self {
        Self {
            tracked: false,
            ps: size(ps),
            commit,
            min,
            max,
            pre: None,
            post: None,
            pages: pages.to_vec(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        let header = Header::new(HeaderFields {
            tracked: self.tracked,
            page_size: self.ps,
            commit: self.commit,
            txids: range(self.min, self.max),
            timestamp: Timestamp::from_unix_millis(i64::try_from(self.max).unwrap() * 1000),
            pre_apply: self.pre,
            wal: None,
            node_id: 0,
        })
        .unwrap();
        if self.commit == 0 {
            // The strict encoder refuses commit 0; the decoder accepts it.
            return lsr_ltx::testing::encode_commit_zero(header, self.post).unwrap();
        }
        let mut encoder = Encoder::new(Vec::new(), header).unwrap();
        for (pgno, seed) in &self.pages {
            let pgno = PageNo::new(*pgno, self.ps).unwrap();
            encoder.write_page(pgno, &page_of(self.ps, *seed)).unwrap();
        }
        encoder.finish(self.post).unwrap().0
    }
}

fn put(store: &MemStore, level: u8, min: u64, max: u64, bytes: &[u8]) {
    block_on(async {
        let key = key(level, min, max);
        let created = Timestamp::from_unix_millis(i64::try_from(max).unwrap() * 1000);
        let mut upload = store
            .begin_upload(&key, created, WriteMode::Replace)
            .await
            .unwrap();
        upload.write(bytes).await.unwrap();
        upload.commit().await.unwrap();
    });
}

fn put_spec(store: &MemStore, level: u8, spec: &Spec) {
    put(store, level, spec.min, spec.max, &spec.encode());
}

fn run(
    store: &impl ObjectStore,
    target: RestoreTarget,
) -> (Result<Restored, RestoreError>, MemSink) {
    let sink = MemSink::new();
    (block_on(restore(store, target, sink.clone())), sink)
}

/// The first byte of every page: enough, because every page is one repeated byte.
fn seeds(db: &Database) -> Vec<u8> {
    (1..=db.page_count())
        .map(|pgno| db.page(pgno).unwrap().first().copied().unwrap())
        .collect()
}

fn file_fault(result: Result<Restored, RestoreError>) -> (FileKey, FileFault) {
    match result {
        Err(RestoreError::File { key, fault }) => (key, fault),
        other => panic!("expected a file fault, got {other:?}"),
    }
}

/// A snapshot and three incrementals that shrink and regrow the database.
fn four_file_replica() -> MemStore {
    fill_four(MemStore::new())
}

fn fill_four(store: MemStore) -> MemStore {
    put_spec(
        &store,
        9,
        &Spec::plain(512, 3, 1, 1, &[(1, 1), (2, 2), (3, 3)]),
    );
    put_spec(&store, 0, &Spec::plain(512, 3, 2, 2, &[(2, 9)]));
    put_spec(&store, 0, &Spec::plain(512, 2, 3, 3, &[(1, 5)]));
    put_spec(&store, 0, &Spec::plain(512, 4, 4, 4, &[(4, 7)]));
    store
}

#[test]
fn applies_files_oldest_first_and_newest_page_wins() {
    let store = four_file_replica();
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let restored = result.unwrap();
    let db = sink.published().unwrap();
    // Page 3 was dropped by the shrink and the regrowth never wrote it:
    // zeros, not the snapshot's 3.
    assert_eq!(seeds(&db), [5, 9, 0, 7]);
    assert_eq!(restored.reached(), txid(4));
    assert_eq!(restored.commit(), DbPages::new(4));
    assert_eq!(restored.files(), 4);
    assert_eq!(restored.attempts(), 1);
    assert_eq!(restored.page_size(), size(512));
    assert_eq!(restored.post_apply(), None);
    let listed: u64 = block_on(Inventory::load(&store))
        .unwrap()
        .files()
        .iter()
        .map(|f| f.size)
        .sum();
    assert_eq!(restored.bytes_read(), listed);
}

#[test]
fn pages_above_the_final_commit_are_dropped() {
    let store = four_file_replica();
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(3)));
    result.unwrap();
    let db = sink.published().unwrap();
    assert_eq!(seeds(&db), [5, 9]);
    assert_eq!(db.page(3), None);
}

#[test]
fn tracked_chain_reports_the_final_checksum() {
    let ps = size(512);
    let first = BTreeMap::from([(1, 1_u8), (2, 2)]);
    let second = BTreeMap::from([(1, 1_u8), (2, 8)]);
    let store = MemStore::new();
    let mut snap = Spec::plain(512, 2, 1, 1, &[(1, 1), (2, 2)]);
    snap.tracked = true;
    snap.post = Some(checksum(ps, &first));
    put_spec(&store, 9, &snap);
    let mut next = Spec::plain(512, 2, 2, 2, &[(2, 8)]);
    next.tracked = true;
    next.pre = Some(checksum(ps, &first));
    next.post = Some(checksum(ps, &second));
    put_spec(&store, 0, &next);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert_eq!(result.unwrap().post_apply(), Some(checksum(ps, &second)));
    assert_eq!(seeds(&sink.published().unwrap()), [1, 8]);
}

#[test]
fn a_checksum_chain_break_is_reported_and_publishes_nothing() {
    let ps = size(512);
    let first = BTreeMap::from([(1, 1_u8)]);
    let store = MemStore::new();
    let mut snap = Spec::plain(512, 1, 1, 1, &[(1, 1)]);
    snap.tracked = true;
    snap.post = Some(checksum(ps, &first));
    put_spec(&store, 9, &snap);
    let wrong = checksum(ps, &BTreeMap::from([(1, 2_u8)]));
    let mut next = Spec::plain(512, 1, 2, 2, &[(1, 3)]);
    next.tracked = true;
    next.pre = Some(wrong);
    next.post = Some(checksum(ps, &BTreeMap::from([(1, 3_u8)])));
    put_spec(&store, 0, &next);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 2, 2));
    assert!(matches!(
        fault,
        FileFault::ChecksumChain { expected, found }
            if expected == checksum(ps, &first) && found == wrong
    ));
    assert_eq!(sink.published(), None);
}

/// An overlapping file's pre-apply checksum cannot be compared, so only the database's own
/// checksum after the last file can catch a chain whose pages do not add up. Go checks it (ltx
/// decoder.go Close) and PLAN.md says it is verified before the rename.
#[test]
fn an_overlapping_file_whose_pages_miss_its_post_apply_is_rejected() {
    let ps = size(512);
    let first = BTreeMap::from([(1, 1_u8), (2, 2)]);
    let claimed = BTreeMap::from([(1, 5_u8), (2, 9)]);
    let store = MemStore::new();
    let mut snap = Spec::plain(512, 2, 1, 2, &[(1, 1), (2, 2)]);
    snap.tracked = true;
    snap.post = Some(checksum(ps, &first));
    put_spec(&store, 9, &snap);
    // Covers transactions 2 and 3, so it overlaps the snapshot by one and its
    // pre-apply (the state before 2) is never compared.
    let mut merged = Spec::plain(512, 2, 2, 3, &[(1, 5)]);
    merged.tracked = true;
    merged.pre = Some(checksum(ps, &BTreeMap::from([(1, 1_u8)])));
    merged.post = Some(checksum(ps, &claimed));
    put_spec(&store, 1, &merged);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    if let Ok(restored) = &result {
        let db = sink.published().unwrap();
        let actual: BTreeMap<u32, u8> = (1..=db.page_count())
            .map(|p| (p, db.page(p).unwrap()[0]))
            .collect();
        panic!(
            "published {:?} with checksum {:?}, reported post_apply {:?}",
            seeds(&db),
            checksum(ps, &actual),
            restored.post_apply()
        );
    }
    assert!(matches!(
        result,
        Err(RestoreError::DatabaseChecksum { expected, .. }) if expected == checksum(ps, &claimed)
    ));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_sink_failing_its_checksum_read_never_publishes() {
    let ps = size(512);
    let state = BTreeMap::from([(1, 1_u8)]);
    let store = MemStore::new();
    let mut snap = Spec::plain(512, 1, 1, 1, &[(1, 1)]);
    snap.tracked = true;
    snap.post = Some(checksum(ps, &state));
    put_spec(&store, 9, &snap);
    let sink = MemSink::new();
    sink.fail_at(SinkOp::Checksum, 0);
    let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
    assert!(matches!(
        &result,
        Err(RestoreError::Sink {
            op: SinkOp::Checksum,
            ..
        })
    ));
    let message = result.unwrap_err().to_string();
    assert!(
        message.starts_with("sink failed to checksum: "),
        "{message}"
    );
    assert_eq!(sink.published(), None);
}

#[test]
fn an_untracked_chain_is_not_checksummed() {
    let (result, sink) = run(&four_file_replica(), RestoreTarget::Latest);
    result.unwrap();
    assert_eq!(sink.calls(SinkOp::Checksum), 0);
}

#[test]
fn a_tracked_chain_is_checksummed_once_before_publish() {
    let ps = size(512);
    let state = BTreeMap::from([(1, 1_u8)]);
    let store = MemStore::new();
    let mut snap = Spec::plain(512, 1, 1, 1, &[(1, 1)]);
    snap.tracked = true;
    snap.post = Some(checksum(ps, &state));
    put_spec(&store, 9, &snap);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    result.unwrap();
    assert_eq!(sink.calls(SinkOp::Checksum), 1);
}

/// A page nobody wrote counts as zeros, as Go's ChecksumPages does over a
/// database file. (The lock page is skipped because PageNo cannot name it; the
/// restore test over the lock page is too slow to repeat here.)
#[test]
fn the_sink_checksum_counts_unwritten_pages_as_zeros() {
    let ps = size(512);
    let mut sink = MemSink::new();
    let three = page_of(ps, 3);
    sink.write_page(PageRef::new(PageNo::new(3, ps).unwrap(), ps, &three).unwrap())
        .unwrap();
    sink.truncate(DbPages::new(4), ps).unwrap();
    let state = BTreeMap::from([(1, 0_u8), (2, 0), (3, 3), (4, 0)]);
    assert_eq!(
        sink.checksum(DbPages::new(4), ps).unwrap(),
        checksum(ps, &state)
    );
}

#[test]
fn nothing_is_published_unless_every_file_verified() {
    let store = four_file_replica();
    let mut bytes = Spec::plain(512, 4, 4, 4, &[(4, 7)]).encode();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    put(&store, 0, 4, 4, &bytes);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 4, 4));
    assert!(matches!(
        fault,
        FileFault::Decode(DecodeError::FileChecksum { .. })
    ));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_file_cut_short_is_truncated_not_a_shorter_database() {
    let store = four_file_replica();
    let bytes = Spec::plain(512, 4, 4, 4, &[(4, 7)]).encode();
    put(&store, 0, 4, 4, &bytes[..bytes.len() - 3]);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let (_, fault) = file_fault(result);
    assert!(matches!(
        fault,
        FileFault::Decode(DecodeError::Truncated {
            section: Section::Trailer
        })
    ));
    assert_eq!(sink.published(), None);
}

#[test]
fn bytes_after_the_trailer_are_rejected() {
    let store = four_file_replica();
    let mut bytes = Spec::plain(512, 4, 4, 4, &[(4, 7)]).encode();
    bytes.push(0);
    put(&store, 0, 4, 4, &bytes);
    let (result, _) = run(&store, RestoreTarget::Latest);
    let (_, fault) = file_fault(result);
    assert!(matches!(
        fault,
        FileFault::Decode(DecodeError::TrailingBytes)
    ));
}

#[test]
fn a_header_range_that_disagrees_with_the_name_is_rejected() {
    let store = MemStore::new();
    put_spec(&store, 9, &Spec::plain(512, 1, 1, 1, &[(1, 1)]));
    put(
        &store,
        0,
        2,
        2,
        &Spec::plain(512, 1, 2, 3, &[(1, 2)]).encode(),
    );
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 2, 2));
    assert!(matches!(fault, FileFault::RangeMismatch { header } if header == range(2, 3)));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_level_nine_file_that_is_not_a_snapshot_is_rejected() {
    let store = MemStore::new();
    put(
        &store,
        9,
        1,
        2,
        &Spec::plain(512, 1, 2, 2, &[(1, 1)]).encode(),
    );
    let (result, _) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(9, 1, 2));
    assert!(matches!(fault, FileFault::NotASnapshot));
}

#[test]
fn a_chain_with_no_level_nine_file_restores_to_the_model() {
    let store = MemStore::new();
    put_spec(
        &store,
        0,
        &Spec::plain(512, 3, 1, 1, &[(1, 1), (2, 2), (3, 3)]),
    );
    put_spec(&store, 0, &Spec::plain(512, 3, 2, 2, &[(2, 9)]));
    put_spec(&store, 1, &Spec::plain(512, 4, 3, 4, &[(1, 5), (4, 7)]));
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let restored = result.unwrap();
    assert_eq!(seeds(&sink.published().unwrap()), [5, 9, 3, 7]);
    assert_eq!(restored.reached(), txid(4));
    assert_eq!(restored.files(), 3);

    let (result, sink) = run(&store, RestoreTarget::Txid(txid(2)));
    result.unwrap();
    assert_eq!(seeds(&sink.published().unwrap()), [1, 9, 3]);
}

#[test]
fn a_level_zero_file_named_from_one_whose_header_is_not_a_snapshot_is_rejected() {
    let store = MemStore::new();
    put(
        &store,
        0,
        1,
        3,
        &Spec::plain(512, 1, 2, 3, &[(1, 1)]).encode(),
    );
    let (result, _) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 1, 3));
    assert!(matches!(fault, FileFault::NotASnapshot));
}

#[test]
fn a_page_size_change_mid_chain_is_rejected_before_any_of_its_pages() {
    let store = MemStore::new();
    put_spec(&store, 9, &Spec::plain(512, 1, 1, 1, &[(1, 1)]));
    put_spec(&store, 0, &Spec::plain(1024, 1, 2, 2, &[(1, 2)]));
    let sink = MemSink::new();
    let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 2, 2));
    assert!(matches!(
        fault,
        FileFault::PageSizeChanged { expected, found } if expected == size(512) && found == size(1024)
    ));
    // The snapshot's one page was written; none of the second file's.
    assert_eq!(sink.calls(SinkOp::WritePage), 1);
}

#[test]
fn a_chain_that_ends_in_zero_pages_is_rejected() {
    let store = MemStore::new();
    put_spec(&store, 9, &Spec::plain(512, 0, 1, 1, &[]));
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(9, 1, 1));
    assert!(matches!(fault, FileFault::EmptyDatabase));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_replica_with_no_files_has_no_plan() {
    let (result, sink) = run(&MemStore::new(), RestoreTarget::Latest);
    assert!(matches!(
        result,
        Err(RestoreError::NoPlan(ref no)) if *no.outcome() == PlanOutcome::EmptyReplica
    ));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_gap_is_an_error_never_the_pre_gap_state() {
    let store = MemStore::new();
    put_spec(&store, 9, &Spec::plain(512, 1, 1, 1, &[(1, 1)]));
    put_spec(&store, 0, &Spec::plain(512, 1, 3, 3, &[(1, 3)]));
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert!(matches!(
        result,
        Err(RestoreError::NoPlan(ref no))
            if *no.outcome() == (PlanOutcome::Gap { have_through: txid(1), next_starts: txid(3) })
    ));
    assert_eq!(sink.published(), None);
}

#[test]
fn a_failed_listing_is_an_inventory_error() {
    let store = four_file_replica();
    let fault = StoreError::Transient {
        op: StoreOp::List,
        kind: io::ErrorKind::TimedOut,
    };
    store.inject_failure(StoreOp::List, fault.clone());
    let (result, _) = run(&store, RestoreTarget::Latest);
    assert!(matches!(
        result,
        Err(RestoreError::Inventory(InventoryError::Store(err))) if err == fault
    ));
}

#[test]
fn a_store_error_other_than_not_found_ends_the_restore_without_retry() {
    let store = four_file_replica();
    let fault = StoreError::Throttled {
        op: StoreOp::Read,
        retry_after: Some(Duration::from_secs(1)),
    };
    store.inject_failure(StoreOp::Read, fault.clone());
    let sink = MemSink::new();
    let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
    assert!(matches!(result, Err(RestoreError::Store(err)) if err == fault));
    assert_eq!(sink.calls(SinkOp::Reset), 0);
    assert_eq!(sink.published(), None);
}

/// A listing that misses a file a writer was putting in place (a directory read racing a
/// rename on a file replica) shows a gap the replica does not have. Seen on the LazyFS rig:
/// "gap: the history reaches 0bf8 and resumes at 0bfa" while 0bf9 was uploading. A gap plans
/// again on a fresh listing.
#[test]
fn a_gap_from_a_listing_that_raced_a_writer_is_listed_again() {
    let store = Wrapped::new(four_file_replica());
    store.hide_once.lock().unwrap().insert(key(0, 3, 3));
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let restored = result.unwrap();
    assert_eq!(restored.attempts(), 2);
    assert_eq!(restored.reached(), txid(4));
    assert!(sink.published().is_some());
}

/// A gap that every listing shows is the replica's: the restore refuses it as before.
#[test]
fn a_gap_every_listing_shows_is_refused() {
    let inner = four_file_replica();
    block_on(inner.delete(&[key(0, 3, 3)])).unwrap();
    let store = Wrapped::new(inner);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert!(
        matches!(&result, Err(RestoreError::NoPlan(plan)) if matches!(plan.outcome(), PlanOutcome::Gap { .. })),
        "{result:?}"
    );
    assert_eq!(sink.published(), None);
}

#[test]
fn a_file_deleted_between_plan_and_read_is_replanned_once() {
    let inner = four_file_replica();
    // A merged file the first plan prefers; when it vanishes the L0 files serve.
    put_spec(&inner, 1, &Spec::plain(512, 2, 2, 3, &[(1, 5), (2, 9)]));
    let store = Wrapped::vanishing(inner, &[key(1, 2, 3)]);
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(3)));
    let restored = result.unwrap();
    assert_eq!(restored.attempts(), 2);
    assert_eq!(restored.files(), 3);
    // The snapshot before it is kept: only the files after it are planned again.
    assert_eq!(sink.calls(SinkOp::Reset), 0);
    assert_eq!(store.reads_of(key(9, 1, 1)), 1);
    assert_eq!(seeds(&sink.published().unwrap()), [5, 9]);
}

#[test]
fn restore_reports_created_at_read() {
    let store = fill_four(MemStore::with_listed_last_modified());
    // Recorded as created at max * 1000: the snapshot, transactions 2 and 3, then 4 refused.
    let (result, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(3500)),
    );
    let restored = result.unwrap();
    assert_eq!((restored.reached(), restored.files()), (txid(3), 3));
    assert_eq!(restored.created_at_read(), 4);
    assert_eq!(store.created_at_calls(), 4);
    assert_eq!(seeds(&sink.published().unwrap()), [5, 9]);
    let (latest, _) = run(&store, RestoreTarget::Latest);
    assert_eq!(latest.unwrap().created_at_read(), 0);
    assert_eq!(store.created_at_calls(), 4);
}

/// A snapshot, then `valid` single-transaction level-0 files that decode, then junk level-0
/// files up to `total`, and level-1 junk covering the rest in runs of 50: the files past
/// an early instant are never read, so they need not decode.
fn long_replica(valid: u64, total: u64) -> MemStore {
    let store = MemStore::with_listed_last_modified();
    put_spec(&store, 9, &Spec::plain(512, 2, 1, 1, &[(1, 1), (2, 2)]));
    for n in 2..=total {
        if n <= valid {
            put_spec(
                &store,
                0,
                &Spec::plain(512, 2, n, n, &[(2, u8::try_from(n % 250).unwrap())]),
            );
        } else {
            put(&store, 0, n, n, b"junk");
        }
    }
    for min in (valid + 1..=total).step_by(50) {
        put(&store, 1, min, (min + 49).min(total), b"junk");
    }
    store
}

#[test]
fn an_early_instant_stops_listing_each_level_near_it() {
    // Level 0 holds 2,500 files, three pages; the instant is at transaction 5.
    let store = long_replica(5, 2500);
    let (result, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(5500)),
    );
    let restored = result.unwrap();
    assert_eq!((restored.reached(), restored.files()), (txid(5), 5));
    assert_eq!(seeds(&sink.published().unwrap()), [1, 5]);
    // The ten levels' first pages and nothing more.
    assert_eq!(store.list_calls(), 10);
}

#[test]
fn an_instant_past_the_first_page_lists_on_without_reading_a_created_at_twice() {
    let store = long_replica(1200, 2500);
    // Too new for the instant, listed on the first page, passing every chain's end: a plan over
    // that page alone would take the instant to fall inside it, where the whole replica shows
    // the level-0 file for 1201 dating the end.
    put(&store, 1, 5, 1300, b"junk");
    let (result, _) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(1_200_500)),
    );
    let restored = result.unwrap();
    assert_eq!((restored.reached(), restored.files()), (txid(1200), 1200));
    // Level 0 needed its second page, and no other level did.
    assert_eq!(store.list_calls(), 11);
    assert_eq!(restored.created_at_read(), store.created_at_calls());
    // The 1,200 files of the chain, then the three files that touch its end and are too new:
    // the level-0 file for 1201 and the two level-1 files that reach past it.
    assert_eq!(store.created_at_calls(), 1203);
}

#[test]
fn a_gap_only_the_first_pages_show_is_planned_again_over_the_whole_listing() {
    let store = long_replica(1200, 2500);
    // The first page of level 0 ends at 1000, and the only file past it in level 1 starts at
    // 1100: over those pages alone the replica has a hole, which the rest of level 0 fills.
    put(&store, 1, 1100, 1300, b"junk");
    let (result, _) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(1_200_500)),
    );
    let restored = result.unwrap();
    assert_eq!((restored.reached(), restored.files()), (txid(1200), 1200));
    // Level 0's second page, which reaches past the chain's end.
    assert_eq!(store.list_calls(), 11);
}

#[test]
fn a_hole_before_the_instant_in_a_long_replica_is_still_a_gap() {
    let store = long_replica(5, 2500);
    block_on(store.delete(&[key(0, 3, 3)])).unwrap();
    let (result, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(5500)),
    );
    assert!(
        matches!(result, Err(RestoreError::NoPlan(ref no)) if matches!(no.outcome(), PlanOutcome::Gap { .. })),
        "{result:?}"
    );
    assert_eq!(sink.published(), None);
}

/// Transactions 1 and 2, then a compacted file for 3 to 5 whose finer files
/// are gone: an instant at 3.5 s falls inside it.
fn straddled_replica() -> MemStore {
    let store = MemStore::with_listed_last_modified();
    put_spec(&store, 9, &Spec::plain(512, 2, 1, 1, &[(1, 1), (2, 2)]));
    put_spec(&store, 0, &Spec::plain(512, 2, 2, 2, &[(2, 9)]));
    put_spec(&store, 1, &Spec::plain(512, 3, 3, 5, &[(1, 5), (3, 7)]));
    store
}

fn run_as_of_inside(
    store: &impl ObjectStore,
    as_of_inside: AsOfInside,
) -> (Result<Restored, RestoreError>, MemSink) {
    let sink = MemSink::new();
    let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
    let options = RestoreOptions { as_of_inside };
    (
        block_on(restore_with(store, target, options, sink.clone())),
        sink,
    )
}

#[test]
fn an_instant_inside_a_compacted_file_is_refused_by_default() {
    let store = straddled_replica();
    let (plain, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(3500)),
    );
    let (explicit, _) = run_as_of_inside(&store, AsOfInside::Refuse);
    for result in [plain, explicit] {
        let Err(RestoreError::NoPlan(no)) = result else {
            panic!("expected a refusal, got {result:?}");
        };
        let PlanOutcome::AsOfInsideFile { chain, file } = no.outcome() else {
            panic!("expected AsOfInsideFile, got {no:?}");
        };
        assert_eq!((chain.reaches(), *file), (txid(2), key(1, 3, 5)));
    }
    assert_eq!(sink.published(), None);
    assert_eq!(RestoreOptions::default().as_of_inside, AsOfInside::Refuse);
}

#[test]
fn take_earlier_applies_the_chain_and_names_the_straddling_file() {
    let store = straddled_replica();
    let (result, sink) = run_as_of_inside(&store, AsOfInside::TakeEarlier);
    let restored = result.unwrap();
    assert_eq!((restored.reached(), restored.files()), (txid(2), 2));
    assert_eq!(restored.inside_file(), Some(key(1, 3, 5)));
    assert_eq!(seeds(&sink.published().unwrap()), [1, 9]);
}

#[test]
fn take_earlier_leaves_exact_restores_and_gaps_alone() {
    let store = fill_four(MemStore::with_listed_last_modified());
    let (exact, _) = run_as_of_inside(&store, AsOfInside::TakeEarlier);
    let exact = exact.unwrap();
    assert_eq!((exact.reached(), exact.inside_file()), (txid(3), None));
    // A hole before the instant is a refusal whatever the option says.
    let gapped = MemStore::with_listed_last_modified();
    put_spec(&gapped, 9, &Spec::plain(512, 1, 1, 1, &[(1, 1)]));
    put_spec(&gapped, 0, &Spec::plain(512, 1, 3, 3, &[(1, 2)]));
    let (result, sink) = run_as_of_inside(&gapped, AsOfInside::TakeEarlier);
    assert!(
        matches!(
            result,
            Err(RestoreError::NoPlan(ref no)) if matches!(no.outcome(), PlanOutcome::Gap { .. })
        ),
        "{result:?}"
    );
    assert_eq!(sink.published(), None);
}

#[test]
fn a_file_gone_before_its_created_at_is_read_is_replanned() {
    let inner = fill_four(MemStore::with_listed_last_modified());
    put_spec(&inner, 1, &Spec::plain(512, 2, 2, 3, &[(1, 5), (2, 9)]));
    let store = Wrapped::vanishing(inner, &[key(1, 2, 3)]);
    let (result, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(3500)),
    );
    let restored = result.unwrap();
    assert_eq!((restored.attempts(), restored.files()), (2, 3));
    // The snapshot and the vanished file, then the snapshot and three L0 files.
    assert_eq!(restored.created_at_read(), 6);
    assert_eq!(sink.calls(SinkOp::Reset), 1);
    assert_eq!(seeds(&sink.published().unwrap()), [5, 9]);
}

#[test]
fn a_created_at_error_other_than_not_found_ends_the_restore() {
    let store = fill_four(MemStore::with_listed_last_modified());
    // A created-at time is a read; planning reads before any file is applied.
    let fault = StoreError::Transient {
        op: StoreOp::Read,
        kind: io::ErrorKind::TimedOut,
    };
    store.inject_failure(StoreOp::Read, fault.clone());
    let (result, sink) = run(
        &store,
        RestoreTarget::AsOf(Timestamp::from_unix_millis(3500)),
    );
    assert!(
        matches!(result, Err(RestoreError::Store(ref e)) if *e == fault),
        "{result:?}"
    );
    assert_eq!((store.created_at_calls(), sink.published()), (1, None));
}

fn three_snapshots() -> MemStore {
    let store = MemStore::new();
    for max in 1..=3 {
        put_spec(&store, 9, &Spec::plain(512, 1, 1, max, &[(1, 1)]));
    }
    store
}

#[test]
fn files_vanishing_on_every_attempt_are_unstable() {
    let store = Wrapped::vanishing(
        three_snapshots(),
        &[key(9, 1, 1), key(9, 1, 2), key(9, 1, 3)],
    );
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert!(matches!(
        result,
        Err(RestoreError::Unstable { attempts: 3, missing }) if missing == key(9, 1, 1)
    ));
    assert_eq!(sink.published(), None);
    assert_eq!(sink.calls(SinkOp::Reset), 2);
}

#[test]
fn a_listed_size_is_never_trusted() {
    let mut store = Wrapped::new(four_file_replica());
    store.zero_sizes = true;
    let (result, sink) = run(&store, RestoreTarget::Latest);
    result.unwrap();
    assert_eq!(seeds(&sink.published().unwrap()), [5, 9, 0, 7]);
}

fn xorshift(state: &mut u64) -> u8 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    u8::try_from(*state >> 56).unwrap()
}

#[test]
fn a_file_larger_than_one_chunk_is_read_in_several_reads() {
    let ps = size(65536);
    let store = MemStore::new();
    let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
    let mut encoder = {
        let header = Header::new(HeaderFields {
            tracked: false,
            page_size: ps,
            commit: 70,
            txids: range(1, 1),
            timestamp: Timestamp::from_unix_millis(0),
            pre_apply: None,
            wal: None,
            node_id: 0,
        })
        .unwrap();
        Encoder::new(Vec::new(), header).unwrap()
    };
    let mut want = Vec::new();
    for pgno in 1..=70 {
        let page: Vec<u8> = (0..ps.bytes()).map(|_| xorshift(&mut rng)).collect();
        encoder
            .write_page(PageNo::new(pgno, ps).unwrap(), &page)
            .unwrap();
        want.push(page);
    }
    let bytes = encoder.finish(None).unwrap().0;
    assert!(
        bytes.len() > 4 * 1024 * 1024,
        "incompressible pages exceed one chunk"
    );
    put(&store, 9, 1, 1, &bytes);
    let store = Wrapped::new(store);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    let restored = result.unwrap();
    // One full chunk, then the short rest: no empty read follows.
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    assert_eq!(restored.bytes_read(), u64::try_from(bytes.len()).unwrap());
    let db = sink.published().unwrap();
    for (index, page) in want.iter().enumerate() {
        let pgno = u32::try_from(index + 1).unwrap();
        assert_eq!(db.page(pgno).as_ref(), Some(page));
    }
}

#[test]
fn the_read_chunk_is_a_valid_read_len() {
    assert_eq!(chunk_len().get(), u64::from(CHUNK_BYTES));
}

#[test]
fn a_sink_failing_at_each_operation_never_publishes() {
    let cases = [
        (SinkOp::WritePage, 0),
        (SinkOp::WritePage, 5),
        (SinkOp::Truncate, 0),
        (SinkOp::Truncate, 3),
    ];
    for (op, nth) in cases {
        let store = four_file_replica();
        let sink = MemSink::new();
        sink.fail_at(op, nth);
        let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
        assert!(
            matches!(&result, Err(RestoreError::Sink { op: got, .. }) if *got == op),
            "{op:?} {nth}: {result:?}"
        );
        assert_eq!(sink.published(), None, "{op:?} {nth}");
    }
}

/// A publish that fails says what it left: nothing, or the database visible
/// but not durable, and the restore error carries that answer.
#[test]
fn a_failed_publish_says_what_it_left_at_the_target() {
    let outcomes = [
        (PublishLeft::Nothing, "nothing was published"),
        (
            PublishLeft::VisibleNotDurable,
            "the database is visible but may not survive a crash",
        ),
    ];
    for (left, says) in outcomes {
        let store = four_file_replica();
        let sink = MemSink::new();
        sink.fail_publish(left);
        let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
        let message = result.as_ref().err().map(ToString::to_string);
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.starts_with(&format!("publish failed, {says}: "))),
            "{message:?}"
        );
        let Err(RestoreError::Publish { left: got, source }) = result else {
            panic!("{left:?}: {result:?}");
        };
        assert_eq!(got, left);
        assert!(
            source.downcast_ref::<MemPublishError>().is_some(),
            "{source}"
        );
        assert_eq!(
            sink.published().is_some(),
            left == PublishLeft::VisibleNotDurable,
            "{left:?}"
        );
    }
}

#[test]
fn a_sink_that_cannot_reset_ends_the_restore() {
    let store = Wrapped::vanishing(three_snapshots(), &[key(9, 1, 3)]);
    let sink = MemSink::new();
    sink.fail_at(SinkOp::Reset, 0);
    let result = block_on(restore(&store, RestoreTarget::Latest, sink.clone()));
    assert!(matches!(
        result,
        Err(RestoreError::Sink {
            op: SinkOp::Reset,
            ..
        })
    ));
    assert_eq!(sink.published(), None);
}

/// The one slow test (seconds): a snapshot holds every page, so crossing the lock page means
/// a gigabyte of 512-byte pages. At that size the lock page is 2,097,153, and a database of
/// 2,097,154 pages crosses it; the snapshot holds every page but that one.
#[test]
fn the_lock_page_is_never_written_and_reads_as_zeros() {
    let ps = size(512);
    let lock = lock_page(ps);
    assert_eq!(lock, 2_097_153);
    let commit = lock + 1;
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: ps,
        commit,
        txids: range(1, 1),
        timestamp: Timestamp::from_unix_millis(0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    let (zeros, sevens) = (page_of(ps, 0), page_of(ps, 7));
    for pgno in (1..=commit).filter(|p| *p != lock) {
        let page = if pgno + 1 >= lock { &sevens } else { &zeros };
        encoder
            .write_page(PageNo::new(pgno, ps).unwrap(), page)
            .unwrap();
    }
    let store = MemStore::new();
    put(&store, 9, 1, 1, &encoder.finish(None).unwrap().0);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert_eq!(result.unwrap().commit().get(), commit);
    let db = sink.published().unwrap();
    assert_eq!(db.page(lock), Some(vec![0; 512]));
    assert_eq!(db.page(lock - 1), Some(vec![7; 512]));
    assert_eq!(db.page(commit), Some(vec![7; 512]));
    assert_eq!(db.page(1), Some(vec![0; 512]));
}

// ---- the model oracle ----

/// A history of transactions and the database after each.
struct Model {
    ps: PageSize,
    /// The database after transaction i + 1.
    states: Vec<BTreeMap<u32, u8>>,
    commits: Vec<u32>,
    /// The pages transaction i + 1 wrote.
    written: Vec<BTreeSet<u32>>,
}

const MAX_PAGES: u32 = 24;

type TxDraft = (i8, Vec<(u8, u8)>);

fn model_from(ps: PageSize, drafts: &[TxDraft]) -> Model {
    let mut model = Model {
        ps,
        states: Vec::new(),
        commits: Vec::new(),
        written: Vec::new(),
    };
    let mut state = BTreeMap::new();
    let mut commit = 0_u32;
    for (delta, writes) in drafts {
        let next =
            u32::try_from((i64::from(commit) + i64::from(*delta)).clamp(1, i64::from(MAX_PAGES)))
                .unwrap();
        let mut wrote: BTreeSet<u32> = (commit + 1..=next).collect();
        for (sel, seed) in writes {
            let pgno = 1 + u32::from(*sel) % next;
            wrote.insert(pgno);
            state.insert(pgno, *seed);
        }
        for pgno in commit + 1..=next {
            state.entry(pgno).or_insert(0);
        }
        state.retain(|pgno, _| *pgno <= next);
        commit = next;
        model.states.push(state.clone());
        model.commits.push(commit);
        model.written.push(wrote);
    }
    model
}

impl Model {
    /// The state after transaction n (1-based).
    fn at(&self, n: usize) -> &BTreeMap<u32, u8> {
        &self.states[n - 1]
    }

    fn commit(&self, n: usize) -> u32 {
        self.commits[n - 1]
    }

    /// Writes the compacted file for transactions min..=max the way Go does:
    /// the newest version of every page they touched, or every page when the
    /// file starts at transaction 1.
    fn spec(&self, min: usize, max: usize, tracked: bool) -> Spec {
        let state = self.at(max);
        let commit = self.commit(max);
        let pages: Vec<(u32, u8)> = if min == 1 {
            state.iter().map(|(p, s)| (*p, *s)).collect()
        } else {
            let touched: BTreeSet<u32> = (min..=max)
                .flat_map(|tx| self.written[tx - 1].iter().copied())
                .filter(|p| *p <= commit)
                .collect();
            touched.iter().map(|p| (*p, state[p])).collect()
        };
        Spec {
            tracked,
            ps: self.ps,
            commit,
            min: u64::try_from(min).unwrap(),
            max: u64::try_from(max).unwrap(),
            pre: (tracked && min > 1).then(|| checksum(self.ps, self.at(min - 1))),
            post: tracked.then(|| checksum(self.ps, state)),
            pages,
        }
    }
}

/// Lays the history out as Go does: L0 per transaction, merged ranges at
/// levels 1 to 8, snapshots at level 9.
fn compact(
    model: &Model,
    tracked: bool,
    merges: &[(usize, usize, u8)],
    snaps: &[usize],
) -> MemStore {
    let n = model.states.len();
    let store = MemStore::new();
    for tx in 1..=n {
        put_spec(&store, 0, &model.spec(tx, tx, tracked));
    }
    let mut merged = BTreeSet::new();
    for (x, y, level) in merges {
        let (a, b) = ((x % n) + 1, (y % n) + 1);
        let (a, b) = (a.min(b), a.max(b));
        if merged.insert((*level, a, b)) {
            put_spec(&store, *level, &model.spec(a, b, tracked));
        }
    }
    for tx in std::iter::once(&0).chain(snaps) {
        let b = (tx % n) + 1;
        put_spec(&store, 9, &model.spec(1, b, tracked));
    }
    store
}

fn assert_matches_model(model: &Model, n: usize, db: &Database) {
    assert_eq!(db.page_count(), model.commit(n), "length at {n}");
    assert_eq!(db.page_size(), model.ps);
    for pgno in 1..=model.commit(n) {
        let want = page_of(model.ps, model.at(n).get(&pgno).copied().unwrap_or(0));
        assert_eq!(db.page(pgno), Some(want), "page {pgno} at {n}");
    }
}

fn drafts() -> impl Strategy<Value = Vec<TxDraft>> {
    prop::collection::vec(
        (
            -8_i8..=8,
            prop::collection::vec((any::<u8>(), any::<u8>()), 0..5),
        ),
        1..10,
    )
}

/// The store of [compact], with one page of one file rewritten to other bytes
/// while the file keeps its own valid file checksum and its claimed pre and
/// post-apply checksums.
fn corrupt_one_page(
    model: &Model,
    merges: &[(usize, usize, u8)],
    snaps: &[usize],
    pick: usize,
) -> Option<MemStore> {
    let n = model.states.len();
    let mut files: Vec<(u8, Spec)> = (1..=n).map(|tx| (0, model.spec(tx, tx, true))).collect();
    let mut seen = BTreeSet::new();
    for (x, y, level) in merges {
        let (a, b) = ((x % n) + 1, (y % n) + 1);
        let (a, b) = (a.min(b), a.max(b));
        if seen.insert((*level, a, b)) {
            files.push((*level, model.spec(a, b, true)));
        }
    }
    for tx in std::iter::once(&0).chain(snaps) {
        files.push((9, model.spec(1, (tx % n) + 1, true)));
    }
    // A file that starts at transaction 1 is a snapshot, and the encoder
    // itself refuses a snapshot whose post-apply is not its own pages'.
    let victims: Vec<usize> = (0..files.len())
        .filter(|i| files[*i].1.pre.is_some() && !files[*i].1.pages.is_empty())
        .collect();
    let victim = *victims.get(pick % victims.len().max(1))?;
    let store = MemStore::new();
    for (index, (level, spec)) in files.iter_mut().enumerate() {
        if index == victim {
            let slot = pick % spec.pages.len();
            let seed = &mut spec.pages[slot].1;
            *seed = seed.wrapping_add(1);
        }
        put_spec(&store, *level, spec);
    }
    Some(store)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn a_swapped_page_in_any_tracked_file_never_publishes_a_wrong_database(
        drafts in drafts(),
        ps_pick in 0_usize..3,
        merges in prop::collection::vec((0_usize..10, 0_usize..10, 1_u8..=8), 0..6),
        snaps in prop::collection::vec(0_usize..10, 0..3),
        pick in 0_usize..64,
    ) {
        let ps = size([512, 1024, 4096][ps_pick]);
        let model = model_from(ps, &drafts);
        let Some(store) = corrupt_one_page(&model, &merges, &snaps, pick) else {
            return Err(TestCaseError::reject("every file is a snapshot"));
        };
        let (result, sink) = run(&store, RestoreTarget::Latest);
        match result {
            Ok(_) => assert_matches_model(&model, model.states.len(), &sink.published().unwrap()),
            Err(_) => prop_assert_eq!(sink.published(), None),
        }
    }

    #[test]
    fn restore_equals_the_model_at_every_transaction(
        drafts in drafts(),
        ps_pick in 0_usize..3,
        tracked in any::<bool>(),
        merges in prop::collection::vec((0_usize..10, 0_usize..10, 1_u8..=8), 0..6),
        snaps in prop::collection::vec(0_usize..10, 0..3),
    ) {
        let ps = size([512, 1024, 4096][ps_pick]);
        let model = model_from(ps, &drafts);
        let store = compact(&model, tracked, &merges, &snaps);
        for n in 1..=model.states.len() {
            let (result, sink) = run(&store, RestoreTarget::Txid(txid(u64::try_from(n).unwrap())));
            let restored = result.unwrap();
            prop_assert_eq!(restored.reached(), txid(u64::try_from(n).unwrap()));
            assert_matches_model(&model, n, &sink.published().unwrap());
        }
        let (result, sink) = run(&store, RestoreTarget::Latest);
        result.unwrap();
        assert_matches_model(&model, model.states.len(), &sink.published().unwrap());
    }
}

/// One LTX file of `pages` pages of bytes that do not compress, for transactions `min..=max`.
fn noisy(min: u64, max: u64, pages: u32) -> Vec<u8> {
    let ps = PageSize::new(4096).unwrap();
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: ps,
        commit: pages,
        txids: TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap(),
        timestamp: Timestamp::from_unix_millis(1_000),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut x = 0x9E37_79B9_7F4A_7C15_u64 ^ max;
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for n in 1..=pages {
        let page: Vec<u8> = (0..ps.bytes())
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_be_bytes()[0]
            })
            .collect();
        encoder
            .write_page(PageNo::new(n, ps).unwrap(), &page)
            .unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// A step of a restore reads at least 256 KiB however small its budget (a read of fewer costs
/// only requests), and stops once its budget is spent.
#[test]
fn a_step_reads_at_least_its_floor_and_stops_at_its_budget() {
    let store = MemStore::new();
    put(&store, 9, 1, 1, &noisy(1, 1, 200));
    put(&store, 0, 2, 2, &noisy(2, 2, 1));
    let floor = 256 * 1024;
    block_on(async {
        let stepped = Stepped::begin(&store, txid(2), MemSink::new(), 1)
            .await
            .unwrap();
        let Stepping::Going(stepped) = Box::new(stepped).step(&store, 1).await.unwrap() else {
            panic!("one step restored it all");
        };
        assert_eq!(stepped.read.bytes_read(), floor, "{stepped:?}");
        let Stepping::Going(stepped) = stepped.step(&store, floor).await.unwrap() else {
            panic!("one step restored it all");
        };
        assert_eq!(stepped.read.bytes_read(), 2 * floor, "{stepped:?}");
        assert!(format!("{stepped:?}").starts_with("Stepped"));
        let Stepping::Done { last, .. } = stepped.step(&store, u64::MAX).await.unwrap() else {
            panic!("the restore did not end");
        };
        assert_eq!(last.header().txids(), range(2, 2));
    });
}

/// A step opens at most sixteen files however many bytes it may read: each costs a request or
/// two, and a replica of many small files would make hundreds in one tick.
#[test]
fn a_step_opens_at_most_sixteen_files() {
    let store = MemStore::new();
    put(&store, 9, 1, 1, &noisy(1, 1, 1));
    for n in 2..=40 {
        put(&store, 0, n, n, &noisy(n, n, 1));
    }
    block_on(async {
        let stepped = Stepped::begin(&store, txid(40), MemSink::new(), u64::MAX)
            .await
            .unwrap();
        let Stepping::Going(stepped) = Box::new(stepped).step(&store, u64::MAX).await.unwrap()
        else {
            panic!("one step restored it all");
        };
        assert_eq!(
            (stepped.read.key(), stepped.read.bytes_read()),
            (key(0, 17, 17), 0)
        );
        let Stepping::Going(stepped) = stepped.step(&store, u64::MAX).await.unwrap() else {
            panic!("the second step restored it all");
        };
        assert_eq!(stepped.read.key(), key(0, 33, 33));
        let Stepping::Done { last, .. } = stepped.step(&store, u64::MAX).await.unwrap() else {
            panic!("the restore did not end");
        };
        assert_eq!(last.header().txids(), range(40, 40));
    });
}

/// A file of 64 KiB pages that do not compress: one random page, its first byte the page's seed.
fn incompressible(
    commit: u32,
    min: u64,
    max: u64,
    pages: impl Iterator<Item = (u32, u8)>,
) -> Vec<u8> {
    let ps = size(65536);
    let mut rng = 0x2545_f491_4f6c_dd1d_u64;
    let noise: Vec<u8> = (0..ps.bytes()).map(|_| xorshift(&mut rng)).collect();
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: ps,
        commit,
        txids: range(min, max),
        timestamp: Timestamp::from_unix_millis(i64::try_from(max).unwrap() * 1000),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for (pgno, seed) in pages {
        let mut page = noise.clone();
        page[0] = seed;
        encoder
            .write_page(PageNo::new(pgno, ps).unwrap(), &page)
            .unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// Pages of the floor's size: a base big enough to look for a whole copy after it.
const BIG: u32 = 260;

/// A level-9 snapshot, a one-page change, the level-0 file at 3 (`third`, pages of seed 3), and
/// a one-page change after it; returns the store and the size of each file in order.
fn whole_copy_replica(third: impl Iterator<Item = u32>) -> (MemStore, [u64; 4]) {
    let store = MemStore::new();
    let files = [
        (9, 1, incompressible(BIG, 1, 1, (1..=BIG).map(|p| (p, 1)))),
        (0, 2, incompressible(BIG, 2, 2, [(5, 2)].into_iter())),
        (0, 3, incompressible(BIG, 3, 3, third.map(|p| (p, 3)))),
        (0, 4, incompressible(BIG, 4, 4, [(9, 4)].into_iter())),
    ];
    let mut sizes = [0; 4];
    for ((level, t, bytes), size) in files.iter().zip(&mut sizes) {
        put(&store, *level, *t, *t, bytes);
        *size = u64::try_from(bytes.len()).unwrap();
    }
    assert!(
        sizes[0] >= crate::plan::WHOLE_BASE_MIN_BYTES,
        "the base reaches the floor"
    );
    (store, sizes)
}

/// The seed of every page of the database the replica above restores to at 4.
fn whole_copy_seeds(db: &Database) -> Vec<u8> {
    let mut want = vec![3; usize::try_from(BIG).unwrap()];
    want[8] = 4;
    assert_eq!(seeds(db), want);
    want
}

#[test]
fn a_whole_database_copy_after_the_snapshot_is_the_start_and_nothing_before_it_is_read() {
    let (store, sizes) = whole_copy_replica(1..=BIG);
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(4)));
    let restored = result.unwrap();
    whole_copy_seeds(&sink.published().unwrap());
    assert_eq!(restored.bytes_read(), sizes[2] + sizes[3]);
    assert_eq!(restored.files(), 2);
    assert_eq!(restored.reached(), txid(4));
}

#[test]
fn a_large_file_missing_a_page_is_not_a_start_and_costs_only_the_bytes_up_to_the_gap() {
    let (store, sizes) = whole_copy_replica((1..=BIG).filter(|&p| p != 100));
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(4)));
    let restored = result.unwrap();
    let db = sink.published().unwrap();
    let mut want = vec![3; usize::try_from(BIG).unwrap()];
    want[99] = 1;
    want[8] = 4;
    assert_eq!(seeds(&db), want);
    assert_eq!(restored.files(), 4);
    let listed: u64 = sizes.iter().sum();
    let wasted = restored.bytes_read() - listed;
    assert!(
        wasted > 0 && wasted < sizes[2] / 2,
        "{wasted} of {}",
        sizes[2]
    );
}

#[test]
fn a_large_file_missing_its_last_page_is_read_through_and_not_a_start() {
    let (store, sizes) = whole_copy_replica(1..BIG);
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(4)));
    let restored = result.unwrap();
    let mut want = vec![3; usize::try_from(BIG).unwrap()];
    want[usize::try_from(BIG - 1).unwrap()] = 1;
    want[8] = 4;
    assert_eq!(seeds(&sink.published().unwrap()), want);
    assert_eq!(restored.bytes_read(), sizes.iter().sum::<u64>() + sizes[2]);
}

#[test]
fn a_whole_copy_whose_header_disagrees_with_its_name_is_rejected() {
    let (store, _) = whole_copy_replica(1..=BIG);
    put(
        &store,
        0,
        3,
        3,
        &incompressible(BIG, 2, 3, (1..=BIG).map(|p| (p, 3))),
    );
    let (result, sink) = run(&store, RestoreTarget::Txid(txid(4)));
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 3, 3));
    assert!(
        matches!(fault, FileFault::RangeMismatch { header } if header == range(2, 3)),
        "{fault:?}"
    );
    assert!(sink.published().is_none());
}

#[test]
fn whole_pages_run_from_one_with_none_missing_and_skip_the_lock_page() {
    let ps = size(512);
    let page = |n| PageNo::new(n, ps).unwrap();
    let mut pages = WholePages::default();
    assert!(pages.reach(DbPages::EMPTY, ps));
    assert!(!pages.take(page(2), ps), "page 1 comes first");
    assert!(pages.take(page(1), ps));
    assert!(!pages.take(page(3), ps), "page 2 is missing");
    assert!(pages.take(page(2), ps));
    assert!(pages.reach(DbPages::new(2), ps));
    assert!(!pages.reach(DbPages::new(3), ps));
    let lock = lsr_ltx::lock_page(ps);
    let mut pages = WholePages {
        last: Some(page(lock - 1)),
    };
    assert!(
        pages.reach(DbPages::new(lock), ps),
        "the lock page is never held"
    );
    assert!(pages.take(page(lock + 1), ps));
    assert!(pages.reach(DbPages::new(lock + 1), ps));
}

/// The index at a file's end is read within the step's budget like its pages are: it yields no
/// event, so a step that only looked between events read it whole.
#[test]
#[cfg_attr(miri, ignore = "encodes 120000 pages; native runs measure the bound")]
fn a_step_ends_inside_an_index_longer_than_it() {
    let store = MemStore::new();
    let pages: Vec<_> = (1..=120_000).map(|n| (n, 7)).collect();
    let bytes = Spec::plain(512, 120_000, 1, 1, &pages).encode();
    put(&store, 9, 1, 1, &bytes);
    let (file, floor) = (bytes.len(), 256 * 1024);
    block_on(async {
        let mut stepped = Box::new(
            Stepped::begin(&store, txid(1), MemSink::new(), 1)
                .await
                .unwrap(),
        );
        let mut steps = 1;
        while let Stepping::Going(next) = stepped.step(&store, 1).await.unwrap() {
            stepped = next;
            steps += 1;
        }
        // A step of one byte reads one chunk.
        assert_eq!(steps, file.div_ceil(floor), "a file of {file} bytes");
    });
}
