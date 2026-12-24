use std::collections::BTreeMap;
use std::io::Cursor;
use std::num::NonZeroU32;

use lsr_ltx::{DbPages, Event, Header, PageNo, PageSize, ReadDecoder, Timestamp, Txid, TxidRange};
use lsr_wal::Salts;
use proptest::prelude::*;

use super::*;
use crate::conformance::block_on;
use crate::fault::SnapshotCause;
use crate::fault::role::Replica;
use crate::layout::Level;
use crate::mem::MemStore;
use crate::mem::reread::Rereads;
use crate::position::Position;
use crate::source::{FakeDb, FakeWal, SourceError, SourceOp};
use crate::store::Flight;
use crate::store::ObjectStore;
use crate::store::{PageLimit, ReadLen, StoreError, StoreOp};
use crate::sync::{Step, StepEnd, SyncConfig, Synced, sync_step};

const PS: PageSize = PageSize::MIN;
const GARBAGE: u8 = 0xEE;

fn pg(n: u32) -> PageNo {
    PageNo::new(n, PS).unwrap()
}

fn nz(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

fn ts(n: i64) -> Timestamp {
    Timestamp::from_unix_millis(n)
}

/// A page no WAL frame covers.
fn db_fill(n: u32) -> u8 {
    0xD0_u8.saturating_add(u8::try_from(n).unwrap())
}

/// One committed transaction of the history: the fill byte of each page it writes.
#[derive(Clone, Debug)]
struct Tx {
    fill: u8,
    pages: Vec<u32>,
    size: u32,
}

struct Rig {
    wal: FakeWal,
    db: FakeDb,
    staging: MemStore,
    remote: MemStore,
    position: Option<Position>,
    through: Option<SyncedThrough>,
    base: u32,
    txs: Vec<Tx>,
}

impl Rig {
    /// A database of `base` pages (at least 1) and an empty WAL.
    fn new(base: u32) -> Self {
        let mut db = FakeDb::new(PS);
        for n in 1..=base {
            db.write_page(pg(n), &vec![db_fill(n); PS.bytes()]);
        }
        Self {
            wal: FakeWal::new(
                PS,
                Salts {
                    salt1: 10,
                    salt2: 20,
                },
            ),
            db,
            staging: MemStore::new(),
            remote: MemStore::new(),
            position: None,
            through: None,
            base,
            txs: Vec::new(),
        }
    }

    fn size(&self) -> u32 {
        self.size_through(self.txs.len())
    }

    /// The database size after the first `count` transactions.
    fn size_through(&self, count: usize) -> u32 {
        count
            .checked_sub(1)
            .and_then(|last| self.txs.get(last))
            .map_or(self.base, |tx| tx.size)
    }

    /// Commits a transaction that writes `pages` and every page the file grows by.
    fn commit(&mut self, pages: &[u32]) {
        let prev = self.size();
        let size = pages.iter().copied().fold(prev, u32::max);
        let mut all: Vec<u32> = pages.to_vec();
        all.extend(prev.saturating_add(1)..=size);
        all.sort_unstable();
        all.dedup();
        let fill = u8::try_from(self.txs.len().saturating_add(1)).unwrap();
        let frames: Vec<(PageNo, Vec<u8>)> = all
            .iter()
            .map(|n| (pg(*n), vec![fill; PS.bytes()]))
            .collect();
        self.wal.append_tx(&frames, nz(size));
        self.txs.push(Tx {
            fill,
            pages: all,
            size,
        });
    }

    /// One sync step; the proof it ends with is kept.
    fn sync(&mut self, now: i64) {
        let step = self.position.map_or(
            Step::Snapshot {
                after: None,
                prev_timestamp: None,
                cause: SnapshotCause::FirstSync,
            },
            Step::Incremental,
        );
        let mut wal = WalReader::open(Cursor::new(self.wal.file_bytes())).unwrap();
        let committed = CommittedRead::new(
            self.wal.committed_end(),
            self.wal.backfilled(),
            self.wal.epoch(),
        )
        .unwrap();
        let synced = block_on(sync_step(
            step,
            &mut wal,
            committed,
            &mut self.db,
            &self.staging,
            &SyncConfig::default(),
            ts(now),
        ))
        .unwrap();
        let through = match synced {
            Synced::Idle(through)
            | Synced::Wrote {
                end: StepEnd::Through(through),
                ..
            } => through.confirm(&self.wal).unwrap(),
            other @ (Synced::IndexReset | Synced::Wrote { .. }) => panic!("{other:?}"),
        };
        self.position = Some(*through.position());
        self.through = Some(through);
    }

    fn snapshot_with<P: PageSource>(
        &mut self,
        db: &mut P,
        now: i64,
    ) -> Result<FileInfo, SnapshotFailed> {
        let proof = self.through.as_ref().unwrap();
        block_on(write_snapshot(
            proof,
            &mut self.wal,
            db,
            &Replica(&self.remote),
            ts(now),
            Some(proof.position().txid()),
        ))
    }

    fn snapshot(&mut self, now: i64) -> Result<FileInfo, SnapshotFailed> {
        let mut db = std::mem::replace(&mut self.db, FakeDb::new(PS));
        let out = self.snapshot_with(&mut db, now);
        self.db = db;
        out
    }

    /// The image the file must hold: page number to fill byte.
    fn image(&self) -> BTreeMap<u32, u8> {
        self.image_through(self.txs.len())
    }

    /// The image after the first `count` transactions: what a snapshot proved through them holds.
    fn image_through(&self, count: usize) -> BTreeMap<u32, u8> {
        let mut image: BTreeMap<u32, u8> = (1..=self.base).map(|n| (n, db_fill(n))).collect();
        for tx in self.txs.iter().take(count) {
            for page in &tx.pages {
                image.insert(*page, tx.fill);
            }
        }
        image.retain(|n, _| *n <= self.size_through(count));
        image
    }

    /// Another process copies every frame at or below the mark into the database file.
    fn backfill_to(&mut self, committed_txs: usize) {
        let mut frames = 0_u32;
        for tx in self.txs.iter().take(committed_txs) {
            for page in &tx.pages {
                self.db.write_page(pg(*page), &vec![tx.fill; PS.bytes()]);
            }
            frames = frames.saturating_add(u32::try_from(tx.pages.len()).unwrap());
        }
        self.wal.backfill(frames);
    }

    fn read_back(&self, info: &FileInfo) -> (Header, BTreeMap<u32, u8>) {
        let bytes = block_on(async {
            let len = ReadLen::new(ReadLen::MAX_RAW).unwrap();
            self.remote.read(&info.key, 0, len).await.unwrap()
        });
        let mut decoder = ReadDecoder::new(bytes.as_slice());
        let mut header = None;
        let mut pages = BTreeMap::new();
        while let Some(event) = decoder.next_event().unwrap() {
            match event {
                Event::Header(h) => header = Some(h),
                Event::Page(page) => {
                    let (pgno, data) = (page.pgno(), page.data());
                    assert!(data.iter().all(|b| *b == data[0]), "page {pgno:?}");
                    pages.insert(pgno.get(), data[0]);
                }
            }
        }
        decoder.finish().unwrap();
        (header.unwrap(), pages)
    }

    fn remote_files(&self) -> usize {
        block_on(async {
            let mut total = 0_usize;
            for level in Level::ALL {
                let listing = self.remote.list(level, None, PageLimit::MAX).await.unwrap();
                total = total.saturating_add(listing.files.len());
            }
            total
        })
    }
}

/// A database another process backfills into while it is read: before read `at`, page
/// `pgno` is overwritten with garbage, as a torn page mid-copy would be.
struct Racing {
    inner: FakeDb,
    reads: usize,
    tears: Vec<(usize, u32)>,
}

impl PageSource for Racing {
    fn page_count(&mut self) -> Result<DbPages, SourceError> {
        self.inner.page_count()
    }

    fn read_page(&mut self, pgno: PageNo, buf: &mut [u8]) -> Result<(), SourceError> {
        for (at, torn) in &self.tears {
            if *at == self.reads {
                self.inner.write_page(pg(*torn), &vec![GARBAGE; PS.bytes()]);
            }
        }
        self.reads = self.reads.saturating_add(1);
        self.inner.read_page(pgno, buf)
    }
}

/// A history: the transactions (page lists), the sync points between them, the
/// another process's backfill point (a count of transactions) and its tear schedule.
#[derive(Clone, Debug)]
struct History {
    base: u32,
    txs: Vec<Vec<u32>>,
    syncs: Vec<bool>,
    backfill: usize,
    tears: Vec<(usize, u32)>,
}

fn histories() -> impl Strategy<Value = History> {
    (
        1_u32..=4,
        prop::collection::vec(prop::collection::vec(1_u32..=9, 1..4), 0..6),
        prop::collection::vec(any::<bool>(), 6),
        0_usize..8,
        prop::collection::vec((0_usize..12, 1_u32..=9), 0..5),
    )
        .prop_map(|(base, txs, syncs, backfill, tears)| History {
            base,
            txs,
            syncs,
            backfill,
            tears,
        })
}

fn build(history: &History) -> Rig {
    let mut rig = Rig::new(history.base);
    let mut now = 1000;
    for (index, pages) in history.txs.iter().enumerate() {
        rig.commit(pages);
        if history.syncs.get(index).copied().unwrap_or(false) {
            now = i64::saturating_add(now, 1000);
            rig.sync(now);
        }
    }
    rig.sync(i64::saturating_add(now, 1000));
    rig
}

proptest! {
    #[test]
    fn snapshot_equals_model(history in histories()) {
        let mut rig = build(&history);
        rig.backfill_to(history.backfill.min(rig.txs.len()));
        let info = rig.snapshot(1_000_000).unwrap();
        let (header, pages) = rig.read_back(&info);
        prop_assert_eq!(pages, rig.image());
        prop_assert_eq!(header.fields().commit, rig.size());
        prop_assert_eq!(info.key.range().max(), rig.position.unwrap().txid());
    }

    #[test]
    fn snapshot_ignores_concurrent_backfill(history in histories()) {
        let mut rig = build(&history);
        rig.backfill_to(history.backfill.min(rig.txs.len()));
        // The other process only touches pages the WAL holds: those are in the map.
        let written: Vec<u32> = rig.txs.iter().flat_map(|tx| tx.pages.clone()).collect();
        let tears: Vec<(usize, u32)> = history
            .tears
            .iter()
            .filter(|(_, pgno)| written.contains(pgno))
            .copied()
            .collect();
        let mut racing = Racing {
            inner: std::mem::replace(&mut rig.db, FakeDb::new(PS)),
            reads: 0,
            tears,
        };
        let info = rig.snapshot_with(&mut racing, 1_000_000).unwrap();
        let (_, pages) = rig.read_back(&info);
        prop_assert_eq!(pages, rig.image());
    }
}

/// The history, then transactions committed after the last sync: the live case of a writer that
/// commits between the sync and the snapshot. The snapshot is bounded by the proof's synced end,
/// so it holds the history and none of the tail, whatever pages the tail writes or grows to.
#[test]
fn a_snapshot_never_holds_commits_past_the_synced_end() {
    proptest!(|(history in histories(), tail in prop::collection::vec(prop::collection::vec(1_u32..=12, 1..4), 1..4))| {
        let mut rig = build(&history);
        let synced = rig.txs.len();
        for pages in &tail {
            rig.commit(pages);
        }
        let info = rig.snapshot(1_000_000).unwrap();
        let (header, pages) = rig.read_back(&info);
        prop_assert_eq!(pages, rig.image_through(synced));
        prop_assert_eq!(header.fields().commit, rig.size_through(synced));
        prop_assert_eq!(info.key.range().max(), rig.position.unwrap().txid());
    });
}

/// Three transactions synced, two more of other page sets (the second larger, growing the
/// file) not synced. Page 3 is last written by the unsynced tail and is read from the database
/// file for the snapshot, which must hold the file's bytes and not the tail's frame.
#[test]
fn a_snapshot_taken_past_an_unsynced_tail_reads_the_synced_state() {
    let mut rig = Rig::new(3);
    rig.commit(&[1]);
    rig.commit(&[2, 4]);
    rig.commit(&[1, 4]);
    rig.sync(1000);
    rig.commit(&[3]);
    rig.commit(&[2, 5, 6, 7]);
    let info = rig.snapshot(5000).unwrap();
    let (header, pages) = rig.read_back(&info);
    assert_eq!(header.fields().commit, 4);
    assert_eq!(pages.keys().copied().collect::<Vec<u32>>(), [1, 2, 3, 4]);
    assert_eq!(pages[&3], db_fill(3), "page 3 comes from the database file");
    assert_eq!(pages, rig.image_through(3));
    assert_eq!(info.key.range().max(), rig.position.unwrap().txid());
}

fn two_commits() -> Rig {
    let mut rig = Rig::new(3);
    rig.commit(&[2]);
    rig.sync(1000);
    rig.commit(&[3]);
    rig.sync(2000);
    rig
}

#[test]
fn snapshot_header_has_no_wal_origin() {
    let mut rig = two_commits();
    let info = rig.snapshot(5000).unwrap();
    let (header, _) = rig.read_back(&info);
    let fields = header.fields();
    assert!(fields.wal.is_none());
    assert!(fields.pre_apply.is_none());
    assert!(!fields.tracked);
    assert_eq!(fields.node_id, 0);
    assert!(header.is_snapshot());
    assert_eq!(fields.commit, 3);
    assert_eq!(fields.timestamp, ts(5000));
}

#[test]
fn snapshot_key_is_level_9_from_1() {
    let mut rig = two_commits();
    let txid = rig.position.unwrap().txid();
    assert!(txid > Txid::MIN);
    let info = rig.snapshot(5000).unwrap();
    assert_eq!(info.key.level(), Level::SNAPSHOT);
    assert_eq!(info.key.range(), TxidRange::new(Txid::MIN, txid).unwrap());
    assert_eq!(rig.remote_files(), 1);
}

#[test]
fn snapshot_timestamp_never_predates_the_proof() {
    let mut rig = two_commits();
    let info = rig.snapshot(1).unwrap();
    let (header, _) = rig.read_back(&info);
    assert_eq!(header.fields().timestamp, ts(2000));
}

#[test]
fn snapshot_borrows_the_proof_so_the_checkpoint_can_use_it() {
    let mut rig = two_commits();
    rig.snapshot(5000).unwrap();
    rig.snapshot(6000).unwrap();
    assert!(rig.through.is_some());
}

#[test]
fn snapshot_mark_above_synced_is_bug() {
    let mut rig = Rig::new(2);
    rig.commit(&[1]);
    rig.sync(1000);
    rig.commit(&[2]);
    // nBackfill passed the synced end: this is not a proof from this read transaction.
    rig.wal.backfill(2);
    let failed = crate::reporting_bugs(|| rig.snapshot(2000)).unwrap_err();
    assert_eq!(failed.fault, Fault::Bug(BugSite::SnapshotScan));
    assert_eq!(rig.remote_files(), 0);
}

#[test]
fn snapshot_store_error_maps_by_from_remote() {
    let mut rig = two_commits();
    // from_staging would read this as local I/O.
    rig.remote.inject_failure(
        StoreOp::Upload,
        StoreError::Denied {
            op: StoreOp::Upload,
            denial: crate::store::Denial::said("denied"),
        },
    );
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::StoreDenied);
    assert_eq!(failed.key.level(), Level::SNAPSHOT);
    assert_eq!(rig.remote_files(), 0);
    // The same call, again, is the retry.
    rig.snapshot(5000).unwrap();
    assert_eq!(rig.remote_files(), 1);
}

#[test]
fn a_database_read_error_aborts_the_upload_and_maps_by_from_source() {
    let mut rig = two_commits();
    rig.db.inject(SourceOp::ReadPage, SourceError::Busy);
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::SqliteBusy);
    assert_eq!(rig.remote_files(), 0);
}

#[test]
fn a_wal_restarted_since_the_proof_is_wal_moved() {
    let mut rig = two_commits();
    rig.wal.force_restart();
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::WalMoved);
}

#[test]
fn a_retaken_read_transaction_is_read_tx_lost() {
    let mut rig = two_commits();
    rig.wal.set_epoch(rig.wal.epoch().next());
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::ReadTxLost);
}

#[test]
fn a_deleted_wal_is_unlinked() {
    let mut rig = two_commits();
    rig.wal.remove_file();
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::WalUnlinked);
}

#[test]
fn a_corrupt_committed_frame_is_never_snapshotted() {
    let mut rig = two_commits();
    let at = lsr_wal::HEADER_LEN + lsr_wal::FRAME_HEADER_LEN + 7;
    rig.wal.corrupt_byte(at);
    let failed = rig.snapshot(5000).unwrap_err();
    assert_eq!(failed.fault, Fault::WalCorruptBelowCommitted);
    assert_eq!(rig.remote_files(), 0);
}

#[test]
fn an_empty_wal_snapshots_the_database_file() {
    let mut rig = Rig::new(3);
    rig.sync(1000);
    let info = rig.snapshot(2000).unwrap();
    let (header, pages) = rig.read_back(&info);
    assert_eq!(header.fields().commit, 3);
    assert_eq!(pages, rig.image());
}
/// A snapshot begun from the rig's proof, written in slices: what a slice of `budget` did.
fn begun(rig: &mut Rig) -> Snapshotting {
    let proof = rig.through.as_ref().unwrap();
    block_on(Snapshotting::begin(
        proof,
        &mut rig.wal,
        &Replica(&rig.remote),
        ts(5000),
    ))
    .unwrap()
}

fn slice(
    rig: &mut Rig,
    snapshot: &mut Snapshotting,
    budget: u64,
) -> Result<Option<FileInfo>, Fault> {
    slice_at(rig, snapshot, budget, Some(snapshot.key().range().max()))
}

/// [`slice`] while the replica is confirmed to hold `confirmed`.
fn slice_at(
    rig: &mut Rig,
    snapshot: &mut Snapshotting,
    budget: u64,
    confirmed: Option<Txid>,
) -> Result<Option<FileInfo>, Fault> {
    let sources = (&mut rig.wal, &mut rig.db);
    block_on(snapshot.slice::<_, _, Replica<'_, MemStore>>(sources, budget, false, confirmed))
}

/// Pages of noise in the WAL, so the file is many slices long.
fn noisy() -> Rig {
    let mut rig = two_commits();
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    let noise: Vec<u8> = (0..PS.bytes())
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_be_bytes()[0]
        })
        .collect();
    rig.wal.append_tx(&[(pg(1), noise)], nz(3));
    rig.txs.push(Tx {
        fill: 0,
        pages: vec![1],
        size: 3,
    });
    rig.sync(3000);
    rig
}

#[test]
fn a_snapshot_in_slices_hands_over_no_more_than_each_budget_and_publishes_once_whole() {
    let mut rig = noisy();
    let whole = rig.snapshot(5000).unwrap();
    block_on(rig.remote.delete(&[whole.key])).unwrap();
    let mut snapshot = begun(&mut rig);
    let mut slices = 0_u64;
    // Every slice hands over bytes until the last, which publishes: a snapshot that stalls
    // fails here at once instead of looping until the test runner kills it.
    let limit = whole.size.div_ceil(100) + 2;
    let info = loop {
        assert!(
            slices < limit,
            "the snapshot did not finish within {limit} slices of 100 bytes"
        );
        let before = snapshot.handoff.sent;
        let sliced = slice(&mut rig, &mut snapshot, 100).unwrap();
        assert!(snapshot.handoff.sent - before <= 100);
        slices += 1;
        match sliced {
            Some(info) => break info,
            None => assert_eq!(rig.remote_files(), 0, "nothing is visible part-way"),
        }
    };
    assert!(slices > 5, "{slices}");
    assert_eq!(info.size, whole.size, "the same file as one written whole");
    assert_eq!(snapshot.handoff.sent, info.size);
    assert_eq!(rig.remote_files(), 1);
}

/// The slice that hands over the last byte publishes only once no part of the upload is in
/// flight: with one still out it publishes nothing and says it waits, and the next slice,
/// the part answered, publishes the file.
#[test]
fn the_last_slice_publishes_only_once_no_part_is_in_flight() {
    let mut rig = noisy();
    let store = Rereads {
        inner: rig.remote.clone(),
        ..Rereads::default()
    };
    store.asked().flights = std::iter::repeat_with(|| Ok(Flight::Room))
        .take(10_000)
        .collect();
    let proof = rig.through.as_ref().unwrap();
    let mut snapshot = block_on(Snapshotting::begin(
        proof,
        &mut rig.wal,
        &Replica(&store),
        ts(5000),
    ))
    .unwrap();
    let confirmed = Some(snapshot.key().range().max());
    let sources = (&mut rig.wal, &mut rig.db);
    let sliced =
        block_on(snapshot.slice::<_, _, Replica<'_, Rereads>>(sources, u64::MAX, false, confirmed))
            .unwrap();
    assert_eq!(sliced, None);
    assert!(snapshot.filling.whole() && snapshot.handoff.waits);
    assert_eq!(
        rig.remote_files(),
        0,
        "nothing is visible while a part is out"
    );
    store.asked().flights.clear();
    let sources = (&mut rig.wal, &mut rig.db);
    let sliced =
        block_on(snapshot.slice::<_, _, Replica<'_, Rereads>>(sources, u64::MAX, false, confirmed))
            .unwrap();
    assert!(sliced.is_some());
    assert_eq!(rig.remote_files(), 1);
}

/// Each slice first proves the read it began under: a fault, and no page read, when it does
/// not hold.
#[test]
fn a_slice_after_the_read_moved_ends_the_snapshot() {
    type Move = fn(&mut Rig);
    let moves: [(Move, Fault); 4] = [
        (
            |rig| rig.wal.set_epoch(rig.wal.epoch().next()),
            Fault::ReadTxLost,
        ),
        (|rig| rig.wal.force_restart(), Fault::WalMoved),
        (
            |rig| {
                rig.commit(&[2]);
                rig.backfill_to(rig.txs.len());
            },
            Fault::WalMoved,
        ),
        (|rig| rig.wal.remove_file(), Fault::WalUnlinked),
    ];
    for (moved, fault) in moves {
        let mut rig = noisy();
        let mut snapshot = begun(&mut rig);
        assert_eq!(slice(&mut rig, &mut snapshot, 100), Ok(None));
        moved(&mut rig);
        let reads = rig.db.reads();
        assert_eq!(slice(&mut rig, &mut snapshot, 100), Err(fault));
        assert_eq!(rig.db.reads(), reads);
        block_on(snapshot.abort());
        assert_eq!(rig.remote.scratch(), 0);
    }
}

/// A wal-index header read that meets a writer between its two copies (the source's
/// `SourceError::Busy`) is read again: the slice hands its bytes over and the snapshot goes on,
/// instead of ending and starting again from its first page.
#[test]
fn a_torn_wal_index_read_does_not_end_the_snapshot() {
    let mut rig = noisy();
    let mut snapshot = begun(&mut rig);
    assert_eq!(slice(&mut rig, &mut snapshot, 100), Ok(None));
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    let before = snapshot.handoff.sent;
    assert_eq!(slice(&mut rig, &mut snapshot, 100), Ok(None));
    assert!(snapshot.handoff.sent > before);
}

/// Torn reads are read again up to [`TORN_READS`] in all; one more ends the snapshot, as a
/// wal-index that never reads whole must.
#[test]
fn torn_wal_index_reads_end_the_snapshot_only_past_the_bound() {
    for (torn, ends) in [(TORN_READS - 1, false), (TORN_READS, true)] {
        let mut rig = noisy();
        let mut snapshot = begun(&mut rig);
        assert_eq!(slice(&mut rig, &mut snapshot, 100), Ok(None));
        for _ in 0..torn {
            rig.wal.inject(SourceOp::Committed, SourceError::Busy);
        }
        let sliced = slice(&mut rig, &mut snapshot, 100);
        let expected = if ends {
            Err(Fault::SqliteBusy)
        } else {
            Ok(None)
        };
        assert_eq!(sliced, expected, "{torn} torn reads");
        block_on(snapshot.abort());
    }
}

/// A database read that retakes the read transaction under the snapshot, as a checkpoint
/// that slipped in would.
struct Retaking {
    inner: FakeDb,
    wal: FakeWal,
}

impl PageSource for Retaking {
    fn page_count(&mut self) -> Result<DbPages, SourceError> {
        self.inner.page_count()
    }

    fn read_page(&mut self, pgno: PageNo, buf: &mut [u8]) -> Result<(), SourceError> {
        self.wal.set_epoch(self.wal.epoch().next());
        self.inner.read_page(pgno, buf)
    }
}

/// The last check comes after the last byte: a read that moved during the slice that
/// reached the end publishes nothing.
#[test]
fn a_read_that_moved_before_the_commit_publishes_nothing() {
    let mut rig = two_commits();
    let mut snapshot = begun(&mut rig);
    let mut db = Retaking {
        inner: std::mem::replace(&mut rig.db, FakeDb::new(PS)),
        wal: rig.wal.clone(),
    };
    let sources = (&mut rig.wal, &mut db);
    let confirmed = Some(snapshot.key().range().max());
    let sliced = block_on(snapshot.slice::<_, _, Replica<'_, MemStore>>(
        sources,
        u64::MAX,
        false,
        confirmed,
    ));
    assert_eq!(sliced, Err(Fault::ReadTxLost));
    assert_eq!(rig.remote_files(), 0);
}

/// A snapshot read to its end is not published before the replica is confirmed to hold its
/// transaction. It reads nothing while it waits, so a checkpoint that moves the read meanwhile
/// does not end it.
#[test]
fn a_whole_snapshot_waits_for_its_transaction_on_the_replica() {
    let mut rig = noisy();
    let mut snapshot = begun(&mut rig);
    let end = snapshot.key().range().max();
    assert!(!snapshot.held(None), "it still reads the database");
    for confirmed in [None, end.prev()] {
        assert_eq!(
            slice_at(&mut rig, &mut snapshot, u64::MAX, confirmed),
            Ok(None)
        );
        assert!(snapshot.whole() && snapshot.held(confirmed));
        assert_eq!(rig.remote_files(), 0);
    }
    assert!(!snapshot.held(Some(end)));
    rig.wal.set_epoch(rig.wal.epoch().next());
    let info = slice_at(&mut rig, &mut snapshot, 1, Some(end)).unwrap();
    assert_eq!(info.map(|info| info.key), Some(FileKey::snapshot(end)));
    assert_eq!(rig.remote_files(), 1);
}

/// Wraps a `MemStore` and records the size hint passed to each `begin_sized_upload`.
struct RecordingStore {
    inner: MemStore,
    hints: std::sync::Mutex<Vec<Option<u64>>>,
}

impl RecordingStore {
    fn new() -> Self {
        Self {
            inner: MemStore::new(),
            hints: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn hints(&self) -> Vec<Option<u64>> {
        self.hints.lock().unwrap().clone()
    }
}

impl ObjectStore for RecordingStore {
    type Upload = crate::mem::MemUpload;

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<crate::store::Listing, StoreError> {
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.inner.read(key, offset, len).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<crate::CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, crate::CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        self.hints.lock().unwrap().push(len);
        self.inner
            .begin_sized_upload(key, created_at, mode, len)
            .await
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys).await
    }

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }
}

/// `Snapshotting::begin` passes an upper-bound size hint to `begin_sized_upload` so stores
/// like S3 can auto-scale multipart part sizes for databases above 48.8 GiB (10,000 * 5 MiB).
#[test]
fn snapshot_begin_passes_upper_bound_size_hint_above_default_part_ceiling() {
    // 50 GiB database at 4 KiB pages: 13,107,200 pages, over S3's 48.8 GiB (10,000 * 5 MiB)
    // ceiling at the default 5 MiB part size.
    let ps = PageSize::new(4096).unwrap();
    let commit = nz(50 * 1024 * 1024 / 4);
    let salts = Salts {
        salt1: 11,
        salt2: 22,
    };
    let mut wal = FakeWal::new(ps, salts);
    let reader = WalReader::open(Cursor::new(wal.file_bytes())).unwrap();
    let cursor = reader.cursor_at_start();
    let last_page = crate::position::LastPage::new(
        PageNo::new(1, ps).unwrap(),
        PageChecksum::of(PageNo::new(1, ps).unwrap(), &vec![1_u8; ps.bytes()]),
    );
    let pos = Position::new(
        Txid::MIN,
        cursor,
        commit,
        last_page,
        ts(1000),
        Continuity::Broken,
    );
    let proof = crate::position::ReachedEnd::new(pos, wal.epoch())
        .confirm(&wal)
        .unwrap();

    let remote = RecordingStore::new();
    let snapshot = block_on(Snapshotting::begin(
        &proof,
        &mut wal,
        &Replica(&remote),
        ts(2000),
    ))
    .unwrap();
    block_on(snapshot.abort());

    let expected = lsr_ltx::max_encoded_len(ps, commit.get());
    assert_eq!(remote.hints(), vec![Some(expected)]);
    let default_ceiling = 10_000_u64 * 5 * 1024 * 1024;
    assert!(
        expected > default_ceiling,
        "hint {expected} must exceed 10,000 * 5 MiB ({default_ceiling}) so S3 scales part size"
    );
}
