//! The counter walk at the edges of its limits: the byte cap, the boundary between what the
//! staged files covered and the replica files it still reads, and the check that the WAL did
//! not move under the local read (`docs/decisions/D397.md`).

use std::num::NonZeroU32;

use lsr_ltx::{Encoder, Header, HeaderFields, PageNo, PageSize, Timestamp, Txid, TxidRange};
use lsr_wal::Salts;

use super::{ByCounter, newest_page, older_by_counter};
use crate::conformance::block_on;
use crate::fault::Fault;
use crate::fault::role::{Replica, Staging};
use crate::inventory::Inventory;
use crate::layout::{FileInfo, FileKey, Level, ListedTime};
use crate::mem::MemStore;
use crate::source::{FakeDb, FakeWal, WalSource};
use crate::store::{ObjectStore, Upload, WriteMode};

fn ps() -> PageSize {
    PageSize::new(512).unwrap()
}

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn pg(n: u32) -> PageNo {
    PageNo::new(n, ps()).unwrap()
}

fn key(level: u8, min: u64, max: u64) -> FileKey {
    FileKey::new(
        Level::new(level).unwrap(),
        TxidRange::new(tx(min), tx(max)).unwrap(),
    )
}

/// An LTX file over `min..=max` whose pages are each one byte repeated; the database ends
/// at its highest page.
fn ltx(min: u64, max: u64, pages: &[(u32, u8)]) -> Vec<u8> {
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: ps(),
        commit: pages.iter().map(|(n, _)| *n).max().unwrap(),
        txids: TxidRange::new(tx(min), tx(max)).unwrap(),
        timestamp: Timestamp::from_unix_millis(1_000),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for (n, fill) in pages {
        encoder
            .write_page(pg(*n), &vec![*fill; ps().bytes()])
            .unwrap();
    }
    encoder.finish(None).unwrap().0
}

fn put(store: &MemStore, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let at = Timestamp::from_unix_millis(1_000);
        let mut upload = store
            .begin_upload(&key, at, WriteMode::Replace)
            .await
            .unwrap();
        upload.write(bytes).await.unwrap();
        upload.commit().await.unwrap();
    });
}

/// A listing entry for `key` that says the object is `size` bytes long.
fn listed(key: FileKey, size: u64) -> FileInfo {
    FileInfo {
        key,
        size,
        listed: ListedTime::LastModified(Timestamp::from_unix_millis(1_000)),
    }
}

/// The page the walk finds for page 2 at transaction `tip`, as a fill byte.
fn found(staging: &MemStore, remote: &MemStore, files: &[FileInfo], tip: u64) -> Option<u8> {
    let inventory = Inventory::from_files(files.iter().copied()).unwrap();
    let stores = (&Staging(staging), &Replica(remote), &inventory);
    block_on(newest_page(stores, tx(tip), None, pg(2)))
        .unwrap()
        .map(|page| page[0])
}

/// The byte cap is 4 MiB by listed size: a file listed at exactly 4 MiB is read, one listed a
/// byte longer ends the walk with no evidence.
#[test]
fn a_replica_file_of_exactly_four_mib_is_read_and_one_byte_more_is_not() {
    let remote = MemStore::default();
    let snapshot = key(9, 1, 1);
    put(&remote, snapshot, &ltx(1, 1, &[(1, 1), (2, 7)]));
    let staging = MemStore::default();
    for (size, want) in [(4 * 1024 * 1024, Some(7)), (4 * 1024 * 1024 + 1, None)] {
        let got = found(&staging, &remote, &[listed(snapshot, size)], 1);
        assert_eq!(got, want, "a file listed at {size} bytes");
    }
}

/// A replica file that starts exactly where the staged files the walk read begin covers
/// nothing they did not, so the walk skips it and reads below. Here the replica's copy of
/// transaction 2 holds page 2 and staging's does not (it never happens in a real replica, which
/// makes the skip visible): the page must come from the snapshot under them.
#[test]
fn a_replica_file_starting_where_staging_began_is_skipped() {
    let staging = MemStore::default();
    put(&staging, key(0, 2, 2), &ltx(2, 2, &[(1, 1), (3, 3)]));
    let remote = MemStore::default();
    let (snapshot, two) = (key(9, 1, 1), key(0, 2, 2));
    put(&remote, snapshot, &ltx(1, 1, &[(1, 1), (2, 0x11)]));
    put(&remote, two, &ltx(2, 2, &[(1, 1), (2, 0x22)]));
    let files = [listed(snapshot, 1), listed(two, 1)];
    assert_eq!(found(&staging, &remote, &files, 2), Some(0x11));
}

/// The local counter is read under one wal-index read: a WAL whose end moved, or whose read
/// lock was taken again, between that read and the check after the pages, is `WalMoved`,
/// whichever of the two changed alone.
#[test]
fn a_wal_that_moved_only_its_end_or_only_its_epoch_is_walmoved() {
    let one = NonZeroU32::new(1).unwrap();
    for moved in [None, Some("end"), Some("epoch")] {
        let mut wal = FakeWal::new(ps(), Salts { salt1: 1, salt2: 2 });
        let mut db = FakeDb::new(ps());
        db.link(&wal);
        wal.append_tx(&[(pg(1), vec![1; ps().bytes()])], one);
        let committed = wal.committed().unwrap();
        match moved {
            Some("end") => {
                wal.append_tx(&[(pg(1), vec![2; ps().bytes()])], one);
            }
            Some(_) => wal.set_epoch(wal.epoch().next()),
            None => {}
        }
        let after = wal.committed().unwrap();
        if moved == Some("end") {
            assert_eq!(after.epoch(), committed.epoch(), "only the end moved");
        } else {
            assert_eq!(after.end(), committed.end(), "only the epoch moved");
        }
        let (staging, remote) = (MemStore::default(), MemStore::default());
        let inventory = Inventory::default();
        let stores = (&Staging(&staging), &Replica(&remote), &inventory);
        let got = block_on(older_by_counter(
            &mut wal,
            None,
            (committed, ps()),
            &mut db,
            stores,
            tx(1),
            None,
        ));
        match moved {
            Some(_) => assert_eq!(got, Err(Fault::WalMoved), "{moved:?}"),
            None => assert_eq!(got, Ok(ByCounter::Missing), "a file of no pages"),
        }
    }
}
