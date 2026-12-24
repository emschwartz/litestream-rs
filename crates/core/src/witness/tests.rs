//! What the boot's pass makes of the staged files it is handed. The pass inside a boot is
//! driven through the actor (`crate::actor` tests, `witness`) and the simulator.

use std::io::Cursor;

use lsr_ltx::{Encoder, HeaderFields, PageNo, PageSize, Timestamp, TxidRange, WalOrigin};

use super::*;
use crate::conformance::block_on;
use crate::fault::role::{Replica, Role, Staging};
use crate::layout::Level;
use crate::mem::MemStore;

fn txid(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn key(n: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::single(txid(n)))
}

/// The WAL span of `frames` frames from frame `first` (counting from 0) of the generation
/// salted `salt`.
fn span(first: u64, frames: u64, salt: u32) -> Option<WalOrigin> {
    // A frame header and a page of `PageSize::MIN`; the first frame follows the WAL header.
    const FRAME: u64 = 536;
    WalOrigin::new(
        first.saturating_mul(FRAME).saturating_add(32),
        frames.saturating_mul(FRAME),
        salt,
        salt,
    )
}

/// A whole file for transaction `n` whose header names the WAL span `wal`.
fn file_from(n: u64, fill: u8, wal: Option<WalOrigin>) -> Vec<u8> {
    let page_size = PageSize::MIN;
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size,
        commit: 1,
        txids: TxidRange::single(txid(n)),
        timestamp: Timestamp::from_unix_millis(1),
        pre_apply: None,
        wal,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    encoder
        .write_page(
            PageNo::new(1, page_size).unwrap(),
            &vec![fill; page_size.bytes()],
        )
        .unwrap();
    encoder.finish(None).unwrap().0
}

#[test]
fn a_file_longer_than_one_read_is_decoded_whole() {
    let page_size = PageSize::new(4096).unwrap();
    let count = 300_u32;
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size,
        commit: count,
        txids: TxidRange::single(txid(1)),
        timestamp: Timestamp::from_unix_millis(1),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    // Bytes LZ4 cannot shrink, so the file outgrows one read.
    let mut state = 0x9e37_79b9_u32;
    let mut noise = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state.to_le_bytes()[0]
    };
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for n in 1..=count {
        let data: Vec<u8> = (0..page_size.bytes()).map(|_| noise()).collect();
        encoder
            .write_page(PageNo::new(n, page_size).unwrap(), &data)
            .unwrap();
    }
    let bytes = encoder.finish(None).unwrap().0;
    assert!(
        bytes.len() > usize::try_from(READ.get()).unwrap(),
        "{}",
        bytes.len()
    );
    let store = crate::mem::MemStore::new();
    crate::conformance::block_on(async {
        let mut up = store
            .begin_upload(
                &key(1),
                Timestamp::from_unix_millis(1),
                crate::store::WriteMode::Replace,
            )
            .await
            .unwrap();
        crate::store::Upload::write(&mut up, &bytes).await.unwrap();
        crate::store::Upload::commit(up).await.unwrap();
    });
    let decoded = crate::conformance::block_on(walk(
        &store,
        key(1),
        Staging::<crate::mem::MemStore>::fault,
        |_| Ok(()),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(decoded.fields().commit, 300);
}

fn put(store: &MemStore, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = store
            .begin_upload(
                &key,
                Timestamp::from_unix_millis(1),
                crate::store::WriteMode::Replace,
            )
            .await
            .unwrap();
        crate::store::Upload::write(&mut up, bytes).await.unwrap();
        crate::store::Upload::commit(up).await.unwrap();
    });
}

/// A store holding one file per `(transaction, span)`.
fn holding(files: &[(u64, Option<WalOrigin>)]) -> MemStore {
    let store = MemStore::new();
    for (n, wal) in files {
        put(&store, key(*n), &file_from(*n, 7, *wal));
    }
    store
}

/// The boot's pass with no WAL to compare with.
fn pass_reading(
    read: LinkRead,
    staging: &MemStore,
    remote: &MemStore,
    confirmed: Option<u64>,
) -> Scan {
    block_on(scan(
        &Staging(staging),
        Base::Replica(
            &Replica(remote),
            confirmed.map(txid),
            confirmed.map(|n| (FileKey::staged(txid(n)), read)),
        ),
        None::<BootWal<'_, Cursor<Vec<u8>>>>,
    ))
    .unwrap()
}

fn pass(staging: &MemStore, remote: &MemStore, confirmed: Option<u64>) -> Scan {
    pass_reading(LinkRead::Header, staging, remote, confirmed)
}

/// The newest pending transaction the pass found whole and chained.
fn through(scan: &Scan) -> Option<u64> {
    scan.through.map(Txid::get)
}

/// Files that each start where the one before ended get a token apiece, oldest first, and
/// every one is kept for recovery.
#[test]
fn pending_files_that_chain_are_all_witnessed() {
    let staging = holding(&[(1, span(0, 1, 5)), (2, span(1, 2, 5)), (3, span(3, 1, 5))]);
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, None);
    assert_eq!(through(&found), Some(3));
    // Only the newest file read is kept for recovery.
    assert!(found.scanned.get(&txid(3)).is_some());
    assert!(found.scanned.get(&txid(2)).is_none());
}

/// The key is part of what a read verifies: a whole, valid file for another transaction
/// under this key is no file of this key's.
#[test]
fn a_file_under_another_transactions_key_does_not_read() {
    let staging = MemStore::new();
    put(&staging, key(1), &file_from(2, 7, span(0, 1, 5)));
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, Some((key(1), Bad::Unreadable)));
    assert_eq!(through(&found), None);
    assert!(found.scanned.get(&txid(1)).is_none());
}

/// A pending file must say where in the WAL it came from.
#[test]
fn a_pending_file_that_names_no_wal_range_does_not_chain() {
    let staging = holding(&[(1, None)]);
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, Some((key(1), Bad::Unchained)));
    assert_eq!(through(&found), None);
}

/// A file that starts neither where the one before it ended nor at the first frame is
/// refused with all after it, and the files before it keep their tokens. The same offsets
/// in another generation do not chain either.
#[test]
fn a_pending_file_from_elsewhere_in_the_wal_ends_the_run() {
    for second in [span(4, 1, 5), span(1, 1, 6), span(2, 1, 5)] {
        let staging = holding(&[(1, span(0, 1, 5)), (2, second), (3, span(5, 1, 5))]);
        let found = pass(&staging, &MemStore::new(), None);
        assert_eq!(found.bad, Some((key(2), Bad::Unchained)), "{second:?}");
        assert_eq!(through(&found), Some(1));
    }
}

/// A file at the first frame starts a generation or a snapshot, whatever came before it.
#[test]
fn a_pending_file_at_the_first_frame_starts_a_run() {
    let staging = holding(&[(1, span(0, 3, 5)), (2, span(0, 1, 6))]);
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, None);
    assert_eq!(through(&found), Some(2));
}

/// A transaction with no staged file leaves a gap no upload may cross.
#[test]
fn a_gap_in_the_pending_transactions_ends_the_run() {
    let staging = holding(&[(1, span(0, 1, 5)), (3, span(1, 1, 5))]);
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, Some((key(3), Bad::Unchained)));
    assert_eq!(through(&found), Some(1));
    let staging = holding(&[(2, span(0, 1, 5))]);
    let found = pass(&staging, &MemStore::new(), None);
    assert_eq!(found.bad, Some((key(2), Bad::Unchained)));
}

/// The staged copy of the replica's newest file gives the first pending file its link and
/// gets no token itself: the replica, which holds nothing here, is not asked.
#[test]
fn the_confirmed_files_staged_copy_links_the_first_pending_file() {
    let staging = holding(&[(1, span(0, 1, 5)), (2, span(1, 1, 5))]);
    let found = pass(&staging, &MemStore::new(), Some(1));
    assert_eq!(found.bad, None);
    assert_eq!(through(&found), Some(2));
}

/// With the replica's newest file gone from staging, its link is read from the replica: a
/// pending file that follows it chains, one that does not is refused.
#[test]
fn the_replicas_newest_file_links_the_first_pending_file_when_staging_lacks_it() {
    let remote = holding(&[(1, span(0, 1, 5))]);
    let found = pass(&holding(&[(2, span(1, 1, 5))]), &remote, Some(1));
    assert_eq!((found.bad, through(&found)), (None, Some(2)));
    let found = pass(&holding(&[(2, span(2, 1, 5))]), &remote, Some(1));
    assert_eq!(found.bad, Some((key(2), Bad::Unchained)));
}

/// A replica's newest file whose header does not decode, or names another transaction, says
/// nothing of whether a pending file follows it: the replica is corrupt, and no staged file is
/// refused for it. A file at the first frame needs no word from it.
#[test]
fn a_replica_tail_that_does_not_decode_condemns_no_staged_file() {
    // The first salt changed behind a header that decodes: only the whole file shows it.
    let mut salted = file_from(1, 7, span(0, 1, 5));
    salted[64] ^= 1;
    let unread = Some((key(2), Bad::Unlinked(Fault::RemoteCorrupt)));
    let unchained = Some((key(2), Bad::Unchained));
    for (bytes, by_header) in [
        (b"not an ltx file".to_vec(), unread),
        (file_from(3, 7, span(0, 1, 5)), unread),
        (salted, unchained),
    ] {
        let remote = MemStore::new();
        put(&remote, key(1), &bytes);
        let staging = holding(&[(2, span(1, 1, 5))]);
        assert_eq!(pass(&staging, &remote, Some(1)).bad, by_header);
        let whole = pass_reading(LinkRead::Whole, &staging, &remote, Some(1));
        assert_eq!(whole.bad, unread);
    }
    let remote = MemStore::new();
    put(&remote, key(1), b"not an ltx file");
    let found = pass(&holding(&[(2, span(0, 1, 5))]), &remote, Some(1));
    assert_eq!((found.bad, through(&found)), (None, Some(2)));
}

/// The pass with no replica to ask.
fn pass_from_oldest(staging: &MemStore) -> Scan {
    block_on(scan(
        &Staging(staging),
        Base::<Replica<'_, MemStore>>::Oldest,
        None::<BootWal<'_, Cursor<Vec<u8>>>>,
    ))
    .unwrap()
}

/// With no replica asked, the oldest staged file stands where the replica's newest would:
/// it gets no token and may start anywhere, and every file after it is pending.
#[test]
fn with_no_replica_the_oldest_staged_file_is_the_base() {
    let staging = holding(&[(3, span(4, 1, 5)), (4, span(5, 1, 5)), (5, span(6, 2, 5))]);
    let found = pass_from_oldest(&staging);
    assert_eq!(found.bad, None);
    assert_eq!(through(&found), Some(5));
}

/// The files after the base must chain from it, with no gap, and the base must read whole.
#[test]
fn with_no_replica_the_files_after_the_oldest_must_follow_it() {
    let found = pass_from_oldest(&holding(&[(3, span(4, 1, 5)), (5, span(5, 1, 5))]));
    assert_eq!(found.bad, Some((key(5), Bad::Unchained)));
    let found = pass_from_oldest(&holding(&[(3, span(4, 1, 5)), (4, span(7, 1, 5))]));
    assert_eq!(found.bad, Some((key(4), Bad::Unchained)));
    let staging = holding(&[(4, span(5, 1, 5))]);
    put(&staging, key(3), b"not an ltx file");
    let found = pass_from_oldest(&staging);
    assert_eq!(found.bad, Some((key(3), Bad::Unreadable)));
    assert_eq!(through(&pass_from_oldest(&MemStore::new())), None);
}

#[test]
fn a_staging_listing_whose_cursor_never_advances_is_a_fault_not_a_loop() {
    let staging = crate::stuck::StuckListing::new(MemStore::new());
    let got = block_on(scan(
        &Staging(&staging),
        Base::Replica(&Replica(&MemStore::new()), None, None),
        None::<crate::recover::BootWal<'_, Cursor<Vec<u8>>>>,
    ));
    assert_eq!(got.err(), Some(crate::fault::Fault::LocalIo));
}
