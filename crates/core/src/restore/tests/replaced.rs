//! A level-0 file put again with other content while a restore to an instant reads the files before
//! it: the plan took the file by the created-at time it listed, so the content read must be no
//! newer than the instant either (G3 in docs/BEHAVIOR.md).

use super::*;
use crate::mem::wrapped::Compaction;

/// Transaction 3 of [`four_file_replica`], put again while the restore reads the snapshot: page 1
/// is 77, and the file is stamped `millis`, in its header and in the store.
fn put_again(store: MemStore, millis: i64) -> Wrapped {
    let store = Wrapped::new(store);
    store.compactions.lock().unwrap().push(Compaction {
        trigger: key(9, 1, 1),
        from: 0,
        put: vec![(key(0, 3, 3), stamped(range(3, 3), millis, &[77]))],
        delete: Vec::new(),
    });
    store
}

/// A file of 512-byte pages 1, 2 and on, one per seed, stamped `millis`, in a database of two
/// pages or as many as it holds.
fn stamped(txids: TxidRange, millis: i64, pages: &[u8]) -> Vec<u8> {
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: size(512),
        commit: u32::try_from(pages.len()).unwrap().max(2),
        txids,
        timestamp: Timestamp::from_unix_millis(millis),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for (pgno, seed) in (1..).zip(pages) {
        let pgno = PageNo::new(pgno, size(512)).unwrap();
        encoder
            .write_page(pgno, &page_of(size(512), *seed))
            .unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// The instant is 3.5 s. Transaction 3 was stamped 3 s when the restore listed it, and holds a
/// commit stamped 28 s when the restore reads it. The answer is a state from before the instant
/// or an error, never the later commit. Found by the simulator: a local course's file went over
/// a file the restore had planned (docs/decisions/D604.md).
#[test]
fn an_as_of_restore_never_takes_a_planned_file_put_again_after_the_instant() {
    for store in [MemStore::new(), MemStore::with_listed_last_modified()] {
        let store = put_again(fill_four(store), 28_000);
        let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
        let (result, sink) = run(&store, target);
        let pages = sink.published().map(|db| seeds(&db));
        let restored = result.expect("the newest state before the instant");
        assert!(
            restored.written() < Timestamp::from_unix_millis(3500),
            "restored {pages:?}, written {:?}",
            restored.written()
        );
        assert_eq!(restored.reached(), txid(2));
        assert_eq!(pages, Some(vec![1, 9, 3]));
    }
}

/// The other side of the edge: content stamped just before the instant is taken in one plan, and
/// content stamped at the instant is not.
#[test]
fn a_planned_file_put_again_is_taken_only_when_stamped_before_the_instant() {
    for (millis, reached, attempts) in [(3499, 3, 1), (3500, 2, 2)] {
        let store = put_again(four_file_replica(), millis);
        let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
        let restored = run(&store, target).0.unwrap();
        assert_eq!(restored.reached(), txid(reached), "stamped {millis}");
        assert_eq!(restored.attempts(), attempts, "stamped {millis}");
    }
}

/// The base is held to the instant as the files after it are: put again after the instant, it
/// leaves nothing to start from, and the restore says so.
#[test]
fn a_base_put_again_after_the_instant_is_not_the_start() {
    let store = Wrapped::new(four_file_replica());
    store.compactions.lock().unwrap().push(Compaction {
        trigger: key(9, 1, 1),
        from: 0,
        put: vec![(key(9, 1, 1), stamped(range(1, 1), 28_000, &[77, 77]))],
        delete: Vec::new(),
    });
    let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
    let (result, sink) = run(&store, target);
    assert!(
        matches!(&result, Err(RestoreError::NoPlan(no))
            if matches!(no.outcome(), PlanOutcome::NoSnapshot { .. })),
        "{result:?}"
    );
    assert_eq!(sink.published(), None);
}

/// The rest after a kept part is planned by transaction alone, from a listing that may already
/// show the later content, so its files are held to the instant too.
#[test]
fn the_rest_after_a_kept_part_never_takes_a_file_stamped_after_the_instant() {
    let store = Wrapped::new(four_file_replica());
    store.compactions.lock().unwrap().push(Compaction {
        trigger: key(9, 1, 1),
        from: 0,
        put: vec![(key(1, 2, 3), stamped(range(2, 3), 28_000, &[77]))],
        delete: vec![key(0, 2, 2), key(0, 3, 3)],
    });
    let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
    let (result, sink) = run(&store, target);
    assert!(
        matches!(&result, Err(RestoreError::NoPlan(no))
            if matches!(no.outcome(), PlanOutcome::AsOfInsideFile { .. })),
        "{result:?}"
    );
    assert_eq!(sink.published(), None);
}

/// A file read first because it may hold the whole database is held to the instant as well.
#[test]
fn a_whole_copy_put_again_after_the_instant_is_not_the_start() {
    let store = Wrapped::new(whole_copy_replica(1..=BIG).0);
    store.compactions.lock().unwrap().push(Compaction {
        trigger: key(0, 3, 3),
        from: 0,
        put: vec![(key(0, 3, 3), stamped(range(3, 3), 28_000, &[77, 77]))],
        delete: Vec::new(),
    });
    let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(3500));
    let (result, sink) = run(&store, target);
    assert_eq!(result.unwrap().reached(), txid(2));
    assert_eq!(seeds(&sink.published().unwrap())[..5], [1, 1, 1, 1, 2]);
}
