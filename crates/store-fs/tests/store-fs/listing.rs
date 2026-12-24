//! What a listing of a directory asks of the filesystem: a stat for each file of the page it
//! returns and one past it, not one for every file of the level.

use lsr_core::conformance::block_on;
use lsr_core::{CorruptCause, FileKey, Level, Listing, ObjectStore, PageLimit, StoreError};
use lsr_ltx::TxidRange;
use lsr_store_fs::FsStore;

use crate::memory::txid;
use crate::opens::Watched;

fn key(id: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::new(txid(id), txid(id)).unwrap())
}

/// A level 0 holding `files` files, one transaction each from 1.
fn level_of(files: u64) -> (tempfile::TempDir, FsStore<Watched>, Watched) {
    let dir = tempfile::tempdir().unwrap();
    let watched = Watched::default();
    let store = FsStore::with_fs(dir.path(), watched.clone());
    std::fs::create_dir_all(store.level_dir(Level::ZERO)).unwrap();
    for id in 1..=files {
        std::fs::write(store.file_path(&key(id)), b"x").unwrap();
    }
    (dir, store, watched)
}

fn page(
    store: &FsStore<Watched>,
    after: Option<TxidRange>,
    limit: u16,
) -> Result<Listing, StoreError> {
    block_on(store.list(Level::ZERO, after, PageLimit::new(limit).unwrap()))
}

/// Every page of the level, `limit` files at a time.
fn walk(store: &FsStore<Watched>, limit: u16) -> Vec<Vec<FileKey>> {
    let mut pages = Vec::new();
    let mut after = None;
    loop {
        let listing = page(store, after, limit).unwrap();
        pages.push(listing.files.iter().map(|file| file.key).collect());
        after = listing.next;
        if after.is_none() {
            return pages;
        }
    }
}

/// A staging directory holds tens of thousands of files after an outage, and a stat of every one
/// on every page makes listing it quadratic.
#[test]
fn a_listing_stats_only_the_files_of_its_page_and_one_past_it() {
    let (_dir, store, watched) = level_of(25);
    let pages = walk(&store, 10);
    let expected: [Vec<FileKey>; 3] = [
        (1..=10).map(key).collect(),
        (11..=20).map(key).collect(),
        (21..=25).map(key).collect(),
    ];
    assert_eq!(pages, expected);
    // Eleven for each of the first two pages (the eleventh says there is a next one), then five.
    assert_eq!(watched.calls().stats, 27);
}

/// A compaction deletes files while a listing reads the directory. The one that is gone must not
/// count against the page, or the listing would report no next page and end early.
#[test]
fn a_file_gone_under_a_listing_does_not_end_it() {
    let (_dir, store, watched) = level_of(3);
    watched.calls().gone = Some(store.file_path(&key(2)));
    assert_eq!(walk(&store, 1), [vec![key(1)], vec![key(3)]]);
}

#[test]
fn an_entry_that_is_no_file_fails_the_page_that_reaches_it() {
    let (_dir, store, _watched) = level_of(3);
    std::fs::create_dir(store.file_path(&key(4))).unwrap();
    let corrupt = Err(StoreError::Corrupt {
        key: Some(key(4)),
        cause: CorruptCause::NotARegularFile,
    });
    page(&store, None, 1).unwrap();
    assert_eq!(page(&store, Some(key(2).range()), 1), corrupt);
    // Behind the cursor it is not on any page asked for.
    assert_eq!(page(&store, Some(key(4).range()), 1).unwrap().files, []);
}
