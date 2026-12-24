//! A chain that grows the database over a page and never writes it. SQLite writes every page
//! it grows into, so the page is missing from the replica and the restore refuses, judged
//! where the chain ends.

use super::super::unwritten::Unwritten;
use super::*;
use crate::mem::wrapped::Compaction;

/// A level-9 snapshot of pages 1 to 3, then one level-0 file for each of `files`, from
/// transaction 2: its commit and its pages.
fn chain(files: &[(u32, &[(u32, u8)])]) -> MemStore {
    let store = MemStore::new();
    put_spec(
        &store,
        9,
        &Spec::plain(512, 3, 1, 1, &[(1, 1), (2, 2), (3, 3)]),
    );
    for (t, (commit, pages)) in (2..).zip(files) {
        put_spec(&store, 0, &Spec::plain(512, *commit, t, t, pages));
    }
    store
}

/// The file and page a refused latest restore of `store` names; nothing was published.
fn refused(store: &impl ObjectStore) -> (FileKey, u32) {
    let (result, sink) = run(store, RestoreTarget::Latest);
    assert!(sink.published().is_none());
    match file_fault(result) {
        (key, FileFault::PageNotWritten { pgno }) => (key, pgno.get()),
        other => panic!("expected an unwritten page, got {other:?}"),
    }
}

fn restored(store: &impl ObjectStore, target: RestoreTarget) -> Vec<u8> {
    let (result, sink) = run(store, target);
    result.unwrap();
    seeds(&sink.published().unwrap())
}

/// Page 3 is dropped by a shrink and the regrowth writes page 4 alone. The snapshot's page
/// 3 is gone, and zeros were never committed there.
#[test]
fn a_page_a_shrink_dropped_and_the_regrowth_left_out_is_refused() {
    let store = chain(&[(3, &[(2, 9)]), (2, &[(1, 5)]), (4, &[(4, 7)])]);
    assert_eq!(refused(&store), (key(0, 4, 4), 3));
}

#[test]
fn a_growth_that_skips_a_page_is_refused() {
    let store = chain(&[(5, &[(5, 5)])]);
    assert_eq!(refused(&store), (key(0, 2, 2), 4));
}

#[test]
fn a_growth_that_stops_short_of_its_commit_is_refused() {
    let store = chain(&[(5, &[(4, 4)])]);
    assert_eq!(refused(&store), (key(0, 2, 2), 5));
}

/// The first page left is named, with the file that grew over it, not the last one applied.
#[test]
fn the_file_named_is_the_one_that_grew_over_the_first_page_left() {
    let store = chain(&[(5, &[(5, 5)]), (7, &[(4, 4), (7, 7)]), (7, &[(1, 8)])]);
    assert_eq!(refused(&store), (key(0, 3, 3), 6));
}

#[test]
fn a_later_file_that_writes_the_page_fills_it() {
    let store = chain(&[(5, &[(5, 5)]), (5, &[(4, 4)])]);
    assert_eq!(restored(&store, RestoreTarget::Latest), [1, 2, 3, 4, 5]);
}

#[test]
fn a_later_shrink_that_drops_the_unwritten_pages_clears_them() {
    let store = chain(&[(6, &[(6, 6)]), (3, &[(1, 5)])]);
    assert_eq!(restored(&store, RestoreTarget::Latest), [5, 2, 3]);
    // Cut part of the way, and the rest written.
    let store = chain(&[(6, &[(6, 6)]), (4, &[(4, 4)])]);
    assert_eq!(restored(&store, RestoreTarget::Latest), [1, 2, 3, 4]);
}

#[test]
fn a_restore_to_before_the_growth_succeeds() {
    let store = chain(&[(3, &[(2, 9)]), (5, &[(5, 5)])]);
    assert_eq!(restored(&store, RestoreTarget::Txid(txid(2))), [1, 9, 3]);
    assert_eq!(refused(&store), (key(0, 3, 3), 4));
}

/// The writer compacts files 3 and 4 while the snapshot downloads: the snapshot and file 2
/// are kept, and what file 2 grew over is still judged after the rest is planned again.
#[test]
fn a_page_left_out_in_the_kept_part_is_judged_after_the_rest_is_planned_again() {
    let compacting = |merged: &[(u32, u8)]| {
        let store = Wrapped::new(chain(&[(5, &[(5, 5)]), (5, &[(1, 8)]), (5, &[(2, 9)])]));
        let merged = Spec::plain(512, 5, 3, 4, merged).encode();
        store.compactions.lock().unwrap().push(Compaction {
            trigger: key(9, 1, 1),
            from: 0,
            put: vec![(key(1, 3, 4), merged)],
            delete: vec![key(0, 3, 3), key(0, 4, 4)],
        });
        store
    };
    let store = compacting(&[(1, 8), (2, 9)]);
    assert_eq!(refused(&store), (key(0, 2, 2), 4));
    assert_eq!(store.reads_of(key(9, 1, 1)), 1, "the snapshot was kept");
    let store = compacting(&[(1, 8), (2, 9), (4, 4)]);
    assert_eq!(restored(&store, RestoreTarget::Latest), [8, 9, 3, 4, 5]);
    assert_eq!(store.reads_of(key(9, 1, 1)), 1, "the snapshot was kept");
}

/// A file that grows the database past a page for every run a restore tracks, and one more,
/// writing every other page: pages 4, 6, 8 and on are left out.
fn sparse_growth() -> (u32, Vec<(u32, u8)>, Vec<u32>) {
    let runs = u32::try_from(MAX_UNWRITTEN_RUNS).unwrap() + 1;
    let commit = 3 + 2 * runs;
    let written = (0..runs).map(|run| (5 + 2 * run, 5)).collect();
    let left = (0..runs).map(|run| 4 + 2 * run).collect();
    (commit, written, left)
}

#[test]
fn past_the_runs_tracked_the_lowest_page_left_out_is_still_named() {
    let (commit, written, _) = sparse_growth();
    let store = chain(&[(commit, &written)]);
    assert_eq!(refused(&store), (key(0, 2, 2), 4));
}

/// Every page left out is written by the next file, the one past the limit too: the restore
/// cannot tell, so it refuses and does not guess.
#[test]
fn past_the_runs_tracked_a_fill_of_every_page_is_still_refused() {
    let (commit, written, left) = sparse_growth();
    let fill: Vec<(u32, u8)> = left.iter().map(|pgno| (*pgno, 4)).collect();
    let store = chain(&[(commit, &written), (commit, &fill)]);
    let (result, sink) = run(&store, RestoreTarget::Latest);
    assert!(sink.published().is_none());
    let (at, fault) = file_fault(result);
    assert_eq!(at, key(0, 2, 2));
    let dropped = *left.last().unwrap();
    assert!(
        matches!(fault, FileFault::TooManyUnwrittenRuns { pgno } if pgno.get() == dropped),
        "{fault:?}"
    );
}

/// A later file that cuts the database below the first run dropped, and writes the others,
/// leaves nothing unknown.
#[test]
fn past_the_runs_tracked_a_cut_below_the_dropped_runs_clears_them() {
    let (commit, written, mut left) = sparse_growth();
    let dropped = left.pop().unwrap();
    let fill: Vec<(u32, u8)> = left.iter().map(|pgno| (*pgno, 4)).collect();
    let store = chain(&[(commit, &written), (dropped - 1, &fill)]);
    let db = restored(&store, RestoreTarget::Latest);
    assert_eq!(db.len(), usize::try_from(dropped - 1).unwrap());
}

/// The page a tracker refuses the chain for, and whether it says the page was left out or
/// only that it no longer knows.
fn named(judged: Result<(), RestoreError>) -> Option<(u32, bool)> {
    match judged {
        Ok(()) => None,
        Err(RestoreError::File {
            fault: FileFault::PageNotWritten { pgno },
            ..
        }) => Some((pgno.get(), true)),
        Err(RestoreError::File {
            fault: FileFault::TooManyUnwrittenRuns { pgno },
            ..
        }) => Some((pgno.get(), false)),
        Err(other) => panic!("{other:?}"),
    }
}

/// SQLite never writes the lock page, so a growth to it or across it leaves nothing out.
#[test]
fn the_lock_page_is_not_a_page_left_out() {
    let ps = size(512);
    let lock = lock_page(ps);
    let at = key(0, 2, 2);
    let page = |n| PageNo::new(n, ps).unwrap();
    let pages = DbPages::new;
    let mut unwritten = Unwritten::<MAX_UNWRITTEN_RUNS>::default();
    unwritten.resize(pages(lock - 2), pages(lock), ps, at);
    unwritten.write(page(lock - 1), ps);
    assert_eq!(named(unwritten.judge()), None);
    unwritten.resize(pages(lock), pages(lock + 1), ps, at);
    unwritten.write(page(lock + 1), ps);
    assert_eq!(named(unwritten.judge()), None);
    // A growth across it that writes neither side names the page below, then the one above.
    unwritten.resize(pages(lock + 1), pages(lock - 2), ps, at);
    unwritten.resize(pages(lock - 2), pages(lock + 1), ps, at);
    assert_eq!(named(unwritten.judge()), Some((lock - 1, true)));
    unwritten.write(page(lock - 1), ps);
    assert_eq!(named(unwritten.judge()), Some((lock + 1, true)));
}

#[derive(Clone, Copy, Debug)]
enum Change {
    Resize(u32),
    Write(u32),
}

fn changes() -> impl Strategy<Value = Vec<Change>> {
    let change = prop_oneof![
        (0_u32..32).prop_map(Change::Resize),
        (1_u32..32).prop_map(Change::Write),
    ];
    prop::collection::vec(change, 0..48)
}

proptest! {
    /// Against a set of every page left out. With room for every run the answer is the set's
    /// lowest page. Past a bound of 2 runs, a chain with a page left out is still never
    /// passed, and a page said to be left out is one.
    #[test]
    fn the_runs_say_what_a_set_of_pages_says(changes in changes()) {
        let ps = size(512);
        let at = key(0, 2, 2);
        let mut roomy = Unwritten::<32>::default();
        let mut tight = Unwritten::<2>::default();
        let mut left = BTreeSet::new();
        let mut commit = 0_u32;
        for change in changes {
            match change {
                Change::Resize(next) => {
                    roomy.resize(DbPages::new(commit), DbPages::new(next), ps, at);
                    tight.resize(DbPages::new(commit), DbPages::new(next), ps, at);
                    left.retain(|pgno| *pgno <= next);
                    left.extend(commit + 1..=next);
                    commit = next;
                }
                Change::Write(pgno) if pgno <= commit => {
                    let page = PageNo::new(pgno, ps).unwrap();
                    roomy.write(page, ps);
                    tight.write(page, ps);
                    left.remove(&pgno);
                }
                Change::Write(_) => {}
            }
            let lowest = left.first().copied();
            prop_assert_eq!(named(roomy.judge()), lowest.map(|pgno| (pgno, true)));
            match named(tight.judge()) {
                None => prop_assert_eq!(lowest, None),
                Some((pgno, true)) => prop_assert!(left.contains(&pgno), "{pgno} of {left:?}"),
                Some((_, false)) => {}
            }
        }
    }
}
