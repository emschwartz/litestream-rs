use lsr_core::{CreatedAt, FileKey, Level, ListedTime};
use lsr_ltx::TxidRange;
use proptest::prelude::*;

use super::*;

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn file(level: u8, min: u64, max: u64, at: i64) -> FileInfo {
    FileInfo {
        key: FileKey::new(
            Level::new(level).unwrap(),
            TxidRange::new(tx(min), tx(max)).unwrap(),
        ),
        size: 1,
        listed: ListedTime::Created(CreatedAt::metadata(Timestamp::from_unix_millis(at))),
    }
}

fn expect_txid(files: &[FileInfo], target: u64) -> Expected {
    txid(files, &Reach::over(files, |_| true), tx(target))
}

fn at(millis: i64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

#[test]
fn a_txid_that_a_chain_reaches_plans() {
    let files = [file(0, 1, 1, 10), file(0, 2, 2, 20), file(1, 1, 2, 20)];
    assert_eq!(expect_txid(&files, 1), Expected::Plan(tx(1)));
    assert_eq!(expect_txid(&files, 2), Expected::Plan(tx(2)));
}

#[test]
fn a_txid_inside_a_compacted_file_is_inside_it() {
    let files = [file(0, 1, 1, 10), file(1, 2, 3, 30)];
    let want = Expected::InsideFile {
        reach: Some(tx(1)),
        target: tx(2),
    };
    assert_eq!(expect_txid(&files, 2), want);
    let refused = |key: FileKey| {
        Answer::Refused(PlanOutcome::InsideFile {
            requested: tx(2),
            file: key,
        })
    };
    assert!(allows(&want, &files, &refused(files[1].key)));
    assert!(!allows(&want, &files, &refused(files[0].key)));
}

#[test]
fn a_txid_below_the_only_base_is_inside_it() {
    let files = [file(9, 1, 5, 50), file(0, 6, 6, 60)];
    let want = Expected::InsideFile {
        reach: None,
        target: tx(3),
    };
    assert_eq!(expect_txid(&files, 3), want);
    assert_eq!(expect_txid(&files, 6), Expected::Plan(tx(6)));
}

#[test]
fn no_file_at_transaction_one_is_no_snapshot() {
    let files = [file(0, 2, 2, 20)];
    assert_eq!(expect_txid(&files, 2), Expected::NoSnapshot);
}

#[test]
fn a_hole_is_a_gap() {
    let files = [file(0, 1, 1, 10), file(0, 3, 3, 30)];
    assert_eq!(expect_txid(&files, 3), Expected::Gap);
    assert_eq!(as_of(&files, at(35)), Expected::Gap);
}

#[test]
fn only_a_refused_snapshot_past_the_reach_is_malformed() {
    let files = [file(0, 1, 1, 10), file(9, 2, 3, 30)];
    assert_eq!(expect_txid(&files, 3), Expected::MalformedSnapshot);
}

#[test]
fn as_of_plans_to_the_last_file_created_before_the_instant() {
    let files = [file(0, 1, 1, 10), file(0, 2, 2, 20), file(0, 3, 3, 30)];
    assert_eq!(as_of(&files, at(5)), Expected::NoSnapshot);
    assert_eq!(as_of(&files, at(20)), Expected::Plan(tx(1)));
    assert_eq!(as_of(&files, at(25)), Expected::Plan(tx(2)));
    assert_eq!(as_of(&files, at(31)), Expected::Plan(tx(3)));
}

#[test]
fn an_instant_inside_a_compacted_file_with_its_finer_files_gone_straddles() {
    let files = [file(0, 1, 1, 10), file(1, 2, 4, 40)];
    let want = Expected::AsOfInside { reach: tx(1) };
    assert_eq!(as_of(&files, at(25)), want);
    let inside = Answer::Reached {
        txid: tx(1),
        inside: Some(files[1].key),
    };
    assert!(allows(&want, &files, &inside));
    let plain = Answer::Reached {
        txid: tx(1),
        inside: None,
    };
    assert!(!allows(&want, &files, &plain));
}

#[test]
fn a_level_zero_file_ending_right_after_the_chain_dates_it() {
    let files = [file(0, 1, 1, 10), file(1, 2, 4, 40), file(0, 2, 2, 30)];
    assert_eq!(as_of(&files, at(25)), Expected::Plan(tx(1)));
}

#[test]
fn a_snapshot_alone_past_the_chain_straddles() {
    let files = [file(0, 1, 1, 10), file(9, 1, 4, 40)];
    let want = Expected::AsOfInside { reach: tx(1) };
    assert_eq!(as_of(&files, at(25)), want);
    let plain = Answer::Reached {
        txid: tx(1),
        inside: None,
    };
    assert!(!allows(&want, &files, &plain));
}

#[test]
fn a_snapshot_ending_right_after_the_chain_straddles() {
    let files = [file(0, 1, 1, 10), file(9, 1, 2, 40)];
    let want = Expected::AsOfInside { reach: tx(1) };
    assert_eq!(as_of(&files, at(25)), want);
    let inside = Answer::Reached {
        txid: tx(1),
        inside: Some(files[1].key),
    };
    assert!(allows(&want, &files, &inside));
}

#[test]
fn a_fallback_created_at_does_not_date_the_next_transaction() {
    let mut fell_back = file(1, 2, 2, 40);
    fell_back.listed = ListedTime::Created(CreatedAt::fallback(at(40)));
    let files = [file(0, 1, 1, 10), fell_back];
    assert_eq!(as_of(&files, at(25)), Expected::AsOfInside { reach: tx(1) });
    let files = [file(0, 1, 1, 10), file(1, 2, 2, 40)];
    assert_eq!(as_of(&files, at(25)), Expected::Plan(tx(1)));
}

#[test]
fn a_later_answer_is_never_allowed() {
    let files = [file(0, 1, 1, 10), file(0, 2, 2, 20)];
    let later = Answer::Reached {
        txid: tx(2),
        inside: None,
    };
    assert!(!allows(&as_of(&files, at(15)), &files, &later));
}
/// Every minimal chain over `files` to `target`, by search over what the contract says.
fn every_minimal_chain(files: &[FileInfo], target: u64) -> Vec<Vec<FileKey>> {
    fn extend(
        files: &[FileInfo],
        target: u64,
        chain: &mut Vec<FileInfo>,
        out: &mut Vec<Vec<FileKey>>,
    ) {
        let end = chain.last().map_or(0, |f| f.key.range().max().get());
        if end == target {
            out.push(chain.iter().map(|f| f.key).collect());
            return;
        }
        let before = chain
            .len()
            .checked_sub(2)
            .and_then(|i| chain.get(i))
            .map_or(0, |f| f.key.range().max().get());
        for f in files.iter().filter(|f| usable(f)) {
            let range = f.key.range();
            let first = chain.is_empty();
            let fits = if first {
                begins_at_one(f)
            } else {
                !f.key.level().is_snapshot()
                    && range.min().get() <= end.saturating_add(1)
                    && range.max().get() > end
                    && range.min().get() > before.saturating_add(1)
            };
            if fits && range.max().get() <= target {
                chain.push(*f);
                extend(files, target, chain, out);
                chain.pop();
            }
        }
    }
    let mut out = Vec::new();
    extend(files, target, &mut Vec::new(), &mut out);
    out
}

#[test]
fn a_file_the_chain_could_skip_is_not_in_a_minimal_chain() {
    // 1-2 begins at 1, so a chain that starts with 1-1 could skip 1-1: it is not minimal.
    let files = [file(0, 1, 1, 10), file(0, 2, 2, 20), file(1, 1, 2, 20)];
    let found = chains::minimal(&files, tx(2));
    assert!(found.chains.contains(&vec![files[0].key, files[1].key]));
    assert!(found.chains.contains(&vec![files[2].key]));
    assert!(!found.chains.contains(&vec![files[0].key, files[2].key]));
    assert_eq!((found.files, found.covered), (3, 3));
}

#[test]
fn no_chain_reaches_a_target_past_a_gap() {
    let files = [file(0, 1, 1, 10), file(0, 3, 3, 30)];
    assert!(chains::minimal(&files, tx(3)).chains.is_empty());
    assert_eq!(chains::minimal(&files, tx(1)).chains.len(), 1);
}

fn arbitrary_files() -> impl Strategy<Value = Vec<FileInfo>> {
    proptest::collection::vec((0_u8..=9, 1_u64..=7, 0_u64..=3), 0..9).prop_map(|specs| {
        specs
            .into_iter()
            .map(|(level, min, extra)| file(level, min, min.saturating_add(extra), 0))
            .collect()
    })
}

proptest! {
    /// Each chain is a minimal chain the contract allows, and together the chains hold every
    /// file that some minimal chain holds; there are never more than the files plus the sample.
    #[test]
    fn the_chains_are_minimal_and_cover_what_any_minimal_chain_holds(
        mut files in arbitrary_files(),
        target in 1_u64..=10,
    ) {
        files.sort_by_key(|f| f.key);
        files.dedup_by_key(|f| f.key);
        let all = every_minimal_chain(&files, target);
        let found = chains::minimal(&files, tx(target));
        for chain in &found.chains {
            prop_assert!(all.contains(chain), "{chain:?} is not a minimal chain of {files:?}");
        }
        let held: std::collections::BTreeSet<FileKey> = all.iter().flatten().copied().collect();
        let got: std::collections::BTreeSet<FileKey> =
            found.chains.iter().flatten().copied().collect();
        prop_assert_eq!(&got, &held);
        prop_assert_eq!(found.covered, held.len());
        prop_assert_eq!(found.chains.is_empty(), all.is_empty());
        prop_assert!(found.chains.len() <= held.len().saturating_add(chains::SAMPLE));
        let mut unique = found.chains.clone();
        unique.sort();
        unique.dedup();
        prop_assert_eq!(unique.len(), found.chains.len());
    }
}
/// [`Reach::over`] by its definition: every end some chain of files reaches, found by
/// extending every end found with every file until nothing new is found.
fn reach_by_definition(files: &[FileInfo]) -> BTreeSet<Txid> {
    let mut ends: BTreeSet<Txid> = files
        .iter()
        .filter(|f| usable(f) && begins_at_one(f))
        .map(|f| f.key.range().max())
        .collect();
    loop {
        let found: Vec<Txid> = files
            .iter()
            .filter(|f| usable(f) && !f.key.level().is_snapshot())
            .filter(|f| {
                ends.iter()
                    .any(|end| links(f.key.range().min(), Some(*end)) && f.key.range().max() > *end)
            })
            .map(|f| f.key.range().max())
            .filter(|max| !ends.contains(max))
            .collect();
        if found.is_empty() {
            return ends;
        }
        ends.extend(found);
    }
}

proptest! {
    /// The reach, found in one ascending pass, is the reach by definition.
    #[test]
    fn the_reach_is_every_end_a_chain_reaches(files in arbitrary_files()) {
        let got = Reach::over(&files, |_| true);
        let want = reach_by_definition(&files);
        prop_assert_eq!(got.0, want);
    }
}
