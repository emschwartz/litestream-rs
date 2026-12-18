//! A wrong `Latest` on a store with create-only writes fails the run: no accepted limit allows it
//! (docs/decisions/D716.md, the case left open there). Each history below makes one, and the
//! violation it ends in is the expected outcome, so these tests pass while the engine still has
//! the gap and the judges still see it. A run that no longer fails means one of the two changed.

use lsr_core::{Level, RestoreTarget, StoreOp};

use super::*;
use crate::FaultShape;
use crate::generate::{EnvFault, HttpFault, HttpShape};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn apply(r: &mut Runner, ops: &[Op]) {
    for op in ops {
        r.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// The level-0 file of `id` is in the replica.
fn held(r: &Runner, id: u64) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| f.key.level() == Level::ZERO && f.key.range().max().get() == id)
}

/// The files above level 0 that cover `id`.
fn covers(r: &Runner, id: u64) -> Vec<FileKey> {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .map(|f| f.key)
        .filter(|k| {
            let range = k.range();
            k.level() != Level::ZERO && range.min().get() <= id && id <= range.max().get()
        })
        .collect()
}

/// What `Latest` gives now.
#[derive(Debug, PartialEq, Eq)]
enum Latest {
    /// A state some commit made.
    Right,
    /// A database no commit made, with no error.
    Wrong,
    /// An error.
    Refused,
}

fn latest(r: &Runner) -> Latest {
    match crate::history::restored_digest(&r.w.remote_raw, RestoreTarget::Latest).unwrap() {
        Ok((digest, _)) if r.w.history.log().find(&digest).is_empty() => Latest::Wrong,
        Ok(_) => Latest::Right,
        Err(_) => Latest::Refused,
    }
}

/// The put of the next id times out, staging is lost, and the next process makes that id again
/// from other changes.
fn reused() -> [Op; 6] {
    [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        commit(),
    ]
}

fn runner(seed: u64, no_create_only: bool, ladder: Option<crate::ladder::Ladder>) -> Runner {
    let opts = Opts {
        remote_s3: true,
        no_create_only,
        allow_stop: true,
        ladder,
        ..Opts::default()
    };
    Runner::configured(Seed::new(seed), &opts)
}

/// The run fails, and a judge asked for `Latest` before any other target fails on it: a database
/// no commit made, which the run does not repair.
fn fails_on_latest(r: &mut Runner, id: u64) {
    assert!(held(r, id), "the old put took the freed name");
    assert_eq!(covers(r, id), []);
    assert_eq!(latest(r), Latest::Wrong);
    let only_latest = crate::history::Ask {
        sweep: false,
        drained: false,
    };
    let found = r.judge_history(only_latest).unwrap_err();
    assert!(
        matches!(
            found,
            Violation::History(lsr_history::Anomaly::NotInHistory {
                target: lsr_history::Target::Latest,
                ..
            })
        ),
        "{found:?}"
    );
    // No limit covers the ids after it either, with the merged file gone.
    let next = Txid::new(id.saturating_add(1)).unwrap();
    let found = r.apply(&Op::Restore).unwrap_err();
    assert!(
        matches!(
            found,
            Violation::RestoreMismatch { target: RestoreTarget::Txid(at), .. } if at == next
        ),
        "{found:?}"
    );
}

/// The store takes the merged file over the reused id 5 at a wrong size, and the engine's delete of
/// it times out. The file stays listed, so retention deletes the new 5 below it, and `Latest` is
/// refused (docs/decisions/D612.md). Then the old put of 5 lands, and the delete: `Latest` reads the
/// old 5 under 6 and later, and no outside hand touched the bucket.
#[test]
fn a_wrong_latest_after_the_engines_own_late_delete_fails_the_run() {
    let ladder = crate::ladder::Ladder::new(
        vec![2525, 15_000],
        50_000_000,
        60_000_000,
        Some(90_000),
        1000,
    );
    let mut r = runner(7, false, ladder);
    let mut ops = vec![commit(), Op::UntilPublished, Op::Tick];
    for _ in 0..3 {
        ops.extend([commit(), Op::UntilPublished, Op::ClockJump(15_000)]);
        ops.extend(vec![Op::Tick; 3]);
    }
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(5000),
        commit(),
        Op::UntilPublished,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
        commit(),
        Op::UntilPublished,
    ]);
    apply(&mut r, &ops);
    for round in 1..=150 {
        if !held(&r, 5) {
            break;
        }
        apply(&mut r, &[Op::ClockJump(1200), Op::Tick]);
        if round % 6 == 0 {
            apply(&mut r, &[commit(), Op::UntilPublished]);
        }
    }
    assert!(
        !held(&r, 5) && held(&r, 6),
        "retention stopped between them"
    );
    assert_eq!(latest(&r), Latest::Refused);
    apply(&mut r, &[Op::LandLate(0)]);
    assert_eq!(latest(&r), Latest::Refused);
    apply(&mut r, &[Op::LandLate(0)]);
    fails_on_latest(&mut r, 5);
}

/// Retention deletes the new 2 and leaves 3, the old put of 2 lands, and an outside hand deletes the
/// merged file over both. `Latest` was right until then.
#[test]
fn a_wrong_latest_after_an_outside_delete_of_the_merged_file_fails_the_run() {
    let mut r = between_two_deletes(false);
    apply(&mut r, &[Op::LandLate(0)]);
    assert_eq!(latest(&r), Latest::Right);
    let merged = covers(&r, 2);
    r.w.remote_delete(&merged).unwrap();
    fails_on_latest(&mut r, 2);
}

/// The put of 2 is on its way, and retention has deleted the new 2 and left 3.
fn between_two_deletes(no_create_only: bool) -> Runner {
    let ladder =
        crate::ladder::Ladder::new(vec![2525, 26_090], 277_039, 400_000, Some(16_256), 1000);
    let mut r = runner(11778, no_create_only, ladder);
    let mut ops = vec![Op::UntilPublished, Op::Tick];
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(6000),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(6000),
        Op::Tick,
        Op::Tick,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(5000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ]);
    apply(&mut r, &ops);
    assert!(
        !held(&r, 2) && held(&r, 3),
        "retention stopped between them"
    );
    r
}

/// A restore polled across the landing that read the old file, where its start read the new one, is
/// explained for the targets the limit covers, and for them alone.
#[test]
fn a_restore_across_the_landing_is_explained_where_the_limit_allows_it() {
    let three = Txid::new(3).unwrap();
    let target = RestoreTarget::Txid(three);
    for no_create_only in [true, false] {
        let mut r = between_two_deletes(no_create_only);
        let began = r.w.remote_recorder.len();
        apply(&mut r, &[Op::LandLate(0)]);
        let raw = &r.w.remote_raw;
        let (now, _) = crate::history::restored_digest(raw, target)
            .unwrap()
            .unwrap();
        let files = crate::oracle::replica_files(raw);
        let older = crate::oracle::older_held(raw, &files, &r.w.sent_twice()).unwrap();
        let [one] = older.as_slice() else {
            panic!("{older:?}");
        };
        let start = one.repaired(raw, &files, target).unwrap().unwrap().digest;
        assert_ne!(now, start);
        let explains = |target| {
            r.older_landing_explains(target, began, three, Some(start), now)
                .unwrap()
        };
        assert!(explains(target));
        assert_eq!(explains(RestoreTarget::Latest), no_create_only);
    }
}

/// A store that stops taking create-only writes after the old put landed does not turn the case no
/// limit covers into the one for such stores.
#[test]
fn a_store_that_refuses_create_only_writes_later_excuses_nothing_before() {
    let mut r = between_two_deletes(false);
    apply(&mut r, &[Op::LandLate(0)]);
    let merged = covers(&r, 2);
    r.w.remote_delete(&merged).unwrap();
    r.refuse_create_only();
    fails_on_latest(&mut r, 2);
}
