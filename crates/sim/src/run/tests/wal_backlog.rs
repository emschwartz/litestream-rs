//! The tail's bound on the WAL waits for a backlog the WAL held before the tail began.

use super::tail::{Rule, TAIL_COMMITS, made_before};
use super::*;

const fn commit(pages: u8) -> Op {
    Op::Commit { pages, grow: false }
}

fn apply_all(runner: &mut Runner, ops: &[Op]) {
    for op in ops {
        runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// The tail begins over two hundred commits no sync has staged: more than one staged file may
/// hold, so the first files to reach the replica hold older commits than the tail's, and the
/// checkpoint comes after the last. Those commits are not judged; once the backlog is staged the
/// rest are.
#[test]
fn a_backlog_the_wal_held_before_the_tail_is_staged_before_the_wal_is_judged() {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    apply_all(&mut runner, &[commit(1), Op::Settle]);
    for _ in 0..200 {
        apply_all(&mut runner, &[commit(2)]);
    }
    assert!(
        runner
            .tail_commits(TAIL_COMMITS, Rule::Healthy)
            .unwrap_or_else(|v| panic!("{v}")),
        "the tail ran to its end"
    );
    let reach = &runner.report.reach;
    assert!(reach.get("wal_bound.excused") > 0, "{reach:?}");
    assert!(reach.get("wal_bound.judged") >= 30, "{reach:?}");
}

/// Only a commit made before the tail excuses: one of the tail's own, one the model cannot name,
/// or a tail with no commit before it leaves the WAL judged.
#[test]
fn only_a_commit_from_before_the_tail_puts_the_wal_bound_off() {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    let mut newest = || {
        apply_all(&mut runner, &[commit(1)]);
        runner.w.model.newest_commit()
    };
    let (old, last, own) = (newest(), newest(), newest());
    assert!(made_before(old, last));
    assert!(made_before(last, last));
    assert!(!made_before(own, last));
    assert!(!made_before(None, last));
    assert!(!made_before(old, None));
}
