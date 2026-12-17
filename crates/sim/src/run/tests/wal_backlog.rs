//! The tail's bound on the WAL waits for a backlog the WAL held before the tail began.

use super::tail::{Rule, TAIL_COMMITS, WalBacklog};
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

/// A backlog that shrinks is not judged, nor is the commit whose sync ends it; every one after is.
#[test]
fn a_shrinking_backlog_puts_the_wal_bound_off_until_it_is_staged() {
    let mut backlog = WalBacklog::new(90);
    assert!(backlog.excuses(60, false));
    assert!(backlog.excuses(2, false));
    assert!(backlog.excuses(0, false));
    assert!(!backlog.excuses(0, false));
    assert!(!backlog.excuses(40, false));
}

/// An engine that stages no faster than the application commits is judged, as is one that had
/// nothing left to stage when the tail began.
#[test]
fn a_backlog_that_does_not_shrink_excuses_nothing() {
    let mut backlog = WalBacklog::new(90);
    assert!(!backlog.excuses(90, false));
    assert!(!backlog.excuses(92, false));
    assert!(!WalBacklog::new(0).excuses(2, false));
}

/// No checkpoint runs under a snapshot, so a backlog staged under one ends with the first commit
/// after it.
#[test]
fn a_backlog_staged_under_a_snapshot_ends_after_it() {
    let mut backlog = WalBacklog::new(90);
    assert!(backlog.excuses(0, true));
    assert!(backlog.excuses(0, false));
    assert!(!backlog.excuses(0, false));
}
