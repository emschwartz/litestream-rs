//! A reader that holds back the backlog copy for as long as a stall takes is reported.

use lsr_core::{DegradedCause, Stall, Task};

use super::*;

const fn commit(pages: u8) -> Op {
    Op::Commit { pages, grow: false }
}

fn apply_all(runner: &mut Runner, ops: &[Op]) {
    for op in ops {
        runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// Another process's reader holds back a backlog past what one barrier may copy, with the WAL
/// past the TRUNCATE threshold, and stays. The engine never runs the barrier's PASSIVE over
/// that backlog (docs/decisions/D447.md), so no TRUNCATE is ever blocked inside SQLite; each
/// held-back attempt where a TRUNCATE was due must count toward the readers-held stall, and the
/// checkpoint task must report it until the reader goes.
#[test]
fn a_reader_holding_the_backlog_copy_back_is_reported_as_readers_held() {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    apply_all(&mut runner, &[commit(1), Op::Settle]);
    apply_all(&mut runner, &[Op::OtherProcessReader { begin: true }]);
    for _ in 0..40 {
        apply_all(&mut runner, &[commit(2)]);
    }
    for _ in 0..12 {
        apply_all(
            &mut runner,
            &[commit(1), Op::Tick, Op::Tick, Op::ClockJump(61_000)],
        );
    }
    let degraded = runner
        .actor
        .degraded(Task::Checkpoint)
        .expect("the checkpoint task reports the reader");
    assert_eq!(degraded.cause, DegradedCause::Stalled(Stall::ReadersHeld));
    apply_all(
        &mut runner,
        &[
            Op::OtherProcessReader { begin: false },
            commit(1),
            Op::Tick,
            Op::Tick,
        ],
    );
    for _ in 0..4 {
        apply_all(&mut runner, &[Op::ClockJump(61_000), Op::Tick, Op::Tick]);
    }
    assert_eq!(runner.actor.degraded(Task::Checkpoint), None);
}
