//! A level with sources keeps compacting in later windows (docs/decisions/D705.md).
//!
//! The end of a run moves the clock past every window of the schedule and requires each source
//! that waited to be compacted by then (`crates/sim/src/run/later_windows.rs`). The history
//! here leaves level-0 files above level 1 and level-1 files above level 2, so all three of
//! Go's defaults have sources when the check starts.

use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn ticks(n: usize) -> impl Iterator<Item = Op> {
    std::iter::repeat_n(Op::Tick, n)
}

/// Files wait at the end, the clock moves past every window, and the engine compacts them:
/// the run passes and says it judged. An engine that compacted a level once and took every
/// later window for drained would leave them, and the run would fail
/// (ledger: compaction-closes-every-later-window-sim).
#[test]
fn sources_waiting_at_the_end_are_compacted_once_every_window_has_closed() {
    let mut ops = vec![commit()];
    ops.extend(ticks(8));
    // Level 1's first window closes and its first file is put; two windows later more
    // level-0 files stand above it, and so on up the ladder.
    for _ in 0..4 {
        ops.push(Op::ClockJump(400_000));
        for _ in 0..3 {
            ops.push(commit());
            ops.extend(ticks(4));
        }
    }
    let report = run_ops(Seed::new(1), &ops, &Opts::default())
        .unwrap_or_else(|failure| panic!("{}", failure.violation));
    assert_eq!(
        report.reach.get("later_windows.judged"),
        1,
        "{:?}",
        report.reach
    );
}
