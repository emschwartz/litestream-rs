//! The end of every run: the engine starts again with nothing more to come from the application,
//! comes to rest, and then spends only what its schedule owes (`docs/decisions/D665.md`).

use std::num::NonZeroU64;

use lsr_core::{Denial, StoreError, StoreOp};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Op, Opts, RunReport, Seed, Target};

fn run(ops: &[Op], opts: &Opts) -> RunReport {
    match run_ops(Seed::new(1), ops, opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    }
}

/// A long WAL is staged in the final drain, whose uploads the replica refuses until the grace is
/// over, so the last process boots owing 260 files. It sends a file a tick: more ticks than any
/// fixed budget for settling, and each moves the backlog on (nightly seed 0x0000126d6eabfbb3,
/// which owed 286 files and 8.9 MB of WAL).
#[test]
fn a_backlog_of_many_files_after_the_last_boot_is_work_and_not_a_stuck_drain() {
    let commit = |pages| Op::Commit { pages, grow: true };
    let mut ops = vec![commit(1), Op::Settle];
    ops.extend(std::iter::repeat_n(commit(32), 400));
    ops.extend((0..4).map(|ahead| Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead,
        shape: FaultShape::Error(StoreError::Denied {
            op: StoreOp::Upload,
            denial: Denial::said("denied"),
        }),
    }));
    let report = run(
        &ops,
        &Opts {
            slice_bytes: NonZeroU64::new(1 << 10),
            ..Opts::default()
        },
    );
    assert_eq!(report.reach.get("idle.came_to_rest"), 1);
}

/// A top level's interval in milliseconds, and the compactions it owes in the stretch at rest.
const TOPS: [(u64, u64); 3] = [(200_000, 1), (1_560_000, 0), (1_800_000, 0)];

/// The top level's window opens while the engine is at rest: the pass that finds it open lists,
/// and begins the merge in the same tick. The wait was announced and the schedule owes the
/// listing (nightly seeds 0x0000126d6e8d778c and 0x0000126d6e8d771b).
#[test]
fn a_compaction_that_comes_due_at_rest_may_list() {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut ops = Vec::new();
    for jumps in [20, 4] {
        for _ in 0..jumps {
            ops.push(commit.clone());
            ops.extend(std::iter::repeat_n(Op::Tick, 12));
            ops.push(Op::ClockJump(2_000));
        }
    }
    // Under the first schedule the window opens within the stretch judged at rest. Under the
    // others it opened where the judge before D665 spent its ticks for settling, or just after.
    for (top, due_at_rest) in TOPS {
        let ladder = Ladder::new(
            vec![3_000, 9_000, top],
            4_000_000,
            8_000_000,
            Some(26_000),
            4_000,
        );
        assert!(ladder.is_some(), "a schedule Maintenance::new accepts");
        let opts = Opts {
            ladder,
            slice_bytes: NonZeroU64::new(64),
            ..Opts::default()
        };
        let report = run(&ops, &opts);
        assert_eq!(report.reach.get("idle.came_to_rest"), 1);
        assert_eq!(
            report.reach.get("idle.jobs"),
            due_at_rest,
            "top level every {top} ms"
        );
    }
}

/// A fault the history queued fires in the stretch judged at rest and the process dies of it. The
/// boot lists, and so does the job it goes back to: the engine comes to rest again before its
/// spending is judged.
#[test]
fn a_fault_and_a_kill_at_rest_start_the_judging_again() {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut ops = Vec::new();
    for _ in 0..3 {
        ops.extend([commit.clone(), Op::Tick, Op::Tick, Op::ClockJump(3_000)]);
    }
    ops.push(Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead: 15,
        shape: FaultShape::Error(StoreError::Transient {
            op: StoreOp::Upload,
            kind: std::io::ErrorKind::ConnectionReset,
        }),
    });
    let opts = Opts {
        kill_after_fault: true,
        ..Opts::default()
    };
    let report = run(&ops, &opts);
    assert_eq!(report.reach.get("idle.faulted"), 1);
    assert_eq!(report.reach.get("idle.came_to_rest"), 2);
    assert_eq!(report.reach.get("idle.judged"), 1);
}
