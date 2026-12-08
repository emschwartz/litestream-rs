//! The frames a barrier copies are bounded by the backlog the engine checked and the commit the
//! application lands between that check and the barrier (`docs/decisions/D353.md`).

use lsr_core::SourceOp;
use lsr_sim::generate::{AppAt, AppOp};
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

/// A backlog under the bound when the tick's sync stages it, and a commit that lands as the
/// checkpoint takes its barrier: the engine counts the backlog again before the barrier,
/// after the sync's staging write, so the commit is the only thing it could not have counted
/// and the barrier may copy it on top of the bound. An engine that decided from the sync's own
/// count would have read nothing since its staging write, and earns no allowance for it.
#[test]
fn a_commit_after_the_checkpoint_counted_its_backlog_is_all_the_barrier_may_add() {
    let mut excused = 0_u64;
    for backlog in [50, 56, 60] {
        let mut ops = vec![Op::Tick, Op::OtherProcessReader { begin: true }];
        ops.extend((0..backlog).map(|_| Op::Commit {
            pages: 1,
            grow: false,
        }));
        ops.extend([
            Op::OtherProcessReader { begin: false },
            // The first tick after the commits only notes the takeover record.
            Op::Tick,
            Op::AppInTick {
                at: AppAt::Before(SourceOp::BeginBarrier),
                op: AppOp::Commit {
                    pages: 12,
                    grow: false,
                },
            },
            Op::Tick,
            Op::Tick,
        ]);
        let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
            Ok(report) => report,
            Err(failure) => panic!("backlog {backlog}: {failure}"),
        };
        assert!(
            report.reach.get("barrier.copy_judged") >= 1,
            "{:?}",
            report.reach
        );
        excused = excused.saturating_add(report.reach.get("barrier.copy_excused"));
    }
    // At least one backlog plus the commit went past the bound, and only the commit excused it.
    assert!(excused >= 1, "no barrier was excused by the commit");
}

/// The backlog stands at the most the engine copies under a barrier, 64 frames, when the
/// application commits a transaction that had already spilled three or more pages: the spilled
/// frames stand in the WAL past the committed end the engine counted, and the commit writes
/// them again. Its frames are the spilled ones and every page of the transaction, not only the
/// pages it lists.
#[test]
fn a_commit_after_a_spill_adds_its_spilled_frames_to_what_the_barrier_copies() {
    for seed in 1..=8 {
        let mut ops = vec![Op::Tick, Op::OtherProcessReader { begin: true }];
        ops.extend((0..63).map(|_| Op::Commit {
            pages: 1,
            grow: false,
        }));
        ops.extend([
            Op::OtherProcessReader { begin: false },
            Op::Spill,
            Op::Spill,
            Op::Spill,
            Op::AppInTick {
                at: AppAt::Before(SourceOp::BeginBarrier),
                op: AppOp::Commit {
                    pages: 1,
                    grow: false,
                },
            },
            Op::Tick,
            Op::Tick,
        ]);
        let report = match run_ops(Seed::new(seed), &ops, &Opts::default()) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        assert!(
            report.reach.get("barrier.judged") >= 1,
            "{:?}",
            report.reach
        );
    }
}
