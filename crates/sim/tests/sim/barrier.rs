//! The application's wait on the engine's write barrier (`lsr_sim::barrier`).

use lsr_sim::generate::{AppAt, AppOp};
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

/// Commits of two pages, two ticks apart, through the checkpoints they bring and the healthy
/// tail: every barrier is released within its tick, no replica request is made under one, and
/// the application waits no longer than a staging tick.
#[test]
fn every_checkpoint_lets_the_application_write_again_within_its_tick() {
    let ops: Vec<Op> = (0..12)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 2,
                    grow: false,
                },
                Op::Tick,
                Op::Tick,
            ]
        })
        .collect();
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("barrier.judged") >= 4,
        "{:?}",
        report.reach
    );
    // The copy check bites on barriers that copied more than was committed unseen; none here
    // copies past the bound, so none is excused.
    assert!(
        report.reach.get("barrier.copy_judged") >= 4,
        "{:?}",
        report.reach
    );
    assert_eq!(report.reach.get("barrier.copy_excused"), 0);
}
/// Another reader holds checkpoints back while 80 frames are committed and synced, as a level-9
/// snapshot holds its read for its whole upload, then lets go: the checkpoint after copies that
/// backlog with no barrier held, and no barrier copies more than its bound
/// (`docs/decisions/D307.md`). Copied under the barrier, the backlog made a drill's writer wait
/// 5.9 s.
#[test]
fn a_backlog_a_reader_held_back_is_not_copied_under_the_barrier() {
    let mut ops = vec![Op::Tick, Op::OtherProcessReader { begin: true }];
    ops.extend((0..40).flat_map(|_| {
        [
            Op::Commit {
                pages: 2,
                grow: false,
            },
            Op::Tick,
        ]
    }));
    ops.push(Op::OtherProcessReader { begin: false });
    ops.extend([Op::Tick, Op::Tick, Op::Tick, Op::Tick]);
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("barrier.judged") >= 4,
        "{:?}",
        report.reach
    );
    assert!(report.max_wal_frames > 64, "{report:?}");
}

/// The same backlog, but the reader lets go inside the checkpoint's tick, at each of its calls
/// in turn. Where it leaves after the backlog copy it held back, and before the PASSIVE under
/// the next barrier, that PASSIVE would copy the whole backlog with every writer waiting: the
/// engine counts the backlog again after the copy and asks again later instead.
#[test]
fn a_backlog_whose_reader_leaves_after_the_copy_is_not_copied_under_the_barrier() {
    for call in 0..40 {
        let commit = || Op::Commit {
            pages: 2,
            grow: false,
        };
        let mut ops = vec![Op::Tick, Op::OtherProcessReader { begin: true }];
        ops.extend((0..40).map(|_| commit()));
        ops.extend([
            Op::Tick,
            commit(),
            Op::Tick,
            commit(),
            Op::AppInTick {
                at: AppAt::Call(call),
                op: AppOp::ReaderEnd,
            },
            Op::Tick,
            Op::Tick,
            Op::Tick,
        ]);
        let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
            Ok(report) => report,
            Err(failure) => panic!("reader leaving at call {call}: {failure}"),
        };
        assert!(report.max_wal_frames > 64, "{call}: {report:?}");
    }
}

/// The application holds its write transaction open across a tick whose checkpoint asks for
/// the barrier: SQLite refuses it, and the engine reports the tick as a deferred checkpoint,
/// with no retry, backoff or degraded task. The runner's judge of a refused barrier
/// (`lsr_sim::barrier`) reads that from the engine's own report of the tick; the planted bug
/// `busy-write-lock-fails-the-checkpoint`, which turns the refusal into a failed checkpoint,
/// fails this run there.
#[test]
fn a_barrier_refused_for_a_busy_write_lock_is_a_deferred_checkpoint() {
    let ops = [
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 9,
            grow: true,
        },
        Op::Spill,
        Op::Tick,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::ClockJump(10),
        Op::Tick,
        Op::Tick,
    ];
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("barrier.refusal_judged") >= 1,
        "{:?}",
        report.reach
    );
}
