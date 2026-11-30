//! A restore polled between the engine's ticks (`lsr_sim::run::DuringFault`, D330): the
//! planner's replan after a planned file is compacted or deleted away runs against an engine
//! that really compacts, and a restore that gives other pages than the same restore made when it
//! began fails the run.

use lsr_sim::generate::WalOp;
use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{CrashKind, Op, Opts, Reach, Seed};

/// Two levels at 2 and 6 s, a snapshot every 24 s kept 48 s, level 0 kept 5 s and checked every
/// second: compactions and deletes come due every few ticks.
fn ladder() -> Ladder {
    Ladder::new(vec![2_000, 6_000], 24_000, 48_000, Some(5_000), 1_000)
        .unwrap_or_else(|| panic!("the ladder is a schedule Maintenance::new accepts"))
}

/// Sixty bursts of a commit and three ticks.
fn history() -> Vec<Op> {
    (0..60)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 1,
                    grow: false,
                },
                Op::Tick,
                Op::Tick,
                Op::Tick,
            ]
        })
        .collect()
}

/// The reach of seeds 1 to 40 of the history, each with one poll between ticks on the ladder.
fn lived() -> Reach {
    let opts = Opts {
        ladder: Some(ladder()),
        restore_polls: 1,
        ..Opts::default()
    };
    let mut sum = Reach::default();
    for n in 1..=400 {
        match run_ops(Seed::new(n), &history(), &opts) {
            Ok(report) => sum.merge(&report.reach),
            Err(failure) => panic!("{failure}"),
        }
    }
    sum
}

/// Restores live across compactions and retention deletes, are planned again where a planned
/// file went, and every one that ends gives what its target gave when it began.
#[test]
fn restores_that_live_across_compactions_give_what_they_began_with() {
    let reach = lived();
    assert!(reach.get("restore.during.completed") > 100, "{reach:?}");
    assert!(reach.get("restore.during.replanned") > 0, "{reach:?}");
}

/// Without the knob no restore is in flight: the marks are the knob's, not the run's.
#[test]
fn no_restore_is_polled_unless_the_run_draws_one() {
    let opts = Opts {
        ladder: Some(ladder()),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &history(), &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_eq!(report.reach.get("restore.during.started"), 0);
}

/// A clock that steps back across a restart, and a snapshot that starts after it: the first
/// level-0 file after the restart is stamped before the level-0 file the run wrote just
/// before it (and before the files before that). An `AsOf` instant that the earlier files
/// precede answers one state while the files sit apart, and another once a compaction folds the
/// two into one file stamped as the newer. Both are what the contract says of the stamps the
/// listing holds (docs/decisions/D338.md), so no restore polled across that compaction may
/// fail the run for it.
///
/// The restore's draws are the seed's and the geometry is met by about one seed in 300, so the
/// test runs seeds until one has met it (the seeds are fixed, so where it stops is too) and
/// requires that none of them fails.
#[test]
fn an_as_of_restore_across_a_compaction_of_backwards_stamps_is_not_a_failure() {
    let burst = |ops: &mut Vec<Op>| {
        ops.extend([
            Op::Commit {
                pages: 1,
                grow: false,
            },
            Op::Tick,
            Op::Tick,
            Op::Tick,
        ]);
    };
    let mut ops = Vec::new();
    for _ in 0..5 {
        burst(&mut ops);
        ops.push(Op::ClockJump(3_000));
    }
    ops.push(Op::WalDamage {
        op: WalOp::FlipLastFrameBit,
        ticks: 7,
    });
    ops.push(Op::Crash(CrashKind::Process));
    // A net step back of about fourteen seconds, after the crash has made the engine forget
    // the time it last stamped.
    ops.push(Op::ClockJump(-44_667));
    ops.push(Op::ClockJump(30_404));
    ops.push(Op::WalDamage {
        op: WalOp::RegrowSameSalts(1),
        ticks: 7,
    });
    for _ in 0..2 {
        burst(&mut ops);
    }
    let opts = Opts {
        ladder: Some(ladder()),
        restore_polls: 1,
        ..Opts::default()
    };
    let mut straddled = 0;
    for n in 1..=2000 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => straddled += report.reach.get("restore.during.backwards_stamps"),
            Err(failure) => panic!("{failure}"),
        }
        if straddled > 0 {
            break;
        }
    }
    assert!(straddled > 0, "no restore met stamps that run backwards");
}
