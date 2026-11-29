//! A restore polled between the engine's ticks (`lsr_sim::run::DuringFault`, D327): the
//! planner's replan after a planned file is compacted or deleted away runs against an engine
//! that really compacts, and a restore that gives other pages than the same restore made when it
//! began fails the run.

use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Reach, Seed};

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
    for n in 1..=40 {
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
