//! The budget that thins a long run's restore checks (`docs/decisions/D697.md`): what a thinned
//! check drops, what it keeps, and that the end of the history is always judged in full.

use std::num::NonZeroU64;

use lsr_sim::generate::LARGE_RESTORE_BUDGET;
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, RunReport, Seed, Weights};

/// Commits, a tick each, and a check after every one.
fn checked(rounds: u32) -> Vec<Op> {
    (0..rounds)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 2,
                    grow: true,
                },
                Op::Tick,
                Op::Tick,
                Op::Restore,
            ]
        })
        .collect()
}

fn passes(ops: &[Op], restore_budget: Option<NonZeroU64>) -> RunReport {
    let opts = Opts {
        trace: true,
        restore_budget,
        ..Opts::default()
    };
    match run_ops(Seed::new(11), ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    }
}

/// The history and the engine under it are the same with a budget and without: only the judging
/// differs.
#[test]
fn a_budget_changes_no_history() {
    let ops = checked(40);
    let full = passes(&ops, None);
    let thinned = passes(&ops, NonZeroU64::new(1));
    assert!(thinned.reach.get("check.thinned") > 0);
    assert_eq!(full.trace, thinned.trace);
    assert_eq!(full.checks, thinned.checks);
    assert_eq!(full.reach.get("check.thinned"), 0);
    assert_eq!(full.reach.get("check.past_budget"), 0);
}

/// A budget of one file, spent by the second check (the first finds too little on the replica to
/// restore): of the 65 after it the sixty-fourth is full, and so is the one that ends the history.
#[test]
fn past_the_budget_one_check_in_sixty_four_is_full_and_so_is_the_last() {
    let report = passes(&checked(67), NonZeroU64::new(1));
    assert_eq!(report.checks, 68);
    assert_eq!(report.reach.get("check.thinned"), 64);
    assert_eq!(report.reach.get("check.past_budget"), 1);
    assert_eq!(report.reach.get("check.runs"), 4);
}

/// Too few checks for a full one among them: the end of the history still restores every point.
#[test]
fn the_last_state_is_restored_in_full_however_few_checks_came_before() {
    let report = passes(&checked(5), NonZeroU64::new(1));
    assert_eq!(report.checks, 6);
    assert_eq!(report.reach.get("check.thinned"), 3);
    assert_eq!(report.reach.get("check.past_budget"), 0);
    assert_eq!(
        report.reach.get("check.runs"),
        3,
        "the two before the budget was spent, and the end"
    );
}

/// A run without the history judge has nothing to thin a check to: every check is full.
#[test]
fn a_run_without_the_history_judge_thins_nothing() {
    let opts = Opts {
        restore_budget: NonZeroU64::new(1),
        judges: lsr_sim::run::Judges {
            oracle: true,
            history: false,
        },
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(11), &checked(20), &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_eq!(report.reach.get("check.thinned"), 0);
    assert_eq!(report.reach.get("check.runs"), u64::from(report.checks));
}

/// Until the budget is spent every check is full.
#[test]
fn a_budget_not_spent_thins_nothing() {
    let ops = checked(20);
    let full = passes(&ops, None);
    let budgeted = passes(&ops, NonZeroU64::new(u64::MAX));
    assert!(full.reach.get("restores.files") > 0);
    assert_eq!(full.reach, budgeted.reach);
}

/// The large profile alone has a budget: the short and fresh seeds judge every check in full.
#[test]
fn only_the_large_profile_has_a_budget() {
    for n in 0..64 {
        let seed = Seed::new(n);
        for mix in [
            Weights::default(),
            Weights::mixed(seed),
            Weights::swarm(seed),
            Weights::swarm(seed).with_nightly_laws(seed),
        ] {
            assert_eq!(mix.restore_budget, None);
            assert_eq!(mix.with_large_sizes().restore_budget, LARGE_RESTORE_BUDGET);
        }
    }
    assert!(LARGE_RESTORE_BUDGET.is_some());
}
