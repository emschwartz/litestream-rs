//! The Go judge's hook ([`lsr_sim::go_judge`], `docs/decisions/D324.md`) without Go: a judge the
//! test supplies stands in, so every way the hook can fail the run has a scenario here, and the
//! dump it is handed is checked to be a replica in Go's file layout.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use lsr_sim::oracle::GoDisagreement;
use lsr_sim::{GoAnswer, GoJudge, Opts, Seed, Violation, Weights, run_with};

const STEPS: u32 = 300;
const SEEDS: u64 = 12;

#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
/// Runs the fixed seeds with `judge` as Go, and returns each seed's outcome.
fn runs(judge: GoJudge) -> Vec<Result<lsr_sim::RunReport, lsr_sim::Failure>> {
    (1..=SEEDS)
        .map(|n| {
            let seed = Seed::new(n);
            let opts = Opts {
                go: Some(judge.clone()),
                ..Opts::default()
            };
            run_with(seed, STEPS, &Weights::mixed(seed), &opts)
        })
        .collect()
}

/// A judge that is asked about a replica Go's layout holds, and refuses it, fails the run with
/// Go's words; the seeds the contract does not plan are not asked at all.
#[test]
fn a_refusal_where_the_contract_plans_fails_the_run() {
    let asked = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&asked);
    let judge = GoJudge::new(move |root| {
        counter.fetch_add(1, Ordering::Relaxed);
        let level_zero = root.join("ltx").join("0");
        assert!(level_zero.is_dir(), "no level 0 directory in {root:?}");
        GoAnswer::Refused("no such thing".to_owned())
    });
    let outcomes = runs(judge);
    let asked = asked.load(Ordering::Relaxed);
    let failed: Vec<_> = outcomes.iter().filter_map(|o| o.as_ref().err()).collect();
    assert!(asked > 0, "no seed of {SEEDS} was put to the judge");
    assert_eq!(failed.len(), usize::try_from(asked).expect("a count"));
    for failure in failed {
        assert!(
            matches!(
                &failure.violation,
                Violation::GoDisagrees {
                    answer: GoDisagreement::Refused { .. },
                    ..
                }
            ),
            "{failure}"
        );
    }
}

/// A database that is not the model's is a disagreement at the first page that differs; an
/// empty one differs from page 1.
#[test]
fn other_pages_where_the_contract_plans_fail_the_run() {
    let outcomes = runs(GoJudge::new(|_| GoAnswer::Restored(Vec::new())));
    let failure = outcomes
        .iter()
        .find_map(|o| o.as_ref().err())
        .expect("a seed was put to the judge");
    assert!(
        matches!(
            &failure.violation,
            Violation::GoDisagrees {
                answer: GoDisagreement::DiffersAt { page: 1 },
                ..
            }
        ),
        "{failure}"
    );
}

/// With no judge, a run asks no one and counts nothing.
#[test]
fn a_run_without_a_judge_counts_no_judgement() {
    let seed = Seed::new(1);
    let report = run_with(seed, STEPS, &Weights::mixed(seed), &Opts::default()).expect("passes");
    assert!(
        report
            .reach
            .iter()
            .all(|(name, _)| !name.starts_with("go."))
    );
}
