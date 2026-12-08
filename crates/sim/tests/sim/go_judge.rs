//! The Go judge's hook ([`lsr_sim::go_judge`], `docs/decisions/D324.md`) without Go: a judge the
//! test supplies stands in, so every way the hook can fail the run has a scenario here, and the
//! dump it is handed is checked to be a replica in Go's file layout.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use lsr_core::conformance::block_on;
use lsr_core::{MemSink, RestoreOptions, RestoreTarget, StoreOp, restore_with};
use lsr_sim::generate::{MetaOp, WalOp};
use lsr_sim::oracle::GoDisagreement;
use lsr_sim::run::run_ops;
use lsr_sim::{
    AfterRestart, ClockLaw, EnvFault, FaultShape, GoAnswer, GoJudge, Op, Opts, Seed, Target,
    Violation, Weights, run_with,
};
use lsr_store_fs::FsStore;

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

/// A run that ends with the replica's newest transaction inside another writer's range.
#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
fn tainted(seed: u64, judge: GoJudge) -> Result<lsr_sim::RunReport, lsr_sim::Failure> {
    let mut ops = vec![
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            // Two ticks more than before a first start took a takeover record and staged a cap
            // after its bridge (`docs/decisions/D431.md`).
            ticks: 6,
        },
        Op::SecondWriter { ticks: 1 },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Pause { read: 2, millis: 0 },
        Op::SecondWriter { ticks: 1 },
        Op::Meta(MetaOp::FlipNewestByte),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Hang,
        },
    ];
    // The restart after the hang bridges past the other writer's files and the level-0
    // retention after it removes them only once the read-back audit has come round:
    // half a minute later and a run of ticks.
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.push(Op::ClockJump(30_000));
    ops.extend(std::iter::repeat_n(Op::Tick, 14));
    let opts = Opts {
        go: Some(judge),
        drawn: true,
        error_domain: true,
        kill_after_fault: true,
        after_restart: AfterRestart::Busy,
        clock_law: ClockLaw::EachRead,
        remote_parts: lsr_sim::remote::Parts::new(256, 3),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3965, 19825, 99125],
                297_375,
                526_010,
                Some(12928),
                4305,
            )
            .expect("a ladder"),
        ),
        restore_polls: 2,
        ..Opts::default()
    };
    run_ops(Seed::new(seed), &ops, &opts)
}

/// Another writer's files are gone from the replica, but its newest transaction is still in that
/// writer's range, where the model names no commit. Go is asked all the same and must restore
/// what this engine restores: a refusal or other pages fail the run. The judge believed the
/// model has a commit for every replica with none of that writer's files on it.
#[test]
fn a_tainted_newest_transaction_is_judged_by_this_engines_restore() {
    let agree = || {
        GoJudge::new(|root| {
            GoAnswer::Restored(restored(root).expect("this engine restores the dump"))
        })
    };
    let mut judged = 0;
    for seed in 1..=16 {
        let agreed = match tainted(seed, agree()) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        if agreed.reach.get(lsr_sim::go_judge::TAINTED_MARK) == 0 {
            continue;
        }
        judged += 1;
        let refused = tainted(seed, GoJudge::new(|_| GoAnswer::Refused("no".to_owned())));
        let failure = refused.expect_err("Go refused");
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
        let other = tainted(seed, GoJudge::new(|_| GoAnswer::Restored(Vec::new())));
        let failure = other.expect_err("Go restored other pages");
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
    assert!(judged > 0, "no run ended inside the other writer's range");
}

/// The database file this engine restores from the replica dumped under `root`.
fn restored(root: &std::path::Path) -> Option<Vec<u8>> {
    let sink = MemSink::new();
    block_on(restore_with(
        &FsStore::new(root),
        RestoreTarget::Latest,
        RestoreOptions::default(),
        sink.clone(),
    ))
    .ok()?;
    let db = sink.published()?;
    Some(
        (1..=db.page_count())
            .filter_map(|page| db.page(page))
            .flatten()
            .collect(),
    )
}
