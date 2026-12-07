//! Metamorphic reruns of passing histories (docs/decisions/D421.md): a history that passed,
//! again with one step added that must not change the verdict, per
//! [`lsr_sim::metamorph::Relation`]. A rerun that fails is a false alarm of a judge, a fault of
//! the harness or a bug of the engine, and the message says where the step went. The budget is a
//! count of runs, never the clock.

use lsr_core::SourceOp;
use lsr_sim::generate::{AppAt, AppOp, WalOp};
use lsr_sim::metamorph::{Insertion, Relation, neighbours, pick, repeatable};
use lsr_sim::run::{drawn_opts, run_ops};
use lsr_sim::{EnvFault, Op, Opts, Seed, Weights, bug_fault, history};

const STEPS: u32 = 300;

/// The seeds of one test: the fixed set's histories, each rerun once per relation, so a batch of
/// four costs twelve runs. Seeds 1 to 16 of the fixed set, in four tests that nextest runs side
/// by side.
const BATCH: u64 = 4;

/// The fixed set's mix: the seed's own, with the replica on `MemStore` and no provider faults
/// (`fixed_seeds::on_mem`).
fn weights(seed: Seed) -> Weights {
    let mut weights = Weights::mixed(seed);
    weights.remote_s3 = false;
    weights.http_fault = 0;
    weights
}

/// Runs `original` with `insertion` applied; `Err` is the message of a flip, a changed history
/// that fails where the original passes. A changed history that fails when the original does too
/// is no flip: it is reported as that, so a broken fixed seed is not read as a broken relation.
fn rerun(seed: Seed, original: &[Op], opts: &Opts, insertion: &Insertion) -> Result<(), String> {
    let Err(failure) = run_ops(seed, &insertion.apply(original), opts) else {
        return Ok(());
    };
    let before = match run_ops(seed, original, opts) {
        Ok(_) => "the original history passes".to_owned(),
        Err(failure) => format!("the original history fails too ({})", failure.violation),
    };
    let at = insertion.at();
    Err(format!(
        "metamorphic flip: {relation:?} at step {at} of seed {seed} ({before}).\n\
         inserted: {inserted:?}\n\
         the steps around it: {around:#?}\n\
         violation after step {step}: {violation}\n\
         A flip is a false alarm of a judge, a fault of the harness or a bug of the engine. \
         Replay it with `pick(seed, &history(seed, {STEPS}, &weights(seed)), {relation:?})` \
         (fixed_seeds' mix).",
        relation = insertion.relation(),
        inserted = insertion.inserted(),
        around = original
            .get(at.saturating_sub(3)..at.saturating_add(3).min(original.len()))
            .unwrap_or_default(),
        step = failure.step,
        violation = failure.violation,
    ))
}

/// Every relation over each seed of the batch. A batch must have given each relation a place
/// somewhere, or it tested nothing of it.
fn batch(first: u64) {
    let mut reruns = [0_u32; 3];
    for n in (first..).take(usize::try_from(BATCH).unwrap_or(0)) {
        let seed = Seed::new(n);
        let weights = weights(seed);
        let original = history(seed, STEPS, &weights);
        let opts = drawn_opts(&weights, &Opts::default());
        for (relation, count) in Relation::ALL.into_iter().zip(&mut reruns) {
            let Some(insertion) = pick(seed, &original, relation) else {
                continue;
            };
            if let Err(flip) = rerun(seed, &original, &opts, &insertion) {
                panic!("{flip}");
            }
            *count = count.saturating_add(1);
        }
    }
    for (relation, count) in Relation::ALL.into_iter().zip(reruns) {
        assert!(
            count > 0,
            "no seed from {first} gave {relation:?} a place to apply"
        );
    }
}

#[test]
fn seeds_1_to_4() {
    batch(1);
}

#[test]
fn seeds_5_to_8() {
    batch(5);
}

#[test]
fn seeds_9_to_12() {
    batch(9);
}

#[test]
fn seeds_13_to_16() {
    batch(13);
}

/// The history behind a needless-snapshot judge's false alarm (a WAL emptied again in the tick
/// that staged a snapshot, fixed in 5b4e4d35a), cut one step short: its last step, three idle ticks under
/// a damaged WAL, is gone, and what is left passes. Every place any relation applies must pass
/// too. Idle ticks at its end are the missing step: on the judge that forgot a forcing the
/// staging had dropped, they failed this test (see the decision's evidence).
#[test]
fn every_one_step_neighbour_of_a_history_one_step_short_of_a_judge_false_alarm_passes() {
    let ops = [
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::ReaderBegin,
        },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 1,
        },
        Op::EnvFault(EnvFault::DeleteWal),
        Op::EnvFault(EnvFault::Source(
            SourceOp::BumpSeq,
            lsr_core::SourceError::Io(std::io::ErrorKind::Other),
        )),
        Op::Commit {
            pages: 0,
            grow: true,
        },
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        truncate_pages: std::num::NonZeroU32::new(2),
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    let seed = Seed::new(1);
    assert!(run_ops(seed, &ops, &opts).is_ok(), "the base passes");
    let mut run = 0;
    for relation in Relation::ALL {
        for insertion in neighbours(&ops, relation) {
            if let Err(flip) = rerun(seed, &ops, &opts, &insertion) {
                panic!("{flip}");
            }
            run += 1;
        }
    }
    assert!(run > 20, "only {run} neighbours ran");
}

/// The checker can fail: a violation planted at the step just past the original's end is never
/// reached by the original and always by a changed history, which is longer. Each relation
/// reports it as a flip naming itself and the planted violation.
#[test]
fn a_changed_history_that_fails_is_reported_as_a_flip() {
    let seed = Seed::new(1);
    let original = [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::EnvFault(EnvFault::DeleteWal),
        Op::Tick,
        Op::Tick,
    ];
    let clean = Opts::default();
    let planted = Opts {
        plant: Some((
            u32::try_from(original.len()).unwrap_or(u32::MAX),
            bug_fault("planted"),
        )),
        ..Opts::default()
    };
    assert!(
        run_ops(seed, &original, &planted).is_ok(),
        "the plant is past the original"
    );
    for relation in Relation::ALL {
        let insertion = pick(seed, &original, relation).expect("every relation has a place here");
        assert_eq!(
            rerun(seed, &original, &clean, &insertion),
            Ok(()),
            "{relation:?}"
        );
        let flip = rerun(seed, &original, &planted, &insertion).expect_err("the plant is reached");
        assert!(
            flip.contains(&format!("{relation:?}")) && flip.contains("planted"),
            "{flip}"
        );
        assert!(flip.contains("the original history passes"), "{flip}");
    }
}

/// A history with nothing to repeat gives `RepeatedFault` no place, and says so rather than
/// inserting something else.
#[test]
fn a_history_with_no_repeatable_step_has_no_repeated_fault() {
    let ops = [
        Op::Tick,
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
    ];
    assert!(neighbours(&ops, Relation::RepeatedFault).is_empty());
    assert_eq!(pick(Seed::new(1), &ops, Relation::RepeatedFault), None);
}

mod shape {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        /// A changed history is the original with the inserted steps in one place and nothing else
        /// moved, whichever seed drew the history and the place; and each relation inserts what it
        /// says.
        #[test]
        fn an_insertion_differs_from_the_original_by_what_it_inserted(raw in any::<u64>(), pick_relation in 0_usize..3) {
            let seed = Seed::new(raw);
            let original = history(seed, STEPS, &weights(seed));
            let relation = Relation::ALL[pick_relation];
            if let Some(insertion) = pick(seed, &original, relation) {
                let changed = insertion.apply(&original);
                let (at, inserted) = (insertion.at(), insertion.inserted());
                let (head, rest) = changed.split_at(at);
                let (middle, tail) = rest.split_at(inserted.len());
                let (original_head, original_tail) = original.split_at(at);
                prop_assert_eq!(head, original_head);
                prop_assert_eq!(middle, inserted);
                prop_assert_eq!(tail, original_tail);
                match relation {
                    Relation::CleanRestart => prop_assert_eq!(inserted, &[Op::Shutdown][..]),
                    Relation::IdleTicks => {
                        prop_assert!([1, 3, 8].contains(&inserted.len()));
                        prop_assert!(inserted.iter().all(|op| *op == Op::Tick));
                    }
                    Relation::RepeatedFault => {
                        // The step repeated is a repeatable one that stands before the place,
                        // with nothing but ticks between.
                        prop_assert_eq!(inserted.len(), 1);
                        prop_assert!(repeatable(&inserted[0]));
                        let ticks = original_head.iter().rev().take_while(|op| **op == Op::Tick).count();
                        let site = original_head.len().saturating_sub(ticks).saturating_sub(1);
                        prop_assert_eq!(&original_head[site], &inserted[0]);
                    }
                }
            } else {
                prop_assert_eq!(relation, Relation::RepeatedFault);
                prop_assert!(!original.iter().any(repeatable));
            }
        }
    }
}
