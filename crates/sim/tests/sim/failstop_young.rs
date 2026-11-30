//! A commit that follows a long caught-up stretch starts its own clock. The judge of every run
//! (`lsr_sim::failstop`) clears at the caught-up image, so an engine that keeps an older date
//! running is a false trip (docs/decisions/D349.md).

use std::io::ErrorKind;

use lsr_core::{StoreError, StoreOp};
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Op, Opts, Seed, Target};

/// A young commit, its upload timing out for four ticks, after thirty idle caught-up ticks:
/// younger than the bound, so no age trip is right whatever the engine saw before.
#[test]
fn a_young_commit_after_a_long_caught_up_stretch_never_trips() {
    let commit = || Op::Commit {
        pages: 2,
        grow: false,
    };
    let mut ops = vec![commit()];
    ops.extend(std::iter::repeat_n(Op::Tick, 30));
    ops.push(Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead: 0,
        shape: FaultShape::Rate {
            per_mille: 1000,
            err: StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::TimedOut,
            },
        },
    });
    ops.push(commit());
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.push(Op::Heal);
    ops.extend(std::iter::repeat_n(Op::Tick, 40));
    match run_ops(Seed::new(0x115), &ops, &Opts::default()) {
        Ok(report) => {
            let trips: Vec<_> = report
                .trips
                .iter()
                .filter(|(_, trip)| trip.is_some())
                .collect();
            assert!(trips.is_empty(), "{trips:?}");
        }
        Err(failure) => panic!("{}\n{}", failure.violation, failure.message(failure.steps)),
    }
}
