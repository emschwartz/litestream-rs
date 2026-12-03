//! A replica store without conditional writes (`docs/decisions.md` D79), under the responses
//! that keep trying: uploads go on as replacing writes, and the runner's judge
//! (`crates/sim/src/run/create_only.rs`) requires the standing cause on every one of them.

use lsr_core::{Responses, StoreError, StoreOp};
use lsr_sim::generate::{Op, RemoteOp};
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Opts, Seed, Target};

fn ops() -> Vec<Op> {
    let mut ops = vec![
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Remote(RemoteOp::RefuseCreateOnly),
    ];
    for _ in 0..3 {
        ops.extend([
            Op::Commit {
                pages: 2,
                grow: false,
            },
            Op::Tick,
            Op::Tick,
            Op::ClockJump(5_000),
            Op::Tick,
            Op::Tick,
        ]);
    }
    ops.extend([
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
    ]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops
}

/// The refused upload raises the cause, the uploads after it replace with the cause standing,
/// and a restart asks again: every replace the replica took is reported. Some seeds must reach
/// a replace, or the judge judged nothing.
#[test]
fn every_replace_on_a_store_without_create_only_writes_is_reported() {
    let ops = ops();
    let mut replaced = 0;
    for seed in 1..=8 {
        let opts = Opts {
            responses: Responses::GO_LIKE,
            ..Opts::default()
        };
        let report =
            run_ops(Seed::new(seed), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
        replaced += report.reach.get("remote.replaced_unguarded");
    }
    assert!(replaced > 0, "no replace reached the judge");
}

/// Three uploads fail, then the store refuses the condition. The refused upload goes out again on
/// the very next tick, with the clock standing still, and not after the fourth failure's 8 s
/// (docs/decisions/D394.md).
#[test]
fn a_refused_upload_goes_out_again_with_no_wait_for_the_failures_before_it() {
    let mut ops = vec![Op::Settle, Op::Remote(RemoteOp::RefuseCreateOnly)];
    ops.extend((0..3).map(|ahead| Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead,
        shape: FaultShape::Error(StoreError::Transient {
            op: StoreOp::Upload,
            kind: std::io::ErrorKind::TimedOut,
        }),
    }));
    ops.push(Op::Commit {
        pages: 1,
        grow: false,
    });
    for wait in [0, 1_000, 2_000, 4_000] {
        ops.extend([Op::ClockJump(wait), Op::Tick, Op::Tick, Op::Tick]);
    }
    let opts = Opts {
        responses: Responses::GO_LIKE,
        trace: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    let ticks: Vec<&String> = report
        .trace
        .iter()
        .filter(|line| line.contains("tick: "))
        .collect();
    let refused = ticks
        .iter()
        .position(|line| line.contains("ConditionalWritesUnsupported"))
        .expect("an upload is refused");
    let failed = ticks[..refused]
        .iter()
        .filter(|line| line.contains("StoreTransient"))
        .count();
    assert_eq!(failed, 3, "{ticks:#?}");
    assert!(
        ticks[refused].contains("next: Now")
            && ticks
                .get(refused + 1)
                .is_some_and(|line| line.contains("Uploaded(Put")),
        "{ticks:#?}"
    );
}
