//! A reader held past the TRUNCATE threshold (`docs/decisions/D391.md`).

use std::num::NonZeroU32;

use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

/// The application writes past the threshold under a reader it never closes, then goes quiet.
/// The engine asks for the TRUNCATE once an interval, and stages and uploads nothing more. It
/// drains, and the replica restores.
#[test]
fn a_reader_held_past_the_threshold_costs_an_idle_database_nothing() {
    let (mut judged, mut truncates) = (0, 0);
    for seed in 1..=8 {
        let mut ops = vec![
            Op::Commit {
                pages: 2,
                grow: true,
            },
            Op::Tick,
            Op::OtherProcessReader { begin: true },
        ];
        for _ in 0..4 {
            ops.extend([
                Op::Commit {
                    pages: 3,
                    grow: true,
                },
                Op::Tick,
                Op::Tick,
            ]);
        }
        ops.push(Op::Shutdown);
        let opts = Opts {
            truncate_pages: NonZeroU32::new(4),
            ..Opts::default()
        };
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        judged += report.reach.get("held_idle.judged");
        truncates += report.reach.get("held_idle.truncates");
    }
    assert_eq!(judged, 8, "every run judged the idle stretch");
    assert!(truncates > 0, "no TRUNCATE was blocked in one");
}
