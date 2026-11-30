//! A drain is judged by the engine's own files: another writer's file standing at the tip is not
//! one the drain left behind.

use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

/// Another writer put a file past the engine's newest while the engine idled, and the engine has
/// not listed since, so the run's closing drain ends at the engine's newest transaction while the
/// replica's newest level-0 file is the other writer's. Which seeds put one is the other
/// writer's draw, so the scenario runs under several.
#[test]
fn a_drain_beside_another_writers_newest_file_is_complete() {
    let ops = [Op::SecondWriter { ticks: 6 }, Op::SecondWriter { ticks: 1 }];
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &Opts::default())
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
