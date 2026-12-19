//! An earlier process's put of a level-0 file that lands after a later process reused its id, and
//! the restores past that id (docs/decisions/D716.md): what each of the two accepted limits
//! allows is counted under its own name, and what neither allows fails the run
//! (`run::tests::late_put` in the crate holds the failing side).

use lsr_sim::generate::{EnvFault, HttpFault, HttpShape};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{Op, Opts, Seed};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn run(seed: u64, ops: &[Op], opts: &Opts) -> RunReport {
    run_ops(Seed::new(seed), ops, opts).unwrap_or_else(|failure| panic!("{failure}"))
}

/// Restores judged with the newer content put back: per limit, the oracle's and the history
/// judge's.
fn allowed(report: &RunReport) -> [[u64; 2]; 3] {
    [
        ["check.txid.through_older", "history.through_older"],
        [
            "check.late_put.no_create_only",
            "history.late_put.no_create_only",
        ],
        [
            "check.late_put.freed_by_retention",
            "history.late_put.freed_by_retention",
        ],
    ]
    .map(|names| names.map(|name| report.reach.get(name)))
}

/// The put of id 2 times out, the staging directory is lost, the next process makes id 2 again
/// from other changes and 3 to 5 on it, and then the old put lands.
fn over_a_standing_file(seed: u64, no_create_only: bool) -> RunReport {
    let ops = [
        commit(),
        Op::UntilPublished,
        Op::OtherProcessReader { begin: true },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        commit(),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::LandLate(0),
        Op::Restore,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only,
        allow_stop: true,
        ..Opts::default()
    };
    let report = run(seed, &ops, &opts);
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    report
}

/// Without create-only writes the old put replaces the new file: `Latest` (seed 1) and later ids
/// (seed 2) build databases no commit made.
#[test]
fn without_create_only_writes_latest_is_counted_under_its_own_name() {
    for seed in [1, 2] {
        let [outside, plain, freed] = allowed(&over_a_standing_file(seed, true));
        assert!(plain.iter().all(|n| *n > 0), "seed {seed}: {plain:?}");
        assert_eq!((outside, freed), ([0, 0], [0, 0]), "seed {seed}");
    }
}

/// With create-only writes the store refuses the old put, and no restore needs a limit.
#[test]
fn with_create_only_writes_a_standing_file_is_never_replaced() {
    for seed in [1, 2] {
        assert_eq!(allowed(&over_a_standing_file(seed, false)), [[0, 0]; 3]);
    }
}

/// As above with create-only writes, and the old put lands after retention deleted the new file 2
/// (`freed`), or before it did.
fn around_retention(freed: bool) -> RunReport {
    let mut ops = vec![
        Op::UntilPublished,
        Op::Tick,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        commit(),
        Op::UntilPublished,
        Op::ClockJump(6000),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(6000),
        Op::Tick,
        Op::Tick,
        commit(),
        Op::UntilPublished,
    ];
    let retention = [Op::ClockJump(5000), Op::Tick, Op::Tick, Op::Tick];
    if freed {
        ops.extend(retention);
        ops.extend([Op::LandLate(0), Op::Restore]);
    } else {
        ops.extend([Op::LandLate(0), Op::Restore]);
        ops.extend(retention);
        ops.push(Op::Restore);
    }
    let opts = Opts {
        remote_s3: true,
        ladder: Ladder::new(vec![2525, 26090], 277_039, 400_000, Some(16_256), 1000),
        ..Opts::default()
    };
    let report = run(11778, &ops, &opts);
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    report
}

/// Retention has deleted the new file 2, with 3 and 4 and the merged file over 2 to 4 in place: a
/// restore to 3 reads the old 2 and the new 3.
#[test]
fn with_create_only_writes_a_later_id_is_counted_under_its_own_name() {
    let [outside, plain, freed] = allowed(&around_retention(true));
    assert!(freed.iter().all(|n| *n > 0), "{freed:?}");
    assert_eq!((outside, plain), ([0, 0], [0, 0]));
}

/// The old put arrives while the new file 2 still stands: refused, and nothing is wrong after
/// retention either.
#[test]
fn with_create_only_writes_a_put_before_retention_changes_nothing() {
    assert_eq!(allowed(&around_retention(false)), [[0, 0]; 3]);
}
