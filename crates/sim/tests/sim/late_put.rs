//! An earlier process's put of a level-0 file that lands after a later process reused its id, and
//! the restores past that id. The file after it does not continue the WAL where the old one ended,
//! so a restore across the two is refused; where that file starts a WAL generation nothing shows
//! it, and the wrong restore is the recorded limit (docs/decisions/D718.md). Each is counted under
//! its own name, and `run::tests::wal_seam` in the crate holds what each restore gives.

use lsr_core::StoreOp;
use lsr_ltx::PageSize;
use lsr_sim::generate::{EnvFault, HttpFault, HttpShape, Target};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{FaultShape, Op, Opts, Seed};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn run(seed: u64, ops: &[Op], opts: &Opts) -> RunReport {
    run_ops(Seed::new(seed), ops, opts).unwrap_or_else(|failure| panic!("{failure}"))
}

/// Restores refused because the next file does not follow the old one, and those that gave a
/// database no commit made with nothing to show it: the oracle's and the history judge's.
fn counted(report: &RunReport) -> ([u64; 2], [u64; 2]) {
    let of = |names: [&str; 2]| names.map(|name| report.reach.get(name));
    (
        of(["check.late_put.refused", "history.late_put.refused"]),
        of(["check.late_put.unseen", "history.late_put.unseen"]),
    )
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

/// Without create-only writes the old put replaces the new file, and restores past it are refused.
#[test]
fn without_create_only_writes_the_restores_past_it_are_refused() {
    for seed in [1, 2] {
        let (refused, unseen) = counted(&over_a_standing_file(seed, true));
        assert!(refused.iter().all(|n| *n > 0), "seed {seed}: {refused:?}");
        assert_eq!(unseen, [0, 0], "seed {seed}");
    }
}

/// The same, and the store then keeps the newest file short. A restore to that file is refused at
/// the two that do not line up, and would stop on the short one if they did
/// (docs/decisions/D733.md). The engine's retry of the put ends it.
#[test]
fn a_short_newest_file_past_the_two_leaves_the_refusal_right() {
    let short = Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead: 0,
        shape: FaultShape::SizeMismatch,
    };
    let mut ops = vec![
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
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::LandLate(0),
        short,
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        allow_stop: true,
        record: true,
        ..Opts::default()
    };
    for seed in [1, 2] {
        let report = run(seed, &ops, &opts);
        assert!(!report.remote_damaged.is_empty(), "no short file was kept");
        let (refused, unseen) = counted(&report);
        assert!(refused.iter().all(|n| *n > 0), "seed {seed}: {refused:?}");
        assert_eq!(unseen, [0, 0], "seed {seed}");
    }
    ops.extend([Op::UntilPublished, Op::Restore]);
    run(1, &ops, &opts);
}

/// With create-only writes the store refuses the old put, and no restore needs a limit.
#[test]
fn with_create_only_writes_a_standing_file_is_never_replaced() {
    for seed in [1, 2] {
        assert_eq!(
            counted(&over_a_standing_file(seed, false)),
            ([0, 0], [0, 0])
        );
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
/// restore to 3 would read the old 2 and the new 3.
#[test]
fn with_create_only_writes_a_later_id_is_refused() {
    let (refused, unseen) = counted(&around_retention(true));
    assert!(refused.iter().all(|n| *n > 0), "{refused:?}");
    assert_eq!(unseen, [0, 0]);
}

/// The old put arrives while the new file 2 still stands: refused, and nothing is wrong after
/// retention either.
#[test]
fn with_create_only_writes_a_put_before_retention_changes_nothing() {
    assert_eq!(counted(&around_retention(false)), ([0, 0], [0, 0]));
}

/// The file after the reused id starts a WAL generation, so nothing in it says what came before:
/// the restore past the two gives a database no commit made, with no error. That is the limit
/// docs/decisions/D718.md records. It passes, counted under its own name.
#[test]
fn where_the_next_file_starts_a_wal_the_wrong_restore_is_counted_under_its_own_name() {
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
        Op::UntilPublished,
        Op::OtherProcessReader { begin: false },
        Op::ClockJump(120_000),
        Op::Tick,
        Op::Tick,
        Op::OtherProcessCheckpoint(lsr_sim::sqlite::OtherProcessMode::Truncate),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::LandLate(0),
        Op::Restore,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        allow_stop: true,
        ..Opts::default()
    };
    for seed in [1, 2] {
        let report = run_ops(Seed::new(seed), &ops, &opts).unwrap();
        let (refused, unseen) = counted(&report);
        assert!(unseen.iter().all(|n| *n > 0), "seed {seed}: {unseen:?}");
        assert_eq!(refused, [0, 0], "seed {seed}");
    }
}

/// The first process's put of file 1 is held over an empty replica, its staging directory is lost
/// and the database gets another page size, so the next process publishes its own 1, and files on it,
/// at the new size. Then the old put lands.
fn over_a_first_file_at_another_page_size(seed: u64, no_create_only: bool) -> RunReport {
    // Without create-only writes the store refuses the first put, which asks for one; the next is
    // held.
    let mut ops = if no_create_only {
        vec![Op::Tick, commit(), Op::Tick, Op::Tick]
    } else {
        vec![Op::Tick, commit()]
    };
    ops.extend([
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Vacuum {
            page_size: PageSize::new(1024),
        },
    ]);
    for _ in 0..3 {
        ops.extend([commit(), Op::UntilPublished]);
    }
    ops.extend([Op::LandLate(0), Op::Restore]);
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

/// The files past the old one have another page size, so every restore past it is refused, and each
/// refusal is right: with the newer file put back the restore gives a commit
/// (docs/decisions/D787.md).
#[test]
fn a_first_file_at_another_page_size_refuses_the_restores_past_it() {
    for seed in [1, 2] {
        let report = over_a_first_file_at_another_page_size(seed, true);
        let (refused, unseen) = counted(&report);
        assert!(refused.iter().all(|n| *n > 0), "seed {seed}: {refused:?}");
        assert_eq!(unseen, [0, 0], "seed {seed}");
        assert!(report.reach.get("check.late_put.under_newer") > 0);
    }
}

/// With create-only writes the store refuses that put while the new file stands.
#[test]
fn a_first_file_at_another_page_size_is_never_replaced_with_create_only_writes() {
    for seed in [1, 2] {
        let report = over_a_first_file_at_another_page_size(seed, false);
        assert_eq!(counted(&report), ([0, 0], [0, 0]));
        assert_eq!(report.reach.get("check.late_put.under_newer"), 0);
    }
}
