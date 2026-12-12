//! An outside hand deletes the newest staged file after its put landed, and the next start meets
//! the store while its reads come back faulted. The local course stages a new file under the
//! deleted id, the replica's copy reads torn, and the tail judge puts the course's file over it:
//! the case `docs/decisions/D604.md` accepts.

use lsr_sim::generate::{Hold, MetaOp, Op};
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{AfterRestart, Opts, Seed};

/// Shortened from simulator seed 0x4d70912cd7ab713c. Id 8 lands, an outside hand deletes it
/// from staging, and the start under lying reads stages other pages at 8 and puts them over
/// the replica's copy, which read torn.
fn ops(last: Op) -> [Op; 8] {
    [
        Op::Shutdown,
        Op::SecondWriter { ticks: 1 },
        Op::Meta(MetaOp::DeleteAll),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        last,
    ]
}

fn opts() -> Opts {
    Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        kill_after_fault: true,
        after_restart: AfterRestart::Retry,
        truncate_pages: std::num::NonZeroU32::new(7),
        slice_bytes: std::num::NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![4344, 17376, 69504],
                208_512,
                350_539,
                Some(5884),
                4754,
            )
            .expect("a ladder"),
        ),
        restore_polls: 3,
        ..Opts::default()
    }
}

fn run(last: Op) -> RunReport {
    run_ops(Seed::new(0x4d70_912c_d7ab_713c), &ops(last), &opts())
        .unwrap_or_else(|failure| panic!("{failure}"))
}

/// The key put again under lying reads holds two contents, and the judge excuses exactly that
/// key.
#[test]
fn a_landed_file_deleted_from_staging_and_put_again_under_lying_reads_is_excused() {
    let report = run(Op::Hold {
        hold: Hold::LyingReads,
        ticks: 10,
    });
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        1
    );
    assert!(report.reach.get("check.write_once.excused") >= 1);
}

/// The same deletion with the replica's reads honest: the start reads the replica's copy whole,
/// never puts the id again, and nothing is excused.
#[test]
fn the_same_deletion_with_honest_reads_uses_no_excuse() {
    let report = run(Op::Tick);
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        0
    );
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
}
