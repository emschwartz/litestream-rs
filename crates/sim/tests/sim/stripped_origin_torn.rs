//! An outside edit strips the WAL origin from the newest staged file after its put landed, and
//! the next start meets the store while its reads come back faulted. The boot deletes the copy,
//! which no longer chains, keeps a takeover record through it, and fails on the lying reads. No
//! local course begins below that record (docs/decisions/D643.md), so the deleted id is never
//! staged again and the replica's copy, which reads torn, is never put over.

use lsr_sim::generate::{Hold, MetaOp, Op};
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{AfterRestart, ClockLaw, Opts, Seed};

/// Id 8 lands, its staged copy loses its WAL origin, and a start meets lying reads. Shortened from
/// simulator seed 0x449751cb5f07d224, which once staged other pages at 8 and put them over the
/// replica's copy ("0 24-24 was put again with other bytes").
fn ops(last: Op) -> [Op; 8] {
    [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::SecondWriter { ticks: 1 },
        Op::Meta(MetaOp::DeleteAll),
        Op::Shutdown,
        Op::Shutdown,
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        last,
    ]
}

fn opts() -> Opts {
    Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        after_restart: AfterRestart::Redo,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(2),
        remote_parts: lsr_sim::remote::Parts::new(256, 3),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![4946, 24730, 123_650],
                494_600,
                663_589,
                Some(21454),
                4912,
            )
            .expect("a ladder"),
        ),
        permanent: vec![lsr_sim::run::Condition::DeletesDenied],
        restore_polls: 2,
        ..Opts::default()
    }
}

fn run(last: Op) -> RunReport {
    run_ops(Seed::new(0x4497_51cb_5f07_d224), &ops(last), &opts())
        .unwrap_or_else(|failure| panic!("{failure}"))
}

/// The id the boot deleted from staging keeps its one content, under lying reads and honest ones,
/// and no excuse is used.
#[test]
fn a_landed_file_whose_staged_origin_is_stripped_is_never_put_again() {
    let lying = Op::Hold {
        hold: Hold::LyingReads,
        ticks: 10,
    };
    for last in [lying, Op::Tick] {
        let report = run(last);
        assert_eq!(report.reach.get("judge.torn_replace.judged"), 0);
        assert_eq!(report.reach.get("check.write_once.excused"), 0);
    }
}
