//! An outside edit strips the WAL origin from the newest staged file after its put landed, and
//! the next start meets the store while its reads come back faulted. The boot deletes the copy,
//! which no longer chains, and that sets staging behind the replica as an outside deletion
//! would. The boot fails on the lying reads, the local course stages new frames under the
//! deleted id, the replica's copy reads torn, and the tail judge puts the course's file over
//! it: the case docs/decisions/D604.md accepts, as docs/decisions/D631.md reads it.

use lsr_sim::generate::{Hold, MetaOp, Op};
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{AfterRestart, ClockLaw, Opts, Seed};

/// Shortened from simulator seed 0x449751cb5f07d224 ("0 24-24 was put again with other bytes").
/// Id 8 lands, its staged copy loses its WAL origin, and the start under lying reads stages
/// other pages at 8 and puts them over the replica's copy, which read torn.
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

/// The key put again under lying reads holds two contents, and the judge excuses exactly that
/// key, as staging damage.
#[test]
fn a_landed_file_whose_staged_origin_is_stripped_and_put_again_under_lying_reads_is_excused() {
    let report = run(Op::Hold {
        hold: Hold::LyingReads,
        ticks: 10,
    });
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_damage"),
        1
    );
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        0
    );
    assert!(report.reach.get("check.write_once.excused") >= 1);
}

/// The same damage with the replica's reads honest: the boot reads the replica's copy whole,
/// never puts the id again, and nothing is excused.
#[test]
fn the_same_damage_with_honest_reads_uses_no_excuse() {
    let report = run(Op::Tick);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_damage"),
        0
    );
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
}
