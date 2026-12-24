//! An outside edit strips the WAL origin from the newest staged file after its put landed, and
//! the next start meets the store while its reads come back faulted. The boot deletes the copy,
//! which no longer chains, keeps a takeover record through it, and fails on the lying reads. No
//! local course begins below that record (docs/decisions/D643.md), so the deleted id is never
//! staged again and the replica's copy, which reads torn, is never put over. In a process that has
//! listed the replica, the listing forbids the course too (docs/decisions/D766.md): only a start
//! during a store outage, which has the record and no listing, rests on the record alone.

use lsr_sim::generate::{Hold, MetaOp, Op};
use lsr_sim::run::{RunReport, run_ops};
use lsr_sim::{AfterRestart, ClockLaw, CrashKind, Opts, Seed};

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

/// The same damage with no second writer. The start that deletes the copy dies, the next one meets
/// a store that is down for longer than a course waits, and then the reads lie for a minute, with
/// restores polled between ticks. An engine that stages the deleted id again during the outage
/// puts it over the replica's copy while a restore is in flight, and that restore then returns
/// other pages for the id than it began with ("restoring Latest between ticks: the pages differ
/// from the same restore made when it began"). Each seed draws other pages and other restores, so
/// a few run. Each keeps a takeover record before the copy is deleted. None may fail, no course may
/// begin (one could if the copy were still there), and every level-0 id keeps its one content.
#[test]
fn a_restore_in_flight_never_meets_a_stripped_file_put_again() {
    let commit = || Op::Commit {
        pages: 1,
        grow: false,
    };
    let ops = [
        commit(),
        Op::Shutdown,
        commit(),
        Op::Shutdown,
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 5,
        },
        Op::Crash(CrashKind::Process),
        Op::Hold {
            hold: Hold::StoreDownAll,
            ticks: 40,
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 60,
        },
    ];
    let opts = Opts {
        restore_polls: 2,
        ..Opts::default()
    };
    for seed in 1..=6 {
        let report = run_ops(Seed::new(seed), &ops, &opts)
            .unwrap_or_else(|failure| panic!("seed {seed}: {failure}"));
        assert!(report.reach.get("restore.during.completed") > 0);
        assert!(
            report.reach.get("takeover.wanted") >= 1,
            "seed {seed}: no takeover record was kept"
        );
        assert_eq!(report.reach.get("boot.local_course"), 0);
        assert_eq!(report.reach.get("judge.torn_replace.judged"), 0);
        assert_eq!(report.reach.get("check.write_once.excused"), 0);
    }
}
