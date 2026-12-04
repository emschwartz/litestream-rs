//! A restore polled between the engine's ticks (`lsr_sim::run::DuringFault`, D330): the
//! planner's replan after a planned file is compacted or deleted away runs against an engine
//! that really compacts, and a restore that gives other pages than the same restore made when it
//! began fails the run.

use lsr_sim::generate::WalOp;
use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{CrashKind, Op, Opts, Reach, Seed};

/// Two levels at 2 and 6 s, a snapshot every 24 s kept 48 s, level 0 kept 5 s and checked every
/// second: compactions and deletes come due every few ticks.
fn ladder() -> Ladder {
    Ladder::new(vec![2_000, 6_000], 24_000, 48_000, Some(5_000), 1_000)
        .unwrap_or_else(|| panic!("the ladder is a schedule Maintenance::new accepts"))
}

/// Sixty bursts of a commit and three ticks.
fn history() -> Vec<Op> {
    (0..60)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 1,
                    grow: false,
                },
                Op::Tick,
                Op::Tick,
                Op::Tick,
            ]
        })
        .collect()
}

/// The reach of seeds 1 to 40 of the history, each with one poll between ticks on the ladder.
fn lived() -> Reach {
    let opts = Opts {
        ladder: Some(ladder()),
        restore_polls: 1,
        ..Opts::default()
    };
    let mut sum = Reach::default();
    for n in 1..=40 {
        match run_ops(Seed::new(n), &history(), &opts) {
            Ok(report) => sum.merge(&report.reach),
            Err(failure) => panic!("{failure}"),
        }
    }
    sum
}

/// Restores live across compactions and retention deletes, are planned again where a planned
/// file went, and every one that ends gives what its target gave when it began.
#[test]
fn restores_that_live_across_compactions_give_what_they_began_with() {
    let reach = lived();
    assert!(reach.get("restore.during.completed") > 100, "{reach:?}");
    assert!(reach.get("restore.during.replanned") > 0, "{reach:?}");
}

/// Without the knob no restore is in flight: the marks are the knob's, not the run's.
#[test]
fn no_restore_is_polled_unless_the_run_draws_one() {
    let opts = Opts {
        ladder: Some(ladder()),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &history(), &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_eq!(report.reach.get("restore.during.started"), 0);
}

/// A clock that steps back across a restart, and a snapshot that starts after it: the first
/// level-0 file after the restart is stamped before the level-0 file the run wrote just
/// before it (and before the files before that). An `AsOf` instant that the earlier files
/// precede answers one state while the files sit apart, and another once a compaction folds the
/// two into one file stamped as the newer. Both are what the contract says of the stamps the
/// listing holds (docs/decisions/D338.md), so no restore polled across that compaction may
/// fail the run for it.
///
/// The restore's draws are the seed's and the geometry is met by about one seed in 300, so the
/// test runs seeds until one has met it (the seeds are fixed, so where it stops is too) and
/// requires that none of them fails.
#[test]
fn an_as_of_restore_across_a_compaction_of_backwards_stamps_is_not_a_failure() {
    let burst = |ops: &mut Vec<Op>| {
        ops.extend([
            Op::Commit {
                pages: 1,
                grow: false,
            },
            Op::Tick,
            Op::Tick,
            Op::Tick,
        ]);
    };
    let mut ops = Vec::new();
    for _ in 0..5 {
        burst(&mut ops);
        ops.push(Op::ClockJump(3_000));
    }
    ops.push(Op::WalDamage {
        op: WalOp::FlipLastFrameBit,
        ticks: 7,
    });
    ops.push(Op::Crash(CrashKind::Process));
    // A net step back of about fourteen seconds, after the crash has made the engine forget
    // the time it last stamped.
    ops.push(Op::ClockJump(-44_667));
    ops.push(Op::ClockJump(30_404));
    ops.push(Op::WalDamage {
        op: WalOp::RegrowSameSalts(1),
        ticks: 7,
    });
    for _ in 0..2 {
        burst(&mut ops);
    }
    let opts = Opts {
        ladder: Some(ladder()),
        restore_polls: 1,
        ..Opts::default()
    };
    let mut straddled = 0;
    for n in 1..=2000 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => straddled += report.reach.get("restore.during.backwards_stamps"),
            Err(failure) => panic!("{failure}"),
        }
        if straddled > 0 {
            break;
        }
    }
    assert!(straddled > 0, "no restore met stamps that run backwards");
}

/// The clock steps back, so transaction 10 is stamped after the target instant and 11 and 12
/// before it. The restore made when this one began went through a snapshot that ended at 12. The
/// snapshot was deleted before this restore finished, so it stopped at 9. Both answers fit the
/// stamps the listing held. The excuse for stamps that run backwards must count the start's
/// restore too (recorded from nightly simulator seed 0x0000126d6dde0688, shortened).
#[test]
fn backwards_stamps_excuse_a_restore_whose_start_went_past_them() {
    use std::io::ErrorKind;

    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::run::Condition;
    use lsr_sim::{FaultShape, Hold, Target};
    let ops = [
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 1,
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 1,
        },
        Op::ClockJump(54609),
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 1,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 164,
        },
        Op::Crash(CrashKind::Process),
        Op::Crash(CrashKind::Process),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 2,
            shape: FaultShape::CorruptPublish,
        },
        Op::Crash(CrashKind::Process),
        Op::ClockJump(100401),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(2706953547585138845),
            ticks: 1,
        },
        Op::Crash(CrashKind::Process),
        Op::Shutdown,
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 5,
        },
        Op::ClockJump(61715),
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 2,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 164,
        },
        Op::ClockJump(58946),
        Op::CommitInTick { pages: 3 },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 3,
            shape: FaultShape::ErrorAfterPublish(StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Crash(CrashKind::Process),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(17754543184289353329),
            ticks: 2,
        },
        Op::Crash(CrashKind::Process),
        Op::ClockJump(93600000),
        Op::ClockJump(5776),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 72,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Shrink { pages: 2 },
        Op::Crash(CrashKind::Process),
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(15094860991086281503),
            ticks: 7,
        },
        Op::ClockJump(93600000),
        Op::Crash(CrashKind::Process),
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::List,
            ahead: 2,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(17321865295573020935),
            ticks: 1,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowWithoutCommitMarks(16456989889877912164)),
            ticks: 10,
        },
        Op::CommitInTick { pages: 2 },
        Op::CommitInTick { pages: 3 },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 1,
        },
        Op::Crash(CrashKind::Power),
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(16),
            ticks: 1,
        },
        Op::Crash(CrashKind::Power),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Delete,
            ahead: 2,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Delete,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Crash(CrashKind::Process),
        Op::Crash(CrashKind::Process),
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 7,
        },
        Op::Crash(CrashKind::Process),
        Op::Crash(CrashKind::Power),
        Op::ClockJump(-40563),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(15803372903205686658),
            ticks: 4,
        },
        Op::Vacuum { page_size: None },
        Op::Crash(CrashKind::Process),
        Op::Crash(CrashKind::Process),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        kill_after_fault: true,
        remote_parts: lsr_sim::remote::Parts::new(64, 3),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![3745], 11235, 21284, None, 3823)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::ReadersHeld],
        restore_polls: 3,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x0000126d6dde0688), &ops, &opts) {
        panic!("{failure}");
    }
}
