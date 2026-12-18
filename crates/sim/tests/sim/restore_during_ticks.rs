//! A restore polled between the engine's ticks (`lsr_sim::run::DuringFault`, D330): the
//! planner's replan after a planned file is compacted or deleted away runs against an engine
//! that really compacts, and a restore that gives other pages than the same restore made when it
//! began fails the run.

use lsr_sim::generate::WalOp;
use lsr_sim::ladder::Ladder;
use lsr_sim::run::{ScriptedRestore, run_ops};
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
/// Every part of the geometry is placed, none drawn. Transaction 6 is uploaded at 15 s and
/// the process crashes before level 1 takes it. After a net step back of 14 s, transactions 7
/// to 9 are stamped at about 3 s and 4 s, so transaction 6 is stamped after the instant
/// (transaction 5's stamp plus 1 ms) and 7 to 9 at or before it. The restore starts eleven ticks
/// after transaction 9 is put and is polled once a tick: it lists level 0 before the
/// compaction folds 6 to 9 into one level-1 file stamped at about 4 s, and level 1 after it,
/// so it reaches 9 where the restore made at its start stopped at 5.
#[test]
fn an_as_of_restore_across_a_compaction_of_backwards_stamps_is_not_a_failure() {
    let reach = backwards_stamps_across_a_crash(ScriptedRestore {
        after_txid: 9,
        wait_ticks: 11,
        as_of_txid: 5,
        plus_millis: 1,
        polls: 1,
    });
    assert_eq!(reach.get("restore.during.scripted"), 1);
    assert_eq!(reach.get("restore.during.backwards_stamps"), 1, "{reach:?}");
}

/// The same geometry with the instant exactly at transaction 6's stamp. `AsOf` admits only files
/// created strictly before the instant, so 6 is no more eligible than a file stamped later: the
/// restore made at the start stops at 5, and once retention deletes level 0, the level-1 file
/// that ends at 9, stamped before the instant, takes this one to 9. The snapshot that ends at 9
/// is stamped at the instant too, so it is not eligible and explains nothing as a late file. The
/// judge must count a stamp equal to the instant as past it, as the planner does (fresh simulator
/// seed 0x4bed55cf546ca20d failed on it, docs/decisions/D476.md).
#[test]
fn backwards_stamps_count_a_file_stamped_at_the_instant_as_past_it() {
    let reach = backwards_stamps_across_a_crash(ScriptedRestore {
        after_txid: 9,
        wait_ticks: 11,
        as_of_txid: 6,
        plus_millis: 0,
        polls: 1,
    });
    assert_eq!(reach.get("restore.during.scripted"), 1);
    assert_eq!(reach.get("restore.during.backwards_stamps"), 1, "{reach:?}");
}

/// Five bursts three seconds apart, transaction 6 uploaded before a process crash, a net step back
/// of about fourteen seconds and two more bursts, with `restore` placed in it.
fn backwards_stamps_across_a_crash(restore: ScriptedRestore) -> Reach {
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
    // Transaction 6, uploaded and not yet compacted when the process dies.
    ops.extend([
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
    ]);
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
        restore_script: Some(restore),
        ..Opts::default()
    };
    match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report.reach,
        Err(failure) => panic!("{failure}"),
    }
}

/// The clock steps back, so transaction 10 is stamped after the target instant and 11 and 12
/// before it. The restore made when this one began went through a snapshot that ended at 12. The
/// snapshot was deleted before this restore finished, so it stopped at 9. Both answers fit the
/// stamps the listing held. The excuse for stamps that run backwards must count the start's
/// restore too (recorded from nightly simulator seed 0x0000126d6dde0688, shortened; run at seed
/// 0x0000126d6dde0712 since the boot compares its newest file by its ends, D405, which moved
/// the first seed's draws past the excuse).
#[test]
fn backwards_stamps_excuse_a_restore_whose_start_went_past_them() {
    use std::io::ErrorKind;

    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::run::Condition;
    use lsr_sim::{FaultShape, Hold, Target};
    let wal = |op, ticks| Op::WalDamage { op, ticks };
    let process = || Op::Crash(CrashKind::Process);
    let power = || Op::Crash(CrashKind::Power);
    let transient = |target, op, ahead, published| {
        let err = StoreError::Transient {
            op,
            kind: ErrorKind::ConnectionReset,
        };
        let shape = if published {
            FaultShape::ErrorAfterPublish(err)
        } else {
            FaultShape::Error(err)
        };
        Op::StoreFault {
            target,
            op,
            ahead,
            shape,
        }
    };
    let ops = [
        wal(WalOp::TearHeader, 1),
        wal(WalOp::RegrowWithoutCommitMarks(0), 1),
        Op::ClockJump(54609),
        wal(WalOp::TearHeader, 1),
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 164,
        },
        process(),
        process(),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 2,
            shape: FaultShape::CorruptPublish,
        },
        process(),
        Op::ClockJump(100401),
        wal(WalOp::RegrowWithoutCommitMarks(2706953547585138845), 1),
        process(),
        Op::Shutdown,
        wal(WalOp::FlipLastFrameBit, 5),
        Op::ClockJump(61715),
        wal(WalOp::TearHeader, 2),
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 164,
        },
        Op::ClockJump(58946),
        Op::CommitInTick { pages: 3 },
        transient(Target::Staging, StoreOp::Upload, 3, true),
        process(),
        wal(WalOp::RegrowWithoutCommitMarks(17754543184289353329), 2),
        process(),
        Op::ClockJump(93600000),
        Op::ClockJump(5776),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 72,
        },
        transient(Target::Remote, StoreOp::Upload, 0, false),
        Op::Shrink { pages: 2 },
        process(),
        wal(WalOp::RegrowSameSalts(15094860991086281503), 7),
        Op::ClockJump(93600000),
        process(),
        transient(Target::Staging, StoreOp::List, 2, false),
        wal(WalOp::RegrowWithoutCommitMarks(17321865295573020935), 1),
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowWithoutCommitMarks(16456989889877912164)),
            ticks: 10,
        },
        Op::CommitInTick { pages: 2 },
        Op::CommitInTick { pages: 3 },
        wal(WalOp::TearHeader, 1),
        power(),
        wal(WalOp::TruncateAtFrame(16), 1),
        power(),
        transient(Target::Remote, StoreOp::Delete, 2, false),
        process(),
        process(),
        wal(WalOp::FlipLastFrameBit, 7),
        process(),
        power(),
        Op::ClockJump(-40563),
        wal(WalOp::RegrowWithoutCommitMarks(15803372903205686658), 4),
        Op::Vacuum { page_size: None },
        process(),
        process(),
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
    let report = run_ops(Seed::new(0x0000126d6dde0712), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("restore.during.backwards_stamps") > 0);
}

/// A bucket rolled back ends the restore in flight, not the judging: restores begun on the edited
/// replica are judged, across every later edit.
#[test]
fn restores_begun_after_the_replica_was_edited_are_judged() {
    let mut reach = Reach::default();
    for n in 1..=10 {
        let mut ops = history();
        for at in [40, 120, 200] {
            ops.insert(at, Op::Remote(lsr_sim::generate::RemoteOp::RollBack));
        }
        let opts = Opts {
            allow_stop: true,
            ladder: Some(ladder()),
            restore_polls: 1,
            ..Opts::default()
        };
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => reach.merge(&report.reach),
            Err(failure) => panic!("{failure}"),
        }
    }
    assert!(reach.get("restore.during.dropped") > 0, "{reach:?}");
    assert!(reach.get("restore.during.completed") > 50, "{reach:?}");
}

/// The engine puts a file above the hole a rollback left before it lists again, and a restore
/// that began below the hole then meets both sides of it. It is refused, and the refusal is
/// explained by the transactions the rollback took.
#[test]
fn a_restore_refused_over_a_rollbacks_hole_is_explained() {
    let opts = Opts {
        allow_stop: true,
        restore_polls: 2,
        ladder: Some(
            Ladder::new(vec![2_000, 6_000], 24_000, 48_000, Some(5_000), 1_000).expect("in order"),
        ),
        ..Opts::default()
    };
    let commit = || Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut reach = Reach::default();
    for n in 0..60 {
        let mut ops = Vec::new();
        for _ in 0..n % 6 + 2 {
            ops.extend([commit(), Op::Tick, Op::Tick, Op::Tick]);
        }
        ops.push(Op::Remote(lsr_sim::generate::RemoteOp::RollBack));
        for _ in 0..12 {
            ops.extend([commit(), Op::Tick, Op::Tick, Op::Restore, Op::Tick]);
        }
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => reach.merge(&report.reach),
            Err(failure) => panic!("{failure}"),
        }
    }
    assert!(reach.get("restore.during.over_lost") > 0, "{reach:?}");
}
