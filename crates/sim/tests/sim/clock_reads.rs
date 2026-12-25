//! Each clock read its own time ([`ClockLaw::EachRead`]): what one reading per tick could not
//! show.
//!
//! Under [`ClockLaw::PerTick`] every read in a tick returned the same time, so a file stamped
//! with the tick's first reading and one stamped after the committed read were equal, and the
//! defect fixed by "stamp a staged file after the committed read that bounds it" (636 ms on the
//! real replicator under load, `docs/planted-bugs/stamp-before-committed-read.patch`) was
//! invisible to the simulator. Under `EachRead` the swarm finds it unaided: with the bug planted,
//! 10 of seeds 1 to 3000 fail the history judge's `AsOf` check (seed 7 first), and none fail on
//! the fixed tree. The run below is the shortest of them, seed 0x681, recorded as its operations
//! so a later generator cannot lose it.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use lsr_core::{Level, StoreError, StoreOp};
use lsr_sim::generate::Hold;
use lsr_sim::ladder::Ladder;
use lsr_sim::remote::Parts;
use lsr_sim::run::run_ops;
use lsr_sim::{ClockLaw, FaultShape, Op, Opts, RecorderEvent, RunReport, Seed, Target};

fn each_read(seed: u64, ops: &[Op]) {
    let opts = Opts {
        drawn: true,
        clock_law: ClockLaw::EachRead,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(seed), ops, &opts) {
        panic!("{}", failure.violation);
    }
}

/// The application commits after the tick read its clock and before the sync reads the
/// committed end; the file that carries the commit must not be stamped before it, or `AsOf`
/// one millisecond after the stamp restores a commit made after that instant.
#[test]
fn a_commit_after_the_tick_read_its_clock_is_not_stamped_before_it() {
    let ops = [
        Op::CommitInTick { pages: 2 },
        Op::Rollback,
        Op::Rollback,
        Op::CommitInTick { pages: 3 },
        Op::SecondWriter { ticks: 2 },
        Op::Shutdown,
    ];
    each_read(0x681, &ops);
}

/// The application commits inside the tick, right before the checkpoint's barrier: the seal
/// stages that commit, so it must be stamped after it. Found unaided by the swarm under the
/// planted defect "the seal is stamped at the checkpoint's start"
/// (`docs/planted-bugs/seal-stamped-at-checkpoint-start.patch`): 2 of seeds 1 to 3000 fail, this
/// one first; recorded as its operations, with its mix's block crash law.
#[test]
fn a_commit_before_the_barrier_is_not_stamped_before_it() {
    use lsr_core::{SourceError, SourceOp};
    use lsr_sim::generate::MetaOp;
    use lsr_sim::{EnvFault, OtherProcessMode};
    let ops = [
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Commit {
            pages: 4,
            grow: true,
        },
        Op::EnvFault(EnvFault::Source(SourceOp::Len, SourceError::Busy)),
        Op::Restore,
        Op::Restore,
        Op::EnvFault(EnvFault::Source(
            SourceOp::PageCount,
            SourceError::Io(std::io::ErrorKind::Other),
        )),
        Op::CommitInTick { pages: 2 },
        Op::Restore,
        Op::EnvFault(EnvFault::Source(SourceOp::BumpSeq, SourceError::Busy)),
        Op::Restore,
        Op::Rollback,
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::CommitInTick { pages: 1 },
        Op::SecondWriter { ticks: 5 },
        Op::ClockJump(79_037),
        Op::OtherProcessCheckpoint(OtherProcessMode::Passive),
        Op::Restore,
        Op::RequestSnapshot,
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::Rollback,
        Op::SecondWriter { ticks: 6 },
        Op::Restore,
        Op::Meta(MetaOp::Restore),
        Op::SecondWriter { ticks: 0 },
        Op::CommitInTick { pages: 2 },
        Op::Spill,
        Op::Rollback,
        Op::CommitInTick { pages: 4 },
        Op::Shrink { pages: 2 },
        Op::Shutdown,
        Op::Restore,
    ];
    let opts = Opts {
        drawn: true,
        clock_law: ClockLaw::EachRead,
        block_crash_law: true,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x552), &ops, &opts) {
        panic!("{}", failure.violation);
    }
}

/// Uploads refused while the app commits leave a backlog of small files that the S3 store sends
/// in 64-byte parts on two lanes, and the store has no conditional writes, so the reboot before
/// the healthy tail ends the idle check early with the backlog still staged. The tail's first
/// commit waits behind it for about 180 ticks, most of them waiting for parts, and under the
/// each-read law every tick's clock reads add 1 to 40 ms each. The lag bound priced the ticks'
/// I/O and counted none of that: the commit took 8,623 ms against a bound of 8,583 (nightly
/// soak seed 0x0000126d6974da11 failed the same way). The bound now counts what the law added,
/// for the ticks the window is owed (docs/decisions/D362.md).
#[test]
fn a_backlog_sent_in_parts_reaches_the_replica_within_the_lag_bound() {
    let ops = [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 160,
        },
    ];
    let opts = Opts {
        clock_law: ClockLaw::EachRead,
        remote_s3: true,
        no_create_only: true,
        remote_parts: Parts::new(64, 2),
        slice_bytes: NonZeroU64::new(1024),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{}", failure.violation));
    assert!(
        report.reach.get("parts.tick_waited") >= 100,
        "the tail's commit waited behind a backlog sent in parts"
    );
}

/// A store whose listings fail keeps the engine at its longest retry wait while the clock is set
/// back 30 s four times. The set-backs add up in the engine's own time, which then runs 120 s
/// ahead of the clock, so the next 300 s wait it sets ends 420 s after the latest time the engine
/// was told: true, and the retry check must allow it.
#[test]
fn clock_set_backs_during_a_capped_retry_wait_add_up() {
    let mut ops = vec![Op::Commit {
        pages: 1,
        grow: false,
    }];
    for ahead in 0..60 {
        ops.push(Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: std::io::ErrorKind::TimedOut,
            }),
        });
    }
    ops.extend((0..21).map(|_| Op::Tick));
    ops.extend([
        Op::ClockJump(-30_000),
        Op::Tick,
        Op::ClockJump(-30_000),
        Op::ClockJump(-30_000),
        Op::ClockJump(-30_000),
        Op::Tick,
        Op::Tick,
    ]);
    ops.extend((0..12).map(|_| Op::Tick));
    run_ops(Seed::new(1), &ops, &Opts::default()).expect("the run passes");
}

/// A run of the S3 store that sends `slice` bytes a tick, whose schedule merges every few seconds
/// and keeps a level-0 file for [`WINDOW`].
fn aged_by_the_bucket(ops: &[Op], slice: u64) -> RunReport {
    let window = u64::try_from(WINDOW).ok();
    let ladder = Ladder::new(vec![4_000, 20_000], 300_000, 600_000, window, 3_000);
    let opts = Opts {
        record: true,
        remote_s3: true,
        slice_bytes: NonZeroU64::new(slice),
        ladder: Some(ladder.expect("a valid schedule")),
        ..Opts::default()
    };
    run_ops(Seed::new(1), ops, &opts).unwrap_or_else(|failure| panic!("{}", failure.violation))
}

/// How long a level-0 file is kept in [`aged_by_the_bucket`], in milliseconds.
const WINDOW: i64 = 20_000;

const FOUR_PAGES: Op = Op::Commit {
    pages: 4,
    grow: false,
};

fn ticks(n: usize) -> impl Iterator<Item = Op> {
    std::iter::repeat_n(Op::Tick, n)
}

/// When a level-0 file's upload began, when it landed and when it was deleted, for each deleted
/// one, on the clock the bucket dates it by.
fn level_zero_lives(report: &RunReport) -> Vec<[i64; 3]> {
    let mut landed = BTreeMap::new();
    let mut lives = Vec::new();
    for event in &report.remote_events {
        match event {
            RecorderEvent::Put { key, begun, at, .. } => {
                landed.insert(*key, [begun.unix_millis(), at.unix_millis()]);
            }
            RecorderEvent::Delete { keys, at, .. } => {
                for key in keys.iter().filter(|key| key.level() == Level::ZERO) {
                    let [begun, put] = landed[key];
                    lives.push([begun, put, at.unix_millis()]);
                }
            }
        }
    }
    lives
}

/// The clock is set back 50 s while the first file is sent. Everything the engine puts after is
/// stamped 50 s ahead of the bucket's dates, and its merges are known by those stamps until a
/// listing shows them. Level-0 retention ages files by the bucket's dates alone, so no file goes
/// before its window has passed there. The engine once read its own merge's stamp as the
/// replica's newest time and deleted a level-0 file in the second it landed.
#[test]
fn a_clock_set_back_deletes_no_level_zero_file_before_its_window() {
    let mut ops = vec![FOUR_PAGES];
    ops.extend(ticks(5));
    ops.push(Op::ClockJump(-50_000));
    ops.extend(ticks(10));
    ops.push(FOUR_PAGES);
    ops.extend(ticks(30));
    ops.push(Op::Restore);
    let lives = level_zero_lives(&aged_by_the_bucket(&ops, 256));
    assert!(!lives.is_empty(), "no level-0 file was deleted");
    for [_, landed, deleted] in lives {
        assert!(
            deleted - landed >= WINDOW,
            "landed {landed}, went {deleted}"
        );
    }
}

/// The clock is set back 50 s while the second file is being sent. S3 dates an object sent in one
/// request when it lands, here 50 s before both its stamp and the start of its upload. A
/// level-0 window after it landed the file goes, merged by then, while the clock is still short
/// of where the upload began. The engine is right to delete it and the retention judge must
/// say so (docs/decisions/D704.md).
#[test]
fn a_file_that_lands_after_the_clock_was_set_back_is_aged_from_its_landing() {
    let mut ops = vec![FOUR_PAGES];
    ops.extend(ticks(24));
    // The first file's merge is then older than the step back, so its window has passed on the
    // clock set back too, and the second file's merge does not wait for it.
    ops.push(Op::ClockJump(60_000));
    ops.extend(ticks(3));
    ops.push(FOUR_PAGES);
    ops.extend(ticks(3));
    ops.push(Op::ClockJump(-50_000));
    ops.extend(ticks(12));
    for _ in 0..2 {
        ops.extend([Op::ClockJump(12_000), FOUR_PAGES]);
        ops.extend(ticks(14));
    }
    ops.push(Op::Restore);
    let lives = level_zero_lives(&aged_by_the_bucket(&ops, 128));
    assert!(
        lives.iter().any(|[begun, landed, deleted]| {
            landed < begun && deleted < begun && deleted - landed >= WINDOW
        }),
        "no file landed on the clock set back and aged out before it caught up: {lives:?}"
    );
}
