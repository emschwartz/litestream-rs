//! A drain that ran out of grace is asked again only once the backlog that outlasted it is sent.

use std::num::{NonZeroU32, NonZeroU64};

use lsr_core::StoreOp;
use lsr_sim::generate::{Hold, HttpFault, MetaOp, WalOp};
use lsr_sim::remote::Parts;
use lsr_sim::run::{Condition, run_ops};
use lsr_sim::{ClockLaw, FaultShape, Op, Opts, Seed, Target};

/// The application holds the write lock, so the engine's checkpoint is deferred again and again
/// while it sends a file that takes longer than the grace. The run took the first deferred
/// checkpoint for the engine being done and drained again, so every drain sent the same file
/// from its start and none ended. The run now waits until nothing staged is left to send.
#[test]
fn a_drain_asked_again_waits_for_the_backlog_that_outlasted_the_first() {
    for seed in 1..=6 {
        let grow = Op::Commit {
            pages: 40,
            grow: true,
        };
        let ops = [
            grow.clone(),
            Op::Tick,
            grow.clone(),
            grow.clone(),
            grow,
            Op::Spill,
            Op::Shutdown,
        ];
        let opts = Opts {
            slice_bytes: NonZeroU64::new(64),
            first_db_pages: NonZeroU32::new(200),
            clock_law: ClockLaw::EachRead,
            ..Opts::default()
        };
        if let Err(failure) = run_ops(Seed::new(seed), &ops, &opts) {
            panic!("seed {seed}: {failure}");
        }
    }
}

/// The store refuses every delete, so maintenance is denied at each look and the engine never
/// says it is idle, though nothing staged is left to send. The run waited for an idle engine
/// before it drained again, for as long as a drain may take.
#[test]
fn a_drain_is_asked_again_while_maintenance_is_denied() {
    let ops = [
        Op::ClockJump(33_545),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Delete,
            ahead: 1,
            shape: FaultShape::Hang,
        },
        Op::ClockJump(114_179),
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 1,
        },
        Op::OtherConnectionCommit { pages: 1 },
        Op::Shutdown,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::Vacuum { page_size: None },
        Op::Shutdown,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::HttpFault(HttpFault::DenyDeletes),
        Op::Vacuum { page_size: None },
        Op::ClockJump(93_600_000),
        Op::Shutdown,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::ClockJump(41_018),
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 0,
        },
        Op::Shutdown,
        Op::OtherProcessReader { begin: true },
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::Vacuum { page_size: None },
        Op::Shutdown,
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        error_domain: true,
        remote_s3: true,
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4865, 14595, 58380], 175_140, 273_833, None, 4828)
                .expect("a ladder"),
        ),
        permanent: vec![Condition::StoreDown],
        ..Opts::default()
    };
    for seed in 1..=32 {
        if let Err(failure) = run_ops(Seed::new(seed), &ops, &opts) {
            panic!("seed {seed}: {failure}");
        }
    }
}

/// The wait a drain is asked again after is judged in time. The run ends with a backlog that
/// outlasts the drain's grace, so it goes up in that wait, before the healthy tail: a wait
/// nothing judges leaves the pace of a backlog to no check at all.
#[test]
fn the_backlog_sent_before_a_drain_is_asked_again_is_judged_in_time() {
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
    for seed in 1..=4 {
        let opts = Opts {
            clock_law: ClockLaw::EachRead,
            remote_s3: true,
            remote_parts: Parts::new(64, 2),
            slice_bytes: NonZeroU64::new(1024),
            ..Opts::default()
        };
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        assert!(
            report.reach.get("drain.backlog.judged") > 0,
            "seed {seed}: no wait was judged"
        );
        assert_eq!(report.reach.get("drain.backlog.unarmed"), 0, "seed {seed}");
    }
}

/// A hundred and fifty commits of forty new pages each, sent sixteen bytes a tick: the drain at the end
/// sends more slices than the drain's tick cap. Each slice moves the backlog on, so the run counted
/// them as ticks and failed a drain that was making steady progress (nightly simulator seed
/// 0x0000126d6de59e2f, cut to this shape). Slices that send new bytes now have a cap of their own,
/// set by what is staged, and every other tick counts against the tick cap. The test needs over
/// ten thousand ticks, so it takes seconds.
#[test]
fn a_drain_of_a_backlog_longer_than_the_tick_cap_finishes() {
    let ops: Vec<Op> = (0..150)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 40,
                    grow: true,
                },
                Op::Tick,
            ]
        })
        .collect();
    let opts = Opts {
        slice_bytes: NonZeroU64::new(16),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(1), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A staged file the run damaged sits at the replica's newest key when a drain runs out of grace.
/// The process started again reads it, takes one bad read for no verdict and fails the boot to
/// read it again (`docs/decisions/D207.md`), and waits out the backoff the earlier failures ran up
/// before it does. That wait is the damage's, as a fault's would be: the backlog is judged in time
/// from after it, not from before (nightly seed 0x126d6ded48ca).
#[test]
fn the_backlog_behind_a_damaged_staged_file_is_judged_from_after_the_engine_meets_it() {
    use std::io::ErrorKind;

    use lsr_core::StoreError;
    let ops = [
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Delete,
            ahead: 2,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Delete,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Hold {
            hold: Hold::Hang(StoreOp::Read),
            ticks: 24,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::Hang,
        },
        Op::Meta(MetaOp::FlipNewestByte),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        staging_fs: true,
        remote_s3: true,
        after_restart: lsr_sim::AfterRestart::Redo,
        slice_bytes: NonZeroU64::new(256),
        remote_parts: Parts::new(64, 1),
        permanent: vec![Condition::ReadersHeld],
        restore_polls: 1,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x0000_126d_6ded_48ca), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("drain.backlog.excused_by_staged_damage") > 0,
        "{:?}",
        report.reach
    );
}

/// A backlog that takes more slices than the tick cap to send, with every slice moving its file
/// on, is no stuck engine: in a settle, as in a drain, such slices count against a cap of their
/// own and not the tick cap (`docs/decisions/D284.md`). The large-profile nightly seed
/// 0x126d6df4e080 left 33 MB of WAL to a restarted engine, which sent it in some 7,000 slices
/// and failed "ticks to drain: 10001". Here the first snapshot of a 750 KB database goes up in
/// 64-byte slices, some 12,000 of them for level 0 alone.
#[test]
fn a_settle_whose_backlog_takes_more_slices_than_the_tick_cap_finishes() {
    let opts = Opts {
        first_db_pages: NonZeroU32::new(1_500),
        slice_bytes: NonZeroU64::new(64),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(1), &[Op::Settle], &opts) {
        panic!("{failure}");
    }
}

/// The store refuses every upload for so long that the engine waits minutes between tries. The
/// closing drain meets one more refusal and gives up with the backlog still staged, and a refused
/// listing ends the idle check, so the backlog goes up ahead of the healthy tail's first commit.
/// Every tick sends a slice of it, more of them than a commit with nothing ahead of it may take: the
/// run called that a stuck engine (nightly seed 0x126d6f6316ef, 1,033 files staged). The ticks a
/// commit may take now grow with its backlog (`docs/decisions/D786.md`).
#[test]
fn a_tail_commit_behind_a_long_backlog_reaches_the_replica() {
    let refused = |op, shape: fn(lsr_core::StoreError) -> FaultShape| Op::StoreFault {
        target: Target::Remote,
        op,
        ahead: 0,
        shape: shape(lsr_core::StoreError::Refused { op, status: 501 }),
    };
    let mut ops = vec![
        Op::Tick,
        Op::Settle,
        refused(StoreOp::Upload, |err| FaultShape::Rate {
            per_mille: 1000,
            err,
        }),
    ];
    for _ in 0..60 {
        ops.push(Op::Commit {
            pages: 40,
            grow: true,
        });
        ops.push(Op::Tick);
    }
    ops.extend(std::iter::repeat_n(Op::Tick, 300));
    ops.push(refused(StoreOp::Upload, FaultShape::Error));
    ops.push(refused(StoreOp::List, FaultShape::Error));
    let opts = Opts {
        slice_bytes: NonZeroU64::new(16),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(1), &ops, &opts) {
        panic!("{failure}");
    }
}

/// Readers held, then a full disk, with the replica down for good in the tail: the run restarts
/// the engine over thirty times while a level-1 compaction never lands, and each new process
/// begins it again and reads every level-0 input's trailer from the replica, holding no token for
/// files an earlier process put (docs/decisions/D236.md). The read budget charged those reads only
/// to a compaction that landed, and failed four of these eight runs (fresh simulator seed
/// 0x4d3c7de374a2d3d8, cut to this shape). It now charges a trailer per level-0 file pending at each boot.
#[test]
fn compactions_begun_again_after_each_restart_stay_within_the_read_budget() {
    let ops = [
        Op::Hold {
            hold: Hold::ReadersHeld,
            ticks: 68,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 139,
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        remote_s3: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Busy,
        truncate_pages: NonZeroU32::new(2),
        slice_bytes: NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3798, 18_990, 75_960],
                303_840,
                352_939,
                Some(12_658),
                4743,
            )
            .expect("a ladder"),
        ),
        permanent: vec![Condition::StoreDown],
        restore_polls: 2,
        ..Opts::default()
    };
    for seed in 1..=8 {
        if let Err(failure) = run_ops(Seed::new(seed), &ops, &opts) {
            panic!("seed {seed}: {failure}");
        }
    }
}
