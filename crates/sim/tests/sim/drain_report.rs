//! What a drain cut by its deadline reports as left (`lsr_sim::run::CutDrain`), in histories where
//! the run's own count of what the replica lacks was wrong and the engine's report was right.

use std::io::ErrorKind;
use std::num::NonZeroU64;

use lsr_core::{SourceError, SourceOp, StoreError, StoreOp};
use lsr_sim::generate::{MetaOp, WalOp};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::{Condition, run_ops};
use lsr_sim::{
    AfterRestart, AppAt, AppOp, EnvFault, FaultShape, Op, Opts, RunReport, Seed, Target,
};

fn judged(seed: u64, ops: &[Op], opts: &Opts) -> RunReport {
    let report = run_ops(Seed::new(seed), ops, opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("drain_report.judged") > 0,
        "{:?}",
        report.cut_drains
    );
    report
}

/// The replica holds the engine's own earlier upload of transaction 2, whose commit was answered
/// with another checksum, and staging holds the file the engine made of transaction 2 again
/// since, with the newest commit in it. The engine reports that staged file and no WAL bytes,
/// which is right. The run read only the replica's copy of transaction 2, found the newest commit
/// in no file, and asked for its WAL bytes too.
#[test]
fn a_staged_file_newer_than_the_replicas_copy_of_its_id_holds_the_newest_commit() {
    let delete_fails = |ahead| Op::StoreFault {
        target: Target::Staging,
        op: StoreOp::Delete,
        ahead,
        shape: FaultShape::Error(StoreError::Transient {
            op: StoreOp::Delete,
            kind: ErrorKind::Other,
        }),
    };
    let ops = [
        Op::OtherConnectionCommit { pages: 2 },
        Op::Commit {
            pages: 4,
            grow: false,
        },
        Op::OtherConnectionCommit { pages: 4 },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::ChecksumMismatch,
        },
        Op::CommitInTick { pages: 1 },
        Op::StagingDamage(MetaOp::FlipNewestByte),
        delete_fails(1),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::CommitInTick { pages: 2 },
        delete_fails(2),
        Op::CommitInTick { pages: 1 },
        Op::Tick,
        Op::OtherConnectionCommit { pages: 3 },
        Op::OtherConnectionCommit { pages: 1 },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 1,
                grow: false,
            },
        },
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::SecondWriter { ticks: 4 },
        Op::RequestSnapshot,
        Op::Meta(MetaOp::DeleteAll),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        staging_fs: true,
        latency_tail: true,
        after_restart: AfterRestart::Retry,
        slice_bytes: NonZeroU64::new(256),
        ladder: Some(
            Ladder::new(vec![3952], 7904, 13171, Some(13003), 1586).expect("a drawn ladder"),
        ),
        permanent: vec![Condition::CredentialsRevoked],
        restore_polls: 1,
        ..Opts::default()
    };
    judged(0x0000_126d_6dfc_87c6, &ops, &opts);
}

/// The WAL restarted after the replica's newest file, and the engine's position is the new
/// generation's start, so it reports the frames after it. The run counted the WAL from its first
/// byte, header and all, and found the report 32 bytes short.
#[test]
fn unsynced_wal_bytes_in_a_new_generation_count_frames_not_the_header() {
    let ops = [
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 0,
        },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Checkpoint,
            SourceError::ReadTxLost,
        )),
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Spill { pages: 2 },
        },
        Op::Shutdown,
        Op::CommitInTick { pages: 0 },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 2,
                grow: false,
            },
        },
        Op::Spill,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::Other,
            }),
        },
        Op::Shutdown,
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        error_domain: true,
        after_restart: AfterRestart::Redo,
        slice_bytes: NonZeroU64::new(1024),
        ladder: Some(
            Ladder::new(vec![2048], 4096, 5744, Some(16905), 2938).expect("a drawn ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        restore_polls: 2,
        ..Opts::default()
    };
    let report = judged(0x0000_126d_6ded_4ca4, &ops, &opts);
    assert!(
        report
            .cut_drains
            .iter()
            .any(|cut| cut.in_wal && cut.unstaged_bytes > 0),
        "{:?}",
        report.cut_drains
    );
}
