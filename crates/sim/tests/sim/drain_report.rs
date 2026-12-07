//! What a drain cut by its deadline reports as left (`lsr_sim::run::CutDrain`), in histories where
//! the run's own count of what the replica lacks was wrong and the engine's report was right.

use std::io::ErrorKind;
use std::num::NonZeroU64;

use lsr_core::{SourceError, SourceOp, StoreError, StoreOp};
use lsr_sim::generate::WalOp;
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
