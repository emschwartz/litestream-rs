//! A drain that says it finished leaves nothing staged behind (`lsr_sim::run`'s drain judge), in
//! histories where a start stages a bridge with nothing new and its staging write fails.

use lsr_core::StoreOp;
use lsr_sim::generate::{MetaOp, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::{EnvFault, FaultShape, Hold, Op, Opts, Seed, Target};

/// A start after the newest staged file was deleted stages a bridge with nothing new; the write
/// lands, its fsync fails, and the run then drains. The drain retries the step and sends the
/// bridge: it ended at once instead, with the WAL where it was and the bridge's file left in
/// staging past the transaction it reported.
#[test]
fn a_drain_sends_a_bridge_whose_staging_write_failed() {
    let ops = [
        Op::Hold {
            hold: Hold::SlowStaging(277),
            ticks: 3,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        Op::OtherConnectionCommit { pages: 1 },
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Tick,
    ];
    let opts = Opts {
        overlap: true,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x4003_9832_a695_d284), &ops, &opts) {
        panic!("{failure}");
    }
}

/// The same after the staging directory was wiped, with the bridge's write failing its checksum.
#[test]
fn a_drain_sends_a_bridge_whose_staging_write_failed_after_a_wipe() {
    let ops = [
        Op::Shutdown,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::ChecksumMismatch,
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::CommitInTick { pages: 0 },
    ];
    let opts = Opts {
        overlap: true,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x4803_ff88_eca8_f331), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A send is part-way through a staged file when the staging directory is deleted under the
/// running engine. The store holds the file open, so the drain sends the rest of it and then the
/// snapshot the lost staging calls for. The drain's slice cap counted only what staging listed,
/// so the file in flight went uncounted and the drain overran its cap.
#[test]
fn a_drain_sends_a_file_in_flight_whose_staging_was_deleted() {
    let ops = [
        Op::Shutdown,
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 3,
        },
        Op::Meta(MetaOp::DeleteAll),
    ];
    let opts = Opts {
        staging_fs: true,
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x4d63_d7d4_d3bf_c34e), &ops, &opts) {
        panic!("{failure}");
    }
}
