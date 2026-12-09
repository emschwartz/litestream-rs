//! A power loss that drops replicated transactions, followed by a WAL regrown byte for byte at
//! the newest replicated transaction's range over an earlier range that differs (issue #12,
//! docs/decisions/D449.md).

use lsr_core::StoreOp;
use lsr_sim::generate::MetaOp;
use lsr_sim::run::{Condition, run_ops};
use lsr_sim::{AfterRestart, Hold, Op, Opts, Seed};

/// The application redoes its logged commits after a power loss on a lying disk, so the WAL
/// regrows the replica's newest transaction (one frame of page 3) byte for byte at its offset
/// while the frames before it hold other pages. Staging is then wiped, so the boot reads that
/// transaction back from the replica, finds its range identical and continued: the drained
/// replica's latest state was a commit the power loss took, not the database's.
#[test]
fn a_wiped_meta_over_a_regrown_identical_tail_drains_to_the_head() {
    let ops = [
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Delete),
            ticks: 9,
        },
        Op::Shutdown,
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 1,
        },
        Op::StagingDamage(MetaOp::TruncateNewest),
        Op::Meta(MetaOp::DeleteAll),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        lying_wal_sync: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        after_restart: AfterRestart::Redo,
        permanent: vec![Condition::DiskFull],
        restore_polls: 2,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x4342_2572_9ac8_a224), &ops, &opts) {
        panic!("{failure}");
    }
}
