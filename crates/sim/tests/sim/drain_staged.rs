//! A drain that says it finished leaves nothing staged behind, and sends no more than its slice
//! cap allows (`lsr_sim::run`'s drain judge).

use lsr_sim::generate::{MetaOp, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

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
