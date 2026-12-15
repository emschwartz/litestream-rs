//! A store that acknowledges an upload one byte short holds a truncated object (the
//! simulator's `FaultShape::SizeMismatch`). Every engine commit compares the acknowledged size
//! with what it wrote. A short level-0 object stays until the retry replaces it, and a restore
//! that meets it before then may stop.

use lsr_core::StoreOp;
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Op, Opts, Seed, Target};

/// The first upload is acknowledged short: a restore right after its tick may stop on it, and one
/// after the retry may not.
#[test]
fn an_upload_acknowledged_short_is_written_again() {
    let mut ops = vec![
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Restore,
    ];
    ops.extend(std::iter::repeat_n(Op::Tick, 8));
    ops.push(Op::Restore);
    let opts = Opts {
        trace: true,
        ..Opts::default()
    };
    match run_ops(Seed::new(1), &ops, &opts) {
        Err(failure) => panic!("{failure}"),
        // The engine does not take the acknowledgement as given: it calls the upload ambiguous.
        Ok(report) => assert!(
            report
                .trace
                .iter()
                .any(|line| line.contains("UploadAmbiguous")),
            "{report:#?}"
        ),
    }
}
