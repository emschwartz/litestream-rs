//! Staged copies torn on the local disk below the replica's newest file: local damage, never a
//! cause for a stop for another writer (docs/decisions/D329.md), and never an excuse for one
//! (docs/decisions/D622.md).

use lsr_sim::generate::MetaOp;
use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Seed};

/// A staged copy is cut short while the engine runs, after the replica took it. The next commit
/// puts a file above it, so the torn copy stands below the replica's newest at another length
/// than the replica's object. A restart reads the copy, finds it torn, and boots; were it to
/// stop for another writer instead, the refusal judge must fail the run, since the only
/// staged copy that departs from the replica does not verify.
#[test]
fn a_torn_staged_copy_below_the_tip_is_no_cause_for_a_refusal() {
    let commit = || Op::Commit {
        pages: 1,
        grow: false,
    };
    let ops = [
        Op::Tick,
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Meta(MetaOp::TruncateNewest),
        Op::Tick,
        commit(),
        Op::Tick,
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("refusal.trust_local"), 0);
    assert_eq!(report.reach.get("refusal.foreign"), 0);
}
