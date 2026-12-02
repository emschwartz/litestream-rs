//! Requests that reach the bucket after the client gave up on them
//! (`HttpFault::LandsLate`, `Op::LandLate`).

use lsr_core::StoreOp;
use lsr_sim::generate::{HttpFault, HttpShape, Op};
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Opts, Seed, Target};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn s3() -> Opts {
    Opts {
        remote_s3: true,
        ..Opts::default()
    }
}

/// An upload timed out, its retry landed, and then the first one arrives: before and after
/// more commits, and across a restart.
#[test]
fn a_put_that_lands_after_its_retry_changes_nothing() {
    for restart in [false, true] {
        let mut ops = vec![
            commit(),
            Op::Settle,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            commit(),
            Op::Tick,
            Op::ClockJump(120_000),
            Op::Settle,
            commit(),
            Op::Settle,
        ];
        if restart {
            ops.push(Op::Restart);
        }
        ops.extend([
            Op::LandLate(0),
            Op::Restore,
            commit(),
            Op::Settle,
            Op::Restore,
        ]);
        let report = run_ops(Seed::new(1), &ops, &s3())
            .unwrap_or_else(|failure| panic!("restart {restart}: {failure}"));
        assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    }
}

/// An upload timed out, the process restarted, and the upload arrives before the new process
/// has sent its own.
#[test]
fn a_put_that_lands_after_a_restart_is_taken_as_the_file_it_is() {
    let ops = [
        commit(),
        Op::Settle,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restart,
        Op::LandLate(0),
        Op::Settle,
        commit(),
        Op::Settle,
        Op::Restore,
    ];
    let report = run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
}

/// On a bucket without create-only writes, a replace that lands late was sent by a process that
/// had reported it, and stays excused after a restart took that report with it.
#[test]
fn a_reported_replace_that_lands_late_is_excused_across_a_restart() {
    for restart in [false, true] {
        let mut ops = vec![
            commit(),
            Op::Settle,
            commit(),
            Op::Settle,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            commit(),
            Op::Tick,
            Op::Tick,
        ];
        if restart {
            ops.push(Op::Restart);
        }
        ops.extend([Op::LandLate(0), Op::Tick, commit(), Op::Settle, Op::Restore]);
        let opts = Opts {
            no_create_only: true,
            allow_stop: true,
            ..s3()
        };
        let report = run_ops(Seed::new(1), &ops, &opts)
            .unwrap_or_else(|failure| panic!("restart {restart}: {failure}"));
        assert_eq!(
            report.reach.get("remote.replaced_unguarded.late"),
            1,
            "restart {restart}"
        );
    }
}

/// The store takes an upload one byte short. No delete is sent, so none can land after the key is
/// written again; a restore before the retry may stop on the short object, one after it may not.
#[test]
fn a_short_upload_sends_no_delete_that_could_land_late() {
    let mut ops = vec![
        commit(),
        Op::Settle,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restore,
        Op::UntilPublished,
        Op::Restore,
    ];
    run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
    // A delete sent would wait here to land late.
    ops.push(Op::LandLate(0));
    let failure = run_ops(Seed::new(1), &ops, &s3()).expect_err("a delete was sent");
    assert!(
        failure.violation.to_string().contains("nothing to act on"),
        "{failure}"
    );
}
