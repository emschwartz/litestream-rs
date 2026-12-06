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

/// A snapshot is stamped when its upload begins and sent over several ticks. Here its put times
/// out and lands later, after the clock moved on. The judge of created-at times must take the
/// time the upload began, not the time it landed (recorded from nightly simulator seed
/// 0x0000126d6dde0888, shortened).
#[test]
fn a_snapshot_that_lands_late_keeps_the_time_its_upload_began() {
    use lsr_core::{SourceError, SourceOp};
    use lsr_sim::generate::EnvFault;
    use lsr_sim::run::Condition;
    let ops = [
        Op::Shrink { pages: 3 },
        Op::Shutdown,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Shrink { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::CommitInTick { pages: 4 },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::HttpFault(HttpFault::TruncateBody(HttpShape::Get)),
        Op::EnvFault(EnvFault::Source(SourceOp::BumpSeq, SourceError::Busy)),
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::ClockJump(11005),
        Op::Tick,
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4064, 20320], 40640, 58143, None, 3001)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x0000126d6dde0888), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A known defect, pinned (`docs/limitations.md`, nightly seed 0x0000126d6ded42c2, shortened):
/// a put of level-0 file 2 times out and the process shuts down; the next start stages other
/// changes under id 2, retention deletes that file, and the first put then lands under the
/// freed name. A restore to transaction 2 returns the old file's database with no error. The
/// fix waits on the owner; until then this test asserts the failure, and fails once it is gone.
#[test]
fn a_late_put_after_retention_brings_back_an_older_file_at_a_reused_id() {
    use lsr_sim::generate::{Hold, MetaOp, WalOp};
    let ops = vec![
        Op::Tick,
        Op::Tick,
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 10,
        },
        Op::Tick,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::Tick,
        commit(),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(7),
        slice_bytes: std::num::NonZeroU64::new(1024),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![2858, 8574, 34296],
                102_888,
                118_275,
                Some(20147),
                2441,
            )
            .expect("a drawn ladder"),
        ),
        permanent: vec![lsr_sim::run::Condition::RequestsFail(83)],
        restore_polls: 1,
        ..Opts::default()
    };
    let failure = run_ops(Seed::new(0x0000_126d_6ded_42c2), &ops, &opts)
        .err()
        .map(|failure| failure.to_string())
        .unwrap_or_default();
    assert!(
        failure.contains("restoring Txid(Txid(0000000000000002)) differs from commit 2"),
        "the defect is gone or changed: update docs/limitations.md and this test: {failure}"
    );
}
