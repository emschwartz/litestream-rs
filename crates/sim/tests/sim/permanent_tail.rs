//! The permanent-fault tail (docs/decisions/D331.md): each condition held through the tail's
//! commits, with the outcome its row of the table requires, and a judge that fails when the
//! engine does not show it.

use lsr_core::{Response, Responses};
use lsr_sim::ladder::Ladder;
use lsr_sim::remote::Parts;
use lsr_sim::run::{Condition, Missed, run_ops};
use lsr_sim::{Op, Opts, RunReport, Seed, Violation};

/// Three levels at 2, 6 and 18 s, a snapshot every 36 s kept 36 s, level 0 kept 5 s and checked
/// every second: retention passes come due inside the history (`ladder::ladder`).
fn ladder() -> Ladder {
    Ladder::new(
        vec![2_000, 6_000, 18_000],
        36_000,
        36_000,
        Some(5_000),
        1_000,
    )
    .unwrap_or_else(|| panic!("the ladder is a schedule Maintenance::new accepts"))
}

/// Thirty bursts of a commit and four ticks.
fn history() -> Vec<Op> {
    (0..30)
        .flat_map(|_| {
            [
                Op::Commit {
                    pages: 1,
                    grow: false,
                },
                Op::Tick,
                Op::Tick,
                Op::Tick,
                Op::Tick,
            ]
        })
        .collect()
}

fn run(conditions: &[Condition], seed: u64, opts: Opts) -> Result<RunReport, Violation> {
    let opts = Opts {
        ladder: Some(ladder()),
        permanent: conditions.to_vec(),
        ..opts
    };
    run_ops(Seed::new(seed), &history(), &opts).map_err(|failure| failure.violation)
}

fn name(condition: Condition) -> &'static str {
    match condition {
        Condition::DeletesDenied => "deletes_denied",
        Condition::RequestsFail(_) => "requests_fail",
        Condition::ReadersHeld => "readers_held",
        Condition::StoreDown => "store_down",
        Condition::UploadsHang => "uploads_hang",
        Condition::CredentialsRevoked => "credentials_revoked",
        Condition::DiskFull => "disk_full",
    }
}

const ALL: [Condition; 7] = [
    Condition::DeletesDenied,
    Condition::RequestsFail(40),
    Condition::ReadersHeld,
    Condition::StoreDown,
    Condition::UploadsHang,
    Condition::CredentialsRevoked,
    Condition::DiskFull,
];

/// Each condition held alone meets its row, and the healthy tail that follows judges the
/// recovery.
#[test]
fn each_condition_meets_its_row() {
    for condition in ALL {
        for seed in 1..=3 {
            let report = run(&[condition], seed, Opts::default())
                .unwrap_or_else(|violation| panic!("{condition:?} seed {seed}: {violation}"));
            let judged = format!("permanent.{}.judged", name(condition));
            assert_eq!(report.reach.get(&judged), 1, "{condition:?} {seed}");
            assert_eq!(report.reach.get("permanent.runs"), 1);
        }
    }
}

/// Without conditions there is no phase.
#[test]
fn no_conditions_no_phase() {
    let report = run(&[], 1, Opts::default()).unwrap_or_else(|v| panic!("{v}"));
    assert_eq!(report.reach.get("permanent.runs"), 0);
}

/// A refused delete is reported by the maintenance task as denied for permission, and nothing
/// else degrades: over a history that lives retention some seeds refuse a delete in the phase.
#[test]
fn refused_deletes_are_reported_and_replication_goes_on() {
    let (mut refused, mut reported) = (0, 0);
    for seed in 1..=6 {
        let report = run(&[Condition::DeletesDenied], seed, Opts::default())
            .unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        refused += report.reach.get("permanent.deletes_denied.refused");
        reported += report.reach.get("permanent.deletes_denied.reported");
    }
    assert!(refused > 0, "no delete came due in the phase");
    assert_eq!(refused, reported);
}

/// The judge fails: an engine told to stop on a permission refusal stops at the first refused
/// delete, where the row says it goes on.
#[test]
fn a_stop_on_a_refused_delete_fails_the_tail() {
    let opts = Opts {
        responses: Responses {
            permission_denied: Response::Stop,
            ..Responses::GO_LIKE
        },
        ..Opts::default()
    };
    let failed =
        (1..=6).find_map(|seed| run(&[Condition::DeletesDenied], seed, opts.clone()).err());
    assert!(
        matches!(
            failed,
            Some(Violation::PermanentTail {
                missed: Missed::Stopped(_)
            })
        ),
        "{failed:?}"
    );
}

/// An outage longer than the fail-stop bound trips the engine, and the trip clears in the same
/// process once the store is back: no restart is there to forget it.
#[test]
fn a_trip_from_a_long_outage_clears_in_the_same_process() {
    for condition in [Condition::StoreDown, Condition::UploadsHang] {
        let report = run(&[condition], 1, Opts::default()).unwrap_or_else(|v| panic!("{v}"));
        assert_eq!(report.reach.get("permanent.tripped"), 1, "{condition:?}");
        assert_eq!(
            report.reach.get("permanent.tripped.cleared"),
            1,
            "{condition:?}"
        );
    }
}

/// A store that stays down for the whole phase is reported as a stall: some task says the
/// store is transiently failing once eight failures in a row have passed.
#[test]
fn a_store_that_stays_down_is_reported_stalled() {
    let report = run(&[Condition::StoreDown], 1, Opts::default()).unwrap_or_else(|v| panic!("{v}"));
    assert!(
        report.reach.get("degraded.Stalled") > 0,
        "{:?}",
        report.reach
    );
}
/// A rate of failing requests is judged in the engine's attempts: a commit reaches the replica
/// within the attempts budget, and the judge saw an attempt with every request answered publish
/// (docs/decisions/D345.md). Each seed draws the faults again, so none may fail.
#[test]
fn a_commit_under_failing_requests_publishes_on_a_clean_attempt() {
    let mut published = 0;
    for seed in 1..=8 {
        let report = run(
            &[Condition::RequestsFail(100), Condition::ReadersHeld],
            seed,
            Opts::default(),
        )
        .unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        published += report.reach.get("liveness.clean_attempt_published");
    }
    assert!(
        published > 0,
        "no attempt with every request answered was judged"
    );
}

/// The same with the replica on the S3 store sending in parts: an attempt that lists and begins
/// its put leaves the upload open past the tick for its parts' answers, and is judged where the
/// put ends, not taken for one that ended on its listing (docs/decisions/D361.md). The judge must
/// have seen a clean attempt left sending and one publish.
#[test]
fn a_clean_attempt_whose_put_waits_for_its_parts_is_judged_where_the_put_ends() {
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(64, 1),
        ..Opts::default()
    };
    let (mut sending, mut published) = (0, 0);
    for seed in 1..=2 {
        let report = run(
            &[Condition::RequestsFail(100), Condition::ReadersHeld],
            seed,
            opts.clone(),
        )
        .unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        sending += report.reach.get("liveness.clean_attempt_sending");
        published += report.reach.get("liveness.clean_attempt_published");
    }
    assert!(sending > 0, "no clean attempt was left sending");
    assert!(published > 0, "no clean attempt was judged to publish");
}

/// Nightly simulator seed 0x436ad7c3368701eb (the per-push job), shortened: uploads hang for the
/// whole phase, and the upload task fails only five times in it, since the WAL step and
/// maintenance (due at every commit on this schedule) take the other turns
/// (`docs/decisions/D217.md`). Five failures make no stall (`lsr_core::STALLED_AFTER`), so no
/// report is owed. The judge once demanded the stall whatever the count and failed the run with
/// `NotReported(UploadsHang)`.
#[test]
fn a_hang_that_failed_too_few_uploads_for_a_stall_owes_no_report() {
    use std::io::ErrorKind;
    use std::num::{NonZeroU32, NonZeroU64};
    use std::time::Duration;

    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::{AfterRestart, FaultShape, Target};
    let read = |ahead, shape| Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Read,
        ahead,
        shape,
    };
    let reset = || {
        FaultShape::Error(StoreError::Transient {
            op: StoreOp::Read,
            kind: ErrorKind::ConnectionReset,
        })
    };
    let ops = [
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        read(
            1,
            FaultShape::Error(StoreError::Throttled {
                op: StoreOp::Read,
                retry_after: Some(Duration::from_millis(2000)),
            }),
        ),
        read(2, reset()),
        read(0, reset()),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Redo,
        truncate_pages: NonZeroU32::new(4),
        slice_bytes: NonZeroU64::new(256),
        ladder: Ladder::new(vec![3121, 12484, 62420], 187_260, 188_268, None, 1186),
        permanent: vec![Condition::UploadsHang],
        restore_polls: 2,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x436a_d7c3_3687_01eb), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(
        report.reach.get("permanent.uploads_hang.too_few_failures"),
        1
    );
}

/// A store without conditional writes under a rate of failing requests (shrunk from fresh seed
/// 0x4b022896ee6a1370): the permanent tail's process makes its first create-only put in an
/// attempt in which no fault fires, and the store refuses it, as such a store refuses each
/// process's first. The engine reports the cause and puts again as a replace on the next tick
/// (UP-18, docs/decisions/D394.md). The judge of clean attempts took the refusal for an attempt
/// that published nothing (docs/decisions/D450.md). The seed and the staging fault's offset were
/// chosen again when the local course stopped listing a second staging level (D604), which moved
/// the fault stream.
#[test]
fn a_first_create_only_refusal_in_a_clean_attempt_is_no_livelock() {
    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::generate::{Hold, MetaOp};
    use lsr_sim::{FaultShape, Target};
    use std::io::ErrorKind;
    let ops = [
        Op::CommitInTick { pages: 2 },
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 186,
        },
        Op::Hold {
            hold: Hold::StoreDownAll,
            ticks: 126,
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 170,
        },
        Op::Hold {
            hold: Hold::SlowStaging(875),
            ticks: 8,
        },
        Op::Hold {
            hold: Hold::SlowStaging(875),
            ticks: 9,
        },
        Op::Hold {
            hold: Hold::Hang(StoreOp::Delete),
            ticks: 20,
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 92,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 29,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::List,
            ahead: 1,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::Other,
            }),
        },
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        overlap: true,
        staging_fs: true,
        kill_after_fault: true,
        no_create_only: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        slice_bytes: std::num::NonZeroU64::new(1024),
        remote_parts: Parts::new(256, 3),
        ladder: Some(
            Ladder::new(vec![2111, 8444, 25332], 101328, 162896, None, 3344)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::RequestsFail(84)],
        restore_polls: 1,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4b02_2896_ee6a_1024), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(
        report
            .reach
            .get("liveness.clean_attempt_create_only_refused"),
        1
    );
}
