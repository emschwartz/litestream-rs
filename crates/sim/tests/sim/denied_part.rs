//! A part of a multipart upload refused while the engine's tick moves on: the refusal is the
//! engine's to report when it next polls the upload, or is overtaken by a stop it reports
//! instead (`docs/decisions/D340.md`).

use lsr_sim::generate::{AppAt, AppOp, DenialCode, HttpFault, HttpShape, Op};
use lsr_sim::remote::Parts;
use lsr_sim::run::run_ops;
use lsr_sim::{ClockLaw, Opts, Seed};

/// The same refusal with no other writer: the engine polls the upload on a later tick and reports
/// the refusal, and publishes no file over the refused part (`docs/decisions/D340.md`).
#[test]
fn a_part_refused_in_flight_is_reported_at_the_next_poll_never_published_over() {
    let ops = [
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// The part's request is refused inside a tick that ends with the upload still sending; another
/// writer then stops the engine before it polls that upload again. The stop is the report. The
/// upload is the snapshot due a day on, which the sixth tick begins, after the compactions.
#[test]
fn a_part_refused_in_flight_is_overtaken_by_a_stop_not_misreported() {
    let ops = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::SecondWriter { ticks: 2 },
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    // Which tick the part meets the fault in is the seed's draw: several seeds, none may fail and
    // some must have the stop overtake the refusal.
    let mut failed = Vec::new();
    let mut overtaken = 0;
    for n in 1..=64 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => overtaken += report.reach.get("http_fault.denial_overtaken"),
            Err(failure) => failed.push(format!("seed {n}: {failure}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    assert!(overtaken > 0, "no stop overtook a refused part");
}

/// The snapshot due a day on is being sent when a commit publishes a level-0 file in a tick that
/// refuses one of the snapshot's parts. The snapshot's upload goes on past that publish, so the
/// refusal is still owed, and the engine reports it when maintenance next polls the job
/// (`docs/decisions/D752.md`).
#[test]
fn a_refused_snapshot_part_is_owed_past_a_level_zero_publish() {
    let ops = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    let mut failed = Vec::new();
    let mut carried_seeds = 0;
    for n in 1..=64 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => {
                let reach = |key| report.reach.get(key);
                if reach("http_fault.denial_in_flight.past_publish") == 0 {
                    continue;
                }
                carried_seeds += 1;
                if reach("http_fault.denial_reported_later") == 0 {
                    failed.push(format!("seed {n}: the snapshot's refusal went unreported"));
                }
            }
            Err(failure) => failed.push(format!("seed {n}: {failure}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    assert!(
        carried_seeds > 0,
        "no seed published a level-0 file past a refused snapshot part"
    );
}

/// A part of a level-0 upload is refused in a tick whose step was another task's: on a store
/// without conditional writes, maintenance's snapshot met the refusal of its create-only commit
/// and degraded, and the upload in flight was not polled. The refusal is owed at the upload's
/// next poll, where the engine reports it, not in that tick (`docs/decisions/D457.md`).
#[test]
fn a_part_refused_in_another_tasks_step_is_reported_at_the_next_poll() {
    let ops = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::CommitInTick { pages: 1 },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::AllAccessDisabled,
        )),
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        remote_parts: Parts::new(64, 3),
        clock_law: ClockLaw::EachRead,
        ..Opts::default()
    };
    let mut failed = Vec::new();
    let mut carried_seeds = 0;
    for n in 1..=64 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => {
                let reach = |key| report.reach.get(key);
                if reach("http_fault.denial_in_flight.other_step") == 0 {
                    continue;
                }
                carried_seeds += 1;
                // The upload's next poll was judged by the rule for a carried refusal
                // (`docs/decisions/D457.md`): random seeds do not reach it, so this scenario is
                // its coverage, and every seed that carries must reach it.
                if reach("http_fault.denial_carried.judged") == 0 {
                    failed.push(format!(
                        "seed {n}: the carried refusal's poll was not judged"
                    ));
                }
                // The carried refusal ends in the engine's report of it or in a stop, never in
                // a restart or a history that ends with it still owed.
                let ended = reach("http_fault.denial_reported_later")
                    + reach("http_fault.denial_overtaken");
                if ended == 0 || reach("http_fault.denial_lost_at_restart") > 0 {
                    failed.push(format!("seed {n}: a carried refusal ended unreported"));
                }
            }
            Err(failure) => failed.push(format!("seed {n}: {failure}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    // Which tick the part meets the fault in is the seed's draw: some must carry the refusal
    // out of another task's step.
    assert!(
        carried_seeds > 0,
        "no seed refused a part in another task's step"
    );
}

/// The same refusal carried out of another task's step, then a clean restart: the drain polls the
/// upload, so the refusal is reported before the process ends, and no file is published over the
/// refused part on the way (`docs/decisions/D457.md`).
#[test]
fn a_part_refused_in_another_tasks_step_is_reported_before_a_clean_restart() {
    let ops = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::CommitInTick { pages: 1 },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::AllAccessDisabled,
        )),
        Op::Tick,
        Op::Shutdown,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        remote_parts: Parts::new(64, 3),
        clock_law: ClockLaw::EachRead,
        ..Opts::default()
    };
    let mut failed = Vec::new();
    let mut carried_seeds = 0;
    for n in 1..=64 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => {
                let reach = |key| report.reach.get(key);
                if reach("http_fault.denial_in_flight.other_step") == 0 {
                    continue;
                }
                carried_seeds += 1;
                if reach("http_fault.denial_carried.judged") == 0 {
                    failed.push(format!(
                        "seed {n}: the carried refusal's poll was not judged"
                    ));
                }
                if reach("http_fault.denial_reported_later") == 0
                    || reach("http_fault.denial_lost_at_restart") > 0
                {
                    failed.push(format!("seed {n}: the restart came before the report"));
                }
            }
            Err(failure) => failed.push(format!("seed {n}: {failure}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    assert!(
        carried_seeds > 0,
        "no seed refused a part in another task's step"
    );
}

/// A part of maintenance's snapshot (level 9) is refused while the level-0 upload also sends,
/// in a tick that ends with the upload still sending. The drain at the end of the history ends
/// the snapshot job without polling it (a drain runs no maintenance and aborts a job part-way),
/// then publishes the level-0 file. The refusal belonged to the snapshot's file: that publish is
/// no publish over it, and the drain's abort of the job ends what was owed (#691).
#[test]
fn a_refused_snapshot_part_is_not_judged_against_a_level_zero_publish() {
    let ops = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::CommitInTick { pages: 1 },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::AllAccessDisabled,
        )),
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(64, 3),
        clock_law: ClockLaw::EachRead,
        ..Opts::default()
    };
    let mut failed = Vec::new();
    let mut cancelled_seeds = 0;
    for n in 1..=64 {
        match run_ops(Seed::new(n), &ops, &opts) {
            Ok(report) => {
                if report.reach.get("http_fault.denial_carried.job_ended") > 0 {
                    cancelled_seeds += 1;
                }
            }
            Err(failure) => failed.push(format!("seed {n}: {failure}")),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
    // Which tick the snapshot's part meets the fault in is the seed's draw: some must carry it
    // to the drain that cancels the job.
    assert!(
        cancelled_seeds > 0,
        "no seed carried a snapshot's refused part to the drain"
    );
}
