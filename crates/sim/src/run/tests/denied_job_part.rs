//! A part of a maintenance job's upload refused in a tick whose upload step only listed the
//! replica (`docs/decisions/D768.md`), judged in a run with a live engine.
//!
//! A scenario can land a part only between ticks, where the judge charges its refusal to no
//! tick. So the part is landed by hand between the judge's baseline and its judgement, and the
//! judge is told the tick only listed. The rest is the engine's: the job, its upload, the
//! refusal on the wire and the report at the job's next poll.

use lsr_core::{Did, Event, Next, Tick};

use super::*;
use crate::generate::{DenialCode, HttpFault, HttpShape, PartsOp};
use crate::remote::Parts;

fn apply(runner: &mut Runner, op: &Op) {
    runner
        .apply_judged(op)
        .unwrap_or_else(|violation| panic!("{op:?}: {violation}"));
}

/// The parts started and not yet landed.
fn started(runner: &Runner) -> usize {
    let s3 = runner.w.remote_s3.as_ref().expect("the replica on S3");
    s3.landing().expect("sent in parts").started()
}

fn judge_a_listing_tick(runner: &mut Runner) {
    let listed = TickEnd::Done(Tick::Ran {
        event: Event::Uploaded(Did::Listed { newest: None }),
        next: Next::Now,
    });
    runner
        .judge_denials(&listed)
        .unwrap_or_else(|violation| panic!("{violation}"));
}

/// A run whose snapshot job has had one part refused and has not polled it, judged in a listing
/// tick.
fn refused_in_a_listing_tick() -> Runner {
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    let mut runner = Runner::configured(Seed::new(1), &opts);
    // A day after the replica's first file a snapshot is due. From then parts land by hand.
    let day_later = [
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Parts(PartsOp::ByHand),
    ];
    for op in &day_later {
        apply(&mut runner, op);
    }
    // Every part of the jobs before the snapshot lands; the snapshot's first does not.
    for _ in 0..200 {
        apply(&mut runner, &Op::Tick);
        if started(&runner) == 0 {
            continue;
        }
        if runner.w.remote_recorder.snapshot_open() {
            break;
        }
        apply(&mut runner, &Op::Parts(PartsOp::Land(0)));
    }
    assert!(runner.w.remote_recorder.snapshot_open(), "no snapshot job");
    assert_eq!(started(&runner), 1);
    runner.denials_baseline();
    let denied = HttpFault::Denied(HttpShape::UploadPart, DenialCode::KmsDisabled);
    apply(&mut runner, &Op::HttpFault(denied));
    apply(&mut runner, &Op::Parts(PartsOp::Land(0)));
    judge_a_listing_tick(&mut runner);
    let carried = "http_fault.denial_in_flight.past_no_publish";
    assert_eq!(runner.report.reach.get(carried), 1);
    runner
}

/// The engine reports the refusal when it next polls the job, and the history ends well.
#[test]
fn a_job_part_refused_in_a_listing_tick_is_reported_at_the_jobs_next_poll() {
    let mut runner = refused_in_a_listing_tick();
    for _ in 0..10 {
        if runner.denial_in_flight.is_empty() {
            break;
        }
        apply(&mut runner, &Op::Tick);
    }
    assert_eq!(
        runner.report.reach.get("http_fault.denial_reported_later"),
        1
    );
    apply(&mut runner, &Op::Parts(PartsOp::BySeed));
    runner
        .finish()
        .unwrap_or_else(|violation| panic!("{violation}"));
}

/// The twin: the report never comes, and the end of the history fails for the part still owed.
/// The engine gets no further tick and `finish` is not called, since it drains first and a
/// drain aborts the job, which rightly ends what was owed.
#[test]
fn a_job_part_never_reported_fails_the_end_of_the_history() {
    let mut runner = refused_in_a_listing_tick();
    judge_a_listing_tick(&mut runner);
    assert!(matches!(
        runner.denial_unresolved(),
        Err(Violation::DenialMisreported { .. })
    ));
}
