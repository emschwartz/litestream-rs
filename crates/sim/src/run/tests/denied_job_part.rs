//! A part of a maintenance job's upload refused in a tick whose upload step only listed the
//! replica (`docs/decisions/D768.md`), judged in a run with a live engine.
//!
//! A scenario can land a part only between ticks, where the judge charges its refusal to no
//! tick. So the part is landed by hand between the judge's baseline and its judgement, and the
//! judge is told the tick only listed. The rest is the engine's: the job, its upload, the
//! refusal on the wire and the report at the job's next poll.

use lsr_core::{Did, Event, Next, Tick};
use lsr_store_s3::Shape;

use super::*;
use crate::generate::{DenialCode, HttpFault, HttpShape, PartsOp};
use crate::remote::Parts;

pub(super) fn apply(runner: &mut Runner, op: &Op) {
    runner
        .apply_judged(op)
        .unwrap_or_else(|violation| panic!("{op:?}: {violation}"));
}

/// The parts started and not yet landed.
pub(super) fn started(runner: &Runner) -> usize {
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

/// Whether the newest multipart upload the replica was asked to create is a level-1 merge's.
fn newest_upload_is_level_one(runner: &Runner) -> bool {
    let wire = runner.w.remote_raw.wire().expect("the replica on S3");
    wire.requests_from(0)
        .iter()
        .rfind(|request| request.shape == Some(Shape::CreateMultipart))
        .is_some_and(|request| request.path.contains("/0001/"))
}

/// Whether a level-1 merge waits on the one part it has started.
fn a_merge_waits_on_its_part(runner: &Runner) -> bool {
    started(runner) == 1 && newest_upload_is_level_one(runner)
}

/// A run whose level-1 merge has had one part refused and has not polled it, judged in a listing
/// tick.
fn refused_in_a_listing_tick() -> Runner {
    let opts = Opts {
        remote_s3: true,
        // Small enough that every file goes in parts, and one part at a time.
        remote_parts: Parts::new(64, 1),
        ..Opts::default()
    };
    let mut runner = Runner::configured(Seed::new(1), &opts);
    // A level-0 file, and a day for its merge to be due. From then parts land by hand.
    let day_later = [
        Op::Shutdown,
        Op::Commit {
            pages: 3,
            grow: true,
        },
        Op::Shutdown,
        Op::ClockJump(86_400_000),
        Op::Parts(PartsOp::ByHand),
    ];
    for op in &day_later {
        apply(&mut runner, op);
    }
    // Every part of another upload lands; the merge's first does not.
    for _ in 0..400 {
        apply(&mut runner, &Op::Tick);
        if a_merge_waits_on_its_part(&runner) {
            break;
        }
        if started(&runner) > 0 {
            apply(&mut runner, &Op::Parts(PartsOp::Land(0)));
        }
    }
    assert!(a_merge_waits_on_its_part(&runner), "no merge sent in parts");
    runner.denials_baseline();
    let denied = HttpFault::Denied(HttpShape::UploadPart, DenialCode::KmsDisabled);
    apply(&mut runner, &Op::HttpFault(denied));
    apply(&mut runner, &Op::Parts(PartsOp::Land(0)));
    let wire = runner.w.remote_raw.wire().expect("the replica on S3");
    assert!(
        wire.fired_paths()
            .last()
            .is_some_and(|path| path.contains("/0001/")),
        "the refused part was not the merge's"
    );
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
