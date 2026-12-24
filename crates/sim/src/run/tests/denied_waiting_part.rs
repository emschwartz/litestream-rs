//! A part of a level-0 upload refused after the tick's last poll of that upload, in a tick that
//! then ends idle.
//!
//! The upload step asks the upload about its parts, is told one is still on its way, and gives the
//! tick to the other work. The part is answered after that: in a run, when a maintenance job
//! asks about its own parts, since the store's lanes are shared. With no other work left the tick
//! ends `Idle`, and the engine has not seen the refusal.
//!
//! A scenario can land a part only between ticks, where the judge charges its refusal to no tick.
//! So the engine runs a tick that asks and ends idle, the part is then landed by hand between
//! the judge's baseline and its judgement, and the judge is told such a tick again.

use lsr_core::{Event, FileKey, Next, Tick};
use lsr_store_s3::Shape;

use super::denied_job_part::{apply, started};
use super::*;
use crate::generate::{DenialCode, HttpFault, HttpShape, PartsOp};
use crate::remote::Parts;

/// Whether the newest multipart upload the replica was asked to create is a level-0 file's.
fn newest_upload_is_level_zero(runner: &Runner) -> bool {
    let wire = runner.w.remote_raw.wire().expect("the replica on S3");
    wire.requests_from(0)
        .iter()
        .rfind(|request| request.shape == Some(Shape::CreateMultipart))
        .is_some_and(|request| request.path.contains("/0000/"))
}

/// Whether the last tick ended with nothing done.
fn last_tick_was_idle(runner: &Runner) -> bool {
    runner
        .report
        .trace
        .iter()
        .rfind(|line| line.contains("tick: "))
        .is_some_and(|line| line.contains("event: Idle"))
}

/// A run whose engine asked a level-0 upload about its one part, was told to wait, and ended the
/// tick idle.
fn waiting_on_a_level_zero_part() -> Runner {
    let opts = Opts {
        remote_s3: true,
        // Small enough that every file goes in parts, and one part at a time.
        remote_parts: Parts::new(64, 1),
        trace: true,
        ..Opts::default()
    };
    let mut runner = Runner::configured(Seed::new(1), &opts);
    let commit = Op::Commit {
        pages: 3,
        grow: true,
    };
    // The first file goes to level 9; the next is a level-0 one. From then parts land by hand.
    for op in [&Op::Shutdown, &commit, &Op::Shutdown] {
        apply(&mut runner, op);
    }
    apply(&mut runner, &Op::Parts(PartsOp::ByHand));
    apply(&mut runner, &commit);
    let mut waits = false;
    for _ in 0..400 {
        apply(&mut runner, &Op::Tick);
        let level_zero = started(&runner) == 1 && newest_upload_is_level_zero(&runner);
        waits = level_zero && last_tick_was_idle(&runner);
        if waits {
            break;
        }
        // Every part of another upload lands.
        if !level_zero && started(&runner) > 0 {
            apply(&mut runner, &Op::Parts(PartsOp::Land(0)));
        }
    }
    assert!(
        waits,
        "no idle tick with a level-0 part on its way: {:#?}",
        runner.report.trace
    );
    runner
}

/// The part on its way is refused, in a tick the judge has begun to count.
fn refuse_the_part(runner: &mut Runner) {
    runner.denials_baseline();
    let denied = HttpFault::Denied(HttpShape::UploadPart, DenialCode::NoSuchBucket);
    apply(runner, &Op::HttpFault(denied));
    apply(runner, &Op::Parts(PartsOp::Land(0)));
    let wire = runner.w.remote_raw.wire().expect("the replica on S3");
    assert!(
        wire.fired_paths()
            .last()
            .is_some_and(|path| path.contains("/0000/")),
        "the refused part was not the level-0 file's"
    );
}

fn judge_an_idle_tick(runner: &mut Runner) -> Result<(), Violation> {
    runner.judge_denials(&TickEnd::Done(Tick::Ran {
        event: Event::Idle,
        next: Next::Now,
    }))
}

/// The engine asks a level-0 upload about its part, is told to wait, and ends the tick idle. The
/// part is refused after that. The tick owes no report; the upload's next poll gives it.
#[test]
fn a_part_refused_after_its_last_poll_of_an_idle_tick_is_reported_at_the_next() {
    let mut runner = waiting_on_a_level_zero_part();
    refuse_the_part(&mut runner);
    judge_an_idle_tick(&mut runner).unwrap_or_else(|violation| panic!("{violation}"));

    apply(&mut runner, &Op::Tick);
    assert_eq!(
        runner.report.reach.get("http_fault.denial_reported_later"),
        1,
        "{:#?}",
        runner.report.trace
    );
    apply(&mut runner, &Op::Parts(PartsOp::BySeed));
    runner
        .finish()
        .unwrap_or_else(|violation| panic!("{violation}"));
}

/// The twin: the engine asked that upload again after the refusal, so it was told of it, and
/// ended the tick idle all the same. The tick owes the report (`docs/decisions/D780.md`).
#[test]
fn an_idle_tick_that_polled_the_refused_part_owes_the_report() {
    let mut runner = waiting_on_a_level_zero_part();
    refuse_the_part(&mut runner);
    let sending = (runner.actor.replicated())
        .and_then(lsr_ltx::Txid::next)
        .map(FileKey::staged)
        .expect("a level-0 file after the replica's newest");
    let s3 = runner.w.remote_s3.as_ref().expect("the replica on S3");
    s3.landing().expect("sent in parts").note_asked(&sending);
    assert!(matches!(
        judge_an_idle_tick(&mut runner),
        Err(Violation::DenialMisreported { .. })
    ));
}

/// A run whose live engine has just landed its own refused part by asking about it. The judge
/// read that tick and passed it.
fn refused_at_its_own_question() -> Runner {
    let mut runner = waiting_on_a_level_zero_part();
    let denied = HttpFault::Denied(HttpShape::UploadPart, DenialCode::NoSuchBucket);
    apply(&mut runner, &Op::HttpFault(denied));
    apply(&mut runner, &Op::Parts(PartsOp::BySeed));
    // A question may land nothing, never twice running.
    for _ in 0..10 {
        apply(&mut runner, &Op::Tick);
        if runner
            .w
            .remote_raw
            .wire()
            .is_some_and(|wire| !wire.fired().is_empty())
        {
            break;
        }
    }
    runner
}

/// The judge counts the engine's own question as telling it of the refusal, so a tick that ends
/// idle after it fails. An engine that drops the answer fails here by the judge's word alone: this
/// test asks nothing else about the report.
#[test]
fn a_tick_that_met_a_refusal_at_its_own_question_is_judged_as_told() {
    let runner = refused_at_its_own_question();
    let wire = runner.w.remote_raw.wire().expect("the replica on S3");
    let paths = wire.fired_paths();
    assert_eq!(paths.len(), 1, "{paths:?}");
    let s3 = runner.w.remote_s3.as_ref().expect("the replica on S3");
    assert!(
        s3.landing()
            .expect("sent in parts")
            .asked_since(&paths[0], 0),
        "the engine's question was not recorded"
    );
}

/// The engine reports the refusal in the tick that asked, and the history ends well.
#[test]
fn a_refusal_met_at_a_poll_is_reported_in_that_tick() {
    let mut runner = refused_at_its_own_question();
    assert_eq!(
        runner.report.reach.get("http_fault.denial_reported"),
        1,
        "{:#?}",
        runner.report.trace
    );
    runner
        .finish()
        .unwrap_or_else(|violation| panic!("{violation}"));
}
