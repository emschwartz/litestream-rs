//! Another writer's put over the engine's file on a clock set back, as the retention judge dates it.

use super::*;
use crate::store::RecorderEvent;

/// The engine ages a file by the time the bucket lists, and another writer's put over it, made
/// on a clock set back, moves that time back. The put does not pass the recorder, so the world
/// must hand it to the judge, or the engine's delete looks too early (`docs/decisions/D751.md`).
#[test]
fn a_delete_aged_by_another_writers_put_is_not_too_early() {
    let opts = Opts {
        remote_s3: true,
        ..Opts::default()
    };
    let mut runner = Runner::configured(Seed::new(1), &opts);
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let go = |runner: &mut Runner, ops: &[Op]| {
        for op in ops {
            runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
        }
    };
    go(
        &mut runner,
        &[
            commit.clone(),
            Op::UntilPublished,
            commit.clone(),
            Op::UntilPublished,
        ],
    );
    let key = lsr_core::FileKey::staged(runner.w.remote_newest().and_then(Txid::new).unwrap());
    go(&mut runner, &[Op::ClockJump(-200_000)]);
    assert!(runner.w.go_same_size().unwrap(), "nothing was put over");
    // The put is 350 s old at the end, past the 300 s window; the engine's own is 150 s old.
    go(
        &mut runner,
        &[
            Op::ClockJump(200_000),
            commit,
            Op::UntilPublished,
            Op::ClockJump(150_000),
            Op::Settle,
        ],
    );
    let deleted =
        runner.w.remote_recorder.events().iter().any(
            |event| matches!(event, RecorderEvent::Delete { keys, .. } if keys.contains(&key)),
        );
    assert!(deleted, "the engine did not delete {key}");
    let windows = windows(&runner.maintenance);
    runner.w.check_deletes(windows).unwrap();
    // Without the note of that put, the same delete is judged too early.
    runner.w.dated_over.clear();
    assert!(matches!(
        runner.w.check_deletes(windows),
        Err(Violation::RetentionTooEager { .. })
    ));
}
