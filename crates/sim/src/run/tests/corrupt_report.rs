//! What a `RemoteCorrupt` report must be about.

use lsr_core::{FileKey, StoreOp};

use super::*;
use crate::generate::Target;

fn commit_op() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn apply_all(runner: &mut Runner, ops: &[Op]) {
    for op in ops {
        runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// A replica whose second upload the store damaged as it published it, with a sound file after it:
/// the runner, the damaged key and the sound one.
fn one_damaged_below_the_tip() -> (Runner, FileKey, FileKey) {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    apply_all(
        &mut runner,
        &[
            commit_op(),
            Op::UntilPublished,
            Op::StoreFault {
                target: Target::Remote,
                op: StoreOp::Upload,
                ahead: 0,
                shape: crate::FaultShape::CorruptPublish,
            },
            commit_op(),
            Op::UntilPublished,
            commit_op(),
            Op::UntilPublished,
        ],
    );
    let dealt = runner.w.remote_faults.dealt();
    let [damaged] = dealt.as_slice() else {
        panic!("one object is damaged: {dealt:?}")
    };
    let sound = runner.w.remote_level_zero().unwrap().last().unwrap().key;
    assert_ne!(sound, *damaged);
    (runner, *damaged, sound)
}

/// Maintenance that names the damaged object tells the truth; one that names a sound file, while
/// the damaged one stands beside it, does not.
#[test]
fn a_refused_merge_input_must_be_the_damaged_object() {
    let (mut runner, damaged, sound) = one_damaged_below_the_tip();
    assert!(runner.stop_expected(StopCause::RemoteCorrupt));
    runner.job_reads.insert(damaged);
    runner.note_job_damage();
    runner.corrupt_input = Some(damaged);
    runner.judge_corrupt_report(Task::Maintenance).unwrap();
    runner.corrupt_input = Some(sound);
    runner.judge_corrupt_report(Task::Maintenance).unwrap_err();
}

/// The sync and upload tasks report the replica's newest file. It is sound here, and the damage
/// below it explains nothing until a read of the newest file lies too.
#[test]
fn a_corrupt_tip_must_be_the_damaged_object() {
    let (mut runner, _, _) = one_damaged_below_the_tip();
    for task in [Task::Sync, Task::Upload] {
        runner.judge_corrupt_report(task).unwrap_err();
    }
}

/// A read of the newest file that returned a flipped byte explains the report, with every object
/// on the replica sound.
#[test]
fn a_corrupt_tip_is_explained_by_a_read_of_it_that_lied() {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    apply_all(&mut runner, &[commit_op(), Op::UntilPublished]);
    runner.judge_corrupt_report(Task::Sync).unwrap_err();
    apply_all(
        &mut runner,
        &[
            Op::StoreFault {
                target: Target::Remote,
                op: StoreOp::Read,
                ahead: 0,
                shape: crate::FaultShape::FlipByteOnRead { at: 8 },
            },
            Op::Restart,
            Op::Tick,
        ],
    );
    runner.tick_flips = 0;
    assert!(runner.w.remote_faults.dealt().is_empty());
    assert!(
        !runner.w.remote_faults.flipped().is_empty(),
        "the read lied"
    );
    runner.judge_corrupt_report(Task::Sync).unwrap();
    // A lie told before this tick explains nothing in it.
    runner.tick_flips = runner.w.remote_faults.flipped().len();
    runner.judge_corrupt_report(Task::Sync).unwrap_err();
}

/// The tasks that read nothing from the replica have nothing to call corrupt.
#[test]
fn a_task_that_reads_no_replica_file_is_never_excused() {
    let (mut runner, _, _) = one_damaged_below_the_tip();
    for task in [Task::Checkpoint, Task::Prune] {
        runner.judge_corrupt_report(task).unwrap_err();
    }
}

/// The runner asks this of every report the engine makes, not only of those that stop it.
#[test]
fn a_report_the_engine_makes_is_held_to_its_object() {
    let report = Event::Degraded {
        task: Task::Upload,
        cause: DegradedCause::RemoteCorrupt,
        since: Timestamp::from_unix_millis(0),
        until: Timestamp::from_unix_millis(1),
    };
    let (mut runner, _, _) = one_damaged_below_the_tip();
    let now = runner.now();
    let judged = runner.ran(&report, Next::Now, now);
    assert!(
        matches!(judged, Err(Violation::UnexpectedDegraded { .. })),
        "{:?}",
        judged.err()
    );
    assert_eq!(runner.report.reach.get("corrupt_report.Upload.judged"), 1);
}

/// A sliced merge names an input corrupt some ticks after the read that lied: the lie is kept for
/// the job, and forgotten when the job ends.
#[test]
fn a_lie_told_to_a_job_explains_its_report_until_the_job_ends() {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    apply_all(&mut runner, &[commit_op(), Op::UntilPublished]);
    let tip = runner.w.remote_level_zero().unwrap().last().unwrap().key;
    runner.job_damage.insert(tip);
    runner.note_job_damage();
    runner.corrupt_input = Some(tip);
    let report = Event::Degraded {
        task: Task::Maintenance,
        cause: DegradedCause::RemoteCorrupt,
        since: Timestamp::from_unix_millis(0),
        until: Timestamp::from_unix_millis(1),
    };
    let now = runner.now();
    runner.judge_corrupt_report(Task::Maintenance).unwrap();
    drop(runner.ran(&report, Next::Now, now));
    runner.judge_corrupt_report(Task::Maintenance).unwrap_err();
}
