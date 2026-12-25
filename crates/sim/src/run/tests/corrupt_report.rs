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
    assert!(runner.cause_expected(DegradedCause::RemoteCorrupt));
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

/// A bucket rollback took the engine's file, the other writer put one of a smaller database under
/// its id, and the engine's next still stands on the one that went: no database was ever
/// in that chain, and a merge that refuses it tells the truth (docs/decisions/D730.md). The same
/// report is the engine's fault when any part of that is missing.
#[test]
fn a_chain_another_writer_filled_after_a_rollback_is_refused_truthfully() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Case {
        Filled,
        NoRollback,
        TheEnginesOwnAgain,
        AsLarge,
        TheEngineLeftPagesOut,
    }
    let judged = |case: Case| {
        let mut runner = Runner::configured(Seed::new(1), &Opts::default());
        let commit = |pages, grow| Op::Commit { pages, grow };
        let last = if case == Case::TheEngineLeftPagesOut {
            Op::Vacuum { page_size: None }
        } else {
            commit(1, false)
        };
        for op in [commit(1, false), commit(8, true), commit(1, false), last] {
            apply_all(&mut runner, &[op, Op::UntilPublished]);
        }
        let key = |id| crate::testkit::fkey(0, id, id);
        let mut tip = runner.w.remote_newest().unwrap();
        if case == Case::TheEngineLeftPagesOut {
            // The checkpoint after the vacuum left a file of its own.
            runner.w.remote_roll_back(true).unwrap();
            tip -= 1;
        }
        let (grown, third, fourth) = (key(tip - 3), key(tip - 1), key(tip));
        let read =
            |runner: &Runner, key| crate::world::read_all(&runner.w.remote_raw, key).unwrap();
        let (own_third, own_fourth) = (read(&runner, &third), read(&runner, &fourth));
        let size = crate::world::decoded(&own_fourth).unwrap().fields.commit;
        if case != Case::NoRollback {
            for id in [tip, tip - 1] {
                let took = runner.w.remote_roll_back(true).unwrap();
                assert_eq!(took.map(Txid::get), Some(id), "{case:?}");
            }
        }
        if case == Case::TheEnginesOwnAgain {
            crate::testkit::put(&runner.w.remote_raw, 0, tip - 1, tip - 1, &own_third);
        } else {
            let commit = if case == Case::AsLarge { size } else { 1 };
            let bytes = crate::testkit::ltx(tip - 1, tip - 1, commit, 7, None);
            let now = runner.now();
            runner.w.go_commit(third, bytes, now).unwrap();
        }
        let fourth_bytes = if case == Case::TheEngineLeftPagesOut {
            crate::testkit::ltx(tip, tip, size, 7, None)
        } else {
            own_fourth
        };
        crate::testkit::put(&runner.w.remote_raw, 0, tip, tip, &fourth_bytes);
        runner.corrupt_input = Some(grown);
        // A file the job read that is no input of the merge says nothing.
        let stray = key(tip + 5);
        runner
            .w
            .go_commit(
                stray,
                crate::testkit::ltx(tip + 5, tip + 5, 1, 7, None),
                runner.now(),
            )
            .unwrap();
        runner.corrupt_reads = (tip - 3..=tip).map(key).chain([stray]).collect();
        let below = runner.judge_corrupt_report(Task::Maintenance).is_ok();
        // A merge that begins with the other writer's file names that one.
        runner.corrupt_input = Some(third);
        runner.corrupt_reads = [third, fourth].into_iter().collect();
        (
            below,
            runner.judge_corrupt_report(Task::Maintenance).is_ok(),
        )
    };
    for (case, explained) in [
        (Case::Filled, true),
        (Case::NoRollback, false),
        (Case::TheEnginesOwnAgain, false),
        (Case::AsLarge, false),
        (Case::TheEngineLeftPagesOut, false),
    ] {
        assert_eq!(judged(case), (explained, explained), "{case:?}");
    }
}
