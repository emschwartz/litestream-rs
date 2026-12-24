//! The excuse for a local course's file put over a replica object that reads showed torn, after
//! an outside deletion set staging behind the replica (docs/decisions/D604.md): it rests on the
//! simulator's record and covers that history only.

use lsr_core::{FileKey, ObjectStore, ReadLen, StoreOp, Upload, WriteMode};

use super::*;

/// A runner whose replica holds one replicated commit, with the newest level-0 key.
fn replicated() -> (Runner, FileKey) {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    // Two files, so the newest has an id below it (level-0 ids start at 1, as Go numbers them).
    for op in [commit.clone(), Op::Settle, commit, Op::Settle] {
        runner.apply(&op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    let key = runner
        .w
        .remote_level_zero()
        .unwrap()
        .iter()
        .map(|info| info.key)
        .max_by_key(|key| key.range().max())
        .expect("a level-0 file on the replica");
    (runner, key)
}

/// Reads `key` once through the engine's view of the replica, with a flipped byte when `lie`.
fn read(runner: &Runner, key: &FileKey, lie: bool) {
    if lie {
        runner.w.remote_faults.held(
            StoreOp::Read,
            0,
            crate::store::FaultShape::FlipByteOnRead { at: 8 },
        );
    }
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    drop(lsr_core::conformance::block_on(
        runner.w.remote.read(key, 0, all),
    ));
}

/// Two reads of `key` in a row that lie, as D604's tail judge needs before it calls the object
/// torn.
fn torn_twice(runner: &Runner, key: &FileKey) {
    read(runner, key, true);
    read(runner, key, true);
}

/// The engine begins an upload of `key` that fails as it begins.
fn failed_begin(runner: &Runner, key: &FileKey) {
    let err = crate::store::timed_out(StoreOp::Upload);
    runner
        .w
        .remote_faults
        .held(StoreOp::Upload, 0, crate::store::FaultShape::Error(err));
    let at = lsr_ltx::Timestamp::from_unix_millis(1);
    let begun =
        lsr_core::conformance::block_on(runner.w.remote.begin_upload(key, at, WriteMode::Replace));
    assert!(begun.is_err(), "the begin failed");
}

/// Writes `bytes` under `key` through `store`, whatever the commit answers.
fn write<S: ObjectStore>(store: &S, key: &FileKey, bytes: &[u8], mode: lsr_core::WriteMode) {
    lsr_core::conformance::block_on(async {
        let at = lsr_ltx::Timestamp::from_unix_millis(1);
        let mut up = store.begin_upload(key, at, mode).await.unwrap();
        up.write(bytes).await.unwrap();
        drop(up.commit().await);
    });
}

/// A course stages `bytes` under `key`.
fn stage(runner: &Runner, key: &FileKey, bytes: &[u8]) {
    write(&runner.w.staging, key, bytes, lsr_core::WriteMode::Replace);
}

/// The engine puts `bytes` over `key` as a replace.
fn replace(runner: &Runner, key: &FileKey, bytes: &[u8]) {
    write(&runner.w.remote, key, bytes, lsr_core::WriteMode::Replace);
}

/// (judged, excused, whether the key joined the excused keys).
fn judged(runner: &mut Runner, key: &FileKey) -> (u64, u64, bool) {
    runner.judge_torn_replaced();
    (
        runner.report.reach.get("judge.torn_replace.judged"),
        runner
            .report
            .reach
            .get("judge.torn_replace.outside_staged_delete"),
        runner.w.torn_replaced.contains(key),
    )
}

const COURSE: &[u8] = b"a course's file";

/// The whole history: the staged file deleted from outside while the replica held the engine's
/// put, two reads of the key in a row that lied, a course's file staged under the key, and the engine's
/// replace with those bytes over the whole object.
fn excused_history() -> (Runner, FileKey) {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    (runner, key)
}

#[test]
fn a_replace_over_a_lying_read_after_an_outside_staged_delete_is_excused() {
    let (mut runner, key) = excused_history();
    assert_eq!(judged(&mut runner, &key), (1, 1, true));
}

/// The same history when the deleted file's put was in doubt (docs/decisions/D435.md) and had
/// landed before the deletion: the key already holds the in-doubt excuse, and the replace is
/// recorded as D604's too, so a restore across it is judged by D670's rule. The key is listed
/// once among the keys that may hold two contents.
#[test]
fn a_replace_over_a_key_deleted_while_its_put_was_in_doubt_is_excused() {
    let (mut runner, key) = excused_history();
    runner.w.staged_deleted.push(key);
    assert_eq!(judged(&mut runner, &key), (1, 1, true));
    let listed = runner.w.sent_twice_outside();
    assert_eq!(listed.iter().filter(|sent| sent.key == key).count(), 1);
}

/// The in-doubt deletion is no excuse for a replace on its own: with one lying read the replace
/// stays unexcused.
#[test]
fn a_key_deleted_in_doubt_and_replaced_after_one_lying_read_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    runner.w.staged_deleted.push(key);
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// No outside deletion of staging: the replace is the engine's, and the laws judge it.
#[test]
fn a_replace_with_staging_intact_is_not_excused() {
    let (mut runner, key) = replicated();
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (0, 0, false));
}

/// No read of the key lied: the engine had no reason to take the object as torn.
#[test]
fn a_replace_with_no_lying_read_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, false);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// Another writer's object under the key when staging lost its file: not the engine's own put,
/// so nothing is noted and nothing excused.
#[test]
fn a_replace_over_another_writers_object_is_not_excused() {
    let (mut runner, key) = replicated();
    runner
        .w
        .go_commit(
            key,
            b"go's file".to_vec(),
            lsr_ltx::Timestamp::from_unix_millis(1),
        )
        .unwrap();
    runner.note_staged_gone(&[key]);
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (0, 0, false));
}

/// The replace's bytes are no file staged under the key since the deletion.
#[test]
fn a_replace_of_bytes_no_course_staged_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, b"other bytes");
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// The store kept the replace one byte short: the engine saw its commit fail, so it answers no
/// upload, and the key is damaged besides.
#[test]
fn a_replace_the_store_kept_short_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    torn_twice(&runner, &key);
    runner
        .w
        .remote_faults
        .held(StoreOp::Upload, 0, crate::store::FaultShape::SizeMismatch);
    let landed = |runner: &Runner| {
        (runner.w.remote_faults.seen().iter())
            .filter(|call| matches!(call.what, crate::store::Saw::Landed { .. }))
            .count()
    };
    let before = landed(&runner);
    replace(&runner, &key, COURSE);
    assert_eq!(
        landed(&runner),
        before,
        "a short commit is no answered upload"
    );
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// The store damaged the key before the judge ran, here with a later put of the key it kept
/// short: a real torn object, not a read that lied, so the replace that went before is not
/// excused either.
#[test]
fn a_replace_at_a_damaged_key_is_not_excused() {
    let (mut runner, key) = excused_history();
    runner
        .w
        .remote_faults
        .held(StoreOp::Upload, 0, crate::store::FaultShape::SizeMismatch);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (2, 0, false));
}

/// A delete, or another put, of the key between the deletion and the replace: the replace did
/// not go over the object the replica held when staging lost its file.
#[test]
fn a_replace_after_another_event_at_the_key_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[key])).unwrap();
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));

    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    stage(&runner, &key, b"another course file");
    replace(&runner, &key, b"another course file");
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (2, 1, true));
    // Only the first replace is the history; the second is a third content, which no law
    // excuses.
    let sent = runner.w.sent_twice();
    let contents = sent.iter().find(|s| s.key == key).map(|s| s.contents.len());
    assert_eq!(contents, Some(3));
}

/// A third content after the excused history: the key is excused for one replace only, and
/// the laws see three contents.
#[test]
fn a_third_content_at_an_excused_key_is_not_excused() {
    let (mut runner, key) = excused_history();
    stage(&runner, &key, b"a third file");
    replace(&runner, &key, b"a third file");
    assert_eq!(judged(&mut runner, &key), (2, 1, true));
    let sent = runner.w.sent_twice();
    let contents = sent.iter().find(|s| s.key == key).map(|s| s.contents.len());
    assert_eq!(contents, Some(3));
}

/// The checks below are D623's, which amends the excuse to the history D604 names: two reads in
/// a row that lied, by the process that began the upload the replace answers, right before it
/// began. A history the deletion, the course file and a lying read already arm, with one read.
fn gone_and_staged() -> (Runner, FileKey) {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    stage(&runner, &key, COURSE);
    (runner, key)
}

/// One lying read, where D604's judge needs two.
#[test]
fn a_replace_after_one_lying_read_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// An honest read of the key between two lying ones.
#[test]
fn a_replace_after_lying_reads_split_by_an_honest_one_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    read(&runner, &key, true);
    read(&runner, &key, false);
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// An upload attempt between two lying reads: an engine that replaced on one read, failed its
/// put and retried after one more lying read made no two-read judgment.
#[test]
fn a_replace_after_lying_reads_split_by_an_upload_attempt_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    read(&runner, &key, true);
    failed_begin(&runner, &key);
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// An engine that reads the key torn twice again before it retries a failed attempt is D604's
/// case.
#[test]
fn a_replace_retried_after_two_more_lying_reads_is_excused() {
    let (mut runner, key) = gone_and_staged();
    torn_twice(&runner, &key);
    failed_begin(&runner, &key);
    torn_twice(&runner, &key);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 1, true));
}

/// One lying read, the runner's restart, one more: no one engine read the key torn twice. The
/// same reads with no restart between are excused (`excused_history`).
#[test]
fn a_restart_between_two_lying_reads_leaves_the_replace_unexcused() {
    let (mut runner, key) = gone_and_staged();
    read(&runner, &key, true);
    runner.reboot();
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// Two lying reads by one process, and the replace by the next.
#[test]
fn a_replace_by_a_process_that_read_nothing_torn_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    torn_twice(&runner, &key);
    runner.reboot();
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// The replace began before the lying reads.
#[test]
fn a_replace_begun_before_the_lying_reads_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    lsr_core::conformance::block_on(async {
        let at = lsr_ltx::Timestamp::from_unix_millis(1);
        let mut up = runner
            .w
            .remote
            .begin_upload(&key, at, WriteMode::Replace)
            .await
            .unwrap();
        up.write(COURSE).await.unwrap();
        torn_twice(&runner, &key);
        up.commit().await.unwrap();
    });
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// A put is placed at the upload that sent it, not where it landed: an upload a process began
/// before a restart, answered after the next process read the key torn twice and began an
/// upload of its own, was judged on no two reads.
#[test]
fn a_replace_sent_before_a_restart_and_answered_after_it_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    lsr_core::conformance::block_on(async {
        let at = lsr_ltx::Timestamp::from_unix_millis(1);
        let mut up = runner
            .w
            .remote
            .begin_upload(&key, at, WriteMode::Replace)
            .await
            .unwrap();
        up.write(COURSE).await.unwrap();
        runner.reboot();
        torn_twice(&runner, &key);
        failed_begin(&runner, &key);
        up.commit().await.unwrap();
    });
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// Lying reads before the outside deletion: the start that replaced read nothing torn since.
#[test]
fn lying_reads_before_the_deletion_excuse_nothing() {
    let (mut runner, key) = replicated();
    torn_twice(&runner, &key);
    runner.note_staged_gone(&[key]);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// A read of the key that failed between two lying ones: the pass that replaced read the key
/// torn once, since a failed read ends the tail judge's pass.
#[test]
fn a_replace_after_lying_reads_split_by_a_failed_read_is_not_excused() {
    let (mut runner, key) = gone_and_staged();
    read(&runner, &key, true);
    let err = crate::store::timed_out(StoreOp::Read);
    runner
        .w
        .remote_faults
        .held(StoreOp::Read, 0, crate::store::FaultShape::Error(err));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let failed = lsr_core::conformance::block_on(runner.w.remote.read(&key, 0, all));
    assert!(failed.is_err(), "the read failed");
    read(&runner, &key, true);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// An outside edit damaged the staged file and the engine deleted it itself: no local course
/// begins below what a boot deleted (docs/decisions/D643.md), so a replace with other bytes is the
/// engine's, and the laws judge it.
#[test]
fn a_replace_after_the_engine_deleted_a_damaged_staged_file_is_not_excused() {
    let (mut runner, key) = replicated();
    runner
        .apply(&Op::StagingDamage(MetaOp::FlipNewestByte))
        .unwrap_or_else(|v| panic!("{v}"));
    lsr_core::conformance::block_on(runner.w.staging.delete(&[key])).unwrap();
    torn_twice(&runner, &key);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (0, 0, false));
}

/// The history of `outside_delete_torn::a_stop_after_the_reads_stop_lying_before_the_replace_is_excused`
/// up to the outside deletion, then `judge` on the runner, then the reads that lie until the boot
/// confirmed below the key, and the honest read that stops the engine.
fn course_stop_with(judge: impl FnOnce(&mut Runner)) -> Result<Runner, Violation> {
    course_stop_judged(judge, |_| {})
}

/// As [`course_stop_with`], with `settle` on the runner after the lying reads and before the
/// settle that stops the engine.
fn course_stop_judged(
    judge: impl FnOnce(&mut Runner),
    settle: impl FnOnce(&mut Runner),
) -> Result<Runner, Violation> {
    use crate::generate::{Hold, HttpFault, HttpShape};
    let mut runner = Runner::configured(
        Seed::new(2),
        &Opts {
            remote_s3: true,
            remote_parts: crate::remote::Parts::new(256, 1),
            ..Opts::default()
        },
    );
    let before = [
        // Files of one length, so that the boot's read of the last bytes lies too.
        Op::Shrink { pages: 6 },
        Op::UntilPublished,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Shutdown,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::LandLate(0),
        Op::Restart,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Commit {
            pages: 2,
            grow: false,
        },
    ];
    before.iter().try_for_each(|op| runner.apply_judged(op))?;
    judge(&mut runner);
    // The course begins only while no listing answers (docs/decisions/D766.md).
    runner.apply_judged(&Op::Hold {
        hold: Hold::StoreDownAll,
        ticks: 40,
    })?;
    let placed = runner.place(Hold::LyingReads);
    runner.reads_lying = true;
    for _ in 0..20 {
        runner.apply_judged(&Op::Tick)?;
        if runner.actor.replicated().is_some() {
            break;
        }
    }
    runner.lift(placed);
    runner.reads_lying = false;
    settle(&mut runner);
    runner.apply_judged(&Op::Settle)?;
    Ok(runner)
}

/// The excuse rests on the runner's record of the outside deletion: the same stop with the
/// record gone is the engine's.
#[test]
fn a_course_stop_without_the_record_of_the_deletion_is_not_excused() {
    let runner = course_stop_with(|_| {}).unwrap_or_else(|v| panic!("{v}"));
    assert_eq!(
        runner
            .report
            .reach
            .get("stop.other_writer.outside_staged_delete"),
        1
    );
    let violation = course_stop_with(|runner| runner.staged_gone.clear())
        .err()
        .expect("the stop was excused")
        .to_string();
    assert!(
        violation.contains("the engine stopped: OtherWriter"),
        "{violation}"
    );
}

/// One excuse per key: a key whose stop was excused once excuses no second stop.
#[test]
fn a_second_course_stop_over_the_same_key_is_not_excused() {
    let violation = course_stop_with(|runner| {
        for gone in &mut runner.staged_gone {
            gone.stop_excused = true;
        }
    })
    .err()
    .expect("the stop was excused")
    .to_string();
    assert!(
        violation.contains("the engine stopped: OtherWriter"),
        "{violation}"
    );
}

/// The excuse needs the reads the boot judged on to have lied: with an honest read of the key
/// between them and the upload over it, the boot confirmed below the key on one torn read, and
/// the stop is the engine's.
#[test]
fn a_course_stop_after_one_torn_read_is_not_excused() {
    let violation = course_stop_judged(
        |_| {},
        |runner| {
            read(runner, &crate::testkit::fkey(0, 3, 3), false);
        },
    )
    .err()
    .expect("the stop was excused")
    .to_string();
    assert!(
        violation.contains("the engine stopped: OtherWriter"),
        "{violation}"
    );
}
