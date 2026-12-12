//! The excuse for a local course's file put over a replica object that reads showed torn, after
//! an outside deletion set staging behind the replica (docs/decisions/D604.md): it rests on the
//! simulator's record and covers that history only.

use lsr_core::{FileKey, ObjectStore, ReadLen, StoreOp, Upload};

use super::*;

/// A runner whose replica holds one replicated commit, with the newest level-0 key.
fn replicated() -> (Runner, FileKey) {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    for op in [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Settle,
    ] {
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
/// put, a read of the key that lied, a course's file staged under the key, and the engine's
/// replace with those bytes over the whole object.
fn excused_history() -> (Runner, FileKey) {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    (runner, key)
}

#[test]
fn a_replace_over_a_lying_read_after_an_outside_staged_delete_is_excused() {
    let (mut runner, key) = excused_history();
    assert_eq!(judged(&mut runner, &key), (1, 1, true));
}

/// No outside deletion of staging: the replace is the engine's, and the laws judge it.
#[test]
fn a_replace_with_staging_intact_is_not_excused() {
    let (mut runner, key) = replicated();
    read(&runner, &key, true);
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
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (0, 0, false));
}

/// The replace's bytes are no file staged under the key since the deletion.
#[test]
fn a_replace_of_bytes_no_course_staged_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    replace(&runner, &key, b"other bytes");
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// The store damaged the key: a real torn object, not a read that lied.
#[test]
fn a_replace_at_a_damaged_key_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    runner
        .w
        .remote_faults
        .held(StoreOp::Upload, 0, crate::store::FaultShape::SizeMismatch);
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));
}

/// A delete, or another put, of the key between the deletion and the replace: the replace did
/// not go over the object the replica held when staging lost its file.
#[test]
fn a_replace_after_another_event_at_the_key_is_not_excused() {
    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[key])).unwrap();
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (1, 0, false));

    let (mut runner, key) = replicated();
    runner.note_staged_gone(&[key]);
    read(&runner, &key, true);
    stage(&runner, &key, COURSE);
    stage(&runner, &key, b"another course file");
    replace(&runner, &key, b"another course file");
    replace(&runner, &key, COURSE);
    assert_eq!(judged(&mut runner, &key), (2, 1, true));
    // Only the first replace is the history; the second is a third content, which no law
    // excuses.
    let sent = runner.w.sent_twice_outside();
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
    let sent = runner.w.sent_twice_outside();
    let contents = sent.iter().find(|s| s.key == key).map(|s| s.contents.len());
    assert_eq!(contents, Some(3));
}
