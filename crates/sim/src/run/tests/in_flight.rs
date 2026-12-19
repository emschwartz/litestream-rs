//! What a restore polled between ticks is held to when the replica changed under it.

use lsr_core::RestoreTarget;
use lsr_ltx::Timestamp;

use super::*;
use crate::store::RecorderEvent;

fn txid(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

/// Two replicated commits.
fn two_commits() -> Runner {
    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    for op in [
        commit.clone(),
        Op::UntilPublished,
        commit,
        Op::UntilPublished,
    ] {
        runner.apply(&op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    runner
}

/// A restore fixed on another writer's file and ended below it is the engine's to answer for, if
/// it gave what the same restore gives now. One that ended on that writer's files, began below
/// them, or gave anything else is held to what was fixed when it began.
#[test]
fn a_restore_that_left_the_other_writers_range_is_told_apart() {
    let mut runner = two_commits();
    let own = runner.w.remote_newest().and_then(Txid::new).unwrap();
    let at = RestoreTarget::Txid(own);
    let gives = |runner: &Runner, target| {
        crate::history::restored_digest(&runner.w.remote_raw, target)
            .unwrap()
            .unwrap()
    };
    let now = gives(&runner, at);
    assert!(!runner.left_taint(at, own, now).unwrap(), "no other writer");
    runner.w.go_start().unwrap();
    let foreign = runner.w.go_put().unwrap().expect("a file").range().max();
    assert!(foreign > own);
    let older = gives(&runner, RestoreTarget::Txid(txid(1)));
    let newest = gives(&runner, RestoreTarget::Latest);
    assert_eq!(newest.1, foreign);
    for (target, began, gave, left) in [
        (at, foreign, now, true),
        (at, own, now, false),
        (at, foreign, older, false),
        (at, foreign, (older.0, own), false),
        (RestoreTarget::Latest, foreign, now, false),
        (RestoreTarget::Latest, foreign, newest, false),
    ] {
        let told = runner.left_taint(target, began, gave).unwrap();
        assert_eq!(told, left, "{target:?} from {began}: {gave:?}");
    }
}

/// Nothing fixed at the start can be compared, so the pages must be a commit's, and for an
/// instant one made before it.
#[test]
fn a_restore_judged_by_history_gives_a_commit_made_before_the_instant() {
    let mut runner = two_commits();
    let reached = runner.w.remote_newest().and_then(Txid::new).unwrap();
    let (digest, _) = crate::history::restored_digest(&runner.w.remote_raw, RestoreTarget::Latest)
        .unwrap()
        .unwrap();
    let never = lsr_history::Digest::genesis();
    let before_any = RestoreTarget::AsOf(Timestamp::from_unix_millis(1));
    let far = RestoreTarget::AsOf(Timestamp::from_unix_millis(i64::MAX));
    for (target, pages, passes) in [
        (RestoreTarget::Latest, digest, true),
        (RestoreTarget::Txid(reached), digest, true),
        (far, digest, true),
        (RestoreTarget::Latest, never, false),
        (far, never, false),
        (before_any, digest, false),
    ] {
        let judged = runner.judge_by_history(target, pages, reached);
        assert_eq!(judged.is_ok(), passes, "{target:?}: {judged:?}");
    }
}

/// A key put again with a later stamp leaves nothing at the instant its first put answered.
#[test]
fn a_key_put_again_past_the_instant_explains_a_refusal() {
    use lsr_core::conformance::block_on;
    use lsr_core::{ObjectStore, Upload, WriteMode};
    let mut runner = two_commits();
    for op in [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::UntilPublished,
    ] {
        runner.apply(&op).unwrap();
    }
    let events = runner.w.remote_recorder.events();
    let Some(RecorderEvent::Put {
        key,
        created_at: first,
        digest,
        ..
    }) = events.last()
    else {
        panic!("a put is last: {events:?}");
    };
    let (key, first) = (*key, *first);
    let bytes = runner.w.remote_recorder.body(&key, *digest).unwrap();
    let began = events.len();
    let later = Timestamp::from_unix_millis(first.unix_millis() + 10);
    let between = RestoreTarget::AsOf(Timestamp::from_unix_millis(first.unix_millis() + 5));
    let gap = |have, next| lsr_core::PlanOutcome::Gap {
        have_through: txid(have),
        next_starts: txid(next),
    };
    let id = key.range().max().get();
    let over = gap(id - 1, id + 1);
    assert!(!runner.restamped_past(began, between, &over));
    block_on(async {
        let mode = WriteMode::Replace;
        let mut up = (runner.w.remote.begin_upload(&key, later, mode).await).unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    let Some(RecorderEvent::Put { created_at, .. }) = runner.w.remote_recorder.events().pop()
    else {
        panic!("the second put is last");
    };
    assert!(created_at > first);
    assert!(runner.restamped_past(began, between, &over));
    // The gap is elsewhere, or the replica has no file from transaction 1.
    assert!(!runner.restamped_past(began, between, &gap(id, id + 2)));
    assert!(!runner.restamped_past(began, between, &gap(id - 2, id)));
    let none = lsr_core::PlanOutcome::NoSnapshot {
        oldest_snapshot: None,
        malformed_snapshots: Vec::new(),
    };
    assert_eq!(runner.restamped_past(began, between, &none), id == 1);
    // At or before the first stamp there was nothing to lose, and past the second nothing is lost.
    assert!(!runner.restamped_past(began, RestoreTarget::AsOf(first), &over));
    let past = Timestamp::from_unix_millis(created_at.unix_millis() + 1);
    assert!(!runner.restamped_past(began, RestoreTarget::AsOf(past), &over));
    // A restore that began after the second put, and one to no instant.
    assert!(!runner.restamped_past(began + 1, between, &over));
    assert!(!runner.restamped_past(began, RestoreTarget::Latest, &over));
}
