//! A replica store that cannot make create-only writes (`docs/decisions.md` D79): the first
//! level-0 upload fails with nothing published, the upload task is degraded for the rest of the
//! process, and uploads go on as replacing writes; or the engine stops, under that response.

use super::*;
use crate::actor::parts::CreateOnly;

fn newest_on_replica(rig: &Rig) -> Option<u64> {
    ranges(&rig.remote).iter().map(|(_, max)| *max).max()
}

fn cause(actor: &Actor) -> Option<DegradedCause> {
    actor.degraded(Task::Upload).map(|degraded| degraded.cause)
}

/// The refusal degrades the upload task, the retry replaces, and
/// the cause stands after that and later successes: every upload from then on is unguarded.
#[test]
fn a_store_without_create_only_writes_degrades_and_uploads_by_replacing() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    assert_eq!(newest_on_replica(&rig), Some(1));
    rig.remote.inner.refuse_create_only();
    rig.commit(2);
    let seen = rig.settle(&mut actor, T0 + 1);
    let raised = seen.iter().position(|tick| {
        matches!(
            event(tick),
            Some(Event::Degraded {
                task: Task::Upload,
                cause: DegradedCause::ConditionalWritesUnsupported,
                ..
            })
        )
    });
    assert!(raised.is_some(), "{seen:?}");
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2), "the retry replaced");
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 120_000);
    assert_eq!(newest_on_replica(&rig), Some(3));
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported),
        "the cause outlasts the successes"
    );
}

/// Nothing replaces a key before the cause is raised: the refused write published nothing.
#[test]
fn the_refused_create_only_write_publishes_nothing() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    rig.commit(2);
    let mut seen = Vec::new();
    for _ in 0..10 {
        let tick = rig.tick(&mut actor, T0 + 1);
        let degraded = cause(&actor).is_some();
        seen.push(tick);
        if degraded {
            break;
        }
        assert_eq!(newest_on_replica(&rig), Some(1), "{seen:?}");
    }
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported),
        "{seen:?}"
    );
    assert_eq!(newest_on_replica(&rig), Some(1));
}

/// The switch lasts one process: a new one asks the store again, and is told again.
#[test]
fn a_restart_asks_for_create_only_writes_again() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2));
    let mut restarted = Actor::new(cfg());
    rig.settle(&mut restarted, T0 + 120_000);
    assert_eq!(cause(&restarted), None, "nothing to upload yet");
    commit_and_settle(&mut rig, &mut restarted, 3, T0 + 120_001);
    assert_eq!(
        cause(&restarted),
        Some(DegradedCause::ConditionalWritesUnsupported)
    );
}

/// Another upload fault takes the task's degraded state for a while; once an upload succeeds
/// again the store's missing conditional writes are reported again, as long as uploads replace
/// (simulator seed 0xf: a denial took the slot and the success cleared it).
#[test]
fn the_cause_comes_back_after_another_fault_on_the_upload_task() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2));
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Denied {
            op: StoreOp::Upload,
            denial: crate::store::Denial::said("denied"),
        },
    );
    rig.commit(3);
    rig.settle(&mut actor, T0 + 60_001);
    assert!(
        matches!(
            cause(&actor),
            Some(DegradedCause::StoreDenied | DegradedCause::ConditionalWritesUnsupported)
        ),
        "{:?}",
        cause(&actor)
    );
    rig.settle(&mut actor, T0 + 180_000);
    assert_eq!(newest_on_replica(&rig), Some(3));
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported)
    );
}

/// A fault that a success does end still keeps a restore point on such a store, the one the
/// replica held when that fault began, and lets it go with that success, although the missing
/// create-only writes are reported again from then on.
#[test]
fn another_fault_keeps_a_restore_point_until_its_own_success() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2));
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Denied {
            op: StoreOp::Upload,
            denial: crate::store::Denial::said("denied"),
        },
    );
    rig.commit(3);
    tick_until(&mut rig, &mut actor, T0 + 60_001, "a denial", |tick| {
        degraded_by(tick, DegradedCause::StoreDenied).then_some(())
    });
    assert_eq!(actor.kept_restore_point(), Txid::new(2));
    rig.settle(&mut actor, T0 + 180_000);
    assert_eq!(newest_on_replica(&rig), Some(3));
    rig.tick(&mut actor, T0 + 180_000);
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported)
    );
    assert_eq!(actor.kept_restore_point(), None);
}

/// A create-only refusal that takes the place of another fault's report, before any upload
/// succeeded, does not let that fault's restore point go: the next successful upload does.
#[test]
fn a_refusal_after_another_fault_leaves_that_faults_restore_point_kept() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Denied {
            op: StoreOp::Upload,
            denial: crate::store::Denial::said("denied"),
        },
    );
    rig.commit(2);
    let (at, ()) = tick_until(&mut rig, &mut actor, T0 + 1, "a denial", |tick| {
        degraded_by(tick, DegradedCause::StoreDenied).then_some(())
    });
    assert_eq!(actor.kept_restore_point(), Txid::new(1));
    let (_, at) = refused(&mut rig, &mut actor, at);
    // The replacing upload fails once, so a tick passes with the refusal reported and no success.
    fail_uploads(&rig, 1);
    let tick = rig.tick(&mut actor, at);
    assert!(
        matches!(event(&tick), Some(Event::Retrying { .. })),
        "{tick:?}"
    );
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported)
    );
    assert_eq!(actor.kept_restore_point(), Txid::new(1));
    rig.settle(&mut actor, at + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2));
    rig.tick(&mut actor, at + 60_000);
    assert_eq!(actor.kept_restore_point(), None);
}

/// A compaction can be the first create-only write a process makes (a restart with a level
/// due and nothing new to upload). The refusal publishes nothing and is reported; the output
/// is then written as a replace, and so is every upload after it, which the upload task says.
#[test]
fn a_refused_compaction_output_is_written_again_by_replacing() {
    let one = Level::new(1).unwrap();
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    assert_eq!(newest_on_replica(&rig), Some(2));
    let before = Rig::files(&rig.remote, one).len();
    rig.remote.inner.refuse_create_only();
    let mut restarted = Actor::new(cfg());
    let refused = |tick: &Tick| {
        matches!(
            event(tick),
            Some(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::ConditionalWritesUnsupported,
                ..
            })
        )
    };
    let mut seen = Vec::new();
    while !seen.last().is_some_and(refused) {
        assert!(seen.len() < 100, "no output was refused: {seen:?}");
        seen.push(rig.tick(&mut restarted, T0 + 60_000));
    }
    assert_eq!(Rig::files(&rig.remote, one).len(), before, "{seen:?}");
    // From the refusal on every level-0 upload replaces, so the upload task says so in the
    // refusing tick (the simulator's judge of D79). A tick later is too late to look: the next
    // maintenance listing puts the cause back (D722), and an upload may replace before it.
    assert_eq!(
        cause(&restarted),
        Some(DegradedCause::ConditionalWritesUnsupported),
        "{seen:?}"
    );
    let seen = rig.follow(&mut restarted, T0 + 60_000, 50);
    assert_eq!(Rig::files(&rig.remote, one).len(), before + 1, "{seen:?}");
    commit_and_settle(&mut rig, &mut restarted, 3, T0 + 180_000);
    assert_eq!(newest_on_replica(&rig), Some(3));
    assert_eq!(
        cause(&restarted),
        Some(DegradedCause::ConditionalWritesUnsupported)
    );
}

/// Ticks on the actor's own wake times until an upload is refused, and when that was.
fn refused(rig: &mut Rig, actor: &mut Actor, mut now: i64) -> (Tick, i64) {
    for _ in 0..50 {
        let tick = rig.tick(actor, now);
        if let Some(Event::Degraded {
            task: Task::Upload,
            cause: DegradedCause::ConditionalWritesUnsupported,
            ..
        }) = event(&tick)
        {
            return (tick, now);
        }
        match next_of(&tick) {
            Some(Next::At(at)) => now = now.max(at.unix_millis()),
            Some(Next::Now) => {}
            Some(Next::OnWalChange) | None => break,
        }
    }
    panic!("no upload was refused");
}

/// How long the refused upload's tick says it waits, in milliseconds.
fn refusal_wait(tick: &Tick, now: i64) -> i64 {
    match event(tick) {
        Some(Event::Degraded { until, .. }) => until.unix_millis().saturating_sub(now),
        other => panic!("not a refusal: {other:?}"),
    }
}

/// How long the engine waits after a failed upload, in milliseconds.
fn failed_wait(tick: &Tick, now: i64) -> i64 {
    match event(tick) {
        Some(Event::Retrying { until, .. }) => until.unix_millis().saturating_sub(now),
        other => panic!("not a failure: {other:?}"),
    }
}

fn fail_uploads(rig: &Rig, times: usize) {
    for _ in 0..times {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
}

/// A refused write that names the condition, in either mode: a store that never stops refusing.
fn refuse_write(rig: &Rig) {
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::CreateOnlyUnsupported {
            op: StoreOp::Upload,
            key: FileKey::staged(Txid::new(2).unwrap()),
        },
    );
}

/// The first refused upload is tried again at once, however many uploads failed before it
/// (docs/decisions/D394.md). Those failures are kept, not reset and not added to: a retry that
/// fails waits as the next failure after them. The retry lists every level before it writes.
#[test]
fn a_first_refused_upload_is_tried_again_at_once_and_keeps_the_earlier_failures() {
    for (earlier, next_wait) in [(0, 1_000), (1, 2_000), (3, 8_000), (5, 32_000)] {
        let mut rig = Rig::new();
        let mut actor = Actor::new(cfg());
        rig.settle(&mut actor, T0);
        rig.remote.inner.refuse_create_only();
        fail_uploads(&rig, earlier);
        rig.commit(2);
        let (tick, at) = refused(&mut rig, &mut actor, T0 + 1);
        assert_eq!(refusal_wait(&tick, at), 0, "after {earlier} failures");
        assert_eq!(next_of(&tick), Some(Next::Now), "after {earlier} failures");
        assert_eq!(newest_on_replica(&rig), Some(1));
        let before = rig.remote.requests_made();
        fail_uploads(&rig, 1);
        let tick = rig.tick(&mut actor, at);
        assert_eq!(
            failed_wait(&tick, at),
            next_wait,
            "after {earlier} failures"
        );
        let mut asked: std::collections::BTreeMap<_, _> = Level::ALL
            .iter()
            .map(|level| ((Request::List, level.get()), 1))
            .collect();
        asked.insert((Request::Put, 0), 1);
        assert_eq!(rig.remote.requests_from(before), asked);
        rig.follow(&mut actor, at + next_wait, 5);
        assert_eq!(newest_on_replica(&rig), Some(2));
    }
}

/// The retry sends one listing of every level and one write, however long it waited: the test
/// asks nothing of the wait, so it passes on the engine that waited too.
#[test]
fn the_retry_costs_one_listing_and_one_write() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    rig.commit(2);
    let (tick, at) = refused(&mut rig, &mut actor, T0 + 1);
    let before = rig.remote.requests_made();
    let tick = rig.tick(&mut actor, at + refusal_wait(&tick, at));
    assert!(
        matches!(event(&tick), Some(Event::Uploaded(Did::Put(_)))),
        "{tick:?}"
    );
    let requests = rig.remote.requests.lock().unwrap()[before..].to_vec();
    let (put, lists) = requests.split_last().unwrap();
    assert_eq!(*put, (Request::Put, Level::ZERO));
    assert_eq!(lists, Level::ALL.map(|level| (Request::List, level)));
}

/// Another writer's file that lands between the refusal and the retry is not written over: the
/// retry's listing finds it.
#[test]
fn the_retry_overwrites_no_other_writers_file() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    rig.commit(2);
    let (tick, at) = refused(&mut rig, &mut actor, T0 + 1);
    let theirs = super::second_writer::put_foreign(&rig, 2);
    let bytes = super::second_writer::read_whole(&rig.remote.inner, &theirs);
    let tick = rig.tick(&mut actor, at + refusal_wait(&tick, at));
    assert_eq!(tick, Tick::Stopped(StopCause::OtherWriter));
    assert_eq!(
        super::second_writer::read_whole(&rig.remote.inner, &theirs),
        bytes
    );
}

/// A store that refuses every write gets one retry at once and then the usual doubling waits.
#[test]
fn a_store_that_refuses_forever_is_tried_at_once_only_once() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    for _ in 0..5 {
        refuse_write(&rig);
    }
    rig.commit(2);
    let mut now = T0 + 1;
    let mut waits = Vec::new();
    for _ in 0..5 {
        let (tick, at) = refused(&mut rig, &mut actor, now);
        let wait = refusal_wait(&tick, at);
        waits.push(wait);
        now = at + wait;
    }
    assert_eq!(waits, [0, 1_000, 2_000, 4_000, 8_000]);
}

/// A success between two refusals does not earn a second retry at once.
#[test]
fn a_success_does_not_earn_another_retry_at_once() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    refuse_write(&rig);
    rig.commit(2);
    let (tick, at) = refused(&mut rig, &mut actor, T0 + 1);
    assert_eq!(refusal_wait(&tick, at), 0);
    rig.settle(&mut actor, at);
    assert_eq!(newest_on_replica(&rig), Some(2));
    refuse_write(&rig);
    rig.commit(3);
    let (tick, at) = refused(&mut rig, &mut actor, at + 1);
    assert_eq!(refusal_wait(&tick, at), 1_000);
}

/// A rebuilt engine does not earn one either: the spent retry is kept with the refusal.
#[test]
fn a_rebuild_does_not_earn_another_retry_at_once() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    refuse_write(&rig);
    rig.commit(2);
    let (_, at) = refused(&mut rig, &mut actor, T0 + 1);
    rig.settle(&mut actor, at);
    actor.rebuild();
    rig.settle(&mut actor, at + 1);
    refuse_write(&rig);
    rig.commit(3);
    let (tick, at) = refused(&mut rig, &mut actor, at + 2);
    assert_eq!(refusal_wait(&tick, at), 1_000);
}

/// An upload refused after a compaction output was is still the first refused upload.
#[test]
fn only_a_refused_upload_spends_the_retry_at_once() {
    let mut state = CreateOnly::Asked;
    assert_eq!(state.output_refused(ts(1)), ts(1));
    assert_eq!(state.output_refused(ts(2)), ts(1));
    assert!(state.upload_refused(ts(3)));
    assert!(!state.upload_refused(ts(4)));
    assert_eq!(state.output_refused(ts(5)), ts(1));
    assert!(!state.upload_refused(ts(6)));
    assert_eq!(state.refused_since(), Some(ts(1)));
}

/// A bucket rollback takes the upload task's degraded state for a while. The listing that ends
/// the regression clears it, and no upload need follow, so the missing conditional writes show
/// again at once: the next level-0 upload replaces, and health must have said so before it.
#[test]
fn the_cause_comes_back_when_a_listing_ends_a_regression() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.remote.inner.refuse_create_only();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.settle(&mut actor, T0 + 60_000);
    assert_eq!(newest_on_replica(&rig), Some(2));
    super::vouch::roll_back_to_before(&rig, Txid::new(2).unwrap());
    let mut seen = rig.follow(&mut actor, T0 + 120_000, 100);
    seen.extend(rig.follow(&mut actor, T0 + 240_000, 100));
    assert!(
        seen.iter()
            .any(|tick| degraded_by(tick, DegradedCause::RemoteRegressed)),
        "{seen:?}"
    );
    assert_eq!(newest_on_replica(&rig), Some(2));
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::ConditionalWritesUnsupported),
        "{seen:?}"
    );
}
