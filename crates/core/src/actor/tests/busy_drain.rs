//! A drain while the application keeps committing: it owes what was committed when it began, as
//! Go's shutdown syncs and uploads once and closes (`db.go:1196-1209`).

use super::*;
use crate::actor::FinalSnapshot;

/// Begins a drain and ticks it with a commit landing before each tick, up to its end.
fn drain_under_commits(rig: &mut Rig, actor: &mut Actor) -> Vec<Tick> {
    actor.begin_shutdown(ts(T0 + 600_000));
    let mut seen = Vec::new();
    for _ in 0..40 {
        rig.commit(9);
        let tick = rig.tick(actor, T0 + 10);
        let ended = matches!(
            tick,
            Tick::Drained { .. } | Tick::Stopped(_) | Tick::DeadlineReached(_)
        );
        seen.push(tick);
        if ended {
            break;
        }
    }
    seen
}

#[test]
fn a_drain_ends_while_the_application_keeps_committing() {
    let (mut rig, mut actor) = caught_up();
    // Page 2 is written before the drain and never again.
    rig.wal.append_tx(&[(pg(2), vec![7; PS.bytes()])], nz(3));
    let seen = drain_under_commits(&mut rig, &mut actor);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { .. })),
        "{seen:?}"
    );
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    assert_eq!(sink.published().unwrap().page(2).unwrap()[0], 7);
}

/// The snapshot a drain ends with is written too: a step that staged the newest commit proves its
/// position as well as one that found nothing.
#[test]
fn the_final_snapshot_is_written_while_the_application_keeps_committing() {
    let (mut rig, mut actor) = caught_up();
    actor.request_final_snapshot();
    let seen = drain_under_commits(&mut rig, &mut actor);
    assert!(
        matches!(seen.last(), Some(Tick::Drained { .. })),
        "{seen:?}"
    );
    assert!(
        matches!(actor.final_snapshot(), FinalSnapshot::Written(_)),
        "{:?}",
        actor.final_snapshot()
    );
}

/// Level 0 goes up before the snapshot that covers it, as Go uploads and then takes it: a
/// snapshot above a file whose upload was lost makes the next listing count that file as
/// uploaded, and level 0 keeps a hole that Go's compaction refuses.
#[test]
fn the_final_snapshot_waits_for_the_level_zero_file_it_covers() {
    let (mut rig, mut actor) = caught_up();
    actor.request_final_snapshot();
    rig.commit(2);
    // The application commits as the drain sends what it had, so the step taken for the
    // snapshot's proof stages that commit.
    *rig.remote.commits_on_upload.lock().unwrap() = Some((rig.wal.clone(), 3));
    actor.begin_shutdown(ts(T0 + 600_000));
    let (mut lost, mut ended) = (false, None);
    for turn in 1..40 {
        // Past any retry wait, with the store back.
        rig.remote.cut_off.store(false, Ordering::SeqCst);
        let tick = rig.tick(&mut actor, T0 + turn * 10_000);
        if matches!(
            tick,
            Tick::Drained { .. } | Tick::Stopped(_) | Tick::DeadlineReached(_)
        ) {
            ended = Some(tick);
            break;
        }
        let committed = rig.remote.commits_on_upload.lock().unwrap().is_none();
        if !lost && committed && actor.staged() > actor.engine.reach.confirmed() {
            // The upload of that commit's file fails at its commit: the engine cannot tell
            // whether it landed, so it lists before it sends again. Nothing did land.
            rig.remote.cuts_at_commit.store(true, Ordering::SeqCst);
            lost = true;
        }
    }
    assert!(lost, "no file was staged while the drain ran");
    assert!(matches!(ended, Some(Tick::Drained { .. })), "{ended:?}");
    let inventory = block_on(Inventory::load(&rig.remote.inner)).unwrap();
    let newest = inventory.level(Level::ZERO).last();
    assert_eq!(newest.map(|info| info.key.range().max()), actor.staged());
    assert!(
        matches!(actor.final_snapshot(), FinalSnapshot::Written(_)),
        "{:?}",
        actor.final_snapshot()
    );
}

/// Ticks a drain that has begun, past any retry wait, to its end.
fn drain_to_its_end(rig: &mut Rig, actor: &mut Actor) -> Option<Tick> {
    (T0..)
        .step_by(10_000)
        .skip(1)
        .take(39)
        .map(|at| rig.tick(actor, at))
        .find(|tick| {
            matches!(
                tick,
                Tick::Drained { .. } | Tick::Stopped(_) | Tick::DeadlineReached(_)
            )
        })
}

/// A snapshot asked for after the drain staged everything is still owed: the drain steps for it
/// and does not end without it.
#[test]
fn a_drain_writes_a_snapshot_asked_for_after_it_staged_everything() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    actor.begin_shutdown(ts(T0 + 600_000));
    let first = rig.tick(&mut actor, T0 + 10);
    assert!(actor.engine.stop_staged, "{first:?}");
    let before = actor.staged();
    actor.request_snapshot();
    let ended = drain_to_its_end(&mut rig, &mut actor);
    assert!(matches!(ended, Some(Tick::Drained { .. })), "{ended:?}");
    assert!(actor.staged() > before, "no snapshot was staged");
}

/// The step a final snapshot takes for its proof fails after its file may have landed. The drain
/// steps again, with no snapshot pending, so as not to run out its deadline on that write.
#[test]
fn a_drain_steps_again_after_a_failed_stage_that_may_have_landed() {
    let (mut rig, mut actor) = caught_up();
    actor.request_final_snapshot();
    rig.commit(2);
    actor.begin_shutdown(ts(T0 + 600_000));
    // The commit is staged, then uploaded.
    rig.tick(&mut actor, T0 + 10);
    rig.tick(&mut actor, T0 + 10);
    rig.commit(3);
    rig.staging
        .inner
        .inject_failure_after_publish(transient(StoreOp::Upload));
    let failed = rig.tick(&mut actor, T0 + 10);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { .. })),
        "{failed:?}"
    );
    assert!(actor.engine.stop_staged && actor.pending_snapshot().is_none());
    let ended = drain_to_its_end(&mut rig, &mut actor);
    assert!(matches!(ended, Some(Tick::Drained { .. })), "{ended:?}");
}

/// The proof kept for the final snapshot is of the file the step staged. When that file is lost
/// before its upload, its replacement takes the same transaction id and every commit made since,
/// so the snapshot is not written from the old proof: a restore would skip the replacement for it.
#[test]
fn a_final_snapshot_is_not_written_from_the_proof_of_a_lost_staged_file() {
    let (mut rig, mut actor) = caught_up();
    actor.request_final_snapshot();
    rig.commit(2);
    actor.begin_shutdown(ts(T0 + 600_000));
    // That commit is staged and uploaded. The next one is staged by the step the snapshot takes
    // for its proof.
    rig.tick(&mut actor, T0 + 10);
    rig.tick(&mut actor, T0 + 10);
    rig.commit(3);
    rig.tick(&mut actor, T0 + 10);
    assert!(actor.engine.snapshot_proof.is_some());
    let lost = actor.staged().unwrap();
    block_on(rig.staging.inner.delete(&[FileKey::staged(lost)])).unwrap();
    rig.commit(4);
    let ended = drain_to_its_end(&mut rig, &mut actor);
    assert!(matches!(ended, Some(Tick::Drained { .. })), "{ended:?}");
    assert_eq!(
        actor.staged(),
        Some(lost),
        "the replacement took another id"
    );
    assert_eq!(restored(&rig), 4);
}
