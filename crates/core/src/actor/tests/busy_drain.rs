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
