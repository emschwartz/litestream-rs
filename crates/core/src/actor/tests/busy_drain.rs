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
