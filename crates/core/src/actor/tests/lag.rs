//! The trips the actor reports (`crate::failstop`, `actor::lag`): the refusal at boot, the
//! bound on a failing boot, and a stop.

use super::*;
use crate::actor::lag::BOOT_UNDECIDED_BOUND;
use crate::failstop::Trip;

const BOUND: i64 = 600_000;

/// Upload failures enough to outlast any test here.
fn remote_down(rig: &Rig, failures: usize) {
    for _ in 0..failures {
        rig.remote
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
}

/// Ticks from `from`, following the actor's own wakes, until `until`; each tick's time and the
/// trip after it.
fn drive(rig: &mut Rig, actor: &mut Actor, from: i64, until: i64) -> Vec<(i64, Option<Trip>)> {
    let mut seen = Vec::new();
    let mut now = from;
    for _ in 0..10_000 {
        if now > until {
            return seen;
        }
        let tick = rig.tick(actor, now);
        seen.push((now, actor.trip()));
        now = match next_of(&tick) {
            Some(Next::Now) => now,
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::OnWalChange) | None => until.saturating_add(1),
        };
    }
    panic!("never reached {until}: {:?}", seen.last());
}

fn first_trip(seen: &[(i64, Option<Trip>)]) -> Option<i64> {
    seen.iter()
        .find(|(_, trip)| trip.is_some())
        .map(|(at, _)| *at)
}

/// The unreplicated-since gauge names when the oldest staged file the replica lacks was staged,
/// from the first tick that sees it pending to the tick that finds nothing left to send.
#[test]
fn the_oldest_pending_file_is_reported_until_the_replica_has_it() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    assert_eq!(
        actor.unreplicated_since(),
        None,
        "everything is on the replica"
    );

    rig.remote.cut_off.store(true, Ordering::SeqCst);
    rig.commit(2);
    let staged_at = T0 + 10;
    rig.follow(&mut actor, staged_at, 5);
    assert_eq!(actor.unreplicated_since(), Some(ts(staged_at)));

    rig.remote.cut_off.store(false, Ordering::SeqCst);
    rig.follow(&mut actor, staged_at + 60_000, 50);
    assert_eq!(actor.unreplicated_since(), None, "the replica has it");
}

/// A refusal before the first listing trips; a timeout does not; the first listing ends it.
#[test]
fn a_refusal_at_boot_trips_until_the_first_listing() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Denied {
            op: StoreOp::List,
            denial: crate::store::Denial::said("denied"),
        },
    );
    assert!(
        !actor.boot_judged(),
        "nothing is judged before the first boot attempt"
    );
    rig.tick(&mut actor, T0);
    assert_eq!(actor.trip(), Some(Trip::RefusedAtStart));
    assert!(!actor.boot_judged(), "a refusal is no judgment");
    rig.settle(&mut actor, T0 + 600_000);
    assert!(actor.boot_judged());
    assert!(actor.listed());
    assert_eq!(actor.trip(), None, "the first listing releases it");
}

/// The boot's sweep of open uploads is best effort: Go's published S3 policy does not allow
/// the call, so a replica that refuses it must still be listed, judged and released.
#[test]
fn a_refused_scratch_sweep_does_not_hold_the_boot() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    *rig.remote.scratch_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::Upload,
        denial: crate::store::Denial::said("denied"),
    });
    let boot = rig.tick(&mut actor, T0);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    assert!(actor.listed());
    assert_eq!(actor.trip(), None);
    assert!(actor.scratch_sweep_denied(), "it is reported");
    rig.settle(&mut actor, T0);
    assert!(actor.boot_judged());
}

/// A refused sweep is not asked again by the same process: the answer would be the same, and
/// each ask is a request and a log line.
#[test]
fn a_refused_scratch_sweep_is_not_asked_again() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    *rig.remote.scratch_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::Upload,
        denial: crate::store::Denial::said("denied"),
    });
    rig.tick(&mut actor, T0);
    let asked = rig.remote.scratch_calls.load(Ordering::SeqCst);
    assert_eq!(asked, 1);
    actor.rebuild();
    // Past every retry wait, so an ask the process made again would show.
    rig.settle(&mut actor, T0 + 600_000);
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), asked);
}

/// Only a refusal of the sweep is skipped, whatever the store said (the listing after it meets
/// the same refusal). The sweep failing for any other reason is the replica not answering, and
/// the boot tries again.
#[test]
fn only_a_refusal_of_the_scratch_sweep_is_skipped() {
    for (err, skipped) in [
        (transient(StoreOp::Upload), false),
        (
            StoreError::Denied {
                op: StoreOp::Upload,
                denial: crate::store::Denial::said("denied"),
            },
            true,
        ),
    ] {
        let mut rig = Rig::new();
        let mut actor = Actor::new(cfg());
        *rig.remote.scratch_error.lock().unwrap() = Some(err.clone());
        let boot = rig.tick(&mut actor, T0);
        assert_eq!(actor.scratch_sweep_denied(), skipped, "{err:?}: {boot:?}");
    }
}

#[test]
fn a_timeout_at_boot_is_no_refusal() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    rig.tick(&mut actor, T0);
    assert!(!actor.listed());
    assert_eq!(actor.trip(), None);
    assert!(
        !actor.boot_judged(),
        "one timeout says nothing about what the replica holds"
    );
}

/// A store that stays down does not hold the start for long: a run of failed attempts judges
/// the boot at the bound, counted from the run's first failure, and not a moment sooner.
#[test]
fn a_store_down_for_the_bound_judges_the_boot() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    for _ in 0..1_000 {
        rig.remote
            .inner
            .inject_failure(StoreOp::List, transient(StoreOp::List));
    }
    let bound = i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap();
    let seen = drive(&mut rig, &mut actor, T0, T0 + bound - 1);
    assert!(seen.len() > 1, "{seen:?}");
    assert!(!actor.boot_judged(), "{seen:?}");
    let tick = rig.tick(&mut actor, T0 + bound);
    assert!(actor.boot_judged(), "{tick:?}");
    assert!(!actor.listed());
    assert_eq!(actor.trip(), None);
}

/// The retry wait never carries the judgment past the bound: the tick is due at it.
#[test]
fn a_failing_boot_wakes_at_the_bound() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    for _ in 0..1_000 {
        rig.remote
            .inner
            .inject_failure(StoreOp::List, transient(StoreOp::List));
    }
    let bound = i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap();
    let seen = drive(&mut rig, &mut actor, T0, T0 + 2 * bound);
    let first_judged = seen.iter().position(|(at, _)| *at >= T0 + bound);
    assert!(first_judged.is_some(), "{seen:?}");
    let waits: Vec<i64> = seen.windows(2).map(|w| w[1].0 - w[0].0).collect();
    assert!(
        seen.iter().any(|(at, _)| *at == T0 + bound),
        "no tick at the bound: {seen:?} {waits:?}"
    );
}

/// A refusal ends the run: the bound is counted from the first failure after it.
#[test]
fn a_refusal_restarts_the_bound() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    let bound = i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap();
    rig.remote
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    rig.tick(&mut actor, T0);
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Denied {
            op: StoreOp::List,
            denial: crate::store::Denial::said("denied"),
        },
    );
    for _ in 0..1_000 {
        rig.remote
            .inner
            .inject_failure(StoreOp::List, transient(StoreOp::List));
    }
    let refused_at = T0 + bound;
    rig.tick(&mut actor, refused_at);
    assert!(!actor.boot_judged(), "a refusal holds");
    drive(&mut rig, &mut actor, refused_at + 1, refused_at + bound);
    assert!(!actor.boot_judged(), "the run began after the refusal");
    drive(
        &mut rig,
        &mut actor,
        refused_at + bound + 1,
        refused_at + 3 * bound,
    );
    assert!(actor.boot_judged());
}

/// A panicked attempt after a refusal is one more attempt that is no refusal: the refusal's
/// hold ends, and the bound is counted from the panic.
#[test]
fn a_panic_after_a_refusal_ends_its_hold_and_starts_the_bound() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    let bound = i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap();
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Denied {
            op: StoreOp::List,
            denial: crate::store::Denial::said("denied"),
        },
    );
    rig.tick(&mut actor, T0);
    assert_eq!(actor.trip(), Some(Trip::RefusedAtStart));
    let panicked_at = T0 + bound;
    let mut actor = actor.rebuilt();
    actor.note_boot_panicked(ts(panicked_at));
    assert_eq!(actor.trip(), None);
    let left = actor.judge_waiting_boot(ts(panicked_at + bound - 1));
    assert_eq!(left, Some(Duration::from_millis(1)));
    assert!(!actor.boot_judged(), "short of the bound");
    assert_eq!(actor.judge_waiting_boot(ts(panicked_at + bound)), None);
    assert!(actor.boot_judged());
}

/// The bound runs only while the replica is unlisted and no refusal is on: each of the two
/// conditions alone ends it.
#[test]
fn the_bound_runs_only_while_unlisted_and_unrefused() {
    let since = Some(ts(T0));
    let mut actor = Actor::new(cfg());
    actor.kept.boot_failing_since = since;
    assert!(actor.boot_overdue_at().is_some(), "a run of failures is on");
    actor.kept.listed = true;
    assert!(actor.boot_overdue_at().is_none(), "listed ends it");
    actor.kept.listed = false;
    actor.kept.refused_at_boot = true;
    assert!(actor.boot_overdue_at().is_none(), "a refusal ends it");
}

/// A failure the boot raises on purpose, or one local error, judges nothing: the next attempt
/// lists the replica and may find another writer (the history that released writes, started
/// the `-exec` child, then stopped for another writer while the application ran on).
#[test]
fn a_local_failure_before_the_listing_does_not_release_a_start_another_writer_stops() {
    let mut rig = Rig::new();
    let mut first_run = Actor::new(cfg());
    rig.settle(&mut first_run, T0);
    let ours = first_run.staged().max(first_run.engine.reach.confirmed());
    super::second_writer::put_foreign(&rig, ours.unwrap().next().unwrap().get());
    let mut actor = Actor::new(cfg());
    rig.staging
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    let first = rig.tick(&mut actor, T0 + 1_000);
    assert!(
        !matches!(event(&first), Some(Event::Booted { .. })),
        "{first:?}"
    );
    assert!(!actor.boot_judged(), "attempt 1 failed locally: {first:?}");
    let mut now = T0 + 1_000;
    for _ in 0..50 {
        now += 100;
        let tick = rig.tick(&mut actor, now);
        let stopped = matches!(tick, Tick::Stopped(_))
            || matches!(actor.phase(), Phase::Stopped(StopCause::OtherWriter));
        if stopped {
            return;
        }
        assert!(!actor.boot_judged(), "released before it decided: {tick:?}");
    }
    panic!("attempt 2 never decided");
}

/// After the first listing a refusal is an ordinary degraded state: no refusal trip, and no
/// trip for how long it lasts.
#[test]
fn a_refusal_after_the_first_listing_trips_nothing() {
    let (mut rig, mut actor) = {
        let mut rig = Rig::new();
        let mut actor = Actor::new(cfg());
        rig.settle(&mut actor, T0);
        (rig, actor)
    };
    for _ in 0..1_000 {
        rig.remote.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Denied {
                op: StoreOp::Upload,
                denial: crate::store::Denial::said("denied"),
            },
        );
    }
    rig.commit(2);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + BOUND - 1_000);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
    let seen = drive(
        &mut rig,
        &mut actor,
        T0 + BOUND - 1_000,
        T0 + BOUND + 60_000,
    );
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// A stop trips at once; the end of a drain does not.
#[test]
fn an_unsafe_stop_trips_and_a_drain_does_not() {
    let (_rig, mut actor) = caught_up();
    actor.fault(Task::Upload, Fault::RemoteAheadOfLocal, ts(T0 + 10));
    assert_eq!(actor.trip(), Some(Trip::Stopped(StopCause::OtherWriter)));

    let (mut rig, mut actor) = caught_up();
    remote_down(&rig, 1_000);
    rig.commit(2);
    actor.begin_shutdown(ts(T0 + 10));
    rig.follow(&mut actor, T0 + 10, 20);
    assert_eq!(actor.phase(), Phase::Stopped(StopCause::Shutdown));
    assert!(
        !matches!(actor.trip(), Some(Trip::Stopped(_))),
        "{:?}",
        actor.trip()
    );
}

/// A boot is judged once it has listed the replica and decided how to start, not once the
/// snapshot it asked for is staged (`docs/decisions/D201.md`): the snapshot is still owed, and a
/// stop it finds later is an ordinary stop.
#[test]
fn a_boot_is_judged_once_it_decides_not_once_its_snapshot_is_staged() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0);
    assert!(
        matches!(
            event(&boot),
            Some(Event::Booted {
                cause: Some(SnapshotCause::FirstSync)
            })
        ),
        "{boot:?}"
    );
    assert!(actor.listed());
    assert_eq!(actor.pending_snapshot(), Some(SnapshotCause::FirstSync));
    assert!(actor.boot_judged(), "judged with its snapshot still owed");
}

/// A boot that timed out once, then listed, still waits for its snapshot; a snapshot step
/// that fails is a try, and judges the boot.
#[test]
fn a_failed_boot_snapshot_judges_the_boot_and_an_earlier_timeout_does_not() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    rig.tick(&mut actor, T0);
    assert!(!actor.boot_judged(), "one timeout judges nothing");
    rig.staging.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::StorageFull,
        },
    );
    let boot = rig.tick(&mut actor, T0 + 1_000);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    let failed = rig.tick(&mut actor, T0 + 1_000);
    assert!(actor.pending_snapshot().is_some(), "{failed:?}");
    assert!(actor.boot_judged(), "the snapshot was tried");
}
