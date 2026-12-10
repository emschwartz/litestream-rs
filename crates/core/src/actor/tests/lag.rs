//! The fail-stop clock and its trips, as the actor feeds them (`crate::failstop`,
//! `actor::lag`): the clock starts at the oldest pending staged file and survives a restart,
//! the probe at the bound, clearing at zero age, and the refusal at boot.

use super::*;
use crate::actor::lag::BOOT_UNDECIDED_BOUND;
use crate::failstop::{MaxUnreplicatedAge, Trip};
use crate::source::{CheckpointEffect, CheckpointScript};
use crate::store::Denied;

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

/// A caught-up actor under the default responses, one commit staged at `T0 + 10` that the
/// replica refuses `failures` times.
fn lagging(failures: usize) -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    remote_down(&rig, failures);
    rig.commit(2);
    rig.tick(&mut actor, T0 + 10);
    (rig, actor)
}

/// Nothing off the replica: no clock, no trip.
#[test]
fn a_caught_up_engine_has_no_clock_and_no_trip() {
    let (_rig, actor) = caught_up();
    assert_eq!(actor.unreplicated_since(), None);
    assert_eq!(actor.trip(), None);
}

/// A replica that keeps refusing: the probe at the bound fails and trips at the bound itself,
/// not at the retry after it (511 s, then 811 s).
#[test]
fn a_store_down_past_the_bound_trips_at_the_probe() {
    let (mut rig, mut actor) = lagging(1_000);
    let since = actor.unreplicated_since().expect("the clock runs");
    assert!(since.unix_millis() <= T0 + 10, "{since:?}");
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 10 + BOUND + 60_000);
    let tripped = first_trip(&seen).expect("trips");
    assert_eq!(
        tripped,
        since.unix_millis() + BOUND,
        "the probe runs at the bound: {seen:?}"
    );
    assert_eq!(actor.trip(), Some(Trip::UnreplicatedTooLong { since }));
}

/// The store heals while the engine waits out a long retry (the last failure at 511 s, the
/// next retry at 811 s): the probe at 600 s succeeds and nothing trips.
#[test]
fn a_heal_inside_the_backoff_is_found_by_the_probe_and_never_trips() {
    let (mut rig, mut actor) = lagging(10);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 10 + BOUND + 400_000);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
    assert_eq!(actor.unreplicated_since(), None, "caught up at the probe");
}

/// One failed upload is not a trip, however long the clock has run when it fails.
#[test]
fn a_failure_before_the_bound_never_trips() {
    let (mut rig, mut actor) = lagging(1);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 10 + 2 * BOUND);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// A trip for age clears when the age is zero again, and only then: ten failures up to 511 s,
/// the probe at 600 s fails and trips, the retry after it lands.
#[test]
fn a_trip_for_age_clears_once_caught_up() {
    let (mut rig, mut actor) = lagging(11);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 10 + BOUND + 1_000);
    assert!(actor.trip().is_some(), "{seen:?}");
    let seen = drive(&mut rig, &mut actor, T0 + BOUND + 2_000, T0 + 2 * BOUND);
    assert_eq!(seen.last().map(|(_, trip)| *trip), Some(None), "{seen:?}");
    assert_eq!(actor.unreplicated_since(), None);
}

/// The clock starts at the oldest pending staged file's stamp, which a restart does not
/// reset: a crash loop with a lifetime shorter than the bound still trips.
#[test]
fn a_crash_loop_does_not_reset_the_clock() {
    let (mut rig, mut actor) = lagging(10_000);
    let since = actor.unreplicated_since().expect("the clock runs");
    let life = 240_000;
    let mut now = T0 + 10;
    let mut tripped = None;
    for _ in 0..5 {
        let seen = drive(&mut rig, &mut actor, now, now + life);
        if let Some(at) = first_trip(&seen) {
            tripped = Some(at);
            break;
        }
        now += life;
        actor = Actor::new(go_like());
        rig.tick(&mut actor, now);
        assert_eq!(
            actor.unreplicated_since(),
            Some(since),
            "the restart keeps the clock"
        );
    }
    let at = tripped.expect("the crash loop trips");
    assert!(at <= since.unix_millis() + BOUND + life, "{at}");
}

/// A snapshot the engine owes for a finding of commits the staged files lack keeps the clock
/// when the replica has caught up with the staged files: the commit may be in the database
/// file only. Here a commit is staged and refused by the replica, a power loss takes it from
/// the database along with the whole WAL (the boot owes a `LocalRewound` snapshot), and staging
/// refuses that snapshot while the replica takes the staged file. With no WAL frame past the
/// synced position and no pending file, only the snapshot owed holds the clock.
#[test]
fn a_snapshot_owed_after_a_rewind_keeps_the_lag_once_the_replica_has_the_files() {
    let (mut rig, _stopped) = lagging(1);
    rig.wal.lose_frames_from(0);
    for _ in 0..1_000 {
        rig.staging.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::StorageFull,
            },
        );
    }
    let mut actor = Actor::new(go_like());
    let seen = drive(&mut rig, &mut actor, T0 + 20, T0 + 30_000);
    let newest = Rig::files(&rig.remote, Level::ZERO)
        .last()
        .map(|file| file.key.range().max().get());
    assert_eq!(newest, Some(4), "the replica has the staged file: {seen:?}");
    assert!(
        matches!(
            actor.pending_snapshot(),
            Some(SnapshotCause::LocalRewound { .. })
        ),
        "{:?}",
        actor.pending_snapshot()
    );
    assert!(actor.unreplicated_since().is_some(), "{seen:?}");
}

/// A refusal before the first listing trips; a timeout does not; the first listing ends it.
#[test]
fn a_refusal_at_boot_trips_until_the_first_listing() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Denied {
            op: StoreOp::List,
            why: Denied::ClockSkew,
        },
    );
    assert!(
        !actor.boot_judged(),
        "nothing is judged before the first boot attempt"
    );
    rig.tick(&mut actor, T0);
    assert_eq!(actor.trip(), Some(Trip::RefusedAtStart(Denied::ClockSkew)));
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
    let mut actor = Actor::new(go_like());
    *rig.remote.scratch_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::Upload,
        why: Denied::Permission,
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
    let mut actor = Actor::new(go_like());
    *rig.remote.scratch_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::Upload,
        why: Denied::Permission,
    });
    rig.tick(&mut actor, T0);
    let asked = rig.remote.scratch_calls.load(Ordering::SeqCst);
    assert_eq!(asked, 1);
    actor.rebuild();
    // Past every retry wait, so an ask the process made again would show.
    rig.settle(&mut actor, T0 + 600_000);
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), asked);
}

/// Only a policy's refusal of the sweep is skipped. The sweep failing for any other reason
/// is the replica not answering, and the boot tries again; a refusal about the host or the
/// credentials is a refusal at boot, as before.
#[test]
fn only_a_permission_refusal_of_the_scratch_sweep_is_skipped() {
    for err in [
        transient(StoreOp::Upload),
        StoreError::Denied {
            op: StoreOp::Upload,
            why: Denied::ClockSkew,
        },
        StoreError::Denied {
            op: StoreOp::Upload,
            why: Denied::Credentials,
        },
    ] {
        let mut rig = Rig::new();
        let mut actor = Actor::new(go_like());
        *rig.remote.scratch_error.lock().unwrap() = Some(err.clone());
        let boot = rig.tick(&mut actor, T0);
        assert!(
            !matches!(event(&boot), Some(Event::Booted { .. })),
            "{err:?}: {boot:?}"
        );
        assert!(!actor.scratch_sweep_denied(), "{err:?}");
        assert!(!actor.listed(), "{err:?}");
    }
}

#[test]
fn a_timeout_at_boot_is_no_refusal() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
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
    let mut actor = Actor::new(go_like());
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
    let mut actor = Actor::new(go_like());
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
    let mut actor = Actor::new(go_like());
    let bound = i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap();
    rig.remote
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    rig.tick(&mut actor, T0);
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Denied {
            op: StoreOp::List,
            why: Denied::Permission,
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

/// The bound runs only while the replica is unlisted and no refusal is on: each of the two
/// conditions alone ends it.
#[test]
fn the_bound_runs_only_while_unlisted_and_unrefused() {
    let since = Some(ts(T0));
    let mut actor = Actor::new(go_like());
    actor.kept.boot_failing_since = since;
    assert!(actor.boot_overdue_at().is_some(), "a run of failures is on");
    actor.kept.listed = true;
    assert!(actor.boot_overdue_at().is_none(), "listed ends it");
    actor.kept.listed = false;
    actor.kept.refused_at_boot = Some(Denied::Permission);
    assert!(actor.boot_overdue_at().is_none(), "a refusal ends it");
}

/// A failure the boot raises on purpose, or one local error, judges nothing: the next attempt
/// lists the replica and may find another writer (the history that released writes, started
/// the `-exec` child, then stopped for another writer while the application ran on).
#[test]
fn a_local_failure_before_the_listing_does_not_release_a_start_another_writer_stops() {
    let mut rig = Rig::new();
    let mut first_run = Actor::new(go_like());
    rig.settle(&mut first_run, T0);
    let ours = first_run.staged().max(first_run.engine.reach.confirmed());
    super::second_writer::put_foreign(&rig, ours.unwrap().next().unwrap().get());
    let mut actor = Actor::new(go_like());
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

/// After the first listing a refusal is an ordinary degraded state: no refusal trip, only the
/// age, at the bound.
#[test]
fn a_refusal_after_the_first_listing_is_only_age() {
    let (mut rig, mut actor) = {
        let mut rig = Rig::new();
        let mut actor = Actor::new(go_like());
        rig.settle(&mut actor, T0);
        (rig, actor)
    };
    for _ in 0..1_000 {
        rig.remote.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Denied {
                op: StoreOp::Upload,
                why: Denied::Credentials,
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
    assert!(
        matches!(
            seen.last().and_then(|(_, trip)| *trip),
            Some(Trip::UnreplicatedTooLong { .. })
        ),
        "{seen:?}"
    );
}

/// A stop trips at once; the end of a drain does not.
#[test]
fn an_unsafe_stop_trips_and_a_drain_does_not() {
    let (mut rig, mut actor) = caught_up();
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Denied {
            op: StoreOp::Upload,
            why: Denied::Credentials,
        },
    );
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    assert_eq!(
        actor.trip(),
        Some(Trip::Stopped(StopCause::StoreDenied(Denied::Credentials)))
    );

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

/// Maintenance failing for longer than the bound with uploads landing never trips.
#[test]
fn a_maintenance_fault_never_trips() {
    let (mut rig, mut actor) = {
        let mut rig = Rig::new();
        let mut actor = Actor::new(go_like());
        rig.settle(&mut actor, T0);
        (rig, actor)
    };
    for _ in 0..1_000 {
        rig.remote
            .inner
            .inject_failure(StoreOp::List, transient(StoreOp::List));
    }
    let mut now = T0;
    let mut degraded = false;
    for n in 2..40 {
        now += 60_000;
        rig.commit(n);
        drive(&mut rig, &mut actor, now, now + 50_000);
        degraded |= actor.degraded(Task::Maintenance).is_some();
        assert_eq!(actor.degraded(Task::Upload), None, "uploads land");
        assert_eq!(actor.trip(), None, "at {now}");
    }
    assert!(degraded, "maintenance kept failing");
}

/// The bound below five minutes is refused.
#[test]
fn the_bound_is_at_least_the_backoff_cap() {
    assert_eq!(MaxUnreplicatedAge::new(Duration::from_secs(299)), None);
    assert!(MaxUnreplicatedAge::new(Duration::from_secs(300)).is_some());
}

/// A caught-up actor whose replica refuses every upload from now on, and the same page 1 the
/// last commit wrote committed again: a transaction that changes nothing, as the driver's start
/// and the frame after a checkpoint are.
fn a_no_op_pending() -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    remote_down(&rig, 10_000);
    rig.commit(1);
    rig.tick(&mut actor, T0 + 10);
    (rig, actor)
}

/// A staged file that changes no page holds no commit of the application's: no clock, and
/// no trip however long the replica refuses it.
#[test]
fn a_file_that_changes_nothing_is_not_lag() {
    let (mut rig, mut actor) = a_no_op_pending();
    assert!(
        actor.staged() > actor.replicated(),
        "the no-op file is staged, not uploaded"
    );
    assert_eq!(actor.unreplicated_since(), None);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 2 * BOUND);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// The same file still pending when the process restarts: the boot finds it changes nothing
/// against the files before it, so a crash loop with the store down and the application idle
/// never trips.
#[test]
fn a_file_that_changes_nothing_is_not_lag_after_a_restart() {
    let (mut rig, _) = a_no_op_pending();
    let mut actor = Actor::new(go_like());
    let seen = drive(&mut rig, &mut actor, T0 + 60_000, T0 + 2 * BOUND);
    assert!(actor.booted());
    assert!(actor.staged() > actor.replicated());
    assert_eq!(actor.unreplicated_since(), None);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// A commit after the no-op file is lag again, dated from that commit's file.
#[test]
fn a_commit_after_a_file_that_changes_nothing_is_lag() {
    let (mut rig, mut actor) = a_no_op_pending();
    rig.commit(2);
    rig.settle(&mut actor, T0 + 1_000);
    let since = actor
        .unreplicated_since()
        .expect("the commit is off the replica");
    assert!(since.unix_millis() >= T0 + 10, "{since:?}");
}

/// An operator's snapshot taken while nothing is off the replica holds nothing the replica
/// lacks: no clock while the replica refuses it.
#[test]
fn an_operator_snapshot_while_caught_up_is_not_lag() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    remote_down(&rig, 10_000);
    actor.request_snapshot();
    rig.tick(&mut actor, T0 + 10);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged, not uploaded"
    );
    assert_eq!(actor.unreplicated_since(), None);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 2 * BOUND);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// A snapshot for a doubt alone, staged while an earlier commit's file still waits for the
/// replica and the WAL holds nothing past that file, holds no commit the file does not. Here
/// the commit's first upload is refused, the operator asks for a snapshot meanwhile, the
/// commit's file lands, and then the replica refuses every upload: the clock stops when the
/// commit lands, and the snapshot kept off the replica past the bound trips nothing.
#[test]
fn an_operator_snapshot_behind_a_pending_commit_is_not_lag() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(ActorConfig {
        upload: UploadConfig {
            files_per_tick: Some(nz(1)),
            ..go_like().upload
        },
        ..go_like()
    });
    rig.settle(&mut actor, T0);
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    rig.commit(2);
    rig.tick(&mut actor, T0 + 10);
    let commit = actor.staged();
    assert!(
        commit > actor.replicated(),
        "the commit waits for the replica"
    );
    actor.request_snapshot();
    rig.tick(&mut actor, T0 + 20);
    assert!(actor.staged() > commit, "the snapshot is staged");
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    let mut now = T0 + 30;
    while actor.replicated() < commit && now < T0 + BOUND / 2 {
        rig.tick(&mut actor, now);
        now += 1_000;
    }
    assert_eq!(actor.replicated(), commit, "the commit's file landed alone");
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let seen = drive(&mut rig, &mut actor, now, now + 2 * BOUND);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is still off the replica"
    );
    assert_eq!(actor.unreplicated_since(), None);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// An operator's snapshot staged while caught up holds no commit. A restart whose boot takes a
/// snapshot of its own (the WAL restarted while the engine was down) must still find the older
/// one quiet: dated by its stamp it would, after a long pause, trip for age over a replica that
/// holds every commit.
#[test]
fn a_quiet_snapshot_stays_quiet_across_a_restart_that_takes_a_snapshot() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    remote_down(&rig, 10_000);
    actor.request_snapshot();
    rig.tick(&mut actor, T0 + 10);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged, not uploaded"
    );
    rig.wal.force_restart();
    let mut actor = Actor::new(go_like());
    let later = T0 + 2 * BOUND;
    rig.tick(&mut actor, later);
    assert!(actor.booted());
    assert_eq!(
        actor.unreplicated_since(),
        None,
        "the boot found the earlier snapshot quiet"
    );
    assert_eq!(actor.trip(), None);
}

/// A boot is judged once it has listed the replica and decided how to start, not once the
/// snapshot it asked for is staged (`docs/decisions/D201.md`): the snapshot is still owed, and a
/// stop it finds later is an ordinary stop.
#[test]
fn a_boot_is_judged_once_it_decides_not_once_its_snapshot_is_staged() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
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
    let mut actor = Actor::new(go_like());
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

/// Only the tasks a commit passes through on its way to the replica count as failures for
/// the clock: a blocked checkpoint, a prune or maintenance never trips (the design's table).
#[test]
fn only_sync_and_upload_failures_count_for_the_clock() {
    let counts = Task::ALL.map(super::super::lag::carries_commits);
    assert_eq!(counts, [true, false, true, false, false]);
}

/// WAL frames the engine could not stage are lag, in the generation it synced and in a new
/// one after a restart.
#[test]
fn unstaged_wal_frames_are_lag_in_either_generation() {
    for restart in [false, true] {
        let mut rig = Rig::new();
        let mut actor = Actor::new(go_like());
        rig.settle(&mut actor, T0);
        assert_eq!(actor.unreplicated_since(), None);
        if restart {
            rig.wal.force_restart();
        }
        rig.commit(2);
        for _ in 0..100 {
            rig.staging.inner.inject_failure(
                StoreOp::Upload,
                StoreError::Transient {
                    op: StoreOp::Upload,
                    kind: ErrorKind::StorageFull,
                },
            );
        }
        rig.tick(&mut actor, T0 + 10);
        assert_eq!(actor.staged(), actor.replicated(), "nothing staged");
        assert!(
            actor.unreplicated_since().is_some(),
            "restart={restart}: the commit is off the replica"
        );
    }
}

/// An operator's snapshot that takes in a commit made since the last tick is lag: the commit
/// is in no other file.
#[test]
fn an_operator_snapshot_that_takes_a_new_commit_is_lag() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    remote_down(&rig, 10_000);
    rig.commit(2);
    actor.request_snapshot();
    rig.tick(&mut actor, T0 + 10);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged"
    );
    assert!(actor.unreplicated_since().is_some());
}

/// A writer that commits while every tick runs keeps something off the replica at the end
/// of each one, yet every commit lands a tick or two later. The clock is the oldest commit off
/// the replica now, not the start of that unbroken run: an upload that fails after twenty
/// minutes of it must not trip.
#[test]
fn a_steady_writer_whose_uploads_trail_by_a_tick_never_trips() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    let mut now = T0;
    for n in 0..120_u8 {
        now += 10_000;
        // Lands after the tick's own reads of the WAL end, before the clock's.
        let reads = if n % 2 == 0 { 2 } else { 1 };
        rig.wal.append_tx_before_read(
            reads,
            &[(pg(1), vec![n.wrapping_add(10); PS.bytes()])],
            nz(3),
        );
        rig.tick(&mut actor, now);
        assert!(
            actor.unreplicated_since().is_some(),
            "the run of lag is unbroken at {now}"
        );
    }
    assert!(
        actor.replicated().is_some_and(|txid| txid.get() > 50),
        "commits land: {:?}",
        actor.replicated()
    );
    let since = actor.unreplicated_since().expect("the clock runs");
    assert!(
        now - since.unix_millis() <= 60_000,
        "the clock dates from {since:?}, {} ms before the newest tick, though every older commit landed",
        now - since.unix_millis()
    );
    remote_down(&rig, 1_000);
    rig.commit(200);
    let seen = drive(&mut rig, &mut actor, now + 1, now + 60_000);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// A boot that finds the newest staged file unreadable owes a snapshot for that doubt, with no
/// synced position to say which WAL frames are staged. With every staged file on the replica,
/// the frames the WAL held then are not lag, nor is the snapshot of them, however long the
/// replica refuses it (`docs/decisions.md` D81).
#[test]
fn a_doubt_snapshot_at_boot_over_a_replicated_wal_is_not_lag() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    assert_eq!(actor.replicated(), actor.staged(), "caught up");
    tear(&rig, 5, flipped);
    let mut actor = Actor::new(go_like());
    let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
    remote_down(&rig, 10_000);
    let boot = rig.tick(&mut actor, again);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        })
    );
    let seen = drive(&mut rig, &mut actor, again, again + 2 * BOUND);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged, not uploaded"
    );
    assert_eq!(actor.unreplicated_since(), None);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// The same doubt while staging refuses the snapshot: before any snapshot is staged, only the
/// end the WAL had when the doubt was first observed says its frames are on the replica, so
/// they start no clock however long staging and the replica stay down.
#[test]
fn a_doubt_at_boot_over_a_replicated_wal_is_not_lag_before_its_snapshot() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    tear(&rig, 5, flipped);
    let mut actor = Actor::new(go_like());
    let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
    remote_down(&rig, 10_000);
    staging_down(&rig);
    let boot = rig.tick(&mut actor, again);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        })
    );
    let seen = drive(&mut rig, &mut actor, again, again + 2 * BOUND);
    assert!(
        actor.staged() <= actor.replicated(),
        "no snapshot was staged"
    );
    assert_eq!(actor.unreplicated_since(), None);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// The same doubt with a commit after the boot: that commit is lag, dated from when it was
/// first seen, and trips once it has stayed off the replica past the bound. Staging refuses
/// the snapshot, so only the baseline can tell the commit from the frames before it.
#[test]
fn a_commit_after_a_doubt_at_boot_is_lag() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    tear(&rig, 5, flipped);
    let mut actor = Actor::new(go_like());
    let again = first_bad_read(&mut rig, &mut actor, T0 + 2);
    remote_down(&rig, 10_000);
    staging_down(&rig);
    let boot = rig.tick(&mut actor, again);
    assert_eq!(
        event(&boot),
        Some(&Event::Booted {
            cause: Some(SnapshotCause::NewestStagedFileUnreadable)
        })
    );
    rig.tick(&mut actor, again + 1);
    assert_eq!(
        actor.unreplicated_since(),
        None,
        "the doubt alone is no lag"
    );
    rig.commit(9);
    let seen = drive(&mut rig, &mut actor, again + 1, again + 2 * BOUND);
    assert!(actor.unreplicated_since().is_some());
    assert!(first_trip(&seen).is_some(), "{seen:?}");
}

/// A wal-index that cannot be read says nothing new: frames the clock dated stay dated, not
/// forgotten, and not dated again from the next sighting.
#[test]
fn an_unreadable_wal_index_keeps_the_date_of_unstaged_frames() {
    let (mut rig, mut actor) = caught_up();
    rig.commit(9);
    // The sync's read fails; the clock's own read after it sees the frames.
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    rig.tick(&mut actor, T0 + 10);
    let since = actor.unreplicated_since().expect("the frames are dated");
    // Before the sync's retry: only the clock reads, and that read fails.
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    rig.tick(&mut actor, T0 + 20);
    assert_eq!(actor.unreplicated_since(), Some(since));
}

/// Staging refuses every write: no snapshot can stand in for the frames.
fn staging_down(rig: &Rig) {
    for _ in 0..10_000 {
        rig.staging
            .inner
            .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    }
}

/// The doubt baseline is for a doubt alone: a first boot owes the database's first copy, its
/// frames are lag from the boot, and a staging disk that never takes the snapshot trips.
#[test]
fn a_first_copy_that_never_stages_trips() {
    let mut rig = Rig::new();
    rig.commit(2);
    staging_down(&rig);
    let mut actor = Actor::new(go_like());
    let seen = drive(&mut rig, &mut actor, T0, T0 + BOUND + 60_000);
    assert!(first_trip(&seen).is_some(), "{seen:?}");
}

/// Nor is it for an engine with a synced position: a commit behind an operator's snapshot
/// request is lag, and trips when nothing can be staged.
#[test]
fn a_commit_behind_an_operator_snapshot_that_never_stages_trips() {
    let (mut rig, mut actor) = caught_up();
    actor.request_snapshot();
    rig.commit(9);
    staging_down(&rig);
    let seen = drive(&mut rig, &mut actor, T0 + 10, T0 + 10 + BOUND + 60_000);
    assert!(first_trip(&seen).is_some(), "{seen:?}");
}

/// A file that changes nothing staged on top of a pending commit does not hide it: the clock
/// keeps the commit's date.
#[test]
fn a_file_that_changes_nothing_on_top_of_a_commit_keeps_the_commit_dated() {
    let (mut rig, mut actor) = caught_up();
    remote_down(&rig, 10_000);
    rig.commit(7);
    rig.tick(&mut actor, T0 + 10);
    let since = actor
        .unreplicated_since()
        .expect("the commit is off the replica");
    rig.commit(7);
    rig.tick(&mut actor, T0 + 20);
    assert!(actor.staged() > actor.replicated());
    assert_eq!(actor.unreplicated_since(), Some(since));
}

/// A caught-up engine whose own checkpoint just wrote its bump frame, which no tick has synced.
fn after_its_own_bump() -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut config = go_like();
    config.checkpoint.interval = Some(Duration::from_secs(60));
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    // A PASSIVE that restarts nothing leaves the frame behind the synced position.
    rig.ck.script(CheckpointScript {
        busy: false,
        effect: CheckpointEffect::Nothing,
    });
    let tick = rig.tick(&mut actor, T0 + 61_000);
    assert!(
        matches!(event(&tick), Some(Event::Checkpointed { .. })),
        "{tick:?}"
    );
    (rig, actor)
}

/// The frame the engine's own checkpoint writes holds no commit of the application's. A pause
/// past the bound between that checkpoint and the tick that would sync it, then a failed sync,
/// must not trip: the replica holds every commit.
#[test]
fn the_engines_own_bump_frame_is_not_lag_across_a_long_pause() {
    let (mut rig, mut actor) = after_its_own_bump();
    staging_down(&rig);
    let seen = drive(
        &mut rig,
        &mut actor,
        T0 + 61_000 + 2 * BOUND,
        T0 + 61_000 + 3 * BOUND,
    );
    assert_eq!(actor.unreplicated_since(), None, "{seen:?}");
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// The frame stays the engine's own across a rebuild: the rebuilt engine boots at the same
/// synced position, and the frame past it is the one the checkpoint wrote, not a commit first
/// seen at the boot. Neither a staging disk that refuses it nor a replica that refuses the file
/// it becomes may trip.
#[test]
fn the_engines_own_bump_frame_is_not_lag_after_a_rebuild() {
    for staging in [true, false] {
        let (mut rig, mut actor) = after_its_own_bump();
        actor.rebuild();
        if staging {
            staging_down(&rig);
        } else {
            remote_down(&rig, 10_000);
        }
        let seen = drive(&mut rig, &mut actor, T0 + 62_000, T0 + 62_000 + 2 * BOUND);
        assert_eq!(first_trip(&seen), None, "staging down {staging}: {seen:?}");
    }
}

/// An operator's snapshot taken while only the engine's own bump frame is past the synced
/// position holds no commit the replica lacks: a replica that refuses it past the bound must not
/// trip (fresh swarm seed 0x42598fefb0c5d1ee).
#[test]
fn an_operator_snapshot_of_the_engines_own_bump_frame_is_not_lag() {
    let (mut rig, mut actor) = after_its_own_bump();
    actor.request_snapshot();
    remote_down(&rig, 10_000);
    let seen = drive(&mut rig, &mut actor, T0 + 62_000, T0 + 62_000 + 2 * BOUND);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}

/// Only a PASSIVE that restarted nothing proves the frame at the WAL's end is the engine's own.
/// A PASSIVE overtaken at its bump by another writer does not: a commit of the application's
/// that lands while it runs, at whichever wal-index read of the tick, is dated at once.
#[test]
fn a_commit_landing_during_an_overtaken_passive_is_dated() {
    let mut checkpointed = 0;
    for read in 1..=6 {
        let mut rig = Rig::new();
        let mut config = go_like();
        config.checkpoint.interval = Some(Duration::from_secs(60));
        let mut actor = Actor::new(config);
        rig.settle(&mut actor, T0);
        commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
        rig.ck.inject(SourceOp::BumpSeq, SourceError::Busy);
        rig.wal
            .append_tx_before_read(read, &[(pg(1), vec![9; PS.bytes()])], nz(3));
        let tick = rig.tick(&mut actor, T0 + 61_000);
        // A commit that lands before the checkpoint's own reads makes it a fault instead.
        if matches!(event(&tick), Some(Event::Checkpointed { .. })) {
            checkpointed += 1;
            assert!(
                actor.unreplicated_since().is_some(),
                "read {read}: {tick:?}"
            );
        }
    }
    assert!(
        checkpointed >= 4,
        "the checkpoint ran in {checkpointed} cases"
    );
}

/// A commit that lands after the bump frame is still lag.
#[test]
fn a_commit_after_the_engines_own_bump_frame_is_lag() {
    let (mut rig, mut actor) = after_its_own_bump();
    rig.commit(3);
    staging_down(&rig);
    let seen = drive(&mut rig, &mut actor, T0 + 62_000, T0 + 62_000 + 2 * BOUND);
    assert!(first_trip(&seen).is_some(), "{seen:?}");
}

/// An operator's snapshot that takes in a commit made after the engine's own bump frame is lag:
/// the snapshot starts from the position the bump was written over, but ends past the bump, so
/// it holds the commit, which is in no other file.
#[test]
fn an_operator_snapshot_of_a_commit_after_the_engines_own_bump_frame_is_lag() {
    let (mut rig, mut actor) = after_its_own_bump();
    rig.commit(3);
    actor.request_snapshot();
    remote_down(&rig, 10_000);
    let seen = drive(&mut rig, &mut actor, T0 + 62_000, T0 + 62_000 + 2 * BOUND);
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged"
    );
    assert!(first_trip(&seen).is_some(), "{seen:?}");
}

/// An operator's snapshot staged under a wal-index reset ahead of the WAL header, where the
/// position is the one the snapshot before it left under the same reset, holds no commit that
/// snapshot did not: a commit after a reset writes a new header, so the same header and offset
/// say none came. The step ends unproven (`crate::sync::StepEnd::Unproven`), not through, and it
/// is still quiet: dated by its stamp, a long pause with the replica down tripped over a replica
/// that held every commit (nightly seed 0x126d6ded44c6).
#[test]
fn an_operator_snapshot_under_the_same_reset_index_is_not_lag() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(go_like());
    rig.settle(&mut actor, T0);
    // Committed and backfilled before the reset: the generation's snapshot takes it in.
    rig.commit(2);
    let salts = rig.wal.salts();
    let next = Salts {
        salt1: salts.salt1.wrapping_add(1),
        salt2: 77,
    };
    rig.wal.script_committed(Some(
        CommittedRead::new(lsr_wal::CommittedEnd::new(0, next, PS), 0, rig.wal.epoch()).unwrap(),
    ));
    rig.settle(&mut actor, T0 + 10);
    assert_eq!(
        actor.replicated(),
        actor.staged(),
        "the generation's snapshot landed"
    );
    assert_eq!(actor.unreplicated_since(), None);
    remote_down(&rig, 10_000);
    let landed = actor.staged();
    actor.request_snapshot();
    let mut ticks = Vec::new();
    while actor.staged() == landed && ticks.len() < 10 {
        ticks.push(rig.tick(&mut actor, T0 + 1_000));
    }
    assert!(
        actor.staged() > actor.replicated(),
        "the snapshot is staged, not uploaded: {ticks:?}"
    );
    assert_eq!(actor.unreplicated_since(), None);
    let seen = drive(&mut rig, &mut actor, T0 + 1_000, T0 + 2 * BOUND);
    assert_eq!(first_trip(&seen), None, "{seen:?}");
}
