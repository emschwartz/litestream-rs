//! A TRUNCATE a reader blocks, again and again: what it writes, when it is asked for again, and
//! what health says of it (`docs/decisions/D391.md`).

use super::*;
use crate::fault::STALLED_AFTER;
use crate::source::{CheckpointCall, CheckpointEffect, CheckpointScript};
use crate::{DegradedCause, Stall};

const INTERVAL: i64 = 60_000;

/// An actor over the TRUNCATE threshold at its first frame.
fn over_the_threshold(interval: Option<Duration>) -> (Rig, Actor) {
    let mut config = cfg();
    config.checkpoint = CheckpointConfig {
        interval,
        min_pages: None,
        truncate_pages: Some(nz(1)),
    };
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    (rig, actor)
}

const fn script(busy: bool) -> CheckpointScript {
    CheckpointScript {
        busy,
        effect: CheckpointEffect::Backfill(1),
    }
}

/// Runs to rest at `now` with a reader that holds back every checkpoint; returns the blocked
/// TRUNCATEs it saw.
fn blocked(rig: &mut Rig, actor: &mut Actor, now: i64) -> usize {
    // One PASSIVE and one TRUNCATE a round, with room to spare.
    for _ in 0..16 {
        rig.ck.script(script(true));
    }
    let ticks = rig.settle(actor, now);
    rig.ck.clear_scripts();
    truncates(&ticks, true)
}

fn truncates(ticks: &[Tick], was_busy: bool) -> usize {
    ticks
        .iter()
        .filter(|tick| {
            matches!(
                event(tick),
                Some(Event::Checkpointed { mode: CheckpointMode::Truncate, busy }) if *busy == was_busy
            )
        })
        .count()
}

fn bumps(rig: &Rig) -> usize {
    rig.ck
        .calls()
        .iter()
        .filter(|call| **call == CheckpointCall::BumpSeq)
        .count()
}

/// With no commit of the application's, a blocked TRUNCATE is asked for once an interval and
/// writes nothing after the first, however long the reader stays.
#[test]
fn a_blocked_truncate_on_an_idle_database_writes_nothing_more() {
    let (mut rig, mut actor) = over_the_threshold(Some(Duration::from_secs(60)));
    rig.commit(2);
    assert_eq!(blocked(&mut rig, &mut actor, T0 + 1), 1);
    let (wrote, staged) = (bumps(&rig), actor.staged());
    for round in 1..=20 {
        let now = T0 + 1 + round * INTERVAL;
        assert_eq!(blocked(&mut rig, &mut actor, now), 1, "round {round}");
    }
    assert_eq!(bumps(&rig), wrote, "no frame of the engine's own");
    assert_eq!(actor.staged(), staged, "no file");
}

/// The counter that tells an older copy of the database (D214) still moves while the
/// application commits under a held reader: one step an interval, as before.
#[test]
fn a_blocked_truncate_after_a_commit_still_moves_the_counter() {
    let (mut rig, mut actor) = over_the_threshold(Some(Duration::from_secs(60)));
    rig.commit(2);
    blocked(&mut rig, &mut actor, T0 + 1);
    for round in 1..=5 {
        let wrote = bumps(&rig);
        rig.commit(3);
        let now = T0 + 1 + round * INTERVAL;
        assert_eq!(blocked(&mut rig, &mut actor, now), 1, "round {round}");
        assert_eq!(bumps(&rig), wrote + 1, "round {round}");
    }
}

/// The reader goes and nothing is written: the next interval's TRUNCATE empties the WAL.
#[test]
fn an_idle_database_is_truncated_once_the_reader_goes() {
    let (mut rig, mut actor) = over_the_threshold(Some(Duration::from_secs(60)));
    rig.commit(2);
    for round in 0..4 {
        blocked(&mut rig, &mut actor, T0 + 1 + round * INTERVAL);
    }
    let restarts = rig.wal.restarts();
    let ticks = rig.settle(&mut actor, T0 + 1 + 4 * INTERVAL);
    assert_eq!(truncates(&ticks, false), 1, "{ticks:?}");
    assert!(rig.wal.restarts() > restarts);
}

/// The same with a commit after the reader goes.
#[test]
fn a_written_database_is_truncated_once_the_reader_goes() {
    let (mut rig, mut actor) = over_the_threshold(Some(Duration::from_secs(60)));
    rig.commit(2);
    for round in 0..4 {
        blocked(&mut rig, &mut actor, T0 + 1 + round * INTERVAL);
    }
    rig.commit(3);
    let restarts = rig.wal.restarts();
    rig.settle(&mut actor, T0 + 1 + 4 * INTERVAL);
    assert!(rig.wal.restarts() > restarts);
    assert_eq!(actor.staged(), actor.replicated());
}

/// Blocked as often as a stall takes, the checkpoint task reports readers; the report keeps no
/// restore point, and ends with the TRUNCATE that succeeds.
#[test]
fn a_truncate_blocked_often_is_a_stall_until_one_succeeds() {
    let (mut rig, mut actor) = over_the_threshold(Some(Duration::from_secs(60)));
    rig.commit(2);
    let mut now = T0 + 1;
    for n in 1..=STALLED_AFTER.get() {
        assert_eq!(actor.degraded(Task::Checkpoint), None, "before {n}");
        assert_eq!(blocked(&mut rig, &mut actor, now), 1);
        now += INTERVAL;
    }
    let degraded = actor.degraded(Task::Checkpoint).expect("a stall");
    assert_eq!(degraded.cause, DegradedCause::Stalled(Stall::ReadersHeld));
    assert_eq!(degraded.retries, STALLED_AFTER.get());
    assert_eq!(degraded.since, ts(T0 + 1));
    assert_eq!(actor.kept_restore_point(), None);
    assert_eq!(actor.trip(), None);
    rig.settle(&mut actor, now);
    assert_eq!(actor.degraded(Task::Checkpoint), None);
}

/// A reader that holds back the backlog copy, with more frames waiting than one barrier may
/// copy, holds the TRUNCATE back as surely as one SQLite reports blocked: as often as a stall
/// takes, the checkpoint task reports readers, and the barrier's PASSIVE never runs over that
/// backlog (docs/decisions/D447.md).
#[test]
fn a_reader_holding_the_backlog_copy_back_is_a_stall() {
    let mut config = cfg();
    config.checkpoint = CheckpointConfig {
        interval: Some(Duration::from_secs(60)),
        min_pages: Some(nz(1)),
        truncate_pages: Some(nz(1)),
    };
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    for _ in 0..70 {
        rig.commit(2);
    }
    let before = rig.ck.calls().len();
    let mut now = T0 + 1;
    for n in 1..=STALLED_AFTER.get() {
        assert_eq!(actor.degraded(Task::Checkpoint), None, "before {n}");
        for _ in 0..16 {
            rig.ck.script(script(true));
        }
        rig.settle(&mut actor, now);
        rig.ck.clear_scripts();
        now += INTERVAL;
    }
    let degraded = actor.degraded(Task::Checkpoint).expect("a stall");
    assert_eq!(degraded.cause, DegradedCause::Stalled(Stall::ReadersHeld));
    assert_eq!(degraded.retries, STALLED_AFTER.get());
    let held = rig.ck.calls().get(before..).unwrap_or_default();
    assert!(
        !held.contains(&CheckpointCall::Checkpoint(CheckpointMode::Passive)),
        "{held:?}"
    );
    rig.settle(&mut actor, now);
    assert_eq!(actor.degraded(Task::Checkpoint), None);
}

/// With the interval off, a blocked TRUNCATE is asked for again at the next commit and not
/// before, as it always was.
#[test]
fn with_no_interval_a_blocked_truncate_waits_for_a_commit() {
    let (mut rig, mut actor) = over_the_threshold(None);
    rig.commit(2);
    assert_eq!(blocked(&mut rig, &mut actor, T0 + 1), 1);
    let idle = rig.settle(&mut actor, T0 + 10 * INTERVAL);
    assert_eq!(truncates(&idle, false) + truncates(&idle, true), 0);
    let restarts = rig.wal.restarts();
    rig.commit(3);
    rig.settle(&mut actor, T0 + 11 * INTERVAL);
    assert!(rig.wal.restarts() > restarts);
}
