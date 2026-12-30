//! The local course (`crate::actor` `local`): a process that starts while the replica
//! cannot be listed stages and checkpoints from local state once staging and the WAL agree,
//! uploads nothing, and is replaced whole by the boot that lists the replica.

use super::second_writer::put_foreign;
use super::*;
use crate::actor::lag::BOOT_UNDECIDED_BOUND;
use crate::actor::local::LocalTry;
use crate::actor::parts::Course;
use crate::source::{CheckpointEffect, CheckpointScript};

pub(super) fn bound() -> i64 {
    i64::try_from(BOOT_UNDECIDED_BOUND.as_millis()).unwrap()
}

pub(super) fn down(rig: &Rig) {
    *rig.remote.scratch_error.lock().unwrap() = Some(transient(StoreOp::List));
}

fn up(rig: &Rig) {
    *rig.remote.scratch_error.lock().unwrap() = None;
}

/// [`go_like`] with a checkpoint as soon as the WAL holds two frames.
fn checkpointing() -> ActorConfig {
    ActorConfig {
        checkpoint: CheckpointConfig {
            interval: None,
            min_pages: NonZeroU32::new(2),
            truncate_pages: None,
        },
        ..cfg()
    }
}

pub(super) fn run(rig: &mut Rig, actor: &mut Actor, from: i64, until: i64) -> Vec<Tick> {
    let mut seen = Vec::new();
    let mut now = from;
    for _ in 0..10_000 {
        if now > until {
            return seen;
        }
        let tick = rig.tick(actor, now);
        now = match next_of(&tick) {
            Some(Next::Now) => now,
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::OnWalChange) | None => until.saturating_add(1),
        };
        seen.push(tick);
    }
    panic!("never reached {until}: {:?}", seen.last());
}

/// Page 1 of every state the replica restores to, oldest first, without the engine's own
/// writes (the fake's sequence bump leaves page 1 zeroed) and without repeats: the commits
/// the replica holds as restore points.
fn commits_restorable(rig: &Rig) -> Vec<u8> {
    let mut seen = Vec::new();
    for (_, n) in ranges(&rig.remote) {
        let sink = MemSink::new();
        let at = RestoreTarget::Txid(Txid::new(n).unwrap());
        block_on(restore(&rig.remote.inner, at, sink.clone())).unwrap();
        let fill = sink.published().unwrap().page(1).unwrap()[0];
        if fill != 0 && seen.last() != Some(&fill) {
            seen.push(fill);
        }
    }
    seen
}

pub(super) fn is_local(actor: &Actor) -> bool {
    matches!(actor.engine.course, Course::Local(_))
}

/// A process that stopped with transactions 4 and 5 staged and the replica at 3, restarted
/// under `cfg` with the store down, ticked through the tick that began the course, of which
/// no step has run: the rig, the restarted actor and the time.
fn just_begun(cfg: ActorConfig) -> (Rig, Actor, i64) {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    assert_eq!(
        (staged(&rig), ranges(&rig.remote)),
        (vec![2, 3], vec![(1, 1)])
    );
    down(&rig);
    let mut actor = Actor::new(cfg);
    let at = (T0 + 1_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 1_000, at.saturating_sub(1));
    assert!(!is_local(&actor));
    rig.tick(&mut actor, at);
    assert!(is_local(&actor));
    (rig, actor, at)
}

/// [`just_begun`], ticked until the course has nothing more to do at that time.
fn restarted_down(cfg: ActorConfig) -> (Rig, Actor, i64) {
    let (mut rig, mut actor, at) = just_begun(cfg);
    run(&mut rig, &mut actor, at, at);
    (rig, actor, at)
}

/// The store is down across a restart and the application commits throughout. Before the
/// bound nothing is staged; after it every commit is staged within its tick, checkpoints run
/// and the WAL stays short, and the replica is not touched. When the store answers, the boot
/// continues from the newest staged file with no snapshot, and the replica gets every commit.
#[test]
fn a_restart_during_an_outage_stages_and_checkpoints_from_local_state() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    down(&rig);
    let mut actor = Actor::new(checkpointing());
    let start = T0 + 1_000;
    rig.commit(4);
    let before = run(&mut rig, &mut actor, start, start + bound() - 1);
    assert!(!is_local(&actor), "{before:?}");
    assert_eq!(
        staged(&rig),
        vec![2, 3],
        "nothing is staged before the bound"
    );
    let calls = rig.remote.calls();
    let mut seen = run(&mut rig, &mut actor, start + bound(), start + bound());
    assert!(is_local(&actor), "{seen:?}");
    assert!(!actor.booted());
    assert!(actor.boot_judged());
    let mut frames = Vec::new();
    for n in 5..25_u8 {
        rig.commit(n);
        let now = start + bound() + i64::from(n);
        seen.extend(rig.settle(&mut actor, now));
        assert_eq!(actor.staged().map(Txid::get), staged(&rig).last().copied());
        frames.push(rig.wal.committed_end().offset().frame_index());
    }
    no_stop(&seen);
    assert!(staged(&rig).len() >= 23, "{:?}", staged(&rig));
    let checkpoints = seen
        .iter()
        .filter(|tick| matches!(event(tick), Some(Event::Checkpointed { .. })))
        .count();
    assert!(checkpoints > 0, "{seen:?}");
    assert!(rig.wal.restarts() > 0);
    assert!(
        frames.iter().all(|frames| *frames <= 4),
        "the WAL grew: {frames:?}"
    );
    assert_eq!(rig.remote.calls(), calls, "the replica was asked");
    assert_eq!(ranges(&rig.remote), vec![(1, 1)]);
    up(&rig);
    let after = run(&mut rig, &mut actor, start + 600_000, start + 600_000);
    no_stop(&after);
    let booted: Vec<&Event> = after
        .iter()
        .filter_map(event)
        .filter(|event| matches!(event, Event::Booted { .. }))
        .collect();
    assert_eq!(booted, vec![&Event::Booted { cause: None }], "{after:?}");
    assert!(actor.booted() && actor.listed());
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(commits_restorable(&rig), (1..25).collect::<Vec<u8>>());
    assert_eq!(snapshots(&rig), vec![1], "{after:?}");
}

/// A TRUNCATE checkpoint in a local course takes no snapshot, as one in a booted engine does
/// not: the course goes on in the new WAL, and the boot that lists the replica moves every
/// file up, so the replica restores every commit.
#[test]
fn a_courses_truncate_takes_no_snapshot() {
    let cfg = ActorConfig {
        checkpoint: CheckpointConfig {
            interval: None,
            min_pages: None,
            truncate_pages: NonZeroU32::new(2),
        },
        ..cfg()
    };
    let (mut rig, mut actor, at) = restarted_down(cfg);
    let counted = actor.snapshots().total();
    // A reader holds one PASSIVE back, so the TRUNCATE comes due.
    rig.ck.script(CheckpointScript {
        busy: false,
        effect: CheckpointEffect::Backfill(1),
    });
    let mut seen = Vec::new();
    for n in 4..10_u8 {
        rig.commit(n);
        seen.extend(rig.settle(&mut actor, at + i64::from(n)));
    }
    no_stop(&seen);
    assert!(is_local(&actor), "{seen:?}");
    let truncates = seen
        .iter()
        .filter(|tick| {
            matches!(
                event(tick),
                Some(Event::Checkpointed {
                    mode: CheckpointMode::Truncate,
                    ..
                })
            )
        })
        .count();
    assert!(truncates > 0, "{seen:?}");
    assert_eq!(actor.snapshots().total(), counted, "{seen:?}");
    assert_eq!(ranges(&rig.remote), vec![(1, 1)]);
    up(&rig);
    let after = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&after);
    assert!(actor.booted() && actor.listed(), "{after:?}");
    assert_eq!(commits_restorable(&rig), (1..10).collect::<Vec<u8>>());
}

/// The local course begins only once boot attempts have failed for the bound: before it the
/// engine has no position and stages nothing.
#[test]
fn the_course_begins_at_the_bound_and_not_before() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let start = T0 + 1_000;
    run(&mut rig, &mut actor, start, start + bound() - 1);
    assert!(!is_local(&actor));
    assert_eq!(actor.kept.local, LocalTry::Open);
    assert_eq!(actor.staged(), None);
    let tick = rig.tick(&mut actor, start + bound());
    assert!(is_local(&actor), "{tick:?}");
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(actor.staged(), Txid::new(3));
    assert!(
        matches!(
            tick,
            Tick::Ran {
                event: Event::Retrying {
                    fault: Fault::StoreTransient,
                    ..
                },
                next: Next::Now,
            }
        ),
        "{tick:?}"
    );
    assert_eq!(actor.phase(), Phase::Boot);
}

/// The tick that begins the course hands the failed attempt's wait to the upload task, and the
/// event it returns names the upload task with that wait. A caller that keeps each task's
/// announced wait by the task the event names (the simulator's tail judge does) would else
/// take the course's first sync success for the end of a wait the upload task still serves.
#[test]
fn the_tick_that_begins_the_course_names_the_upload_task_as_waiting() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let start = T0 + 1_000;
    run(&mut rig, &mut actor, start, start + bound() - 1);
    let tick = rig.tick(&mut actor, start + bound());
    assert!(is_local(&actor), "{tick:?}");
    let upload = actor.kept.tasks.get(Task::Upload).until();
    assert!(upload.is_some());
    assert_eq!(actor.kept.tasks.get(Task::Sync).until(), None);
    let Some(Event::Retrying { waits, until, .. }) = event(&tick) else {
        panic!("{tick:?}");
    };
    assert_eq!((*waits, Some(*until)), (Waits::Task(Task::Upload), upload));
}

/// Boot attempts move to the upload task with their run of failures, so the store's fault
/// is reported there and the next attempt waits its doubled backoff; the sync task is clean
/// and is the local steps'.
#[test]
fn boot_attempts_wait_on_the_upload_task_while_the_course_runs() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    assert!(is_local(&actor));
    let (sync, upload) = (
        *actor.kept.tasks.get(Task::Sync),
        *actor.kept.tasks.get(Task::Upload),
    );
    assert_eq!(sync.failures(), 0);
    assert!(sync.ready(ts(at)));
    assert!(upload.failures() >= 4, "{upload:?}");
    assert!(!upload.ready(ts(at)));
    // A commit is staged at once, though the boot's next attempt is not due.
    rig.commit(4);
    let tick = rig.tick(&mut actor, at + 1);
    assert_eq!(event(&tick), Some(&Event::Synced { files: 1 }));
    assert_eq!(staged(&rig), vec![2, 3, 4]);
    // The next attempt runs when the upload task's wait ends, fails there and waits longer.
    let due = upload.until().unwrap().unix_millis();
    let scratch = rig.remote.scratch_calls.load(Ordering::SeqCst);
    run(&mut rig, &mut actor, at + 2, due - 1);
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch);
    let tick = rig.tick(&mut actor, due);
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch + 1);
    assert!(
        matches!(
            event(&tick),
            Some(Event::Retrying { .. } | Event::Degraded { .. })
        ),
        "{tick:?}"
    );
    let again = *actor.kept.tasks.get(Task::Upload);
    assert_eq!(again.failures(), upload.failures() + 1);
    assert_eq!(actor.kept.tasks.get(Task::Sync).failures(), 0);
    assert!(is_local(&actor));
}

/// Nothing staged reaches the replica before a boot has listed it: with the boot's first
/// call still failing and every other call to the replica working, a local course makes no
/// listing, read or upload.
#[test]
fn nothing_is_uploaded_before_a_boot_lists_the_replica() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    assert!(is_local(&actor));
    let calls = rig.remote.calls();
    let mut seen = Vec::new();
    for n in 4..10_u8 {
        rig.commit(n);
        seen.extend(run(
            &mut rig,
            &mut actor,
            at + i64::from(n),
            at + i64::from(n),
        ));
    }
    seen.extend(run(&mut rig, &mut actor, at + 100, at + 120_000));
    assert_eq!(staged(&rig), vec![2, 3, 4, 5, 6, 7, 8, 9]);
    assert_eq!(rig.remote.calls(), calls, "{seen:?}");
    assert_eq!(ranges(&rig.remote), vec![(1, 1)]);
    assert!(
        !seen.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Uploaded(_) | Event::Maintained { .. })
        )),
        "{seen:?}"
    );
    assert!(!actor.booted() && !actor.listed());
}

/// Transactions 2 to 4 staged in one WAL generation and 5 in the next (the WAL restarted
/// while uploads failed), so the newest staged file starts at the new generation's first
/// frame. The newest file's own check of the files below it walks back only through its
/// generation and stops at that break, so a bad file under it is seen by the pass over
/// staging alone.
fn staged_across_a_wal_restart() -> (Rig, Actor) {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3, 4], T0 + 1);
    rig.wal.force_restart();
    stage_held(&mut rig, &mut actor, &[5], T0 + 2);
    assert_eq!(staged(&rig), vec![2, 3, 4, 5]);
    (rig, actor)
}

/// A staged file that does not read whole: staging does not agree with itself, so the
/// engine stays as it was, with no position, and the try is not made again. The torn file
/// sits under a WAL restart, where only the pass over staging reads it.
#[test]
fn staging_that_does_not_read_whole_begins_no_course() {
    let (mut rig, _) = staged_across_a_wal_restart();
    tear(&rig, 3, truncated);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let start = T0 + 1_000;
    rig.commit(6);
    run(&mut rig, &mut actor, start, start + bound());
    assert!(!is_local(&actor));
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(actor.staged(), None);
    let reads = rig.staging.calls();
    run(
        &mut rig,
        &mut actor,
        start + bound() + 1,
        start + 10 * bound(),
    );
    assert_eq!(rig.staging.calls(), reads);
    assert_eq!(
        staged(&rig),
        vec![2, 3, 4, 5],
        "nothing was staged or deleted"
    );
}

/// A staged file that does not start where the one before it ended is no agreement either,
/// though it reads whole and the newest file, above a WAL restart, matches the WAL.
#[test]
fn staged_files_that_do_not_chain_begin_no_course() {
    let (mut rig, _) = staged_across_a_wal_restart();
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(3).unwrap()));
    let base = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(2).unwrap()));
    let base = block_on(rig.staging.inner.read(&base, 0, all)).unwrap();
    block_on(rig.staging.inner.delete(&[key])).unwrap();
    super::second_writer::put_whole(
        &rig.staging.inner,
        &key,
        &super::witness::relabelled(&base, 3),
    );
    down(&rig);
    let mut actor = Actor::new(cfg());
    run(&mut rig, &mut actor, T0 + 1_000, T0 + 1_000 + bound());
    assert!(!is_local(&actor));
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(staged(&rig), vec![2, 3, 4, 5]);
}

/// A WAL that does not continue from the newest staged file (it was restarted while the
/// process was down): only a snapshot can follow, and only a boot numbers one.
#[test]
fn a_wal_that_does_not_continue_staging_begins_no_course() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    rig.wal.force_restart();
    rig.commit(4);
    down(&rig);
    let mut actor = Actor::new(cfg());
    run(&mut rig, &mut actor, T0 + 1_000, T0 + 1_000 + bound());
    assert!(!is_local(&actor));
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(staged(&rig), vec![2, 3]);
}

/// With nothing staged there is nothing to agree with: a first start during an outage waits
/// for the store.
#[test]
fn empty_staging_begins_no_course() {
    let mut rig = Rig::new();
    down(&rig);
    let mut actor = Actor::new(cfg());
    run(&mut rig, &mut actor, T0, T0 + bound());
    assert!(!is_local(&actor));
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert!(staged(&rig).is_empty());
}

/// A read of staging that fails during the try judges nothing: the next failed boot attempt
/// tries again.
#[test]
fn a_failed_read_during_the_try_leaves_it_open() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let start = T0 + 1_000;
    run(&mut rig, &mut actor, start, start + bound() - 1);
    rig.staging
        .inner
        .inject_failure(StoreOp::List, transient(StoreOp::List));
    let tick = rig.tick(&mut actor, start + bound());
    assert!(!is_local(&actor), "{tick:?}");
    assert_eq!(actor.kept.local, LocalTry::Open);
    run(
        &mut rig,
        &mut actor,
        start + bound() + 1,
        start + 5 * bound(),
    );
    assert!(is_local(&actor));
}

/// A draining engine begins no course: the drain ends at its deadline with the boot undone.
#[test]
fn a_drain_begins_no_course() {
    let (mut rig, mut actor) = caught_up();
    stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let start = T0 + 1_000;
    actor.begin_shutdown(ts(start + 3 * bound()));
    let seen = run(&mut rig, &mut actor, start, start + 2 * bound());
    assert!(!is_local(&actor), "{seen:?}");
    assert_eq!(actor.kept.local, LocalTry::Open);
}

/// The store returns with another writer's file where this engine staged its own: the boot
/// refuses it exactly as a boot from nothing does, and none of the files staged meanwhile
/// is uploaded.
#[test]
fn the_boot_after_the_course_stops_for_another_writer() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    for n in 4..7_u8 {
        rig.commit(n);
        rig.settle(&mut actor, at + i64::from(n));
    }
    assert_eq!(staged(&rig), vec![2, 3, 4, 5, 6]);
    let foreign = put_foreign(&rig, 2);
    let theirs = super::second_writer::read_whole(&rig.remote.inner, &foreign);
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2)]);
    assert_eq!(
        super::second_writer::read_whole(&rig.remote.inner, &foreign),
        theirs
    );
    assert_eq!(
        staged(&rig),
        vec![2, 3, 4, 5, 6],
        "staging is left for the operator"
    );
}

/// Deletes every file of the replica that holds a transaction from `from` on: the bucket
/// as it was before those were written.
fn roll_back(rig: &Rig, from: u64) {
    let gone: Vec<FileKey> = block_on(Inventory::load(&rig.remote.inner))
        .unwrap()
        .files()
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max().get() >= from)
        .collect();
    block_on(rig.remote.inner.delete(&gone)).unwrap();
}

/// A process that stopped with the replica at 3 and transactions 4 and 5 staged, restarted
/// with the store down and on the local course, with commits 6 to 8 staged there.
fn local_past_three() -> (Rig, Actor, i64) {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    stage_held(&mut rig, &mut actor, &[4, 5], T0 + 2);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
    assert_eq!(staged(&rig), vec![2, 3, 4, 5]);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let at = (T0 + 1_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 1_000, at);
    assert!(is_local(&actor));
    for n in 6..9_u8 {
        rig.commit(n);
        rig.settle(&mut actor, at.saturating_add(i64::from(n)));
    }
    assert_eq!(staged(&rig), vec![2, 3, 4, 5, 6, 7, 8]);
    (rig, actor, at.saturating_add(10))
}

/// The store returns rolled back to a transaction staging still holds the files after: the
/// boot finds the staged files follow the replica's newest and sends them again. No
/// snapshot, and every commit is a restore point.
#[test]
fn the_boot_after_the_course_refills_a_replica_rolled_back_within_staging() {
    let (mut rig, mut actor, at) = local_past_three();
    roll_back(&rig, 4);
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&seen);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Booted { cause: None })),
        "{seen:?}"
    );
    assert_eq!(commits_restorable(&rig), (1..9).collect::<Vec<u8>>());
}

/// The store returns rolled back past what staging holds (it is empty, and staging begins
/// at 2): the staged files follow nothing the replica has, so the boot drops them and
/// snapshots, as a boot from nothing does. The snapshot holds every commit made during the
/// outage; their restore points are gone with the files.
#[test]
fn the_boot_after_the_course_snapshots_over_a_replica_rolled_back_past_staging() {
    let (mut rig, mut actor, at) = local_past_three();
    roll_back(&rig, 1);
    assert!(ranges(&rig.remote).is_empty());
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&seen);
    let booted = seen.iter().find_map(|tick| match event(tick) {
        Some(Event::Booted { cause }) => Some(*cause),
        Some(_) | None => None,
    });
    assert_eq!(
        booted,
        Some(Some(SnapshotCause::StagedUnverified {
            from: Txid::new(2).unwrap()
        })),
        "{seen:?}"
    );
    assert_eq!(restored(&rig), 8, "{seen:?}");
    assert_eq!(commits_restorable(&rig), vec![8]);
}

/// The store returns and refuses the credentials: the refusal is recorded as any refusal
/// at boot is (the start is held again until it heals), reported on the upload task, and the
/// course goes on staging. When the refusal heals, the boot continues with no snapshot.
#[test]
fn a_refusal_during_the_course_holds_the_start_and_keeps_the_course() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    assert!(actor.boot_judged());
    up(&rig);
    *rig.remote.list_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::List,
        denial: crate::store::Denial::said("denied"),
    });
    let seen = run(&mut rig, &mut actor, at + 1, at + 60_000);
    assert!(is_local(&actor), "{seen:?}");
    assert_eq!(actor.trip(), Some(crate::failstop::Trip::RefusedAtStart));
    assert!(!actor.boot_judged(), "a refusal holds the start");
    let degraded = actor.degraded(Task::Upload).map(|was| was.cause);
    assert_eq!(degraded, Some(DegradedCause::StoreDenied), "{seen:?}");
    assert_eq!(actor.degraded(Task::Sync), None);
    rig.commit(4);
    let tick = rig.tick(&mut actor, at + 60_001);
    assert_eq!(event(&tick), Some(&Event::Synced { files: 1 }), "{tick:?}");
    *rig.remote.list_error.lock().unwrap() = None;
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&seen);
    assert!(
        seen.iter()
            .any(|tick| event(tick) == Some(&Event::Booted { cause: None })),
        "{seen:?}"
    );
    assert_eq!(actor.degraded(Task::Upload), None);
    assert_eq!(actor.trip(), None);
    assert_eq!(restored(&rig), 4);
}

/// A step that finds the WAL restarted under the position ends the course: the engine has
/// no position again, boot attempts are the sync task's with their run of failures, and the
/// boot that lists the replica takes the snapshot.
#[test]
fn a_step_that_needs_a_snapshot_ends_the_course() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    let failures = actor.kept.tasks.get(Task::Upload).failures();
    // Two restarts: one is what the course's own checkpoint leaves, and is followed.
    rig.wal.force_restart();
    rig.wal.force_restart();
    rig.commit(4);
    let tick = rig.tick(&mut actor, at + 1);
    assert_eq!(
        event(&tick),
        Some(&Event::Resnapshot(SnapshotCause::GenerationChanged)),
        "{tick:?}"
    );
    assert!(matches!(actor.engine.course, Course::Unbooted));
    assert_eq!(actor.kept.tasks.get(Task::Sync).failures(), failures);
    assert_eq!(actor.kept.tasks.get(Task::Upload).failures(), 0);
    assert_eq!(staged(&rig), vec![2, 3], "no snapshot was staged");
    run(&mut rig, &mut actor, at + 2, at + 10 * bound());
    assert!(matches!(actor.engine.course, Course::Unbooted));
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&seen);
    assert!(
        seen.iter().any(|tick| event(tick)
            == Some(&Event::Booted {
                cause: Some(SnapshotCause::GenerationChanged)
            })),
        "{seen:?}"
    );
    assert_eq!(restored(&rig), 4);
}

/// A boot attempt that deleted staged files before it failed leaves the course's position
/// naming a file that is gone: the course ends rather than stage across the hole.
#[test]
fn a_failed_attempt_that_left_the_newest_staged_file_gone_ends_the_course() {
    let (mut rig, mut actor, _) = restarted_down(cfg());
    let upload = *actor.kept.tasks.get(Task::Upload);
    let due = upload.until().unwrap().unix_millis();
    let tick = rig.tick(&mut actor, due);
    assert!(is_local(&actor), "{tick:?}");
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(3).unwrap()));
    block_on(rig.staging.inner.delete(&[key])).unwrap();
    let due = actor
        .kept
        .tasks
        .get(Task::Upload)
        .until()
        .unwrap()
        .unix_millis();
    let tick = rig.tick(&mut actor, due);
    assert!(matches!(actor.engine.course, Course::Unbooted), "{tick:?}");
    assert_eq!(
        actor.kept.tasks.get(Task::Sync).failures(),
        upload.failures() + 2
    );
    // The attempt's event names the sync task, which holds its wait now.
    assert!(
        matches!(
            event(&tick),
            Some(Event::Retrying {
                waits: Waits::Task(Task::Sync),
                ..
            })
        ),
        "{tick:?}"
    );
    assert_eq!(actor.kept.tasks.get(Task::Upload).failures(), 0);
    // The wake is the sync task's, where the boot now waits.
    assert_eq!(
        next_of(&tick),
        actor.kept.tasks.get(Task::Sync).until().map(Next::At)
    );
}

/// A rebuild ends the course like any engine state, and hands the boot's failures back to
/// the sync task.
#[test]
fn a_rebuild_ends_the_course() {
    let (_rig, mut actor, _) = restarted_down(cfg());
    let failures = actor.kept.tasks.get(Task::Upload).failures();
    actor.rebuild();
    assert!(matches!(actor.engine.course, Course::Unbooted));
    assert_eq!(actor.kept.local, LocalTry::Spent);
    assert_eq!(actor.kept.tasks.get(Task::Sync).failures(), failures);
    assert_eq!(actor.kept.tasks.get(Task::Upload).failures(), 0);
}

/// A failure of the course's own sync step is the sync task's and says nothing of the boot:
/// the run of failed boot attempts is not restarted or extended by it.
#[test]
fn a_failed_local_step_is_no_boot_failure() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    let since = actor.kept.boot_failing_since;
    let upload = *actor.kept.tasks.get(Task::Upload);
    actor.kept.boot_failing_since = None;
    rig.commit(4);
    rig.wal.inject(
        crate::source::SourceOp::Committed,
        crate::source::SourceError::Io(std::io::ErrorKind::Other),
    );
    let tick = rig.tick(&mut actor, at + 1);
    assert!(
        matches!(event(&tick), Some(Event::Retrying { .. })),
        "{tick:?}"
    );
    assert_eq!(actor.kept.tasks.get(Task::Sync).failures(), 1);
    assert_eq!(*actor.kept.tasks.get(Task::Upload), upload);
    assert_eq!(actor.kept.boot_failing_since, None);
    assert!(since.is_some());
    assert!(is_local(&actor));
}

/// An operator's request for a snapshot waits for the boot: the course takes none.
#[test]
fn a_requested_snapshot_waits_for_the_boot() {
    let (mut rig, mut actor, at) = restarted_down(cfg());
    actor.request_snapshot();
    assert_eq!(actor.pending_snapshot(), None);
    rig.commit(4);
    let tick = rig.tick(&mut actor, at + 1);
    assert_eq!(event(&tick), Some(&Event::Synced { files: 1 }));
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 600_000);
    no_stop(&seen);
    assert!(snapshots(&rig).contains(&5), "{seen:?}");
}

/// A draining course syncs and does not checkpoint, and the drain's deadline ends it.
#[test]
fn a_draining_course_syncs_without_checkpointing() {
    let (mut rig, mut actor, at) = restarted_down(checkpointing());
    assert!(actor.checkpoints());
    actor.begin_shutdown(ts(at + 5_000));
    assert!(!actor.checkpoints());
    let before = staged(&rig).len();
    let mut seen = Vec::new();
    for n in 4..10_u8 {
        rig.commit(n);
        seen.extend(rig.settle(&mut actor, at + i64::from(n)));
    }
    assert_eq!(staged(&rig).len(), before + 6, "a file a commit");
    assert!(
        !seen
            .iter()
            .any(|tick| matches!(event(tick), Some(Event::Checkpointed { .. }))),
        "{seen:?}"
    );
    let tick = rig.tick(&mut actor, at + 5_000);
    assert!(matches!(tick, Tick::DeadlineReached(_)), "{tick:?}");
}

/// A drain that ends during a local course counts the files it staged: no listing said what
/// the replica holds. The next process, stopped before its boot, counts them the same.
#[test]
fn a_deadline_in_a_local_course_counts_the_files_it_staged() {
    let (mut rig, mut actor, at) = restarted_down(checkpointing());
    for n in 4..10_u8 {
        rig.commit(n);
        rig.settle(&mut actor, at + i64::from(n));
    }
    let staged = u32::try_from(staged(&rig).len()).unwrap();
    assert!(staged > 6, "{staged}");
    actor.begin_shutdown(ts(at + 5_000));
    let mut next = Actor::new(checkpointing());
    next.begin_shutdown(ts(at + 5_000));
    for actor in [&mut actor, &mut next] {
        let tick = rig.tick(actor, at + 5_000);
        assert!(
            matches!(
                tick,
                Tick::DeadlineReached(Unfinished {
                    staged_not_uploaded,
                    ..
                }) if staged_not_uploaded == Some(staged)
            ),
            "{staged} staged: {tick:?}"
        );
    }
}

/// A WAL that returns at another page size is reported before anything is staged, as a
/// booted engine reports it, from the course's first step on: the course knows the size its
/// files have.
#[test]
fn a_wal_at_another_page_size_is_reported_by_the_course() {
    let (mut rig, mut actor, at) = just_begun(cfg());
    let before = staged(&rig);
    resize(&mut rig, big());
    let tick = rig.tick(&mut actor, at);
    assert!(
        matches!(
            event(&tick),
            Some(Event::Degraded {
                task: Task::Sync,
                cause: DegradedCause::PageSizeChanged { .. },
                ..
            })
        ),
        "{tick:?}"
    );
    assert_eq!(staged(&rig), before);
}

/// The course wakes for its own checkpoint schedule, not only for the next boot attempt.
#[test]
fn the_course_wakes_for_its_checkpoint_schedule() {
    let cfg = ActorConfig {
        checkpoint: CheckpointConfig {
            interval: Some(Duration::from_secs(2)),
            min_pages: None,
            truncate_pages: None,
        },
        ..cfg()
    };
    let (mut rig, mut actor, at) = just_begun(cfg);
    rig.commit(4);
    let seen = run(&mut rig, &mut actor, at, at);
    // The interval runs from when the course began, as a booted engine's does from its boot.
    assert!(
        !seen
            .iter()
            .any(|tick| matches!(event(tick), Some(Event::Checkpointed { .. }))),
        "{seen:?}"
    );
    let boot = actor.kept.tasks.get(Task::Upload).until().unwrap();
    let wake = match seen.last().and_then(next_of) {
        Some(Next::At(wake)) => wake,
        other => panic!("{other:?}: {seen:?}"),
    };
    assert_eq!(wake, ts(at + 2_000));
    assert!(wake < boot, "{wake:?} {boot:?}");
    // Its own work is work at once, whether or not a boot attempt is due with it.
    assert!(matches!(actor.next(wake), Next::Now));
    let seen = run(&mut rig, &mut actor, wake.unix_millis(), wake.unix_millis());
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Checkpointed { .. }))),
        "{seen:?}"
    );
}

/// The course's own step comes before a boot attempt that is due, as the WAL step comes
/// before an upload; after eight ticks in a row that ended in the course's step, the attempt
/// goes first, so an application that never stops writing does not hide the store's return.
#[test]
fn a_due_boot_attempt_waits_its_turn_behind_the_courses_steps() {
    let (mut rig, mut actor, _) = restarted_down(cfg());
    let due = actor
        .kept
        .tasks
        .get(Task::Upload)
        .until()
        .unwrap()
        .unix_millis();
    let scratch = rig.remote.scratch_calls.load(Ordering::SeqCst);
    for n in 4..12_u8 {
        rig.commit(n);
        let tick = rig.tick(&mut actor, due);
        assert_eq!(event(&tick), Some(&Event::Synced { files: 1 }), "{n}");
        assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch);
    }
    // The ninth tick is the attempt's, with a commit waiting.
    rig.commit(12);
    let tick = rig.tick(&mut actor, due);
    assert!(
        matches!(
            event(&tick),
            Some(Event::Retrying { .. } | Event::Degraded { .. })
        ),
        "{tick:?}"
    );
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch + 1);
    let tick = rig.tick(&mut actor, due);
    assert_eq!(event(&tick), Some(&Event::Synced { files: 1 }));
    assert_eq!(staged(&rig).len(), 11);
    // The count began again: the next attempt, due now, waits eight more steps.
    let due = actor
        .kept
        .tasks
        .get(Task::Upload)
        .until()
        .unwrap()
        .unix_millis();
    let scratch = rig.remote.scratch_calls.load(Ordering::SeqCst);
    for n in 13..20_u8 {
        rig.commit(n);
        rig.tick(&mut actor, due);
    }
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch);
    rig.commit(20);
    rig.tick(&mut actor, due);
    assert_eq!(rig.remote.scratch_calls.load(Ordering::SeqCst), scratch + 1);
}

fn l0(n: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()))
}

/// The replica holds transactions 1 to `newest` and staging only 2: its newest files were deleted
/// and an older one put back, as an operator restoring an old copy of the directory leaves
/// it. The WAL still holds everything from the end of 2.
fn staging_behind(newest: u8) -> Rig {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let two = block_on(rig.staging.inner.read(&l0(2), 0, all)).unwrap();
    for n in 3..=newest {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    let held: Vec<FileKey> = staged(&rig).into_iter().map(l0).collect();
    block_on(rig.staging.inner.delete(&held)).unwrap();
    super::second_writer::put_whole(&rig.staging.inner, &l0(2), &two);
    assert_eq!(staged(&rig), vec![2]);
    let all: Vec<_> = (1..=u64::from(newest)).map(|n| (n, n)).collect();
    assert_eq!(ranges(&rig.remote), all);
    rig
}

/// [`staging_behind`], restarted with the store down and a commit made, on a local course
/// that began at transaction 4 and staged its own transaction 4.
fn course_begun_behind() -> (Rig, Actor, i64) {
    let mut rig = staging_behind(3);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let at = (T0 + 1_000).saturating_add(bound());
    rig.commit(4);
    run(&mut rig, &mut actor, T0 + 1_000, at);
    assert!(is_local(&actor));
    rig.commit(5);
    rig.settle(&mut actor, at.saturating_add(1));
    assert_eq!(staged(&rig), vec![2, 3, 4]);
    (rig, actor, at)
}

/// A course that began with staging behind the replica staged its files at transactions the
/// replica already holds (out of scope, `docs/decisions/D435.md`). The boot that lists the
/// replica judges them as any staged files and stops for another writer, loudly; nothing the
/// replica holds is overwritten.
#[test]
fn a_course_begun_behind_the_replica_stops_for_another_writer() {
    let (mut rig, mut actor, at) = course_begun_behind();
    let before = ranges(&rig.remote);
    up(&rig);
    let seen = run(&mut rig, &mut actor, at + 600_000, at + 660_000);
    assert!(
        seen.iter()
            .any(|tick| matches!(tick, Tick::Stopped(StopCause::OtherWriter))),
        "{seen:?}"
    );
    assert_eq!(ranges(&rig.remote), before);
}

/// The replica's file `n` reads torn from here on; what it held, and what it reads as.
fn read_torn(rig: &Rig, n: u64) -> (Vec<u8>, Vec<u8>) {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let whole = block_on(rig.remote.inner.read(&l0(n), 0, all)).unwrap();
    let mut torn = whole.clone();
    torn[0] ^= 0xFF;
    *torn.last_mut().unwrap() ^= 0xFF;
    super::second_writer::put_whole(&rig.remote.inner, &l0(n), &torn);
    (whole, torn)
}

/// The replica's file `n` still holds `torn`: nothing was put over it. It then reads whole
/// again, and the boot continues from it and replicates every commit through `last`.
fn heals_untouched(
    rig: &mut Rig,
    actor: &mut Actor,
    (n, whole, torn): (u64, &[u8], &[u8]),
    last: u8,
    now: i64,
) {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let held = block_on(rig.remote.inner.read(&l0(n), 0, all)).unwrap();
    assert!(held == torn, "file {n} was put over");
    super::second_writer::put_whole(&rig.remote.inner, &l0(n), whole);
    no_stop(&run(rig, actor, now, now.saturating_add(600_000)));
    assert_eq!(restored(rig), last);
}

/// Staging is behind the replica, whose listing answers and whose newest file reads torn. The
/// listing says that a course would number transactions the replica holds, so none begins, and
/// none does when the store goes down after it either. A boot that read the file torn once more
/// would put the course's file over it, although only the reads were bad (docs/decisions/D766.md).
#[test]
fn no_course_begins_below_a_newest_file_that_does_not_read() {
    for outage in [false, true] {
        let mut rig = staging_behind(3);
        rig.commit(4);
        let (whole, torn) = read_torn(&rig, 3);
        let mut actor = Actor::new(cfg());
        run(&mut rig, &mut actor, T0 + 1_000, T0 + 5_000);
        if outage {
            down(&rig);
        }
        let at = (T0 + 5_000).saturating_add(bound());
        run(&mut rig, &mut actor, T0 + 5_000, at);
        let course = is_local(&actor);
        up(&rig);
        run(&mut rig, &mut actor, at, at + 60_000);
        heals_untouched(&mut rig, &mut actor, (3, &whole, &torn), 4, at + 60_000);
        assert!(!course, "outage: {outage}");
    }
}

/// A course begun during an outage, with staging two transactions behind the replica, has
/// staged one file when the store answers. The listing shows the replica above it, and the
/// replica's newest file reads torn: the course ends, and its next file never takes the
/// newest one's id.
#[test]
fn a_course_ends_when_a_listing_shows_the_replica_above_it() {
    let mut rig = staging_behind(4);
    let (_, torn) = read_torn(&rig, 4);
    down(&rig);
    let mut actor = Actor::new(cfg());
    let at = (T0 + 1_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 1_000, at);
    assert!(is_local(&actor));
    assert_eq!(staged(&rig), vec![2, 3]);
    up(&rig);
    run(&mut rig, &mut actor, at, at + 60_000);
    rig.commit(5);
    run(&mut rig, &mut actor, at + 60_000, at + 120_000);
    assert_eq!(staged(&rig), vec![2, 3]);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    assert!(block_on(rig.remote.inner.read(&l0(4), 0, all)).unwrap() == torn);
    assert!(!is_local(&actor));
}

/// Every page the replica restores to at `target`, by its fill byte.
fn restored_pages(rig: &Rig, target: RestoreTarget) -> Vec<u8> {
    let sink = MemSink::new();
    block_on(restore(&rig.remote.inner, target, sink.clone())).unwrap();
    let db = sink.published().unwrap();
    (1..=3).map(|n| db.page(n).unwrap()[0]).collect()
}

/// The staged 3 is torn, and every replica file reads back torn. The boot cannot upload the staged
/// 3 or anything after it, records a takeover through 4, deletes both and then fails, so
/// staging ends at 2. The store then goes down for as long as a course waits for. No course may
/// begin there: its files would be a second 3 and 4, and a boot that read only the replica's 4 torn
/// would put the second 4 over it, on top of the first 3. A restore to 4 would then exit 0 with a
/// page 2 and a page 3 no commit left side by side. The boot that reads the replica snapshots above
/// 4 instead (docs/decisions/D643.md).
#[test]
fn no_course_begins_below_the_files_a_failed_boot_dropped() {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let two = block_on(rig.staging.inner.read(&l0(2), 0, all)).unwrap();
    let fill = |n: u8| vec![n; PS.bytes()];
    for pages in [
        vec![(pg(1), fill(30)), (pg(2), fill(30))],
        vec![(pg(2), fill(40))],
    ] {
        rig.wal.append_tx(&pages, nz(3));
        rig.settle(&mut actor, T0 + 1);
    }
    let mut three = block_on(rig.remote.inner.read(&l0(3), 0, all)).unwrap();
    *three.last_mut().unwrap() ^= 0xFF;
    super::second_writer::put_whole(&rig.staging.inner, &l0(3), &three);
    super::second_writer::put_whole(&rig.staging.inner, &l0(2), &two);
    assert_eq!(staged(&rig), vec![2, 3, 4]);
    let listed = block_on(Inventory::load(&rig.remote.inner)).unwrap();
    let read = |rig: &Rig, key: FileKey| block_on(rig.remote.inner.read(&key, 0, all)).unwrap();
    let files: Vec<(FileKey, Vec<u8>, Vec<u8>)> = (listed.files().iter())
        .map(|info| {
            let whole = read(&rig, info.key);
            // At both ends: the boot compares the newest file with its staged copy by its last
            // bytes alone (docs/decisions/D766.md), and reads the others from their first.
            let mut torn = whole.clone();
            torn[0] ^= 0xFF;
            *torn.last_mut().unwrap() ^= 0xFF;
            (info.key, whole, torn)
        })
        .collect();
    for (key, _, torn) in &files {
        super::second_writer::put_whole(&rig.remote.inner, key, torn);
    }

    let mut actor = Actor::new(cfg());
    run(&mut rig, &mut actor, T0 + 1_000, T0 + 3_000);
    assert_eq!(staged(&rig), vec![2]);
    assert_eq!(
        rig.takeover.map(|record| record.txid()),
        Some(Txid::new(4).unwrap())
    );
    // Before the next boot lists the 4 over the staged 2, which would hold a course back without
    // the record (docs/decisions/D766.md).
    down(&rig);
    let at = (T0 + 3_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 3_000, at);
    up(&rig);
    let course = is_local(&actor);
    rig.wal.append_tx(&[(pg(3), fill(50))], nz(3));
    rig.settle(&mut actor, at);

    // Every file but the newest reads back whole from here on, and that one a minute later, if
    // it still holds what it held: only the reads were torn.
    let heal = |rig: &Rig, newest: bool| {
        for (key, whole, torn) in &files {
            if (*key == l0(4)) == newest && read(rig, *key) == *torn {
                super::second_writer::put_whole(&rig.remote.inner, key, whole);
            }
        }
    };
    heal(&rig, false);
    let four = read(&rig, l0(4));
    let mut now = at;
    while now < at + 60_000 && read(&rig, l0(4)) == four {
        now = match next_of(&rig.tick(&mut actor, now)) {
            Some(Next::At(next)) => now.max(next.unix_millis()),
            Some(Next::Now) => now,
            Some(Next::OnWalChange) | None => at + 60_000,
        };
    }
    heal(&rig, true);
    let fourth = RestoreTarget::Txid(Txid::new(4).unwrap());
    assert_eq!(restored_pages(&rig, fourth), vec![30, 40, 3]);
    run(&mut rig, &mut actor, now, at + 600_000);
    assert_eq!(
        restored_pages(&rig, RestoreTarget::Latest),
        vec![30, 40, 50]
    );
    assert!(!course);
}

/// The listing answers, but the replica's newest file, which staging no longer holds and the
/// staged 3 must follow, does not read. The boot cannot decide, as when the listing fails, so the
/// WAL must not grow until an operator acts: a course begins.
#[test]
fn a_course_begins_when_the_replicas_newest_file_does_not_read() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    stage_held(&mut rig, &mut actor, &[3], T0 + 1);
    block_on(rig.staging.inner.delete(&[l0(2)])).unwrap();
    super::second_writer::put_whole(&rig.remote.inner, &l0(2), &[0x5a; 200]);
    let mut actor = Actor::new(cfg());
    let at = (T0 + 1_000).saturating_add(bound());
    run(&mut rig, &mut actor, T0 + 1_000, at);
    assert!(is_local(&actor));
}

/// The replica's newest transaction is the newest staged one, as in any idle restart. The first
/// attempt's listing shows that, the attempt then fails on a read of the WAL, and the store goes
/// down. Nothing the replica holds is above staging, so that listing holds no course back.
#[test]
fn a_course_begins_after_a_listing_that_ends_where_staging_does() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    assert_eq!(ranges(&rig.remote).last(), Some(&(2, 2)));
    assert_eq!(staged(&rig).last(), Some(&2));
    let mut actor = Actor::new(cfg());
    let lists = rig.remote.lists();
    rig.wal.inject(SourceOp::Len, SourceError::Busy);
    let first = rig.tick(&mut actor, T0 + 1_000);
    assert!(rig.remote.lists() > lists, "{first:?}");
    assert!(!actor.booted(), "{first:?}");
    down(&rig);
    run(&mut rig, &mut actor, T0 + 1_001, T0 + 1_000 + 2 * bound());
    assert!(is_local(&actor));
}

/// A takeover record holds a course back only past what staging holds: staging whole through it
/// lost nothing, so an outage must not leave the WAL to grow.
#[test]
fn a_course_begins_when_staging_reaches_the_takeover_record() {
    for (through, begins) in [(2, true), (3, true), (4, false)] {
        let (mut rig, mut actor) = caught_up();
        stage_held(&mut rig, &mut actor, &[2, 3], T0 + 1);
        assert_eq!(staged(&rig).last(), Some(&3));
        down(&rig);
        let mut actor = Actor::new(cfg());
        actor.remember_takeover(TakeoverRecord::through(Txid::new(through).unwrap()));
        let at = (T0 + 1_000).saturating_add(bound());
        run(&mut rig, &mut actor, T0 + 1_000, at);
        assert_eq!(is_local(&actor), begins, "a record through {through}");
    }
}
