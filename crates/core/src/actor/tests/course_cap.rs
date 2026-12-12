//! The cap a bridge owes (`Step::Cap`): where it is set, kept and cleared, and that a course
//! which cannot owe one never reads it. Each test pins what the engine does; none of them
//! reaches into how the debt is stored beyond `cap_owed` and `owe_cap`.

use super::*;

/// Where the engine's course stands, by name.
fn kind(actor: &Actor) -> &'static str {
    match actor.engine.course {
        Course::Unbooted => "unbooted",
        Course::Local(_) => "local",
        Course::Snapshot { .. } => "snapshot",
        Course::At { snapshot: None, .. } => "at",
        Course::At {
            snapshot: Some(_), ..
        } => "at, snapshot pending",
    }
}

/// A rig whose staging holds the bridge `1-2` alone: a first start whose upload failed.
fn bridge_only() -> Rig {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    for at in 0..2 {
        rig.tick(&mut actor, T0.saturating_add(at));
    }
    assert_eq!(staged(&rig), vec![2], "the bridge alone");
    rig
}

impl Rig {
    /// The upload task's drop of the staged files from `from` on, as a divergence or a staged
    /// file read wrong twice runs it.
    fn lose_staged(&mut self, actor: &mut Actor, from: u64, now: i64) -> Tick {
        use crate::fault::role::{Replica, Staging};
        let mut env = Env {
            record: &mut self.record,
            wal: &mut self.wal,
            db: &mut self.db,
            ck: &mut self.ck,
            staging: &Staging(&self.staging),
            remote: &Replica(&self.remote),
            clock: &FakeClock::new(ts(now)),
            notice: &mut |_| {},
        };
        block_on(actor.lose_staged(&mut env, Txid::new(from).unwrap(), None, ts(now)))
    }
}

/// A first start's snapshot is a bridge over two ids and owes the cap that follows it; the cap
/// is a one-id file, which owes nothing. The boot that began it owes nothing.
#[test]
fn a_first_starts_bridge_owes_a_cap_and_the_cap_pays_it() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    let mut seen = Vec::new();
    for at in 0..3 {
        let tick = rig.tick(&mut actor, T0.saturating_add(at));
        seen.push((
            event(&tick).cloned(),
            kind(&actor),
            cap_owed(&actor),
            staged(&rig),
        ));
    }
    assert_eq!(
        seen,
        vec![
            (
                Some(Event::Booted {
                    cause: Some(SnapshotCause::FirstSync)
                }),
                "snapshot",
                false,
                vec![]
            ),
            (Some(Event::Synced { files: 1 }), "at", true, vec![2]),
            (Some(Event::Synced { files: 1 }), "at", false, vec![2, 3]),
        ]
    );
}

/// The debt is work a drain waits for: it is due while owed and the WAL index is not reset
/// ahead of the WAL, and it stays owed through the reset.
#[test]
fn a_reset_wal_index_holds_the_cap_back_and_keeps_it_owed() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    for at in 0..2 {
        rig.tick(&mut actor, T0.saturating_add(at));
    }
    assert!(cap_owed(&actor) && actor.cap_due());
    let committed = rig.wal.committed().unwrap().end();
    actor.engine.course.set_tail(Tail::Reset(committed));
    assert!(cap_owed(&actor) && !actor.cap_due());
    actor.engine.course.set_tail(Tail::More);
    assert!(cap_owed(&actor) && actor.cap_due());
    actor.engine.course.set_tail(Tail::Synced);
    assert!(cap_owed(&actor) && actor.cap_due());
}

/// A restart that continues from a staged bridge owes its cap: the next sync stages it.
#[test]
fn a_restart_over_a_staged_bridge_boots_owing_its_cap() {
    let mut rig = bridge_only();
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!((kind(&actor), cap_owed(&actor)), ("at", true));
    assert!(actor.cap_due());
}

/// A restart whose newest staged file is the cap, or any one-id file, owes nothing.
#[test]
fn a_restart_over_a_staged_cap_boots_owing_nothing() {
    let mut rig = bridge_only();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0 + 2);
    assert_eq!(staged(&rig), vec![2, 3], "the bridge and its cap");
    let mut actor = Actor::new(cfg());
    let boot = rig.tick(&mut actor, T0 + 3);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    assert_eq!((kind(&actor), cap_owed(&actor)), ("at", false));
    assert!(!actor.cap_due());
}

/// A boot that snapshots owes no cap: the snapshot it stages names its own debt, whether the
/// operator asked for it or a staged file the boot could not read made it necessary.
#[test]
fn a_restart_that_snapshots_boots_owing_nothing() {
    let mut rig = bridge_only();
    let mut actor = Actor::new(cfg());
    actor.request_snapshot();
    rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        (kind(&actor), cap_owed(&actor)),
        ("at, snapshot pending", false)
    );

    let mut rig = bridge_only();
    tear(&rig, 2, truncated);
    let mut actor = Actor::new(cfg());
    let mut now = T0 + 2;
    for _ in 0..2 {
        let tick = rig.tick(&mut actor, now);
        if let Some(Next::At(at)) = next_of(&tick) {
            now = now.max(at.unix_millis());
        }
    }
    assert_eq!((kind(&actor), cap_owed(&actor)), ("snapshot", false));
    assert_eq!(
        staged(&rig),
        Vec::<u64>::new(),
        "the torn bridge was dropped"
    );
}

/// A checkpoint that stages a file after a bridge pays the cap: the file ends at an id of its
/// own, as the cap would, and nothing is staged for the cap afterwards.
#[test]
fn a_file_a_checkpoint_staged_pays_the_cap() {
    let mut config = cfg();
    config.checkpoint.min_pages = Some(nz(1));
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.tick(&mut actor, T0);
    *rig.staging.commits_on_upload.lock().unwrap() = Some((rig.wal.clone(), 3));
    let tick = rig.tick(&mut actor, T0 + 1);
    assert!(
        matches!(event(&tick), Some(Event::Checkpointed { .. })),
        "{tick:?}"
    );
    assert_eq!(
        staged(&rig),
        vec![2, 3, 4],
        "the bridge, then two files of the tick"
    );
    assert!(!cap_owed(&actor) && !actor.cap_due());
    let next = rig.tick(&mut actor, T0 + 2);
    assert!(matches!(event(&next), Some(Event::Uploaded(_))), "{next:?}");
    assert_eq!(staged(&rig), vec![2, 3, 4], "no cap was staged after them");
}

/// What a run of ticks after a drop did: every tick, and what the two stores hold.
fn after_a_drop(owed: bool) -> (String, Vec<u64>, Vec<u64>) {
    let (mut rig, mut actor) = caught_up();
    rig.commit(2);
    rig.tick(&mut actor, T0 + 1);
    let held = staged(&rig);
    let from = *held.last().unwrap();
    if owed {
        owe_cap(&mut actor);
    }
    let dropped = rig.lose_staged(&mut actor, from, T0 + 2);
    assert_eq!(
        event(&dropped),
        Some(&Event::Resnapshot(
            SnapshotCause::NewestStagedFileUnreadable
        ))
    );
    assert_eq!(kind(&actor), "snapshot");
    let ticks = rig.follow(&mut actor, T0 + 2, 40);
    let remote = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .collect();
    (format!("{ticks:?}"), staged(&rig), remote)
}

/// A staged file dropped makes the next sync a snapshot, which stages its own debt: a cap owed
/// before the drop changes nothing after it.
#[test]
fn a_cap_owed_before_a_drop_changes_nothing_after_it() {
    assert_eq!(after_a_drop(true), after_a_drop(false));
}

/// A drop that fails part-way, newest first, leaves the course naming the newest file, which
/// it deleted. The next sync step stages on from that position, over the hole; nothing reads
/// or sends the file that is gone, and the retried drop deletes everything from the diverged
/// id on, the file staged over the hole with it, and sets the course to a snapshot.
#[test]
fn a_failed_drop_leaves_the_course_naming_the_file_it_deleted() {
    let (mut rig, mut actor, mut now) = a_divergence_at_two_before_its_failing_drop(1);
    let at = |actor: &Actor| (kind(actor), actor.position().map(|p| p.txid().get()));
    assert_eq!(staged(&rig), vec![3, 4]);
    let mut stand = |rig: &mut Rig, actor: &mut Actor| {
        let tick = rig.tick(actor, now);
        if let Some(Next::At(wake)) = next_of(&tick) {
            now = now.max(wake.unix_millis());
        }
        tick
    };
    let synced = stand(&mut rig, &mut actor);
    assert_eq!(event(&synced), Some(&Event::Synced { files: 1 }));
    assert_eq!(staged(&rig), vec![3, 4, 5]);
    let failed = stand(&mut rig, &mut actor);
    assert!(
        matches!(
            event(&failed),
            Some(Event::Retrying {
                fault: Fault::LocalIo,
                ..
            })
        ),
        "{failed:?}"
    );
    assert_eq!(staged(&rig), vec![3, 4], "the newest file, 5, is gone");
    assert_eq!(at(&actor), ("at", Some(5)), "and the course still names it");
    assert_eq!(actor.staged(), Txid::new(5));
    rig.commit(4);
    let synced = stand(&mut rig, &mut actor);
    assert_eq!(event(&synced), Some(&Event::Synced { files: 1 }));
    assert_eq!(
        staged(&rig),
        vec![3, 4, 6],
        "staged on from 5, over the hole"
    );
    assert_eq!(at(&actor), ("at", Some(6)));
    let mut dropped = None;
    for _ in 0..10 {
        let tick = stand(&mut rig, &mut actor);
        if matches!(event(&tick), Some(Event::Resnapshot(_))) {
            dropped = Some(tick);
            break;
        }
        let read_five = rig
            .staging
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| key.range().max().get() == 5);
        assert!(!read_five, "the deleted file was read: {tick:?}");
        let on_replica: Vec<u64> = Rig::files(&rig.remote, Level::ZERO)
            .iter()
            .map(|f| f.key.range().max().get())
            .collect();
        assert_eq!(on_replica, vec![2, 3, 4], "nothing was sent: {tick:?}");
    }
    assert!(dropped.is_some(), "the drop never ran again");
    assert_eq!(staged(&rig), Vec::<u64>::new());
    assert_eq!(at(&actor), ("snapshot", None));
}
/// A drain has not finished while a cap is owed: a reader that checks the replica's newest
/// position by a one-id file finds one only after it is staged and sent.
#[test]
fn a_drain_does_not_finish_while_a_cap_is_owed() {
    let (mut rig, mut actor) = caught_up();
    assert!(actor.settled(&mut rig.wal));
    owe_cap(&mut actor);
    assert!(!actor.settled(&mut rig.wal));
}
