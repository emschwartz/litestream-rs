//! A level-9 snapshot whose commit the store rejected after publishing it.

use super::*;
use crate::store::CorruptCause;

fn rejected(key: Option<FileKey>) -> StoreError {
    StoreError::Corrupt {
        key,
        cause: CorruptCause::ChecksumMismatch { part: None },
    }
}

/// Ticks until the top compaction level is published: the next upload to the
/// replica is then the first snapshot.
pub(super) fn before_first_snapshot() -> (Rig, Actor) {
    before_first_snapshot_with(cfg())
}

/// [`before_first_snapshot`] under `config`.
pub(super) fn before_first_snapshot_with(config: ActorConfig) -> (Rig, Actor) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(config.clone());
    // Establish txid 1 and move the initial [1, 1] base to level 0 (as pre-v0.5.21 replicas
    // hold it) so the engine has no level-9 snapshot yet.
    rig.settle(&mut actor, T0);
    let snap_key = FileKey::snapshot(Txid::MIN);
    let l0_key = FileKey::staged(Txid::MIN);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let bytes = block_on(rig.remote.inner.read(&snap_key, 0, all)).unwrap();
    block_on(rig.remote.inner.delete(&[snap_key])).unwrap();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&l0_key, ts(T0), crate::store::WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    let mut actor = Actor::new(config);
    let top = Level::new(cfg().maintenance.top().get()).unwrap();
    // The first snapshot goes before any level, so this state (every level compacted, no
    // snapshot) is the one a first snapshot that failed leaves: refuse the first attempt, which
    // backs the snapshot off while the levels run.
    let mut refused = false;
    for _ in 0..20 {
        if !refused && actor.booted() {
            rig.remote
                .inner
                .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
            refused = true;
        }
        let tick = rig.tick(&mut actor, T0);
        if let Some(Event::Maintained {
            event: MaintainedEvent::Compacted(info),
            ..
        }) = event(&tick)
            && info.key.level() == top
        {
            assert!(Rig::files(&rig.remote, Level::SNAPSHOT).is_empty());
            // The test clock stands still: the backoff would never end.
            actor
                .engine
                .maintain
                .state
                .record_snapshot(Timestamp::from_unix_millis(T0), None);
            return (rig, actor);
        }
    }
    panic!("the top level never compacted");
}

fn is_rejection(tick: &Tick) -> bool {
    matches!(
        event(tick),
        Some(Event::Retrying {
            fault: Fault::UploadChecksumMismatch,
            ..
        })
    )
}

/// A snapshot the store took and then refused against its checksum is not deleted: S3 checks
/// the body before the key, so the key may hold an earlier attempt's sound snapshot
/// (`docs/decisions/D280.md`).
#[test]
fn a_refused_snapshot_is_kept() {
    let (mut rig, mut actor) = before_first_snapshot();
    rig.remote
        .inner
        .inject_failure_after_publish(rejected(None));
    let tick = rig.tick(&mut actor, T0);
    assert!(is_rejection(&tick), "{tick:?}");
    let [kept] = Rig::files(&rig.remote, Level::SNAPSHOT)[..] else {
        panic!("the refused snapshot is still listed");
    };
    let seen = rig.follow(&mut actor, T0, 200);
    no_stop(&seen);
    assert!(!rig.remote.deleted().contains(&kept.key));
    assert_eq!(restored(&rig), 1);
}

/// A snapshot the store joined from another number of parts is this attempt's own: it is
/// deleted and taken again, never left as cover.
#[test]
fn a_snapshot_joined_from_another_number_of_parts_is_deleted_and_taken_again() {
    let (mut rig, mut actor) = before_first_snapshot();
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Corrupt {
            key: None,
            cause: CorruptCause::PartCountMismatch { sent: 2 },
        });
    let tick = rig.tick(&mut actor, T0);
    assert!(
        matches!(
            event(&tick),
            Some(Event::Retrying {
                fault: Fault::UploadAmbiguous,
                ..
            })
        ),
        "{tick:?}"
    );
    assert!(Rig::files(&rig.remote, Level::SNAPSHOT).is_empty());
    let seen = rig.follow(&mut actor, T0, 200);
    no_stop(&seen);
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), 1);
    assert_eq!(restored(&rig), 1);
}

/// The one delete of a rejected snapshot fails, so the bad object stays listed. The snapshot is
/// written again over it after its wait, in the same window and with no new commit
/// (`docs/decisions/D783.md`).
#[test]
fn a_rejected_snapshot_whose_delete_failed_is_written_again() {
    let (mut rig, mut actor) = before_first_snapshot();
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Corrupt {
            key: None,
            cause: CorruptCause::PartCountMismatch { sent: 2 },
        });
    rig.remote
        .inner
        .inject_failure(StoreOp::Delete, transient(StoreOp::Delete));
    rig.tick(&mut actor, T0);
    let [bad] = Rig::files(&rig.remote, Level::SNAPSHOT)[..] else {
        panic!("the rejected snapshot is still listed");
    };
    // The clock stops at the end of the wait: an engine that counts the bad object as its
    // window's snapshot has nothing to do before the next window.
    let seen: Vec<_> = (0..50).map(|_| rig.tick(&mut actor, T0 + 10_000)).collect();
    no_stop(&seen);
    let written = |tick: &&Tick| {
        matches!(
            event(tick),
            Some(Event::Maintained {
                event: MaintainedEvent::Snapshot(info),
                ..
            }) if info.key == bad.key
        )
    };
    assert_eq!(seen.iter().filter(written).count(), 1, "{seen:?}");
    assert_eq!(restored(&rig), 1);
}

/// A store that rejects a second snapshot, with none written since the first, is reported on the
/// maintenance task, and only a written snapshot ends that: another job's success does not
/// (`docs/decisions/D783.md`).
#[test]
fn a_snapshot_rejected_twice_is_reported_until_one_is_written() {
    let reject = |rig: &Rig| {
        rig.remote
            .inner
            .inject_failure_after_publish(StoreError::Corrupt {
                key: None,
                cause: CorruptCause::PartCountMismatch { sent: 2 },
            });
    };
    let cause = |actor: &Actor| actor.degraded(Task::Maintenance).map(|was| was.cause);
    let stalled = DegradedCause::Stalled(Stall::UploadAmbiguous);
    let (mut rig, mut actor) = before_first_snapshot();
    reject(&rig);
    let tick = rig.tick(&mut actor, T0);
    assert!(
        matches!(
            event(&tick),
            Some(Event::Retrying {
                fault: Fault::UploadAmbiguous,
                ..
            })
        ),
        "{tick:?}"
    );
    assert_eq!(cause(&actor), None, "the first rejection is only retried");
    reject(&rig);
    let after_wait = T0 + 10_000;
    let mut seen = Vec::new();
    while cause(&actor).is_none() && seen.len() < 50 {
        seen.push(rig.tick(&mut actor, after_wait));
    }
    assert_eq!(cause(&actor), Some(stalled), "{seen:?}");
    let last = seen.last().and_then(event);
    assert!(
        matches!(
            last,
            Some(Event::Degraded {
                task: Task::Maintenance,
                cause,
                ..
            }) if *cause == stalled
        ),
        "{last:?}"
    );
    // Past the snapshot's wait, another job's success.
    actor.maintained(ts(T0 + 3_600_000));
    assert_eq!(cause(&actor), Some(stalled));
    let seen = rig.follow(&mut actor, after_wait, 200);
    no_stop(&seen);
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), 1);
    assert_eq!(cause(&actor), None, "{seen:?}");
}

/// The snapshot a drain ends with on request is a written one too: it ends the report of the
/// rejected ones before it (`docs/decisions/D783.md`).
#[test]
fn a_final_snapshot_ends_the_report_of_rejected_ones() {
    use crate::actor::FinalSnapshot;
    let (mut rig, mut actor) = before_first_snapshot();
    let after_wait = T0 + 10_000;
    for at in [T0, after_wait] {
        rig.remote
            .inner
            .inject_failure_after_publish(StoreError::Corrupt {
                key: None,
                cause: CorruptCause::PartCountMismatch { sent: 2 },
            });
        let rejected = (0..50).any(|_| {
            let tick = rig.tick(&mut actor, at);
            matches!(
                event(&tick),
                Some(
                    Event::Retrying {
                        fault: Fault::UploadAmbiguous,
                        ..
                    } | Event::Degraded {
                        task: Task::Maintenance,
                        ..
                    }
                )
            )
        });
        assert!(rejected, "no snapshot was rejected at {at}");
    }
    let cause = |actor: &Actor| actor.degraded(Task::Maintenance).map(|was| was.cause);
    assert_eq!(
        cause(&actor),
        Some(DegradedCause::Stalled(Stall::UploadAmbiguous))
    );
    actor.request_final_snapshot();
    actor.begin_shutdown(drain_deadline(ts(after_wait)));
    let seen = rig.follow(&mut actor, after_wait, 40);
    assert!(
        matches!(actor.final_snapshot(), FinalSnapshot::Written(_)),
        "{seen:?}"
    );
    assert_eq!(cause(&actor), None, "{seen:?}");
}

/// A snapshot that fails before its commit published nothing, so nothing is
/// deleted: the key may hold an earlier good object. A part the store refused against its
/// checksum is such a failure, and so is a file a directory store found short before its rename.
#[test]
fn a_snapshot_that_fails_before_its_commit_deletes_nothing() {
    let refused_part = StoreError::Corrupt {
        key: None,
        cause: CorruptCause::ChecksumMismatch {
            part: crate::store::PartNumber::new(1),
        },
    };
    let short_before_the_rename = StoreError::Corrupt {
        key: None,
        cause: CorruptCause::CommitSizeMismatch {
            wrote: 10,
            stored: 9,
            removed: true,
        },
    };
    for (failure, expected) in [
        (transient(StoreOp::Upload), Fault::StoreTransient),
        (short_before_the_rename, Fault::StoreTransient),
        (refused_part, Fault::UploadChecksumMismatch),
    ] {
        let (mut rig, mut actor) = before_first_snapshot();
        let before = rig.remote.deleted();
        rig.remote.inner.inject_failure(StoreOp::Upload, failure);
        let tick = rig.tick(&mut actor, T0);
        assert_eq!(rig.remote.deleted(), before, "{expected:?}");
        assert!(
            matches!(event(&tick), Some(Event::Retrying { fault, .. }) if *fault == expected),
            "{tick:?}"
        );
    }
}

fn created(info: &FileInfo) -> i64 {
    info.created_at().unwrap().at().unix_millis()
}

/// A clock that steps back across a restart, with staging intact: the new engine's clamp
/// starts from the newest staged file's header, so it stamps its next file no earlier than
/// the files the engine before it wrote. Its snapshots do not go backwards either: the next
/// one waits until the clock's snapshot window starts after the newest snapshot's created-at
/// time, and is stamped then.
#[test]
fn a_clock_stepped_back_across_a_restart_stamps_nothing_earlier() {
    let day: i64 = 86_400_000;
    let (mut rig, mut actor) = before_first_snapshot();
    rig.follow(&mut actor, T0, 50);
    let [first] = Rig::files(&rig.remote, Level::SNAPSHOT)[..] else {
        panic!("one snapshot");
    };
    let mut actor = Actor::new(cfg());
    let back = T0 - 3_600_000;
    rig.commit(2);
    let seen = rig.follow(&mut actor, back, 50);
    no_stop(&seen);
    let newest_l0 = Rig::files(&rig.remote, Level::ZERO)
        .into_iter()
        .max_by_key(|info| info.key.range().max())
        .unwrap();
    assert_eq!(newest_l0.key.range().max().get(), 2);
    assert!(
        created(&newest_l0) >= created(&first),
        "the new engine stamped transaction 2 before the snapshot of transaction 1"
    );
    assert_eq!(
        Rig::files(&rig.remote, Level::SNAPSHOT),
        vec![first],
        "no snapshot while the clock is behind the newest one"
    );
    let seen = rig.follow(&mut actor, T0 + day + 1, 300);
    no_stop(&seen);
    let [second] = Rig::files(&rig.remote, Level::SNAPSHOT)[..] else {
        panic!("one snapshot after retention");
    };
    assert_eq!(second.key.range().max().get(), 2);
    assert!(created(&second) > created(&first));
}
