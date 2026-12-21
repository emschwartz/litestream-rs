//! The boot gate (`crate::takeover`): replica files above where staging
//! stood must be vouched for by the live WAL, or covered by a takeover
//! record, before a boot builds on them; otherwise it stops.

use super::*;
use crate::TakeoverRecord;
use crate::actor::boot::{BootGate, BootStep};
use crate::identity::counter::build::{counter_page, schema_page};

fn go_like_actor() -> Actor {
    Actor::new(cfg())
}

/// A replica caught up through transaction 3 by an engine whose staging
/// still holds 3; returns the rig.
fn three() -> Rig {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    rig
}

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn booted(tick: &Tick) -> Option<Option<SnapshotCause>> {
    match event(tick) {
        Some(Event::Booted { cause }) => Some(*cause),
        Some(_) | None => None,
    }
}

/// Wiped staging, the same WAL generation: the WAL holds the replica's newest file, so the boot
/// continues from it with no stop and no snapshot, and with nothing new to stage it puts
/// nothing.
#[test]
fn a_wiped_staging_in_the_same_wal_generation_continues() {
    let mut rig = three();
    rig.staging = Counting::default();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    assert_eq!(actor.refused_through(), None);
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3)]);
    assert_eq!(snapshots(&rig), vec![1], "no copy of the whole database");
    assert_eq!(rig.takeover, None);
    assert_eq!(super::restored(&rig), 3);
}

/// Wiped staging, and the database committed once more since the replica's newest file: the
/// WAL vouches for that file, so the boot continues from it and stages the new commit as 4. The
/// identity check cannot answer this one (the database is ahead of the replica, so it differs), which
/// is what tells the WAL's vouching apart from it.
#[test]
fn a_wiped_staging_with_commits_the_replica_lacks_continues_on_the_wals_word() {
    let mut rig = three();
    rig.staging = Counting::default();
    rig.commit(4);
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    assert_eq!(actor.refused_through(), None);
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
    assert_eq!(snapshots(&rig), vec![1], "no copy of the whole database");
    assert_eq!(super::restored(&rig), 4);
}

/// Wiped staging, and the WAL restarts between the boot that continued from the replica's newest
/// file and the first step: the next file is a plain 4 and the replica restores to the commit.
#[test]
fn a_wal_restart_after_a_boot_over_the_replicas_newest_file_continues_with_the_next_file() {
    let mut rig = three();
    rig.staging = Counting::default();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    rig.wal.force_restart();
    rig.commit(4);
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(ranges(&rig.remote), vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
    assert_eq!(snapshots(&rig), vec![1]);
    assert_eq!(super::restored(&rig), 4);
}

/// Staging lost its newest files but the WAL still holds the replica's newest: vouched, so the
/// boot continues from it with no `BehindRemote` snapshot.
#[test]
fn staging_behind_a_replica_the_wal_vouches_for_continues() {
    let mut rig = three();
    let keys: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max() > Txid::MIN)
        .collect();
    assert!(!keys.is_empty());
    block_on(rig.staging.inner.delete(&keys)).unwrap();
    if Rig::files(&rig.staging, Level::ZERO).is_empty() {
        copy_first_file(&rig.remote.inner, &rig.staging.inner);
    }
    assert_eq!(staged(&rig), vec![1], "staging is behind, not empty");
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    assert_eq!(actor.refused_through(), None);
}

/// A foreign writer put a file above everything while the engine was down
/// (it never saw it): nothing vouches for it, so
/// the boot stops and names the replica's newest transaction, and writes
/// nothing.
#[test]
fn a_foreign_file_put_while_the_engine_was_down_stops_the_boot() {
    let mut rig = three();
    super::second_writer::put_foreign(&rig, 4);
    let before = Rig::files(&rig.remote, Level::ZERO).len();
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(4)));
    assert_eq!(Rig::files(&rig.remote, Level::ZERO).len(), before);
}

/// A VM restored to an older image: database, WAL and staging all put back,
/// so the replica holds this database's own later files, which the restored
/// WAL no longer holds. Nothing local tells them from a foreign writer's:
/// a stop. A takeover through the replica's newest then lets the boot take
/// the snapshot above them.
#[test]
fn a_vm_restore_stops_until_a_takeover_covers_the_replica() {
    let mut rig = three();
    let old_staging = Counting::default();
    copy_first_file(&rig.remote.inner, &old_staging.inner);
    rig.staging = old_staging;
    rig.wal.force_restart();
    rig.commit(7);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    let tip = actor.refused_through().unwrap();
    let mut actor = go_like_actor();
    actor.remember_takeover(TakeoverRecord::through(tip));
    let boot = rig.tick(&mut actor, T0 + 3);
    assert!(
        matches!(
            booted(&boot),
            Some(Some(SnapshotCause::BehindRemote { .. }))
        ),
        "{boot:?}"
    );
}

/// A takeover covers only what the replica held when it was taken: another
/// writer's file above it stops the boot again.
#[test]
fn a_takeover_does_not_cover_a_foreign_file_above_it() {
    let mut rig = three();
    rig.staging = Counting::default();
    rig.wal.force_restart();
    rig.commit(7);
    super::second_writer::put_foreign(&rig, 4);
    let mut actor = go_like_actor();
    actor.remember_takeover(TakeoverRecord::through(tx(3)));
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(4)));
}

/// The engine drops its own staged files the replica holds (the newest
/// turned unreadable), and the process dies before the snapshot that
/// replaces them is staged; meanwhile the WAL restarts, so it no longer
/// holds the replica's newest range. Before deleting anything the engine had
/// the driver keep a takeover through what staging vouched for, so the next
/// boot takes the snapshot instead of refusing its own files.
#[test]
fn a_crash_between_the_engines_own_drop_and_its_snapshot_is_not_a_refusal() {
    let mut rig = three();
    super::tear(&rig, 3, super::flipped);
    let mut actor = go_like_actor();
    // Tick until the boot that drops them, and no further: the process dies
    // there, before the snapshot that replaces them is staged.
    let mut now = T0 + 2;
    let mut seen = Vec::new();
    for _ in 0..20 {
        let tick = rig.tick(&mut actor, now);
        if let Some(Event::Retrying { until, .. }) = event(&tick) {
            now = now.max(until.unix_millis());
        }
        let dropped = matches!(
            booted(&tick),
            Some(Some(SnapshotCause::NewestStagedFileUnreadable))
        );
        seen.push(tick);
        if dropped {
            break;
        }
    }
    assert!(
        matches!(
            seen.last().and_then(booted),
            Some(Some(SnapshotCause::NewestStagedFileUnreadable))
        ),
        "{seen:?}"
    );
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(3)));
    assert!(staged(&rig).iter().all(|n| *n < 3), "{:?}", staged(&rig));
    rig.wal.force_restart();
    rig.commit(7);
    let mut next = go_like_actor();
    next.remember_takeover(rig.takeover.unwrap());
    let seen = rig.follow(&mut next, T0 + 3, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(next.refused_through(), None);
}

/// A meta directory that refuses the record: the engine deletes nothing, and
/// the task waits its backoff between asks instead of spinning.
#[test]
fn a_takeover_the_driver_cannot_write_keeps_the_staged_files_and_waits() {
    let mut rig = three();
    super::tear(&rig, 3, super::flipped);
    let before = staged(&rig);
    let mut actor = go_like_actor();
    let mut now = T0 + 2;
    let mut asked = 0;
    let mut waited = false;
    for _ in 0..20 {
        let env = Env {
            wal: &mut rig.wal,
            db: &mut rig.db,
            ck: &mut rig.ck,
            staging: &rig.staging,
            remote: &rig.remote,
            clock: &FakeClock::new(ts(now)),
            notice: &mut |_| {},
        };
        let tick = block_on(actor.tick(env, ts(now)));
        match event(&tick) {
            Some(Event::TakeoverWanted(_)) => asked += 1,
            Some(Event::Retrying {
                fault: Fault::LocalIo,
                until,
                ..
            }) => {
                waited = true;
                now = now.max(until.unix_millis());
            }
            Some(Event::Retrying { until, .. }) => now = now.max(until.unix_millis()),
            Some(_) | None => {}
        }
    }
    assert!(asked >= 2, "it asks again after the wait");
    assert!(waited, "an unanswered ask waits its backoff");
    assert_eq!(staged(&rig), before, "nothing is deleted unrecorded");
}

/// Transaction 4's put lands on the replica but comes back with the wrong
/// checksum, and the delete that would clear it fails: the replica holds 4,
/// unconfirmed. Its staged copy then reads back damaged twice in a row
/// (`flipped`), so the running engine keeps a takeover record through 4 and
/// drops it, and a snapshot replaces it. Returns the rig, the actor, and when
/// the snapshot is due.
fn own_upload_unconfirmed_then_dropped() -> (Rig, Actor, i64) {
    own_upload_unconfirmed_then_dropped_under(cfg())
}

fn own_upload_unconfirmed_then_dropped_under(config: ActorConfig) -> (Rig, Actor, i64) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    rig.commit(4);
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Corrupt {
            key: None,
            cause: crate::store::CorruptCause::ChecksumMismatch { part: None },
        });
    rig.remote.inner.inject_failure(
        StoreOp::Delete,
        StoreError::Transient {
            op: StoreOp::Delete,
            kind: ErrorKind::ConnectionReset,
        },
    );
    let mut now = T0 + 2;
    let mut mismatched = false;
    for _ in 0..20 {
        let tick = rig.tick(&mut actor, now);
        if let Some(Event::Retrying { fault, until, .. }) = event(&tick) {
            now = now.max(until.unix_millis());
            if *fault == Fault::UploadChecksumMismatch {
                mismatched = true;
                break;
            }
        }
    }
    assert!(mismatched, "the put of 4 reported another checksum");
    let remote = Rig::files(&rig.remote, Level::ZERO);
    assert!(
        remote.iter().any(|f| f.key.range().max() == tx(4)),
        "{remote:?}"
    );
    super::tear(&rig, 4, super::flipped);
    (rig, actor, now)
}

/// The staging write of the snapshot that replaces the dropped file fails
/// once, so a listing runs before the snapshot is staged. It finds 4 above
/// where staging now stands. That is the engine's own upload, which its
/// record vouched for: the listing confirms it and the snapshot goes above
/// it.
#[test]
fn a_listing_after_a_running_drop_takes_the_vouched_upload_as_its_own() {
    let (mut rig, mut actor, now) = own_upload_unconfirmed_then_dropped();
    rig.staging.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::ConnectionReset,
        },
    );
    let seen = rig.follow(&mut actor, now, 60);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(4)));
    assert_eq!(super::restored(&rig), 4);
}

/// The listing after the drop fails once, so the snapshot is staged first
/// and takes id 4, which the replica already holds with the engine's own
/// unconfirmed upload. The next listing finds the two differ. Within the ids
/// its own drop vouched for, the replica's copy stands and the staged
/// snapshot goes, as for a staged file that changed.
#[test]
fn a_snapshot_on_an_id_a_running_drop_vouched_for_gives_way_to_the_replicas_copy() {
    let (mut rig, mut actor, now) = own_upload_unconfirmed_then_dropped();
    rig.remote.inner.inject_failure(
        StoreOp::List,
        StoreError::Transient {
            op: StoreOp::List,
            kind: ErrorKind::ConnectionReset,
        },
    );
    let seen = rig.follow(&mut actor, now, 60);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 4);
}

/// A drop vouched for 4, the replica lacks it, and the snapshot put at 4 is taken one byte short.
/// Two failed reads of it read as a divergence (`docs/decisions/D351.md`), so it stands. Restores
/// of 4 and above refuse it, never giving an earlier state, until the next level-9 snapshot;
/// those below it are exact (`docs/decisions/D377.md`).
#[test]
fn a_short_upload_at_a_vouched_id_stands_and_restores_refuse_it_until_the_next_snapshot() {
    let day: i64 = 86_400_000;
    let (mut rig, mut actor, mut now) = own_upload_unconfirmed_then_dropped_under(super::cfg());
    let four = FileKey::staged(tx(4));
    // The fixture's own failed delete is spent first.
    drop(block_on(rig.remote.inner.delete(&[four])));
    block_on(rig.remote.inner.delete(&[four])).unwrap();
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Corrupt {
            key: None,
            cause: crate::store::CorruptCause::CommitSizeMismatch {
                wrote: 2,
                stored: 1,
                removed: false,
            },
        });
    let mut short = false;
    for _ in 0..20 {
        let tick = rig.tick(&mut actor, now);
        if let Some(Event::Retrying { fault, until, .. }) = event(&tick) {
            now = now.max(until.unix_millis());
            if *fault == Fault::UploadAmbiguous {
                short = true;
                break;
            }
        }
    }
    assert!(short, "the put of 4 was acknowledged short");
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut bytes = block_on(rig.remote.inner.read(&four, 0, all)).unwrap();
    bytes.pop();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&four, ts(now), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    let get = |rig: &Rig, target| {
        let sink = MemSink::new();
        block_on(restore(&rig.remote.inner, target, sink.clone()))
            .map(|_| sink.published().unwrap().page(1).unwrap()[0])
    };
    rig.follow(&mut actor, now, 10);
    assert_eq!(
        block_on(rig.remote.inner.read(&four, 0, all)).unwrap(),
        bytes,
        "the short object stands"
    );
    for target in [
        RestoreTarget::Latest,
        RestoreTarget::Txid(tx(4)),
        RestoreTarget::Txid(tx(5)),
        RestoreTarget::AsOf(ts(now + 1)),
    ] {
        let refused = get(&rig, target);
        assert!(
            matches!(&refused, Err(crate::RestoreError::File { key, .. }) if *key == four),
            "{target:?}: {refused:?}"
        );
    }
    assert_eq!(get(&rig, RestoreTarget::Txid(tx(3))).unwrap(), 3);
    rig.commit(5);
    rig.follow(&mut actor, T0 + day + 1, 40);
    assert_eq!(get(&rig, RestoreTarget::Latest).unwrap(), 5);
    get(&rig, RestoreTarget::Txid(tx(4))).unwrap_err();
}

/// The drop leaves nothing to upload, and the staging write of the
/// snapshot that replaces it fails once, at a time maintenance is due to
/// list the replica. Maintenance runs only while uploads are idle, and it
/// takes a file past everything the engine staged or confirmed for another
/// writer's. The drop therefore marks the uploads to list first: the
/// listing confirms 4 as the engine's own before maintenance looks. Without
/// that, maintenance would find 4 and stop for another writer.
#[test]
fn maintenance_after_a_running_drop_waits_for_the_listing_that_confirms_its_upload() {
    let (mut rig, mut actor, now) = own_upload_unconfirmed_then_dropped();
    rig.staging.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::ConnectionReset,
        },
    );
    let seen = rig.follow(&mut actor, super::listing_due(now), 60);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(4)));
    assert_eq!(super::restored(&rig), 4);
}

/// The drop leaves the replica's copy of 4 short, so it does not decode: the uploader's listing
/// cannot confirm it and the upload task degrades `RemoteCorrupt`. Staging refuses the snapshot
/// for a while, so nothing is staged above 3 when maintenance lists and finds 4. That is the
/// engine's own upload, which its drop vouched for (UP-10), so maintenance waits; it never stops
/// for another writer.
#[test]
fn maintenance_before_the_snapshot_takes_an_id_a_running_drop_vouched_for_as_its_own() {
    let (mut rig, mut actor, now) = own_upload_unconfirmed_then_dropped_under(super::cfg());
    let four = FileKey::staged(tx(4));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut bytes = block_on(rig.remote.inner.read(&four, 0, all)).unwrap();
    bytes.pop();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&four, ts(now), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
    for _ in 0..8 {
        rig.staging.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            },
        );
    }
    let seen = rig.follow(&mut actor, now, 30);
    let listed_early = seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Maintained {
                event: MaintainedEvent::Waiting { held: None },
                ..
            })
        )
    });
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert!(
        listed_early,
        "maintenance listed before the snapshot: {seen:?}"
    );
}

/// The same at a boot. The last process's put of 3 left the object one byte short. The boot reads
/// it torn beside a whole staged 3, to be put over it, but the staged 2 is damaged, so it keeps a
/// takeover record through 3 and drops both. Staging refuses the next file for a while, so nothing
/// is staged above 1 when maintenance lists and finds 3. That is the engine's own upload: it
/// waits, and the next file staged at 3 goes over the short one.
#[test]
fn maintenance_after_a_boot_dropped_the_copy_for_a_torn_tail_takes_the_tail_as_its_own() {
    let mut rig = three();
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut bytes = block_on(rig.remote.inner.read(&FileKey::staged(tx(3)), 0, all)).unwrap();
    bytes.pop();
    super::witness::put_l0(&rig.remote.inner, 3, &bytes);
    super::tear(&rig, 2, super::flipped);
    for _ in 0..2 {
        rig.staging.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            },
        );
    }
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 60);
    no_stop(&seen);
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(3)));
    let at = |wanted: fn(&Event) -> bool| seen.iter().filter_map(event).position(wanted);
    let listed = at(|event| matches!(event, Event::Maintained { .. }));
    let staged = at(|event| matches!(event, Event::Synced { .. }));
    assert!(listed.is_some() && listed < staged, "{seen:?}");
    assert_eq!(super::restored(&rig), 3);
}

/// The replica refuses every begin, so the engine stages 4, 5 and 6 but sends no put past 3.
/// Then staging is wiped, and another writer puts its own file at 5. The drop vouches only for
/// ids the engine sent a put's commit for, as its takeover record does, so the file at 5 is
/// another writer's: the engine stops before any listing confirms it or any compaction takes it
/// as input.
#[test]
fn a_running_drop_vouches_for_no_id_the_engine_never_sent() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(super::cfg());
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    for _ in 0..6 {
        rig.remote.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            },
        );
    }
    let mut now = T0 + 2;
    for n in 4..=6 {
        rig.commit(n);
        for _ in 0..3 {
            if let Tick::Ran {
                next: Next::At(at), ..
            } = rig.tick(&mut actor, now)
            {
                now = now.max(at.unix_millis());
            }
        }
    }
    assert_eq!(actor.staged(), Some(tx(6)));
    assert_eq!(actor.engine.reach.own_reach(), Some(tx(3)));
    let staged: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key)
        .collect();
    block_on(rig.staging.inner.delete(&staged)).unwrap();
    super::second_writer::put_foreign(&rig, 5);
    let seen = rig.follow(&mut actor, now, 400);
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(3)));
    let stop = seen
        .iter()
        .position(|tick| *tick == Tick::Stopped(StopCause::OtherWriter));
    assert!(stop.is_some(), "{seen:?}");
    let before = &seen[..stop.unwrap_or(0)];
    assert!(
        !before.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(_),
                ..
            }) | Some(Event::Uploaded(Did::Listed { .. }))
        )),
        "{seen:?}"
    );
}

/// The replica refuses the first begin of 4, so 4 stays staged. Then its staged copy reads
/// wrong, so no put of 4 reaches its commit, and the engine drops it, while another writer
/// puts its own file at 4. A put that fails before its commit published nothing, so the drop
/// vouches only through 3 and the file at 4 is another writer's: the engine stops, and never
/// takes it as its own.
#[test]
fn a_running_drop_vouches_for_no_id_whose_put_failed_before_its_commit() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(super::cfg());
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    rig.remote.inner.inject_failure(
        StoreOp::Upload,
        StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::ConnectionReset,
        },
    );
    rig.commit(4);
    let mut now = T0 + 2;
    let refused = (0..10).any(|_| {
        let tick = rig.tick(&mut actor, now);
        if let Tick::Ran {
            next: Next::At(at), ..
        } = &tick
        {
            now = now.max(at.unix_millis());
        }
        matches!(
            event(&tick),
            Some(Event::Retrying {
                fault: Fault::StoreTransient,
                ..
            })
        )
    });
    assert!(refused, "the begin of 4 was refused");
    assert_eq!(actor.staged(), Some(tx(4)));
    assert_eq!(actor.replicated(), Some(tx(3)));
    super::tear(&rig, 4, super::flipped);
    super::second_writer::put_foreign(&rig, 4);
    let seen = rig.follow(&mut actor, now, 400);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "the engine dropped its staged 4: {seen:?}"
    );
    let stop = seen
        .iter()
        .position(|tick| *tick == Tick::Stopped(StopCause::OtherWriter));
    assert!(stop.is_some(), "{seen:?}");
    let before = &seen[..stop.unwrap_or(0)];
    assert!(
        !before.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(_),
                ..
            }) | Some(Event::Uploaded(Did::Listed { .. }))
        )),
        "{seen:?}"
    );
}

/// The bucket rolls back: every replica file ending at `newest` is gone.
pub(super) fn roll_back_to_before(rig: &Rig, newest: Txid) {
    let all = block_on(crate::Inventory::load(&rig.remote.inner)).unwrap();
    let gone: Vec<FileKey> = all
        .files()
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max() == newest)
        .collect();
    block_on(rig.remote.inner.delete(&gone)).unwrap();
}

/// The bucket rolls back past two confirmed transactions while the put of the newer one had
/// its answer lost. The engine reports `RemoteRegressed` and goes on: the staged copies of the
/// lost ids are sent again as they are (nothing remembers what was sent, `docs/decisions/D602.md`),
/// with no snapshot and no spin on `StagedLost`, and a restore of the latest state is whole.
#[test]
fn uploads_resume_from_staging_after_a_rollback_took_confirmed_ids() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    rig.remote
        .inner
        .inject_failure_after_publish(super::transient(StoreOp::Upload));
    rig.commit(3);
    let mut now = T0 + 2;
    for _ in 0..20 {
        if let Some(Event::Retrying { until, .. }) = event(&rig.tick(&mut actor, now)) {
            now = until.unix_millis();
            break;
        }
    }
    roll_back_to_before(&rig, tx(3));
    roll_back_to_before(&rig, tx(2));
    let seen = rig.follow(&mut actor, now, 200);
    let regressed = seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Degraded {
                cause: DegradedCause::RemoteRegressed,
                ..
            })
        )
    });
    let resnapshot = seen
        .iter()
        .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_))));
    let lost = seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Retrying {
                fault: Fault::StagedLost,
                ..
            })
        )
    });
    assert!(regressed, "{seen:?}");
    assert!(!resnapshot && !lost, "{seen:?}");
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// A redeploy that keeps the database but not the meta directory: staging is empty, there is
/// no takeover record, and the application's last close checkpointed the WAL
/// into the database file and restarted it, so the WAL cannot vouch for the replica's newest
/// transaction. The replica holds 1 to 3. The database file has a schema naming a counter table
/// on page 2, holding 1; the replica's page 2 is no counter page, so the counters cannot be
/// compared (`docs/decisions/D609.md`). Returns that rig.
pub(super) fn redeployed_with_a_new_meta_directory() -> Rig {
    let mut rig = three();
    rig.staging = Counting::default();
    rig.wal.force_restart();
    rig.db.write_page(pg(1), &schema_page(PS, 2));
    rig.db.write_page(pg(2), &counter_page(PS, 1));
    rig
}

/// The database's counter cannot be compared with the replica's, which is no evidence: the boot
/// snapshots above the replica's newest transaction and nothing stops.
#[test]
fn a_new_meta_directory_over_the_replicas_own_state_snapshots_above_it() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(actor.boot_judged());
    assert_eq!(
        booted(&boot),
        Some(Some(SnapshotCause::AheadOfReplica { tip: tx(3) })),
        "{boot:?}"
    );
    assert_eq!(rig.uncompared, [tx(3)]);
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    // The latest state is the database as it is: its page 1 is the schema, whose first byte is 0.
    assert_eq!(super::restored(&rig), 0);
}

/// Staging holds a backup with transaction 1 only, put back while the database stayed: the meta
/// directory is not new, so the boot does not ask whether the database is the replica's state,
/// and the gate's own rule stops it even though every page is equal.
#[test]
fn an_old_staging_backup_over_the_replicas_own_state_still_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    copy_first_file(&rig.remote.inner, &rig.staging.inner);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// A takeover record through 2 is held, so the meta directory is not new: its record judges,
/// and transaction 3 above it stops the boot though every page is equal.
#[test]
fn a_held_takeover_short_of_the_replica_still_stops_over_its_own_state() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let mut actor = go_like_actor();
    actor.remember_takeover(TakeoverRecord::through(tx(2)));
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// The application vacuumed to another page size: the database is not the replica's state,
/// and the boot stops for the page size.
#[test]
fn a_new_meta_directory_over_a_resized_database_stops_for_the_page_size() {
    let mut rig = redeployed_with_a_new_meta_directory();
    super::resize(&mut rig, super::big());
    let mut actor = Actor::new(cfg());
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert!(
        seen.last().is_some_and(super::page_size_changed),
        "{seen:?}"
    );
}

/// Copies the replica's first file, the whole database at 1, from `from` to `to` as a staged
/// level-0 file.
pub(super) fn copy_first_file(from: &MemStore, to: &MemStore) {
    let remote_key = FileKey::snapshot(Txid::MIN);
    let staged_key = FileKey::staged(Txid::MIN);
    let bytes = block_on(from.read(&remote_key, 0, ReadLen::CHUNK)).unwrap();
    put_level_zero(to, staged_key, &bytes);
}

fn put_level_zero(store: &MemStore, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = store
            .begin_upload(&key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap()
    });
}

/// A takeover record is spent when a put above it is confirmed on the replica (the snapshot a
/// boot over the record takes is the first), and not before: with the replica refusing puts the
/// snapshot is staged and the record stays.
#[test]
fn a_takeover_record_is_spent_once_a_snapshot_above_it_is_confirmed() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let record = TakeoverRecord::through(tx(3));
    let mut actor = go_like_actor();
    actor.remember_takeover(record);
    for _ in 0..2 {
        rig.remote.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: std::io::ErrorKind::ConnectionReset,
            },
        );
    }
    for _ in 0..10 {
        rig.tick(&mut actor, T0 + 2);
    }
    assert!(
        staged(&rig).iter().any(|txid| *txid > 3),
        "the boot staged a snapshot above the record: {:?}",
        staged(&rig)
    );
    assert_eq!(
        Rig::files(&rig.remote, Level::ZERO)
            .last()
            .map(|f| f.key.range().max()),
        Some(tx(3))
    );
    assert_eq!(
        actor.takeover_spent(),
        None,
        "nothing above the record is confirmed yet"
    );
    rig.follow(&mut actor, T0 + 100_000, 60);
    assert!(
        Rig::files(&rig.remote, Level::ZERO)
            .last()
            .is_some_and(|f| f.key.range().max() > tx(3))
    );
    assert_eq!(actor.takeover_spent(), Some(record));
    actor.forget_takeover(record);
    assert_eq!(actor.takeover_spent(), None);
}

/// Puts at or below the record spend nothing, so an ordinary power-loss boot that finds staging
/// behind the replica and a WAL that cannot vouch still builds on the replica through the
/// record, and does not stop with `OtherWriter`.
#[test]
fn a_power_loss_boot_over_puts_the_record_covers_does_not_stop() {
    let (mut rig, mut actor) = caught_up();
    let record = TakeoverRecord::through(tx(3));
    actor.remember_takeover(record);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    assert_eq!(
        actor.takeover_spent(),
        None,
        "puts the record covers spend nothing"
    );
    let keys: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max() > Txid::MIN)
        .collect();
    block_on(rig.staging.inner.delete(&keys)).unwrap();
    rig.wal.force_restart();
    let mut next = go_like_actor();
    next.remember_takeover(record);
    let seen = rig.follow(&mut next, T0 + 3, 30);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(next.refused_through(), None);
}

/// The replica refuses every begin, so 4, 5 and 6 stay staged and no put past 3 reaches its
/// commit. The takeover record the drop of 4 asks for reaches 3 and no further, so another
/// writer's file at 5 stops the next boot.
#[test]
fn a_takeover_before_a_running_drop_reaches_no_further_than_the_puts_it_sent() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    for _ in 0..50 {
        rig.remote.inner.inject_failure(
            StoreOp::Upload,
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: std::io::ErrorKind::ConnectionReset,
            },
        );
    }
    for n in 4..=6 {
        rig.commit(n);
        rig.settle(&mut actor, T0 + 2);
    }
    assert!(staged(&rig).ends_with(&[4, 5, 6]), "{:?}", staged(&rig));
    super::tear(&rig, 4, super::flipped);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    let dropped = seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Resnapshot(SnapshotCause::NewestStagedFileUnreadable))
        )
    });
    assert!(dropped, "{seen:?}");
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(3)));
    let probe = FileKey::new(Level::ZERO, TxidRange::single(tx(99)));
    let begin = || {
        block_on(
            rig.remote
                .inner
                .begin_upload(&probe, ts(T0), WriteMode::New),
        )
    };
    let open = std::iter::repeat_with(begin).find_map(Result::ok).unwrap();
    block_on(open.abort()).unwrap();
    super::second_writer::put_foreign(&rig, 5);
    let mut next = go_like_actor();
    next.remember_takeover(rig.takeover.unwrap());
    let seen = rig.follow(&mut next, T0 + 3, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(next.refused_through(), Some(tx(5)));
}

/// A replica that does not plan (a file missing below its newest) gives the counter walk no
/// chain to read: no evidence, so the boot snapshots above it and says so. The walk lists
/// nothing, and the boot lists no more than it would without it.
#[test]
fn a_new_meta_directory_over_a_replica_that_does_not_plan_gives_no_evidence() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let key = FileKey::new(Level::ZERO, lsr_ltx::TxidRange::single(tx(2)));
    block_on(rig.remote.inner.delete(&[key])).unwrap();
    let mut actor = go_like_actor();
    let lists = rig.remote.lists();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(
        booted(&boot),
        Some(Some(SnapshotCause::AheadOfReplica { tip: tx(3) })),
        "{boot:?}"
    );
    assert_eq!(rig.uncompared, [tx(3)]);
    let levels = u32::try_from(Level::ALL.len()).unwrap();
    // The boot's own listing and the page size's.
    assert!(
        rig.remote.lists() - lists <= 2 * levels,
        "{}",
        rig.remote.lists() - lists
    );
}

/// A new meta directory whose database changed page size stops for the page size whatever the
/// identity check would say, so the boot does not restore the replica to run it: the restore is
/// a read of every file, and a degraded boot tries again at every backoff.
#[test]
fn a_new_meta_directory_over_a_resized_database_does_not_restore_the_replica() {
    let mut rig = three();
    rig.staging = Counting::default();
    resize(&mut rig, big());
    let mut actor = go_like_actor();
    let reads = rig.remote.reads.lock().unwrap().len();
    let seen = rig.follow(&mut actor, T0 + 2, 1);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Degraded { .. }))),
        "{seen:?}"
    );
    let read = rig.remote.reads.lock().unwrap().len() - reads;
    // The page size's header, and no file of the replica read whole.
    assert!(read <= 2, "{read} reads");
}

/// The wal-index shows no committed frame (an index reset, or one the WAL's header has not caught
/// up with), so the local state is the database file alone. The identity check reads it as
/// that, and does not scan a WAL generation the index does not name: that scan fails the same
/// way at every retry, and each retry restores the replica again.
#[test]
fn a_new_meta_directory_under_an_empty_wal_index_reads_the_database_file() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let none = Salts { salt1: 0, salt2: 0 };
    rig.wal.script_committed(Some(
        CommittedRead::new(lsr_wal::CommittedEnd::new(0, none, PS), 0, rig.wal.epoch()).unwrap(),
    ));
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 6);
    assert!(
        !seen.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Retrying {
                fault: Fault::WalMoved,
                ..
            })
        )),
        "{seen:?}"
    );
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
}

/// The gate's own arithmetic, case by case: the takeover it asks for is the lower of where
/// staging stood and the replica's newest transaction, unless the held record covers it, and an
/// empty replica needs none. The empty-replica case is the one an optimized build once got wrong
/// (see `BootGate::vouch`); whether a miscompile shows depends on how the store's calls inline,
/// so the end-to-end tests in lsr-sim (`empty_replica_boot`) and lsr-replica, run optimized by
/// `just test-opt`, are what catch it. This one pins the rule itself.
#[test]
fn the_gate_vouches_for_the_lower_of_staging_and_the_replica() {
    let empty = MemStore::default();
    let held = |n| Some(TakeoverRecord::through(tx(n)));
    let cases = [
        (None, Some(2), None, Ok(())),
        (
            None,
            Some(2),
            Some(5),
            Err(BootStep::Vouch(TakeoverRecord::through(tx(2)))),
        ),
        (
            None,
            Some(5),
            Some(2),
            Err(BootStep::Vouch(TakeoverRecord::through(tx(2)))),
        ),
        (held(2), Some(2), Some(5), Ok(())),
        (held(3), Some(5), Some(3), Ok(())),
        (
            held(1),
            Some(5),
            Some(3),
            Err(BootStep::Vouch(TakeoverRecord::through(tx(3)))),
        ),
        (None, None, Some(5), Ok(())),
    ];
    for (takeover, local, tip, want) in cases {
        let gate = BootGate {
            takeover,
            local: local.map(tx),
            listed: tip.map(tx),
        };
        let got = block_on(gate.vouch(&Replica(&empty), tip.map(tx)));
        assert_eq!(got, want, "{gate:?} over tip {tip:?}");
    }
}

/// A drop asks for a record past the confirmed id: through the replica's newest listed key
/// (read wrong, so maybe this engine's own upload), since a record capped at the confirmed key
/// made a later boot refuse the engine's own file.
#[test]
fn a_drop_above_the_next_id_vouches_through_the_newest_listed_key() {
    let listed = MemStore::default();
    super::witness::put_l0(&listed, 5, b"read wrong");
    let gate = BootGate {
        takeover: None,
        local: Some(tx(6)),
        listed: Some(tx(5)),
    };
    let got = block_on(gate.vouch(&Replica(&listed), Some(tx(2))));
    assert_eq!(got, Err(BootStep::Vouch(TakeoverRecord::through(tx(5)))));
}

/// A restart whose reads of the replica's newest file (3, this engine's own upload) found it
/// torn: the listing leaves 3 unconfirmed, for the staged copy to be put over it. Staging is then
/// wiped before that put, and the reads come back whole. The staged copy is gone, so 3 can only
/// be the engine's own earlier upload: the drop's takeover record covers it, the replica's copy
/// stands and the snapshot goes past it, never a stop for another writer.
#[test]
fn a_tail_judged_torn_at_boot_stays_the_engines_own_after_its_staged_copy_is_lost() {
    let mut rig = three();
    let key = FileKey::new(Level::ZERO, TxidRange::single(tx(3)));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let stored = block_on(rig.remote.inner.read(&key, 0, all)).unwrap();
    let mut short = stored.clone();
    short.truncate(stored.len() / 2);
    super::witness::put_l0(&rig.remote.inner, 3, &short);
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    super::witness::put_l0(&rig.remote.inner, 3, &stored);
    let wiped: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key)
        .collect();
    block_on(rig.staging.inner.delete(&wiped)).unwrap();
    rig.commit(4);
    let seen = rig.follow(&mut actor, T0 + 2, 60);
    no_stop(&seen);
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(3)));
    // The replica's 3 is never written over: no put names its key.
    let puts: Vec<FileKey> = seen
        .iter()
        .filter_map(|tick| match event(tick) {
            Some(Event::Uploaded(Did::Put(info))) => Some(info.key),
            Some(_) | None => None,
        })
        .collect();
    assert!(!puts.contains(&key), "{seen:?}");
    assert!(puts.contains(&FileKey::staged(tx(4))), "{seen:?}");
    assert_eq!(super::restored(&rig), 4);
}

/// A bucket rollback takes a transaction this process put, the staged copy turns unreadable, and
/// the snapshot that takes its id has another length. The store publishes it and loses the
/// answer, so a listing confirms it. The file is this engine's own: the length remembered from
/// the put the rollback took must not make it another writer's.
#[test]
fn a_rolled_back_id_put_again_with_its_answer_lost_is_not_another_writers() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    roll_back_to_before(&rig, tx(2));
    super::tear(&rig, 2, super::flipped);
    let mut now = T0 + 60_000;
    let mut lost = false;
    let mut seen = Vec::new();
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        if matches!(event(&tick), Some(Event::Resnapshot(_))) {
            rig.remote
                .inner
                .inject_failure_after_publish(super::transient(StoreOp::Upload));
            lost = true;
        }
        if let Some(Next::At(at)) = next_of(&tick) {
            now = now.max(at.unix_millis());
        }
        seen.push(tick);
    }
    assert!(lost, "{seen:?}");
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 2);
}

/// A bucket rollback takes a transaction this process put, and the put again fails before anything
/// is sent. What stands at the id then is another writer's, so the engine still holds the length
/// of its own put against it, and stops at maintenance's next listing.
#[test]
fn a_rolled_back_id_whose_put_again_never_left_is_still_judged() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let own = Rig::files(&rig.remote, Level::ZERO);
    roll_back_to_before(&rig, tx(2));
    let err = super::transient(StoreOp::Upload);
    rig.remote.inner.inject_failure(StoreOp::Upload, err);
    let mut now = T0 + 60_000;
    let retried = (0..20).any(|_| {
        let tick = rig.tick(&mut actor, now);
        if let Some(Next::At(at)) = next_of(&tick) {
            now = now.max(at.unix_millis());
        }
        matches!(event(&tick), Some(Event::Retrying { .. }))
    });
    assert!(retried);
    let mut theirs = *own
        .iter()
        .find(|info| info.key.range().max() == tx(2))
        .unwrap();
    theirs.size += 1;
    let stopped = actor.listing_replaced(&mut |_| {}, [&theirs], ts(now));
    assert!(matches!(stopped, Some(Tick::Stopped(_))), "{stopped:?}");
}

/// An output lost the same way as that id: the rollback takes level 1's file of id 2 as well, the
/// output made again from the new id 2 has another length, and its answer is lost. The next
/// listing shows this engine's own file.
#[test]
fn a_rolled_back_output_put_again_with_its_answer_lost_is_not_another_writers() {
    let one = Level::new(1).unwrap();
    let two = FileKey::new(one, TxidRange::single(tx(2)));
    let size = |rig: &Rig| {
        Rig::files(&rig.remote, one)
            .iter()
            .find(|f| f.key == two)
            .map(|f| f.size)
    };
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let mut now = T0 + 60_000;
    for _ in 0..50 {
        if size(&rig).is_some() {
            break;
        }
        rig.follow(&mut actor, now, 1);
        now += 1_000;
    }
    let before = size(&rig);
    assert!(before.is_some(), "level 1 holds id 2");
    roll_back_to_before(&rig, tx(2));
    super::tear(&rig, 2, super::flipped);
    let (mut lost, mut seen) = (false, Vec::new());
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        // Id 2 is confirmed again and nothing else is to upload: the next put is level 1's.
        if !lost && matches!(event(&tick), Some(Event::Uploaded(_))) {
            rig.remote
                .inner
                .inject_failure_after_publish(super::transient(StoreOp::Upload));
            lost = true;
        }
        match next_of(&tick) {
            Some(Next::At(at)) => now = now.max(at.unix_millis()),
            Some(Next::OnWalChange) => now += 120_000,
            Some(Next::Now) | None => {}
        }
        seen.push(tick);
        if matches!(seen.last(), Some(Tick::Stopped(_))) {
            break;
        }
    }
    assert!(
        lost && size(&rig).is_some() && size(&rig) != before,
        "{lost} {before:?} {:?} {seen:?}",
        size(&rig)
    );
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
}

/// The same of an output whose put again failed before its commit: another writer's file at the
/// key is judged by the length of the put the rollback took.
#[test]
fn a_rolled_back_output_whose_put_again_never_left_is_still_judged() {
    let two = FileKey::new(Level::new(1).unwrap(), TxidRange::single(tx(2)));
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    let mut now = T0 + 60_000;
    let mut own = None;
    for _ in 0..50 {
        let files = Rig::files(&rig.remote, two.level());
        own = files.into_iter().find(|info| info.key == two);
        if own.is_some() {
            break;
        }
        rig.follow(&mut actor, now, 1);
        now += 1_000;
    }
    let mut theirs = own.unwrap();
    theirs.size += 1;
    roll_back_to_before(&rig, tx(2));
    let (mut injected, mut failed) = (false, false);
    for _ in 0..50 {
        let tick = rig.tick(&mut actor, now);
        // Id 2 is confirmed again and nothing else is to upload: the next put is level 1's.
        if !injected && matches!(event(&tick), Some(Event::Uploaded(_))) {
            let err = super::transient(StoreOp::Upload);
            rig.remote.inner.inject_failure(StoreOp::Upload, err);
            injected = true;
        }
        failed = matches!(
            event(&tick),
            Some(Event::Retrying {
                waits: Waits::Level,
                ..
            })
        );
        if failed {
            break;
        }
        match next_of(&tick) {
            Some(Next::At(at)) => now = now.max(at.unix_millis()),
            Some(Next::OnWalChange) => now += 120_000,
            Some(Next::Now) | None => {}
        }
    }
    assert!(failed);
    let stopped = actor.listing_replaced(&mut |_| {}, [&theirs], ts(now));
    assert!(matches!(stopped, Some(Tick::Stopped(_))), "{stopped:?}");
}
