//! The boot gate (`crate::takeover`): replica files above where staging
//! stood must be vouched for by the live WAL, or covered by a takeover
//! record, before a boot builds on them; otherwise it stops.

use super::*;
use crate::TakeoverRecord;
use crate::actor::boot::BootGate;

fn go_like_actor() -> Actor {
    Actor::new(go_like())
}

/// A replica caught up through commit 3 (transaction 5, after the first
/// files' bridge and cap) by an engine whose staging still holds 5; returns the rig.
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
/// continues from it with no stop and no snapshot. The lost staging may have held a put of 4
/// still in flight, so with nothing new to stage the engine puts one page as the database holds
/// it over 4 and 5 (the bridge), and a cap follows (`docs/decisions/D426.md`).
#[test]
fn a_wiped_staging_in_the_same_wal_generation_continues() {
    let mut rig = three();
    rig.staging = Counting::default();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    assert_eq!(actor.refused_through(), None);
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(
        ranges(&rig.remote),
        vec![(1, 2), (3, 3), (4, 4), (5, 5), (6, 7), (8, 8)]
    );
    assert_eq!(snapshots(&rig), vec![2], "no copy of the whole database");
    // The bridge's ids are the engine's own before it is staged (`docs/decisions/D425.md`).
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(7)));
    assert_eq!(super::restored(&rig), 3);
}

/// Wiped staging, and the database committed once more since the replica's newest file: the
/// WAL vouches for that file, so the boot continues from it and stages the new commit on two
/// ids, as above. The identity
/// check cannot answer this one (the database is ahead of the replica, so it differs), which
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
    assert_eq!(snapshots(&rig), vec![2], "no copy of the whole database");
    assert_eq!(super::restored(&rig), 4);
}

/// Wiped staging, and the WAL restarts between the boot that continued from the replica's newest
/// file and the first step: the new generation's first file would hold none of the frames an
/// older put of 4 may hold, so the step over 4 gives way to a whole copy over 4 and 5, then the
/// cap (`docs/decisions/D426.md`).
#[test]
fn a_wal_restart_before_an_incremental_bridge_bridges_with_a_whole_copy() {
    let mut rig = three();
    rig.staging = Counting::default();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    rig.wal.force_restart();
    rig.commit(4);
    no_stop(&rig.settle(&mut actor, T0 + 2));
    assert_eq!(
        ranges(&rig.remote),
        vec![(1, 2), (3, 3), (4, 4), (5, 5), (6, 7), (8, 8)]
    );
    assert_eq!(snapshots(&rig), vec![2, 7]);
    assert_eq!(super::restored(&rig), 4);
}

/// Staging lost its newest files but the WAL still holds the replica's newest: vouched, so the
/// boot continues from it with no `BehindRemote` snapshot. What staging lost may have included a
/// put of 4 still in flight, so the next file takes two ids (`docs/decisions/D426.md`).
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
        copy_first_files(&rig.remote.inner, &rig.staging.inner);
    }
    assert_eq!(staged(&rig), vec![2, 3], "staging is behind, not empty");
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
    super::second_writer::put_foreign(&rig, 6);
    let before = Rig::files(&rig.remote, Level::ZERO).len();
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(6)));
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
    copy_first_files(&rig.remote.inner, &old_staging.inner);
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
    super::second_writer::put_foreign(&rig, 6);
    let mut actor = go_like_actor();
    actor.remember_takeover(TakeoverRecord::through(tx(5)));
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(6)));
}

/// The Go-compatible opt-out checks nothing: the boot snapshots above the
/// foreign file.
#[test]
fn continuing_past_another_writer_skips_the_gate() {
    let mut rig = three();
    super::second_writer::put_foreign(&rig, 6);
    let mut config = go_like();
    config.responses.other_writer = crate::OtherWriter::ContinueAndInterleaveHistories;
    let mut actor = Actor::new(config);
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(
            booted(&boot),
            Some(Some(SnapshotCause::BehindRemote { .. }))
        ),
        "{boot:?}"
    );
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
    super::tear(&rig, 5, super::flipped);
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
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(5)));
    assert!(staged(&rig).iter().all(|n| *n < 5), "{:?}", staged(&rig));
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
    super::tear(&rig, 5, super::flipped);
    let before = staged(&rig);
    let mut actor = go_like_actor();
    let mut now = T0 + 2;
    let mut asked = 0;
    let mut waited = false;
    for _ in 0..20 {
        let env = Env {
            record: &mut rig.record,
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
        remote.iter().any(|f| f.key.range().max() == tx(6)),
        "{remote:?}"
    );
    super::tear(&rig, 6, super::flipped);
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
    // The put of 4 was in doubt, so the snapshot took 4 and 5 and the record reaches both
    // (`docs/decisions/D425.md`).
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(7)));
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

/// A drop vouched for 4, the replica lacks it, and the snapshot put over 4 and 5 (a bridge: the
/// put of 4 was in doubt, `docs/decisions/D425.md`) is taken one byte short. Two failed reads of
/// it read as a divergence (`docs/decisions/D351.md`), so it stands. Restores of 5 and above
/// refuse it, never giving an earlier state, until the next level-9 snapshot; those below it are
/// exact (`docs/decisions/D377.md`).
#[test]
fn a_short_upload_at_a_vouched_id_stands_and_restores_refuse_it_until_the_next_snapshot() {
    let day: i64 = 86_400_000;
    let (mut rig, mut actor, mut now) = own_upload_unconfirmed_then_dropped_under(super::go_like());
    let four = FileKey::staged(tx(6));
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
    assert!(short, "the put of 4 and 5 was acknowledged short");
    let bridge = FileKey::new(Level::ZERO, TxidRange::new(tx(6), tx(7)).unwrap());
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut bytes = block_on(rig.remote.inner.read(&bridge, 0, all)).unwrap();
    bytes.pop();
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&bridge, ts(now), WriteMode::Replace)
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
        block_on(rig.remote.inner.read(&bridge, 0, all)).unwrap(),
        bytes,
        "the short object stands"
    );
    for target in [
        RestoreTarget::Latest,
        RestoreTarget::Txid(tx(7)),
        RestoreTarget::Txid(tx(8)),
        RestoreTarget::AsOf(ts(now + 1)),
    ] {
        let refused = get(&rig, target);
        assert!(
            matches!(&refused, Err(crate::RestoreError::File { key, .. }) if *key == bridge),
            "{target:?}: {refused:?}"
        );
    }
    assert_eq!(get(&rig, RestoreTarget::Txid(tx(5))).unwrap(), 3);
    rig.commit(5);
    rig.follow(&mut actor, T0 + day + 1, 40);
    assert_eq!(get(&rig, RestoreTarget::Latest).unwrap(), 5);
    get(&rig, RestoreTarget::Txid(tx(6))).unwrap_err();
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
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(7)));
    assert_eq!(super::restored(&rig), 4);
}

/// The drop leaves the replica's copy of 4 short, so it does not decode: the uploader's listing
/// cannot confirm it and the upload task degrades `RemoteCorrupt`. Staging refuses the snapshot
/// for a while, so nothing is staged above 3 when maintenance lists and finds 4. That is the
/// engine's own upload, which its drop vouched for (UP-10), so maintenance waits; it never stops
/// for another writer.
#[test]
fn maintenance_before_the_snapshot_takes_an_id_a_running_drop_vouched_for_as_its_own() {
    let (mut rig, mut actor, now) = own_upload_unconfirmed_then_dropped_under(super::go_like());
    let four = FileKey::staged(tx(6));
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

/// The replica refuses every begin, so the engine stages 4, 5 and 6 but sends no put past 3.
/// Then staging is wiped, and another writer puts its own file at 4, the first staged id the
/// engine never sent. The drop vouches only for ids the engine sent a put's commit for, so its
/// takeover record ends at 3 and the file at 4 is another writer's: the engine stops before any
/// listing confirms it or any compaction takes it as input. The file sits at 4 and not higher
/// because the snapshot after the drop may be a bridge, whose own check stops for a foreign file
/// at its second id whatever the drop vouched for.
#[test]
fn a_running_drop_vouches_for_no_id_the_engine_never_sent() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(super::go_like());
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
    assert_eq!(actor.staged(), Some(tx(8)));
    assert_eq!(actor.engine.reach.own_reach(), Some(tx(5)));
    let staged: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key)
        .collect();
    block_on(rig.staging.inner.delete(&staged)).unwrap();
    super::second_writer::put_foreign(&rig, 6);
    let seen = rig.follow(&mut actor, now, 400);
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(5)));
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
    let mut actor = Actor::new(super::go_like());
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
    assert_eq!(actor.staged(), Some(tx(6)));
    assert_eq!(actor.replicated(), Some(tx(5)));
    super::tear(&rig, 6, super::flipped);
    super::second_writer::put_foreign(&rig, 6);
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
fn roll_back_to_before(rig: &Rig, newest: Txid) {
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
/// its answer lost. The engine reports `RemoteRegressed` and goes on: the staged copy of the lost
/// id is dropped once, a snapshot is staged, and the uploads resume with it, with no spin on
/// `StagedLost`. The snapshot takes the id the rollback freed, as the next snapshot makes the
/// replica whole (`docs/decisions/D173.md`), so a restore of the latest state is whole.
#[test]
fn uploads_resume_with_a_snapshot_after_a_rollback_took_confirmed_ids() {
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
    roll_back_to_before(&rig, tx(5));
    roll_back_to_before(&rig, tx(4));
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
        .position(|tick| matches!(event(tick), Some(Event::Resnapshot(_))));
    let after = &seen[resnapshot.unwrap_or(seen.len())..];
    let lost = after.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Retrying {
                fault: Fault::StagedLost,
                ..
            })
        )
    });
    assert!(regressed, "{seen:?}");
    assert!(resnapshot.is_some() && !lost, "{seen:?}");
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// A redeploy that keeps the database but not the meta directory: staging is empty, there is
/// no takeover record, and the application's last close checkpointed the WAL
/// into the database file and restarted it, so the WAL cannot vouch for the replica's newest
/// transaction. The replica holds 1 to 3, and the database file holds exactly its state at 3
/// (page 1 written by transaction 3, pages 2 and 3 from the start). Returns that rig.
pub(super) fn redeployed_with_a_new_meta_directory() -> Rig {
    let mut rig = three();
    rig.staging = Counting::default();
    rig.wal.force_restart();
    rig.db.write_page(pg(1), &vec![3; PS.bytes()]);
    rig
}

/// Every page of the local database equals the replica's state at its newest transaction, so
/// the replica holds nothing this database did not write: the boot snapshots above it (the WAL
/// restarted, `GenerationChanged`), as a takeover record through that transaction would, and
/// nothing stops.
#[test]
fn a_new_meta_directory_over_the_replicas_own_state_snapshots_above_it() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    // The boot said it checks first, in the one tick that ran the check and decided: a tick of
    // its own for the announcement would list the replica twice for one decision.
    assert_eq!(rig.announced, [tx(5)]);
    assert!(actor.boot_judged());
    assert_eq!(
        booted(&boot),
        Some(Some(SnapshotCause::GenerationChanged)),
        "{boot:?}"
    );
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// One page of the local database differs from the replica's state (a database that is not
/// the one the replica holds, or one the application changed before the boot): the boot
/// stops for another writer, as with no check.
#[test]
fn a_new_meta_directory_over_a_different_database_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    rig.db.write_page(pg(2), &vec![9; PS.bytes()]);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(actor.refused_through(), Some(tx(5)));
}

/// The same pages but one more of them: the database grew past the replica's state, so it is
/// not that state, and the boot stops.
#[test]
fn a_new_meta_directory_over_a_longer_database_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    rig.db.set_page_count(4);
    rig.db.write_page(pg(4), &vec![4; PS.bytes()]);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// The local state is read through the WAL: after the restart the database file still holds
/// page 1 as transaction 1 wrote it, and a frame of the new generation holds page 1 as
/// transaction 3 wrote it. The committed state equals the replica's, so the boot snapshots.
#[test]
fn a_new_meta_directory_reads_the_local_state_through_the_wal() {
    let mut rig = three();
    rig.staging = Counting::default();
    rig.wal.force_restart();
    rig.commit(3);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// Staging holds a backup with the first files only (the bridge and its cap), put back while the database stayed: the meta
/// directory is not new, so the boot does not ask whether the database is the replica's state,
/// and the gate's own rule stops it even though every page is equal.
#[test]
fn an_old_staging_backup_over_the_replicas_own_state_still_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    copy_first_files(&rig.remote.inner, &rig.staging.inner);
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
    actor.remember_takeover(TakeoverRecord::through(tx(4)));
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
    assert_eq!(seen.last(), Some(&super::page_size_changed()), "{seen:?}");
}

/// A checkpoint by another connection lands while the boot reads the replica: the local reads
/// may mix two states, so the check proves nothing and the boot runs again (`WalMoved`); the
/// next boot finds the database equal and snapshots.
#[test]
fn a_wal_that_moves_under_the_check_retries_the_boot() {
    let mut rig = redeployed_with_a_new_meta_directory();
    *rig.remote.moves_epoch_on_read.lock().unwrap() = Some(rig.wal.clone());
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    let retried = matches!(
        event(&boot),
        Some(Event::Retrying {
            fault: Fault::WalMoved,
            ..
        })
    );
    assert!(retried, "{boot:?}");
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// Copies the replica's first files, the bridge over 1 and 2 and its cap at 3
/// (`docs/decisions/D431.md`), from `from` to `to`.
pub(super) fn copy_first_files(from: &MemStore, to: &MemStore) {
    for (min, max) in [(1, 2), (3, 3)] {
        let key = FileKey::new(Level::ZERO, TxidRange::new(tx(min), tx(max)).unwrap());
        let bytes = block_on(from.read(&key, 0, ReadLen::CHUNK)).unwrap();
        put_level_zero(to, key, &bytes);
    }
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

/// The application's last close deleted the WAL: the local state is the database file alone,
/// its length the page count. Equal to the replica's state, the boot snapshots above it.
#[test]
fn a_new_meta_directory_with_no_wal_reads_the_database_file_alone() {
    let mut rig = redeployed_with_a_new_meta_directory();
    rig.wal.remove_file();
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// With no WAL, a database file one page longer than the replica's state is not that state.
#[test]
fn a_new_meta_directory_with_no_wal_over_a_longer_database_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    rig.wal.remove_file();
    rig.db.set_page_count(4);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// With no WAL, one page of the database file differs: the boot stops.
#[test]
fn a_new_meta_directory_with_no_wal_over_a_different_database_stops() {
    let mut rig = redeployed_with_a_new_meta_directory();
    rig.wal.remove_file();
    rig.db.write_page(pg(3), &vec![7; PS.bytes()]);
    let mut actor = go_like_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// A takeover record is spent when a put above it is confirmed on the replica (the snapshot a
/// boot over the record takes is the first), and not before: with the replica refusing puts the
/// snapshot is staged and the record stays.
#[test]
fn a_takeover_record_is_spent_once_a_snapshot_above_it_is_confirmed() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let record = TakeoverRecord::through(tx(5));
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
        Some(tx(5))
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
            .is_some_and(|f| f.key.range().max() > tx(5))
    );
    // The snapshot took two ids, so the record it asked for reaches both (`docs/decisions/D425.md`).
    let bridged = TakeoverRecord::through(tx(7));
    assert_eq!(actor.takeover_spent(), Some(bridged));
    actor.forget_takeover(bridged);
    assert_eq!(actor.takeover_spent(), None);
}

/// Puts at or below the record spend nothing, so an ordinary power-loss boot that finds staging
/// behind the replica and a WAL that cannot vouch still builds on the replica through the
/// record, and does not stop with `OtherWriter`.
#[test]
fn a_power_loss_boot_over_puts_the_record_covers_does_not_stop() {
    let (mut rig, mut actor) = caught_up();
    // The first start's record, through the bridge, is spent by the cap above it.
    let first = TakeoverRecord::through(tx(2));
    assert_eq!(actor.takeover_spent(), Some(first));
    actor.forget_takeover(first);
    let record = TakeoverRecord::through(tx(5));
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

/// The replica refuses every begin, so 6, 7 and 8 stay staged and no put past 5 reaches its
/// commit. The takeover record the drop of 6 asks for reaches 5 and no further, so another
/// writer's file at 7 stops the next boot.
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
    assert!(staged(&rig).ends_with(&[6, 7, 8]), "{:?}", staged(&rig));
    super::tear(&rig, 6, super::flipped);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    let dropped = seen.iter().any(|tick| {
        matches!(
            event(tick),
            Some(Event::Resnapshot(SnapshotCause::NewestStagedFileUnreadable))
        )
    });
    assert!(dropped, "{seen:?}");
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(5)));
    let probe = FileKey::new(Level::ZERO, TxidRange::single(tx(101)));
    let begin = || {
        block_on(
            rig.remote
                .inner
                .begin_upload(&probe, ts(T0), WriteMode::New),
        )
    };
    let open = std::iter::repeat_with(begin).find_map(Result::ok).unwrap();
    block_on(open.abort()).unwrap();
    super::second_writer::put_foreign(&rig, 7);
    let mut next = go_like_actor();
    next.remember_takeover(rig.takeover.unwrap());
    let seen = rig.follow(&mut next, T0 + 3, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(next.refused_through(), Some(tx(7)));
}

/// The identity check restores the replica's state once per boot: a replica that does not plan
/// (a file missing below its newest) leaves the refusal standing without listing again for each
/// retry a restore command would make. Listing is paid for in money on a bucket, and the next
/// boot checks afresh.
#[test]
fn a_new_meta_directory_over_a_replica_that_does_not_plan_lists_it_once_for_the_check() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let key = FileKey::new(Level::ZERO, lsr_ltx::TxidRange::single(tx(4)));
    block_on(rig.remote.inner.delete(&[key])).unwrap();
    let mut actor = go_like_actor();
    let lists = rig.remote.lists();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(boot, Tick::Stopped(StopCause::OtherWriter), "{boot:?}");
    let levels = u32::try_from(Level::ALL.len()).unwrap();
    // At most the boot's own listing, the page size's, and one for the check's restore: a restore
    // that lists again on a gap made four.
    assert!(
        rig.remote.lists() - lists <= 3 * levels,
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
    let held = |n| Takeover::Vouch(Some(TakeoverRecord::through(tx(n))));
    let cases = [
        (Takeover::Vouch(None), Some(2), None, Ok(())),
        (
            Takeover::Vouch(None),
            Some(2),
            Some(5),
            Err(BootStep::Vouch(TakeoverRecord::through(tx(2)))),
        ),
        (
            Takeover::Vouch(None),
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
        (Takeover::Vouch(None), None, Some(5), Ok(())),
        (Takeover::Off, Some(2), Some(5), Ok(())),
    ];
    for (takeover, local, tip, want) in cases {
        let gate = BootGate {
            takeover,
            local: local.map(tx),
            listed: tip.map(tx),
        };
        let got = block_on(gate.vouch(&Replica(&empty), tip.map(tx), Txid::MAX));
        assert_eq!(got, want, "{gate:?} over tip {tip:?}");
    }
}

/// A drop that starts above the replica's next id still asks for a record past the confirmed
/// one: through the replica's newest listed key (read wrong, so maybe this engine's own upload),
/// since a record capped at the confirmed key made a later boot refuse the engine's own file,
/// and on through the id after it, since the drop takes the staged file there, whose put may be
/// in flight, and a bridge over it takes the next id too.
#[test]
fn a_drop_above_the_next_id_vouches_through_the_newest_listed_key() {
    let listed = MemStore::default();
    super::witness::put_l0(&listed, 5, b"read wrong");
    let gate = BootGate {
        takeover: Takeover::Vouch(None),
        local: Some(tx(6)),
        listed: Some(tx(5)),
    };
    let got = block_on(gate.vouch(&Replica(&listed), Some(tx(2)), tx(4)));
    assert_eq!(got, Err(BootStep::Vouch(TakeoverRecord::through(tx(7)))));
}

/// A tick's bytes so small that the identity check's restore of the replica's state takes many
/// ticks.
const CHECK_SLICE: u64 = 64;

fn slicing_actor() -> Actor {
    let mut actor = go_like_actor();
    actor.kept.cfg.upload.bytes_per_tick = std::num::NonZeroU64::new(CHECK_SLICE).unwrap();
    actor
}

/// Ticks until the boot is done with the identity check: the ticks that read its restore on,
/// each checked to read about a tick's bytes of the replica with the start held for the check.
fn check_slices(rig: &mut Rig, actor: &mut Actor, limit: usize) -> (usize, Tick) {
    // A read goes on to the end of the page or header it began in.
    let most = CHECK_SLICE
        .saturating_add(u64::try_from(PS.bytes().saturating_add(lsr_ltx::HEADER_LEN)).unwrap());
    for slices in 0..limit {
        let before = rig.remote.read_bytes();
        let tick = rig.tick(actor, T0 + 2);
        if !matches!(event(&tick), Some(Event::CheckingIdentity { .. })) {
            return (slices, tick);
        }
        let read = rig.remote.read_bytes().saturating_sub(before);
        assert!(slices == 0 || read <= most, "{read} bytes in one tick");
        // The tick that read the restore's last bytes leaves it whole, waiting for the boot.
        assert!(!actor.boot_judged());
        assert!(actor.checking_identity() || actor.engine.identity.is_some());
        assert!(slices > 0 || actor.checking_identity());
    }
    panic!("the identity check never ended");
}

/// The identity check restores the replica's state a tick's bytes at a time, never in one tick,
/// and the boot after it compares and decides as a check in one tick would: the database is the
/// replica's state, so the boot snapshots above it. The check is announced once.
#[test]
fn the_identity_check_restores_the_replica_a_slice_a_tick() {
    let mut rig = redeployed_with_a_new_meta_directory();
    let mut actor = slicing_actor();
    let (slices, boot) = check_slices(&mut rig, &mut actor, 500);
    assert!(slices >= 2, "{slices} slices");
    assert_eq!(rig.announced, [tx(5)]);
    assert!(!actor.checking_identity() && actor.boot_judged());
    assert_eq!(
        booted(&boot),
        Some(Some(SnapshotCause::GenerationChanged)),
        "{boot:?}"
    );
    let seen = rig.follow(&mut actor, T0 + 2, 50);
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(super::restored(&rig), 3);
}

/// The WAL lost its frames and was written again under the same salts, by transactions that
/// left the database as the replica's newest file (5) does: the frame where 5 ended now holds
/// another page. A boot with a new meta directory finds the WAL does not vouch for 5, the
/// identity check restores the replica over several ticks and finds the same database, and the
/// verdict rests on that one read of 5 (`LastPageMismatch`). That read is doubted once
/// (`StagedLost`); the next boot runs the check again and, reading the same answer, snapshots. The doubt outlives the check's ticks: a boot that forgot it there would doubt the
/// same read again every time and never start.
#[test]
fn a_doubted_read_outlives_a_sliced_identity_check() {
    let mut rig = three();
    let frame = 24 + PS.bytes();
    let frames = u32::try_from((rig.wal.file_bytes().len() - 32) / frame).unwrap();
    rig.db.write_page(pg(1), &vec![3; PS.bytes()]);
    rig.wal.lose_frames_from(0);
    for n in (0..frames).rev() {
        let fill: u8 = if n % 2 == 0 { 2 } else { 3 };
        rig.wal
            .append_tx(&[(pg(fill.into()), vec![fill; PS.bytes()])], nz(3));
    }
    rig.staging = Counting::default();
    let mut actor = slicing_actor();
    let seen = rig.follow(&mut actor, T0 + 2, 2_000);
    let doubts = seen
        .iter()
        .filter(|tick| {
            matches!(
                event(tick),
                Some(Event::Retrying {
                    fault: Fault::StagedLost,
                    ..
                })
            )
        })
        .count();
    let boot = seen.iter().find_map(booted);
    assert_eq!(
        (boot, doubts),
        (Some(Some(SnapshotCause::LastPageMismatch)), 1),
        "{:?}",
        seen.iter().take(40).collect::<Vec<_>>()
    );
}

/// Another writer's file lands while the check restores the replica: this engine writes nothing
/// there before it boots, so the newest transaction moving under the check is a second writer,
/// and the boot stops as it would for any file nothing vouches for.
#[test]
fn a_replica_that_moves_under_a_sliced_identity_check_stops_the_boot() {
    let (mut other, mut writer) = caught_up();
    for n in 2..=4 {
        commit_and_settle(&mut other, &mut writer, n, T0 + 1);
    }
    let four = FileKey::new(Level::ZERO, TxidRange::single(tx(6)));
    let bytes = block_on(other.remote.inner.read(&four, 0, ReadLen::CHUNK)).unwrap();
    let mut rig = redeployed_with_a_new_meta_directory();
    let mut actor = slicing_actor();
    for _ in 0..3 {
        let tick = rig.tick(&mut actor, T0 + 2);
        assert!(
            matches!(event(&tick), Some(Event::CheckingIdentity { .. })),
            "{tick:?}"
        );
    }
    put_level_zero(&rig.remote.inner, four, &bytes);
    let seen = rig.follow(&mut actor, T0 + 2, 500);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// A restart whose reads of the replica's newest file (3, this engine's own upload) found it
/// torn: the listing leaves 3 unconfirmed, for the staged copy to be put over it. Staging is then
/// wiped before that put, and the reads come back whole. The staged copy is gone, so 3 can only
/// be the engine's own earlier upload: the drop's takeover record covers it, the replica's copy
/// stands and the snapshot goes past it, never a stop for another writer.
#[test]
fn a_tail_judged_torn_at_boot_stays_the_engines_own_after_its_staged_copy_is_lost() {
    let mut rig = three();
    let key = FileKey::new(Level::ZERO, TxidRange::single(tx(5)));
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let stored = block_on(rig.remote.inner.read(&key, 0, all)).unwrap();
    let mut short = stored.clone();
    short.truncate(stored.len() / 2);
    super::witness::put_l0(&rig.remote.inner, 5, &short);
    let mut actor = go_like_actor();
    let boot = rig.tick(&mut actor, T0 + 2);
    assert_eq!(booted(&boot), Some(None), "{boot:?}");
    super::witness::put_l0(&rig.remote.inner, 5, &stored);
    let wiped: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|f| f.key)
        .collect();
    block_on(rig.staging.inner.delete(&wiped)).unwrap();
    rig.commit(4);
    let seen = rig.follow(&mut actor, T0 + 2, 60);
    no_stop(&seen);
    // A put of 5 may still be in flight, so the snapshot takes 5 and 6 as a bridge, the record
    // reaching both, and a cap follows at 7 (`docs/decisions/D425.md`).
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(6)));
    // The replica's 5 is never written over: no put names its key.
    let puts: Vec<FileKey> = seen
        .iter()
        .filter_map(|tick| match event(tick) {
            Some(Event::Uploaded(Did::Put(info))) => Some(info.key),
            Some(_) | None => None,
        })
        .collect();
    assert!(!puts.contains(&key), "{seen:?}");
    assert!(puts.contains(&FileKey::staged(tx(7))), "{seen:?}");
    assert_eq!(super::restored(&rig), 4);
}

/// What the gate calls its own is the newer of the newest staged id and the takeover record's,
/// whichever the boot began with: the boot's reach keeps the id in doubt as the engine's own only
/// when this holds it (`ReplicaReach::booted`).
#[test]
fn the_gate_holds_the_newer_of_staging_and_the_takeover_record() {
    let record = Some(TakeoverRecord::through(tx(6)));
    let cases = [
        (Takeover::Off, None, None),
        (Takeover::Off, Some(4), Some(4)),
        (Takeover::Vouch(None), None, None),
        (Takeover::Vouch(None), Some(4), Some(4)),
        (Takeover::Vouch(record), None, Some(6)),
        (Takeover::Vouch(record), Some(4), Some(6)),
        (Takeover::Vouch(record), Some(9), Some(9)),
    ];
    for (takeover, local, want) in cases {
        let gate = BootGate {
            takeover,
            local: local.map(tx),
            listed: None,
        };
        assert_eq!(gate.held(), want.map(tx), "{gate:?}");
    }
}
