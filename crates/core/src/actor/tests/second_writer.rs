//! Another writer on the replica: the stop it causes holds across a restart
//! because the next boot refuses its files again (`crate::takeover`), and a
//! regression that only maintenance's listing can see is caught there.

use lsr_ltx::{Encoder, Header, HeaderFields};

use super::*;

fn go_like_actor() -> Actor {
    Actor::new(cfg())
}

/// A valid level-0 file for transaction `n` that this engine never staged.
pub(super) fn put_foreign(rig: &Rig, n: u64) -> FileKey {
    let txid = Txid::new(n).unwrap();
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: PS,
        commit: 3,
        txids: TxidRange::single(txid),
        timestamp: ts(T0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    encoder.write_page(pg(1), &vec![0xee; PS.bytes()]).unwrap();
    let bytes = encoder.finish(None).unwrap().0;
    let key = FileKey::new(Level::ZERO, TxidRange::single(txid));
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap()
    });
    key
}

pub(super) fn read_whole(store: &MemStore, key: &FileKey) -> Vec<u8> {
    block_on(store.read(key, 0, ReadLen::CHUNK)).unwrap()
}

pub(super) fn put_whole(store: &MemStore, key: &FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = store
            .begin_upload(key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap()
    });
}

fn newest_l0(rig: &Rig) -> Option<u64> {
    Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key.range().max().get())
        .max()
}

/// Stops the caught-up engine for another writer whose file sits above
/// everything it has.
fn stopped_by_other_writer(rig: &mut Rig) {
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    let ours = actor.staged().max(actor.engine.reach.confirmed());
    put_foreign(rig, ours.unwrap().next().unwrap().get());
    let tick = actor.fault(Task::Upload, Fault::RemoteAheadOfLocal, ts(T0 + 10));
    assert_eq!(tick, Tick::Stopped(StopCause::OtherWriter));
}

/// The defect: a restart took the other writer's file as `BehindRemote` and
/// snapshotted above it. The boot now refuses replica files nothing vouches
/// for, so it stops again and writes nothing while the file stands.
#[test]
fn a_restart_keeps_the_stop_for_another_writer() {
    let mut rig = Rig::new();
    stopped_by_other_writer(&mut rig);
    rig.commit(2);
    let before = newest_l0(&rig);
    let mut next = go_like_actor();
    let seen = rig.follow(&mut next, T0 + 20, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|t| matches!(event(t), Some(Event::Booted { .. }))),
        "{seen:?}"
    );
    assert_eq!(newest_l0(&rig), before, "nothing was uploaded above it");
    assert_eq!(next.refused_through().map(Txid::get), before);
}

/// Once the operator removes the other writer's files the boot replicates
/// as before.
#[test]
fn a_restart_replicates_once_the_other_writers_files_are_gone() {
    let mut rig = Rig::new();
    stopped_by_other_writer(&mut rig);
    let foreign = newest_l0(&rig).unwrap();
    let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(foreign).unwrap()));
    block_on(rig.remote.inner.delete(&[key])).unwrap();
    rig.commit(2);
    let mut next = go_like_actor();
    let seen = rig.follow(&mut next, T0 + 20, 50);
    assert!(
        seen.iter()
            .any(|t| matches!(event(t), Some(Event::Booted { .. }))),
        "{seen:?}"
    );
    assert_eq!(
        newest_l0(&rig),
        Some(foreign),
        "the next upload took the freed id"
    );
}

/// Deletes every replica file whose range ends at the newest transaction, as
/// a bucket put back to an older version does; returns the newest it removed.
fn roll_back(rig: &Rig) -> u64 {
    let all = block_on(Inventory::load(&rig.remote.inner)).unwrap();
    let newest = all.newest().unwrap();
    let gone: Vec<FileKey> = all
        .files()
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max() == newest)
        .collect();
    block_on(rig.remote.inner.delete(&gone)).unwrap();
    newest.get()
}

fn regressed(seen: &[Tick]) -> bool {
    seen.iter().any(|t| {
        matches!(
            event(t),
            Some(Event::Degraded {
                cause: DegradedCause::RemoteRegressed,
                ..
            })
        )
    })
}

/// A replica that lost its newest file while the engine ran: the next maintenance listing ends
/// below what the engine confirmed, the regression is reported, and replication goes on: the
/// staged copy of the lost file is sent again, as it was (`docs/decisions/D602.md`). A hole
/// below the newest file is not watched here (restore reports it,
/// `docs/decisions/D173.md`).
#[test]
fn a_rollback_while_running_is_seen_by_the_next_maintenance_listing() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    // Settled when the upload is in and the next listing is scheduled.
    rig.settle(&mut actor, T0 + 10);
    let lost = roll_back(&rig);
    let seen = rig.follow(&mut actor, super::listing_due(T0 + 10), 100);
    assert!(regressed(&seen), "{seen:?}");
    assert!(
        !seen.iter().any(|tick| matches!(tick, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(
        newest_l0(&rig),
        Some(lost),
        "the lost id is sent again: {seen:?}"
    );
    assert_eq!(restored(&rig), 2);
}

/// A whole listing, which the short pass's own check does not stand in for, reports a replica
/// below what the engine confirmed too.
#[test]
fn a_rollback_is_seen_by_a_whole_listing_too() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    roll_back(&rig);
    actor.engine.maintain.remembered.owe_full();
    let listing = rig.tick(&mut actor, super::listing_due(T0 + 10));
    assert!(regressed(&[listing]));
}

/// The listing that finds the replica below what the engine confirmed reports it on that
/// tick, not at some later one that happens upon the same loss (an upload's relist).
#[test]
fn a_rollback_is_reported_by_the_listing_that_sees_it() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    roll_back(&rig);
    let listing = rig.tick(&mut actor, super::listing_due(T0 + 10));
    assert!(regressed(&[listing]));
}

/// Failover with the old host still running: this engine's upload of the
/// next id lost its answer, and before its relist the new host's file took
/// the same id with other bytes. The relist finds the replica's object
/// verifying and other than the staged file, which is still the bytes this
/// process witnessed: another writer. The defect: the divergence dropped the
/// staged file and snapshotted above the other writer's file, interleaving
/// the two histories. Now it stops, and its record leaves the contested id
/// out, so a restart stops again.
#[test]
fn a_running_engine_stops_when_another_writer_took_its_next_id() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    assert_eq!(
        event(&rig.tick(&mut actor, T0 + 10)),
        Some(&Event::Synced { files: 1 })
    );
    let next = actor.staged().unwrap();
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::TimedOut,
        });
    let failed = rig.tick(&mut actor, T0 + 10);
    assert!(
        matches!(event(&failed), Some(Event::Retrying { .. })),
        "{failed:?}"
    );
    put_foreign(&rig, next.get());
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|t| matches!(event(t), Some(Event::Resnapshot(_)))),
        "{seen:?}"
    );
    assert_eq!(newest_l0(&rig), Some(next.get()));
    // The restart: staging holds this engine's own copy of `next`, the
    // replica the other writer's. The boot sees the divergence under one key
    // and refuses it, with nothing kept from the stop.
    let mut restarted = go_like_actor();
    let again = rig.follow(&mut restarted, T0 + 20, 20);
    assert_eq!(
        again.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{again:?}"
    );
    assert_eq!(restarted.refused_through(), Some(next));
    assert_eq!(newest_l0(&rig), Some(next.get()), "nothing went over it");
}

/// A staged copy replaced by another file under the same id looks, to a listing that finds the
/// engine's own object on the replica, like another writer's put: the engine stops
/// (`docs/decisions/D602.md`).
#[test]
fn a_divergence_from_a_replaced_staged_file_stops_as_another_writer() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.tick(&mut actor, T0 + 10);
    let next = actor.staged().unwrap();
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::TimedOut,
        });
    rig.tick(&mut actor, T0 + 10);
    // The staged copy is replaced by another file of the same id that
    // verifies; the replica keeps this engine's own object.
    let key = FileKey::new(Level::ZERO, TxidRange::single(next));
    let own = read_whole(&rig.remote.inner, &key);
    put_foreign(&rig, next.get());
    let other = read_whole(&rig.remote.inner, &key);
    put_whole(&rig.staging.inner, &key, &other);
    put_whole(&rig.remote.inner, &key, &own);
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// A running divergence at an id the held takeover record covers is the engine's own earlier
/// upload (a snapshot staged again after a drop meets its own upload there), though no drop of
/// this engine vouched for it: no stop for another writer (docs/decisions/D495.md).
#[test]
fn a_running_divergence_at_an_id_the_takeover_record_covers_is_not_another_writer() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.tick(&mut actor, T0 + 10);
    let next = actor.staged().unwrap();
    assert!(!actor.engine.reach.vouches(next), "no drop vouched for it");
    actor.remember_takeover(crate::TakeoverRecord::through(next));
    rig.remote
        .inner
        .inject_failure_after_publish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: ErrorKind::TimedOut,
        });
    rig.tick(&mut actor, T0 + 10);
    put_foreign(&rig, next.get());
    let seen = rig.follow(&mut actor, T0 + 10, 50);
    assert!(
        !seen.contains(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}

/// Puts a valid level-0 file for transaction `n` over whatever the replica holds there, as a
/// writer that puts without a condition (Go) does. Returns the key and the length put.
fn put_over(rig: &Rig, n: u64) -> (FileKey, u64) {
    let key = FileKey::staged(Txid::new(n).unwrap());
    (key, put_over_key(rig, key))
}

/// Puts a valid file of two pages of its own under `key`, whatever the replica holds there,
/// so its length is not that of this engine's one-page files. Returns the length put.
fn put_over_key(rig: &Rig, key: FileKey) -> u64 {
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: PS,
        commit: 3,
        txids: key.range(),
        timestamp: ts(T0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for page in 1..=2 {
        let bytes: Vec<u8> = (0..PS.bytes())
            .map(|at| u8::try_from(at % 251).unwrap())
            .collect();
        encoder.write_page(pg(page), &bytes).unwrap();
    }
    let bytes = encoder.finish(None).unwrap().0;
    put_whole(&rig.remote.inner, &key, &bytes);
    u64::try_from(bytes.len()).unwrap()
}

/// The listed length of replica `key`.
fn listed_len(rig: &Rig, key: FileKey) -> u64 {
    Rig::files(&rig.remote, key.level())
        .iter()
        .find(|info| info.key == key)
        .unwrap()
        .size
}

/// Issue #346: a Go replicator on the same prefix puts its own file over one this engine
/// already uploaded (Go's puts take no condition, so the bucket cannot refuse it), and writes
/// nothing past this engine's position. The defect: no listing judged a key this engine
/// wrote, so the engine went on, and its next compaction took Go's file into level 1 as its
/// own. Now the next maintenance listing shows the key at a length this process did not put,
/// names it, and stops for another writer before it plans anything from that listing.
#[test]
fn a_running_engine_stops_when_another_writer_puts_over_its_file() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    let ours = actor.engine.reach.confirmed().unwrap();
    let key = FileKey::staged(ours);
    let put = listed_len(&rig, key);
    let (_, theirs) = put_over(&rig, ours.get());
    assert_ne!(put, theirs, "the test needs another length");
    let seen = rig.follow(&mut actor, super::listing_due(T0 + 10), 100);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(rig.replaced, vec![(key, put, theirs)]);
    assert!(
        !seen.iter().any(|t| matches!(
            event(t),
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(_),
                ..
            })
        )),
        "nothing was compacted from that listing: {seen:?}"
    );
}

/// A whole listing judges the files this process put as the short pass does.
#[test]
fn a_whole_listing_sees_a_file_put_over_too() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    let ours = actor.engine.reach.confirmed().unwrap();
    put_over(&rig, ours.get());
    actor.engine.maintain.remembered.owe_full();
    let listing = rig.tick(&mut actor, super::listing_due(T0 + 10));
    assert_eq!(listing, Tick::Stopped(StopCause::OtherWriter));
    assert_eq!(rig.replaced.len(), 1);
}

/// A compaction output this engine wrote is judged too: Go's compaction writes its level-1
/// outputs without a condition as well, and no staged copy or token stands for a level-1
/// file, so only the listing's check sees it.
#[test]
fn a_running_engine_stops_when_another_writer_puts_over_its_compaction_output() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    rig.follow(&mut actor, super::listing_due(T0 + 10), 100);
    let ours = *Rig::files(&rig.remote, Level::new(1).unwrap())
        .last()
        .expect("a compaction ran");
    let theirs = put_over_key(&rig, ours.key);
    assert_ne!(ours.size, theirs, "the test needs another length");
    actor.engine.maintain.remembered.owe_full();
    // A commit wakes the engine, past wherever its own wakes took its clock.
    rig.commit(3);
    let seen = rig.follow(&mut actor, T0 + 3 * 86_400_000, 100);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(rig.replaced, vec![(ours.key, ours.size, theirs)]);
}

/// The stop holds across a restart while the staged copy of the file put over stands, and
/// the file need not be the replica's newest: the boot judges every staged key against the
/// length the listing shows, not only the newest by its bytes. The defect: the boot read only
/// the newest key, so a restart after the stop took Go's file as history and went on.
#[test]
fn a_restart_keeps_the_stop_for_a_file_put_over_below_the_newest() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    let below = actor.engine.reach.confirmed().unwrap();
    rig.commit(3);
    rig.settle(&mut actor, T0 + 11);
    let tip = actor.engine.reach.confirmed().unwrap();
    assert!(tip > below);
    assert!(
        Rig::files(&rig.staging, Level::ZERO)
            .iter()
            .any(|info| info.key == FileKey::staged(below)),
        "the staged copy is still there"
    );
    put_over(&rig, below.get());
    let mut restarted = go_like_actor();
    let seen = rig.follow(&mut restarted, T0 + 12, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(restarted.refused_through(), Some(tip));
    // With a takeover record through the replica's newest transaction (`lsr trust-local`)
    // the boot goes on: the staged files from the replaced key on go, and a snapshot follows
    // above the replica.
    rig.takeover = Some(crate::TakeoverRecord::through(tip));
    let mut trusted = go_like_actor();
    trusted.remember_takeover(crate::TakeoverRecord::through(tip));
    let seen = rig.follow(&mut trusted, T0 + 13, 50);
    assert!(
        seen.iter()
            .any(|t| matches!(event(t), Some(Event::Booted { cause: Some(_) }))),
        "{seen:?}"
    );
}

/// A staged copy below the newest that is torn (cut short on the local disk) differs in length
/// from the replica's object, but says nothing about the replica: the boot reads it, finds it
/// does not verify, and goes on, as it does for a torn newest staged copy. The defect: the boot
/// judged lengths alone, so local damage to an old staged file read as another writer's put and
/// stopped the engine.
#[test]
fn a_restart_past_a_torn_staged_copy_below_the_newest_is_not_another_writer() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    let below = FileKey::staged(actor.engine.reach.confirmed().unwrap());
    rig.commit(3);
    rig.settle(&mut actor, T0 + 11);
    let mut torn = read_whole(&rig.staging.inner, &below);
    assert!(!torn.is_empty(), "the staged copy is still there");
    torn.truncate(torn.len() / 2);
    put_whole(&rig.staging.inner, &below, &torn);
    let mut restarted = go_like_actor();
    let seen = rig.follow(&mut restarted, T0 + 12, 20);
    assert!(
        !seen.iter().any(|t| matches!(t, Tick::Stopped(_))),
        "{seen:?}"
    );
    assert_eq!(restarted.refused_through(), None);
}

fn puts(seen: &[Tick]) -> Vec<FileKey> {
    seen.iter()
        .filter_map(|tick| match event(tick) {
            Some(Event::Uploaded(Did::Put(info))) => Some(info.key),
            Some(_) | None => None,
        })
        .collect()
}

/// Failover with the old host still alive: host B starts on the replica host
/// A writes to (a database of its own, its own WAL and staging) while A goes
/// on committing. The bucket must refuse a level-0 key that is taken, so
/// whichever host comes second to an id is refused rather than replacing the
/// other's file, and the stop rules then stop it rather than build on the
/// other's file. No id is published by both hosts, and one host stops for
/// another writer.
///
/// The bucket's refusal (`If-None-Match` on level-0 keys) is modelled by the
/// fake remote; a host that published an id the other already holds is the
/// interleaving this test exists to forbid.
#[test]
fn failover_with_the_old_host_alive_never_publishes_one_id_twice() {
    let mut a = Rig::new();
    let mut host_a = go_like_actor();
    a.settle(&mut host_a, T0);
    a.commit(2);
    let mut seen_a = a.follow(&mut host_a, T0 + 10, 50);
    let mut b = Rig::new();
    b.remote = a.remote.clone();
    b.wal = FakeWal::new(
        PS,
        Salts {
            salt1: 77,
            salt2: 88,
        },
    );
    b.ck = FakeCheckpointer::new(b.wal.clone());
    b.commit(5);
    let mut host_b = go_like_actor();
    let mut seen_b = Vec::new();
    let mut now = T0 + 20;
    for round in 0..20_u8 {
        b.commit(round.wrapping_add(100));
        seen_b.extend(b.follow(&mut host_b, now, 20));
        a.commit(round.wrapping_add(50));
        seen_a.extend(a.follow(&mut host_a, now, 20));
        now += 60_000;
    }
    let (puts_a, puts_b) = (puts(&seen_a), puts(&seen_b));
    let both: Vec<&FileKey> = puts_a.iter().filter(|key| puts_b.contains(key)).collect();
    assert!(both.is_empty(), "published by both hosts: {both:?}");
    let stopped = |actor: &Actor| actor.phase() == Phase::Stopped(StopCause::OtherWriter);
    assert!(
        stopped(&host_a) || stopped(&host_b),
        "{seen_a:?}\n{seen_b:?}"
    );
}

/// Two deployments started on one empty bucket, each with its own database and staging, under
/// several interleavings of their ticks. When both boot over the empty replica, both stage their
/// first file at `1-1`, as Go numbers it, and the one that puts second finds the other's file
/// there and stops for another writer. When one has put its first file before the other boots,
/// the second takes the counter path over a replica it cannot account for and snapshots above
/// it (`listed_foreign::a_boot_that_found_no_older_counter_may_build_above_a_foreign_file`);
/// the first then stops at its next commit, whose id the second took. Either way one of them
/// stops, and the replica restores the database of the one that keeps going.
#[test]
fn two_deployments_on_one_empty_bucket_still_stop() {
    for (each_a, each_b) in [(1, 1), (2, 1), (1, 2), (3, 1), (1, 3)] {
        let mut a = Rig::new();
        let mut b = Rig::new();
        b.remote = a.remote.clone();
        b.commit(9);
        let (mut actor_a, mut actor_b) = (Actor::new(cfg()), Actor::new(cfg()));
        let stop = Some(StopCause::OtherWriter);
        let (mut stopped_a, mut stopped_b) = (None, None);
        let mut now = T0;
        for round in 0..400 {
            // Halfway, each database commits again, so one that went idle above the other's
            // file meets it.
            if round == 200 {
                a.commit(2);
                b.commit(10);
            }
            for (rig, actor, stopped, each) in [
                (&mut a, &mut actor_a, &mut stopped_a, each_a),
                (&mut b, &mut actor_b, &mut stopped_b, each_b),
            ] {
                for _ in 0..each {
                    if stopped.is_some() {
                        break;
                    }
                    if let Tick::Stopped(cause) = rig.tick(actor, now) {
                        *stopped = Some(cause);
                    }
                }
            }
            now += 100;
            if stopped_a.is_some() || stopped_b.is_some() {
                break;
            }
        }
        let schedule = (each_a, each_b);
        assert!(
            stopped_a == stop || stopped_b == stop,
            "{schedule:?}: neither stopped: {stopped_a:?} {stopped_b:?}"
        );
        // Page 1 as the surviving database's newest commit wrote it, settled.
        let (survivor, rig, actor) = if stopped_a == stop {
            ([9, 10], &mut b, &mut actor_b)
        } else {
            ([1, 2], &mut a, &mut actor_a)
        };
        rig.settle(actor, now);
        assert!(survivor.contains(&restored(rig)), "{schedule:?}");
    }
}

/// A valid level-9 snapshot file of transactions 1 to `end` that this engine never wrote, put
/// on the replica with nothing at level 0 for its last transaction (upstream Go #1567: Go
/// numbered the next publisher's files from level 0 alone, below such a snapshot).
fn put_foreign_snapshot(rig: &Rig, end: u64) -> FileKey {
    put_foreign_file(rig, Level::SNAPSHOT.get(), 1, end)
}

/// A valid file of transactions `min` to `max` at `level` that this engine never wrote, holding
/// every page of the database.
fn put_foreign_file(rig: &Rig, level: u8, min: u64, max: u64) -> FileKey {
    let key = FileKey::new(
        Level::new(level).unwrap(),
        TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap(),
    );
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: PS,
        commit: 3,
        txids: key.range(),
        timestamp: ts(T0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for n in 1..=3 {
        encoder.write_page(pg(n), &vec![0xee; PS.bytes()]).unwrap();
    }
    put_whole(&rig.remote.inner, &key, &encoder.finish(None).unwrap().0);
    key
}

/// A replica whose newest file is a level-9 snapshot two transactions above level 0 and the
/// staged files: the boot stops for another writer rather than number files below the
/// snapshot, uploads nothing, and goes on once the operator takes over (`lsr trust-local`).
#[test]
fn a_snapshot_above_level_zero_and_staging_is_another_writer() {
    let mut rig = Rig::new();
    let mut actor = go_like_actor();
    rig.settle(&mut actor, T0);
    rig.commit(2);
    rig.settle(&mut actor, T0 + 10);
    let staged = actor.staged().unwrap();
    let end = staged.get() + 2;
    let snapshot = put_foreign_snapshot(&rig, end);
    let before = Rig::files(&rig.remote, Level::ZERO);
    let mut restarted = go_like_actor();
    let seen = rig.follow(&mut restarted, T0 + 20, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert!(
        !seen
            .iter()
            .any(|t| matches!(event(t), Some(Event::Booted { .. }))),
        "{seen:?}"
    );
    assert_eq!(
        Rig::files(&rig.remote, Level::ZERO),
        before,
        "nothing uploaded"
    );
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), 2);
    assert_eq!(restarted.refused_through().map(Txid::get), Some(end));

    let tip = Txid::new(end).unwrap();
    rig.takeover = Some(crate::TakeoverRecord::through(tip));
    let mut trusted = go_like_actor();
    trusted.remember_takeover(crate::TakeoverRecord::through(tip));
    let seen = rig.follow(&mut trusted, T0 + 30, 50);
    assert!(
        seen.iter()
            .any(|t| matches!(event(t), Some(Event::Booted { .. }))),
        "{seen:?}"
    );
    assert!(
        !seen.iter().any(|t| matches!(t, Tick::Stopped(_))),
        "{seen:?}"
    );
    // Every file the engine puts from here on is numbered above the snapshot.
    let newest: Vec<u64> = puts(&seen)
        .iter()
        .map(|key| key.range().max().get())
        .collect();
    assert!(!newest.is_empty(), "{seen:?}");
    assert!(newest.iter().all(|n| *n > end), "{newest:?} {snapshot:?}");
}

/// Staging is gone and the replica's newest transaction is only in a compacted file, as when a
/// bucket rule expires level 0 (upstream Go #1747: Go looks for the newest at levels 0 and 9
/// alone, numbers the next files below the compacted end, and a restore never reaches them). The
/// boot stops for another writer and names the compacted end; after a takeover through it, every
/// file is numbered above it and the new commit restores.
fn a_compacted_end_is_the_replicas_newest(files: &[(u8, u64, u64)], end: u64) {
    let mut rig = Rig::new();
    for &(level, min, max) in files {
        put_foreign_file(&rig, level, min, max);
    }
    // A database with no counter table is not the replica's: nothing local vouches for its files.
    let schema = crate::identity::counter::build::empty_schema_page(PS);
    rig.wal.append_tx(&[(pg(1), schema)], nz(3));
    let mut refused = go_like_actor();
    let seen = rig.follow(&mut refused, T0, 20);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(puts(&seen), vec![], "nothing uploaded");
    assert_eq!(refused.refused_through().map(Txid::get), Some(end));

    let takeover = crate::TakeoverRecord::through(Txid::new(end).unwrap());
    rig.takeover = Some(takeover);
    let mut trusted = go_like_actor();
    trusted.remember_takeover(takeover);
    rig.commit(7);
    let seen = rig.follow(&mut trusted, T0 + 10, 50);
    no_stop(&seen);
    let put = puts(&seen);
    assert!(!put.is_empty(), "{seen:?}");
    assert!(
        put.iter().all(|key| key.range().min().get() > end),
        "{put:?}"
    );
    assert_eq!(restored(&rig), 7);
}

#[test]
fn a_level_one_end_with_level_zero_empty_is_the_replicas_newest() {
    a_compacted_end_is_the_replicas_newest(&[(9, 1, 1), (1, 2, 4)], 4);
}

#[test]
fn a_level_two_end_above_a_stale_level_zero_file_is_the_replicas_newest() {
    a_compacted_end_is_the_replicas_newest(&[(9, 1, 1), (0, 2, 2), (2, 2, 10)], 10);
}
