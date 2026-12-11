//! Ids the held takeover record covers, as maintenance's listing judges them.
//!
//! The record reaches ids this engine took as its own before a restart: a bridge's two ids
//! (`docs/decisions/D425.md`) or what a drop kept. `Actor::diverged` takes such an id as the
//! engine's own (`docs/decisions/D495.md`), and so must maintenance.

use super::*;
use crate::TakeoverRecord;

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn key(min: u64, max: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::new(tx(min), tx(max)).unwrap())
}

fn bytes_of(store: &MemStore, key: FileKey) -> Vec<u8> {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    block_on(store.read(&key, 0, all)).unwrap()
}

fn put(store: &MemStore, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = store
            .begin_upload(&key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

/// A new process that holds the rig's takeover record, as a driver hands it in at start.
fn restarted(rig: &Rig) -> Actor {
    let mut actor = Actor::new(go_like());
    actor.remember_takeover(rig.takeover.unwrap());
    actor
}

/// The replica ends at 3 and an earlier process, its staging wiped, has staged the bridge 4-5
/// (its record through 5 kept first) and the cap 6, with neither on the replica. Staging is then
/// lost back to 3 and the bucket refuses the next boot's sweep of open uploads, so the bridge's
/// put is not aborted (`docs/decisions/D206.md`). Returns the restarted engine, booted, and the
/// bridge's bytes.
fn booted_over_a_bridge_in_flight(rig: &mut Rig) -> (Actor, Vec<u8>) {
    rig.staging = Counting::default();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut earlier = Actor::new(go_like());
    rig.settle(&mut earlier, T0 + 1);
    drop(earlier);
    assert_eq!(ranges(&rig.staging), vec![(4, 5), (6, 6)]);
    assert_eq!(rig.takeover.map(TakeoverRecord::txid), Some(tx(5)));
    let bridge = bytes_of(&rig.staging.inner, key(4, 5));
    let staged: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key)
        .collect();
    block_on(rig.staging.inner.delete(&staged)).unwrap();
    put(
        &rig.staging.inner,
        key(3, 3),
        &bytes_of(&rig.remote.inner, key(3, 3)),
    );
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    *rig.remote.scratch_error.lock().unwrap() = Some(StoreError::Denied {
        op: StoreOp::Upload,
        why: Denied::Permission,
    });
    let mut actor = restarted(rig);
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(event(&boot), Some(Event::Booted { cause: None })),
        "{boot:?}"
    );
    (actor, bridge)
}

/// The earlier process's bridge 4-5 lands after the boot, and the WAL is busy on the first sync
/// step, so maintenance lists before the engine takes 4-5 again. The record covers 5: the file is
/// the engine's own, so maintenance waits for the uploader to judge it and never stops for
/// another writer. The bridge staged next is refused as taken, the replica's bridge stands as the
/// engine's own (the staged one goes and a snapshot follows above it), and the replica restores
/// the database.
#[test]
fn a_late_landing_at_ids_the_held_record_covers_is_not_another_writers() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3)]);
    let (mut actor, bridge) = booted_over_a_bridge_in_flight(&mut rig);
    put(&rig.remote.inner, key(4, 5), &bridge);
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    no_stop(&seen);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "the staged bridge goes and the snapshot goes above the replica's: {seen:?}"
    );
    assert_eq!(restored(&rig), 1);
}

/// The other direction: the earlier process's bridge 4-5 lands after the boot, and another writer
/// puts 6, one id past what the held record reaches. Maintenance lists before the engine takes
/// 4-5 again, and 6 is another writer's: the engine stops.
#[test]
fn another_writers_file_just_past_the_held_record_still_stops() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let (mut actor, bridge) = booted_over_a_bridge_in_flight(&mut rig);
    put(&rig.remote.inner, key(4, 5), &bridge);
    super::second_writer::put_foreign(&rig, 6);
    rig.wal.inject(SourceOp::Committed, SourceError::Busy);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
}
