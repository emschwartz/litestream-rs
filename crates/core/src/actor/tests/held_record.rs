//! Ids the held takeover record covers, as maintenance's listing judges them.
//!
//! The record reaches ids this engine took as its own before a restart, among them a bridge's
//! two ids (`docs/decisions/D425.md`). `Actor::diverged` takes such an id as the engine's own
//! (`docs/decisions/D495.md`), and so does maintenance for the bridge the boot found owed, while
//! it is owed (`docs/decisions/D587.md`).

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

/// A new process run with `config` that holds the rig's takeover record, as a driver hands it in
/// at start.
fn restarted(rig: &Rig, config: ActorConfig) -> Actor {
    let mut actor = Actor::new(config);
    actor.remember_takeover(rig.takeover.unwrap());
    actor
}

/// The replica ends at 3 and an earlier process, its staging wiped, has staged the bridge 4-5
/// (its record through 5 kept first) and the cap 6, with neither on the replica. Staging is then
/// lost back to 3 and the bucket refuses the next boot's sweep of open uploads, so the bridge's
/// put is not aborted (`docs/decisions/D206.md`). Returns the restarted engine, booted, and the
/// bridge's bytes.
fn booted_over_a_bridge_in_flight(rig: &mut Rig) -> (Actor, Vec<u8>) {
    booted_as_over_a_bridge_in_flight(rig, go_like())
}

/// [`booted_over_a_bridge_in_flight`], the restarted engine run with `config`.
fn booted_as_over_a_bridge_in_flight(rig: &mut Rig, config: ActorConfig) -> (Actor, Vec<u8>) {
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
    let mut actor = restarted(rig, config);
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
    let (mut now, mut seen) = (T0 + 2, Vec::new());
    let mut waited = false;
    for _ in 0..40 {
        let tick = rig.tick(&mut actor, now);
        // Until the uploader judges the file (its put refused, the bytes compared, the staged
        // bridge dropped), every maintenance listing waits and no job or retention touches it.
        let judged = matches!(event(&tick), Some(Event::Resnapshot(_)));
        if !judged {
            match event(&tick) {
                Some(Event::Maintained {
                    event: MaintainedEvent::Waiting { held: None },
                    ..
                }) => waited = true,
                Some(Event::Maintained { .. }) => panic!("maintenance planned first: {tick:?}"),
                Some(_) | None => {}
            }
        }
        assert_eq!(
            bytes_of(&rig.remote.inner, key(4, 5)),
            bridge,
            "touched before the uploader judged it: {tick:?}"
        );
        let next = next_of(&tick);
        seen.push(tick);
        if judged {
            break;
        }
        match next {
            Some(Next::At(at)) => now = now.max(at.unix_millis()),
            Some(Next::Now) => {}
            Some(Next::OnWalChange) | None => panic!("never judged: {seen:?}"),
        }
    }
    assert!(
        waited,
        "maintenance listed before the uploader judged: {seen:?}"
    );
    assert!(
        seen.last()
            .is_some_and(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "{seen:?}"
    );
    no_stop(&rig.follow(&mut actor, now, 40));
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

fn checks_off() -> ActorConfig {
    let mut config = go_like();
    config.responses.other_writer = crate::OtherWriter::ContinueAndInterleaveHistories;
    config
}

/// With the checks for another writer off (`OtherWriter::ContinueAndInterleaveHistories`), the
/// boot takes no account of the held record, so nothing is owed above the replica's tip and the
/// uploader has nothing to judge. A late file at ids the record covers is then judged as without
/// the record (`docs/decisions/D587.md`): past everything the engine holds, which in this
/// configuration rebuilds the engine, whose boot takes the replica as it is. Maintenance never
/// waits on a judgement no one will make: the engine settles.
#[test]
fn with_checks_off_a_late_file_at_held_ids_is_judged_as_without_the_record() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let (mut actor, bridge) = booted_as_over_a_bridge_in_flight(&mut rig, checks_off());
    put(&rig.remote.inner, key(4, 5), &bridge);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    no_stop(&seen);
    assert_eq!(
        seen.last().and_then(next_of),
        Some(Next::OnWalChange),
        "maintenance keeps waiting: {seen:?}"
    );
    assert_eq!(restored(&rig), 1);
}

/// With the checks on and the WAL idle, the record through 5 leaves 4 in doubt at the boot, so
/// the bridge 4-5 is owed: the engine stages it with no commit, its put meets the late bridge,
/// the uploader judges it, and the engine settles.
#[test]
fn with_checks_on_an_idle_wal_still_has_the_late_file_judged() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let (mut actor, bridge) = booted_over_a_bridge_in_flight(&mut rig);
    put(&rig.remote.inner, key(4, 5), &bridge);
    let seen = rig.follow(&mut actor, T0 + 2, 40);
    no_stop(&seen);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Resnapshot(_)))),
        "{seen:?}"
    );
    assert_eq!(
        seen.last().and_then(next_of),
        Some(Next::OnWalChange),
        "{seen:?}"
    );
    assert_eq!(restored(&rig), 1);
}
