//! Scenarios a review of the held-record change raised, run on origin/main and on the branch.
//! Each prints every event, whether the engine stops, what the replica holds, and what a restore
//! to each id gives, then asserts the replica restores this engine's database.

use std::num::NonZeroU64;

use super::*;
use crate::{RestoreTarget, TakeoverRecord};

fn tx(n: u64) -> Txid {
    Txid::new(n).unwrap()
}

fn sliced_go_like(bytes: u64) -> ActorConfig {
    let mut config = go_like();
    config.upload.bytes_per_tick = NonZeroU64::new(bytes).unwrap();
    config
}

/// Page 1's first byte of a restore to `target`: this engine's commits fill page 1 with their
/// number, another writer's file fills it with `0xee`.
fn page_one_at(rig: &Rig, target: RestoreTarget) -> Option<u8> {
    let sink = MemSink::new();
    block_on(restore(&rig.remote.inner, target, sink.clone())).ok()?;
    sink.published()?.page(1).map(|page| page[0])
}

fn report(name: &str, rig: &Rig, seen: &[Tick]) -> (Option<u8>, Option<u8>) {
    let at5 = page_one_at(rig, RestoreTarget::Txid(tx(5)));
    let latest = page_one_at(rig, RestoreTarget::Latest);
    eprintln!("REVIEW {name}");
    for tick in seen {
        eprintln!("  {tick:?}");
    }
    let above: Vec<(u8, u64, u64)> = Level::ALL
        .into_iter()
        .flat_map(|level| {
            Rig::files(&rig.remote, level).into_iter().map(move |f| {
                (
                    level.get(),
                    f.key.range().min().get(),
                    f.key.range().max().get(),
                )
            })
        })
        .collect();
    eprintln!(
        "  END stopped={} replica={above:?} restore@5={at5:?} restore@latest={latest:?}",
        seen.iter().any(|t| matches!(t, Tick::Stopped(_)))
    );
    (at5, latest)
}

/// The replica ends at 3; an earlier process staged the engine's own single-id 4 and did not
/// put it; the driver keeps a takeover record through 5 (from an earlier history, as after a
/// rollback). A new process boots with uploads sliced. Returns it booted.
fn booted_with_staged_four_and_record_five(rig: &mut Rig, slice: u64, by_boot_drop: bool) -> Actor {
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut earlier = Actor::new(go_like());
    let boot = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    rig.commit(4);
    let staged = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&staged), Some(Event::Synced { files: 1 })),
        "{staged:?}"
    );
    drop(earlier);
    assert_eq!(ranges(&rig.staging).last(), Some(&(4, 4)));
    assert_eq!(ranges(&rig.remote), vec![(1, 2), (3, 3)]);
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    let record = if by_boot_drop {
        // The nearest history that writes the record: a boot finds the staged 4 unreadable
        // twice and drops it, keeping a record through 5 (`boot_drop_through`: a put of 4 may
        // be in flight, and the bridge would take 4 and 5). The working folder is then put back
        // from a backup taken before, with 4 staged.
        let four = key(4, 4);
        let backup = block_on(rig.staging.inner.read(
            &four,
            0,
            ReadLen::new(ReadLen::MAX_RAW).unwrap(),
        ))
        .unwrap();
        rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
        for _ in 0..4 {
            rig.staging.flip_next_read(four);
        }
        let mut dropper = Actor::new(go_like());
        let seen = rig.follow(&mut dropper, T0 + 1, 20);
        eprintln!(
            "DROPPER {seen:?} takeover={:?} staged={:?}",
            rig.takeover,
            ranges(&rig.staging)
        );
        drop(dropper);
        rig.staging.flip_next_read.lock().unwrap().clear();
        rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
        let staged: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
            .iter()
            .map(|f| f.key)
            .filter(|k| k.range().max().get() > 3)
            .collect();
        block_on(rig.staging.inner.delete(&staged)).unwrap();
        put_staged(rig, four, &backup);
        rig.takeover.expect("the boot drop keeps a record")
    } else {
        TakeoverRecord::through(tx(5))
    };
    eprintln!("RECORD {record:?}");
    let mut actor = Actor::new(sliced_go_like(slice));
    actor.remember_takeover(record);
    let boot = rig.tick(&mut actor, T0 + 2);
    assert!(
        matches!(event(&boot), Some(Event::Booted { cause: None })),
        "{boot:?}"
    );
    eprintln!("BOOTED reach={:?}", actor.engine.reach);
    actor
}

/// Claim (2), first ordering: another writer's 5-5 is on the replica when maintenance has its
/// turn during the sliced upload of 4; after 4 is up, the engine stages its own 5 from a new
/// commit before maintenance lists again.
#[test]
fn review_two_maintenance_lists_during_the_sliced_upload_of_four() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let mut actor = booted_with_staged_four_and_record_five(&mut rig, 8, false);
    super::second_writer::put_foreign(&rig, 5);
    // A listing is owed, so maintenance takes its turn between the slices of 4.
    actor.engine.maintain.remembered.owe_full();
    let mut seen = Vec::new();
    let mut now = T0 + 2;
    let mut listed_in_flight = false;
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        let uploaded_four = matches!(event(&tick), Some(Event::Uploaded(_)));
        // A maintenance listing either reports or stops the engine.
        listed_in_flight |= matches!(event(&tick), Some(Event::Maintained { .. }))
            || matches!(tick, Tick::Stopped(_));
        let stop = matches!(tick, Tick::Stopped(_));
        if let Tick::Ran {
            next: Next::At(at), ..
        } = &tick
        {
            now = now.max(at.unix_millis());
        }
        seen.push(tick);
        if uploaded_four || stop {
            break;
        }
    }
    eprintln!("LISTED_IN_FLIGHT {listed_in_flight}");
    if !seen.iter().any(|t| matches!(t, Tick::Stopped(_))) {
        rig.commit(5);
        seen.extend(rig.follow(&mut actor, now, 200));
    }
    let (at5, latest) = report("two: listing during the sliced upload of 4", &rig, &seen);
    assert!(
        listed_in_flight,
        "maintenance never listed while 4 was in flight"
    );
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    assert!(
        stopped || (at5, latest) == (Some(5), Some(5)),
        "the engine goes on while a restore gives another writer's pages: at 5 {at5:?}, newest {latest:?}"
    );
}

/// Claim (2), second ordering: the same history, but another writer's 5-5 lands only after 4 is
/// up, together with the engine's own commit 5, so maintenance does not list before the engine
/// stages 5.
#[test]
fn review_two_no_listing_before_the_engines_five_is_staged() {
    no_listing_before_the_engines_five_is_staged(false);
}

/// The same, with the record through 5 written by a boot's drop of the staged 4 and the working
/// folder put back from a backup that still staged 4.
#[test]
fn review_two_no_listing_before_five_with_the_record_from_a_boot_drop() {
    no_listing_before_the_engines_five_is_staged(true);
}

fn no_listing_before_the_engines_five_is_staged(by_boot_drop: bool) {
    let (mut rig, actor) = caught_up();
    drop(actor);
    let mut actor = booted_with_staged_four_and_record_five(&mut rig, 48, by_boot_drop);
    let mut seen = Vec::new();
    let mut now = T0 + 2;
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        let uploaded_four = matches!(event(&tick), Some(Event::Uploaded(_)));
        if let Tick::Ran {
            next: Next::At(at), ..
        } = &tick
        {
            now = now.max(at.unix_millis());
        }
        seen.push(tick);
        if uploaded_four {
            break;
        }
    }
    super::second_writer::put_foreign(&rig, 5);
    rig.commit(5);
    seen.extend(rig.follow(&mut actor, now, 200));
    let (at5, latest) = report(
        "two: no listing before the engine's 5 is staged",
        &rig,
        &seen,
    );
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    assert!(
        stopped || (at5, latest) == (Some(5), Some(5)),
        "the engine goes on while a restore gives another writer's pages: at 5 {at5:?}, newest {latest:?}"
    );
}

/// Claim (3): the replica ends at 3 and holds a torn `4-5`; staging holds the engine's own bridge
/// `4-5` (an earlier process staged it, with its cap, while uploads were refused); a takeover
/// record through 7 is kept. The boot judges the tail torn (the doubt is past 5). The torn
/// object then goes, the staged bridge is put over it, and the wal-index is reset ahead of the
/// WAL header so no cap or bridge is staged. Then another writer puts `other`. Returns the
/// events from the boot on.
fn torn_tail_then_a_reset_index(other: u64) -> (Rig, Vec<Tick>) {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.staging = Counting::default();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut earlier = Actor::new(go_like());
    rig.settle(&mut earlier, T0 + 1);
    drop(earlier);
    eprintln!("STAGED {:?}", ranges(&rig.staging));
    block_on(rig.staging.inner.delete(&[key(6, 6)])).unwrap();
    let bridge = block_on(rig.staging.inner.read(
        &key(4, 5),
        0,
        ReadLen::new(ReadLen::MAX_RAW).unwrap(),
    ))
    .unwrap();
    let torn = bridge[..bridge.len() / 2].to_vec();
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    put_remote(&rig, key(4, 5), &torn);
    let mut actor = Actor::new(go_like());
    actor.remember_takeover(TakeoverRecord::through(tx(7)));
    let mut seen = Vec::new();
    for _ in 0..6 {
        let tick = rig.tick(&mut actor, T0 + 2);
        let booted = matches!(event(&tick), Some(Event::Booted { .. }));
        seen.push(tick);
        if booted {
            break;
        }
    }
    eprintln!("BOOTED {:?} reach={:?}", seen.last(), actor.engine.reach);
    block_on(rig.remote.inner.delete(&[key(4, 5)])).unwrap();
    rig.wal
        .script_committed(Some(super::index_reset::reset(&rig.wal)));
    seen.extend(rig.follow(&mut actor, T0 + 2, 30));
    eprintln!(
        "BEFORE_OTHER reach={:?} replica={:?}",
        actor.engine.reach,
        ranges(&rig.remote)
    );
    super::second_writer::put_foreign(&rig, other);
    // A listing is owed (the daily snapshot's, or any listing's turn): what does it make of the
    // other writer's file?
    let mut now = 2 * 86_400_000;
    for _ in 0..6 {
        actor.engine.maintain.remembered.owe_full();
        seen.extend(rig.follow(&mut actor, now, 10));
        now = now.checked_add(60_000).unwrap();
    }
    (rig, seen)
}

fn key(min: u64, max: u64) -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::new(tx(min), tx(max)).unwrap())
}

fn put_staged(rig: &Rig, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = rig
            .staging
            .inner
            .begin_upload(&key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

fn put_remote(rig: &Rig, key: FileKey, bytes: &[u8]) {
    block_on(async {
        let mut up = rig
            .remote
            .inner
            .begin_upload(&key, ts(T0), WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

fn settles_or_stops(name: &str, other: u64) {
    let (rig, seen) = torn_tail_then_a_reset_index(other);
    let _ = report(name, &rig, &seen);
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    let latest = page_one_at(&rig, RestoreTarget::Latest);
    assert!(
        stopped || latest == Some(5),
        "the engine goes on while the replica's newest state is not this database's: {latest:?}"
    );
}

#[test]
fn review_three_another_writers_file_at_the_bridges_second_id_under_a_reset_index() {
    settles_or_stops("three: another writer's 7 under a reset index", 7);
}

#[test]
fn review_three_another_writers_file_at_the_id_in_doubt_under_a_reset_index() {
    settles_or_stops("three: another writer's 6 under a reset index", 6);
}

/// Claim (2) with no operator step: the boot that drops the staged 4 (read unreadable twice, a
/// record through 5 kept) goes on itself, with another writer's 5-5 already on the replica.
#[test]
fn review_two_a_boot_drop_of_four_with_another_writers_five_on_the_replica() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut earlier = Actor::new(go_like());
    let boot = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    rig.commit(4);
    let staged = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&staged), Some(Event::Synced { files: 1 })),
        "{staged:?}"
    );
    drop(earlier);
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    super::second_writer::put_foreign(&rig, 5);
    rig.staging.flip_next_read(key(4, 4));
    rig.staging.flip_next_read(key(4, 4));
    let mut actor = Actor::new(go_like());
    let seen = rig.follow(&mut actor, T0 + 2, 200);
    eprintln!("TAKEOVER {:?}", rig.takeover);
    let (at5, latest) = report(
        "two: a boot drop of 4 with another writer's 5 on the replica",
        &rig,
        &seen,
    );
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    assert!(
        stopped || (at5, latest) == (Some(5), Some(5)),
        "the engine goes on while a restore gives another writer's pages: at 5 {at5:?}, newest {latest:?}"
    );
}

/// Claim (2) with no operator step and the record written before the other writer: a boot drops
/// the staged 4 (record through 5) and stages the bridge 4-5 and its cap while uploads are
/// refused; another writer then puts 5-5, and a restart puts the bridge.
#[test]
fn review_two_a_boot_drop_then_another_writers_five_then_a_restart() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut earlier = Actor::new(go_like());
    let boot = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&boot), Some(Event::Booted { .. })),
        "{boot:?}"
    );
    rig.commit(4);
    let staged = rig.tick(&mut earlier, T0 + 1);
    assert!(
        matches!(event(&staged), Some(Event::Synced { files: 1 })),
        "{staged:?}"
    );
    drop(earlier);
    rig.staging.flip_next_read(key(4, 4));
    rig.staging.flip_next_read(key(4, 4));
    let mut dropper = Actor::new(go_like());
    let dropped = rig.follow(&mut dropper, T0 + 2, 12);
    drop(dropper);
    rig.staging.flip_next_read.lock().unwrap().clear();
    eprintln!(
        "DROPPED takeover={:?} staged={:?} {dropped:?}",
        rig.takeover,
        ranges(&rig.staging)
    );
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    super::second_writer::put_foreign(&rig, 5);
    let mut actor = Actor::new(go_like());
    if let Some(record) = rig.takeover {
        actor.remember_takeover(record);
    }
    let seen = rig.follow(&mut actor, T0 + 60_000, 200);
    let (at5, latest) = report(
        "two: a boot drop, another writer's 5, a restart",
        &rig,
        &seen,
    );
    // This database's last commit is 4: a restore to 4 and to the newest state give it.
    let at4 = page_one_at(&rig, RestoreTarget::Txid(tx(4)));
    eprintln!("  restore@4={at4:?}");
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    assert!(
        stopped || (at4, at5, latest) == (Some(4), None, Some(4)),
        "the engine goes on over another writer's 5: at 4 {at4:?}, at 5 {at5:?}, newest {latest:?}"
    );
}
