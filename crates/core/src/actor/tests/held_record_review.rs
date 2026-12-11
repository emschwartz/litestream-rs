//! Another writer's file at an id this engine took as its own by an id range alone: a takeover
//! record, or the ids the ledger took before a put. Each scenario prints every event, whether the
//! engine stops, what the replica holds and what a restore gives, then asserts the engine either
//! stops or leaves a replica whose restores give this database's pages (issue 754).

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
fn maintenance_stops_for_another_writers_file_seen_during_an_upload() {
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
fn a_refused_put_over_another_writers_file_at_a_covered_id_never_takes_it_as_own() {
    no_listing_before_the_engines_five_is_staged(false);
}

/// The same, with the record through 5 written by a boot's drop of the staged 4 and the working
/// folder put back from a backup that still staged 4.
#[test]
fn a_boot_drops_record_never_makes_another_writers_file_own() {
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
fn another_writers_file_at_a_parked_bridges_id_is_seen_under_a_reset_index() {
    settles_or_stops("three: another writer's 7 under a reset index", 7);
}

#[test]
fn another_writers_file_at_the_id_in_doubt_is_seen_under_a_reset_index() {
    settles_or_stops("three: another writer's 6 under a reset index", 6);
}

/// Claim (2) with no operator step: the boot that drops the staged 4 (read unreadable twice, a
/// record through 5 kept) goes on itself, with another writer's 5-5 already on the replica.
#[test]
fn another_writers_file_there_before_a_boot_drop_stops_the_boot() {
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
fn a_boot_never_takes_another_writers_tip_as_own_on_a_boot_drops_record() {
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
/// Another writer's file under `key(min, max)`, filling page 1 with `0xee`.
fn put_foreign_range(rig: &Rig, min: u64, max: u64) {
    use lsr_ltx::{Encoder, Header, HeaderFields};
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: PS,
        commit: 3,
        txids: TxidRange::new(tx(min), tx(max)).unwrap(),
        timestamp: ts(T0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    encoder.write_page(pg(1), &vec![0xee; PS.bytes()]).unwrap();
    encoder.write_page(pg(2), &vec![0xee; PS.bytes()]).unwrap();
    let bytes = encoder.finish(None).unwrap().0;
    put_remote(rig, key(min, max), &bytes);
}

/// Page 2's first byte of the newest restore. This engine's commits write page 1 only, so page 2
/// is the same in every state of its own; another writer's files here fill it with `0xee`.
fn page_two_latest(rig: &Rig) -> Option<u8> {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .ok()?;
    sink.published()?.page(2).map(|page| page[0])
}

fn stopped_or_restores_own(name: &str, rig: &Rig, seen: &[Tick], own: u8) {
    let (at5, latest) = report(name, rig, seen);
    let at4 = page_one_at(rig, RestoreTarget::Txid(tx(4)));
    let two = page_two_latest(rig);
    eprintln!("  restore@4={at4:?} page2@latest={two:?}");
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    let foreign = Some(0xee);
    assert!(
        stopped || (latest == Some(own) && two != foreign && at4 != foreign && at5 != foreign),
        "the engine goes on over another writer's file: at 4 {at4:?}, at 5 {at5:?}, newest {latest:?}, newest page 2 {two:?}"
    );
}

/// Staging is lost over a replica at 3, so the next file is the bridge 4-5, and the engine writes
/// its takeover record through 5 before it stages the bridge (`Actor::vouch_bridge`). The process
/// dies in between: nothing of this engine's was staged or sent at 4 or 5. Another writer then
/// puts 4 and 5, and a restart hands the record back.
///
/// On origin/main the boot takes 4 and 5 as its own on the record alone, puts 8 and compacts
/// 4-8: until the compaction, a restore to 4 gives another writer's pages.
#[test]
fn a_crash_between_the_bridges_record_and_its_stage_never_makes_another_writers_files_own() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.staging = Counting::default();
    let mut earlier = Actor::new(go_like());
    let mut wanted = false;
    for _ in 0..10 {
        let tick = tick_without_the_driver(&mut rig, &mut earlier, T0 + 1);
        if let Some(Event::TakeoverWanted(record)) = event(&tick) {
            // The driver writes the record and the process dies before the next tick stages.
            rig.takeover = Some(*record);
            wanted = true;
            break;
        }
    }
    drop(earlier);
    assert!(wanted, "the bridge's record was never asked for");
    assert_eq!(rig.takeover, Some(TakeoverRecord::through(tx(5))));
    assert!(
        ranges(&rig.staging).iter().all(|(_, max)| *max <= 3),
        "{:?}",
        ranges(&rig.staging)
    );
    super::second_writer::put_foreign(&rig, 4);
    super::second_writer::put_foreign(&rig, 5);
    let mut actor = Actor::new(go_like());
    actor.remember_takeover(rig.takeover.unwrap());
    stopped_or_never_restores_foreign(
        "a crash between the bridge's record and its stage",
        &mut rig,
        &mut actor,
        T0 + 2,
    );
}

/// One process: staging is lost over a replica at 3, the engine takes 4 and 5 into its ledger
/// and stages the bridge 4-5, and another writer's two-id file 4-5 wins the create race. The
/// engine's put is refused, and the relist shows other bytes under the key.
///
/// On origin/main the divergence check passes the key on the ledger's ids (`reach.vouches`),
/// drops the staged bridge and snapshots at 6 over it: a restore to 5 gives another writer's
/// pages until a compaction folds 4-5 away.
#[test]
fn another_writers_file_that_wins_the_bridges_create_race_is_never_taken_as_own() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.staging = Counting::default();
    let mut actor = Actor::new(go_like());
    let mut seen = Vec::new();
    for _ in 0..10 {
        let tick = rig.tick(&mut actor, T0 + 1);
        let staged = matches!(event(&tick), Some(Event::Synced { files: 1 }));
        seen.push(tick);
        if staged {
            break;
        }
    }
    assert!(
        ranges(&rig.staging).contains(&(4, 5)),
        "{:?} {seen:?}",
        ranges(&rig.staging)
    );
    put_foreign_range(&rig, 4, 5);
    drop(seen);
    stopped_or_never_restores_foreign(
        "another writer wins the bridge's create race",
        &mut rig,
        &mut actor,
        T0 + 1,
    );
}

/// One process: staging is lost over a replica at 3, the engine takes 4 and 5 into its ledger
/// and stages the bridge 4-5 while uploads are refused; the staged bridge is then lost before
/// any put, and another writer puts 4. The uploader's listing finds a verifying 4 at an id its
/// ledger vouches for, with no staged copy under the key.
///
/// On origin/main the engine takes 4 as its own and snapshots at 6 over it: a restore to 4 gives
/// another writer's pages until a compaction folds 4-6 together.
#[test]
fn a_listing_never_confirms_another_writers_file_at_a_vouched_id_with_no_staged_copy() {
    let (mut rig, actor) = caught_up();
    drop(actor);
    rig.staging = Counting::default();
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    let mut actor = Actor::new(go_like());
    let mut seen = Vec::new();
    for _ in 0..10 {
        let tick = rig.tick(&mut actor, T0 + 1);
        let staged = matches!(event(&tick), Some(Event::Synced { files: 1 }));
        seen.push(tick);
        if staged {
            break;
        }
    }
    assert!(
        ranges(&rig.staging).contains(&(4, 5)),
        "{:?} {seen:?}",
        ranges(&rig.staging)
    );
    let lost: Vec<FileKey> = Rig::files(&rig.staging, Level::ZERO)
        .iter()
        .map(|info| info.key)
        .filter(|key| key.range().max().get() > 3)
        .collect();
    block_on(rig.staging.inner.delete(&lost)).unwrap();
    put_foreign_range(&rig, 4, 4);
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    drop(seen);
    stopped_or_never_restores_foreign(
        "a listing over a vouched id with no staged copy",
        &mut rig,
        &mut actor,
        T0 + 2,
    );
}

/// The boot drops a staged file that does not chain to the replica's tip and then takes the
/// replica's object under the same key as the tip by its existence alone (`boot_staged`, a read,
/// not a compare). Here that object is another writer's, torn. The claim is that the engine
/// builds on it. It does not use its pages: the confirmed id only keeps the id from being reused,
/// and the next file is a whole snapshot above it. So the newest restore is this database's; a
/// restore to the torn id fails with an error, as it would for the engine's own torn file.
#[test]
fn a_boot_that_keeps_a_key_by_existence_builds_no_page_on_another_writers_object() {
    let (mut rig, mut actor) = caught_up();
    commit_and_settle(&mut rig, &mut actor, 2, T0 + 1);
    commit_and_settle(&mut rig, &mut actor, 3, T0 + 1);
    drop(actor);
    assert_eq!(staged(&rig), vec![4, 5]);
    super::second_writer::put_foreign(&rig, 5);
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let mut torn = block_on(rig.remote.inner.read(&key(5, 5), 0, all)).unwrap();
    torn.truncate(torn.len() / 2);
    put_remote(&rig, key(5, 5), &torn);
    // Staged 4 relabelled as 5: a whole file that does not chain to the replica's 4.
    let four = block_on(rig.staging.inner.read(&key(4, 4), 0, all)).unwrap();
    super::witness::put_l0(&rig.staging.inner, 5, &super::witness::relabelled(&four, 5));
    let mut actor = Actor::new(go_like());
    let seen = rig.follow(&mut actor, T0 + 2, 200);
    let _ = report("a boot keeps a key by existence alone", &rig, &seen);
    // The next file is a whole snapshot above the kept key (the bridge 6-7), and a restore to 4
    // gives this database's state there.
    assert!(
        ranges(&rig.remote).contains(&(6, 7)),
        "{:?}",
        ranges(&rig.remote)
    );
    assert_eq!(page_one_at(&rig, RestoreTarget::Txid(tx(4))), Some(2));
}

/// One tick with no driver behind it: a takeover the actor asks for is returned, not written
/// and ticked past as `Rig::tick` does, so a test can end the process between the two.
fn tick_without_the_driver(rig: &mut Rig, actor: &mut Actor, now: i64) -> Tick {
    let env = Env {
        wal: &mut rig.wal,
        db: &mut rig.db,
        ck: &mut rig.ck,
        staging: &rig.staging,
        remote: &rig.remote,
        clock: &FakeClock::new(ts(now)),
        notice: &mut |_| {},
    };
    block_on(actor.tick(env, ts(now)))
}

/// `Rig::follow`, restoring to 4 and to 5 after every tick once the engine has put a file of its
/// own: a chain this engine extends that restores another writer's page 1 or page 2 at an id
/// below its own put is a wrong history, even if a later snapshot or compaction hides it from the
/// newest restore. Returns the ticks and the first such restore (its id and tick number).
fn follow_watching(
    rig: &mut Rig,
    actor: &mut Actor,
    now: i64,
) -> (Vec<Tick>, Option<(u64, usize)>) {
    let mut seen = Vec::new();
    let mut wrong = None;
    let mut built = false;
    let mut now = now;
    for at in 0..200 {
        let tick = rig.tick(actor, now);
        let next = match &tick {
            Tick::Ran { next, .. } => *next,
            Tick::Stopped(_) | Tick::Drained { .. } | Tick::DeadlineReached(_) => Next::OnWalChange,
        };
        let put = matches!(event(&tick), Some(Event::Uploaded(_)));
        seen.push(tick);
        built = built || put;
        for id in [4, 5].into_iter().filter(|_| built) {
            let sink = MemSink::new();
            let pages = block_on(restore(
                &rig.remote.inner,
                RestoreTarget::Txid(tx(id)),
                sink.clone(),
            ))
            .ok()
            .and_then(|_| sink.published())
            .map(|db| [db.page(1).map(|p| p[0]), db.page(2).map(|p| p[0])]);
            if wrong.is_none() && pages.is_some_and(|pages| pages.contains(&Some(0xee))) {
                wrong = Some((id, at));
            }
        }
        match next {
            Next::Now => {}
            Next::At(when) => now = now.max(when.unix_millis()),
            Next::OnWalChange => break,
        }
    }
    (seen, wrong)
}

fn stopped_or_never_restores_foreign(name: &str, rig: &mut Rig, actor: &mut Actor, now: i64) {
    let (seen, wrong) = follow_watching(rig, actor, now);
    let _ = report(name, rig, &seen);
    eprintln!("  first restore of another writer's page: {wrong:?}");
    let stopped = seen.iter().any(|tick| matches!(tick, Tick::Stopped(_)));
    assert!(
        stopped || wrong.is_none(),
        "the engine goes on while a restore to {wrong:?} (id, tick) gives another writer's page"
    );
    stopped_or_restores_own(name, rig, &seen, 1);
}
