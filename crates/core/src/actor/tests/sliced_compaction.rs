//! A compaction larger than a tick's bytes goes to the replica a slice a tick, and the engine
//! syncs and uploads the commits made meanwhile.

use std::num::NonZeroU64;

use super::*;

/// A tick's bytes: the level-1 compaction below takes many ticks.
const SLICE: u64 = 16 * 1024;

/// The database's size in pages, every one of them in one level-0 file: more than one read of
/// the merge's input stream holds.
const PAGES: u32 = 3_000;

/// Bytes that do not compress.
fn noise(seed: u32) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64 ^ u64::from(seed);
    (0..PS.bytes())
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()[0]
        })
        .collect()
}

fn newest(rig: &Rig, level: Level) -> Option<u64> {
    Rig::files(&rig.remote, level)
        .iter()
        .map(|f| f.key.range().max().get())
        .max()
}

/// Page `n` of the latest state the replica restores to.
fn restored_page(rig: &Rig, n: u32) -> Vec<u8> {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    sink.published().unwrap().page(n).unwrap().to_vec()
}

/// An engine whose replica holds its first snapshot and a level-0 file of [`PAGES`] pages that
/// do not compress, which level 1 compacts at the next window.
fn before_a_long_compaction() -> (Rig, Actor) {
    let mut config = cfg();
    config.upload.bytes_per_tick = NonZeroU64::new(SLICE).unwrap();
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    rig.follow(&mut actor, T0, 20);
    assert!(newest(&rig, Level::SNAPSHOT).is_some());
    let pages: Vec<_> = (1..=PAGES).map(|n| (pg(n), noise(n))).collect();
    rig.wal.append_tx(&pages, nz(PAGES));
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(newest(&rig, Level::ZERO), actor.staged().map(Txid::get));
    assert_eq!(newest(&rig, Level::ONE), None);
    (rig, actor)
}

fn compacting(actor: &Actor) -> bool {
    matches!(
        &actor.engine.sliced,
        Some(SlicedJob {
            job: Job::Compact(_),
            ..
        })
    )
}

/// The compaction is part-way when a tick ends with its upload open: a commit made then is
/// synced and uploaded between two of its slices, and is on the replica before the compaction's
/// output is. The output covers only the files listed before the commit.
#[test]
fn a_commit_made_during_a_long_compaction_reaches_the_replica_before_it_ends() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    let mut committed = None;
    let mut first = false;
    let mut slices = 0;
    for _ in 0..2_000 {
        let tick = rig.tick(&mut actor, now);
        assert!(
            !matches!(
                tick,
                Tick::Ran {
                    event: Event::Retrying { .. } | Event::Degraded { .. },
                    ..
                }
            ),
            "{tick:?}"
        );
        if newest(&rig, Level::ONE).is_some() {
            break;
        }
        slices += usize::from(compacting(&actor));
        if committed.is_none() && compacting(&actor) && actor.engine.in_flight.sent().is_none() {
            rig.wal
                .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
            committed = actor.staged().map(|txid| txid.get() + 1);
        }
        if committed.is_some() && newest(&rig, Level::ZERO) == committed {
            first = true;
        }
    }
    let committed = committed.expect("no tick ended with the compaction part-way");
    assert!(slices > 8, "{slices} ticks with the compaction part-way");
    assert!(
        first,
        "the commit reached the replica only after the compaction"
    );
    let output = newest(&rig, Level::ONE).expect("the compaction never ended");
    assert!(
        output < committed,
        "the output takes in only what was listed"
    );
    assert_eq!(rig.remote.inner.scratch(), 0, "the upload was committed");
    assert_eq!(restored_page(&rig, PAGES), vec![0x42; PS.bytes()]);
    assert_eq!(restored_page(&rig, 3), noise(3));
}
/// Ticks at `now` until the compaction is part-way and has handed bytes over.
fn part_way(rig: &mut Rig, actor: &mut Actor, now: i64) {
    for _ in 0..100 {
        rig.tick(actor, now);
        let sent = actor.engine.slicing().map_or(0, |s| s.handoff().sent);
        if compacting(actor) && sent > 0 {
            return;
        }
    }
    panic!("the compaction never began");
}

/// Ticks at `now` until level 1 holds a file, at most `ticks` times.
fn until_compacted(rig: &mut Rig, actor: &mut Actor, now: i64, ticks: usize) -> Option<u64> {
    for _ in 0..ticks {
        if let Some(output) = newest(rig, Level::ONE) {
            return Some(output);
        }
        rig.tick(actor, now);
    }
    newest(rig, Level::ONE)
}

/// A drain runs no maintenance: it ends the compaction part-way and aborts its upload, and
/// nothing of it is on the replica.
#[test]
fn a_drain_ends_the_compaction_part_way() {
    let (mut rig, mut actor) = before_a_long_compaction();
    part_way(&mut rig, &mut actor, T0 + 60_000);
    actor.begin_shutdown(ts(T0 + 70_000));
    let ticks = rig.settle(&mut actor, T0 + 60_000);
    assert!(
        matches!(ticks.last(), Some(Tick::Drained { .. })),
        "{ticks:?}"
    );
    assert!(actor.engine.sliced.is_none());
    assert_eq!(newest(&rig, Level::ONE), None);
    assert_eq!(rig.remote.inner.scratch(), 0, "the upload was aborted");
}

/// A slice that fails ends the compaction, its upload aborted; the job runs again from its
/// first page once its level's wait is over.
#[test]
fn a_failed_slice_ends_the_compaction_and_its_retry_starts_again() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    let mut failed = false;
    for _ in 0..50 {
        let tick = rig.tick(&mut actor, now);
        if matches!(event(&tick), Some(Event::Retrying { .. })) {
            failed = true;
            break;
        }
    }
    assert!(failed);
    assert!(actor.engine.sliced.is_none());
    assert_eq!(rig.remote.inner.scratch(), 0, "the upload was aborted");
    assert_eq!(newest(&rig, Level::ONE), None);
    assert!(
        until_compacted(&mut rig, &mut actor, now + 120_000, 2_000).is_some(),
        "the compaction was never retried"
    );
}

/// A compaction whose upload waits for its parts hands nothing over and is no work to tick
/// for; once the parts land the next tick reads on, and the output is written.
#[test]
fn a_compaction_whose_upload_waits_for_its_parts_is_no_slice() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let sent = actor.engine.slicing().map(|s| s.handoff().sent);
    rig.remote.flights.lock().unwrap().extend([Flight::Full; 3]);
    let tick = rig.tick(&mut actor, now);
    assert!(actor.awaits_parts(), "{tick:?}");
    assert_ne!(next_of(&tick), Some(Next::Now), "{tick:?}");
    assert_eq!(actor.engine.slicing().map(|s| s.handoff().sent), sent);
    assert!(
        until_compacted(&mut rig, &mut actor, now, 2_000).is_some(),
        "a compaction that waited for its parts was never written"
    );
}

/// A compaction holds no read of the database, so the engine's checkpoints run while it is
/// part-way, as Go's do.
#[test]
fn checkpoints_run_while_a_compaction_is_part_way() {
    let (mut rig, mut actor) = before_a_long_compaction();
    actor.kept.cfg.checkpoint.min_pages = Some(nz(1));
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let before = rig.ck.calls().len();
    rig.wal
        .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
    let mut checkpointed = false;
    for _ in 0..50 {
        let tick = rig.tick(&mut actor, now);
        checkpointed |= matches!(event(&tick), Some(Event::Checkpointed { .. }));
        if checkpointed || !compacting(&actor) {
            break;
        }
    }
    assert!(
        checkpointed,
        "no checkpoint while the compaction was part-way"
    );
    assert!(compacting(&actor), "the compaction ended first");
    assert!(rig.ck.calls().len() > before);
}

/// The last slice hands over the file's tail and then finds parts still in flight: it waits
/// to publish, but it handed bytes over, so it is the tick's unit and nothing else runs in it.
#[test]
fn a_slice_that_hands_bytes_over_before_it_waits_is_the_ticks_unit() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let mut seen = false;
    for _ in 0..2_000 {
        if newest(&rig, Level::ONE).is_some() {
            break;
        }
        let before = actor.engine.slicing().map(|s| s.handoff().sent);
        // The slice's first question about its parts finds room; any after it, a part.
        rig.remote
            .flights
            .lock()
            .unwrap()
            .extend([Flight::Idle, Flight::Full]);
        let tick = rig.tick(&mut actor, now);
        rig.remote.flights.lock().unwrap().clear();
        let Some(sliced) = actor.engine.slicing() else {
            continue;
        };
        if sliced.handoff().waits && Some(sliced.handoff().sent) != before {
            assert_eq!(
                event(&tick),
                Some(&Event::Sending {
                    bytes: sliced.handoff().sent
                }),
                "{tick:?}"
            );
            seen = true;
        }
    }
    assert!(seen, "no slice waited after handing bytes over");
    assert!(
        newest(&rig, Level::ONE).is_some(),
        "the compaction never ended"
    );
}

/// A merge that reads staged copies keeps them: the staging prune waits until it ends.
#[test]
fn the_staging_prune_waits_for_a_merge_reading_staged_copies() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let reads_staging = |actor: &Actor| matches!(actor.engine.slicing(), Some(Sliced::Merge(m)) if m.reads_staging());
    assert!(reads_staging(&actor));
    // As if level 1 already held the newest staged file and no prune had run since: the files
    // below it may go, but for the merge reading them.
    actor.engine.maintain.level_one = actor.staged();
    actor.engine.pruned = None;
    assert_eq!(actor.prune_ready(ts(now)), None);
    block_on(actor.end_sliced());
    assert!(actor.prune_ready(ts(now)).is_some());
}

/// A staged copy that goes missing part-way starts the merge again from the replica's copies,
/// its first upload aborted; the output is written all the same.
#[test]
fn a_staged_copy_lost_part_way_starts_the_merge_again_from_the_replica() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    rig.tick(&mut actor, now);
    let reads_staging = |actor: &Actor| matches!(actor.engine.slicing(), Some(Sliced::Merge(m)) if m.reads_staging());
    assert!(reads_staging(&actor));
    let sent = actor.engine.slicing().map(|s| s.handoff().sent);
    assert!(sent > Some(0));
    let key = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.key)
        .max()
        .unwrap();
    rig.staging
        .inner
        .inject_failure(StoreOp::Read, StoreError::NotFound { key });
    // The slices hand over what the merge holds before the next read meets the loss.
    for _ in 0..100 {
        rig.tick(&mut actor, now);
        if !reads_staging(&actor) {
            break;
        }
    }
    assert!(compacting(&actor), "the merge ended");
    assert!(!reads_staging(&actor));
    assert!(actor.engine.slicing().map(|s| s.handoff().sent) < sent);
    assert!(until_compacted(&mut rig, &mut actor, now, 2_000).is_some());
    assert_eq!(
        rig.remote.inner.scratch(),
        0,
        "the first upload was aborted"
    );
    assert_eq!(restored_page(&rig, 3), noise(3));
}

/// A small file that goes up whole in one tick while a compaction is part-way counts among the
/// slices ahead of the WAL step, as a slice of a larger file does: with a commit before every
/// tick, no more than a share of ticks in a row send before one does anything else.
#[test]
fn a_file_put_whole_beside_a_compaction_counts_ahead_of_the_wal_step() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let (mut ahead, mut uploads) = (0, 0);
    for n in 0..200_u8 {
        rig.wal
            .append_tx(&[(pg(PAGES), vec![n; PS.bytes()])], nz(PAGES));
        let tick = rig.tick(&mut actor, now);
        if !compacting(&actor) {
            break;
        }
        match event(&tick) {
            Some(Event::Sending { .. }) => ahead += 1,
            Some(Event::Uploaded(_)) => {
                ahead += 1;
                uploads += 1;
            }
            _ => ahead = 0,
        }
        assert!(ahead <= state::FAIR_SHARE, "{ahead} ticks in a row sent");
    }
    assert!(uploads > 1, "no file went up beside the compaction");
}
/// A compaction's slice leaves the turn flag set for as long as the compaction is part-way, and
/// the flag is false once it has ended.
#[test]
fn a_compactions_slice_sets_the_turn_flag_and_its_end_drops_it() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let mut slices = 0;
    for _ in 0..2_000 {
        let tick = rig.tick(&mut actor, T0 + 60_000);
        if !compacting(&actor) {
            assert!(!went_last(&actor), "{tick:?}");
            if newest(&rig, Level::ONE).is_some() {
                assert!(slices > 8, "{slices} slices");
                return;
            }
            continue;
        }
        slices += 1;
        assert!(
            matches!(event(&tick), Some(Event::Sending { .. })),
            "{tick:?}"
        );
        assert!(went_last(&actor), "{tick:?}");
    }
    panic!("the compaction never ended");
}

/// A tick that asked the store for a job part-way is never reported idle, however it ended: a
/// slice that read inputs and then found its upload's parts in the way sent nothing and still
/// spent the tick (an idle tick is the one that asks the store nothing).
#[test]
fn a_tick_that_asked_the_store_for_a_compaction_is_not_idle() {
    let (mut rig, mut actor) = before_a_long_compaction();
    let now = T0 + 60_000;
    part_way(&mut rig, &mut actor, now);
    let mut asked_and_sent_nothing = 0;
    for n in 0..2_000 {
        if !compacting(&actor) {
            break;
        }
        // After a send the parts are in the way once more; a tick after one that waited finds
        // them in the way, then clear.
        let script: &[Flight] = if !actor.awaits_parts() && n % 4 < 2 {
            &[Flight::Idle, Flight::Full, Flight::Full, Flight::Full]
        } else if n % 2 == 0 {
            &[Flight::Full; 4]
        } else {
            &[]
        };
        rig.remote.flights.lock().unwrap().extend(script);
        let (calls, sent) = (store_calls(&rig), handed(&actor));
        let tick = rig.tick(&mut actor, now);
        rig.remote.flights.lock().unwrap().clear();
        if store_calls(&rig) > calls {
            assert_ne!(event(&tick), Some(&Event::Idle), "{tick:?}");
            asked_and_sent_nothing += usize::from(handed(&actor) == sent);
        }
    }
    assert!(
        asked_and_sent_nothing > 0,
        "no tick asked the store and sent nothing"
    );
}

/// Simulator seed 0x4bb59f6e2f3cf022: a small merge whose output was all sent, create-only, and
/// waits for its last part when the store refuses create-only writes. The next slice aborts the
/// output, reads the inputs again, begins it as a replace and sends the same bytes: that tick
/// asked the store for reads, a begin and a part, and is not idle (docs/decisions/D479.md).
#[test]
fn a_merge_begun_again_as_a_replace_that_sends_what_it_sent_is_not_idle() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    rig.follow(&mut actor, T0, 20);
    let pages: Vec<_> = (1..=3).map(|n| (pg(n), noise(n))).collect();
    rig.wal.append_tx(&pages, nz(3));
    rig.settle(&mut actor, T0 + 1);
    let now = T0 + 60_000;
    // The first output is sent whole and its last part is in the way.
    for _ in 0..100 {
        rig.remote
            .flights
            .lock()
            .unwrap()
            .extend([Flight::Idle, Flight::Full, Flight::Full]);
        rig.tick(&mut actor, now);
        rig.remote.flights.lock().unwrap().clear();
        if compacting(&actor) && actor.awaits_parts() {
            break;
        }
    }
    assert!(compacting(&actor) && actor.awaits_parts());
    let (calls, sent) = (store_calls(&rig), handed(&actor));
    assert!(sent > Some(0), "the refused output sent its bytes");
    actor.kept.create_only.upload_refused(ts(now));
    // The parts are answered, so the output begins again, and its last part is in the way again.
    rig.remote.flights.lock().unwrap().extend([
        Flight::Idle,
        Flight::Idle,
        Flight::Full,
        Flight::Full,
        Flight::Full,
    ]);
    let tick = rig.tick(&mut actor, now);
    assert!(compacting(&actor), "{tick:?}");
    assert!(store_calls(&rig) > calls, "{tick:?}");
    // The output sent again what the refused one had sent: the counts are equal, which is
    // what once made the tick read as one that handed nothing over.
    assert_eq!(handed(&actor), sent, "{tick:?}");
    assert_ne!(event(&tick), Some(&Event::Idle), "{tick:?}");
}

/// An engine whose replica holds its first snapshot and a level-0 file of exactly one read
/// window of staging (128 KiB): its merge reads it whole in one request, and learns that it
/// ended only from a second that returns no bytes.
fn before_a_compaction_whose_input_fills_its_window() -> (Rig, Actor) {
    let mut config = cfg();
    config.upload.bytes_per_tick = NonZeroU64::new(SLICE).unwrap();
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    rig.settle(&mut actor, T0);
    rig.follow(&mut actor, T0, 20);
    // Found by search: 246 pages that do not compress and one that does, in part, make the
    // file 131072 bytes.
    let mut pages: Vec<_> = (1..=246).map(|n| (pg(n), noise(n))).collect();
    let mut last = noise(247);
    last.iter_mut().skip(195).for_each(|byte| *byte = 0);
    pages.push((pg(247), last));
    rig.wal.append_tx(&pages, nz(247));
    rig.settle(&mut actor, T0 + 1);
    let size = Rig::files(&rig.remote, Level::ZERO)
        .iter()
        .map(|f| f.size)
        .max();
    assert_eq!(size, Some(131_072), "the input is one window");
    (rig, actor)
}

/// A merge whose input ends on its read window's edge reads once more, for no bytes, to learn
/// it: a slice that does so and then finds its upload's parts in the way asked the store and is
/// not idle, though it raised no count of bytes read.
#[test]
fn a_read_that_returns_no_bytes_is_a_request_that_ends_an_idle_tick() {
    let (mut rig, mut actor) = before_a_compaction_whose_input_fills_its_window();
    let now = T0 + 60_000;
    let mut asked_and_sent_nothing = 0;
    for n in 0..200 {
        if newest(&rig, Level::ONE).is_some() {
            break;
        }
        let script: &[Flight] = if n < 4 || n % 2 == 0 {
            &[Flight::Full; 4]
        } else {
            &[]
        };
        rig.remote.flights.lock().unwrap().extend(script);
        let (calls, sent) = (store_calls(&rig), handed(&actor));
        let tick = rig.tick(&mut actor, now);
        rig.remote.flights.lock().unwrap().clear();
        if compacting(&actor) && store_calls(&rig) > calls {
            assert_ne!(event(&tick), Some(&Event::Idle), "{tick:?}");
            asked_and_sent_nothing += usize::from(handed(&actor) == sent);
        }
    }
    assert!(asked_and_sent_nothing > 0, "no tick asked and sent nothing");
}
