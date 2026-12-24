//! A level-9 snapshot larger than a tick's bytes goes to the replica a slice a tick, and the
//! engine syncs and uploads the commits made meanwhile.

use std::num::NonZeroU64;

use super::rejected_snapshot::before_first_snapshot_with;
use super::*;

/// A tick's bytes: the snapshot of the database below takes some forty ticks, and the
/// encoder's buffer (256 KiB) holds a part of it only.
const SLICE: u64 = 16 * 1024;

/// The database's size in pages; the last two are read from the database file.
const PAGES: u32 = 1_202;

/// Bytes that do not compress.
fn noise(seed: u64) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64 ^ seed;
    (0..PS.bytes())
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_be_bytes()[0]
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

/// An engine whose next listing plans a snapshot read from the database, of a database of
/// [`PAGES`] pages: all but the last two from WAL frames that do not compress, those from the
/// database file. Every staged file is on the replica.
fn before_a_long_snapshot() -> (Rig, Actor) {
    let mut config = cfg();
    config.upload.bytes_per_tick = NonZeroU64::new(SLICE).unwrap();
    let (mut rig, mut actor) = before_first_snapshot_with(config);
    actor.engine.maintain.state.refuse_seed();
    rig.db.set_page_count(PAGES);
    for n in [PAGES - 1, PAGES] {
        rig.db.write_page(pg(n), &vec![0xD0; PS.bytes()]);
    }
    let pages: Vec<_> = (1..PAGES - 1)
        .map(|n| (pg(n), noise(u64::from(n))))
        .collect();
    rig.wal.append_tx(&pages, nz(PAGES));
    let staged = actor.staged().map(Txid::get);
    for _ in 0..200 {
        // Maintenance gets no turn ahead of this upload: the snapshot begins once it is up.
        actor.engine.maintain.passed_over = 0;
        let newer = staged.is_some() && actor.staged().map(Txid::get) > staged;
        if newer && newest(&rig, Level::ZERO) == actor.staged().map(Txid::get) {
            return (rig, actor);
        }
        rig.tick(&mut actor, T0);
    }
    panic!("the database's pages never reached the replica");
}

/// The snapshot is part-way when a tick ends sending with no staged file in flight: a commit
/// made then is synced and uploaded between two of the snapshot's slices,
/// and is on the replica before the snapshot is. The last page of that commit is one the snapshot
/// reads from the database file: the sync records its new checksum, and the snapshot still
/// checks the file's older page against the one the table held when it began.
#[test]
fn a_commit_made_during_a_long_snapshot_reaches_the_replica_before_it_ends() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    assert_eq!(newest(&rig, Level::SNAPSHOT), None);
    let mut committed = None;
    let mut first = false;
    for _ in 0..1_000 {
        let tick = rig.tick(&mut actor, T0);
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
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
        let sending = matches!(event(&tick), Some(Event::Sending { .. }));
        if committed.is_none() && sending && actor.engine.in_flight.sent().is_none() {
            rig.wal
                .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
            committed = actor.staged().map(|txid| txid.get() + 1);
        }
        if committed.is_some() && newest(&rig, Level::ZERO) == committed {
            first = true;
        }
    }
    let committed = committed.expect("no tick ended with the snapshot part-way");
    assert!(
        first,
        "the commit reached the replica only after the snapshot"
    );
    let snapshot = newest(&rig, Level::SNAPSHOT).expect("the snapshot was never written");
    assert!(
        snapshot < committed,
        "the snapshot is of the database before the commit"
    );
    assert_eq!(restored_page(&rig, PAGES), vec![0x42; PS.bytes()]);
    assert_eq!(restored_page(&rig, 3), noise(3));
}
/// An engine whose snapshot job just staged a commit in its own sync step, and the replica
/// refuses every upload from here on.
fn refused_after_the_snapshots_step() -> (Rig, Actor) {
    let (mut rig, mut actor) = before_first_snapshot_with(ActorConfig {
        sync_interval: Duration::from_secs(1),
        ..cfg()
    });
    actor.engine.maintain.state.refuse_seed();
    // The sync interval holds the WAL step, so the snapshot's own step stages this commit.
    actor.engine.synced_at = Some(ts(T0));
    rig.commit(9);
    assert_eq!(
        event(&rig.tick(&mut actor, T0)),
        Some(&Event::Synced { files: 1 })
    );
    assert!(actor.staged() > actor.replicated());
    rig.remote.refuse_uploads.store(true, Ordering::SeqCst);
    (rig, actor)
}

/// A snapshot whose own step staged a commit is published only once the replica holds that commit
/// at level 0, also when its upload fails until maintenance has its turn ahead of it. A level-9
/// file above the newest level-0 file would have a boot after a crash take the staged files below
/// it for sent, and their restore points would be gone.
#[test]
fn a_snapshot_is_never_published_above_the_newest_uploaded_file() {
    let (mut rig, mut actor) = refused_after_the_snapshots_step();
    let step = actor.staged().map(Txid::get);
    let mut now = T0;
    while !actor.fair_turn() {
        let tick = rig.tick(&mut actor, now);
        assert_eq!(newest(&rig, Level::SNAPSHOT), None, "{tick:?}");
        if let Some(Next::At(at)) = next_of(&tick) {
            now = now.max(at.unix_millis());
        }
    }
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    for _ in 0..50 {
        let tick = rig.tick(&mut actor, now);
        assert!(
            newest(&rig, Level::SNAPSHOT) <= newest(&rig, Level::ZERO),
            "{tick:?}"
        );
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
    }
    assert_eq!(newest(&rig, Level::SNAPSHOT), step);
}

/// [`refused_after_the_snapshots_step`], and the snapshot has read the whole database: only the
/// upload of its last transaction keeps it from its commit.
fn held_snapshot() -> (Rig, Actor) {
    let (mut rig, mut actor) = refused_after_the_snapshots_step();
    for _ in 0..10 {
        if actor.engine.snapshot_held() {
            return (rig, actor);
        }
        rig.tick(&mut actor, T0);
    }
    panic!("the snapshot was never whole");
}

/// Ticks from `now` on, at the engine's own wakes, until the replica holds a snapshot.
fn until_a_snapshot(rig: &mut Rig, actor: &mut Actor, mut now: i64) {
    for _ in 0..200 {
        if newest(rig, Level::SNAPSHOT).is_some() {
            return;
        }
        now = match next_of(&rig.tick(actor, now)) {
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::Now | Next::OnWalChange) | None => now,
        };
    }
    panic!("the replica never held a snapshot");
}

/// A snapshot that waits for its last transaction's upload is no work to tick for: the engine
/// sleeps out the upload's wait, and the store gets no request for it meanwhile.
#[test]
fn a_snapshot_that_waits_for_an_upload_is_no_slice() {
    let (mut rig, mut actor) = held_snapshot();
    rig.settle(&mut actor, T0);
    let made = rig.remote.requests_made();
    for _ in 0..5 {
        let tick = rig.tick(&mut actor, T0);
        assert_eq!(event(&tick), Some(&Event::Idle));
        assert!(matches!(next_of(&tick), Some(Next::At(_))), "{tick:?}");
    }
    assert_eq!(rig.remote.requests_made(), made);
    assert!(actor.engine.snapshot_held());
}

/// The wait can last as long as a store outage, and the snapshot reads nothing in it, so the
/// engine's checkpoints go on: the WAL does not grow for the length of the outage. One copies a
/// later commit over the pages the snapshot read, and the snapshot published after it still
/// holds them as they were.
#[test]
fn a_snapshot_that_waits_for_an_upload_holds_no_checkpoint_back() {
    let (mut rig, mut actor) = held_snapshot();
    let end = actor.staged().unwrap();
    actor.kept.cfg.checkpoint.min_pages = NonZeroU32::new(1);
    let calls = rig.ck.calls().len();
    // Not page 1: the fake checkpointer's bump frame empties it.
    let later = [2, 3].map(|n| (pg(n), vec![10; PS.bytes()]));
    rig.wal.append_tx(&later, nz(3));
    rig.settle(&mut actor, T0 + 2_000);
    assert!(rig.ck.calls().len() > calls);
    let mut page = vec![0; PS.bytes()];
    rig.db.read_page(pg(2), &mut page).unwrap();
    assert_eq!(page, vec![10; PS.bytes()], "the checkpoint copied nothing");
    assert!(actor.engine.snapshot_held());

    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    until_a_snapshot(&mut rig, &mut actor, T0 + 2_000);
    assert_eq!(newest(&rig, Level::SNAPSHOT), Some(end.get()));
    let fills = |target| {
        let sink = MemSink::new();
        block_on(restore(&rig.remote.inner, target, sink.clone())).unwrap();
        let db = sink.published().unwrap();
        [1, 2, 3].map(|n| {
            let page = db.page(n).unwrap();
            assert!(page.iter().all(|byte| *byte == page[0]), "page {n} is torn");
            page[0]
        })
    };
    assert_eq!(fills(RestoreTarget::Txid(end)), [9, 2, 3]);
    assert_eq!(fills(RestoreTarget::Latest)[1..], [10, 10]);
}

/// A snapshot closes the window it began in, also when it waits for its last transaction's upload
/// until that window is over: the new day still gets a snapshot of its own.
#[test]
fn a_snapshot_held_across_a_windows_start_leaves_that_window_open() {
    const DAY: i64 = 86_400_000;
    let (mut rig, mut actor) = held_snapshot();
    let end = actor.staged().map(Txid::get);
    let midnight = (T0 / DAY + 1) * DAY;
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    until_a_snapshot(&mut rig, &mut actor, midnight + 1);
    assert_eq!(newest(&rig, Level::SNAPSHOT), end);
    rig.commit(10);
    rig.follow(&mut actor, midnight + 60_000, 200);
    let next = Rig::files(&rig.remote, Level::SNAPSHOT)
        .into_iter()
        .find(|file| Some(file.key.range().max().get()) > end)
        .expect("no snapshot for the new day");
    assert!(next.listed_at().at() < ts(midnight + DAY), "{next:?}");
}

/// The staged file a waiting snapshot ends at does not read back, so it is dropped and its id
/// goes to another file: the snapshot goes with it, and the one published later is of what the
/// replica holds.
#[test]
fn a_snapshot_ends_with_the_staged_file_it_waits_for() {
    let (mut rig, mut actor) = held_snapshot();
    let lost = actor.staged().unwrap();
    block_on(rig.staging.inner.delete(&[FileKey::staged(lost)])).unwrap();
    rig.remote.refuse_uploads.store(false, Ordering::SeqCst);
    let mut now = T0;
    let mut dropped = false;
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        if matches!(event(&tick), Some(Event::Resnapshot(_))) {
            assert!(actor.engine.sliced.is_none(), "{tick:?}");
            assert_eq!(newest(&rig, Level::SNAPSHOT), None);
            dropped = true;
        }
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
        now = match next_of(&tick) {
            Some(Next::At(at)) => now.max(at.unix_millis()),
            Some(Next::Now | Next::OnWalChange) | None => now + 1,
        };
    }
    assert!(dropped, "the lost file was never dropped");
    assert_eq!(
        newest(&rig, Level::SNAPSHOT),
        actor.replicated().map(Txid::get)
    );
    assert_eq!(restored_page(&rig, 1), vec![9; PS.bytes()]);
}

/// The byte cap cuts the snapshot's own step short, so it proves nothing: the rest is staged and
/// uploaded, and the snapshot is taken after one wait, at what the replica then holds.
#[test]
fn a_snapshot_whose_step_the_byte_cap_cuts_short_is_taken_after_a_wait() {
    let (mut rig, mut actor) = before_first_snapshot_with(ActorConfig {
        sync_interval: Duration::from_secs(1),
        sync: SyncConfig {
            cap: NonZeroU64::new(1),
        },
        ..cfg()
    });
    actor.engine.maintain.state.refuse_seed();
    // The sync interval holds the WAL step, so the snapshot's own step stages the first of these.
    actor.engine.synced_at = Some(ts(T0));
    for n in 9..12 {
        rig.commit(n);
    }
    assert_eq!(
        event(&rig.tick(&mut actor, T0)),
        Some(&Event::Synced { files: 1 })
    );
    assert!(actor.engine.sliced.is_none());
    rig.settle(&mut actor, T0 + 1);
    assert_eq!(newest(&rig, Level::SNAPSHOT), None);
    assert_eq!(newest(&rig, Level::ZERO), actor.staged().map(Txid::get));
    until_a_snapshot(&mut rig, &mut actor, T0 + 1);
    assert_eq!(newest(&rig, Level::SNAPSHOT), newest(&rig, Level::ZERO));
    assert_eq!(restored_page(&rig, 1), vec![11; PS.bytes()]);
}

/// Ticks until the snapshot is part-way: a tick that ends sending with no staged file in
/// flight.
fn part_way(rig: &mut Rig, actor: &mut Actor) {
    for _ in 0..50 {
        let tick = rig.tick(actor, T0);
        if matches!(event(&tick), Some(Event::Sending { .. })) && actor.engine.sliced.is_some() {
            return;
        }
    }
    panic!("the snapshot never began");
}

/// A snapshot closes the window it began in: one begun before midnight and finished after it
/// leaves the new day to that day's snapshot.
#[test]
fn a_snapshot_that_ends_in_the_next_window_leaves_that_window_open() {
    const MIDNIGHT: i64 = 86_400_000;
    let (mut rig, mut actor) = before_a_long_snapshot();
    // The levels' merges, sliced too, come first.
    for _ in 0..500 {
        rig.tick(&mut actor, MIDNIGHT - 1);
        if actor.engine.slicing().is_some_and(Sliced::reads_database) {
            break;
        }
    }
    assert!(actor.engine.slicing().is_some_and(Sliced::reads_database));
    for _ in 0..500 {
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
        rig.tick(&mut actor, MIDNIGHT + 1);
    }
    let began = newest(&rig, Level::SNAPSHOT).expect("the snapshot was never written");
    rig.wal
        .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
    rig.follow(&mut actor, MIDNIGHT + 60_000, 200);
    let next = Rig::files(&rig.remote, Level::SNAPSHOT)
        .into_iter()
        .find(|file| file.key.range().max().get() > began)
        .expect("no snapshot for the new day");
    assert!(next.listed_at().at() < ts(2 * MIDNIGHT), "{next:?}");
}

/// No checkpoint of the engine's runs under a snapshot part-way, however much it is owed: it
/// would end the read transaction the snapshot reads under. It runs once the snapshot is
/// published.
#[test]
fn no_checkpoint_runs_while_a_snapshot_is_part_way() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    actor.kept.cfg.checkpoint.min_pages = NonZeroU32::new(1);
    part_way(&mut rig, &mut actor);
    let calls = rig.ck.calls().len();
    rig.wal
        .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
    for _ in 0..200 {
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
        rig.tick(&mut actor, T0);
        assert!(
            newest(&rig, Level::SNAPSHOT).is_some() || rig.ck.calls().len() == calls,
            "{:?}",
            rig.ck.calls()
        );
    }
    rig.settle(&mut actor, T0);
    assert!(
        rig.ck.calls().len() > calls,
        "the checkpoint owed runs after it"
    );
}

/// A drain runs no maintenance: the snapshot part-way ends and its upload is aborted.
#[test]
fn a_drain_ends_the_snapshot_part_way() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    actor.begin_shutdown(ts(T0 + 10_000));
    let ticks = rig.settle(&mut actor, T0);
    assert!(
        matches!(ticks.last(), Some(Tick::Drained { .. })),
        "{ticks:?}"
    );
    assert!(actor.engine.sliced.is_none());
    assert_eq!(newest(&rig, Level::SNAPSHOT), None);
}

/// A snapshot part-way reads the database, never staged copies: the staging prune has no
/// reason to wait for it.
#[test]
fn a_snapshot_part_way_reads_no_staged_copy() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    assert!(actor.engine.slicing().is_none());
    part_way(&mut rig, &mut actor);
    let sliced = actor.engine.slicing().unwrap();
    assert!(sliced.reads_database());
    assert!(!sliced.reads_staging());
}

/// A failed slice ends the snapshot; the job is retried from its first
/// page on its own schedule.
#[test]
fn a_failed_slice_ends_the_snapshot() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    rig.remote
        .inner
        .inject_failure(StoreOp::Upload, transient(StoreOp::Upload));
    let mut failed = false;
    for _ in 0..50 {
        let tick = rig.tick(&mut actor, T0);
        if matches!(event(&tick), Some(Event::Retrying { .. })) {
            failed = true;
            break;
        }
    }
    assert!(failed);
    assert!(actor.engine.sliced.is_none());
    assert_eq!(newest(&rig, Level::SNAPSHOT), None);
}

/// A snapshot whose upload waits for its parts hands nothing over and is no work to tick for;
/// the engine says it waits for parts. Once they land the next tick reads on, and the snapshot
/// is written.
#[test]
fn a_snapshot_whose_upload_waits_for_its_parts_is_no_slice() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    let sent = actor.engine.slicing().map(|s| s.handoff().sent);
    rig.remote.flights.lock().unwrap().extend([Flight::Full; 3]);
    let tick = rig.tick(&mut actor, T0);
    assert!(actor.awaits_parts(), "{tick:?}");
    assert!(
        !matches!(event(&tick), Some(Event::Sending { .. })),
        "{tick:?}"
    );
    assert_ne!(next_of(&tick), Some(Next::Now), "{tick:?}");
    assert_eq!(actor.engine.slicing().map(|s| s.handoff().sent), sent);
    for _ in 0..200 {
        if newest(&rig, Level::SNAPSHOT).is_some() {
            break;
        }
        rig.tick(&mut actor, T0);
    }
    assert!(
        newest(&rig, Level::SNAPSHOT).is_some(),
        "a snapshot that waited for its parts was never written"
    );
}

/// With a commit waiting at every tick the snapshot's slices go first for exactly their share, a
/// file put whole between them counted in it, then the commit is synced, and so on until the
/// snapshot is whole.
#[test]
fn a_snapshot_goes_first_for_exactly_its_share_while_commits_wait() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    let (mut run, mut longest, mut syncs) = (0_u32, 0_u32, 0_u32);
    for n in 0..30_u8 {
        rig.wal
            .append_tx(&[(pg(PAGES), vec![n; PS.bytes()])], nz(PAGES));
        match event(&rig.tick(&mut actor, T0)) {
            Some(Event::Sending { .. } | Event::Uploaded(_)) => run += 1,
            other => {
                syncs += u32::from(matches!(other, Some(Event::Synced { .. })));
                (longest, run) = (longest.max(run), 0);
            }
        }
    }
    assert!(
        actor.engine.sliced.is_some(),
        "the snapshot ended inside the window"
    );
    assert!(syncs >= 3, "{syncs}");
    assert_eq!(longest, super::super::state::FAIR_SHARE);
}

/// The snapshot's slices go first only for their share: after [`state::FAIR_SHARE`] of them a
/// commit made meanwhile is synced.
#[test]
fn a_snapshot_leaves_the_wal_step_a_tick_after_each_share_of_slices() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    rig.wal
        .append_tx(&[(pg(PAGES), vec![0x42; PS.bytes()])], nz(PAGES));
    let mut slices = 0;
    loop {
        assert!(
            slices <= super::super::state::FAIR_SHARE,
            "no sync came within {slices} slices of the snapshot"
        );
        match event(&rig.tick(&mut actor, T0)) {
            Some(Event::Sending { .. }) => slices += 1,
            Some(Event::Synced { .. }) => break,
            other => panic!("{other:?}"),
        }
    }
    assert!(slices <= super::super::state::FAIR_SHARE, "{slices}");
    actor.engine.sliced = None;
    rig.tick(&mut actor, T0);
}

/// A file of many slices put in flight while the snapshot is part-way: the WAL step has staged
/// it, and the next tick sends its first slice.
fn file_in_flight_beside_the_snapshot(rig: &mut Rig, actor: &mut Actor) {
    let pages: Vec<_> = (3..403)
        .map(|n| (pg(n), noise(u64::from(n) << 20)))
        .collect();
    rig.wal.append_tx(&pages, nz(PAGES));
    for _ in 0..50 {
        rig.tick(actor, T0);
        if actor.engine.in_flight.sent().is_some() && actor.engine.sliced.is_some() {
            return;
        }
    }
    panic!("the file never went in flight beside the snapshot");
}

/// A file in flight and a snapshot part-way share one count of slices: with a commit waiting at
/// every tick, at most [`state::FAIR_SHARE`] ticks in a row end in a slice of either before the
/// WAL step syncs.
#[test]
fn a_commit_waits_at_most_a_share_of_slices_of_a_file_and_a_snapshot_together() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    file_in_flight_beside_the_snapshot(&mut rig, &mut actor);
    let (mut run, mut syncs) = (0_u32, 0_u32);
    for n in 0..60_u8 {
        if actor.engine.in_flight.sent().is_none() || actor.engine.sliced.is_none() {
            break;
        }
        rig.wal
            .append_tx(&[(pg(PAGES), vec![n; PS.bytes()])], nz(PAGES));
        let tick = rig.tick(&mut actor, T0);
        match event(&tick) {
            Some(Event::Sending { .. }) => run += 1,
            Some(Event::Synced { .. }) => (run, syncs) = (0, syncs + 1),
            Some(Event::Uploaded(_)) => run = 0,
            other => panic!("{other:?}"),
        }
        assert!(
            run <= super::super::state::FAIR_SHARE,
            "{run} slices in a row ahead of a waiting commit"
        );
    }
    assert!(syncs >= 2, "{syncs}");
}

/// Inside a share the file in flight and the snapshot take turns: neither waits for the other
/// to end, and the file's slices still go up while the snapshot is part-way.
#[test]
fn a_file_in_flight_and_a_snapshot_part_way_take_turns() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    file_in_flight_beside_the_snapshot(&mut rig, &mut actor);
    let job_sent = |actor: &Actor| actor.engine.slicing().map(|s| s.handoff().sent);
    let mut turns = Vec::new();
    for _ in 0..12 {
        let (file, job) = (actor.engine.in_flight.sent(), job_sent(&actor));
        let tick = rig.tick(&mut actor, T0);
        assert!(
            matches!(event(&tick), Some(Event::Sending { .. })),
            "{tick:?}"
        );
        turns.push((
            actor.engine.in_flight.sent() != file,
            job_sent(&actor) != job,
        ));
    }
    // The file sent its first slice last; the snapshot has the next, and so on.
    let expected: Vec<_> = (0..12).map(|n| (n % 2 == 1, n % 2 == 0)).collect();
    assert_eq!(turns, expected);
}
/// The turn flag is the job's own: its slice leaves it set, a slice of the file in flight clears
/// it, and it is false whenever no job is part-way, so a job that ended on its own slice leaves
/// no turn for the next one.
#[test]
fn a_jobs_slice_sets_the_turn_flag_a_files_slice_clears_it_and_the_jobs_end_drops_it() {
    let (mut rig, mut actor) = before_a_long_snapshot();
    part_way(&mut rig, &mut actor);
    assert!(went_last(&actor), "the slice that began it went last");
    file_in_flight_beside_the_snapshot(&mut rig, &mut actor);
    let job_sent = |actor: &Actor| actor.engine.slicing().map(|s| s.handoff().sent);
    for _ in 0..12 {
        let (file, job) = (actor.engine.in_flight.sent(), job_sent(&actor));
        rig.tick(&mut actor, T0);
        let job_went = job_sent(&actor) != job;
        assert_ne!(actor.engine.in_flight.sent() != file, job_went);
        assert_eq!(went_last(&actor), job_went);
    }
    for _ in 0..2_000 {
        let job = job_sent(&actor);
        let tick = rig.tick(&mut actor, T0);
        if actor.engine.sliced.is_none() {
            assert!(!went_last(&actor), "{tick:?}");
            return;
        }
        if job_sent(&actor) != job {
            assert!(went_last(&actor), "{tick:?}");
        }
    }
    panic!("the snapshot never ended");
}

/// A job dropped part-way, by the abort the engine runs before a rebuild, a stop or a request
/// that replaces it, leaves no job and no turn.
#[test]
fn a_job_dropped_part_way_leaves_no_turn() {
    let part_way_job = || {
        let (mut rig, mut actor) = before_a_long_snapshot();
        part_way(&mut rig, &mut actor);
        assert!(went_last(&actor));
        (rig, actor)
    };
    let (_rig, mut actor) = part_way_job();
    block_on(actor.end_sliced());
    assert!(actor.engine.sliced.is_none() && !went_last(&actor));
    let (_rig, mut actor) = part_way_job();
    actor.rebuild();
    assert!(actor.engine.sliced.is_none() && !went_last(&actor));
    let (_rig, mut actor) = part_way_job();
    actor.stop(StopCause::StoreRefused);
    assert!(actor.engine.sliced.is_none() && !went_last(&actor));
}
