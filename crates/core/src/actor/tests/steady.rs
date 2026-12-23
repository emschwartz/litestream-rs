//! A steady writer's request bill: what one minute of 20 commits a second costs at the
//! replica, counted request by request.
//!
//! The driver is the replicator thread's loop in small (`lsr-replica`'s `thread.rs`): a tick
//! that did work and says `Next::Now` is followed by another at once, anything else parks
//! until the engine's own wake or one poll interval after the last tick. Requests take time
//! (a put longer than a sync), and the writer commits on its own clock, so commits land while
//! a put is on its way.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test clocks and counts are small bounded values"
)]

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use super::*;

/// The replicator thread's poll interval, Go's monitor interval.
const POLL: i64 = 1000;

/// A steady writer and the replica it goes to, in milliseconds.
#[derive(Clone, Copy)]
struct Pace {
    /// The writer commits this often.
    commit_every: i64,
    /// How long a put takes.
    put: i64,
}

/// 20 commits a second to a file replica.
const STEADY: Pace = Pace {
    commit_every: 50,
    put: 20,
};
/// The same writer to a store across a network: a commit lands during every upload.
const DURING_UPLOADS: Pace = Pace {
    commit_every: 50,
    put: 60,
};
/// 100 commits a second to that store: a commit lands during every sync too.
const DURING_SYNCS: Pace = Pace {
    commit_every: 10,
    put: 60,
};

/// How long the tick that ended in `event` took, in milliseconds: a request to the replica
/// costs a round trip (`pace.put` for an upload), and a sync its fsyncs (20 ms each in the daemon's
/// debug log of a run against a file replica).
fn cost(event: Option<&Event>, pace: Pace) -> i64 {
    match event {
        Some(Event::Uploaded(_) | Event::Sending { .. }) => pace.put,
        Some(Event::Maintained { .. }) => 30,
        Some(Event::Synced { .. } | Event::Booted { .. }) => 20,
        Some(_) | None => 1,
    }
}

/// Runs `actor` under a [`STEADY`] writer from `from` until `until`, as the replicator thread
/// would drive it. Returns the time it stopped at.
fn drive(rig: &mut Rig, actor: &mut Actor, from: i64, until: i64) -> i64 {
    drive_at(STEADY, rig, actor, from, until)
}

/// The newest transaction the bucket holds at level 0, whatever the engine believes.
fn uploaded(rig: &Rig) -> Option<Txid> {
    let files = Rig::files(&rig.remote, Level::ZERO);
    files.iter().map(|f| f.key.range().max()).max()
}

/// [`drive`] at another `pace`. No snapshot may be published above the newest level-0 file in
/// the bucket.
fn drive_at(pace: Pace, rig: &mut Rig, actor: &mut Actor, from: i64, until: i64) -> i64 {
    let mut now = from;
    let mut commit_at = from;
    let mut n = 0u8;
    while now < until {
        while commit_at <= now {
            n = n % 250 + 1;
            rig.commit(n);
            commit_at += pace.commit_every;
        }
        let tick = rig.tick(actor, now);
        let poll = now + POLL;
        let event = event(&tick);
        if let Some(Event::Maintained {
            event: MaintainedEvent::Snapshot(info),
        }) = event
        {
            let end = Some(info.key.range().max());
            assert!(
                end <= uploaded(rig),
                "{info:?} is above the bucket's level 0"
            );
        }
        let idle = event == Some(&Event::Idle);
        now += cost(event, pace);
        match next_of(&tick) {
            Some(Next::Now) if !idle => {}
            Some(Next::At(at)) => now = now.max(at.unix_millis().min(poll)),
            Some(Next::Now | Next::OnWalChange) | None => now = now.max(poll),
        }
    }
    now
}

/// The requests the replica took from the `from`th on, by kind and level.
fn bill(rig: &Rig, from: usize) -> BTreeMap<(Request, u8), usize> {
    rig.remote.requests_from(from)
}

/// The configuration the replicator thread gives the engine: a sync interval of one poll.
fn paced() -> ActorConfig {
    ActorConfig {
        sync_interval: Duration::from_millis(1000),
        ..cfg()
    }
}

/// The replica's bill for two minutes of a steady writer under `config`, counted once
/// levels 1 and 2 hold files and level-0 retention has begun (six minutes in).
fn two_steady_minutes(config: ActorConfig) -> BTreeMap<(Request, u8), usize> {
    let mut rig = Rig::new();
    let mut actor = Actor::new(config);
    let start = 600_000_000;
    let now = drive(&mut rig, &mut actor, start, start + 360_000);
    let mark = rig.remote.requests_made();
    drive(&mut rig, &mut actor, now, now + 120_000);
    bill(&rig, mark)
}

/// A level-1 compaction reads its level-0 inputs from staging, and what it must know of the
/// replica's copies (that they are the length it listed) it takes from the listing: no
/// level-0 file is read back. Go reads its local copies and asks the replica nothing
/// (`db.go`, `Compactor.Compact` over the local level-0 directory).
#[test]
fn a_steady_writer_reads_no_level_zero_file_back() {
    let bill = two_steady_minutes(paced());
    assert!(
        bill.get(&(Request::Put, 1)).is_some_and(|puts| *puts >= 2),
        "{bill:?}"
    );
    assert_eq!(bill.get(&(Request::Get, 0)), None, "{bill:?}");
}

/// After the boot, which lists every level, a steady writer's whole listings never read the
/// empty levels above the top (4 to 8): Go never lists them, and here they cost five LISTs
/// per whole listing before.
#[test]
fn after_the_boot_a_steady_writer_never_lists_the_empty_levels_above_the_top() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(paced());
    // Four minutes before midnight, so a snapshot window opens in the run and owes a whole
    // listing.
    let start = 7 * 86_400_000 - 240_000;
    rig.commit(1);
    let booted = rig.tick(&mut actor, start);
    assert!(
        matches!(event(&booted), Some(Event::Booted { .. })),
        "{booted:?}"
    );
    let mark = rig.remote.requests_made();
    drive(&mut rig, &mut actor, start + 20, start + 480_000);
    let bill = bill(&rig, mark);
    // The boot's own listing is before the mark. Level 9 is listed by the whole listing a snapshot
    // owes and by the short passes of an open snapshot window, a few times and not once a pass;
    // none of those listings reads a level above the top.
    assert!(
        bill.get(&(Request::List, 9))
            .is_some_and(|n| (1..=5).contains(n)),
        "{bill:?}"
    );
    for level in 4..=8 {
        assert_eq!(bill.get(&(Request::List, level)), None, "{bill:?}");
    }
}

fn synced(ticks: &[Tick]) -> u32 {
    ticks
        .iter()
        .map(|tick| match event(tick) {
            Some(Event::Synced { files }) => *files,
            Some(_) | None => 0,
        })
        .sum()
}

/// A booted engine with a sync interval, its first file on the replica, and one more
/// commit synced and uploaded at the time it returns.
fn paced_and_synced() -> (Rig, Actor, i64) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(paced());
    rig.settle(&mut actor, T0);
    let at = T0 + 5_000;
    rig.commit(2);
    assert_eq!(synced(&rig.settle(&mut actor, at)), 1);
    (rig, actor, at)
}

/// A steady writer costs one level-0 file per poll interval, as under Go, whose monitor
/// syncs once per tick of its ticker (`db.go`, `monitor`). Without the interval every tick
/// stages what was committed since the last one, and the engine ticks again at once
/// whenever a file waits to be uploaded or maintenance has work: a commit that lands while
/// the poll's file is written becomes a second file in the same second.
#[test]
fn a_steady_writer_stages_one_file_per_poll_interval() {
    let bill = two_steady_minutes(paced());
    let puts = bill.get(&(Request::Put, 0)).copied().unwrap_or(0);
    assert!((118..=121).contains(&puts), "{bill:?}");
    let unpaced = two_steady_minutes(cfg());
    let puts = unpaced.get(&(Request::Put, 0)).copied().unwrap_or(0);
    assert!(puts > 150, "{unpaced:?}");
}

/// A commit that lands inside the interval is staged when the interval ends, and the tick
/// that held it names that time as its wake.
#[test]
fn a_commit_inside_the_interval_waits_for_it_and_the_tick_names_the_wake() {
    let (mut rig, mut actor, at) = paced_and_synced();
    rig.commit(3);
    let held = rig.settle(&mut actor, at);
    assert_eq!(synced(&held), 0, "{held:?}");
    assert_eq!(
        held.last().and_then(next_of),
        Some(Next::At(ts(at + 1_000)))
    );
    let still = rig.settle(&mut actor, at + 999);
    assert_eq!(synced(&still), 0, "{still:?}");
    assert_eq!(
        still.last().and_then(next_of),
        Some(Next::At(ts(at + 1_000)))
    );
    let due = rig.settle(&mut actor, at + 1_000);
    assert_eq!(synced(&due), 1, "{due:?}");
    // The file is on the replica, and nothing is held any longer.
    assert_eq!(ranges(&rig.remote).len(), 3);
    assert_ne!(due.last().and_then(next_of), Some(Next::At(ts(at + 1_000))));
}

/// An operator's snapshot is staged at once, inside the interval.
#[test]
fn a_snapshot_asked_for_does_not_wait_for_the_interval() {
    let (mut rig, mut actor, at) = paced_and_synced();
    actor.request_snapshot();
    assert_eq!(synced(&rig.settle(&mut actor, at + 1)), 1);
}

/// A sync the byte cap cut short goes on at once: the cap is a bound on one file, and the
/// commits behind it are not new.
#[test]
fn the_rest_of_a_capped_sync_follows_at_once() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(ActorConfig {
        sync: SyncConfig {
            cap: NonZeroU64::new(1),
        },
        ..paced()
    });
    rig.settle(&mut actor, T0);
    for n in 2..5 {
        rig.commit(n);
    }
    // One commit a file at this cap, all three in one instant.
    assert_eq!(synced(&rig.settle(&mut actor, T0 + 5_000)), 3);
}

/// A checkpoint that is due takes its proof inside the interval, and the proof is a sync
/// of everything committed: the commit made since the last file does not wait.
#[test]
fn a_due_checkpoint_syncs_inside_the_interval() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(ActorConfig {
        checkpoint: CheckpointConfig {
            interval: Some(Duration::from_millis(2_000)),
            min_pages: None,
            truncate_pages: None,
        },
        ..paced()
    });
    rig.settle(&mut actor, T0);
    rig.commit(2);
    assert_eq!(synced(&rig.settle(&mut actor, T0 + 1_500)), 1);
    rig.commit(3);
    // Held: no checkpoint is due yet.
    assert_eq!(synced(&rig.settle(&mut actor, T0 + 1_600)), 0);
    // The checkpoint interval ends before the sync interval does.
    let seen = rig.settle(&mut actor, T0 + 2_000);
    assert!(
        seen.iter()
            .any(|tick| matches!(event(tick), Some(Event::Checkpointed { .. }))),
        "{seen:?}"
    );
    // The third commit's file and the one the checkpoint staged after it.
    assert_eq!(ranges(&rig.remote).len(), 4, "{seen:?}");
}

/// A drain stages what is left at once: a stop does not wait out the interval.
#[test]
fn a_drain_does_not_wait_for_the_interval() {
    let (mut rig, mut actor, at) = paced_and_synced();
    rig.commit(3);
    actor.begin_shutdown(ts(at + 10_000));
    let seen = rig.settle(&mut actor, at + 1);
    assert_eq!(synced(&seen), 1, "{seen:?}");
}
fn count(bill: &BTreeMap<(Request, u8), usize>, kind: Request) -> usize {
    bill.iter()
        .filter(|((request, _), _)| *request == kind)
        .map(|(_, n)| *n)
        .sum()
}

/// A compaction asks the replica nothing about its output key before it writes: the write
/// is create-only, and the bucket's refusal is the answer the read gave. Go asks nothing
/// either, and writes over whatever the key holds.
#[test]
fn a_compaction_asks_nothing_about_its_output_key() {
    // Two minutes with four level-1 compactions and none into level 2.
    let bill = two_steady_minutes(paced());
    assert!(bill.contains_key(&(Request::Put, 1)), "{bill:?}");
    assert_eq!(bill.get(&(Request::Put, 2)), None, "{bill:?}");
    assert_eq!(count(&bill, Request::Get), 0, "{bill:?}");
}
/// A level is compacted once in each of its windows: the compaction at the window's start
/// takes every level-0 file there is, and the files that arrive after it wait for the next
/// window, whatever time the output carries (its last input's, which is before the window
/// began). Go's level monitor fires once per window (`store.go`, `monitorCompactionLevel`).
#[test]
fn a_level_is_compacted_once_in_each_window() {
    // Two minutes hold four of level 1's 30 second windows.
    let bill = two_steady_minutes(paced());
    assert_eq!(bill.get(&(Request::Put, 1)), Some(&4), "{bill:?}");
}

/// The gate on a steady writer's bill: two minutes at 20 commits a second, after the first six
/// (every level holds files and level-0 retention is deleting). A request that is not in this
/// list is a regression and costs the owner money, so a new kind fails here until it names the
/// defect in Go it guards against.
///
/// What each count is made of, against what Go (`.upstream/litestream`) makes in the same
/// scenario (the owner's head-to-head, per minute: level-0 PUT 61, LIST 14, level-1 PUT 2.7,
/// no GET, no HEAD), so this bill is at most Go's in every type:
/// - level-0 PUT, 118 to 121: one staged file per poll interval, as Go's monitor tick.
/// - level-1 PUT, 4: one compaction per 30 second window, as Go's level monitor.
/// - level-0 LIST, 4 to 6: the engine's listings for retention and compaction, none of them
///   only to learn that the engine's own compaction closed a window. Go lists more (14 a
///   minute).
/// - level-0 DELETE, 1 or 2: one batched delete per retention check.
/// - no GET: a level-1 compaction reads staged level-0 files, as Go reads its local copies;
///   a level-2 compaction reads level 1 back in both, outside these two minutes.
/// - no HEAD: retention ages files by the listing's time, as Go does (`docs/decisions/D605.md`).
#[test]
fn a_steady_writer_pays_the_bill_and_no_more() {
    let bill = two_steady_minutes(paced());
    let at = |request: Request, level: u8| bill.get(&(request, level)).copied().unwrap_or(0);
    assert!((118..=121).contains(&at(Request::Put, 0)), "{bill:?}");
    assert_eq!(at(Request::Put, 1), 4, "{bill:?}");
    assert!((4..=6).contains(&at(Request::List, 0)), "{bill:?}");
    assert!((1..=2).contains(&at(Request::Delete, 0)), "{bill:?}");
    assert_eq!(count(&bill, Request::Get), 0, "{bill:?}");
    assert_eq!(count(&bill, Request::Head), 0, "{bill:?}");
    // Nothing else: every other (request, level) pair is at most one listing of a level.
    for ((request, level), n) in &bill {
        let known = matches!(
            (request, level),
            (Request::Put, 0 | 1) | (Request::List, 0) | (Request::Delete, 0)
        );
        assert!(known || (*request == Request::List && *n <= 1), "{bill:?}");
    }
}

/// The short-interval scenario the head-to-head against Go used: levels of 10, 30 and 60
/// seconds, level 0 kept 20 seconds and checked every 5, a snapshot every 2 minutes kept 3.
fn short_intervals() -> ActorConfig {
    let maintenance = Maintenance::new(
        vec![
            Duration::from_secs(10),
            Duration::from_secs(30),
            Duration::from_secs(60),
        ],
        Duration::from_secs(120),
        Duration::from_secs(180),
        crate::L0Retention::After(Duration::from_secs(20)),
    )
    .unwrap()
    .with_l0_check_interval(crate::maintain::Interval::new(Duration::from_secs(5)).unwrap());
    ActorConfig {
        maintenance,
        ..paced()
    }
}

/// The bill of 330 seconds of a writer at `pace` under [`short_intervals`], after four minutes.
fn short_bill(pace: Pace) -> BTreeMap<(Request, u8), usize> {
    let mut rig = Rig::new();
    let mut actor = Actor::new(short_intervals());
    let start = 600_000_000;
    let now = drive_at(pace, &mut rig, &mut actor, start, start + 240_000);
    let mark = rig.remote.requests_made();
    drive_at(pace, &mut rig, &mut actor, now, now + 330_000);
    bill(&rig, mark)
}

/// The gate on the short-interval scenario of the head-to-head against Go (levels of 10, 30 and
/// 60 seconds, level 0 kept 20 seconds and checked every 5, a snapshot every 2 minutes kept 3;
/// 330 seconds at 20 commits a second, after four minutes). Each bound is this engine's count
/// with Go's from the owner's measurement beside it (Go, then this engine before these
/// changes at the same scenario: 939 requests and 6,366):
///
/// | request | Go | before | here (count) |
/// |---|---|---|---|
/// | level-0 PUT | 336 | 1,356 | 333 |
/// | level-1 PUT | 33 | 52 | 33 |
/// | level-2 PUT | 18 | 12 | 11 |
/// | level-3 PUT | 7 | 6 | 6 |
/// | level-1 GET | 32 | 105 | 33 |
/// | level-2 GET | 11 | 44 | 12 |
/// | level-0 GET | 0 | 1,359 | 0 |
/// | any HEAD | 0 | 2,319 | 0 |
/// | DELETE batches | 103 | 64 | 66 |
/// | LIST, all levels | 284 | 998 | 279 |
///
/// LIST is the type nearest Go's: about one level-0 and one level-1 listing per 5 second
/// retention check, as Go's `EnforceL0RetentionByTime` makes (`db.go`, levels 1 and 0, never
/// level 9), and a whole listing, one request per level, for each snapshot (level 5 is only ever
/// listed by a whole listing) and at start. A snapshot that finds commits since its last sync
/// stages them as one file more and begins from that step's proof, so it costs one whole listing
/// and one level-0 PUT (`docs/decisions/D757.md`). The check reads no snapshot (`docs/decisions/D254.md`).
/// Level 1 and level 2 GET one more than Go in this run (inputs read, as Go's; the bounds
/// allow it, and the difference is not explained further).
#[test]
fn a_steady_writer_with_short_intervals_pays_the_bill_and_no_more() {
    let bill = short_bill(STEADY);
    let at = |request: Request, level: u8| bill.get(&(request, level)).copied().unwrap_or(0);
    assert_eq!(at(Request::Put, 9), 3, "{bill:?}");
    // One per interval, and one more for each snapshot's own step.
    assert!((330..=336).contains(&at(Request::Put, 0)), "{bill:?}");
    assert!((32..=34).contains(&at(Request::Put, 1)), "{bill:?}");
    assert!(at(Request::Put, 2) <= 18, "{bill:?}");
    assert!(at(Request::Put, 3) <= 7, "{bill:?}");
    assert!(at(Request::Get, 1) <= 34, "{bill:?}");
    assert!(at(Request::Get, 2) <= 12, "{bill:?}");
    assert_eq!(at(Request::Get, 0), 0, "{bill:?}");
    assert_eq!(count(&bill, Request::Head), 0, "{bill:?}");
    assert!(count(&bill, Request::Delete) <= 103, "{bill:?}");
    // One whole listing per snapshot and one at start: level 5 is listed by no other kind.
    assert!(at(Request::List, 5) <= 6, "{bill:?}");
    // Level 9 is listed for a snapshot window and by a whole listing, never by a retention check.
    assert!(at(Request::List, 9) <= 18, "{bill:?}");
    assert!(count(&bill, Request::List) <= 284, "{bill:?}");
}

/// A writer that commits during every upload gets a snapshot in each window all the same, and
/// the compactions behind it, for one level-0 file per interval: a snapshot does not wait for a
/// moment with nothing new to stage. Go takes one at its own position, whatever is being
/// written (`db.go`, `Snapshot`). [`drive_at`] checks that none is above the replica.
#[test]
fn a_writer_that_commits_during_every_upload_gets_a_snapshot_in_each_window() {
    let bill = short_bill(DURING_UPLOADS);
    let at = |request: Request, level: u8| bill.get(&(request, level)).copied().unwrap_or(0);
    // The 330 seconds hold the start of three snapshot windows and of 33 level-1 windows.
    assert_eq!(at(Request::Put, 9), 3, "{bill:?}");
    assert!((32..=34).contains(&at(Request::Put, 1)), "{bill:?}");
    // One file per interval, and one more for each snapshot's own step.
    assert!((330..=336).contains(&at(Request::Put, 0)), "{bill:?}");
}

/// The same for a writer that commits during every sync too, so no step ever finds nothing new:
/// the snapshot of the window that opens in this half minute is taken, three level-1 windows are
/// compacted, and the engine cuts one level-0 file per interval, not one per tick.
#[test]
fn a_writer_that_commits_during_every_sync_gets_its_snapshot_too() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(short_intervals());
    // Ten seconds before a snapshot window opens; the first compactions after the boot are over
    // when the count begins.
    let start = 600_110_000;
    let now = drive_at(DURING_SYNCS, &mut rig, &mut actor, start, start + 8_000);
    let mark = rig.remote.requests_made();
    drive_at(DURING_SYNCS, &mut rig, &mut actor, now, now + 30_000);
    let bill = bill(&rig, mark);
    let at = |request: Request, level: u8| bill.get(&(request, level)).copied().unwrap_or(0);
    assert_eq!(at(Request::Put, 9), 1, "{bill:?}");
    assert_eq!(at(Request::Put, 1), 3, "{bill:?}");
    assert!(at(Request::Put, 0) <= 32, "{bill:?}");
}

/// A snapshot whose own step gives no proof (the byte cap cut it short, or its read transaction
/// was taken again, as here at every step) is planned again after a wait that doubles, not at
/// once: each plan costs a whole listing. The compactions go on meanwhile, and the snapshot is
/// taken once a step proves something.
#[test]
fn a_snapshot_whose_steps_prove_nothing_is_not_planned_at_every_turn() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(short_intervals());
    // Ten seconds before a snapshot window opens.
    let start = 600_110_000;
    let now = drive(&mut rig, &mut actor, start, start + 8_000);
    rig.wal.lapse_at_next_syncs(u32::MAX);
    let mark = rig.remote.requests_made();
    let now = drive(&mut rig, &mut actor, now, now + 100_000);
    let unproven = bill(&rig, mark);
    let at = |request: Request, level: u8| unproven.get(&(request, level)).copied().unwrap_or(0);
    assert_eq!(at(Request::Put, 9), 0, "{unproven:?}");
    assert!((9..=11).contains(&at(Request::Put, 1)), "{unproven:?}");
    // Four tries, 10, 20 and 40 seconds apart. Each lists level 9 twice, in the pass that plans
    // it and in the whole listing after it. The compactions into levels 1 to 3 that are due with
    // the first try go ahead of it, each in a pass that lists level 9 too. No pass between tries
    // does.
    assert!((8..=11).contains(&at(Request::List, 9)), "{unproven:?}");
    rig.wal.lapse_at_next_syncs(0);
    let mark = rig.remote.requests_made();
    drive(&mut rig, &mut actor, now, now + 90_000);
    let bill = bill(&rig, mark);
    assert_eq!(bill.get(&(Request::Put, 9)), Some(&1), "{bill:?}");
}

/// The pages a scheduled verify asked for come within a few intervals under the same writer, at
/// a transaction the replica holds, and asking for them does not make the engine cut a level-0
/// file for every upload meanwhile.
#[test]
fn a_writer_that_commits_during_every_upload_gets_its_live_pages() {
    for pace in [DURING_UPLOADS, DURING_SYNCS] {
        let mut rig = Rig::new();
        let mut actor = Actor::new(paced());
        let start = 600_000_000;
        let asked = drive_at(pace, &mut rig, &mut actor, start, start + 10_000);
        actor.read_live_pages();
        let mark = rig.remote.requests_made();
        drive_at(pace, &mut rig, &mut actor, asked, asked + 5 * POLL);
        let bill = bill(&rig, mark);
        let live = actor.take_live_pages();
        assert!(live.is_some(), "no pages after five intervals: {bill:?}");
        assert!(live.map(|live| live.txid()) <= uploaded(&rig));
        // One file per interval, and one more for the read's own step.
        let puts = bill.get(&(Request::Put, 0)).copied().unwrap_or(0);
        assert!(puts <= 7, "{bill:?}");
    }
}

/// A first start lists the replica whole twice: at boot, and after its first snapshot (the
/// snapshot moves the floor retention reads); the second leaves out the levels above the top
/// the boot found empty (`docs/decisions/D294.md`). The snapshot is planned from the boot's listing
/// and the level-0 file this engine put since, as Go plans it from one listing of level 9
/// (`store.go`, `CompactDB`).
#[test]
fn a_first_start_lists_the_replica_at_boot_and_after_its_first_snapshot_only() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(short_intervals());
    let start = 600_000_000;
    drive(&mut rig, &mut actor, start, start + 5_000);
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), 1);
    let bill = bill(&rig, 0);
    // Level 5 is listed by the boot alone; with the initial `[1, 1]` base uploaded straight to
    // level 9, no second whole listing is owed for a first snapshot.
    assert_eq!(bill.get(&(Request::List, 5)), Some(&1), "{bill:?}");
    assert_eq!(count(&bill, Request::List), 10, "{bill:?}");
}

/// A boot that finds files on the replica plans maintenance from a listing, as before: what
/// another process left is not known from this engine's own puts.
#[test]
fn a_restart_lists_the_replica_before_its_first_maintenance_pass() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(short_intervals());
    let start = 600_000_000;
    let now = drive(&mut rig, &mut actor, start, start + 5_000);
    let mark = rig.remote.requests_made();
    let mut restarted = Actor::new(short_intervals());
    drive(&mut rig, &mut restarted, now, now + 3_000);
    let bill = bill(&rig, mark);
    // The boot's listing alone: the first pass leaves out the levels it found empty.
    assert_eq!(bill.get(&(Request::List, 5)), Some(&1), "{bill:?}");
}

/// The level schedule of the head-to-head's overlay: a 60 second level 1, then Go's 5 minutes
/// and 1 hour, so about 60 level-0 files reach each level-1 window.
fn a_minute_at_level_one() -> ActorConfig {
    let maintenance = Maintenance::new(
        vec![
            Duration::from_secs(60),
            Duration::from_secs(300),
            Duration::from_secs(3600),
        ],
        Duration::from_secs(86_400),
        Duration::from_secs(86_400),
        crate::L0Retention::After(Duration::from_secs(300)),
    )
    .unwrap();
    ActorConfig {
        maintenance,
        ..paced()
    }
}

/// A 60 second level-1 window holds about 60 level-0 files, and its compaction merges them
/// all into one level-1 file, as Go's compactor merges every file the level below holds
/// (`compactor.go`, `Compact`). Level 2 then reads one level-1 file back per minute, as Go
/// does. Ten minutes at 20 commits a second, after six: ten level-1 windows and two level-2
/// ones.
#[test]
fn a_minute_of_level_zero_files_is_one_level_one_file() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(a_minute_at_level_one());
    let start = 600_000_000;
    let now = drive(&mut rig, &mut actor, start, start + 360_000);
    let mark = rig.remote.requests_made();
    drive(&mut rig, &mut actor, now, now + 600_000);
    let bill = bill(&rig, mark);
    let at = |request: Request, level: u8| bill.get(&(request, level)).copied().unwrap_or(0);
    assert!((590..=610).contains(&at(Request::Put, 0)), "{bill:?}");
    assert_eq!(at(Request::Put, 1), 10, "{bill:?}");
    assert_eq!(at(Request::Put, 2), 2, "{bill:?}");
    assert_eq!(at(Request::Get, 1), 10, "{bill:?}");
}
