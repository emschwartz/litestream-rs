//! The scheduled verify end to end: a real SQLite database, a file replica, and the fake
//! runtime, whose clock moves only when a test says so. Every wait is on a condition (the
//! health snapshot, or a store's own condition variable), never on the clock.

use crate::common;
use crate::waiting;

use std::cell::Cell;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use common::{PATIENCE, Site, config, fake, moved_until, wait};
use lsr_core::WriteMode;
use lsr_core::conformance::block_on;
use lsr_core::{
    CheckpointConfig, CreatedAt, FileInfo, FileKey, L0Retention, Level, Listing, Maintenance,
    ObjectStore, PageLimit, ReadLen, StoreError, Upload,
};
use lsr_ltx::{Encoder, Event as LtxEvent, ReadDecoder, TxidRange};
use lsr_replica::StartOptions;
use lsr_replica::{
    ChannelSink, Config, DynStore, Event, EventReceiver, FakeClockHandle, Health, Mismatch,
    NonZeroDuration, Park, Phase, Replicator, Runtime, StopOutcome, Timestamp, Txid, Verification,
    VerifyOutcome,
};
use lsr_store_fs::FsStore;

const POLL: Duration = Duration::from_secs(1);
const EVERY: Duration = Duration::from_secs(60);

/// How long a wait that no clock step ends may take in real time: under the 180 s at which
/// nextest kills a test without a word, so a wait that never ends says which one it was.
const REAL_PATIENCE: Duration = Duration::from_secs(60);

fn verifying() -> Config {
    Config {
        verify_interval: NonZeroDuration::new(EVERY),
        ..config()
    }
}

/// [`verifying`] with a maintenance schedule that writes its first level-1 file and its first
/// level-9 snapshot as soon as it can, then no level-1 file for a day (the next day boundary is
/// 6,400 s after [`common::START`], and these tests run for minutes) and no snapshot for days.
/// A snapshot reads the live database, and a restore prefers it to the level-0 files it covers,
/// so a test that corrupts a level-0 file needs the snapshot written before the transaction it
/// corrupts and none after. [`settle_maintenance`] may jump the clock over the day boundary,
/// so the snapshot window must not end there: windows count from Go's zero time, and a
/// two-day window did end there, so a snapshot of the newest commits could land right before
/// the corruption and hide it from the restore (`QUIET_SNAPSHOTS`).
fn verifying_quietly() -> Config {
    let day = Duration::from_secs(86_400);
    let retention = QUIET_SNAPSHOTS.saturating_mul(2);
    Config {
        maintenance: Maintenance::new(vec![day], QUIET_SNAPSHOTS, retention, L0Retention::Keep)
            .unwrap(),
        ..verifying()
    }
}

/// The snapshot interval of [`verifying_quietly`]: a week, whose window holding
/// [`common::START`] ends five days later.
const QUIET_SNAPSHOTS: Duration = Duration::from_secs(7 * 86_400);

/// The jump of [`settle_maintenance`] and the hours a test runs after it stay inside the
/// snapshot window the boot's snapshot was written in, so no second snapshot is due.
#[test]
fn the_quiet_schedule_takes_no_snapshot_across_the_day_jump() {
    // A window's start, counted from Go's zero time (year 1) as `time.Truncate` does.
    let window_start = |at: Timestamp, interval: Duration| {
        const GO_ZERO_UNIX_MILLIS: i128 = -62_135_596_800_000;
        let at = i128::from(at.unix_millis());
        at - (at - GO_ZERO_UNIX_MILLIS).rem_euclid(interval.as_millis().try_into().unwrap())
    };
    let start = common::START;
    let after = Timestamp::from_unix_millis(start.unix_millis() + 86_400_000);
    assert_eq!(
        window_start(start, QUIET_SNAPSHOTS),
        window_start(after, QUIET_SNAPSHOTS)
    );
}

/// Moves the clock until the replica holds a level-9 snapshot and a level-1 file: from then on
/// [`verifying_quietly`] writes neither for the rest of the day. Stopping at the snapshot alone left
/// the level-1 file to land in a later poll, where it could cover a level-0 file a test had just
/// removed.
///
/// Every look at the replica waits first for the thread to park at the clock as it reads now
/// (nothing is due), so it sees what the engine did at that time; how many polls the engine
/// needed never counts. The boot plans the snapshot. Level 1 compacts only the level-0 files
/// above it, and after the boot's passes only at a pass in a new window, the first of which is
/// the next day boundary, 6,400 s after [`common::START`] (an upload books no pass before then, as Go's
/// level monitor ticks once a window). So the level-1 file comes from crossing that boundary with
/// a level-0 file above the snapshot already on the replica. When the snapshot holds every file
/// (it was taken after the test's commits were uploaded) a commit gives level 1 its source; the
/// timed checkpoint that crossing the boundary runs stages a file too, but after that pass.
fn settle_maintenance(replicator: &Replicator, clock: &lsr_replica::FakeClockHandle, site: &Site) {
    let store = FsStore::new(&site.replica);
    let newest = |level: Level| {
        block_on(store.list(level, None, PageLimit::MAX))
            .unwrap()
            .files
            .last()
            .map(|file| file.key.range().max())
    };
    let one = Level::new(1).unwrap();
    parked_until(replicator, clock, site, || {
        newest(Level::SNAPSHOT).is_some()
    });
    if newest(one).is_some() {
        return;
    }
    let snapshot = newest(Level::SNAPSHOT);
    if newest(Level::ZERO) <= snapshot {
        site.commit(1);
        advance(replicator, clock, POLL);
        moved_until(replicator, clock, (POLL, 240), |h| {
            caught_up(h) && replicated(h) > snapshot
        });
    }
    // Day windows count from Go's zero time, which is a whole number of days before the Unix
    // epoch, so the next window opens at the next Unix day boundary.
    let day: i64 = 86_400_000;
    let into_day = clock.now().unix_millis().rem_euclid(day);
    let to_next = u64::try_from(day.saturating_sub(into_day)).unwrap();
    advance(replicator, clock, Duration::from_millis(to_next));
    parked_until(replicator, clock, site, || newest(one).is_some());
}

/// Moves the clock a poll at a time until `done` holds, looking only once the thread has parked
/// at the clock as it reads now. Bounded by 240 polls of the fake clock, as [`moved_until`].
fn parked_until(
    replicator: &Replicator,
    clock: &lsr_replica::FakeClockHandle,
    site: &Site,
    done: impl Fn() -> bool,
) {
    for _ in 0..240 {
        let parked = waiting::seen_or(replicator, clock, &|_| false).unwrap();
        assert!(parked.is_none());
        if done() {
            return;
        }
        clock.advance(POLL);
    }
    let store = FsStore::new(&site.replica);
    let held: Vec<String> = Level::ALL
        .iter()
        .flat_map(|level| {
            let listed = block_on(store.list(*level, None, PageLimit::MAX)).unwrap();
            listed
                .files
                .into_iter()
                .map(|file| format!("{:?}", file.key))
        })
        .collect();
    panic!("the replica never got there in 240 polls: {held:?}");
}

fn replicated(health: &Health) -> Option<Txid> {
    health.replicated.map(|(txid, _)| txid)
}

fn caught_up(health: &Health) -> bool {
    health.synced.is_some()
        && health.synced.map(|(txid, _)| txid) == replicated(health)
        && health.unreplicated_since.is_none()
}

fn runs(health: &Health) -> u64 {
    let runs = health.verification.runs;
    [runs.failed, runs.merged, runs.incomplete]
        .into_iter()
        .fold(runs.passed, u64::saturating_add)
}

fn events(replicator: &Replicator) -> EventReceiver {
    let (sink, events) = ChannelSink::new(NonZeroUsize::new(4096).unwrap());
    replicator.set_events(Box::new(sink));
    events
}

/// Whether a scheduled verify event was sent since the last look.
fn any_verified(events: &EventReceiver) -> bool {
    events
        .drain()
        .iter()
        .any(|event| matches!(event, Event::Verified { .. }))
}

/// The next scheduled verify event, waiting for it (the thread writes the health snapshot
/// before it sends the event). It looks at the queue each time the health changes, so the
/// bound of [`wait`] ends a wait for an event that never comes.
fn next_verified(replicator: &Replicator, events: &EventReceiver) -> (Txid, VerifyOutcome) {
    let found = Cell::new(None);
    wait(replicator, |_| {
        while found.get().is_none()
            && let Some(event) = events.try_recv()
        {
            if let Event::Verified { txid, outcome } = event {
                found.set(Some((txid, outcome)));
            }
        }
        found.get().is_some()
    });
    found.get().unwrap()
}

/// The most runs [`verified_until`] waits for: one in flight, the one that follows it, and
/// room for the passes before a rewrite.
const VERIFY_STEPS: usize = 10;

/// The polls [`verified_until`] moves the clock for each run: an interval to fall due and a
/// few polls for the engine to read the live pages.
const DUE_POLLS: u32 = 70;

/// Waits for runs, one at a time, until `done` holds of the health after one. For each it
/// moves the clock [`DUE_POLLS`] polls at most, then waits for the result without moving it.
/// A run takes real time that clock steps do not, so stepping until the result came used up a
/// bound counted in steps on a loaded machine before a run in flight finished.
fn verified_until(
    replicator: &Replicator,
    clock: &lsr_replica::FakeClockHandle,
    done: impl Fn(&Health) -> bool,
) -> Health {
    for _ in 0..VERIFY_STEPS {
        // A run in flight before the call may have ended already.
        let seen = replicator.health();
        if done(&seen) {
            return seen;
        }
        let ran = runs(&seen);
        // Err: not due yet, or in flight; the wait below says which.
        drop(waiting::moved_until(
            replicator,
            clock,
            (POLL, DUE_POLLS),
            |h| runs(h) > ran,
        ));
        wait(replicator, |h| runs(h) > ran);
    }
    let seen = replicator.health();
    assert!(
        done(&seen),
        "no run brought the health there in {VERIFY_STEPS} runs: {seen:?}"
    );
    seen
}

/// Moves the clock and waits for the thread to have turned at the new time.
fn advance(replicator: &Replicator, clock: &lsr_replica::FakeClockHandle, by: Duration) {
    clock.advance(by);
    let now = clock.now();
    wait(replicator, |h| h.reported_at >= now);
}

/// Advances the clock to `at`, which must still be ahead: a deadline measured from when a run
/// was due, not a fixed step after a catch-up whose own length (how many polls the replicator
/// needed) depends on thread timing.
fn advance_to(replicator: &Replicator, clock: &lsr_replica::FakeClockHandle, at: Timestamp) {
    let now = clock.now();
    assert!(now < at, "the catch-up ran past {at:?}: it is {now:?}");
    advance(replicator, clock, at.saturating_duration_since(now));
}

/// Rewrites one page of the newest level-0 file on the replica, through the store, as a
/// stale page would look: every file still decodes and verifies, and the restore of its
/// transaction holds a page the database never had, provided that restore reads this file
/// (no snapshot or compacted file ends at the same transaction: see
/// [`verifying_quietly`]). Returns the transaction and the page.
fn rewrite_newest_page(site: &Site) -> (Txid, u32) {
    let store = FsStore::new(&site.replica);
    block_on(async {
        let listing = store.list(Level::ZERO, None, PageLimit::MAX).await.unwrap();
        let info = *listing.files.last().unwrap();
        let len = ReadLen::new(ReadLen::MAX_RAW).unwrap();
        let bytes = store.read(&info.key, 0, len).await.unwrap();
        let mut decoder = ReadDecoder::new(bytes.as_slice());
        let (mut header, mut pages) = (None, Vec::new());
        while let Some(event) = decoder.next_event().unwrap() {
            match event {
                LtxEvent::Header(h) => header = Some(h),
                LtxEvent::Page(page) => pages.push((page.pgno(), page.data().to_vec())),
            }
        }
        let header = header.unwrap();
        // The proviso above: a snapshot ending here would hide the page from the restore.
        let snapshots = store
            .list(Level::SNAPSHOT, None, PageLimit::MAX)
            .await
            .unwrap();
        let newest = info.key.range().max();
        assert!(
            snapshots.files.iter().all(|s| s.key.range().max() < newest),
            "a snapshot covers {newest:?}: {:?}",
            snapshots.files
        );
        let (pgno, page) = pages.last_mut().unwrap();
        let stale = *pgno;
        for byte in page.iter_mut().rev().take(16) {
            *byte ^= 0x5A;
        }
        let mut encoder = Encoder::new(Vec::new(), header).unwrap();
        for (pgno, page) in &pages {
            encoder.write_page(*pgno, page).unwrap();
        }
        let (file, _trailer) = encoder.finish(None).unwrap();
        let mut upload = store
            .begin_upload(&info.key, header.fields().timestamp, WriteMode::Replace)
            .await
            .unwrap();
        upload.write(&file).await.unwrap();
        upload.commit().await.unwrap();
        (info.key.range().max(), stale.get())
    })
}

/// Off unless configured, as Go's `validation.interval`: however long the replicator runs,
/// nothing is verified and the health says so.
#[test]
fn the_scheduled_verify_is_off_by_default() {
    assert_eq!(Config::default().verify_interval, None);
    let site = Site::new();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let events = events(&replicator);
    site.commit(3);
    advance(&replicator, &clock, POLL);
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    for _ in 0..3 {
        advance(&replicator, &clock, EVERY);
    }
    let health = replicator.health();
    assert_eq!(health.verification, Verification::default());
    assert!(!any_verified(&events));
}

/// A run falls due while nothing else would wake the thread: no poll for an hour, no timed
/// checkpoint, maintenance a day away. The thread wakes for the run.
#[test]
fn a_run_due_between_polls_wakes_the_thread() {
    let site = Site::new();
    let (runtime, clock) = fake();
    let rare_polls = Config {
        poll_interval: NonZeroDuration::new(Duration::from_secs(3600)).unwrap(),
        checkpoint: lsr_core::CheckpointConfig {
            interval: None,
            ..lsr_core::CheckpointConfig::default()
        },
        ..verifying_quietly()
    };
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: rare_polls,
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, caught_up);
    // Parked, so the run cannot start with a turn that begins after the clock moves.
    let parked = crate::waiting::seen_or(&replicator, &clock, &|_| false).unwrap();
    assert!(parked.is_none());
    clock.advance(EVERY);
    let health = wait(&replicator, |h| runs(h) == 1);
    assert_eq!(health.verification.runs.passed, 1, "{health:?}");
}

/// The verify thread ends with the replicator: once it is stopped, nothing holds the store.
#[test]
fn the_verify_thread_lets_the_store_go_once_the_replicator_stops() {
    let site = Site::new();
    let store = site.store();
    let held = Arc::downgrade(&store);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: verifying(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, caught_up);
    clock.advance(EVERY);
    wait(&replicator, |h| runs(h) == 1);
    assert!(matches!(
        common::stopped(&replicator, &clock),
        lsr_replica::StopOutcome::Drained { .. }
    ));
    // The verify thread drops its handle on the store as it ends, on its own time.
    let mut looks = 0_u32;
    while held.strong_count() > 0 {
        looks += 1;
        assert!(
            looks < 10_000_000,
            "the verify thread still holds the store"
        );
        std::thread::yield_now();
    }
}

/// A wall clock that steps back before the first run does not add the step to the wait: the
/// run comes within a few intervals of clock, never the hour of the step.
#[test]
fn a_clock_step_back_does_not_put_off_the_scheduled_verify() {
    let site = Site::new();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: verifying(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    site.commit(3);
    advance(&replicator, &clock, POLL);
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    clock.step_back(Duration::from_secs(3600));
    let health = verified_until(&replicator, &clock, |h| runs(h) >= 1);
    assert_eq!(health.verification.runs.passed, 1, "{health:?}");
}

/// The first run is one interval after the start and the next one interval after it; each
/// compares the restore of the transaction the replica holds with the live database, and a
/// clean replica passes.
///
/// The transaction a run verifies is bounded, not pinned: at least the one the replica held
/// when the test saw the engine caught up, at most the one it holds once the run is seen. The
/// replicator's thread runs on its own, and a checkpoint stages a file of its own (a new
/// transaction with no commit of the test's), which can land on either side of the run's read
/// of the live database. Pinning the run to the earlier id failed under load (expected 3, saw
/// 4); pinning it to the later one fails the other way.
#[test]
fn the_scheduled_verify_runs_on_its_interval_and_a_clean_replica_passes() {
    let site = Site::new();
    let (runtime, clock) = fake();
    // A poll short of the first run, an interval after the replicator starts.
    let almost = clock.now().saturating_add(EVERY.saturating_sub(POLL));
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: verifying(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let events = events(&replicator);
    site.commit(3);
    advance(&replicator, &clock, POLL);
    let health = moved_until(&replicator, &clock, (POLL, 240), caught_up);
    advance_to(&replicator, &clock, almost);
    assert_eq!(runs(&replicator.health()), 0, "not due yet");
    clock.advance(POLL);
    let first = wait(&replicator, |h| runs(h) == 1);
    // The next run is due an interval after this one ended, on the clock as it reads now (the
    // fake clock does not move while the test waits): a poll short of it.
    let almost = clock.now().saturating_add(EVERY.saturating_sub(POLL));
    let check = first.verification;
    assert_eq!(check.runs.passed, 1, "{check:?}");
    let verified = check.last_good.map(|(txid, _)| txid);
    assert!(
        replicated(&health) <= verified && verified <= replicated(&first),
        "{verified:?} outside {:?}..={:?}",
        replicated(&health),
        replicated(&first)
    );
    assert_eq!(check.failing, None);
    assert_eq!(check.kept_restore_point, None);
    assert_eq!(check.worst_finding, None);
    assert!(!first.is_degraded());
    let seen = next_verified(&replicator, &events);
    assert!(
        matches!(seen, (txid, VerifyOutcome::Passed { pages }) if Some(txid) == verified && pages > 0),
        "{seen:?}"
    );
    site.commit(2);
    advance(&replicator, &clock, POLL);
    let newer = moved_until(&replicator, &clock, (POLL, 240), caught_up);
    advance_to(&replicator, &clock, almost);
    assert_eq!(
        runs(&replicator.health()),
        1,
        "an interval after the last run"
    );
    clock.advance(POLL);
    let second = wait(&replicator, |h| runs(h) == 2);
    assert_eq!(second.verification.runs.passed, 2);
    let verified_again = second.verification.last_good.map(|(txid, _)| txid);
    assert!(
        replicated(&newer) <= verified_again && verified_again <= replicated(&second),
        "{verified_again:?} outside {:?}..={:?}",
        replicated(&newer),
        replicated(&second)
    );
    assert!(
        verified_again > verified,
        "the second run verified the second batch"
    );
    site.assert_restores(&*site.store());
}

/// A page of the replica rewritten through the store (every file still verifies) is found
/// by the next run: a degraded state naming the page and the transaction, an event, and
/// retention pinned to the last run that passed. Replication goes on, and a later run that
/// passes (after a snapshot rewrites every page) clears it.
#[test]
fn a_wrong_page_in_the_replica_is_degraded_with_the_page_and_txid_and_pins_the_last_good_point() {
    let site = Site::new();
    let store = site.store();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        Arc::clone(&store),
        StartOptions {
            config: verifying_quietly(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let events = events(&replicator);
    // The boot's first file goes up before any commit: a commit that beats the boot is inside
    // that one file, nothing is left to compact, and the schedule then writes no level-1 file
    // and no level-9 snapshot for a day (see `settle_maintenance`).
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    site.commit(3);
    advance(&replicator, &clock, POLL);
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    // Before the transaction it corrupts: a snapshot ending there would hide the page.
    settle_maintenance(&replicator, &clock, &site);
    clock.advance(EVERY);
    // The point the run verified, not the replicated one read when a poll's health was first
    // written: that can still name a file before the commits' (the thread reports at the start
    // of a turn), and the run verifies the newest file.
    let good = wait(&replicator, |h| h.verification.runs.passed == 1)
        .verification
        .last_good
        .map(|(txid, _)| txid)
        .unwrap();
    site.commit(2);
    advance(&replicator, &clock, POLL);
    let health = moved_until(&replicator, &clock, (POLL, 240), |h| {
        caught_up(h) && replicated(h) > Some(good)
    });
    let (txid, page) = rewrite_newest_page(&site);
    assert_eq!(Some(txid), replicated(&health));
    // The schedule counts from the boot, not from a run the test saw, so a run can also pass
    // before the rewrite (even at this very transaction) and move the last good point: the
    // pin is whatever passed last.
    let failed = verified_until(&replicator, &clock, |h| h.verification.runs.failed == 1);
    let failing = failed.verification.failing.unwrap();
    assert_eq!(failing.txid, txid);
    assert!(
        matches!(failing.found, Mismatch::Pages { first, pages: 1, .. } if first == page),
        "{failing:?}"
    );
    let kept = failed.verification.kept_restore_point;
    assert_eq!(kept, failed.verification.last_good.map(|(txid, _)| txid));
    assert!(kept >= Some(good), "{kept:?} below {good:?}");
    assert!(failed.is_degraded());
    assert_eq!(failed.phase, Phase::Running, "a degraded state, not a stop");
    // The health is written before the event goes out, and the events of earlier passes come first.
    let seen = loop {
        let seen = next_verified(&replicator, &events);
        if !matches!(seen.1, VerifyOutcome::Passed { .. }) {
            break seen;
        }
    };
    assert!(
        matches!(seen, (at, VerifyOutcome::Failed(Mismatch::Pages { first, .. })) if at == txid && first == page),
        "{seen:?}"
    );
    site.commit(1);
    advance(&replicator, &clock, POLL);
    let went_on = moved_until(&replicator, &clock, (POLL, 240), |h| {
        caught_up(h) && replicated(h) > Some(txid)
    });
    // A snapshot rewrites every page; the next run passes and lets the read lock go.
    replicator.request_snapshot();
    site.commit(1);
    advance(&replicator, &clock, POLL);
    let fixed = moved_until(&replicator, &clock, (POLL, 240), |h| {
        caught_up(h) && h.resnapshot.is_none() && replicated(h) > replicated(&went_on)
    });
    // A run that fell due during the catch-up may have passed at an earlier point already, so
    // wait for one at the snapshot's point or later (the engine goes on staging files of its own
    // as the clock moves, so the point a run reads can be past the one the test saw).
    let at_least =
        |h: &Health| h.verification.last_good.map(|(txid, _)| txid) >= replicated(&fixed);
    let passed = verified_until(&replicator, &clock, |h| {
        at_least(h) && h.verification.failing.is_none()
    });
    assert_eq!(passed.verification.failing, None);
    assert_eq!(passed.verification.kept_restore_point, None);
    assert!(at_least(&passed), "{:?}", passed.verification);
    assert!(!passed.is_degraded());
}

/// A file replica whose listings, made on the verify thread only, wait until the test opens
/// the gate: a scheduled verify stuck in a slow store call.
struct Gated {
    inner: FsStore,
    gate: Mutex<Gate>,
    changed: Condvar,
}

/// Both facts sit under the one lock the condition variable waits with: a change made without
/// it can fall between a waiter's look and its wait, and its wake is lost.
#[derive(Default)]
struct Gate {
    entered: bool,
    open: bool,
}

impl Gated {
    fn new(site: &Site) -> Self {
        Self {
            inner: FsStore::new(&site.replica),
            gate: Mutex::new(Gate::default()),
            changed: Condvar::new(),
        }
    }

    fn hold_if_verifying(&self) {
        if std::thread::current().name() != Some("lsr-verify") {
            return;
        }
        let mut gate = self.gate.lock().unwrap();
        gate.entered = true;
        self.changed.notify_all();
        let (_gate, timeout) = self
            .changed
            .wait_timeout_while(gate, PATIENCE, |gate| !gate.open)
            .unwrap();
        assert!(!timeout.timed_out(), "the test never opened the gate");
    }

    fn wait_entered(&self) {
        let gate = self.gate.lock().unwrap();
        let (_gate, timeout) = self
            .changed
            .wait_timeout_while(gate, REAL_PATIENCE, |gate| !gate.entered)
            .unwrap();
        assert!(!timeout.timed_out(), "the verify never listed");
    }

    fn release(&self) {
        self.gate.lock().unwrap().open = true;
        self.changed.notify_all();
    }
}

impl ObjectStore for Gated {
    type Upload = <FsStore as ObjectStore>::Upload;

    /// Forwards to the store it wraps.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.hold_if_verifying();
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.inner.read(key, offset, len).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        self.inner
            .begin_sized_upload(key, created_at, mode, len)
            .await
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys).await
    }
}

/// A run whose restore matches the live database still fails when its listing finds the
/// newest history out of reach: here a hole opens after the transaction it restores, while
/// it waits inside the store.
#[test]
fn a_run_that_restores_but_finds_the_newest_out_of_reach_fails_as_unrestorable() {
    let site = Site::new();
    let gated = Arc::new(Gated::new(&site));
    let store: Arc<dyn DynStore> = Arc::<Gated>::clone(&gated);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: verifying_quietly(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    // The boot's first file goes up before any commit (see the test above, `settle_maintenance`).
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    site.commit(1);
    advance(&replicator, &clock, POLL);
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    settle_maintenance(&replicator, &clock, &site);
    clock.advance(EVERY);
    gated.wait_entered();
    let mut last = replicated(&replicator.health());
    for _ in 0..2 {
        site.commit(1);
        advance(&replicator, &clock, POLL);
        last = replicated(&moved_until(&replicator, &clock, (POLL, 240), |h| {
            caught_up(h) && replicated(h) > last
        }));
    }
    // The second newest level-0 file goes: the newest is past a hole.
    let files = FsStore::new(&site.replica);
    let zero = block_on(files.list(Level::ZERO, None, PageLimit::MAX)).unwrap();
    let hole = zero.files.iter().rev().nth(1).unwrap().key;
    block_on(files.delete(&[hole])).unwrap();
    gated.release();
    let done = wait(&replicator, |h| runs(h) == 1);
    let failing = done.verification.failing.unwrap();
    assert_eq!(
        failing.found,
        Mismatch::Unrestorable,
        "{:?}",
        done.verification
    );
}

/// While a run waits inside a store call, commits are still synced and uploaded at each
/// poll: the run's store calls happen on its own thread, never the sync task's.
#[test]
fn a_verify_stuck_in_the_store_does_not_delay_syncs() {
    let site = Site::new();
    let gated = Arc::new(Gated::new(&site));
    let store: Arc<dyn DynStore> = Arc::<Gated>::clone(&gated);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: verifying(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    site.commit(3);
    advance(&replicator, &clock, POLL);
    let verified_at = replicated(&moved_until(&replicator, &clock, (POLL, 240), caught_up));
    clock.advance(EVERY);
    gated.wait_entered();
    let mut last = verified_at;
    for _ in 0..3 {
        site.commit(2);
        advance(&replicator, &clock, POLL);
        let health = moved_until(&replicator, &clock, (POLL, 240), |h| {
            caught_up(h) && replicated(h) > last
        });
        assert_eq!(runs(&health), 0, "the run is still in the store");
        last = replicated(&health);
    }
    gated.release();
    let done = wait(&replicator, |h| runs(h) == 1);
    assert_eq!(done.verification.runs.passed, 1, "{:?}", done.verification);
    assert_eq!(
        done.verification.last_good.map(|(txid, _)| txid),
        verified_at
    );
    site.assert_restores(&*site.store());
}

/// The fake park, told apart by who waits: a paced read is the only caller of [`Park::park`]
/// (the thread's loop waits in [`Park::park_from`]). So a paced wait moves the clock to its own
/// end, and the loop's waits stay for the test to move. The wait [`Self::hold_next`] holds
/// stops for the test, then waits on the fake park, so what the test did lands during it.
struct PacedWaits {
    fake: Arc<dyn Park>,
    clock: FakeClockHandle,
    hold: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

impl PacedWaits {
    /// Holds the next paced wait: the receiver hears that it is there, and a send lets it wait.
    fn hold_next(&self) -> (Receiver<()>, Sender<()>) {
        let (there, heard) = channel();
        let (go, gone) = channel();
        *self.hold.lock().unwrap() = Some((there, gone));
        (heard, go)
    }
}

impl Park for PacedWaits {
    fn park(&self, until: Option<Timestamp>) {
        let held = self.hold.lock().unwrap().take();
        if let Some((there, go)) = held {
            there.send(()).unwrap();
            go.recv().unwrap();
            self.fake.park(until);
        } else if let Some(until) = until {
            self.clock
                .advance(until.saturating_duration_since(self.clock.now()));
        }
    }

    fn park_from(&self, until: Option<Timestamp>, read: Timestamp) {
        self.fake.park_from(until, read);
    }

    fn unpark(&self) {
        self.fake.unpark();
    }
}

/// A stop that lands while a paced read waits does not wait for the thread's next poll. The
/// read waits on the thread's own park, so the stop's wake ends that wait and must still reach
/// the thread's loop.
#[test]
fn a_stop_during_a_paced_read_does_not_wait_for_the_next_poll() {
    let site = Site::new();
    // Pages in the database file itself: a page the WAL holds is read from the WAL, unpaced.
    site.commit(50);
    site.app
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .unwrap();
    let gated = Arc::new(Gated::new(&site));
    let store: Arc<dyn DynStore> = Arc::<Gated>::clone(&gated);
    let (runtime, clock) = fake();
    let park = Arc::new(PacedWaits {
        fake: Arc::clone(&runtime.park),
        clock: clock.clone(),
        hold: Mutex::new(None),
    });
    // Nothing but the verify and the poll falls due in the minutes this runs for.
    let config = Config {
        poll_interval: NonZeroDuration::new(EVERY).unwrap(),
        checkpoint: CheckpointConfig {
            interval: None,
            ..CheckpointConfig::default()
        },
        snapshot_read_limit: NonZeroU64::new(1 << 20),
        ..verifying_quietly()
    };
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config,
            runtime: Some(Runtime {
                park: Arc::<PacedWaits>::clone(&park),
                ..runtime
            }),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, caught_up);
    let parked = waiting::seen_or(&replicator, &clock, &|_| false).unwrap();
    assert!(parked.is_none());
    let (reading, go) = park.hold_next();
    clock.advance(EVERY);
    reading.recv_timeout(REAL_PATIENCE).unwrap_or_else(|err| {
        panic!(
            "the verify's read never waited ({err}): {:?}",
            replicator.health()
        )
    });
    // The thread is held inside the tick that reads, so the next tick counted is that one.
    let before = replicator.health().counters.ticks;
    let stop = replicator.stop(PATIENCE);
    go.send(()).unwrap();
    // The read is over once its tick is. Not once the verify is in the store: a stop that ends
    // before the verify's new thread first runs closes the hand-off, and that run never starts.
    // One that does start stays behind the gate, so its end wakes nothing.
    wait(&replicator, |h| h.counters.ticks > before);
    // Half a poll interval: a stop that waits for the poll is not there by then.
    moved_until(&replicator, &clock, (POLL, 30), |h| {
        matches!(h.phase, Phase::Stopped(_))
    });
    let outcome = stop.wait().outcome;
    assert!(
        matches!(outcome, StopOutcome::Drained { .. }),
        "{outcome:?}"
    );
    gated.release();
}

/// [`settle_maintenance`] from a replica whose snapshot holds every level-0 file, as when the
/// boot's snapshot was taken after the test's commit was uploaded: crossing the day boundary
/// then finds nothing above the snapshot for level 1, and the checkpoint the crossing runs
/// stages its file after that pass, so no level-1 file comes that day unless the helper gives
/// level 1 a source first. It failed under load as "no level-9 snapshot and level-1 file after
/// 10 polls: [0000/1-2, 0000/3-3, 0000/4-4, 0000/5-5, 0009/1-4]".
#[test]
fn settling_lands_a_level_one_file_when_the_snapshot_holds_every_file() {
    let site = Site::new();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: verifying_quietly(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    // A commit that beats the boot is in its files, and the snapshot that follows holds them all.
    site.commit(1);
    let store = FsStore::new(&site.replica);
    let newest = |level: Level| {
        block_on(store.list(level, None, PageLimit::MAX))
            .unwrap()
            .files
            .last()
            .map(|file| file.key.range().max())
    };
    parked_until(&replicator, &clock, &site, || {
        newest(Level::SNAPSHOT).is_some()
    });
    assert!(newest(Level::ZERO) <= newest(Level::SNAPSHOT));
    assert_eq!(newest(Level::new(1).unwrap()), None);
    settle_maintenance(&replicator, &clock, &site);
    assert!(newest(Level::new(1).unwrap()).is_some());
}
