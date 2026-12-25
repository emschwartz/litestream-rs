//! Fail-stop for the library: while writes are held the replicator keeps the database's write
//! lock (`docs/decisions/D192.md`), so every writer gets SQLite's "database is locked"
//! (`SQLITE_BUSY`) whether or not `Replicator::app_connection` set it up, in this process or
//! another, while reads go on; a trip that clears by itself lets writes through without anyone
//! acting. Every probe waits for no lock (`busy_timeout = 0`), so a write the lock blocks fails
//! at once.

#![expect(
    clippy::unwrap_used,
    reason = "the helpers fail the test on a setup error, as the tests do"
)]

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use lsr_replica::StartOptions;
use lsr_replica::{
    Config, DynStore, Event, EventSink, Gate, IfReplicationStops, NonZeroDuration, Phase,
    Readiness, Replicator, Trip, WhyBlocked, Writes,
};
use rusqlite::Connection;

use crate::common::{self, PATIENCE, Site, config, fake, wait};

const POLL: Duration = Duration::from_secs(1);

/// SQLite's "database is locked".
fn locked(err: &rusqlite::Error) -> bool {
    err.sqlite_error().map(|e| e.code) == Some(rusqlite::ErrorCode::DatabaseBusy)
}

fn insert(conn: &Connection) -> rusqlite::Result<usize> {
    conn.execute("INSERT INTO t(v) VALUES (randomblob(100))", [])
}

fn rows(site: &Site) -> usize {
    Site::rows(&site.app).len()
}

/// A connection nothing set up, that waits for no lock.
fn probe(site: &Site) -> Connection {
    let conn = Connection::open(&site.db).unwrap();
    conn.busy_timeout(Duration::ZERO).unwrap();
    conn
}

/// A connection set up the way an application on a raw handle (sqlx, say) sets one up, with
/// a long busy timeout of its own.
fn raw(site: &Site, replicator: &Replicator) -> Connection {
    let conn = Connection::open(&site.db).unwrap();
    conn.busy_timeout(Duration::from_secs(30)).unwrap();
    #[expect(
        unsafe_code,
        reason = "rusqlite hands out the raw handle only through an unsafe fn"
    )]
    // SAFETY: the handle is used only while `conn` lives, by this thread.
    let handle = unsafe { conn.handle() };
    #[expect(
        unsafe_code,
        reason = "the test hands over the raw handle an application would"
    )]
    // SAFETY: `handle` is open on this crate's SQLite and used by no other thread during the call.
    let setup = unsafe { replicator.connection_setup().apply_raw(handle) };
    setup.unwrap();
    conn
}

/// The write-gate events a replicator emitted, in order.
#[derive(Clone, Default)]
struct Gates(Arc<(Mutex<Vec<Event>>, Condvar)>);

impl EventSink for Gates {
    fn event(&mut self, event: &Event) {
        let keep = matches!(
            event,
            Event::WritesBlocked { .. }
                | Event::WritesAllowed
                | Event::Engine(
                    lsr_core::Event::WritesHeld { .. } | lsr_core::Event::Checkpointed { .. }
                )
        );
        if keep {
            self.0.0.lock().unwrap().push(event.clone());
            self.0.1.notify_all();
        }
    }
}

impl Gates {
    fn changes(&self) -> Vec<Event> {
        let events = self.0.0.lock().unwrap();
        events
            .iter()
            .filter(|e| matches!(e, Event::WritesBlocked { .. } | Event::WritesAllowed))
            .cloned()
            .collect()
    }
}

/// Wakes the thread blocked in [`block_on`].
struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs a future to its end on this thread, with no runtime.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
}

/// Under `hold-start` (the default), a store that refuses before the first listing holds
/// writes: a connection `app_connection` set up, one set up on a raw handle, and one nothing
/// set up all get "database is locked" at once, and a read goes on. The first listing lets all
/// three through.
#[test]
fn a_refusal_at_boot_blocks_every_writer_until_the_first_listing() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.refuse.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    replicator.app_connection(&site.app).unwrap();
    let raw = raw(&site, &replicator);
    let probe = probe(&site);
    let refused = WhyBlocked::Tripped(Trip::RefusedAtStart);
    let held = wait(&replicator, |h| h.writes == Writes::Blocked(refused));
    assert!(matches!(held.fail_stop.gate(), Gate::Held(_)));
    assert!(replicator.connection_setup().writes_held());
    let before = rows(&site);
    for conn in [&site.app, &raw, &probe] {
        let err = insert(conn).unwrap_err();
        assert!(locked(&err), "{err}");
    }
    assert_eq!(rows(&site), before, "reads go on");

    faulty.refuse.store(false, Ordering::SeqCst);
    clock.advance(POLL);
    wait(&replicator, |h| h.writes == Writes::Allowed);
    assert!(!replicator.connection_setup().writes_held());
    for conn in [&site.app, &raw, &probe] {
        insert(conn).unwrap();
    }
    assert_eq!(rows(&site), before + 3);
}

/// Writes are held from the start until the boot is judged, under the default: `ready` (the
/// future) and `wait_booted` answer `Readiness::Ready` only once they go through again, and the change
/// is told once each way.
#[test]
fn writes_are_held_while_the_boot_is_pending() {
    let site = Site::new();
    let faulty = site.faulty();
    let stall = faulty.stall_lists.lock().unwrap();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, _clock) = fake();
    let gates = Gates::default();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            events: Some(Box::new(gates.clone())),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let probe = probe(&site);
    assert_eq!(
        replicator.health().writes,
        Writes::Blocked(WhyBlocked::Booting)
    );
    assert_eq!(replicator.health().fail_stop.gate(), Gate::Pending);
    let err = insert(&probe).unwrap_err();
    assert!(locked(&err), "{err}");
    assert_eq!(replicator.wait_booted(Duration::ZERO), Readiness::TimedOut);

    drop(stall);
    assert_eq!(block_on(replicator.ready(PATIENCE)), Readiness::Ready);
    assert_eq!(replicator.health().writes, Writes::Allowed);
    assert_eq!(replicator.wait_booted(Duration::ZERO), Readiness::Ready);
    insert(&probe).unwrap();
    let stopped = replicator.stop(PATIENCE).wait().outcome;
    assert!(
        matches!(stopped, lsr_replica::StopOutcome::Drained { .. }),
        "{stopped:?}"
    );
    assert_eq!(
        gates.changes(),
        vec![
            Event::WritesBlocked {
                why: WhyBlocked::Booting
            },
            Event::WritesAllowed,
        ]
    );
}

/// A boot that panics releases held writes as one that fails does: once it has gone on for 15
/// seconds (`BOOT_UNDECIDED_BOUND`), and not before, however long the wait before the next
/// try.
#[test]
fn a_boot_that_keeps_panicking_releases_held_writes_at_the_bound() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panic_always.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: Config {
                retry_interval: NonZeroDuration::new(Duration::from_secs(60)).unwrap(),
                ..config()
            },
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let probe = probe(&site);
    wait(&replicator, |h| h.counters.panics == 1);
    clock.advance(Duration::from_secs(14));
    let early = crate::waiting::seen_or(&replicator, &clock, &|h| h.writes == Writes::Allowed);
    assert!(early.unwrap().is_none(), "released before the bound");
    let err = insert(&probe).unwrap_err();
    assert!(locked(&err), "{err}");
    clock.advance(POLL);
    let released = wait(&replicator, |h| h.writes == Writes::Allowed);
    assert_eq!(released.counters.panics, 1, "{released:?}");
    insert(&probe).unwrap();
}

/// Holds the replicator's thread in the event sink on the engine's `Booted` event, the moment
/// between the boot's decision and the step that stages its snapshot, until the test lets go.
#[derive(Clone, Default)]
struct HoldAtBoot(Arc<(Mutex<(bool, bool)>, Condvar)>);

impl EventSink for HoldAtBoot {
    fn event(&mut self, event: &Event) {
        if !matches!(event, Event::Engine(lsr_core::Event::Booted { .. })) {
            return;
        }
        let (state, signal) = &*self.0;
        let mut state = state.lock().unwrap();
        state.0 = true;
        signal.notify_all();
        while !state.1 {
            state = signal.wait(state).unwrap();
        }
    }
}

impl HoldAtBoot {
    /// Returns once the thread is held.
    fn reached(&self) {
        let (state, signal) = &*self.0;
        let mut state = state.lock().unwrap();
        while !state.0 {
            state = signal.wait(state).unwrap();
        }
    }

    fn release(&self) {
        let (state, signal) = &*self.0;
        state.lock().unwrap().1 = true;
        signal.notify_all();
    }
}

/// The hold ends once the start is decided, not once its snapshot is staged
/// (`docs/decisions/D201.md`): while the thread is held right after the boot's decision, before
/// the step that reads the database for the snapshot, the start is judged, writes go through and
/// a second connection commits. The snapshot and the files after it restore every commit.
#[test]
fn writes_go_through_before_the_boot_snapshot_is_staged() {
    let site = Site::new();
    site.commit(3);
    let (runtime, _clock) = fake();
    let hold = HoldAtBoot::default();
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            events: Some(Box::new(hold.clone())),
            ..StartOptions::default()
        },
    )
    .unwrap();
    hold.reached();
    let health = replicator.health();
    assert_eq!(health.writes, Writes::Allowed);
    assert!(
        health.resnapshot.is_some(),
        "the snapshot is still owed: {health:?}"
    );
    assert_eq!(replicator.wait_booted(Duration::ZERO), Readiness::Ready);
    let probe = probe(&site);
    insert(&probe).unwrap();
    hold.release();
    // The wait `Replicator::ready`'s docs give for the first snapshot on the replica.
    let on_replica = replicator.wait_until(PATIENCE, |h| {
        h.resnapshot.is_none() && h.unreplicated_since.is_none() && h.replicated.is_some()
    });
    assert!(on_replica.is_some(), "{:?}", replicator.health());
    site.assert_restores(site.store().as_ref());
    site.commit(2);
    let stopped = replicator.stop(PATIENCE).wait().outcome;
    assert!(
        matches!(stopped, lsr_replica::StopOutcome::Drained { .. }),
        "{stopped:?}"
    );
    assert_eq!(rows(&site), 6);
    site.assert_restores(site.store().as_ref());
}

/// Under `report` writes are never held, not even while the boot is pending, though health
/// says why it tripped.
#[test]
fn report_never_blocks_a_write() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.refuse.store(true, Ordering::SeqCst);
    let stall = faulty.stall_lists.lock().unwrap();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, _clock) = fake();
    let report = Config {
        if_replication_stops: IfReplicationStops::Report,
        ..config()
    };
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: report,
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let probe = probe(&site);
    assert_eq!(replicator.health().writes, Writes::Allowed);
    insert(&probe).unwrap();
    drop(stall);
    let tripped = wait(&replicator, |h| h.fail_stop.trip().is_some());
    assert_eq!(tripped.fail_stop.gate(), Gate::Allowed);
    assert_eq!(tripped.writes, Writes::Allowed);
    insert(&probe).unwrap();
}

/// Health's lag survives a restart: a commit staged and never uploaded keeps its age when the
/// replicator starts again, where it used to count from the new start (issue #115).
///
/// The age it keeps is the staged file's: the clock's reading when the engine staged it. No
/// time health reports before the restart is that reading. `synced` carries the time the
/// tick began, which is earlier when the clock moves while the tick runs, and the first
/// sighting of the commit's WAL frames is earlier still and is this process's alone
/// (`docs/decisions.md` D80, D85). Comparing with either failed under load, so the bound is
/// the clock itself: the file was staged before the first replicator went away.
///
/// The restarted process does not know the file's age at its first reading: until its upload
/// task has looked at the file, health shows the restart's own time when WAL frames are
/// unsynced, or none at all. Each of those readings is replaced within a tick or two, so the
/// test waits for the reading that dates the file (`docs/decisions/D635.md`). `wal_left` is a
/// commit the first process never synced, which makes the first reading the restart's time
/// every time; without it, how the first process's drain races the clock decides.
fn a_restart_keeps_the_age_of_staged_commits(wal_left: bool) {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.fail_uploads.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        Arc::clone(&store),
        StartOptions {
            config: config(),
            runtime: Some(runtime.clone()),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.phase == Phase::Running);
    site.commit(1);
    clock.advance(POLL);
    wait(&replicator, |h| {
        h.unreplicated_since.is_some() && h.synced > h.replicated
    });
    drop(replicator);
    let stopped_at = clock.now();
    clock.advance(Duration::from_secs(120));
    if wal_left {
        site.commit(1);
    }
    let again = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let after = wait(&again, |h| {
        h.phase == Phase::Running
            && h.unreplicated_since
                .is_some_and(|since| since <= stopped_at)
    });
    assert!(after.unreplicated_since.unwrap() <= stopped_at);
}

#[test]
fn a_restart_keeps_the_age_of_a_commit_off_the_replica() {
    a_restart_keeps_the_age_of_staged_commits(false);
}

#[test]
fn a_restart_over_unsynced_wal_still_dates_the_staged_commits_from_their_files() {
    a_restart_keeps_the_age_of_staged_commits(true);
}

/// Every directory under `dir`, `dir` included, set to `mode`.
fn chmod_dirs(dir: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    let mut stack = vec![dir.to_path_buf()];
    let mut all = Vec::new();
    while let Some(at) = stack.pop() {
        for entry in std::fs::read_dir(&at).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                stack.push(entry.path());
            }
        }
        all.push(at);
    }
    for at in all {
        std::fs::set_permissions(at, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

/// A replicator restarted over and over, each process living a few seconds, over a staging
/// directory that takes no new file (a full filesystem, modelled as a directory that refuses
/// creates): nothing is ever staged, so no staged file carries the age of the commit from one
/// process to the next. The age health reports must still grow across the restarts, dated from
/// the database's last write, so an alert on it fires within the bound's worth of restarts
/// (issue #331, `docs/decisions/D197.md`).
#[test]
fn a_crash_loop_over_a_staging_disk_that_takes_nothing_reports_a_growing_age() {
    let site = Site::new();
    let store = site.store();
    let (runtime, clock) = fake();
    let first = Replicator::start(
        &site.db,
        Arc::clone(&store),
        StartOptions {
            config: config(),
            runtime: Some(runtime.clone()),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&first, |h| h.phase == Phase::Running);
    site.commit(1);
    clock.advance(POLL);
    let caught = wait(&first, |h| {
        h.replicated.is_some()
            && h.replicated.map(|(txid, _)| txid) == h.synced.map(|(txid, _)| txid)
            && h.unreplicated_since.is_none()
    });
    let written_at = caught.replicated.unwrap().1;
    drop(first);
    let staging = site.dir.path().join(".app.db-litestream");
    chmod_dirs(&staging, 0o555);
    let refused = std::fs::File::create_new(staging.join("ltx").join("0").join("probe"));
    assert!(
        refused.is_err(),
        "the staging directory still takes files (a process that ignores modes, such as root, \
         cannot run this test)"
    );
    site.commit(2);
    // The commits were written at the first process's last reading of the fake clock.
    let written = std::time::UNIX_EPOCH
        + Duration::from_millis(u64::try_from(written_at.unix_millis()).unwrap());
    for name in ["app.db", "app.db-wal"] {
        let file = std::fs::File::options()
            .write(true)
            .open(site.dir.path().join(name))
            .unwrap();
        file.set_modified(written).unwrap();
    }
    let mut oldest = None;
    for _ in 0..6 {
        clock.advance(Duration::from_secs(120));
        let again = Replicator::start(
            &site.db,
            Arc::clone(&store),
            StartOptions {
                config: config(),
                runtime: Some(runtime.clone()),
                ..StartOptions::default()
            },
        )
        .unwrap();
        let health = wait(&again, |h| h.unreplicated_since == Some(written_at));
        oldest = health.unreplicated_since;
        drop(again);
    }
    chmod_dirs(&staging, 0o755);
    let age = clock.now().unix_millis() - oldest.unwrap().unix_millis();
    assert!(
        age >= 6 * 120_000 - 1_000,
        "the age after six restarts is {age} ms, dated {oldest:?}"
    );
}
