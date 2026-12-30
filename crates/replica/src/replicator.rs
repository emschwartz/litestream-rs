//! The handle, the state it shares with its thread, and the stop's outcome.
//!
//! [`Shared`] is everything the thread and the handles both touch: a [`State`] the thread
//! writes after every tick (read by `health`, `wait_booted` and [`StopFuture`] under one lock,
//! never across I/O), a condition variable signalled with each write, and the pending commands.
//! Commands are not a queue but slots, each idempotent (stop with the earliest deadline asked,
//! a snapshot asked, the newest event sink), so they are bounded by construction; setting one
//! unparks the thread.
//!
//! One replicator per database file in a process: a registry keyed by device and inode, not by
//! path, refuses a second `start` while the first is running and waits for one that is
//! draining, up to its shutdown grace. The thread takes itself out of the registry after it has
//! closed its connections.
//!
//! The last handle is found by a token every clone shares, not by `Arc::strong_count` on the
//! shared state (the thread holds that too). Dropping it asks for a stop with the shutdown
//! grace and returns at once.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::thread::JoinHandle;
use std::time::Duration;
use std::{fmt, io};

use lsr_core::{Clock, Gate, StopCause, Task, Unfinished, blocks_writes};
use lsr_ltx::Timestamp;
use lsr_sqlite::{
    CommitWake, ConnectionSetup, DatabaseFile, OpenConnections, Sqlite, SqliteConfig, WriteGate,
    WritesHeld,
};

use crate::config::Config;
use crate::error::StartError;
use crate::events::EventSink;
use crate::health::{FailStop, Gone, Health, Phase, Readiness, StopOutcome, StopReport, Writes};
use crate::meta::{Followed, Following, MetaLock, read_followed, read_takeover, write_followed};
use crate::readers::ReaderGuard;
use crate::runtime::{CALLER_SLICE, Park, Runtime, later, lock};
use crate::store::{DynStore, Meters};
use crate::thread::Worker;

/// What the thread writes and the handles read.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) health: Health,
    pub(crate) booted: bool,
    /// How the thread ended; set once.
    pub(crate) outcome: Option<StopOutcome>,
    /// When the tick now running began; `None` between ticks.
    pub(crate) tick_began: Option<Timestamp>,
    /// What is not on the replica, as of the last tick.
    pub(crate) left: Unfinished,
    /// The earliest deadline a stop was asked with, when one was: every wait for the stop ends
    /// by it, and a `start` on the same file may wait for this replicator.
    pub(crate) stop_by: Option<Timestamp>,
}

/// The commands waiting for the thread.
#[derive(Default)]
pub(crate) struct Commands {
    pub(crate) stop: Option<Timestamp>,
    pub(crate) snapshot: bool,
    pub(crate) final_retention: bool,
    pub(crate) final_snapshot: bool,
    pub(crate) sink: Option<Box<dyn EventSink>>,
}

/// Everything the thread and the handles share.
pub(crate) struct Shared {
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) park: Arc<dyn Park>,
    pub(crate) database: DatabaseFile,
    /// The WAL's path, for a stop cut off inside a tick: its length then bounds what is left.
    pub(crate) wal: PathBuf,
    pub(crate) grace: Duration,
    pub(crate) readers: Arc<AtomicUsize>,
    pub(crate) meters: Arc<Meters>,
    /// Whether the write gate holds the application's writes now: the busy handler
    /// `app_connection` installs and the engine's checkpointer read it.
    pub(crate) writes_held: WritesHeld,
    /// The application connections `connection_setup` set up that are open now.
    pub(crate) connections: OpenConnections,
    /// While the worker thread is parked waiting for a held sync to come due, WAL commit hooks
    /// suppress redundant unparks until this clock timestamp (unix millis); `i64::MIN` when
    /// wakes are not suppressed.
    pub(crate) coalesce_until: AtomicI64,
    /// Listings of staging this thread made to count what a stop would leave.
    #[cfg(test)]
    pub(crate) staged_listings: AtomicUsize,
    pid: u32,
    state: Mutex<State>,
    changed: Condvar,
    commands: Mutex<Commands>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared")
            .field("database", &self.database)
            .field("state", &*lock(&self.state))
            .finish_non_exhaustive()
    }
}

static ACTIVE: Mutex<BTreeMap<DatabaseFile, Arc<Shared>>> = Mutex::new(BTreeMap::new());

impl Shared {
    fn new(path: &Path, database: DatabaseFile, config: &Config, runtime: &Runtime) -> Self {
        let now = runtime.clock.now();
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        Self {
            clock: Arc::clone(&runtime.clock),
            park: Arc::clone(&runtime.park),
            database,
            wal: PathBuf::from(wal),
            grace: config.shutdown_grace,
            readers: Arc::new(AtomicUsize::new(0)),
            meters: Arc::new(Meters::default()),
            writes_held: WritesHeld::new(),
            connections: OpenConnections::new(),
            coalesce_until: AtomicI64::new(i64::MIN),
            #[cfg(test)]
            staged_listings: AtomicUsize::new(0),
            pid: std::process::id(),
            state: Mutex::new(State {
                health: Health::new(now),
                booted: false,
                outcome: None,
                tick_began: None,
                // Nothing is measured before the first tick ends. A cut-off stop raises the bytes
                // to the WAL's length; nothing raises the files.
                left: Unfinished {
                    unsynced_wal_bytes: Some(0),
                    staged_not_uploaded: None,
                },
                stop_by: None,
            }),
            changed: Condvar::new(),
            commands: Mutex::new(Commands::default()),
            thread: Mutex::new(None),
        }
    }

    /// The WAL file's length, from a stat of its path; `None` when there is no file or the stat
    /// fails.
    pub(crate) fn wal_len(&self) -> Option<u64> {
        std::fs::metadata(&self.wal).ok().map(|meta| meta.len())
    }

    fn forked(&self) -> bool {
        std::process::id() != self.pid
    }

    /// Changes the state and wakes every waiter.
    pub(crate) fn update<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let out = change(&mut lock(&self.state));
        self.changed.notify_all();
        out
    }

    pub(crate) fn take_commands(&self) -> Commands {
        std::mem::take(&mut *lock(&self.commands))
    }

    fn command(&self, set: impl FnOnce(&mut Commands)) {
        set(&mut lock(&self.commands));
        self.park.unpark();
    }

    fn ask_stop(&self, deadline: Timestamp) {
        self.update(|state| {
            state.stop_by = Some(state.stop_by.map_or(deadline, |was| was.min(deadline)));
        });
        self.command(|commands| {
            let earlier = commands.stop.map_or(deadline, |was| was.min(deadline));
            commands.stop = Some(earlier);
        });
    }

    /// The thread is gone without having said how it ended.
    fn thread_died(&self) -> bool {
        lock(&self.thread)
            .as_ref()
            .is_some_and(JoinHandle::is_finished)
    }

    /// Waits until `answer` gives one or `deadline` passes on the clock. The clock is read
    /// again at least every [`CALLER_SLICE`], since a fake clock signals nobody when it moves.
    fn wait_for<T>(
        &self,
        deadline: Option<Timestamp>,
        mut answer: impl FnMut(&State, bool) -> Option<T>,
    ) -> Option<T> {
        let mut state = lock(&self.state);
        loop {
            let died = state.outcome.is_none() && self.thread_died();
            if let Some(found) = answer(&state, died) {
                return Some(found);
            }
            if deadline.is_some_and(|deadline| self.clock.now() >= deadline) {
                return None;
            }
            state = self
                .changed
                .wait_timeout(state, CALLER_SLICE)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Waits until `done` holds for a health snapshot or `deadline` passes. The predicate runs
    /// with no lock held, so it may call any method of the handle, `health()` included.
    fn wait_for_health(
        &self,
        deadline: Timestamp,
        done: impl Fn(&Health) -> bool,
    ) -> Option<Health> {
        loop {
            let health = {
                let state = lock(&self.state);
                let died = state.outcome.is_none() && self.thread_died();
                snapshot(&state, died, &self.meters)
            };
            if done(&health) {
                return Some(health);
            }
            if self.clock.now() >= deadline {
                return None;
            }
            // A change between the snapshot and this wait is seen at the latest after one slice.
            let state = lock(&self.state);
            drop(
                self.changed
                    .wait_timeout(state, CALLER_SLICE)
                    .unwrap_or_else(PoisonError::into_inner),
            );
        }
    }

    /// The wakeup callback `ConnectionSetup` installs in `sqlite3_wal_hook`. Holds a `Weak`
    /// reference to `Shared` so a connection that outlives the replicator becomes a no-op and
    /// never keeps the replicator's shared state alive.
    pub(crate) fn commit_wake(self: &Arc<Self>) -> CommitWake {
        let shared = Arc::downgrade(self);
        CommitWake::new(move || {
            let Some(shared) = shared.upgrade() else {
                return;
            };
            let until = shared.coalesce_until.load(Ordering::Acquire);
            if until != i64::MIN && shared.clock.now().unix_millis() < until {
                return;
            }
            shared.park.unpark();
        })
    }

    /// Takes this replicator out of the registry, if it is the one registered.
    pub(crate) fn unregister(self: &Arc<Self>) {
        let mut active = lock(&ACTIVE);
        if active
            .get(&self.database)
            .is_some_and(|entry| Arc::ptr_eq(entry, self))
        {
            active.remove(&self.database);
        }
    }

    /// The thread's last act: the outcome, out of the registry, every waiter woken.
    pub(crate) fn finish(self: &Arc<Self>, outcome: StopOutcome) {
        self.unregister();
        self.update(|state| {
            let outcome = *state.outcome.get_or_insert(outcome);
            state.health.phase = match outcome {
                StopOutcome::Drained { .. } | StopOutcome::DeadlineReached(_) => {
                    Phase::Stopped(StopCause::Shutdown)
                }
                StopOutcome::Stopped(cause) => Phase::Stopped(cause),
                StopOutcome::Gone(gone) => Phase::Gone(gone),
            };
            state.tick_began = None;
        });
    }
}

/// Registers `shared`, waiting for a draining replicator of the same file first.
fn register(shared: &Arc<Shared>) -> Result<(), StartError> {
    for _ in 0..2 {
        let previous = {
            let mut active = lock(&ACTIVE);
            match active.get(&shared.database) {
                None => {
                    active.insert(shared.database.clone(), Arc::clone(shared));
                    return Ok(());
                }
                Some(previous) => Arc::clone(previous),
            }
        };
        if lock(&previous.state).stop_by.is_none() {
            return Err(StartError::AlreadyReplicated);
        }
        let deadline = later(previous.clock.now(), previous.grace);
        previous.wait_for(Some(deadline), |state, died| {
            (state.outcome.is_some() || died).then_some(())
        });
        previous.unregister_if_dead();
    }
    Err(StartError::AlreadyReplicated)
}

impl Shared {
    /// A thread that died without finishing leaves its entry behind; take it out.
    fn unregister_if_dead(self: &Arc<Self>) {
        if self.thread_died() {
            self.unregister();
        }
    }
}

/// One replicated database. Cheap to clone: every clone is the same thread.
#[derive(Clone)]
pub struct Replicator {
    shared: Arc<Shared>,
    /// Held for its drop: the last clone to go asks for the stop.
    _last: Arc<LastHandle>,
}

impl fmt::Debug for Replicator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replicator")
            .field("shared", &self.shared)
            .finish()
    }
}

/// How [`Replicator::start`] starts a replicator. Each field's default is the one a start
/// without it gets: `StartOptions { config, ..StartOptions::default() }`.
#[derive(Default)]
#[expect(missing_debug_implementations, reason = "the event sink is not Debug")]
pub struct StartOptions {
    /// The configuration.
    pub config: Config,
    /// Every source of time, waiting and chance; [`Runtime::system`] when `None`.
    pub runtime: Option<Runtime>,
    /// The event sink, in place before the thread starts so it sees the first boot's events. A
    /// sink set later with [`Replicator::set_events`] may miss them.
    pub events: Option<Box<dyn EventSink>>,
    /// Creates an empty WAL-mode database when nothing is at the path, so a first start against
    /// an empty replica ([`crate::IfMissing::EmptyReplica`]) replicates from scratch, as Go's
    /// does. Without it a missing database is [`StartError::Open`] with `NotFound`. The page
    /// size is SQLite's default; an application that wants another creates the database first.
    pub create_if_missing: bool,
}

/// Shared by every clone of one replicator; its drop is the last handle's.
struct LastHandle {
    shared: Arc<Shared>,
}

impl Drop for LastHandle {
    /// A best-effort `stop(shutdown_grace)`: no I/O and no wait on this thread.
    fn drop(&mut self) {
        let deadline = later(self.shared.clock.now(), self.shared.grace);
        self.shared.ask_stop(deadline);
    }
}

impl Replicator {
    /// Opens the replication connections for the database at `database`, takes the read
    /// transaction that pins the WAL, starts the thread replicating to `store`, and returns.
    /// The first boot (listing the replica, recovering the position) runs on the thread
    /// afterwards and shows in [`Replicator::health`]; no store call happens on the caller's
    /// thread. Call it before the application's connection pool opens.
    ///
    /// It blocks: it opens SQLite, and if a replicator for the same file (device and inode, not
    /// path) is still draining in this process, it waits for it, up to its shutdown grace. An
    /// async application calls it from a blocking task (`spawn_blocking`).
    ///
    /// # Errors
    /// [`StartError`]; nothing is left open or pinned.
    pub fn start(
        database: &Path,
        store: Arc<dyn DynStore>,
        options: StartOptions,
    ) -> Result<Self, StartError> {
        if options.create_if_missing && !database.exists() {
            lsr_sqlite::create_database(database)?;
        }
        Self::start_inner(
            database,
            store,
            options.config,
            options.runtime.unwrap_or_else(Runtime::system),
            options.events,
        )
    }

    fn start_inner(
        database: &Path,
        store: Arc<dyn DynStore>,
        config: Config,
        runtime: Runtime,
        events: Option<Box<dyn EventSink>>,
    ) -> Result<Self, StartError> {
        let open = |err: io::Error| StartError::Open { kind: err.kind() };
        let file = DatabaseFile::of(database).map_err(open)?;
        let meta = config
            .meta_dir_for(database)
            .ok_or(StartError::NoFileName)?;
        let shared = Arc::new(Shared::new(database, file, &config, &runtime));
        register(&shared)?;
        let started = Self::launch(&shared, database, &meta, store, config, runtime, events);
        if started.is_err() {
            shared.unregister();
        }
        started?;
        Ok(Self {
            _last: Arc::new(LastHandle {
                shared: Arc::clone(&shared),
            }),
            shared,
        })
    }

    fn launch(
        shared: &Arc<Shared>,
        database: &Path,
        meta: &Path,
        store: Arc<dyn DynStore>,
        config: Config,
        runtime: Runtime,
        events: Option<Box<dyn EventSink>>,
    ) -> Result<(), StartError> {
        std::fs::create_dir_all(meta).map_err(|err| StartError::MetaDir { kind: err.kind() })?;
        let meta_lock = MetaLock::take(meta)?;
        let takeover = read_takeover(meta);
        let sqlite = Sqlite::open(database)?;
        let mut gate = WriteGate::open(
            database,
            &SqliteConfig::default(),
            shared.writes_held.clone(),
        )?;
        // Check that the path still names the file `start` registered after opening the
        // connections: a file swapped in before or during the opens is refused.
        match DatabaseFile::of(database) {
            Ok(now) if now == shared.database => {}
            Ok(_) => {
                return Err(StartError::Open {
                    kind: io::ErrorKind::NotFound,
                });
            }
            Err(err) => return Err(StartError::Open { kind: err.kind() }),
        }
        // Before anything is staged. A file system without inode numbers has no such record.
        let replaced = match shared.database.inode() {
            Some(inode) => {
                let (replaced, record) = match read_followed(meta, inode) {
                    Followed::This => (None, None),
                    Followed::Unknown => (None, Some(Following::File(inode))),
                    Followed::Other => (Some(inode), Some(Following::Pending)),
                };
                if let Some(record) = record {
                    write_followed(meta, record)
                        .map_err(|err| StartError::MetaDir { kind: err.kind() })?;
                }
                replaced
            }
            None => None,
        };
        if let Some(why) = blocks_writes(config.if_replication_stops, Gate::Pending) {
            // Taken before `start` returns, so nothing the application writes lands before the
            // boot is judged. An application write transaction already open keeps it out; the
            // thread tries again on every turn.
            if gate.hold().is_ok() {
                shared.update(|state| state.health.writes = Writes::Blocked(why));
            }
        }
        // Built here, so a runtime that cannot start fails the start as a thread would.
        let tokio =
            crate::exec::runtime().map_err(|err| StartError::Thread { kind: err.kind() })?;
        let worker = Worker::new(
            Arc::clone(shared),
            sqlite,
            gate,
            database,
            meta,
            store,
            config,
            runtime,
            tokio,
            events,
            meta_lock,
            takeover,
            replaced,
        );
        let handle = crate::stack::spawn("lsr-replica", move || worker.run())
            .map_err(|err| StartError::Thread { kind: err.kind() })?;
        *lock(&shared.thread) = Some(handle);
        Ok(())
    }

    /// Blocks until the replicator is ready (the start was judged and writes go through, not
    /// the first snapshot taken), or cannot be, or until `within` passes on the replicator's
    /// clock: [`Replicator::ready`] for a caller without async.
    #[must_use]
    pub fn wait_booted(&self, within: Duration) -> Readiness {
        if self.shared.forked() {
            return Readiness::Gone(Gone::Forked);
        }
        settle_boot(&self.shared, later(self.shared.clock.now(), within))
    }

    /// Resolves once the replicator is ready: the first boot listed the replica and decided how
    /// this start proceeds (continue from a position, or snapshot for a named cause), so the
    /// write hold that covers it is over (`Readiness::Ready`). Or once it cannot be: the boot
    /// keeps failing (`Degraded`), the replicator stopped, its thread is gone, or `within`
    /// passed on the replicator's clock (`TimedOut`). It answers as
    /// [`Replicator::wait_booted`] does. The future needs no runtime: `.await` it or call
    /// [`Ready::wait`]; a poll that finds no answer starts a thread that waits for it.
    ///
    /// Ready does not mean the first snapshot exists: a start that decided on one takes it in
    /// the background, while the application writes (`docs/decisions/D201.md`), and a stop
    /// only that snapshot can find comes later, as any later stop does. An application that
    /// must wait for the first snapshot to reach the replica waits on health: the snapshot is
    /// staged once `resnapshot` is `None`, and on the replica once `unreplicated_since` is
    /// also `None`:
    ///
    /// ```no_run
    /// # fn wait(replicator: &lsr_replica::Replicator) {
    /// # use std::time::Duration;
    /// let on_replica = replicator.wait_until(Duration::from_secs(600), |h| {
    ///     h.resnapshot.is_none() && h.unreplicated_since.is_none() && h.replicated.is_some()
    /// });
    /// # }
    /// ```
    pub fn ready(&self, within: Duration) -> Ready {
        let deadline = later(self.shared.clock.now(), within);
        let watched = Watched::new(&self.shared, deadline, settle_boot, "lsr-ready");
        if self.shared.forked() {
            return Ready(watched.answered(Readiness::Gone(Gone::Forked)));
        }
        Ready(watched)
    }

    /// Blocks until `done` holds for the health snapshot, or `within` passes on the
    /// replicator's clock; returns the snapshot that satisfied it.
    pub fn wait_until(&self, within: Duration, done: impl Fn(&Health) -> bool) -> Option<Health> {
        if self.shared.forked() {
            return None;
        }
        let deadline = later(self.shared.clock.now(), within);
        self.shared.wait_for_health(deadline, done)
    }

    /// Stops after syncing and uploading everything committed when the drain begins; commits
    /// made while it runs are left for the next start. The deadline is the earlier of
    /// this call's and any earlier stop's, so a second stop with a zero wait shortens a drain,
    /// and ends the earlier call's wait with it.
    /// The future needs no runtime: `.await` it or call [`StopFuture::wait`]. It resolves at the
    /// deadline on the caller's side even if the thread is still inside a request (which can
    /// take up to that request's own deadline); the thread then finishes in the background.
    ///
    /// The report also counts the application connections this replicator set up that are
    /// still open ([`StopReport::open_connections`]); `Event::ConnectionsStillOpen` says the
    /// same to the event sink. The stop never waits for them or refuses for them. Each one
    /// still open when the replicator's connections close makes the next start take a
    /// snapshot, so an application closes its pool before it stops the replicator. Connections
    /// in another process are not seen.
    pub fn stop(&self, within: Duration) -> StopFuture {
        if self.shared.forked() {
            return StopFuture::ready(&self.shared, StopOutcome::Gone(Gone::Forked));
        }
        let deadline = later(self.shared.clock.now(), within);
        self.shared.ask_stop(deadline);
        StopFuture::new(&self.shared, deadline)
    }

    /// A copy of the replicator's state.
    #[must_use]
    pub fn health(&self) -> Health {
        let state = lock(&self.shared.state);
        let died = state.outcome.is_none() && self.shared.thread_died();
        let mut health = snapshot(&state, died, &self.shared.meters);
        if self.shared.forked() {
            health.phase = Phase::Gone(Gone::Forked);
        }
        health
    }

    /// Makes the next sync a snapshot.
    pub fn request_snapshot(&self) {
        self.shared.command(|commands| commands.snapshot = true);
    }

    /// Makes the next stop end with a retention pass once what the drain owes is uploaded, as
    /// Go's `replicate -once -enforce-retention` does: the daemon's retention rules with level-0
    /// deletion off, until nothing more is to be deleted. [`Health::final_retention`] says how it
    /// ended. Ask before calling [`Replicator::stop`].
    pub fn request_final_retention(&self) {
        self.shared
            .command(|commands| commands.final_retention = true);
    }

    /// Makes the next stop end with a level-9 snapshot of the whole database once everything
    /// committed is uploaded, as Go's `replicate -once -force-snapshot` does. It is written
    /// even when the stop's deadline has passed, and is not retried: [`Health::final_snapshot`]
    /// says whether it was written. Ask before calling [`Replicator::stop`].
    pub fn request_final_snapshot(&self) {
        self.shared
            .command(|commands| commands.final_snapshot = true);
    }

    /// Sends every event from the thread's next turn on to `sink`, replacing the sink before
    /// it. Events the thread emitted before it took the sink, the first boot's among them,
    /// went to the sink before it (or nowhere): give the first sink to
    /// [`StartOptions::events`] to see them all.
    pub fn set_events(&self, sink: Box<dyn EventSink>) {
        self.shared.command(|commands| commands.sink = Some(sink));
    }

    /// Held for the length of a long read; while any guard lives the replicator runs no
    /// TRUNCATE checkpoint.
    pub fn long_reader(&self) -> ReaderGuard {
        ReaderGuard::new(&self.shared.readers)
    }

    /// What each of the application's connections may be set up with
    /// ([`ConnectionSetup::apply`], or [`ConnectionSetup::apply_raw`] on a raw handle from
    /// sqlx, diesel or its own FFI): it checks that the connection opens this replicator's
    /// database (device and inode), sets `wal_autocheckpoint = 0`, installs a busy handler
    /// that makes a write fail at once while the replicator holds the application's writes,
    /// instead of after the connection's busy timeout, and installs a `sqlite3_wal_hook` that
    /// wakes the replicator on commits to the main database while respecting
    /// [`Config::sync_interval`] coalescing. Otherwise the busy handler waits as SQLite's
    /// default one does, for the busy timeout the connection had when it was set up.
    ///
    /// Skipping it is safe. Fail-stop holds writes with a write transaction of its own
    /// ([`Health::writes`]), which stops every writer whether or not it was set up, in this
    /// process or another: a connection not set up here meets "database is locked" after its
    /// busy timeout, and runs automatic checkpoints, which cost the replica nothing
    /// ([`crate::Health::app_notice`]). Setting `PRAGMA busy_timeout` afterwards replaces the
    /// handler and loses only the fast failure. When every connection is set up, set
    /// `Config::app_autocheckpoint` to `None` so the replicator expects no application
    /// checkpoints. SQLite's own error is not changed: an application that wants to say more
    /// listens for `Event::WritesBlocked`.
    ///
    /// Each connection set up is counted until it closes, and [`Replicator::stop`] reports the
    /// ones still open ([`crate::StopReport::open_connections`]).
    ///
    /// The value is cheap to clone, `Send` and `'static`, so a pool's per-connection callback
    /// captures it; it never blocks.
    #[must_use]
    pub fn connection_setup(&self) -> ConnectionSetup {
        ConnectionSetup::new(
            self.shared.database.clone(),
            self.shared.writes_held.clone(),
            self.shared.connections.clone(),
        )
        .with_commit_wake(self.shared.commit_wake())
    }

    /// [`Replicator::connection_setup`] applied to one rusqlite connection.
    ///
    /// # Errors
    /// [`crate::SetupError`]: the connection has no file or opens another one, or a setting
    /// failed.
    #[cfg(feature = "rusqlite")]
    pub fn app_connection(
        &self,
        conn: &rusqlite::Connection,
    ) -> Result<(), lsr_sqlite::SetupError> {
        self.connection_setup().apply(conn)
    }
}

fn snapshot(state: &State, died: bool, meters: &Meters) -> Health {
    let mut health = state.health.clone();
    health.counters.store = meters.read();
    health.denial = meters.denial();
    if died {
        health.phase = Phase::Gone(Gone::ThreadDied);
    }
    health
}

fn boot_answer(state: &State, died: bool) -> Option<Readiness> {
    if died {
        return Some(Readiness::Gone(Gone::ThreadDied));
    }
    match state.outcome {
        Some(StopOutcome::Gone(gone)) => return Some(Readiness::Gone(gone)),
        Some(StopOutcome::Stopped(cause)) => return Some(Readiness::Stopped(cause)),
        // A drain before the first boot finished is answered by the phase below, which the
        // outcome set to `Stopped(Shutdown)` under the same lock.
        Some(StopOutcome::Drained { .. } | StopOutcome::DeadlineReached(_)) | None => {}
    }
    // Ready once the boot is judged too: until then writes are held (`Gate::Pending`), so an
    // application told it may go would meet "database is locked".
    if state.booted && state.health.fail_stop != FailStop::Pending {
        return Some(Readiness::Ready);
    }
    if let Phase::Stopped(cause) = state.health.phase {
        return Some(Readiness::Stopped(cause));
    }
    state
        .health
        .task(Task::Sync)
        .map(|degraded| Readiness::Degraded(degraded.cause))
}

/// [`boot_answer`] by `deadline`, blocking the calling thread.
fn settle_boot(shared: &Shared, deadline: Timestamp) -> Readiness {
    shared
        .wait_for(Some(deadline), boot_answer)
        .unwrap_or(Readiness::TimedOut)
}

/// How a stop's wait ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Ended(StopOutcome),
    /// The deadline passed inside a tick: what the tick before it left.
    CutOff(Unfinished),
}

/// The end of a stop, as the thread reports it or, at the deadline, as the caller sees it.
fn stop_answer(state: &State, died: bool, now: Timestamp, deadline: Timestamp) -> Option<Answer> {
    if let Some(outcome) = state.outcome {
        return Some(Answer::Ended(outcome));
    }
    if died {
        return Some(Answer::Ended(StopOutcome::Gone(Gone::ThreadDied)));
    }
    // A later, shorter stop ends this wait too: the thread may never get to see it.
    let deadline = state.stop_by.map_or(deadline, |by| by.min(deadline));
    // Only a tick that began before the deadline and is still running is cut off: the thread
    // is inside a request. One that began at or after it does no store I/O and ends at once.
    let stuck = state.tick_began.is_some_and(|began| began < deadline);
    (now >= deadline && stuck).then_some(Answer::CutOff(state.left))
}

/// The larger of two counts; unknown when either is, as the unknown one may be the larger.
pub(crate) fn raised<N: Ord>(count: Option<N>, least: Option<N>) -> Option<N> {
    count.zip(least).map(|(count, least)| count.max(least))
}

/// What a stop cut off inside a tick reports. `left` was measured before that tick began, which
/// may be minutes ago (one compaction is one tick), and everything committed since is past it:
/// the WAL file's length `wal_len` bounds the unsynced bytes from above, so they are counted
/// high, never low. With no length they are unknown.
fn cut_off(left: Unfinished, wal_len: Option<u64>) -> StopOutcome {
    StopOutcome::DeadlineReached(Unfinished {
        unsynced_wal_bytes: raised(left.unsynced_wal_bytes, wal_len),
        ..left
    })
}

/// [`stop_answer`], blocking the calling thread. The WAL is measured after the state's lock
/// is let go.
fn settle_stop(shared: &Shared, deadline: Timestamp) -> StopOutcome {
    let clock = Arc::clone(&shared.clock);
    let answer = shared.wait_for(None, |state, died| {
        stop_answer(state, died, clock.now(), deadline)
    });
    match answer {
        Some(Answer::Ended(outcome)) => outcome,
        Some(Answer::CutOff(left)) => cut_off(left, shared.wal_len()),
        None => StopOutcome::Gone(Gone::ThreadDied),
    }
}

#[derive(Debug)]
struct Watch<T> {
    result: Option<T>,
    waker: Option<Waker>,
    watching: bool,
}

/// One answer from the thread's state, as a future that needs no runtime or by blocking:
/// what [`StopFuture`] and [`Ready`] share. `settle` blocks until the answer, by `deadline`.
#[derive(Debug)]
struct Watched<T> {
    shared: Arc<Shared>,
    deadline: Timestamp,
    settle: fn(&Shared, Timestamp) -> T,
    name: &'static str,
    watch: Arc<Mutex<Watch<T>>>,
}

impl<T: Copy + Send + 'static> Watched<T> {
    fn new(
        shared: &Arc<Shared>,
        deadline: Timestamp,
        settle: fn(&Shared, Timestamp) -> T,
        name: &'static str,
    ) -> Self {
        Self {
            shared: Arc::clone(shared),
            deadline,
            settle,
            name,
            watch: Arc::new(Mutex::new(Watch {
                result: None,
                waker: None,
                watching: false,
            })),
        }
    }

    fn answered(self, result: T) -> Self {
        lock(&self.watch).result = Some(result);
        self
    }

    fn wait(self) -> T {
        if let Some(result) = lock(&self.watch).result {
            return result;
        }
        (self.settle)(&self.shared, self.deadline)
    }

    /// The first poll that has no answer starts a watcher thread that blocks on the answer
    /// and wakes this future; without one, nothing would wake it at the deadline while the
    /// replicator's thread is stuck in a request.
    fn poll(&self, cx: &Context<'_>) -> Poll<T> {
        let mut watch = lock(&self.watch);
        if let Some(result) = watch.result {
            return Poll::Ready(result);
        }
        watch.waker = Some(cx.waker().clone());
        if !watch.watching {
            watch.watching = true;
            let (shared, deadline, settle) = (Arc::clone(&self.shared), self.deadline, self.settle);
            let slot = Arc::clone(&self.watch);
            let spawned = crate::stack::spawn(self.name, move || {
                let result = settle(&shared, deadline);
                let waker = {
                    let mut watch = lock(&slot);
                    watch.result = Some(result);
                    watch.waker.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            });
            if spawned.is_err() {
                // No thread to wait on: wait here, on the poller's thread.
                drop(watch);
                return Poll::Ready((self.settle)(&self.shared, self.deadline));
            }
        }
        Poll::Pending
    }
}

/// [`settle_stop`] with the application connections still open when it answers.
fn settle_report(shared: &Shared, deadline: Timestamp) -> StopReport {
    let outcome = settle_stop(shared, deadline);
    StopReport {
        outcome,
        open_connections: shared.connections.count(),
    }
}

/// The outcome of [`Replicator::stop`]: a future that needs no runtime, or [`StopFuture::wait`]
/// to block for it.
#[derive(Debug)]
#[must_use = "a stop's outcome says whether everything committed reached the replica"]
pub struct StopFuture(Watched<StopReport>);

impl StopFuture {
    fn new(shared: &Arc<Shared>, deadline: Timestamp) -> Self {
        Self(Watched::new(
            shared,
            deadline,
            settle_report,
            "lsr-final-sync",
        ))
    }

    fn ready(shared: &Arc<Shared>, outcome: StopOutcome) -> Self {
        let report = StopReport {
            outcome,
            open_connections: shared.connections.count(),
        };
        Self(
            Watched::new(shared, shared.clock.now(), settle_report, "lsr-final-sync")
                .answered(report),
        )
    }

    /// Blocks until the stop ends, or until its deadline passes with the thread still inside
    /// a request.
    pub fn wait(self) -> StopReport {
        self.0.wait()
    }
}

impl Future for StopFuture {
    type Output = StopReport;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<StopReport> {
        self.0.poll(cx)
    }
}

/// The outcome of [`Replicator::ready`]: a future that needs no runtime, or [`Ready::wait`] to
/// block for it, which is [`Replicator::wait_booted`].
#[derive(Debug)]
#[must_use = "the outcome says whether the replicator is ready, and why not"]
pub struct Ready(Watched<Readiness>);

impl Ready {
    /// Blocks until the replicator is ready or cannot be, or the wait runs out.
    pub fn wait(self) -> Readiness {
        self.0.wait()
    }
}

impl Future for Ready {
    type Output = Readiness;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Readiness> {
        self.0.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(millis: i64) -> Timestamp {
        Timestamp::from_unix_millis(millis)
    }

    fn ticking_since(began: Timestamp) -> State {
        State {
            health: Health::new(at(0)),
            booted: true,
            outcome: None,
            tick_began: Some(began),
            left: Unfinished {
                unsynced_wal_bytes: Some(7),
                staged_not_uploaded: Some(2),
            },
            stop_by: None,
        }
    }

    /// A handle carried into a forked child answers every call as gone, without a thread to
    /// ask: the thread did not survive the fork.
    #[test]
    fn a_handle_in_a_forked_child_reports_the_replicator_gone() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("db");
        std::fs::write(&path, b"").unwrap();
        let handle = |pid_offset: u32| {
            let file = DatabaseFile::of(&path).unwrap();
            let mut shared = Shared::new(&path, file, &Config::default(), &Runtime::system());
            shared.pid = shared.pid.wrapping_add(pid_offset);
            let shared = Arc::new(shared);
            Replicator {
                _last: Arc::new(LastHandle {
                    shared: Arc::clone(&shared),
                }),
                shared,
            }
        };
        assert_eq!(handle(0).health().phase, Phase::Booting);
        let forked = handle(1);
        assert_eq!(forked.health().phase, Phase::Gone(Gone::Forked));
        assert_eq!(
            forked.wait_booted(Duration::from_secs(60)),
            Readiness::Gone(Gone::Forked)
        );
        assert_eq!(forked.wait_until(Duration::from_secs(60), |_| true), None);
        assert_eq!(
            forked.stop(Duration::from_secs(60)).wait().outcome,
            StopOutcome::Gone(Gone::Forked)
        );
    }

    /// The defect: every tick of an engine that had not booted listed the staging directory to
    /// count what a stop would leave, though no stop had been asked for. After an outage it
    /// holds tens of thousands of files. A stop's report shows the count, so from a stop on the
    /// ticks list it.
    #[test]
    fn an_engine_that_has_not_booted_lists_staging_only_once_a_stop_is_asked() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = dir.path().join("app.db");
        let app = rusqlite::Connection::open(&db).unwrap();
        app.query_row("PRAGMA journal_mode = wal", [], |_row| Ok(()))
            .unwrap();
        app.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        // A file where the replica's directory should be: every listing fails, so no boot does.
        let replica = dir.path().join("replica");
        std::fs::write(&replica, b"").unwrap();
        let (runtime, clock) = Runtime::fake(at(1_700_000_000_000), 7);
        let replicator = Replicator::start(
            &db,
            Arc::new(lsr_store_fs::FsStore::new(&replica)),
            StartOptions {
                runtime: Some(runtime),
                ..StartOptions::default()
            },
        )
        .unwrap();
        for _ in 0..20 {
            clock.advance(Duration::from_secs(1));
            let now = clock.now();
            let parked = |_: &Health| clock.seen_by_park() == Some(now);
            assert!(
                replicator
                    .wait_until(Duration::from_secs(600), parked)
                    .is_some()
            );
        }
        let health = replicator.health();
        assert_eq!(health.phase, Phase::Booting);
        assert!(health.counters.ticks > 10, "{health:?}");
        let listed = || replicator.shared.staged_listings.load(Ordering::Relaxed);
        assert_eq!(listed(), 0);
        let outcome = replicator.stop(Duration::ZERO).wait().outcome;
        assert!(
            matches!(outcome, StopOutcome::DeadlineReached(_)),
            "{outcome:?}"
        );
        assert!(listed() > 0);
    }

    /// A predicate may read the handle: it runs with no lock held, so `health()` inside it
    /// answers instead of waiting on the lock the wait itself holds.
    #[test]
    fn a_wait_until_predicate_may_call_health() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("db");
        std::fs::write(&path, b"").unwrap();
        let file = DatabaseFile::of(&path).unwrap();
        let shared = Arc::new(Shared::new(
            &path,
            file,
            &Config::default(),
            &Runtime::system(),
        ));
        let handle = Replicator {
            _last: Arc::new(LastHandle {
                shared: Arc::clone(&shared),
            }),
            shared,
        };
        let seen = handle.wait_until(Duration::from_secs(60), |_| {
            handle.health().phase == Phase::Booting
        });
        assert_eq!(seen.map(|health| health.phase), Some(Phase::Booting));
        assert_eq!(
            handle.wait_until(Duration::ZERO, |_| handle.health().phase != Phase::Booting),
            None
        );
    }

    /// Only a tick that began before the deadline is inside a request the deadline cuts off;
    /// one that began at or after it ends on its own.
    #[test]
    fn a_stop_is_cut_off_only_by_a_tick_from_before_its_deadline() {
        let deadline = at(1_000);
        let cut = Some(Answer::CutOff(Unfinished {
            unsynced_wal_bytes: Some(7),
            staged_not_uploaded: Some(2),
        }));
        let early = ticking_since(at(999));
        assert_eq!(stop_answer(&early, false, deadline, deadline), cut);
        assert_eq!(stop_answer(&early, false, at(999), deadline), None);
        for began in [deadline, at(1_001)] {
            assert_eq!(
                stop_answer(&ticking_since(began), false, at(2_000), deadline),
                None
            );
        }
    }

    /// A stop cut off inside a long tick reports the WAL committed since that tick began. The
    /// last measure was taken before the tick, and a drill whose level-2 compaction held the
    /// thread for minutes reported 325 KB unsynced against a WAL of 115 MB.
    #[test]
    fn a_stop_cut_off_inside_a_tick_counts_the_wal_written_since() {
        let left = Unfinished {
            unsynced_wal_bytes: Some(325_480),
            staged_not_uploaded: Some(0),
        };
        assert_eq!(
            cut_off(left, Some(115_009_832)),
            StopOutcome::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(115_009_832),
                staged_not_uploaded: Some(0),
            })
        );
        // A WAL cut back below the measure (a checkpoint the tick ran) keeps the measure.
        assert_eq!(
            cut_off(left, Some(4_096)),
            StopOutcome::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(325_480),
                staged_not_uploaded: Some(0),
            })
        );
        // With no length the commits since are not bounded: unknown, not the old measure.
        assert_eq!(
            cut_off(left, None),
            StopOutcome::DeadlineReached(Unfinished {
                unsynced_wal_bytes: None,
                staged_not_uploaded: Some(0),
            })
        );
    }

    /// A stop cut off inside the first tick has no measure of staging yet.
    #[test]
    fn a_stop_cut_off_inside_the_first_tick_reports_the_files_unknown() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("db");
        std::fs::write(&path, b"").unwrap();
        let file = DatabaseFile::of(&path).unwrap();
        let shared = Shared::new(&path, file, &Config::default(), &Runtime::system());
        std::fs::write(&shared.wal, [0; 32]).unwrap();
        shared.update(|state| state.tick_began = Some(at(0)));
        assert_eq!(
            settle_stop(&shared, at(1)),
            StopOutcome::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(32),
                staged_not_uploaded: None,
            })
        );
    }
}
