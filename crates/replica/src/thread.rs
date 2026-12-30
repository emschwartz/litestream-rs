//! The replicator thread: one per database, driving the engine one tick at a time.
//!
//! Each turn takes the pending commands, ticks the engine once, writes the health snapshot,
//! and parks until the earliest of the engine's own next wake, the next poll of the WAL
//! (`Config::poll_interval`) and a command. Work that is ready runs at once, without a park.
//! New commits alone are not ready work inside a poll interval: the engine holds their sync
//! until one interval after its last (`lsr_core::ActorConfig::sync_interval`) and names that
//! time as its wake, so the ticks that follow one another at once do not each stage a file.
//!
//! A panic inside a tick is caught here and never leaves the thread. The engine and its
//! SQLite connections are dropped, since the panic may have unwound through either; a fresh
//! engine boots again after the retry wait (doubling, at most once per wait), with the
//! connections reopened. A panic outside that catch ends the thread; its exit guard then
//! reports `Gone::ThreadDied` to every waiter. A boot that succeeds does not start the doubling
//! over: the panic is forgotten, and health stops saying `Bug`, only after [`MAX_BACKOFF`] without
//! another (`docs/decisions/D771.md`), as the engine does for a bug it reports itself.
//!
//! What a fresh engine must not forget is the engine's own to keep: the fresh one is built
//! from the dropped one (`Actor::rebuilt`), which carries over a stop's deadline, an
//! operator's snapshot request not yet staged, each task's degraded state and the restore
//! point retention keeps for them, the scheduled verify's pending read, and the application
//! checkpoint counts. This thread keeps only the stop's deadline, to cap its own waits, and
//! hands the scheduled verify's read lock over after every tick.
//!
//! Health's progress (what is synced, what the replica holds, what a stop would leave) is
//! `Progress`, which only a booted engine overwrites: a fresh engine knows nothing yet, and
//! an engine that cannot read the WAL knows no better. Until one has booted, what is left is
//! counted high, never low, as the engine counts what it cannot read: the last booted
//! engine's count, raised to the WAL file's length and, once a stop is asked for, to the
//! staged files past the last transaction the replica held. A reading that fails, or is not
//! taken, leaves its count unknown, never low.
//!
//! Fail-stop's write gate is this thread's too: a third connection ([`WriteGate`]), apart
//! from the engine's two, that holds a write transaction while [`lsr_core::blocks_writes`]
//! says the application's writes are held. After every tick, and at the start of every turn,
//! the gate is made to match the latest judgement; a hold that meets an open application write
//! transaction is tried again on the next turn, at most one poll interval later. The gate is
//! never dropped with the engine: it holds through a panic, a rebuild and a stop for a bug,
//! and goes only when the thread ends. Each change is an event (`WritesBlocked`,
//! `WritesAllowed`) sent after the health snapshot that shows it.
//!
//! The connections reopen by path, but the replicator was registered by device and inode.
//! A reopen that finds another file at the path (or none) does not open it, and one whose
//! opened descriptor names another file does not keep it: the database the replicator
//! follows is gone from under it, which is `WalUnlinked` at its configured response, never a
//! second database replicated into the same replica.

use std::num::NonZeroU32;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use lsr_core::{
    Actor, AppCheckpoints, AppGate, Degraded, DegradedCause, Did, Env, Event as EngineEvent,
    MAX_BACKOFF, Phase as EnginePhase, StopCause, TakeoverRecord, Task, Tick, Unfinished,
    WalSource, WhyBlocked, blocks_writes, retry_wait, staged_past,
};
use lsr_ltx::{Timestamp, Txid};
use lsr_sqlite::{DatabaseFile, Sqlite, WriteGate};
use lsr_store_fs::FsStore;

use crate::config::Config;
use crate::events::{Event, EventSink, TrustRecordUnusable};
use crate::exec::waking;
use crate::health::{Counters, FailStop, Gone, Phase, StopOutcome, Writes};
use crate::meta::{Following, MetaLock, remove_takeover, write_followed, write_takeover};
use crate::pace::Paced;
use crate::readers::Guarded;
use crate::replicator::{Shared, raised};
use crate::runtime::{Runtime, later};
use crate::scheduled::Scheduled;
use crate::store::{DynStore, Metered};

/// What a turn decided.
enum Turn {
    /// Work is ready: turn again at once.
    Again,
    /// Park until `until`, or until a command when `None`. When `coalesce` is true, the thread is
    /// already scheduled to wake at or before the next sync is due, so WAL commit hooks may
    /// suppress redundant unparks until then.
    Wait {
        until: Option<Timestamp>,
        coalesce: bool,
    },
    /// The thread is done.
    Done(StopOutcome),
}

/// The engine is gone (a panic dropped it) and a fresh one waits before booting; after a
/// panic it stays once that one has booted, until it has run [`MAX_BACKOFF`] without another.
#[derive(Clone, Copy, Debug)]
struct Rebuilt {
    /// Why it waits: `Bug` after a panic, `WalUnlinked` once the path names another file.
    cause: DegradedCause,
    attempts: NonZeroU32,
    since: Timestamp,
    until: Timestamp,
    /// Set by the boot that ended the wait: when this is forgotten if no other panic comes.
    clean_at: Option<Timestamp>,
}

/// Why the connections did not reopen.
#[derive(Clone, Copy, Debug)]
enum Reopen {
    /// The open failed; the file at the path is still the one registered.
    Failed,
    /// The path names another file than the one registered, or none.
    Replaced,
}

/// An engine that has booted: the only one whose positions [`Progress`] takes.
#[derive(Clone, Copy)]
struct BootedEngine<'a>(&'a Actor);

/// The engine, if it has booted.
fn booted(actor: &Actor) -> Option<BootedEngine<'_>> {
    actor.booted().then_some(BootedEngine(actor))
}

/// What health says is synced, replicated and left, as the last booted engine knew it.
#[derive(Debug)]
struct Progress {
    synced: Option<(Txid, Timestamp)>,
    replicated: Option<(Txid, Timestamp)>,
    unreplicated_since: Option<Timestamp>,
    left: Unfinished,
    advanced: bool,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            synced: None,
            replicated: None,
            unreplicated_since: None,
            left: Unfinished {
                unsynced_wal_bytes: Some(0),
                staged_not_uploaded: Some(0),
            },
            advanced: false,
        }
    }
}

impl Progress {
    /// `written` is when the database was last written, read with the first booted reading and
    /// not asked for after it.
    fn advance(
        &mut self,
        engine: BootedEngine<'_>,
        left: Unfinished,
        written: Option<Timestamp>,
        now: Timestamp,
    ) {
        let staged = engine.0.staged();
        let replicated = engine.0.replicated();
        if self.synced.map(|(txid, _)| txid) != staged {
            self.synced = staged.map(|txid| (txid, now));
        }
        if self.replicated.map(|(txid, _)| txid) != replicated {
            self.replicated = replicated.map(|txid| (txid, now));
        }
        // Only what is not staged: a staged file the replica lacks is the engine's own lag
        // clock, dated from that file, which is never later than this reading.
        let behind = left.unsynced_wal_bytes != Some(0);
        // The first booted reading finds lag that began before this process did, when the
        // database's last write says so: no commit is newer than it, so the age from there is
        // never too long. A process restarted every few seconds over a staging directory that
        // takes no file (staged nothing, so no staged file dates the commit) would otherwise
        // start the age over each time (issue #331).
        self.advanced = true;
        self.unreplicated_since = if behind {
            let first = self.unreplicated_since.or(Some(now));
            match written {
                Some(written) => first.map(|first| first.min(written)),
                None => first,
            }
        } else {
            None
        };
        self.left = left;
    }

    /// No booted engine vouches for the replica: nothing proves it holds every commit, so the
    /// lag counts from the earliest reading that could not tell. Before the first boot that is
    /// the start, and a database that was caught up keeps no claim of zero lag while a rebuilt
    /// engine waits to boot.
    fn unproven(&mut self, now: Timestamp) {
        self.unreplicated_since = self.unreplicated_since.or(Some(now));
    }
}

/// What the health snapshot remembers between ticks.
#[derive(Debug, Default)]
struct Seen {
    counters: Counters,
    /// The application checkpoint total last reported as an event.
    app_reported: u64,
    /// The skipped scratch sweep was reported as an event.
    scratch_reported: bool,
    /// The refusal last reported as an event, so each one is told once.
    denial_reported: Option<lsr_core::Denial>,
    stopped_reported: bool,
}

pub(crate) struct Worker {
    shared: Arc<Shared>,
    sqlite: Option<Sqlite>,
    database: PathBuf,
    staging: FsStore,
    remote: Metered,
    actor: Actor,
    config: Config,
    runtime: Runtime,
    /// What the stores run on (`crate::exec`): the tick is polled inside it.
    tokio: Arc<tokio::runtime::Runtime>,
    sink: Option<Box<dyn EventSink>>,
    next_poll: Timestamp,
    rebuilt: Option<Rebuilt>,
    /// The earliest stop asked for: every wait of this thread is capped at it.
    stop: Option<Timestamp>,
    progress: Progress,
    seen: Seen,
    scheduled: Option<Scheduled>,
    /// The meta directory, where the takeover record is kept (`crate::meta`).
    meta: PathBuf,
    /// The database file is not the one the staged files were made from: its inode number, to
    /// record once a snapshot of it is staged.
    replaced: Option<u64>,
    /// The meta directory's lock, held for the thread's life.
    _meta_lock: MetaLock,
    /// Whether fail-stop has let the application run yet (`lsr_core::AppGate`).
    app_gate: AppGate,
    gate: WriteGate,
    /// Why the application's writes are to be held, as last judged; `None` lets them through.
    blocked: Option<WhyBlocked>,
    /// The last reason writes were held for, which a gate whose release failed still shows.
    why: WhyBlocked,
    /// What the last `WritesBlocked` or `WritesAllowed` event said.
    reported: Writes,
    /// When a hold or release that failed is tried again at the latest.
    gate_retry: Option<Timestamp>,
    /// The clock's last reading, to notice it stepping back.
    last_reading: Option<Timestamp>,
    /// When the last sync step ran on this engine, to tell whether a wake is a held sync.
    last_sync: Option<Timestamp>,
}

/// Owns the worker for the thread's life, so that however the thread ends, the worker and
/// its SQLite connections are gone before the outcome is published; reports
/// `Gone::ThreadDied` if the thread unwinds past the loop's own catch.
struct ExitGuard {
    shared: Arc<Shared>,
    worker: Option<Worker>,
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if self.worker.take().is_some() {
            self.shared.finish(StopOutcome::Gone(Gone::ThreadDied));
        }
    }
}

impl Worker {
    #[expect(
        clippy::too_many_arguments,
        reason = "what one thread owns, each from its own open in the launch"
    )]
    pub(crate) fn new(
        shared: Arc<Shared>,
        sqlite: Sqlite,
        gate: WriteGate,
        database: &Path,
        meta: &Path,
        store: Arc<dyn DynStore>,
        config: Config,
        runtime: Runtime,
        tokio: Arc<tokio::runtime::Runtime>,
        events: Option<Box<dyn EventSink>>,
        meta_lock: MetaLock,
        takeover: Result<Option<TakeoverRecord>, TrustRecordUnusable>,
        replaced: Option<u64>,
    ) -> Self {
        let mut actor = Actor::new(config.actor());
        actor.set_app_autocheckpoint(config.app_autocheckpoint);
        if replaced.is_some() {
            actor.database_replaced();
        }
        let now = runtime.clock.now();
        let scheduled = config.verify_interval.map(|every| {
            let store = Metered::new(
                Arc::clone(&store),
                Arc::clone(&shared.meters),
                Arc::clone(&runtime.clock),
            );
            let handle = tokio.handle().clone();
            Scheduled::new(every.get(), store, Arc::clone(&runtime.park), handle, now)
        });
        let remote = Metered::new(
            store,
            Arc::clone(&shared.meters),
            Arc::clone(&runtime.clock),
        );
        // Until the first judgement the boot is pending, which holds writes but under `report`.
        let blocked = blocks_writes(config.if_replication_stops, lsr_core::Gate::Pending);
        let mut worker = Self {
            shared,
            sqlite: Some(sqlite),
            database: database.to_owned(),
            staging: if config.write_behind {
                FsStore::new(meta).with_wal_checksum().with_write_behind()
            } else {
                FsStore::new(meta).with_wal_checksum()
            },
            remote,
            actor,
            next_poll: later(now, config.poll_interval.get()),
            config,
            runtime,
            tokio,
            sink: events,
            rebuilt: None,
            stop: None,
            progress: Progress::default(),
            seen: Seen::default(),
            scheduled,
            meta: meta.to_owned(),
            replaced,
            _meta_lock: meta_lock,
            last_reading: None,
            last_sync: None,
            app_gate: AppGate::default(),
            blocked,
            gate,
            why: WhyBlocked::Booting,
            reported: Writes::Allowed,
            gate_retry: None,
        };
        // The takeover record an earlier run, a `lsr trust-local` or a restore left in the meta
        // directory, which the engine judges at its boot. One that cannot be used is reported
        // and ignored, as if there were none.
        match takeover {
            Ok(Some(takeover)) => worker.actor.remember_takeover(takeover),
            Ok(None) => {}
            Err(unusable) => worker.emit(&Event::TrustRecordUnusable(unusable)),
        }
        if let Ok(lsr_sqlite::BuildStatus::Untested { version, source_id }) =
            lsr_sqlite::sqlite_build_status()
        {
            worker.emit(&Event::UntestedSqliteBuild {
                version: lsr_sqlite::dotted(version),
                source_id,
            });
        }
        worker
    }

    /// Writes the takeover the engine asked for before it deletes staged files, and hands
    /// it back, so its next tick may delete them. A write that fails hands nothing back: the
    /// engine's next tick fails `LocalIo` and waits, and deletes nothing unrecorded. A record
    /// the engine spent is deleted first, so a restart cannot hand it back.
    fn keep_takeover(&mut self) {
        if let Some(spent) = self.actor.takeover_spent() {
            match remove_takeover(&self.meta) {
                Ok(()) => self.actor.forget_takeover(spent),
                Err(err) => self.emit(&Event::TrustRecordNotRemoved { kind: err.kind() }),
            }
        }
        let Some(record) = self.actor.takeover_wanted() else {
            return;
        };
        match write_takeover(&self.meta, record) {
            Ok(()) => self.actor.remember_takeover(record),
            Err(err) => self.emit(&Event::TrustRecordNotWritten { kind: err.kind() }),
        }
    }

    /// Records the replaced database file as the one the staged files follow, once its snapshot
    /// is staged and not before: until then they are the old file's.
    fn keep_followed(&mut self) {
        let Some(inode) = self.replaced else {
            return;
        };
        if self.actor.awaits_replacing_snapshot() {
            return;
        }
        match write_followed(&self.meta, Following::File(inode)) {
            Ok(()) => self.replaced = None,
            Err(err) => self.emit(&Event::DatabaseFileNotRecorded { kind: err.kind() }),
        }
    }

    /// The thread's body. Its connections close before the outcome is published, so an application
    /// that waits on the stop finds the database free of this replicator.
    pub(crate) fn run(self) {
        let shared = Arc::clone(&self.shared);
        let mut guard = ExitGuard {
            shared: Arc::clone(&shared),
            worker: Some(self),
        };
        let outcome = guard.worker.as_mut().map(Self::main_loop);
        // Dropped here, before the outcome goes out; the guard then has nothing to report.
        guard.worker = None;
        drop(guard);
        if let Some(outcome) = outcome {
            shared.finish(outcome);
        }
    }

    fn main_loop(&mut self) -> StopOutcome {
        loop {
            self.shared
                .coalesce_until
                .store(i64::MIN, Ordering::Release);
            self.take_commands();
            let now = self.runtime.clock.now();
            match self.turn(now) {
                Turn::Again => {}
                Turn::Wait { until, coalesce } => {
                    let wake = self.verify_wake(until);
                    if coalesce && let Some(at) = wake {
                        self.shared
                            .coalesce_until
                            .store(at.unix_millis(), Ordering::Release);
                    }
                    self.runtime.park.park_from(wake, now);
                    self.shared
                        .coalesce_until
                        .store(i64::MIN, Ordering::Release);
                }
                Turn::Done(outcome) => {
                    let open = self.shared.connections.count();
                    if open > 0 {
                        self.emit(&Event::ConnectionsStillOpen { open });
                    }
                    return outcome;
                }
            }
        }
    }

    fn take_commands(&mut self) {
        let commands = self.shared.take_commands();
        let actor = &mut self.actor;
        if commands.snapshot {
            actor.request_snapshot();
        }
        if commands.final_retention {
            actor.request_final_retention();
        }
        if commands.final_snapshot {
            actor.request_final_snapshot();
        }
        if let Some(sink) = commands.sink {
            self.sink = Some(sink);
        }
        if let Some(deadline) = commands.stop {
            let first = self.stop.is_none();
            // A stop does not sit out a rebuild's wait: one boot is tried for the drain.
            if first && let Some(rebuilt) = self.rebuilt.as_mut() {
                rebuilt.until = Timestamp::from_unix_millis(0);
            }
            let deadline = self.stop.map_or(deadline, |was| was.min(deadline));
            self.stop = Some(deadline);
            actor.begin_shutdown(deadline);
            // The next tick may be a slow boot, and a stop cut off inside it reports what health
            // holds: count the staged files now that a stop asks for them.
            if first && booted(&self.actor).is_none() {
                self.observe(self.runtime.clock.now());
            }
        }
    }

    /// A wait until `at`, never past a stop's deadline, nor past the retry of a gate that does
    /// not yet hold as judged.
    fn park_until(&self, at: Option<Timestamp>, coalesce: bool) -> Turn {
        let at = match (at, self.gate_retry) {
            (Some(at), Some(retry)) => Some(at.min(retry)),
            (at, retry) => at.or(retry),
        };
        Turn::Wait {
            until: match (at, self.stop) {
                (Some(at), Some(deadline)) => Some(at.min(deadline)),
                (at, deadline) => at.or(deadline),
            },
            coalesce,
        }
    }

    /// Moves this thread's own wall-clock waits (the rebuild's, the next poll, the next
    /// scheduled verify) back by a step the clock took back, so each keeps what was left of it
    /// instead of adding the step; the engine's timers follow the clock themselves
    /// (`lsr_core`'s actor clock). A stop's deadline is the caller's instant and stays.
    fn follow_clock(&mut self, now: Timestamp) {
        if let Some(step) = self
            .last_reading
            .map(|last| last.saturating_duration_since(now))
            .filter(|step| !step.is_zero())
        {
            let back = |at: Timestamp| at.checked_sub(step).unwrap_or(now);
            if let Some(rebuilt) = self.rebuilt.as_mut() {
                rebuilt.until = back(rebuilt.until);
                rebuilt.clean_at = rebuilt.clean_at.map(back);
            }
            self.next_poll = back(self.next_poll);
            self.last_sync = None;
            if let Some(scheduled) = self.scheduled.as_mut() {
                scheduled.step_back(back);
            }
        }
        self.last_reading = Some(now);
    }

    fn turn(&mut self, now: Timestamp) -> Turn {
        self.follow_clock(now);
        self.sync_gate(now);
        if self
            .rebuilt
            .is_some_and(|rebuilt| rebuilt.clean_at.is_some_and(|at| now >= at))
        {
            self.rebuilt = None;
        }
        if let Some(rebuilt) = self.rebuilt.filter(|rebuilt| rebuilt.clean_at.is_none()) {
            // No engine runs to see the deadline pass: it ends here.
            if self.stop.is_some_and(|deadline| now >= deadline) {
                return Turn::Done(StopOutcome::DeadlineReached(self.counted_high()));
            }
            if rebuilt.until > now {
                return self.wait_to_rebuild(rebuilt.until, now);
            }
        }
        if let Some(scheduled) = self.scheduled.as_mut() {
            scheduled.before_tick(&mut self.actor, now);
        }
        self.shared.update(|state| state.tick_began = Some(now));
        let ticked = catch_unwind(AssertUnwindSafe(|| self.tick(now)));
        self.shared.update(|state| state.tick_began = None);
        match ticked {
            Ok(Ok(tick)) => self.after(tick, now),
            Ok(Err(reopen)) => self.reopen_failed(reopen, now),
            Err(_panic) => self.panicked(now),
        }
    }

    /// The connections, reopened if a panic closed them, while the path still names the
    /// registered file. That is checked before the open, which writes to the file it opens,
    /// and again after it, for a file swapped in between.
    fn connection(&mut self) -> Result<Sqlite, Reopen> {
        if let Some(sqlite) = &self.sqlite {
            return Ok(sqlite.clone());
        }
        let registered = |path: &Path| match DatabaseFile::of(path) {
            Ok(file) if file == self.shared.database => Ok(()),
            Ok(_) => Err(Reopen::Replaced),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(Reopen::Replaced),
            Err(_) => Err(Reopen::Failed),
        };
        registered(&self.database)?;
        let sqlite = Sqlite::open(&self.database).map_err(|_open| Reopen::Failed)?;
        // Check again after the open: the path must still name the registered file.
        registered(&self.database)?;
        self.sqlite = Some(sqlite.clone());
        Ok(sqlite)
    }

    /// One engine tick, or why the closed connections could not be reopened.
    fn tick(&mut self, now: Timestamp) -> Result<Tick, Reopen> {
        let sqlite = self.connection()?;
        // Reads are paced only while the application's writes go through: a read that runs
        // while the replicator holds them (the boot) would hold them longer.
        let limit = self
            .blocked
            .is_none()
            .then_some(self.config.snapshot_read_limit)
            .flatten();
        let mut wal = sqlite.clone();
        let mut db = Paced::new(sqlite.clone(), self.runtime.clone(), limit);
        let mut ck = Guarded::new(
            sqlite,
            Arc::clone(&self.shared.readers),
            self.shared.writes_held.clone(),
        );
        let (sink, sink_panics) = (&mut self.sink, &mut self.seen.counters.sink_panics);
        // An event the engine tells mid-tick reaches the log as it happens, not at the tick's end.
        let mut notice = |event: &EngineEvent| {
            emit_to(sink, sink_panics, &Event::Engine(event.clone()));
        };
        let env = Env {
            wal: &mut wal,
            db: &mut db,
            ck: &mut ck,
            staging: &self.staging,
            remote: &self.remote,
            clock: self.runtime.clock.as_ref(),
            notice: &mut notice,
        };
        let tick = waking(self.actor.tick(env, now), &self.runtime.park);
        Ok(self.tokio.block_on(tick))
    }

    fn after(&mut self, tick: Tick, now: Timestamp) -> Turn {
        self.next_poll = later(now, self.config.poll_interval.get());
        self.seen.counters.ticks = self.seen.counters.ticks.saturating_add(1);
        if let Tick::Ran { event, .. } = &tick {
            self.count(event);
            if ends_one_try(event) {
                self.end_one_try(now);
            }
            if matches!(
                event,
                EngineEvent::Synced { .. } | EngineEvent::Checkpointed { .. }
            ) {
                self.last_sync = Some(now);
            }
            if let EngineEvent::Booted { .. } = event {
                self.booted(now);
            }
        }
        let verified = self
            .scheduled
            .as_mut()
            .and_then(|scheduled| scheduled.after_tick(&mut self.actor, now));
        let verify = self
            .scheduled
            .as_ref()
            .and_then(Scheduled::kept_restore_point);
        self.actor.keep_restore_point_for_verify(verify);
        self.keep_takeover();
        self.keep_followed();
        // The snapshot is written before the event goes out, so a sink that reads health on an
        // event sees the state after it.
        self.observe(now);
        if let Some(event) = verified {
            self.emit(&event);
        }
        match tick {
            Tick::Ran { event, next } => self.ran(event, next, now),
            Tick::Drained { txid } => Turn::Done(StopOutcome::Drained { txid }),
            Tick::DeadlineReached(left) => Turn::Done(StopOutcome::DeadlineReached(left)),
            Tick::Stopped(cause) => self.stopped(cause),
        }
    }

    /// A stop under a shutdown grace of zero is one try, as Go's shutdown sync timeout of
    /// zero is (`db.go:1438`): once it has failed, the next tick meets a deadline that is now.
    fn end_one_try(&mut self, now: Timestamp) {
        if self.stop.is_some() && self.config.shutdown_grace.is_zero() {
            self.stop = Some(now);
            self.actor.begin_shutdown(now);
        }
    }

    fn booted(&mut self, now: Timestamp) {
        // A panic that comes back after the boot waits longer than the last, and health keeps
        // saying `Bug` (`docs/decisions/D771.md`). A replaced database that is back is over.
        self.rebuilt = self
            .rebuilt
            .filter(|was| was.cause == DegradedCause::Bug)
            .map(|was| Rebuilt {
                clean_at: Some(later(now, MAX_BACKOFF)),
                ..was
            });
        self.shared.update(|state| state.booted = true);
    }

    fn ran(&mut self, event: EngineEvent, next: lsr_core::Next, now: Timestamp) -> Turn {
        let idle = event == EngineEvent::Idle;
        // A drain that made progress ticks again at once: the engine reports `Drained` only on
        // the tick after its last upload, and would otherwise name the drain's deadline (or the
        // next poll) as its wake. A retry is not progress: it waits its backoff.
        let progress = match event {
            EngineEvent::Booted { .. }
            | EngineEvent::Synced { .. }
            | EngineEvent::Uploaded(_)
            | EngineEvent::Sending { .. }
            | EngineEvent::Resnapshot(_)
            | EngineEvent::TakeoverWanted(_)
            | EngineEvent::CounterUncompared { .. } => true,
            EngineEvent::Checkpointed { .. }
            | EngineEvent::CheckpointHeldBack { .. }
            | EngineEvent::CheckpointDeferred { .. }
            | EngineEvent::Maintained { .. }
            | EngineEvent::Idle
            | EngineEvent::Degraded { .. }
            | EngineEvent::Retrying { .. }
            | EngineEvent::WritesHeld { .. }
            | EngineEvent::Replaced { .. }
            | EngineEvent::CorruptInput { .. }
            | EngineEvent::Clamped(_) => false,
        };
        if !idle {
            self.emit(&Event::Engine(event));
        }
        self.report_app();
        self.report_scratch();
        self.report_denial();
        if self.stop.is_some() && progress {
            return Turn::Again;
        }
        let sync_interval = self
            .config
            .sync_interval
            .unwrap_or(self.config.poll_interval)
            .get();
        match next {
            lsr_core::Next::Now if !idle => Turn::Again,
            lsr_core::Next::Now | lsr_core::Next::OnWalChange => {
                self.park_until(Some(self.next_poll), false)
            }
            lsr_core::Next::At(at) => {
                let target = at.min(self.next_poll).max(now);
                let coalesce = idle
                    && self
                        .last_sync
                        .is_some_and(|last| target <= later(last, sync_interval));
                self.park_until(Some(target), coalesce)
            }
        }
    }

    /// A stopped engine waits for the stop, which then reports its cause.
    fn stopped(&mut self, cause: StopCause) -> Turn {
        if !std::mem::replace(&mut self.seen.stopped_reported, true) {
            if let Some(through) = self.actor.refused_through() {
                self.emit(&Event::UnvouchedReplicaFiles { through });
            }
            self.emit(&Event::Stopped(cause));
        }
        if self.stop.is_some() {
            Turn::Done(StopOutcome::Stopped(cause))
        } else {
            self.park_until(None, false)
        }
    }

    fn count(&mut self, event: &EngineEvent) {
        let counters = &mut self.seen.counters;
        let bump = |n: &mut u64| *n = n.saturating_add(1);
        match event {
            EngineEvent::Synced { files } if *files > 0 => bump(&mut counters.syncs),
            EngineEvent::Checkpointed { busy, .. } => {
                bump(&mut counters.checkpoints);
                if *busy {
                    bump(&mut counters.checkpoints_busy);
                }
            }
            // A reader held the checkpoint back: counted as a busy one, as SQLite's own busy is.
            EngineEvent::CheckpointHeldBack { .. } => {
                bump(&mut counters.checkpoints);
                bump(&mut counters.checkpoints_busy);
            }
            EngineEvent::Uploaded(Did::Put(_) | Did::AlreadyPut(_)) => bump(&mut counters.uploads),
            EngineEvent::Retrying { .. } | EngineEvent::Degraded { .. } => {
                bump(&mut counters.retries);
            }
            EngineEvent::Synced { .. }
            | EngineEvent::Uploaded(_)
            // A slice publishes nothing: the upload is counted when its file is whole.
            | EngineEvent::Sending { .. }
            | EngineEvent::Booted { .. }
            | EngineEvent::Maintained { .. }
            | EngineEvent::Idle
            | EngineEvent::Resnapshot(_)
            | EngineEvent::Clamped(_)
            // A wait on held writes, or for a write lock the application holds, is not a
            // failure: nothing is counted.
            | EngineEvent::WritesHeld { .. }
            | EngineEvent::CheckpointDeferred { .. }
            | EngineEvent::TakeoverWanted(_)
            | EngineEvent::Replaced { .. } | EngineEvent::CorruptInput { .. }
            | EngineEvent::CounterUncompared { .. } => {}
        }
    }

    const fn app_total(&self) -> AppCheckpoints {
        self.actor.app_checkpoints()
    }

    fn report_app(&mut self) {
        let app = self.app_total();
        if let Some(seen) = app.last
            && app.total() > self.seen.app_reported
        {
            self.seen.app_reported = app.total();
            self.emit(&Event::AppCheckpoint {
                seen,
                total: app.total(),
            });
        }
    }

    /// Reports once that the replica refused the boot's sweep of scratch files.
    fn report_scratch(&mut self) {
        if self.actor.scratch_sweep_denied() && !self.seen.scratch_reported {
            self.seen.scratch_reported = true;
            self.emit(&Event::ScratchSweepDenied);
        }
    }

    /// Reports each new refusal the store gives, with its own words, once.
    fn report_denial(&mut self) {
        let now = self.shared.meters.denial();
        if now == self.seen.denial_reported {
            return;
        }
        self.seen.denial_reported.clone_from(&now);
        if let Some(denial) = now {
            self.emit(&Event::StoreDenied { denial });
        }
    }

    /// Hands `event` to the sink; a panic in it is counted, never fatal.
    fn emit(&mut self, event: &Event) {
        emit_to(&mut self.sink, &mut self.seen.counters.sink_panics, event);
    }

    /// A caught panic: drop the engine and the connections it may have unwound through, then
    /// rebuild after the wait.
    fn panicked(&mut self, now: Timestamp) -> Turn {
        self.seen.counters.panics = self.seen.counters.panics.saturating_add(1);
        self.sqlite = None;
        self.last_sync = None;
        self.emit(&Event::Panicked);
        // The dropped engine's reports and what was asked of it go to the fresh one.
        self.actor = self.actor.rebuilt();
        self.actor.note_boot_panicked(now);
        let until = self.schedule_rebuild(DegradedCause::Bug, now);
        self.end_one_try(now);
        self.observe(now);
        self.wait_to_rebuild(until, now)
    }

    /// The wait before a rebuild. No engine ticks in it, so it wakes at the bound on a failing
    /// boot too, where held writes are let go (`docs/decisions/D775.md`).
    fn wait_to_rebuild(&mut self, until: Timestamp, now: Timestamp) -> Turn {
        let judged = self.actor.boot_judged();
        let left = self.actor.judge_waiting_boot(now);
        if !judged && self.actor.boot_judged() {
            self.observe(now);
        }
        let until = left.map_or(until, |left| until.min(later(now, left)));
        self.park_until(Some(until), false)
    }

    /// The next rebuild's wait, for `cause`; returns when it ends.
    fn schedule_rebuild(&mut self, cause: DegradedCause, now: Timestamp) -> Timestamp {
        let attempts = self
            .rebuilt
            .map_or(NonZeroU32::MIN, |was| was.attempts.saturating_add(1));
        let since = self
            .rebuilt
            .filter(|was| was.cause == cause)
            .map_or(now, |was| was.since);
        let until = later(now, retry_wait(attempts, self.config.retry_interval.get()));
        self.rebuilt = Some(Rebuilt {
            cause,
            attempts,
            since,
            until,
            clean_at: None,
        });
        until
    }

    /// The connections were not reopened after a panic: wait and try again, or, for a file
    /// that is not the registered one, wait and rebuild as a replaced database does.
    fn reopen_failed(&mut self, reopen: Reopen, now: Timestamp) -> Turn {
        let cause = match reopen {
            Reopen::Failed => self.rebuilt.map_or(DegradedCause::Bug, |was| was.cause),
            Reopen::Replaced => DegradedCause::WalUnlinked,
        };
        let until = self.schedule_rebuild(cause, now);
        self.end_one_try(now);
        let replaced = match reopen {
            Reopen::Replaced => true,
            Reopen::Failed => false,
        };
        if let Some(rebuilt) = self.rebuilt.filter(|_| replaced) {
            let event = EngineEvent::Degraded {
                task: Task::Sync,
                cause,
                since: rebuilt.since,
                until,
            };
            self.count(&event);
            self.emit(&Event::Engine(event));
        }
        self.observe(now);
        self.wait_to_rebuild(until, now)
    }

    fn observe(&mut self, now: Timestamp) {
        let measured = self.left();
        let left = match (booted(&self.actor), measured) {
            (Some(engine), Some(left)) => {
                let written = if self.progress.advanced {
                    None
                } else {
                    self.sqlite
                        .clone()
                        .and_then(|mut sqlite| sqlite.modified().ok().flatten())
                };
                self.progress.advance(engine, left, written, now);
                left
            }
            (Some(_) | None, _) => {
                self.progress.unproven(now);
                self.counted_high()
            }
        };
        let (wal_bytes, db_bytes) = self.sizes();
        let fail_stop = self.fail_stop();
        self.keep_gate(now);
        // Before health is published, so whoever reads the stop there finds the WAL free.
        self.end_stopped_read();
        let phase = self.phase();
        let degraded = self.degraded();
        let resnapshot = self.actor.pending_snapshot();
        let snapshots = self.actor.snapshots();
        let final_retention = self.actor.final_retention();
        let work = self.actor.work();
        let wal_synced_offset = self.actor.synced_wal_offset();
        let final_snapshot = self.actor.final_snapshot();
        let read_lock_violations = self.actor.read_lock_violations();
        let scratch_sweeps_denied = u64::from(self.actor.scratch_sweep_denied());
        let app = self.app_total();
        let verification = self
            .scheduled
            .as_ref()
            .map(Scheduled::health)
            .unwrap_or_default();
        let (seen, progress) = (&self.seen, &self.progress);
        let unreplicated = self.actor.unreplicated_since();
        let writes = self.writes();
        self.shared.update(|state| {
            let health = &mut state.health;
            health.reported_at = now;
            health.phase = phase;
            health.degraded = degraded;
            health.synced = progress.synced;
            health.replicated = progress.replicated;
            // The engine's clock survives a restart (it dates from the oldest pending staged
            // file); this thread's own reading covers what no booted engine has judged yet.
            health.unreplicated_since = match (progress.unreplicated_since, unreplicated) {
                (Some(seen), Some(engine)) => Some(seen.min(engine)),
                (seen, engine) => seen.or(engine),
            };
            health.fail_stop = fail_stop;
            health.writes = writes;
            health.wal_bytes = wal_bytes;
            health.db_bytes = db_bytes;
            health.resnapshot = resnapshot;
            health.app_checkpoints = app;
            health.wal_synced_offset = wal_synced_offset;
            health.counters = Counters {
                snapshots,
                work,
                read_lock_violations,
                scratch_sweeps_denied,
                ..seen.counters
            };
            health.final_retention = final_retention;
            health.final_snapshot = final_snapshot;
            health.verification = verification;
            state.left = left;
        });
        self.report_writes();
    }

    /// Fail-stop's trip and gate now (`lsr_core::failstop`), and whether the application's
    /// writes are to be held.
    fn fail_stop(&mut self) -> FailStop {
        let trip = self.actor.trip();
        let judged = self.actor.boot_judged() || trip.is_some();
        let gate = self
            .app_gate
            .judge(self.config.if_replication_stops, trip, judged);
        self.blocked = blocks_writes(self.config.if_replication_stops, gate);
        FailStop::of(trip, gate)
    }

    /// Takes or lets go of the write lock as last judged. One that fails (an application write
    /// transaction is open, or SQLite failed) is tried again at the next turn, which comes
    /// within one poll interval.
    fn keep_gate(&mut self, now: Timestamp) {
        if let Some(why) = self.blocked {
            self.why = why;
        }
        let hold = match self.blocked {
            Some(WhyBlocked::Booting | WhyBlocked::Tripped(_)) => true,
            None => false,
        };
        let kept = if hold {
            self.gate.hold()
        } else {
            self.gate.release()
        };
        self.gate_retry = kept
            .is_err()
            .then(|| later(now, self.config.poll_interval.get()));
    }

    /// Ends the read transaction of a stopped engine that holds no writes. It replicates nothing
    /// more, and the transaction would keep SQLite from restarting the WAL, which would grow with
    /// the application's writes until the disk is full (`docs/decisions/D762.md`). Each health
    /// reading ([`Self::left`]) takes it again, so each one is followed by this.
    fn end_stopped_read(&self) {
        let stopped = matches!(self.phase(), Phase::Stopped(_));
        if stopped
            && self.writes() == Writes::Allowed
            && let Some(sqlite) = &self.sqlite
        {
            // A ROLLBACK of a read has no work to lose. One that fails leaves the lock held,
            // which health shows as a growing WAL, and the next reading's release tries again.
            let _still_held = sqlite.end_read();
        }
    }

    /// Whether writes are held now: the lock's own state, with the reason judged.
    fn writes(&self) -> Writes {
        match (self.gate.is_held(), self.blocked) {
            (true, blocked) => Writes::Blocked(blocked.unwrap_or(self.why)),
            (false, Some(why)) => Writes::Blocking(why),
            (false, None) => Writes::Allowed,
        }
    }

    /// The gate made to match the last judgement between ticks: a hold an application
    /// transaction kept out is retried here, and a change shows in health and as an event.
    fn sync_gate(&mut self, now: Timestamp) {
        self.keep_gate(now);
        let writes = self.writes();
        if writes != self.reported {
            self.shared.update(|state| state.health.writes = writes);
            self.report_writes();
        }
    }

    /// Emits `WritesBlocked` or `WritesAllowed` when the lock was taken, its reason changed,
    /// or it was let go since the last one.
    fn report_writes(&mut self) {
        let writes = self.writes();
        let was = std::mem::replace(&mut self.reported, writes);
        let event = match (was, writes) {
            (Writes::Blocked(old), Writes::Blocked(why)) if old == why => None,
            (_, Writes::Blocked(why)) => Some(Event::WritesBlocked { why }),
            (Writes::Blocked(_), Writes::Allowed | Writes::Blocking(_)) => {
                Some(Event::WritesAllowed)
            }
            (Writes::Allowed | Writes::Blocking(_), Writes::Allowed | Writes::Blocking(_)) => None,
        };
        if let Some(event) = event {
            self.emit(&event);
        }
    }

    /// What is not on the replica now, as the engine measures it; `None` when it cannot: no
    /// connection, or a failed read of the wal-index.
    fn left(&self) -> Option<Unfinished> {
        let committed = self.sqlite.clone()?.committed().ok()?;
        let actor = &self.actor;
        let staged = actor.staged().map_or(0, Txid::get);
        let replicated = actor.replicated().map_or(0, Txid::get);
        Some(Unfinished {
            unsynced_wal_bytes: Some(actor.unsynced_bytes(committed)),
            staged_not_uploaded: Some(
                u32::try_from(staged.saturating_sub(replicated)).unwrap_or(u32::MAX),
            ),
        })
    }

    /// What is left when no booted engine can measure it, counted high (see the module doc).
    /// Staging is listed only once a stop was asked for: only a stop's report shows the count,
    /// and after an outage the directory takes longer to list than a tick has.
    fn counted_high(&self) -> Unfinished {
        let kept = self.progress.left;
        let confirmed = self.progress.replicated.map(|(txid, _)| txid);
        let staged = self.stop.and_then(|_deadline| {
            #[cfg(test)]
            self.shared.staged_listings.fetch_add(1, Ordering::Relaxed);
            self.tokio
                .block_on(staged_past(&self.staging, confirmed, |_| ()))
        });
        Unfinished {
            unsynced_wal_bytes: raised(kept.unsynced_wal_bytes, self.wal_len()),
            staged_not_uploaded: raised(kept.staged_not_uploaded, staged),
        }
    }

    /// The WAL's length: through the connection, or from a stat of its path when there is
    /// none; `None` when there is no file or it cannot be read. No descriptor is opened.
    fn wal_len(&self) -> Option<u64> {
        match self.sqlite.clone() {
            Some(mut wal) => wal.len().ok().flatten().map(lsr_core::WalFileLen::bytes),
            None => self.shared.wal_len(),
        }
    }

    /// The WAL's and the database's sizes, from a stat: no descriptor is opened.
    fn sizes(&self) -> (u64, u64) {
        let db = std::fs::metadata(&self.database).map_or(0, |meta| meta.len());
        (self.wal_len().unwrap_or(0), db)
    }

    fn degraded(&self) -> [Option<Degraded>; 5] {
        let mut tasks = Task::ALL.map(|task| self.actor.degraded(task));
        // Once booted, the engine's own report of its sync task goes first.
        if let (Some(rebuilt), Some(sync)) = (self.rebuilt, tasks.first_mut())
            && (rebuilt.clean_at.is_none() || sync.is_none())
        {
            *sync = Some(Degraded {
                cause: rebuilt.cause,
                since: rebuilt.since,
                retries: rebuilt.attempts.get(),
            });
        }
        tasks
    }

    /// `until`, or the next scheduled verify when that is earlier.
    fn verify_wake(&self, until: Option<Timestamp>) -> Option<Timestamp> {
        let due = self.scheduled.as_ref().and_then(Scheduled::wake);
        match (until, due) {
            (Some(until), Some(due)) => Some(until.min(due)),
            (until, due) => until.or(due),
        }
    }

    fn phase(&self) -> Phase {
        match self.actor.phase() {
            EnginePhase::Boot => Phase::Booting,
            EnginePhase::Running => Phase::Running,
            EnginePhase::Draining { .. } => Phase::Draining,
            EnginePhase::Stopped(cause) => Phase::Stopped(cause),
        }
    }
}

/// Whether `event` ends a one-try stop: a task is degraded, so its failure has persisted (eight
/// in a row) or waiting will not fix it.
fn ends_one_try(event: &EngineEvent) -> bool {
    // A store without create-only writes degrades on its first refusal, and the replacing write
    // follows at once: nothing has persisted.
    matches!(
        event,
        EngineEvent::Degraded { cause, .. }
            if !matches!(cause, DegradedCause::ConditionalWritesUnsupported)
    )
}

/// Hands `event` to `sink`, if there is one; a panic in it is counted in `panics`, never fatal.
fn emit_to(sink: &mut Option<Box<dyn EventSink>>, panics: &mut u64, event: &Event) {
    let Some(sink) = sink.as_mut() else {
        return;
    };
    if catch_unwind(AssertUnwindSafe(|| sink.event(event))).is_err() {
        *panics = panics.saturating_add(1);
    }
}
