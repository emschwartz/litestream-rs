//! The resource properties: what the engine may spend, and when.
//!
//! Each is a bound on something the simulator can count: checkpoints by mode,
//! bytes staged, listing calls, the WAL's length, the size of one write. The
//! counts come from the recorders (ground truth) and from [`CountingCheckpointer`],
//! never from the engine's own reports.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use lsr_core::{
    Barrier, CheckpointMode, CheckpointRun, Checkpointer, Event, Level, Maintenance, PageLimit,
    ReadLockHold, SourceError,
};
use lsr_ltx::Timestamp;

use crate::oracle::{Bound, Violation, within};
use crate::reach::Reach;
use crate::store::RecorderCounts;

/// Bytes read on earlier ticks that an upload tick may hand the replica with its own: a file's
/// header, which the upload is begun from, held until it is whole.
const HELD_HEADER: u64 = 100;

/// Slices that may run after the application commits before a tick ends in anything else:
/// a file in flight leaves the WAL step the tick after each eight of its slices
/// (`docs/decisions/D217.md`).
pub const SLICES_AHEAD: u64 = 8;

/// The largest piece the engine hands a store at once: its flush threshold
/// (1 MiB) and a page of slack.
pub const WRITE_CHUNK_LIMIT: u64 = (1 << 20) + (1 << 16);

/// Listing calls one tick may make: a boot lists every one of the ten levels (`Level::ALL`) for
/// its own inventory and again for the page size's prefix, and level 0 once more for the replica's
/// newest file when it drops staged files it must first take a takeover for (`Boot::vouch`), so 21. The identity check's restore, which made
/// this 30, is gone (`docs/decisions/D609.md`).
pub const LIST_CALLS_PER_TICK: u64 = 21;

/// Listing calls one tick may make, given per level the most files the replica held there at
/// any point of the tick: each of the three scans of level 0 in [`LIST_CALLS_PER_TICK`] lists it in
/// as many calls as it has pages, never fewer than one. A page is the engine's full-scan page,
/// one key short of [`PageLimit::MAX`] (`lsr_core`'s inventory asks 999 so a store that proves
/// "more follows" with one key past the page fills one request), so a level of 1000 files or
/// more (a long run's level 0) takes two (`docs/decisions/D360.md`).
#[must_use]
pub fn list_calls(files_per_level: impl IntoIterator<Item = u64>) -> u64 {
    let page = u64::from(PageLimit::MAX_RAW.saturating_sub(1));
    files_per_level
        .into_iter()
        .fold(LIST_CALLS_PER_TICK, |sum, files| {
            let pages_past_first = files.saturating_sub(1).checked_div(page).unwrap_or(0);
            sum.saturating_add(pages_past_first.saturating_mul(3))
        })
}

/// What the checkpointer was asked, by mode.
#[derive(Clone, Debug, Default)]
pub struct CheckpointTally {
    passive: Rc<Cell<u32>>,
    truncate: Rc<Cell<u32>>,
    full: Rc<Cell<u32>>,
    backlog: Rc<Cell<u32>>,
}

impl CheckpointTally {
    /// Checkpoints asked in `mode` so far.
    #[must_use]
    pub fn count(&self, mode: CheckpointMode) -> u32 {
        match mode {
            CheckpointMode::Passive | CheckpointMode::PassiveWaiting => self.passive.get(),
            CheckpointMode::Truncate => self.truncate.get(),
            CheckpointMode::Full => self.full.get(),
            CheckpointMode::Backlog => self.backlog.get(),
        }
    }

    /// Every checkpoint asked so far.
    #[must_use]
    pub fn total(&self) -> u32 {
        self.passive
            .get()
            .saturating_add(self.truncate.get())
            .saturating_add(self.full.get())
            .saturating_add(self.backlog.get())
    }
}

/// A checkpointer that counts what it is asked and forwards everything.
#[derive(Debug)]
pub struct CountingCheckpointer<C> {
    inner: C,
    tally: CheckpointTally,
}

impl<C> CountingCheckpointer<C> {
    /// Wraps `inner`, counting into `tally`.
    #[must_use]
    pub const fn new(inner: C, tally: CheckpointTally) -> Self {
        Self { inner, tally }
    }
}

impl<C: Checkpointer> Checkpointer for CountingCheckpointer<C> {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        self.inner.begin_barrier()
    }

    fn end_barrier(&mut self, barrier: Barrier) -> Result<(), SourceError> {
        self.inner.end_barrier(barrier)
    }

    fn checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        let cell = match mode {
            // The PASSIVE ahead of a TRUNCATE, under the same barrier and per-tick bound.
            CheckpointMode::Passive | CheckpointMode::PassiveWaiting => &self.tally.passive,
            CheckpointMode::Truncate => &self.tally.truncate,
            CheckpointMode::Full => &self.tally.full,
            // Not a PASSIVE under the barrier, which the per-tick bound counts: the copy before it.
            CheckpointMode::Backlog => &self.tally.backlog,
        };
        cell.set(cell.get().saturating_add(1));
        self.inner.checkpoint(mode)
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        self.inner.renew_read()
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        self.inner.bump_seq()
    }
}

/// What one tick did, counted from outside.
#[derive(Clone, Debug)]
pub struct TickStats {
    /// What the tick reported; `None` when it was cut short.
    pub event: Option<Event>,
    /// The replica's calls during the tick.
    pub remote: RecorderCounts,
    /// Staging's calls during the tick.
    pub staging: RecorderCounts,
    /// Passive checkpoints asked.
    pub passive: u32,
    /// All checkpoints asked.
    pub checkpoints: u32,
}

/// What the run lets one tick spend.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The most bytes one tick may stage.
    pub staged_bytes: u64,
    /// The most bytes of staged files one tick may read for the replica
    /// (`UploadConfig::bytes_per_tick`).
    pub slice_bytes: u64,
    /// The most listing calls one tick may make ([`list_calls`]).
    pub list_calls: u64,
}

/// `after - before`, field by field, for the counters (the maxima stay).
#[must_use]
pub fn delta(before: RecorderCounts, after: RecorderCounts) -> RecorderCounts {
    RecorderCounts {
        lists: after.lists.saturating_sub(before.lists),
        reads: after.reads.saturating_sub(before.reads),
        begins: after.begins.saturating_sub(before.begins),
        writes: after.writes.saturating_sub(before.writes),
        commits: after.commits.saturating_sub(before.commits),
        deletes: after.deletes.saturating_sub(before.deletes),
        written_bytes: after.written_bytes.saturating_sub(before.written_bytes),
        read_bytes: after.read_bytes.saturating_sub(before.read_bytes),
        committed_bytes: after.committed_bytes.saturating_sub(before.committed_bytes),
        refused_held_bytes: after
            .refused_held_bytes
            .saturating_sub(before.refused_held_bytes),
        create_only_refused: after
            .create_only_refused
            .saturating_sub(before.create_only_refused),
        rereads_given: after.rereads_given.saturating_sub(before.rereads_given),
        rereads_differing: after
            .rereads_differing
            .saturating_sub(before.rereads_differing),
        rereads_refused: after.rereads_refused.saturating_sub(before.rereads_refused),
        max_upload_bytes: after.max_upload_bytes,
        max_write_bytes: after.max_write_bytes,
    }
}

fn calls(counts: &RecorderCounts) -> u64 {
    [
        counts.lists,
        counts.reads,
        counts.begins,
        counts.commits,
        counts.deletes,
    ]
    .iter()
    .fold(0, |sum, n| sum.saturating_add(*n))
}

/// The bounds that hold of every tick.
///
/// # Errors
/// The first [`Violation::ResourceBound`].
pub fn per_tick(stats: &TickStats, limits: Limits) -> Result<(), Violation> {
    within(Bound::PassivePerTick, u64::from(stats.passive), 1)?;
    within(
        Bound::StagedBytesPerTick,
        stats.staging.written_bytes,
        limits.staged_bytes,
    )?;
    within(Bound::ListCalls, stats.remote.lists, limits.list_calls)?;
    // Every tick, whatever it ended in: a job that hands the replica more than a slice in one
    // tick (a compaction or a snapshot run whole) holds every other task off meanwhile.
    let slice = limits.slice_bytes.saturating_add(HELD_HEADER);
    within(Bound::SliceBytes, stats.remote.written_bytes, slice)?;
    if matches!(stats.event, Some(Event::Idle)) {
        let spent = calls(&stats.remote);
        within(Bound::IdleLists, spent, 0)?;
    }
    Ok(())
}

/// When a tick asked for the next one, in the engine's own word.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Rest {
    /// At once, or when a part on its way lands.
    Working,
    /// At an instant the engine named.
    Until,
    /// When the WAL changes: no timer is pending.
    WalChange,
}

/// Whether a tick moved something a store's record shows: bytes written, a file put or deleted.
#[must_use]
pub const fn moved(stats: &TickStats) -> bool {
    const fn wrote(counts: &RecorderCounts) -> bool {
        counts.written_bytes > 0 || counts.commits > 0 || counts.deletes > 0
    }
    wrote(&stats.remote) || wrote(&stats.staging)
}

/// The longest an engine goes without listing the whole replica while it has passes to make
/// (`docs/decisions/D193.md`).
const WHOLE_LISTING_MILLIS: u64 = 15 * 60 * 1_000;

/// The periods, in milliseconds, of everything that may wake an idle engine. From the
/// configuration the driver gave the engine, never from the engine.
#[derive(Debug)]
pub struct Schedule {
    /// The timers that may make a pass list and find nothing to do: the retention check, the
    /// snapshot's window and the whole listing.
    timers: [u64; 3],
    /// The checkpoint interval, which asks the replica nothing.
    checkpoint: u64,
    /// The windows that let a file go up: each compaction level's and the snapshot's.
    windows: Vec<u64>,
}

impl Schedule {
    /// The schedule of `maintenance`, with a checkpoint due `checkpoint` after a sync.
    #[must_use]
    pub fn of(maintenance: &Maintenance, checkpoint: Duration) -> Self {
        let snapshot = maintenance.snapshot_interval().millis();
        Self {
            timers: [
                maintenance.retention_check_every().millis(),
                snapshot,
                WHOLE_LISTING_MILLIS,
            ],
            checkpoint: u64::try_from(checkpoint.as_millis()).unwrap_or(u64::MAX),
            windows: (1..=maintenance.top().get())
                .filter_map(Level::new)
                .filter_map(|level| maintenance.interval(level))
                .map(|every| every.millis())
                .chain([snapshot])
                .collect(),
        }
    }

    /// Whether a window opened after `began` and by `ended`: a pass that read its clock near
    /// `began` may have taken it for closed.
    #[must_use]
    pub fn opened(&self, began: Timestamp, ended: Timestamp) -> bool {
        self.windows.iter().any(|every| {
            let every = i64::try_from(*every).unwrap_or(i64::MAX).max(1);
            let window = |at: Timestamp| {
                let since = at.unix_millis().saturating_add(WINDOWS_FROM_MILLIS);
                since.div_euclid(every)
            };
            window(began) < window(ended)
        })
    }
}

/// The instant windows are counted from, in milliseconds before 1970: the start of year 1, as Go's
/// `time.Truncate` counts them.
const WINDOWS_FROM_MILLIS: i64 = 62_135_596_800_000;

/// The most times timers of these periods come due within `spent`.
fn due(periods: &[u64], spent: Duration) -> u64 {
    let spent = u64::try_from(spent.as_millis()).unwrap_or(u64::MAX);
    periods.iter().fold(0_u64, |sum, every| {
        let times = spent.checked_div((*every).max(1)).unwrap_or(0);
        sum.saturating_add(times).saturating_add(1)
    })
}

/// Ticks in a row that may list with nothing moved, no wait and no window opening between them: a
/// pass over the tails, and the whole listing it may ask for.
const PASSES_A_WAKE: u64 = 2;

/// The bounds on a stretch of ticks in which the app did nothing and the engine is at rest. A
/// listing is billed, so each must answer to a wait the engine announced, and the waits to the
/// engine's schedule: no listing after a wait for a WAL change, no more than [`PASSES_A_WAKE`]
/// for one wait or one window that opened while the engine was busy with it (the wait for that
/// window is over before it can be announced), and no more waits that listed and changed no file
/// than the timers came due, nor waits of any kind than the timers and the windows did. Nor may
/// jobs repeat: no more files go up than the windows came due.
#[derive(Debug)]
pub struct IdleWindow {
    staged: u64,
    checkpoints: u64,
    before: Rest,
    unasked: u64,
    /// Files put on the replica.
    puts: u64,
    /// The announced waits that ended, and of them those that led to a job: some tick before the
    /// next wait put a file, or removed one that was there (each can go only once).
    wakes: u64,
    jobs: u64,
    /// Those of the same two that listed first.
    listed: u64,
    listed_jobs: u64,
    /// The wait that ended last put no file yet; and whether it listed.
    idle_wake: bool,
    wake_listed: bool,
    passes: u64,
    most_passes: u64,
}

impl IdleWindow {
    /// A window that opens after a tick that ended in `rest`.
    #[must_use]
    pub const fn after(rest: Rest) -> Self {
        Self {
            staged: 0,
            checkpoints: 0,
            before: rest,
            unasked: 0,
            puts: 0,
            wakes: 0,
            jobs: 0,
            listed: 0,
            listed_jobs: 0,
            idle_wake: false,
            wake_listed: false,
            passes: 0,
            most_passes: 0,
        }
    }

    /// Adds one tick, which ended in `rest`; `removed` when the replica holds fewer files after it,
    /// `opened` when a window opened during it ([`Schedule::opened`]).
    pub fn add(&mut self, stats: &TickStats, rest: Rest, removed: bool, opened: bool) {
        self.staged = self.staged.saturating_add(stats.staging.commits);
        self.checkpoints = self
            .checkpoints
            .saturating_add(u64::from(stats.checkpoints));
        self.puts = self.puts.saturating_add(stats.remote.commits);
        let lists = stats.remote.lists;
        match self.before {
            Rest::Working => {}
            Rest::Until => {
                self.wakes = self.wakes.saturating_add(1);
                self.listed = self.listed.saturating_add(u64::from(lists > 0));
                (self.passes, self.idle_wake, self.wake_listed) = (0, true, lists > 0);
            }
            Rest::WalChange => {
                self.unasked = self.unasked.saturating_add(lists);
                (self.passes, self.idle_wake) = (0, false);
            }
        }
        if lists > 0 {
            self.passes = self.passes.saturating_add(1);
            self.most_passes = self.most_passes.max(self.passes);
        }
        if moved(stats) || opened {
            self.passes = 0;
        }
        if (stats.remote.commits > 0 || removed) && std::mem::take(&mut self.idle_wake) {
            self.jobs = self.jobs.saturating_add(1);
            let listed = u64::from(self.wake_listed);
            self.listed_jobs = self.listed_jobs.saturating_add(listed);
        }
        self.before = rest;
    }

    /// The announced waits that ended.
    #[must_use]
    pub const fn wakes(&self) -> u64 {
        self.wakes
    }

    /// Those of them that led to a job.
    #[must_use]
    pub const fn jobs(&self) -> u64 {
        self.jobs
    }

    /// Judges the window, `spent` long under `schedule`.
    ///
    /// # Errors
    /// The first [`Violation::ResourceBound`].
    pub fn check(&self, spent: Duration, schedule: &Schedule) -> Result<(), Violation> {
        within(Bound::IdleFiles, self.staged, 0)?;
        within(Bound::IdleCheckpoints, self.checkpoints, 0)?;
        within(Bound::IdleLists, self.unasked, 0)?;
        within(Bound::IdlePasses, self.most_passes, PASSES_A_WAKE)?;
        within(Bound::IdlePuts, self.puts, due(&schedule.windows, spent))?;
        let timers = due(&schedule.timers, spent);
        let allowed = timers.saturating_add(self.listed_jobs);
        within(Bound::IdleWakes, self.listed, allowed)?;
        // A window that comes due may find its level not ready, from what the engine knows and
        // with no request, so it may wake the engine for nothing too.
        let woken = timers
            .saturating_add(due(&[schedule.checkpoint], spent))
            .saturating_add(due(&schedule.windows, spent));
        within(
            Bound::IdleWaits,
            self.wakes,
            woken.saturating_add(self.jobs),
        )
    }
}

/// Whether the slices of a file in flight leave the WAL step its turns. Once the application
/// has committed, at most [`SLICES_AHEAD`] ticks may end in a slice before one ends in
/// something else. While a task waits out a retry the WAL step may be the one waiting, so
/// those slices are counted as excused, never judged: the wait is the engine's own report.
#[derive(Debug, Default)]
pub struct SendTurns {
    /// The application committed since the last tick was taken in.
    landed: bool,
    /// A commit landed and every tick since ended in a slice.
    waiting: bool,
    ahead: u64,
    /// The last tick ended in a slice.
    in_flight: bool,
    waits_until: Option<Timestamp>,
}

impl SendTurns {
    /// A commit by the application, or by another connection, landed in the WAL.
    pub const fn committed(&mut self) {
        self.landed = true;
    }

    /// Takes in one tick: `ended` is its event (`None` for a tick that crashed, stopped or
    /// ended a drain). A commit that landed inside the tick is told after it.
    ///
    /// # Errors
    /// [`Violation::ResourceBound`] of [`Bound::SlicesAhead`].
    pub fn tick(
        &mut self,
        ended: Option<&Event>,
        began: Timestamp,
        reach: &mut Reach,
    ) -> Result<(), Violation> {
        let landed = std::mem::take(&mut self.landed);
        if self.waits_until.is_some_and(|until| began >= until) {
            self.waits_until = None;
        }
        if landed {
            self.waiting = true;
            if self.in_flight {
                reach.bump("send.commit_between_slices");
            }
        }
        let was_in_flight = self.in_flight;
        match ended {
            // A tick that published a file may have begun the next, which goes first next
            // tick: it is a slice like one that only sent.
            Some(Event::Sending { .. } | Event::Uploaded(_)) => {
                self.in_flight = matches!(ended, Some(Event::Sending { .. }));
                if !self.waiting {
                    return Ok(());
                }
                if self.waits_until.is_some() {
                    reach.bump("send.turns.excused");
                    return Ok(());
                }
                self.ahead = self.ahead.saturating_add(1);
                reach.bump("send.turns.judged");
                return within(Bound::SlicesAhead, self.ahead, SLICES_AHEAD);
            }
            Some(
                Event::Retrying { until, .. }
                | Event::Degraded { until, .. }
                | Event::CheckpointDeferred { until }
                | Event::WritesHeld { until },
            ) => {
                self.waits_until = self.waits_until.max(Some(*until));
                if was_in_flight {
                    reach.bump("send.then_a_fault");
                }
            }
            None => {
                if was_in_flight {
                    reach.bump("send.then_the_process_ended");
                }
            }
            Some(
                Event::Booted { .. }
                | Event::CounterUncompared { .. }
                | Event::Replaced { .. }
                | Event::CorruptInput { .. }
                | Event::Synced { .. }
                | Event::Checkpointed { .. }
                | Event::CheckpointHeldBack { .. }
                | Event::Maintained { .. }
                | Event::Idle
                | Event::Resnapshot(_)
                | Event::Clamped(_)
                | Event::TakeoverWanted(_),
            ) => {}
        }
        self.waiting = false;
        self.ahead = 0;
        self.in_flight = false;
        Ok(())
    }
}

/// The bounds on what the whole run wrote to the replica.
///
/// # Errors
/// [`Violation::ResourceBound`] when one write held more than the engine's flush
/// size.
pub fn memory(remote: RecorderCounts, staging: RecorderCounts) -> Result<(), Violation> {
    within(
        Bound::UploadBuffer,
        remote.max_write_bytes,
        WRITE_CHUNK_LIMIT,
    )?;
    within(
        Bound::UploadBuffer,
        staging.max_write_bytes,
        WRITE_CHUNK_LIMIT,
    )
}

#[cfg(test)]
mod tests;
