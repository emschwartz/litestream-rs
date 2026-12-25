//! What the actor is doing, and what each task remembers between ticks.
//!
//! [`Phase`] is the one closed answer to "what is the actor doing". The tasks
//! keep only what a later tick needs: a retry wait, whether the run of
//! failures behind it is a persistent one (the task's [`Degraded`] state), the
//! checkpoint gate, and when maintenance must list the replica again. None of
//! it holds a borrow of the environment.

use std::num::NonZeroU32;

use lsr_ltx::{Timestamp, Txid};

use super::Actor;
use crate::fault::{DegradedCause, MAX_BACKOFF, StopCause};
use crate::inventory::EmptyLevels;
#[cfg(any(test, feature = "testing"))]
use crate::maintain::RetentionMode;
use crate::maintain::{MaintainState, Remembered};
use crate::verify::LivePages;

/// What the actor is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Not booted: the next tick lists the replica and recovers.
    Boot,
    /// Replicating: sync, checkpoint, upload and maintenance all run.
    Running,
    /// Shutting down: only sync and upload run, until the deadline.
    Draining {
        /// When work still left becomes [`StopCause::Shutdown`].
        deadline: Timestamp,
    },
    /// Stopped for a person, by a cause whose configured response is to stop
    /// or by a drain's deadline: every later tick returns at once, with no I/O.
    Stopped(StopCause),
}

/// The five kinds of work, each with its own retry wait and its own degraded
/// state: a failure in one task holds no other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Task {
    /// Reading the WAL into staged files (and booting).
    Sync,
    /// The checkpoint protocol.
    Checkpoint,
    /// Staged files to the replica.
    Upload,
    /// Deleting staged level-0 files the replica's level 1 covers.
    Prune,
    /// Listing the replica for maintenance, and a failed job whose level keeps no wait of
    /// its own (a retention delete). A job whose level does keep one waits there, so one
    /// failing level starves no other, but its persistent failure is still this task's
    /// degraded state.
    Maintenance,
}

impl Task {
    /// Every task, in priority order.
    pub const ALL: [Self; 5] = [
        Self::Sync,
        Self::Checkpoint,
        Self::Upload,
        Self::Prune,
        Self::Maintenance,
    ];
}

/// A task that met a persistent failure and keeps trying.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Degraded {
    /// The newest failure's cause.
    pub cause: DegradedCause,
    /// When the task first failed this way without a success between; for `Bug`, the first
    /// since the engine last ran [`MAX_BACKOFF`] without one.
    pub since: Timestamp,
    /// Failures in a row, the first included.
    pub retries: u32,
}

/// Whether the cause is one a task's success does not end: a store that cannot make create-only
/// writes (until the process restarts, D79). It says how every later write is made, not that the
/// replica may be wrong, so it keeps no restore point (`docs/decisions/D779.md`).
pub(super) const fn outlasts_success(cause: DegradedCause) -> bool {
    match cause {
        DegradedCause::ConditionalWritesUnsupported => true,
        DegradedCause::StoreDenied
        | DegradedCause::StoreRefused
        | DegradedCause::RemoteCorrupt
        | DegradedCause::RootRefused(_)
        | DegradedCause::OtherWriter
        | DegradedCause::RemoteRegressed
        | DegradedCause::WalCorrupt
        | DegradedCause::WalTruncated
        | DegradedCause::WalUnlinked
        | DegradedCause::WalSyncFailed
        | DegradedCause::PageSizeChanged { .. }
        | DegradedCause::Bug
        | DegradedCause::ReplicaHole
        | DegradedCause::Stalled(_) => false,
    }
}

/// One task's retry memory: how many failures in a row, until when it waits,
/// and whether the run of failures is a persistent one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Retry {
    attempts: Option<NonZeroU32>,
    until: Option<Timestamp>,
    /// The degraded state counts its own failures: a maintenance job whose
    /// level keeps the wait clears `attempts` on every failure.
    degraded: Option<Degraded>,
}

impl Retry {
    pub(super) fn failures(&self) -> u32 {
        self.attempts.map_or(0, NonZeroU32::get)
    }

    pub(super) fn ready(&self, now: Timestamp) -> bool {
        self.until.is_none_or(|until| now >= until)
    }

    /// When the task may run again, until a tick at or after it lets it go.
    pub(super) const fn until(&self) -> Option<Timestamp> {
        self.until
    }

    /// Lets a passed wait go: the task is ready, and its deadline is no
    /// longer one the actor holds. The failure count stays for the doubling.
    pub(super) fn expire(&mut self, now: Timestamp) {
        self.until = self.until.filter(|until| *until > now);
    }

    /// Lets the wait go at once, keeping the count for the doubling: fail-stop's probe at
    /// the bound (`crate::failstop`).
    pub(super) const fn probe(&mut self) {
        self.until = None;
    }

    /// Counts one more failure (saturating: a retried fault never gives up)
    /// and waits until what `wait` makes of the count; returns that instant.
    pub(super) fn fail(&mut self, wait: impl FnOnce(NonZeroU32) -> Timestamp) -> Timestamp {
        let attempt = self
            .attempts
            .map_or(NonZeroU32::MIN, |attempts| attempts.saturating_add(1));
        self.attempts = Some(attempt);
        let until = wait(attempt);
        self.until = Some(until);
        until
    }

    /// Waits until `until` without counting a failure: the doubling and the stall count stay
    /// as they were.
    pub(super) const fn hold(&mut self, until: Timestamp) {
        self.until = Some(until);
    }

    /// Marks the task degraded by `cause`; returns when the degradation began,
    /// which a later failure of the same run keeps.
    pub(super) fn degrade(&mut self, cause: DegradedCause, now: Timestamp) -> Timestamp {
        let since = self.degraded.map_or(now, |was| was.since);
        let counted = self.degraded.map_or(1, |was| was.retries.saturating_add(1));
        self.degraded = Some(Degraded {
            cause,
            since,
            retries: counted.max(self.attempts.map_or(1, NonZeroU32::get)),
        });
        since
    }

    /// Puts back a cause that stands whatever succeeds (a store without create-only writes),
    /// dated from when it was first raised, when nothing else degrades the task now: another
    /// cause's success just cleared it, and the standing one must show again.
    pub(super) fn stand(&mut self, cause: DegradedCause, since: Timestamp) {
        if self.degraded.is_none() {
            self.degraded = Some(Degraded {
                cause,
                since,
                retries: 1,
            });
        }
    }

    /// The task's degraded state, if it has one. Its count is never below
    /// the task's own: a failure that only retries counts too.
    pub(super) fn degraded(&self) -> Option<Degraded> {
        self.degraded.map(|was| Degraded {
            retries: was.retries.max(self.attempts.map_or(1, NonZeroU32::get)),
            ..was
        })
    }

    /// The failure count a regression's degradation carries across successes, taken up again
    /// before the next regression's failure is counted, so its wait goes on doubling.
    pub(super) fn resume_regressed(&mut self) {
        if let Some(was) = self.degraded
            && was.cause == DegradedCause::RemoteRegressed
            && let Some(rounds) = NonZeroU32::new(was.retries)
        {
            self.attempts = self.attempts.max(Some(rounds));
        }
    }

    /// A listing showed the replica holding everything this engine confirmed: a regression's
    /// degradation, its count and its wait end.
    pub(super) fn listing_confirms(&mut self) {
        if self
            .degraded
            .is_some_and(|was| was.cause == DegradedCause::RemoteRegressed)
        {
            *self = Self::default();
        }
    }

    /// Forgets the wait and the count, not a degradation: a maintenance job
    /// whose level keeps its own wait failed.
    pub(super) const fn clear_wait(&mut self) {
        self.attempts = None;
        self.until = None;
    }

    /// A success: the next failure starts from the first attempt, and the
    /// task is no longer degraded, unless by a store without create-only writes
    /// (every later success is a replacing write, until the process restarts),
    /// or by a regression (until a listing shows the replica whole).
    pub(super) fn succeed(&mut self) {
        // A regression outlasts the success too, with its count: an upload that succeeds after
        // a listing that ended low proves nothing about the replica (a listing that hides the
        // newest file, a job that keeps deleting it), so the next listing that ends low waits
        // longer than the last instead of starting from the first wait again. Only a listing
        // that shows the replica whole ends it ([`Self::listing_confirms`]).
        if let Some(was) = self.degraded
            && was.cause == DegradedCause::RemoteRegressed
        {
            *self = Self {
                degraded: Some(was),
                ..Self::default()
            };
            return;
        }
        let kept = self
            .degraded
            .filter(|was| outlasts_success(was.cause))
            .map(|was| Degraded { retries: 1, ..was });
        *self = Self {
            degraded: kept,
            ..Self::default()
        };
    }
}

/// Every task's retry memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Tasks {
    sync: Retry,
    checkpoint: Retry,
    upload: Retry,
    prune: Retry,
    maintain: Retry,
    /// The bugs met since the engine last ran [`MAX_BACKOFF`] without one: what degrades the
    /// sync task when nothing else does, and the count that doubles the wait before a rebuild.
    /// Apart from the tasks' own, which a success or another cause replaces
    /// (`docs/decisions/D771.md`).
    bug: Option<Degraded>,
    /// When `bug` ends if no other comes: [`MAX_BACKOFF`] after the last boot.
    clean_at: Option<Timestamp>,
}

impl Tasks {
    pub(super) const fn get(&self, task: Task) -> &Retry {
        match task {
            Task::Sync => &self.sync,
            Task::Checkpoint => &self.checkpoint,
            Task::Upload => &self.upload,
            Task::Prune => &self.prune,
            Task::Maintenance => &self.maintain,
        }
    }

    pub(super) const fn get_mut(&mut self, task: Task) -> &mut Retry {
        match task {
            Task::Sync => &mut self.sync,
            Task::Checkpoint => &mut self.checkpoint,
            Task::Upload => &mut self.upload,
            Task::Prune => &mut self.prune,
            Task::Maintenance => &mut self.maintain,
        }
    }

    pub(super) fn ready(&self, task: Task, now: Timestamp) -> bool {
        self.get(task).ready(now)
    }

    /// Each task's wait, in [`Task::ALL`]'s order: what a tick leaves changed, it set.
    pub(super) fn untils(&self) -> [Option<Timestamp>; 5] {
        Task::ALL.map(|task| self.get(task).until())
    }

    /// Moves `from`'s retry memory to `to` and leaves `from` as a task that never failed:
    /// boot attempts change task when a local course begins or ends (`super::local`), and
    /// their run of failures goes with them.
    pub(super) fn hand(&mut self, from: Task, to: Task) {
        *self.get_mut(to) = std::mem::take(self.get_mut(from));
    }

    pub(super) fn degraded(&self, task: Task) -> Option<Degraded> {
        let bug = self.bug.filter(|_| task == Task::Sync);
        self.get(task).degraded().or(bug)
    }

    /// Whether a task is degraded by a cause retention keeps a restore point for.
    pub(super) fn hold_restore_point(&self) -> bool {
        Task::ALL.iter().any(|task| {
            let degraded = self.degraded(*task);
            degraded.is_some_and(|was| !outlasts_success(was.cause))
        })
    }

    /// Counts a bug met at `now`, which takes the sync task's degradation from any other.
    pub(super) fn bug(&mut self, now: Timestamp) -> Degraded {
        let (since, met) = self.bug.map_or((now, 0), |was| (was.since, was.retries));
        let bug = Degraded {
            cause: DegradedCause::Bug,
            since,
            retries: met.saturating_add(1),
        };
        self.bug = Some(bug);
        self.clean_at = None;
        self.sync.degraded = None;
        bug
    }

    /// A stop does not sit out a bug's wait.
    pub(super) const fn release_bug_wait(&mut self) {
        if self.bug.is_some() {
            self.sync.probe();
        }
    }

    /// Starts the clean run that ends a bug's degradation: a boot succeeded.
    pub(super) fn booted(&mut self, now: Timestamp) {
        self.clean_at = self.bug.map(|_| now.saturating_add(MAX_BACKOFF));
    }

    /// Lets every passed wait go (W1: a passed deadline is work, not a wait).
    pub(super) fn expire(&mut self, now: Timestamp) {
        for task in Task::ALL {
            self.get_mut(task).expire(now);
        }
        if self.clean_at.is_some_and(|at| now >= at) {
            self.bug = None;
            self.clean_at = None;
        }
    }
}

/// The live database's pages a scheduled verify compares a restore with:
/// asked for, read, taken. One value, so a request cannot be forgotten while
/// the pages it was answered with are dropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Live {
    /// Nobody asked.
    Idle,
    /// Asked for; the next sync tick that begins with the uploads caught up reads them.
    Wanted,
    /// Read, and not yet taken: there to take once the replica holds their transaction.
    Read(LivePages),
}

impl Live {
    /// Asks for the pages; pages already read and not taken are read again.
    pub(super) fn ask(&mut self) {
        *self = Self::Wanted;
    }

    pub(super) const fn wanted(&self) -> bool {
        match self {
            Self::Wanted => true,
            Self::Idle | Self::Read(_) => false,
        }
    }

    /// The pages, once, when the replica is `confirmed` to hold their transaction: taken,
    /// nobody is asking any more.
    pub(super) fn take(&mut self, confirmed: Option<Txid>) -> Option<LivePages> {
        match std::mem::replace(self, Self::Idle) {
            Self::Read(live) if Some(live.txid()) <= confirmed => Some(live),
            kept @ (Self::Idle | Self::Wanted | Self::Read(_)) => {
                *self = kept;
                None
            }
        }
    }

    /// What stands of the request when the engine is rebuilt, or drops staged files whose ids
    /// go to other transactions: pages read and not yet taken are asked for again.
    pub(super) const fn read_again(&self) -> Self {
        match self {
            Self::Idle => Self::Idle,
            Self::Wanted | Self::Read(_) => Self::Wanted,
        }
    }
}

/// What maintenance remembers: the planner's state, and when a fresh listing
/// could change its answer.
#[derive(Clone, Debug)]
pub(super) struct Maintain {
    /// The planner's per-level backoff.
    pub(super) state: MaintainState,
    /// A job, a boot or a setting changed what a listing would decide: the
    /// next maintenance tick lists.
    pub(super) stale: bool,
    /// When the next listing is due: the last `Due::Wait.until`, brought
    /// forward by each upload to when its file can first matter.
    pub(super) until: Option<Timestamp>,
    /// The last transaction of the replica's level 1 in the last listing;
    /// `None` before the first. A staged file at or below it was compacted.
    pub(super) level_one: Option<Txid>,
    /// Uploads run since prune or a maintenance listing last did work; at [`FAIR_SHARE`]
    /// they take the next unit ahead of uploads. Counted per process, so a boot with a
    /// backlog gets its first turn after that many uploads.
    pub(super) passed_over: u32,
    /// The newest file known at each level, so a pass can list the tail of a level instead
    /// of all of it. In memory only; every fault drops it.
    pub(super) remembered: Remembered,
    /// The levels 1 to 8 the last listing of each found empty, from the boot's listing of
    /// every level on: a whole listing leaves out those above the configured top. Kept across
    /// faults, as Go never lists those levels at all; each boot learns it again.
    pub(super) empty: EmptyLevels,
    /// When a maintenance pass first saw a hole after the newest snapshot, until a whole
    /// listing shows none: health reports it (`DegradedCause::ReplicaHole`, D423).
    pub(super) hole_since: Option<Timestamp>,
}

/// How many uploads in a row run before prune or maintenance, when either has work, takes
/// a unit ahead of them. Uploads otherwise come first, so an engine whose uploads never go
/// idle (a backlog, a slow disk, a process killed every few seconds) would never compact,
/// prune staging or delete what retention lets go.
pub(super) const FAIR_SHARE: u32 = 8;

impl Default for Maintain {
    fn default() -> Self {
        Self {
            state: MaintainState::default(),
            stale: true,
            until: None,
            level_one: None,
            passed_over: 0,
            remembered: Remembered::default(),
            empty: EmptyLevels::default(),
            hole_since: None,
        }
    }
}

impl Maintain {
    /// A passed wait becomes a listing still owed, so it is no longer a
    /// deadline the actor holds while uploads keep maintenance back.
    pub(super) fn expire(&mut self, now: Timestamp) {
        if self.until.is_some_and(|until| until <= now) {
            self.until = None;
            self.stale = true;
        }
    }

    /// The listing no longer holds, and what was remembered of it with it: the next pass lists
    /// the whole replica.
    pub(super) fn relist(&mut self) {
        self.stale = true;
        self.remembered.owe_full();
    }

    /// Brings the next listing forward to `at`, never back.
    pub(super) fn list_by(&mut self, at: Timestamp) {
        self.until = Some(self.until.map_or(at, |until| until.min(at)));
    }

    /// Whether `due` could answer differently than it last did.
    pub(super) fn wants_listing(&self, now: Timestamp) -> bool {
        self.stale || self.until.is_some_and(|until| now >= until)
    }
}

impl Actor {
    /// Switches retention on or off while the actor runs, as Go's
    /// `Store.SetRetentionEnabled` does (`store.go:573-581`). Compaction and snapshots are
    /// unaffected. The next maintenance tick lists the replica again, so switching it on
    /// resumes deletes at once rather than at the last wait's end. A restart takes the setting
    /// from the [`super::ActorConfig`] it is given.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_retention(&mut self, retention: RetentionMode) {
        let maintenance = self.kept.cfg.maintenance.clone();
        self.kept.cfg.maintenance = maintenance.with_retention(retention);
        // What was remembered was decided under the old setting.
        self.engine.maintain.relist();
    }

    /// Whether retention deletes anything right now.
    #[must_use]
    #[cfg(any(test, feature = "testing"))]
    pub const fn retention(&self) -> RetentionMode {
        self.kept.cfg.maintenance.retention()
    }
}

#[cfg(test)]
mod tests;
