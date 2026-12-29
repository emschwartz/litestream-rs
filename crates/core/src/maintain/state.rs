//! What the maintenance loop remembers between calls to [`super::due`].
//!
//! The planner reads a listing, not history, so the facts that a listing
//! cannot carry live here, each bounded by the eight compaction levels:
//!
//! - Backoff. A job that failed is not planned again at its level until a
//!   doubling wait has passed ([`backoff_wait`]: at most [`MAX_BACKOFF`],
//!   unless a throttled store asks for longer), so one failing level cannot
//!   starve the snapshot and the deletes behind it. A success at the level
//!   clears it. Go runs each level on its own ticker; this
//!   is the same independence without a thread.
//! - Windows this engine closed. A level is compacted once per window, and the
//!   output's time (its last input's) is usually from the window before, so it
//!   cannot say the window is closed. The time of this engine's last compaction
//!   into each level that took every source file, or every one up to a hole, is kept
//!   instead ([`MaintainState::drained_since`]). For the snapshot it is the time the last
//!   one this engine wrote began: a store clock behind the host's lists it
//!   before its window.
//! - That the store rejected this engine's last snapshot. A delete that failed or has yet to
//!   land leaves the bad object listed, and a listing cannot say it is bad, so without this the
//!   snapshot would not be tried again in its window (`docs/decisions/D783.md`).
//! - How far the wall clock is ahead of engine time, noted as each pass begins. Files carry the
//!   wall clock's times, so windows and ages are compared on it ([`Wall`]), and every wait is
//!   engine time (`docs/decisions/D778.md`).
//! - The kept restore point. While a task of the actor is degraded, the newest
//!   transaction the replica held when the degradation began is pinned: the
//!   files of its restore chain are not deleted, and the rest of the replica
//!   is retained as usual (`retain`). The actor sets it and clears it.
//!
//! Nothing here can make retention delete more than a fresh state would: a
//! remembered fact only holds or delays. (The retention anchor is not kept
//! for that reason; see `retain`.)
//!
//! None of it survives a restart. That is safe for backoff (one extra
//! attempt) and for a closed window (where the listing does not close it too,
//! one more job in the window the process starts in). A rejected snapshot still listed then
//! stands for its window's (`docs/decisions/D783.md`).

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use lsr_ltx::{Timestamp, Txid};

use super::{CompactJob, DeleteJob, Interval, Job, MaintainError, Outcome, go_truncate};
use crate::compact::{CompactError, MAX_INPUTS};
use crate::fault::{Backoff, Fault, backoff_wait};
use crate::inventory::Inventory;
use crate::layout::{FileKey, Level};
use crate::store::StoreError;

/// The wait a throttled store asked for, if the job failed on one.
const fn retry_after(err: &MaintainError) -> Option<Duration> {
    let store = match err {
        MaintainError::Compact(err) => {
            match err {
                CompactError::Source(err) | CompactError::Dest(err) | CompactError::Commit(err) => {
                    err
                }
                // A local store names no wait.
                CompactError::Local(_)
                | CompactError::InputVanished { .. }
                | CompactError::Input { .. }
                | CompactError::Encode(_)
                | CompactError::Inputs(_)
                | CompactError::SnapshotLevel { .. }
                | CompactError::Bug(_) => return None,
            }
        }
        MaintainError::Delete(err) => err,
    };
    if let StoreError::Throttled { retry_after, .. } = store {
        *retry_after
    } else {
        None
    }
}

/// A reading of the wall clock: what the time of a file on the replica is compared with, as Go
/// compares it. It is not engine time, which stands still while the machine is suspended and
/// which every wait is on, and the two do not compare: [`MaintainState`] turns one into the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Wall(pub(crate) Timestamp);

/// The first wait after a failure; each further failure doubles it.
const RETRY_BASE: Duration = Duration::from_secs(10);

/// What a level remembers of its failures. Each transition takes the old value, so a failure
/// cannot drop a hold by leaving it out.
#[derive(Clone, Copy, Debug)]
enum LevelRetry {
    /// Waiting out a failure.
    Backoff {
        failures: NonZeroU32,
        until: Timestamp,
    },
    /// The level's merge failed on a damaged `input`: it stands, whenever the wait ends, until
    /// the level merges, this engine deletes it, or a listing shows it gone or covered
    /// ([`MaintainState::settle_damage`]).
    Held {
        input: FileKey,
        failures: NonZeroU32,
        until: Timestamp,
    },
}

impl LevelRetry {
    const fn failures(self) -> NonZeroU32 {
        match self {
            Self::Backoff { failures, .. } | Self::Held { failures, .. } => failures,
        }
    }

    const fn until(self) -> Timestamp {
        match self {
            Self::Backoff { until, .. } | Self::Held { until, .. } => until,
        }
    }

    const fn damaged(self) -> Option<FileKey> {
        match self {
            Self::Backoff { .. } => None,
            Self::Held { input, .. } => Some(input),
        }
    }

    /// Another failure after `last` (none: the first), waiting until `until`: a held level
    /// stays held over its input.
    fn failed(last: Option<Self>, until: impl FnOnce(NonZeroU32) -> Timestamp) -> Self {
        let failures = last.map_or(NonZeroU32::MIN, |last| last.failures().saturating_add(1));
        let until = until(failures);
        match last {
            Some(Self::Held { input, .. }) => Self::Held {
                input,
                failures,
                until,
            },
            Some(Self::Backoff { .. }) | None => Self::Backoff { failures, until },
        }
    }

    /// A merge that failed on a damaged input (`Some`), or on a corrupt output that names none:
    /// it waits until `until`, its count as it was.
    fn held_over(self, until: Timestamp, input: Option<FileKey>) -> Self {
        let failures = self.failures();
        match input {
            Some(input) => Self::Held {
                input,
                failures,
                until,
            },
            None => Self::Backoff { failures, until },
        }
    }

    /// The hold over a listed input ends: the wait stays.
    fn released(self) -> Self {
        match self {
            Self::Held {
                failures, until, ..
            } => Self::Backoff { failures, until },
            Self::Backoff { .. } => self,
        }
    }

    /// This engine deleted `keys` (ascending): a hold over one of them ends.
    fn deleted(self, keys: &[FileKey]) -> Self {
        match self {
            Self::Held { input, .. } if keys.binary_search(&input).is_ok() => self.released(),
            Self::Held { .. } | Self::Backoff { .. } => self,
        }
    }
}

/// Maintenance memory. Start with [`Default`]; feed every job's outcome to
/// [`Self::record`] (and [`Self::record_snapshot`] for the snapshot).
#[derive(Clone, Debug, Default)]
pub struct MaintainState {
    /// By destination level; [`Level::SNAPSHOT`] is the snapshot's slot.
    retries: BTreeMap<Level, LevelRetry>,
    /// The restore point retention keeps with its chain.
    kept_restore_point: Option<Txid>,
    /// A snapshot built from level-0 files failed: until a restart, the first snapshot is read
    /// from the database, which does not depend on those files.
    seed_refused: bool,
    /// How many snapshots the store took at a size, or with a number of parts, other than the
    /// one sent, since one was last written. The bad object may still be listed: until one is
    /// written, a listed snapshot neither closes its window nor reaches the newest transaction
    /// (`docs/decisions/D783.md`).
    snapshots_rejected: u32,
    /// By level, when this engine last compacted into it everything its sources held, or
    /// everything up to a hole in them; in the snapshot's slot, when the last snapshot it wrote
    /// began ([`Self::drained_since`]).
    drained: BTreeMap<Level, Wall>,
    /// When the last snapshot job began. A snapshot closes the window it began in, not one a
    /// long upload ends in: its pages are that old, and so is the header time Go's test reads.
    snapshot_began: Option<Wall>,
    /// How far the wall clock read ahead of engine time at the last pass, in milliseconds.
    wall_ahead: i64,
}

impl MaintainState {
    /// Notes that the wall clock reads `wall` at engine time `now`: every pass begins with it.
    /// A gain of under a second is the time between two readings, not a step: taken for one, it
    /// would wake a pass just before its window opens. A loss counts at once, so a window is
    /// never taken as open before the wall clock says so, and no snapshot is dated before it.
    pub(crate) const fn see_wall(&mut self, now: Timestamp, wall: Timestamp) {
        let ahead = wall.unix_millis().saturating_sub(now.unix_millis());
        if ahead < self.wall_ahead || ahead >= self.wall_ahead.saturating_add(1_000) {
            self.wall_ahead = ahead;
        }
    }

    /// The wall clock at engine time `now`.
    pub(crate) const fn wall(&self, now: Timestamp) -> Wall {
        Wall(Timestamp::from_unix_millis(
            now.unix_millis().saturating_add(self.wall_ahead),
        ))
    }

    /// Engine time when the wall clock reads `at`, if neither clock steps before then. The one
    /// place a wall time becomes a wait, as Go sleeps `time.Until` a window's start
    /// (`store.go`, `monitorCompactionLevel`).
    pub(crate) const fn wake(&self, at: Wall) -> Timestamp {
        Timestamp::from_unix_millis(at.0.unix_millis().saturating_sub(self.wall_ahead))
    }

    /// The start of the `interval` window the wall clock is in at engine time `now`, and when
    /// to wake for the next.
    pub(crate) fn window(&self, now: Timestamp, interval: Interval) -> (Wall, Timestamp) {
        let start = go_truncate(self.wall(now).0, interval);
        let step = i64::try_from(interval.millis()).unwrap_or(i64::MAX);
        let next = Timestamp::from_unix_millis(start.unix_millis().saturating_add(step));
        (Wall(start), self.wake(Wall(next)))
    }

    /// Keeps the restore chain of `txid` from retention, or (`None`) lets the
    /// last kept restore point go.
    pub const fn set_kept_restore_point(&mut self, txid: Option<Txid>) {
        self.kept_restore_point = txid;
    }

    /// The restore point retention keeps, if one is pinned.
    #[must_use]
    pub const fn kept_restore_point(&self) -> Option<Txid> {
        self.kept_restore_point
    }

    /// Whether the first snapshot must be read from the database: one built from the
    /// replica's level-0 files failed.
    #[must_use]
    pub(crate) const fn seed_refused(&self) -> bool {
        self.seed_refused
    }

    /// Whether the last snapshot this engine wrote was rejected and none was written since.
    #[must_use]
    pub(crate) const fn snapshot_rejected(&self) -> bool {
        self.snapshots_rejected > 0
    }

    /// Whether the store rejected the snapshot again after a retry, and none was written since:
    /// the failure persists, and health reports it.
    #[must_use]
    pub(crate) const fn snapshot_rejected_again(&self) -> bool {
        self.snapshots_rejected > 1
    }

    /// Whether a job of this engine closed `level`'s window that began at `start`: a
    /// compaction that ran at or after `start` and took every source file the level had, or every
    /// one up to a hole in them, or, for [`Level::SNAPSHOT`], a snapshot begun at or after it.
    /// Go compacts a level once per window, at the window's start (`store.go`, `monitorCompactionLevel`). A listed time
    /// cannot say this: a compaction's is its last input's, which a compaction at the start of
    /// a window finds in the window before (`docs/decisions/D242.md`), and a store clock behind
    /// the host's dates a snapshot before its window (`docs/decisions/D760.md`).
    #[must_use]
    pub(crate) fn drained_since(&self, level: Level, start: Wall) -> bool {
        self.drained.get(&level).is_some_and(|at| *at >= start)
    }

    /// Makes the first snapshot a read of the database.
    pub(crate) const fn refuse_seed(&mut self) {
        self.seed_refused = true;
    }

    /// Notes that `job` begins at `now`: a snapshot closes the window of that time, however long
    /// it then waits for its last transaction's level-0 file (`docs/decisions/D757.md`).
    pub(crate) const fn begins(&mut self, job: &Job, now: Timestamp) {
        if let Job::Snapshot(_) = job {
            self.snapshot_began = Some(self.wall(now));
        }
    }

    /// Notes how `job` ended at `now`.
    pub fn record(&mut self, now: Timestamp, job: &Job, outcome: &Outcome) {
        match job {
            Job::Compact(job) => self.record_compact(now, job, outcome),
            Job::Delete(job) => self.record_delete(job, outcome),
            // The actor's loop runs it and reports through `record_snapshot`.
            Job::Snapshot(_) => {}
        }
    }

    /// Notes how a snapshot job ended at `now`: `None` for a success, else
    /// the fault it failed with. A success closes the window the job began in.
    pub fn record_snapshot(&mut self, now: Timestamp, failed: Option<&Fault>) {
        match failed {
            None => {
                self.retries.remove(&Level::SNAPSHOT);
                self.snapshots_rejected = 0;
                let began = self.snapshot_began.take().unwrap_or(self.wall(now));
                self.drained.insert(Level::SNAPSHOT, began);
            }
            Some(fault) => {
                let hint = if let Fault::StoreThrottled { retry_after } = fault {
                    *retry_after
                } else {
                    None
                };
                self.fail(Level::SNAPSHOT, now, hint);
                if fault.leaves_bad_snapshot() {
                    self.snapshots_rejected = self.snapshots_rejected.saturating_add(1);
                }
            }
        }
    }

    /// Notes a snapshot whose own sync step gave no proof to begin from. It waits as after a
    /// failure: planned again at once, a writer that outruns every such step would cost a whole
    /// listing for each.
    pub(crate) fn snapshot_unproven(&mut self, now: Timestamp) {
        self.fail(Level::SNAPSHOT, now, None);
    }

    fn record_compact(&mut self, now: Timestamp, job: &CompactJob, outcome: &Outcome) {
        let level = job.level();
        match outcome {
            Outcome::Compacted { .. } => {
                self.retries.remove(&level);
                // A run shorter than the most one job takes ended where the sources did, or at a
                // hole in them, and the files after a hole wait for the next window. A full run
                // may have left a backlog, which drains inside the window.
                if job.inputs().files().len() < MAX_INPUTS {
                    let at = self.wall(now);
                    self.drained.insert(level, at);
                }
            }
            // The listing changed under the job; asking again is the answer.
            Outcome::Replan { .. } => {}
            Outcome::Failed(err @ (MaintainError::Compact(_) | MaintainError::Delete(_))) => {
                self.fail(level, now, retry_after(err));
            }
            Outcome::Deleted { .. } => self.fail(level, now, None),
        }
    }

    fn record_delete(&mut self, job: &DeleteJob, outcome: &Outcome) {
        // A delete of a damaged input ends the hold over it: no merge reads it again.
        if let Outcome::Deleted { .. } = outcome {
            for retry in self.retries.values_mut() {
                *retry = retry.deleted(job.keys());
            }
        }
    }

    /// Counts a failure at `level` and waits as [`backoff_wait`] says for the store's
    /// `retry_after`. The count, not the last wait, drives the doubling.
    /// A hold over a damaged input stays: a failure of another kind before the merge reached the
    /// input says nothing of it, and the next merge reads it again (`docs/decisions/D458.md`).
    fn fail(&mut self, level: Level, now: Timestamp, retry_after: Option<Duration>) {
        let last = self.retries.get(&level).copied();
        let retry = LevelRetry::failed(last, |failures| {
            let wait = backoff_wait(
                retry_after.map_or(Backoff::Doubling, Backoff::After),
                failures,
                RETRY_BASE,
            );
            now.saturating_add(wait)
        });
        self.retries.insert(level, retry);
    }

    /// Keeps a level whose merge failed on a damaged input from being planned again until
    /// `until`, its failure count as it was, as Go's compaction runs again only at the next
    /// interval (`docs/decisions/D458.md`). The damage stands past `until`: the level is still
    /// [`Self::held_over_damage`] over `input` until it merges or the input is no longer one.
    /// An output the encoder refused names no input, and holds the level with nothing to settle.
    pub(crate) fn hold_over_damage(
        &mut self,
        level: Level,
        until: Timestamp,
        input: Option<FileKey>,
    ) {
        // The interval, not the doubling wait: Go runs the merge once an interval however often
        // it failed, so a longer wait is no closer to Go than a shorter one.
        if let Some(retry) = self.retries.get_mut(&level) {
            *retry = retry.held_over(until, input);
        }
    }

    /// Whether a level's last merge failed on a damaged input that is still one: no other job's
    /// success is a recovery of maintenance meanwhile.
    pub(crate) fn held_over_damage(&self) -> bool {
        self.retries.values().any(|retry| retry.damaged().is_some())
    }

    /// Ends each hold over a damaged input that `inventory` shows is no longer an input of its
    /// level: a file at the level that reaches into it, or, on a `whole` listing, the input gone, or
    /// an empty level starting above a snapshot that covers it (D224). A short listing shows
    /// only some levels' newest files, so what it does not show proves nothing.
    pub(crate) fn settle_damage(&mut self, inventory: &Inventory, whole: bool) {
        for (level, retry) in &mut self.retries {
            let Some(input) = retry.damaged() else {
                continue;
            };
            let dst = inventory.level(*level);
            let start = dst
                .last()
                .map(|info| info.key.range().max())
                .or_else(|| whole.then(|| super::snapshot_end(inventory)).flatten());
            // The planner's rule: a level's next merge reads only files that start past its
            // newest (`super::plan_level`), so one it reaches into is read by none.
            let covered = start.is_some_and(|start| start >= input.range().min());
            let gone = whole
                && !inventory
                    .level(input.level())
                    .iter()
                    .any(|f| f.key == input);
            if covered || gone {
                *retry = retry.released();
            }
        }
    }

    /// Whether any level's failed job is waiting out its backoff at `now`.
    pub(crate) fn backing_off(&self, now: Timestamp) -> bool {
        self.retries
            .keys()
            .any(|level| self.backing_off_until(*level, now).is_some())
    }

    /// When the level may be planned again, if it is backing off at `now`.
    pub(super) fn backing_off_until(&self, level: Level, now: Timestamp) -> Option<Timestamp> {
        self.retries
            .get(&level)
            .map(|retry| retry.until())
            .filter(|until| *until > now)
    }

    /// When a failed `job` may be planned again, if its level keeps a wait: a compaction's
    /// destination or the snapshot's slot. A delete keeps none.
    pub(crate) fn retry_at(&self, job: &Job, now: Timestamp) -> Option<Timestamp> {
        match job {
            Job::Compact(job) => self.backing_off_until(job.level(), now),
            Job::Snapshot(_) => self.backing_off_until(Level::SNAPSHOT, now),
            Job::Delete(_) => None,
        }
    }
}
