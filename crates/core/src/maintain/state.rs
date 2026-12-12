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
//! - Distrusted outputs. A compaction output or a snapshot the store took at a size
//!   other than the one sent is deleted at once (a checksum refusal deletes nothing and
//!   owes the read-back, `audit`); when that delete fails the key is
//!   remembered here, [`super::due`] plans its delete before anything else at the
//!   level, and retention holds until it is gone. A listing cannot tell such an
//!   object from a good one, and the inputs it "covers" would be deleted.
//!
//! - Windows this engine closed. A level is compacted once per window, and the
//!   output's time (its last input's) is usually from the window before, so it
//!   cannot say the window is closed. The time of this engine's last compaction
//!   into each level that took every source file is kept instead
//!   ([`MaintainState::drained_since`]).
//!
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
//! attempt) and for a closed window (one more compaction in the window the
//! process starts in). A distrusted key forgotten by a crash between the corrupt publish
//! and its delete is found again by the read-back the next boot owes
//! (`audit`), before anything is planned from the listing.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use lsr_ltx::{Timestamp, Txid};

use super::audit::ReadBackFrom;
use super::{CompactJob, DeleteJob, Job, MaintainError, Outcome};
use crate::compact::{CompactError, MAX_INPUTS};
use crate::fault::{Backoff, Fault, backoff_wait};
use crate::inventory::Inventory;
use crate::layout::{FileInfo, FileKey, Level};
use crate::store::StoreError;

/// The wait a throttled store asked for, if the job failed on one.
const fn retry_after(err: &MaintainError) -> Option<Duration> {
    let store = match err {
        MaintainError::Compact(err) | MaintainError::OutputDistrusted { source: err, .. } => {
            match err {
                CompactError::Source(err) | CompactError::Dest(err) => err,
                // A local store names no wait.
                CompactError::Local(_)
                | CompactError::InputVanished { .. }
                | CompactError::InputReplaced { .. }
                | CompactError::Input { .. }
                | CompactError::Encode(_)
                | CompactError::Inputs(_)
                | CompactError::SnapshotLevel { .. }
                | CompactError::Unwitnessed(_)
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

    /// The level's distrusted output is deleted: the level may merge again at once, over the
    /// damaged input it is held over, if any (`docs/decisions/D458.md`).
    fn output_deleted(self, now: Timestamp) -> Option<Self> {
        match self {
            Self::Held { input, .. } => Some(Self::Held {
                input,
                failures: NonZeroU32::MIN,
                until: now,
            }),
            Self::Backoff { .. } => None,
        }
    }
}

/// Maintenance memory. Start with [`Default`]; feed every job's outcome to
/// [`Self::record`] (and [`Self::record_snapshot`] for the snapshot).
#[derive(Clone, Debug, Default)]
pub struct MaintainState {
    /// By destination level; [`Level::SNAPSHOT`] is the snapshot's slot.
    retries: BTreeMap<Level, LevelRetry>,
    /// At most one per level above 0: a level's delete runs first.
    distrusted: BTreeMap<Level, FileKey>,
    /// The restore point retention keeps with its chain.
    kept_restore_point: Option<Txid>,
    /// A snapshot built from level-0 files failed: until a restart, the first snapshot is read
    /// from the database, which does not depend on those files.
    seed_refused: bool,
    /// By level, when this engine last compacted into it everything its sources held
    /// ([`Self::drained_since`]).
    drained: BTreeMap<Level, Timestamp>,
    /// What the last read-back left unread.
    read_back: ReadBackFrom,
}

impl MaintainState {
    /// Notes a read-back that found every newest file sound.
    pub(crate) fn note_read_back(&mut self, from: ReadBackFrom) {
        self.read_back = from;
    }

    /// The files of `level` (ascending) that may be cover for level-0 retention. No fill is
    /// written at the top level or above it, so every file there may be.
    pub(super) fn cover<'a>(
        &self,
        level: Level,
        top: Level,
        files: &'a [FileInfo],
    ) -> &'a [FileInfo] {
        if level >= top {
            return files;
        }
        self.read_back.since(level, files)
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

    /// Whether a compaction of this engine closed `level`'s window that began at `start`: one
    /// that ran at or after `start` and took every source file the level had. Go compacts a
    /// level once per window, at the window's start (`store.go`, `monitorCompactionLevel`).
    /// The output's own time cannot say this: it is its last input's, which a compaction at
    /// the start of a window finds in the window before (`docs/decisions/D242.md`).
    #[must_use]
    pub(crate) fn drained_since(&self, level: Level, start: Timestamp) -> bool {
        self.drained.get(&level).is_some_and(|at| *at >= start)
    }

    /// Makes the first snapshot a read of the database.
    pub(crate) const fn refuse_seed(&mut self) {
        self.seed_refused = true;
    }

    /// Notes how `job` ended at `now`.
    pub fn record(&mut self, now: Timestamp, job: &Job, outcome: &Outcome) {
        match job {
            Job::Compact(job) => self.record_compact(now, job, outcome),
            Job::Delete(job) => self.record_delete(now, job, outcome),
            // The actor's loop runs it and reports through `record_snapshot`.
            Job::Snapshot(_) => {}
        }
    }

    /// Notes how a snapshot job ended at `now`: `None` for a success, else
    /// the fault it failed with.
    pub fn record_snapshot(&mut self, now: Timestamp, failed: Option<&Fault>) {
        match failed {
            None => {
                self.retries.remove(&Level::SNAPSHOT);
            }
            Some(fault) => {
                let hint = if let Fault::StoreThrottled { retry_after } = fault {
                    *retry_after
                } else {
                    None
                };
                self.fail(Level::SNAPSHOT, now, hint);
            }
        }
    }

    /// Remembers a snapshot the store rejected and that could not be deleted:
    /// its delete is planned before the next snapshot, and retention holds
    /// until it is gone.
    pub fn distrust_snapshot(&mut self, key: FileKey) {
        self.distrusted.insert(Level::SNAPSHOT, key);
    }

    fn record_compact(&mut self, now: Timestamp, job: &CompactJob, outcome: &Outcome) {
        let level = job.level();
        match outcome {
            Outcome::Compacted { .. } => {
                self.retries.remove(&level);
                // A run shorter than the most one job takes ended where the sources did. A
                // full one may have left a backlog, which drains inside the window.
                if job.inputs().files().len() < MAX_INPUTS {
                    self.drained.insert(level, now);
                }
            }
            // The listing changed under the job; asking again is the answer.
            Outcome::Replan { .. } => {}
            Outcome::Failed(err @ MaintainError::OutputDistrusted { key, .. }) => {
                self.distrusted.insert(level, *key);
                self.fail(level, now, retry_after(err));
            }
            Outcome::Failed(err @ (MaintainError::Compact(_) | MaintainError::Delete(_))) => {
                self.fail(level, now, retry_after(err));
            }
            Outcome::Deleted { .. } => self.fail(level, now, None),
        }
    }

    fn record_delete(&mut self, now: Timestamp, job: &DeleteJob, outcome: &Outcome) {
        // A delete of a damaged input ends the hold over it: no merge reads it again.
        if let Outcome::Deleted { .. } = outcome {
            for retry in self.retries.values_mut() {
                *retry = retry.deleted(job.keys());
            }
        }
        let hit: Vec<Level> = self
            .distrusted
            .iter()
            .filter(|(_, key)| job.keys().binary_search(key).is_ok())
            .map(|(level, _)| *level)
            .collect();
        for level in hit {
            match outcome {
                Outcome::Deleted { .. } => {
                    self.distrusted.remove(&level);
                    let kept = self
                        .retries
                        .remove(&level)
                        .and_then(|retry| retry.output_deleted(now));
                    if let Some(retry) = kept {
                        self.retries.insert(level, retry);
                    }
                }
                Outcome::Failed(err) => self.fail(level, now, retry_after(err)),
                Outcome::Compacted { .. } | Outcome::Replan { .. } => {
                    self.fail(level, now, None);
                }
            }
        }
    }

    /// Counts a failure at `level` and waits the later of its doubling
    /// backoff and the store's `retry_after`: never shorter than either. The
    /// count, not the last wait, drives the doubling.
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

    /// When a failed `job` may be planned again, if its level keeps a wait:
    /// a compaction's destination, the snapshot's slot, or the level of a
    /// distrusted key the delete names. A retention delete keeps none.
    pub(crate) fn retry_at(&self, job: &Job, now: Timestamp) -> Option<Timestamp> {
        match job {
            Job::Compact(job) => self.backing_off_until(job.level(), now),
            Job::Snapshot(_) => self.backing_off_until(Level::SNAPSHOT, now),
            Job::Delete(job) => job
                .keys()
                .iter()
                .filter(|key| self.distrusted_at(key.level()) == Some(**key))
                .filter_map(|key| self.backing_off_until(key.level(), now))
                .min(),
        }
    }

    /// The level's distrusted output.
    pub(super) fn distrusted_at(&self, level: Level) -> Option<FileKey> {
        self.distrusted.get(&level).copied()
    }

    /// Whether any level holds a rejected output that could not be deleted.
    pub(crate) fn has_distrusted(&self) -> bool {
        !self.distrusted.is_empty()
    }

    /// Forgets distrusted keys that `listed` no longer holds.
    pub(super) fn forget_unlisted(&mut self, listed: impl Fn(&FileKey) -> bool) {
        self.distrusted.retain(|_, key| listed(key));
    }
}
