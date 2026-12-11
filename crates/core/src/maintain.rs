//! The maintenance planner and its executor.
//!
//! [`due`] is a function of a listing, an instant, a schedule and a small
//! [`MaintainState`] (backoff, distrusted outputs and the windows this engine's
//! own compactions closed; see `state`). A fresh state plans from the listing alone,
//! so a restarted process reading the same listing plans the same job. It
//! returns one job; the caller runs it, records the outcome, lists again and
//! asks again.
//!
//! Created-at times are read lazily. The schedule asks for the destination level's last
//! file only when the source has files above it, and for the newest snapshot
//! only when one is otherwise due; retention's reads are listed in its module
//! doc. Each ask is a [`Resolve::Need`], so a listing that carries no exact
//! created-at times costs a request per ask and the job sequence is the one a listing that
//! carries every created-at time gives.
//!
//! A level whose last job failed is skipped until its retry time, so one
//! failing level never keeps the snapshot or the deletes from being planned.
//!
//! Order: compaction of level 1, then 2, up to the top level, then the
//! snapshot. Lower levels first so a higher level compacts what the one below
//! just produced. A level holding a distrusted output (one the store rejected
//! and that could not be removed) plans that key's delete before anything else;
//! so does the snapshot, whose rejected file would otherwise stay listed as
//! the base of every restore between it and the next one.
//!
//! A level compacts when its destination's newest file was not created inside
//! the current window (`go_truncate(now, interval)`) and this engine has not
//! compacted it inside that window, and then only the source
//! files above the destination's max, as one strictly contiguous run of at
//! most [`MAX_INPUTS`]. The output carries the last input's timestamp
//! (so a compaction never makes its output look older than its inputs), which a
//! compaction at the start of a window finds in the window before: the file's own
//! time cannot close the window, so the engine remembers, in memory, that its
//! compaction did ([`MaintainState::drained_since`], `docs/decisions/D242.md`). What a short
//! pass remembers reads the same record, so no pass lists the replica only to learn it
//! (`docs/decisions/D456.md`).
//! A job of [`MAX_INPUTS`] files may have left a backlog and closes nothing:
//! 300 source files drain as three jobs in one window and the last one closes it.
//! A level is so compacted once per window, as Go's level monitor fires once per
//! window; a new process, which remembers nothing, may compact once more in the
//! window it starts in.
//! When the source has nothing above the destination the level is idle: no
//! write, no job, no wake time.
//!
//! # Holes
//!
//! The rule every compaction keeps: its inputs are the strictly contiguous run that starts
//! at the first source file above the destination's newest file, and that file starts at the
//! transaction after the destination's newest. A level therefore never gains a file that
//! does not follow its newest one. Go needs this of a replica it is handed: its compaction
//! reads every source file from the transaction after its destination's newest and refuses
//! the whole set when one does not start where the one before ended (`non-contiguous
//! transaction ids in input files`, ltx `compactor.go`), at every tick, for as long as the
//! files on both sides of the hole are there (`docs/decisions/D228.md`). Go from upstream
//! 27b5e33da on (v0.5.20 and later) goes past a hole above level 0 and warns. Go does not compare
//! its first input with the destination, so a hole right above the destination's newest file
//! it copies one level up without a word.
//!
//! Where the sources do not follow (a file removed from outside, or a hole an earlier
//! version left):
//!
//! - A pass that lists only tails ([`View::Tail`]) plans nothing for that level and asks for
//!   a whole listing ([`Step::Whole`]): a tail cannot tell a lost range from one a lower
//!   level still holds.
//! - A whole listing closes the first hole in any level's sources above the next level's
//!   newest file before any other job and whatever the windows (`plan_fill`): one
//!   compaction, into the hole's level, of the files the level below holds inside the hole.
//!   When that level lacks the range too, its own hole is closed first. Each fill is followed
//!   by another whole listing, so holes close one after the other, lowest level first.
//!   A fill that fails waits out the backoff of the level it writes, and the level above the
//!   hole waits with it (a tail that does not follow asks for no whole listing meanwhile):
//!   a hole a lower level can close is never planned past. Nor is it closed or passed while
//!   a level the fill could read or write holds a rejected output, whose delete goes first.
//! - A range no lower level holds in files that line up is lost. The run ends at it and the
//!   next job starts after it, so the hole is the same hole one level up and no file claims
//!   transactions nothing holds (Go does the same when the hole is right above its
//!   destination's newest file, and is stuck when it is further up).
//!
//! Holes in the top compaction level, and holes below the next level's newest file, are
//! left: no compaction reads them again, Go's included, and restores and retention read all
//! levels together. The actor checks the rule once more before a short pass's compaction is
//! written ([`crate::BugSite::CompactionLeavesAHole`]).
//!
//! The first listing after a boot is read back before anything is planned
//! from it (`audit`): the newest file of each level above 0 must verify, so
//! an output that a crashed process published with wrong bytes is neither an
//! input nor cover.
//!
//! Deletes come last: when no compaction or snapshot is ready, `retain` plans
//! one delete job against a listing that already holds the newest coverage, or
//! says why it refuses (`Due::Wait { held }`). With retention switched off
//! ([`RetentionMode::Off`]) that step is skipped: it reads no created-at time, plans no
//! delete and reports no hold, and the wait is the schedule's alone.
//!
//! The snapshot is written by the actor's loop, which owns the database position;
//! [`SnapshotJob`] only says when. Compaction never deletes its inputs, so a
//! crash at any point leaves a replica that restores: the inputs are still
//! there and the output is either visible or absent. Deletion is a separate
//! [`DeleteJob`], built by retention.

mod audit;
pub(crate) use audit::sound_ends;
mod config;
mod retain;
mod short;
mod state;

use std::cmp::Ordering;

use lsr_ltx::{TRAILER_LEN, Timestamp, Txid, TxidRange};
use thiserror::Error;

use crate::compact::{CompactError, Compacted, Compacting, CompactionInputs, MAX_INPUTS};
use crate::created_at::{Need, Resolve, ResolvedCreatedAt};
use crate::fault::role::Role;
use crate::inventory::{Inventory, is_snapshot_start};
use crate::layout::{FileInfo, FileKey, Level};
use crate::plan::PlanOutcome;
use crate::publish::{Handoff, Parts};
use crate::store::{CorruptCause, ObjectStore, ReadLen, StoreError, WriteMode};
use crate::witness::Sent;
use retain::{Retention, retention};

pub use config::{
    ConfigError, Interval, IntervalError, L0Retention, Maintenance, RetentionMode, Setting,
};
#[cfg(test)]
pub(crate) use short::FULL_LISTING_INTERVAL;
pub(crate) use short::{Gate, Remembered, ShortDecided, Tail, due_short};
pub use state::MaintainState;

#[cfg(test)]
pub(crate) use audit::restores_without;
pub(crate) use audit::{ReadBack, read_back};

#[cfg(test)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "test fixtures do index and time arithmetic on small bounded values"
)]
mod tests;

/// Most keys one `DeleteObjects` call takes on S3 (`s3/replica_client.go:58`).
pub const MAX_DELETE: usize = 1000;

// A job must fit one DeleteObjects call, or a retried job would not converge on one request.
const _: () = assert!(MAX_DELETE >= 1 && MAX_DELETE <= 1000);

/// What a one-off retention pass does next (`replicate -once -enforce-retention`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum OnceRetention {
    /// Delete these keys, list again, ask again.
    Delete(DeleteJob),
    /// Nothing more to delete.
    Done,
    /// Deletions are refused.
    Held(RetentionHold),
}

/// The retention rules alone, with level-0 deletion off, as Go's `-once -enforce-retention`
/// runs them: no compaction and no snapshot is planned (both are off in Go's one-off run).
/// `None` when retention is switched off.
pub(crate) fn once_retention(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Resolve<Option<OnceRetention>> {
    match config.retention() {
        RetentionMode::Off => Resolve::Done(None),
        RetentionMode::Enforce => {
            let config = config.without_level_zero();
            match retention(inventory, now, &config, published, state, resolved) {
                Ok(Retention::Delete(job)) => Resolve::Done(Some(OnceRetention::Delete(job))),
                Ok(Retention::Wait { .. }) => Resolve::Done(Some(OnceRetention::Done)),
                Ok(Retention::Held(hold)) => Resolve::Done(Some(OnceRetention::Held(hold))),
                Err(file) => Resolve::Need(file),
            }
        }
    }
}

/// Go's zero time, 0001-01-01 UTC, in Unix milliseconds.
const GO_ZERO_UNIX_MILLIS: i128 = -62_135_596_800_000;

/// Why a job cannot be built.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum JobError {
    /// A compaction destination outside levels 1 to 8.
    #[error("{level} is not a compaction destination")]
    LevelOutOfRange {
        /// The level given.
        level: Level,
    },
    /// An input not at the level directly below the destination.
    #[error("{key} is not at level {expected}")]
    InputAtWrongLevel {
        /// The input.
        key: FileKey,
        /// The level every input must be at.
        expected: Level,
    },
    /// A delete job with no keys.
    #[error("no keys to delete")]
    NoKeys,
    /// More keys than one delete call takes.
    #[error("{found} keys, at most {MAX_DELETE}")]
    TooManyKeys {
        /// How many were given.
        found: usize,
    },
    /// Keys not strictly ascending (a repeated key counts).
    #[error("{next} does not come after {after}")]
    KeysNotAscending {
        /// The earlier key.
        after: FileKey,
        /// The key that does not follow it.
        next: FileKey,
    },
}

/// One compaction: inputs at `level - 1` become one file at `level`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CompactJob {
    inputs: CompactionInputs,
    level: Level,
}

impl CompactJob {
    /// Checks the destination and the inputs' level. Also guarantees the
    /// output level is strictly above every input's.
    ///
    /// # Errors
    /// [`JobError::LevelOutOfRange`] unless `level` is 1 to 8;
    /// [`JobError::InputAtWrongLevel`] for the first input not at `level - 1`.
    pub fn new(inputs: CompactionInputs, level: Level) -> Result<Self, JobError> {
        let expected = Level::new(level.get().saturating_sub(1))
            .filter(|_| Level::COMPACTION.contains(&level))
            .ok_or(JobError::LevelOutOfRange { level })?;
        if let Some(wrong) = inputs
            .files()
            .iter()
            .find(|info| info.key.level() != expected)
        {
            return Err(JobError::InputAtWrongLevel {
                key: wrong.key,
                expected,
            });
        }
        Ok(Self { inputs, level })
    }

    /// The files to merge, oldest first.
    #[must_use]
    pub const fn inputs(&self) -> &CompactionInputs {
        &self.inputs
    }

    /// The destination level.
    #[must_use]
    pub const fn level(&self) -> Level {
        self.level
    }

    /// The key the output is published under.
    #[must_use]
    #[cfg(test)]
    pub fn output_key(&self) -> FileKey {
        FileKey::new(self.level, self.inputs.range())
    }
}

/// Write a snapshot when the database position is above `after`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SnapshotJob {
    /// The newest snapshot's last transaction; `None` when there is none.
    pub after: Option<Txid>,
    /// The newest position the planner saw. The actor snapshots its own
    /// position, which is at least this; a job with `from` snapshots the end of its inputs.
    pub through: Txid,
    /// The level-0 files to build the snapshot from, when the replica already holds the
    /// database from transaction 1: the first start's own file, so the database file is
    /// not read a second time. `None` reads the database.
    pub from: Option<CompactionInputs>,
}

/// One delete call's keys.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DeleteJob {
    keys: Vec<FileKey>,
}

impl DeleteJob {
    /// Checks the keys.
    ///
    /// # Errors
    /// [`JobError::NoKeys`], [`JobError::TooManyKeys`] above [`MAX_DELETE`],
    /// or [`JobError::KeysNotAscending`].
    pub fn new(keys: Vec<FileKey>) -> Result<Self, JobError> {
        if keys.is_empty() {
            return Err(JobError::NoKeys);
        }
        if keys.len() > MAX_DELETE {
            return Err(JobError::TooManyKeys { found: keys.len() });
        }
        for pair in keys.windows(2) {
            if let [after, next] = pair
                && after >= next
            {
                return Err(JobError::KeysNotAscending {
                    after: *after,
                    next: *next,
                });
            }
        }
        Ok(Self { keys })
    }

    /// The keys, ascending.
    #[must_use]
    pub fn keys(&self) -> &[FileKey] {
        &self.keys
    }
}

/// One unit of maintenance work.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Job {
    /// Merge a run of files into the next level.
    Compact(CompactJob),
    /// Write a snapshot (the actor's loop runs it).
    Snapshot(SnapshotJob),
    /// Delete files.
    Delete(DeleteJob),
}

impl Job {
    /// What a merge job merges and where it puts it: a compaction's inputs and level, or the
    /// level-0 files a first snapshot is built from (at the snapshot level). `None` for a
    /// delete and for a snapshot read from the database.
    #[must_use]
    pub(crate) fn merge(&self) -> Option<(&CompactionInputs, Level)> {
        match self {
            Self::Compact(job) => Some((job.inputs(), job.level())),
            Self::Snapshot(SnapshotJob {
                from: Some(inputs), ..
            }) => Some((inputs, Level::SNAPSHOT)),
            Self::Snapshot(_) | Self::Delete(_) => None,
        }
    }
}

/// Why deletions are refused right now. Compaction and snapshots still run.
/// Every variant is a listing that cannot safely be read as a history; the
/// rules and the gate's order are in the `retain` module docs.
#[derive(Clone, PartialEq, Eq, Debug, Error)]
pub enum RetentionHold {
    /// A name in the listing could not be parsed; it may be a file that
    /// covers something.
    #[error("{count} unparsable names at {level}")]
    UnrecognizedNames {
        /// The level.
        level: Level,
        /// How many.
        count: usize,
    },
    /// A level-9 file that does not start at transaction 1.
    #[error("{key} is a snapshot that does not start at transaction 1")]
    MalformedSnapshot {
        /// The file.
        key: FileKey,
    },
    /// The listing misses a file this process knows it wrote: stale or partial.
    #[error("listing ends at {listed:?} but {published} was published")]
    ListingBehind {
        /// The newest transaction listed.
        listed: Option<Txid>,
        /// The newest transaction this process committed.
        published: Txid,
    },
    /// A transaction after the newest snapshot that no file covers.
    #[error("no file covers the transactions after {after}, up to {next:?}")]
    Hole {
        /// The last covered transaction before the hole.
        after: Txid,
        /// The first covered transaction after it; `None` when the tail is missing.
        next: Option<Txid>,
    },
    /// The newest state cannot be planned.
    #[error("the newest state does not plan: {outcome:?}")]
    LatestUnplannable {
        /// Why; never a plan.
        outcome: PlanOutcome,
    },
    /// A compaction output the store rejected and that could not be deleted:
    /// until it is gone the listing holds a file that may not decode.
    #[error("{key} was rejected by the store and is still listed")]
    OutputDistrusted {
        /// The output.
        key: FileKey,
    },
    /// A snapshot or level-0 file with no usable created-at time.
    #[error("{key} has no creation time")]
    NoCreatedAt {
        /// The file.
        key: FileKey,
    },
    /// Snapshots whose created-at times run backwards, so age means nothing. A copied
    /// replica whose stored times were reset lands here: the stored times no
    /// longer follow the headers.
    #[error(
        "{later} is recorded as created before {earlier}: the stored times no longer follow the headers"
    )]
    SnapshotCreatedAtBackwards {
        /// The snapshot with the lower transactions.
        earlier: FileKey,
        /// The snapshot with the higher transactions and the older created-at time.
        later: FileKey,
    },
    /// The restore point pinned while a task is degraded does not plan, on
    /// the listing or without the planned delete.
    #[error("the pinned restore point {restore_point} does not plan: {outcome:?}")]
    RestorePointUnplannable {
        /// The pinned transaction.
        restore_point: Txid,
        /// What the planner said; never a plan that reaches the kept restore point.
        outcome: PlanOutcome,
    },
    /// The planned delete would have broken the newest restore. A bug in the
    /// rules, caught before any key was named.
    #[error("the planned delete would break the newest restore: {outcome:?}")]
    SelfCheck {
        /// What the planner said without the keys; never a plan.
        outcome: PlanOutcome,
    },
}

/// What to do now.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Due {
    /// Run this job, list again, ask again.
    Run(Job),
    /// Nothing is ready.
    Wait {
        /// The earliest instant something becomes due; `None` when nothing
        /// does without a new write.
        until: Option<Timestamp>,
        /// Why deletions are refused right now, if they are.
        held: Option<RetentionHold>,
    },
}

/// Go's `Time.Truncate` on milliseconds: the start of the interval-sized
/// window holding `now`, counted from Go's zero time (0001-01-01 UTC), not the
/// Unix epoch (`compaction_level.go:32-40`). The two agree for every interval
/// dividing a day. Rounds toward the past for every input and saturates at the
/// smallest instant.
#[must_use]
pub(crate) fn go_truncate(now: Timestamp, interval: Interval) -> Timestamp {
    let now = i128::from(now.unix_millis());
    let since_zero = now.saturating_sub(GO_ZERO_UNIX_MILLIS);
    // The interval is at least 1 by construction.
    let into_window = since_zero.rem_euclid(i128::from(interval.millis()));
    let start = now.saturating_sub(into_window);
    Timestamp::from_unix_millis(i64::try_from(start).unwrap_or(i64::MIN))
}

fn next_window(now: Timestamp, interval: Interval) -> (Timestamp, Timestamp) {
    let start = go_truncate(now, interval);
    let step = i64::try_from(interval.millis()).unwrap_or(i64::MAX);
    let next = Timestamp::from_unix_millis(start.unix_millis().saturating_add(step));
    (start, next)
}

/// When the window of a level that compacts every `interval` next opens, if `output` (a file
/// this engine just wrote there) closed the current one: it was created inside it
/// ([`created_after`]), or the compaction that wrote it took every source file the level had
/// (`state`, which records the job first). The planner then waits for the next window, so a
/// short pass needs no listing to learn it. `None` when the window stays open, as after a job
/// of [`MAX_INPUTS`] files that may have left a backlog.
fn window_closed_by(
    output: &FileInfo,
    state: &MaintainState,
    now: Timestamp,
    interval: Interval,
) -> Option<Timestamp> {
    let (start, next) = next_window(now, interval);
    let created = output
        .created_at()
        .is_some_and(|created| created.at() > start);
    (created || state.drained_since(output.key.level(), start)).then_some(next)
}

/// When maintenance next lists the replica after an upload at `now`: the
/// earliest of the next window of every compaction level and of the snapshot,
/// and, while retention deletes level 0, `now` plus the level-0 retention
/// check interval. Always after `now`.
///
/// An upload gives a level something to compact, but no level compacts twice
/// inside one window, so listing before the next window opens can only find
/// level-0 files to delete; Go looks for those on its check interval
/// (`store.go:658-680`) and for compactions on each level's window
/// (`store.go:591-656`). Listing at once after every upload instead lists level 0
/// and a tail of every level once a second for a database that writes once a second.
#[must_use]
pub(crate) fn listing_after_upload(now: Timestamp, config: &Maintenance) -> Timestamp {
    let check = match (config.retention(), config.l0_retention()) {
        (RetentionMode::Enforce, L0Retention::After(_)) => {
            let step = i64::try_from(config.l0_check_interval().millis()).unwrap_or(i64::MAX);
            Some(Timestamp::from_unix_millis(
                now.unix_millis().saturating_add(step),
            ))
        }
        (RetentionMode::Enforce, L0Retention::Keep)
        | (RetentionMode::Off, L0Retention::Keep | L0Retention::After(_)) => None,
    };
    let levels = Level::ALL
        .iter()
        .filter_map(|level| config.interval(*level));
    levels
        .chain([config.snapshot_interval()])
        .map(|interval| next_window(now, interval).1)
        .chain(check)
        .min()
        .unwrap_or(now)
}

/// What one level, or the snapshot, wants.
#[derive(Clone, PartialEq, Eq, Debug)]
enum Step {
    Run(Job),
    Wait(Timestamp),
    Idle,
    /// The level's window is open and its sources do not follow its newest file. Only a
    /// [`View::Tail`] says this: it cannot tell a lost range from a hole a lower level can
    /// still fill, so the pass decides on a whole listing instead.
    Whole,
}

/// How much of the replica a level is planned from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum View {
    /// Every file of every level.
    Whole,
    /// What a short pass listed (`short`): the files below its tails are not in it.
    Tail,
}

/// The next job, or when to ask again, or the one created-at time needed first. See the
/// module docs for the rules.
///
/// A created-at time the listing does not carry is asked for through [`Resolve::Need`];
/// the caller resolves it and calls again from the start, so everything here is
/// restartable. Writes to the state only to forget distrusted keys the listing
/// no longer holds, which is idempotent.
#[must_use]
pub fn due(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &mut MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Resolve<Due> {
    match due_full(inventory, now, config, published, state, resolved) {
        Resolve::Done(decided) => Resolve::Done(decided.due),
        Resolve::Need(file) => Resolve::Need(file),
    }
}

/// [`due`] with what a whole listing also shows: whether the retention gate was clear and when
/// snapshot retention next has something to delete. The engine remembers both to know how long
/// short listings may stand in for whole ones.
pub(crate) fn due_full(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &mut MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Resolve<Decided> {
    decide(inventory, now, config, published, state, resolved).into()
}

/// A decision on a whole listing, with what the short listings that follow it rely on.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct Decided {
    /// What to do.
    pub(crate) due: Due,
    /// Whether the retention gate passes on this listing.
    pub(crate) gate: Gate,
    /// The earliest instant retention would delete more without a new write (a retained
    /// snapshot aging out), from the retention rules alone.
    pub(crate) retention_wake: Option<Timestamp>,
}

impl Decided {
    const fn job(job: Job, gate: Gate) -> Self {
        Self {
            due: Due::Run(job),
            gate,
            retention_wake: None,
        }
    }
}

fn decide(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &mut MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Result<Decided, Need> {
    state.forget_unlisted(|key| inventory.level(key.level()).iter().any(|f| f.key == *key));
    // What the short listings that follow rely on: asked of every whole listing, so a job
    // that comes before retention does not leave it unknown.
    let gate = if config.retention() == RetentionMode::Off
        || retain::gate_is_clear(inventory, published, state)
    {
        Gate::Clear
    } else {
        Gate::Held
    };
    let mut until: Option<Timestamp> = None;
    // With no snapshot and no level 1 file yet, the first snapshot goes before any level, so
    // the levels start above it (D224) and the database is not carried through levels 1 to 3.
    let first = (snapshot_end(inventory).is_none() && inventory.level(Level::ONE).is_empty())
        .then(|| snapshot_step(inventory, now, config, published, state, resolved))
        .transpose()?;
    let first_planned = first.is_some();
    if let Some(job) = first.and_then(|step| absorb(step, &mut until)) {
        return Ok(Decided::job(job, gate));
    }
    let levels = Level::COMPACTION
        .iter()
        .take(usize::from(config.top().get()));
    // A hole is closed before any other job, at whatever level it is: the next passes see
    // only tails, where a hole that is not right above a level's newest file does not show.
    for level in levels.clone() {
        let fill = plan_fill(inventory, now, *level, state);
        if let Some(job) = fill.and_then(|step| absorb(step, &mut until)) {
            return Ok(Decided::job(job, gate));
        }
    }
    for level in levels {
        let step = plan_level(inventory, now, config, *level, state, resolved, View::Whole)?;
        if let Some(job) = absorb(step, &mut until) {
            return Ok(Decided::job(job, gate));
        }
    }
    if !first_planned {
        let step = snapshot_step(inventory, now, config, published, state, resolved)?;
        if let Some(job) = absorb(step, &mut until) {
            return Ok(Decided::job(job, gate));
        }
    }
    let retained = match config.retention() {
        RetentionMode::Off => {
            return Ok(Decided {
                due: Due::Wait { until, held: None },
                gate: Gate::Clear,
                retention_wake: None,
            });
        }
        RetentionMode::Enforce => retention(inventory, now, config, published, state, resolved)?,
    };
    Ok(match retained {
        Retention::Delete(job) => Decided {
            due: Due::Run(Job::Delete(job)),
            gate: Gate::Clear,
            retention_wake: None,
        },
        Retention::Wait { until: wake } => Decided {
            due: Due::Wait {
                until: soonest(until, wake),
                held: None,
            },
            gate: Gate::Clear,
            retention_wake: wake,
        },
        Retention::Held(hold) => Decided {
            due: Due::Wait {
                until,
                held: Some(hold),
            },
            gate: Gate::Held,
            retention_wake: None,
        },
    })
}

/// The last transaction of the newest snapshot a restore can start from.
pub(crate) fn snapshot_end(inventory: &Inventory) -> Option<Txid> {
    inventory
        .level(Level::SNAPSHOT)
        .iter()
        .rev()
        .find(|info| is_snapshot_start(info))
        .map(|info| info.key.range().max())
}

fn snapshot_step(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Result<Step, Need> {
    match (
        state.backing_off_until(Level::SNAPSHOT, now),
        state.distrusted_at(Level::SNAPSHOT),
    ) {
        (Some(retry), _) => Ok(Step::Wait(retry)),
        // A rejected snapshot goes before the next one is written.
        (None, Some(bad)) => Ok(delete_first(bad)),
        (None, None) => plan_snapshot(inventory, now, config, published, state, resolved),
    }
}

/// The job a step wants, or folds its wake time into `until`.
fn absorb(step: Step, until: &mut Option<Timestamp>) -> Option<Job> {
    match step {
        Step::Run(job) => Some(job),
        Step::Wait(at) => {
            *until = Some(until.map_or(at, |soonest| soonest.min(at)));
            None
        }
        // A whole view never asks for itself, and a short pass takes the step before this.
        Step::Idle | Step::Whole => None,
    }
}

fn soonest(a: Option<Timestamp>, b: Option<Timestamp>) -> Option<Timestamp> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn plan_level(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    dst: Level,
    state: &MaintainState,
    resolved: &ResolvedCreatedAt,
    view: View,
) -> Result<Step, Need> {
    let (Some(src_level), Some(interval)) = (
        Level::new(dst.get().saturating_sub(1)),
        config.interval(dst),
    ) else {
        return Ok(Step::Idle);
    };
    if let Some(retry) = state.backing_off_until(dst, now) {
        return Ok(Step::Wait(retry));
    }
    // A rejected output is never an input: its own level deletes it first.
    if state.distrusted_at(src_level).is_some() {
        return Ok(Step::Idle);
    }
    if let Some(bad) = state.distrusted_at(dst) {
        return Ok(delete_first(bad));
    }
    let dst_files = inventory.level(dst);
    let dst_last = dst_files.last();
    // An empty level starts above the newest snapshot: what the snapshot holds is not carried
    // into it (D224). Each level stays contiguous from its first file.
    let dst_max = dst_last
        .map(|info| info.key.range().max())
        .or_else(|| snapshot_end(inventory));
    let mut above = inventory
        .level(src_level)
        .iter()
        .filter(|info| dst_max.is_none_or(|max| info.key.range().min() > max))
        .peekable();
    let Some(first) = above.peek().copied() else {
        return Ok(Step::Idle);
    };
    // A hole a fill can close is never planned past: the fill, or the wait for its level.
    if view == View::Whole
        && let Some(step) = plan_fill(inventory, now, dst, state)
    {
        return Ok(step);
    }
    let (start, next) = next_window(now, interval);
    // This engine's own compaction closed the window, whatever time its output carries.
    if state.drained_since(dst, start) {
        return Ok(Step::Wait(next));
    }
    if let Some(info) = dst_last
        && created_after(resolved, info, start)?
    {
        return Ok(Step::Wait(next));
    }
    // The rule in "Holes": a tail that shows otherwise is not planned from.
    // An empty level may start anywhere, so the snapshot's end is not its newest file.
    let follows =
        dst_last.is_none_or(|last| last.key.range().max().next() == Some(first.key.range().min()));
    if !follows && view == View::Tail {
        // One whole listing for each attempt: while a level a fill would write waits out a
        // failure, another listing would find the same wait.
        let retry = Level::ALL
            .iter()
            .filter(|level| **level <= src_level)
            .filter_map(|level| state.backing_off_until(*level, now))
            .min();
        return Ok(retry.map_or(Step::Whole, Step::Wait));
    }
    let run = contiguous_run(above);
    Ok(
        match CompactionInputs::new(run)
            .ok()
            .and_then(|inputs| CompactJob::new(inputs, dst).ok())
        {
            Some(job) => Step::Run(Job::Compact(job)),
            // Unreachable for a run built above; a property test pins it.
            None => Step::Idle,
        },
    )
}

/// The step that closes the first hole in `dst`'s sources above its newest file, whatever
/// `dst`'s window: Go's compaction refuses to read across one, at every tick, for as long as
/// it is there (see "Holes"). `None` when there is no hole, or none a lower level can close.
fn plan_fill(
    inventory: &Inventory,
    now: Timestamp,
    dst: Level,
    state: &MaintainState,
) -> Option<Step> {
    let src_level = Level::new(dst.get().checked_sub(1)?)?;
    let dst_max = inventory
        .level(dst)
        .last()
        .map(|info| info.key.range().max());
    // Every source counts, not only those that start above the destination's newest: one that
    // starts at or below it and ends above holds the transactions between, and a fill would
    // be written under it.
    let hole = first_hole(dst_max, inventory.level(src_level).iter())?;
    // A rejected output is never an input, and its level gains nothing before its delete.
    // A fill may read or write any level up to the hole's, so the hole waits for the delete.
    let rejected = |level: &Level| *level <= src_level && state.distrusted_at(*level).is_some();
    if Level::ALL.iter().any(rejected) {
        return Some(Step::Idle);
    }
    let job = fill(inventory, src_level, hole)?;
    // The fill may start at a lower level than the hole's: it waits out the level it writes.
    Some(match state.backing_off_until(job.level(), now) {
        Some(retry) => Step::Wait(retry),
        None => Step::Run(Job::Compact(job)),
    })
}

/// The first transactions above `after` (the destination's newest) that `files` (the source
/// level, ascending) do not hold: before the first file or between two neighbours. A
/// destination with no file has no hole before the first source. Files that overlap leave none.
fn first_hole<'a>(
    after: Option<Txid>,
    files: impl Iterator<Item = &'a FileInfo>,
) -> Option<TxidRange> {
    let mut held = after;
    for info in files {
        let range = info.key.range();
        if let Some(next) = held.and_then(Txid::next)
            && range.min() > next
        {
            return TxidRange::new(next, range.min().prev()?);
        }
        held = held.max(Some(range.max()));
    }
    None
}

/// The compaction that closes `hole` at `level`, or its first part, from the files the level
/// below still holds: the contiguous run that starts at the hole's first transaction and ends
/// inside it. When the level below lacks that transaction too, its own hole is closed first
/// (from the level below it, and so on down), and a later pass closes this one from the
/// result. `None` when no level holds a file that starts there (the range is lost, or files
/// that do not line up hold it).
fn fill(inventory: &Inventory, level: Level, hole: TxidRange) -> Option<CompactJob> {
    let (mut level, mut hole) = (level, hole);
    loop {
        let below = Level::new(level.get().checked_sub(1)?)?;
        let mut from = inventory
            .level(below)
            .iter()
            .skip_while(|info| info.key.range().max() < hole.min())
            .peekable();
        let start = from.peek().map(|info| info.key.range().min());
        match start.map(|start| start.cmp(&hole.min())) {
            Some(Ordering::Equal) => {
                let inside = from.take_while(|info| info.key.range().max() <= hole.max());
                let inputs = CompactionInputs::new(contiguous_run(inside)).ok()?;
                return CompactJob::new(inputs, level).ok();
            }
            // The level below holds the hole's first transaction in a file that starts
            // before it.
            Some(Ordering::Less) => return None,
            // The level below lacks it too: its own hole, up to its next file, goes first.
            Some(Ordering::Greater) | None => {}
        }
        let end = start
            .and_then(Txid::prev)
            .map_or(hole.max(), |before| before.min(hole.max()));
        hole = TxidRange::new(hole.min(), end)?;
        level = below;
    }
}

fn delete_first(bad: FileKey) -> Step {
    DeleteJob::new(vec![bad]).map_or(Step::Idle, |job| Step::Run(Job::Delete(job)))
}

fn contiguous_run<'a>(files: impl Iterator<Item = &'a FileInfo>) -> Vec<FileInfo> {
    let mut run: Vec<FileInfo> = Vec::new();
    for info in files {
        // A file that starts where the one before it starts and ends past it is a bridge over
        // the single-id file a put in doubt left, and holds every page that file does
        // (`docs/decisions/D425.md`, D426). It takes that file's place, so no run ends at a
        // burned id.
        if let Some(prev) = run.last_mut()
            && prev.key.range().min() == info.key.range().min()
            && prev.key.range().max() < info.key.range().max()
        {
            *prev = *info;
            continue;
        }
        if run.len() == MAX_INPUTS {
            break;
        }
        if let Some(prev) = run.last()
            && prev.key.range().max().next() != Some(info.key.range().min())
        {
            break;
        }
        run.push(*info);
    }
    run
}

fn plan_snapshot(
    inventory: &Inventory,
    now: Timestamp,
    config: &Maintenance,
    published: Option<Txid>,
    state: &MaintainState,
    resolved: &ResolvedCreatedAt,
) -> Result<Step, Need> {
    let Some(pos) = inventory.newest().max(published) else {
        return Ok(Step::Idle);
    };
    let Some(snap) = inventory
        .level(Level::SNAPSHOT)
        .iter()
        .rev()
        .find(|info| is_snapshot_start(info))
    else {
        let from = (!state.seed_refused())
            .then(|| level_zero_from_one(inventory))
            .flatten();
        let through = from.as_ref().map_or(pos, |inputs| inputs.range().max());
        return Ok(Step::Run(Job::Snapshot(SnapshotJob {
            after: None,
            through,
            from,
        })));
    };
    let after = snap.key.range().max();
    if pos <= after {
        return Ok(Step::Idle);
    }
    let (start, next) = next_window(now, config.snapshot_interval());
    if created_after(resolved, snap, start)? {
        return Ok(Step::Wait(next));
    }
    Ok(Step::Run(Job::Snapshot(SnapshotJob {
        after: Some(after),
        through: pos,
        from: None,
    })))
}

/// The level-0 files from transaction 1 to the replica's newest transaction, as one
/// compaction's inputs, when level 0 holds them all (at most [`MAX_INPUTS`], with no hole): the
/// chain's first file holds every page of the database, so they are the database at that
/// transaction, and a snapshot built from them reads no database page. A replica whose level 0
/// does not reach its newest transaction gets the snapshot of the database as before.
fn level_zero_from_one(inventory: &Inventory) -> Option<CompactionInputs> {
    let run = contiguous_run(inventory.level(Level::ZERO).iter());
    run.first().filter(|first| is_snapshot_start(first))?;
    let inputs = CompactionInputs::new(run).ok()?;
    (Some(inputs.range().max()) >= inventory.newest()).then_some(inputs)
}

/// Whether the file was recorded as created after `start`, or the request for its created-at time.
fn created_after(
    resolved: &ResolvedCreatedAt,
    info: &FileInfo,
    start: Timestamp,
) -> Result<bool, Need> {
    resolved
        .exact(info)
        .map(|created_at| created_at.at() > start)
        .ok_or_else(|| Need::one(*info))
}

/// Why a job did not finish.
#[derive(Debug, Error)]
pub enum MaintainError {
    /// The compaction failed. After a failed destination the output may be
    /// visible; the next [`due`] on a fresh listing settles it.
    #[error("compaction: {0}")]
    Compact(#[source] CompactError),
    /// The store rejected the output (size or checksum mismatch) and deleting
    /// it failed too: it may be listed and undecodable. [`MaintainState`]
    /// remembers the key.
    #[error("compaction output {key} is corrupt and could not be removed: {source}")]
    OutputDistrusted {
        /// The output key.
        key: FileKey,
        /// The commit error.
        #[source]
        source: CompactError,
    },
    /// The delete call failed.
    #[error("delete: {0}")]
    Delete(#[source] StoreError),
}

/// How a job ended.
#[derive(Debug)]
pub enum Outcome {
    /// The output is published.
    Compacted {
        /// The published file.
        info: FileInfo,
        /// Bytes read from the source.
        bytes_read: u64,
    },
    /// The keys are gone (or already were).
    Deleted {
        /// How many keys the call named.
        count: usize,
    },
    /// An input is gone from the replica, or the output's key is taken by an
    /// object the listing did not show: list again and plan again.
    Replan {
        /// The missing input, or the taken output key.
        key: FileKey,
    },
    /// The job failed; nothing was retried here.
    Failed(MaintainError),
}

/// Runs one merge of `inputs` into `level` to its end in one patient slice (tests only; the
/// engine slices a [`Merging`] across ticks).
#[cfg(test)]
pub(crate) async fn run_compaction<L: Role, R: Role>(
    inputs: &CompactionInputs,
    level: Level,
    local: &L,
    replica: &R,
    sent: &Sent,
    mode: WriteMode,
) -> Outcome {
    let mut merging = match Merging::begin(inputs, level, (local, replica), sent, mode).await {
        Ok(merging) => merging,
        Err(outcome) => return outcome,
    };
    // A patient slice with no limit on its bytes ends the merge, unless it found a staged copy
    // gone or unreadable and began again from the replica's copies, which happens once at most.
    for _ in 0..2 {
        merging = match merging.slice((local, replica), u64::MAX, true, mode).await {
            Ok(merging) => merging,
            Err(outcome) => return outcome,
        };
    }
    merging.abort().await;
    Outcome::Failed(MaintainError::Compact(CompactError::Bug(
        crate::BugSite::Encode.hit(),
    )))
}

/// A merge of `inputs` into `level` part-way: a compaction, or the first snapshot (D205), and
/// what its end is judged by. The engine runs it a slice a tick, syncing and uploading between
/// (`docs/decisions/D259.md`).
///
/// A merge of level-0 files reads `local` when every input's local copy is the replica's object
/// ([`local_is_replica`], which asks the replica nothing about a file `sent` holds a token
/// for), and the replica otherwise or once when an input is missing or does not
/// decode locally (the local copy may be gone after a restart, or rotten); every other level
/// reads the replica. The output always goes to the replica. Inputs are never
/// deleted.
///
/// An output key that already holds an object (an earlier run's output a listing did not
/// show, Go's output for the same range) is never written over, and the job is planned
/// again from a fresh listing. The bucket says so: the output is a create-only write
/// ([`WriteMode::New`]), so a taken key refuses the commit and costs no request to
/// find out (`docs/decisions/D239.md`). Go writes over whatever the key holds. On a store
/// that said it cannot make create-only writes ([`WriteMode::Replace`]) the output replaces.
///
/// When the store acknowledged the output with a size or a number of parts other than the one
/// sent, the output key is deleted before returning: a listing would otherwise show it as coverage, see
/// [`leaves_bad_output`]. A checksum refusal deletes nothing (`docs/decisions/D280.md`):
/// the key may hold an earlier attempt's output, and the read-back the actor then owes
/// removes one that does not verify. The key is not read first on any store: Go
/// writes its compaction output with no read either (`compactor.go:104`,
/// `Compactor::Compact`), and the job was planned from a listing that shows every
/// file this engine wrote (a store whose listings lag is unsupported,
/// `docs/decisions/D173.md`, `docs/decisions/D246.md`).
#[derive(Debug)]
pub(crate) struct Merging {
    job: Compacting,
    /// Bytes the check of the staged copies may have read of either store, which the first
    /// slice, in the same tick, does not read again.
    checked: u64,
    /// It reads the staged copies of level 0, which are the replica's objects.
    staged: bool,
    inputs: CompactionInputs,
    level: Level,
}

impl Merging {
    /// Holds the inputs; the first slices open them and begin the output.
    ///
    /// # Errors
    /// How the merge ended when it could not begin.
    pub(crate) async fn begin<L: Role, R: Role>(
        inputs: &CompactionInputs,
        level: Level,
        (local, replica): (&L, &R),
        sent: &Sent,
        mode: WriteMode,
    ) -> Result<Self, Outcome> {
        let output = FileKey::new(level, inputs.range());
        let zero = inputs
            .files()
            .iter()
            .all(|info| info.key.level() == Level::ZERO);
        let files = u64::try_from(inputs.files().len()).unwrap_or(u64::MAX);
        let checked = files.saturating_mul(TAIL.get());
        let staged = zero
            && match local_is_replica(local, replica, inputs, sent).await {
                Ok(staged) => staged,
                Err(err) => return Err(judge(Err(err), output, replica).await),
            };
        match open(staged, inputs, level, (local, replica), mode).await {
            Ok((job, staged)) => Ok(Self {
                job,
                checked: if zero { checked } else { 0 },
                staged,
                inputs: inputs.clone(),
                level,
            }),
            Err(err) => Err(judge(Err(err), output, replica).await),
        }
    }

    /// The next slice ([`Compacting::slice`]): the merge to go on with, or how it ended. Staged
    /// inputs that turn out missing or unreadable start it again from the replica's copies, from
    /// its first page. An output not begun yet is written under `mode`, the engine's guard
    /// now: a store can say it cannot make create-only writes after the merge was planned
    /// ([`Compacting::unbegun_writes_as`]).
    ///
    /// # Errors
    /// How the merge ended.
    pub(crate) async fn slice<L: Role, R: Role>(
        mut self,
        (local, replica): (&L, &R),
        budget: u64,
        patient: bool,
        mode: WriteMode,
    ) -> Result<Self, Outcome> {
        let output = FileKey::new(self.level, self.inputs.range());
        self.job.unbegun_writes_as(mode);
        if mode == WriteMode::Replace && self.job.begun_as() == Some(WriteMode::New) {
            // The store said it cannot make create-only writes after this output began as one,
            // so it would refuse the output once every byte of it was sent. Once its parts are
            // answered it begins again under the replace mode (`docs/decisions/D479.md`); until
            // then it encodes nothing more and waits for them (asking may start the one part
            // already waiting, on S3). A part that failed ends the merge as
            // a slice would have. The cost is one abort and the inputs opened again (one
            // read each), which the refused output would have cost too, as a later run of the
            // same merge; the saving is the rest of the output, its parts and the commit the
            // store would refuse.
            match self.job.parts().await {
                Ok(Parts::Busy) => {
                    self.job.handoff.waits = true;
                    return Ok(self);
                }
                Err(err) => {
                    self.job.abort().await;
                    return Err(judge(Err(err), output, replica).await);
                }
                Ok(Parts::Settled) => {
                    let reopened = open(
                        self.staged,
                        &self.inputs,
                        self.level,
                        (local, replica),
                        mode,
                    );
                    let refused = match reopened.await {
                        Ok((job, staged)) => {
                            self.staged = staged;
                            let refused = std::mem::replace(&mut self.job, job);
                            self.job.handoff.sent = refused.handoff.sent;
                            refused
                        }
                        Err(err) => {
                            self.job.abort().await;
                            return Err(judge(Err(err), output, replica).await);
                        }
                    };
                    refused.abort().await;
                }
            }
        }
        let budget = budget.saturating_sub(std::mem::take(&mut self.checked));
        let sliced = if self.staged {
            self.job.slice(local, replica, budget, patient).await
        } else {
            self.job.slice(replica, replica, budget, patient).await
        };
        let ended = match sliced {
            Ok(None) => return Ok(self),
            Ok(Some(trailer)) => self.job.commit(trailer).await,
            Err(err) => {
                let handed = self.job.handoff.sent;
                self.job.abort().await;
                let again = self.staged
                    && matches!(
                        err,
                        CompactError::InputVanished { .. } | CompactError::Input { .. }
                    );
                if again {
                    let reopened = open(false, &self.inputs, self.level, (local, replica), mode);
                    match reopened.await {
                        Ok((mut job, staged)) => {
                            job.handoff.sent = handed;
                            return Ok(Self {
                                job,
                                staged,
                                ..self
                            });
                        }
                        Err(err) => Err(err),
                    }
                } else {
                    Err(err)
                }
            }
        };
        Err(judge(ended, output, replica).await)
    }

    /// Bytes handed to the replica so far, and whether the last slice stopped for the
    /// upload's parts.
    pub(crate) const fn handoff(&self) -> Handoff {
        self.job.handoff
    }

    /// Whether it reads staged copies, which the staging prune must leave alone until it ends.
    pub(crate) const fn reads_staging(&self) -> bool {
        self.staged
    }

    /// Ends the merge, its upload aborted.
    pub(crate) async fn abort(self) {
        self.job.abort().await;
    }
}

/// Begins the merge from the staged copies when `staged`, else from the replica's (see
/// [`Merging`]). Says which it reads.
async fn open<L: Role, R: Role>(
    staged: bool,
    inputs: &CompactionInputs,
    level: Level,
    (local, replica): (&L, &R),
    mode: WriteMode,
) -> Result<(Compacting, bool), CompactError> {
    if staged {
        // The source is staging here, so a failed read is staging's error
        // (`CompactError::Local`), by its role.
        match Compacting::begin(local, inputs, level, mode).await {
            Err(CompactError::InputVanished { .. } | CompactError::Input { .. }) => {}
            begun => return begun.map(|job| (job, true)),
        }
    }
    let begun = Compacting::begin(replica, inputs, level, mode).await;
    begun.map(|job| (job, false))
}

async fn judge<R: Role>(
    result: Result<Compacted, CompactError>,
    output: FileKey,
    replica: &R,
) -> Outcome {
    match result {
        Ok(done) => Outcome::Compacted {
            info: done.info(),
            bytes_read: done.bytes_read(),
        },
        Err(CompactError::InputVanished { key }) => Outcome::Replan { key },
        // The key is taken, and what it holds stands: the answer a read of the key gives.
        Err(CompactError::Dest(StoreError::AlreadyExists { .. })) => {
            Outcome::Replan { key: output }
        }
        Err(CompactError::Dest(err)) if leaves_bad_output(&err) => {
            remove_rejected(replica, output, err).await
        }
        Err(
            err @ (CompactError::Source(_)
            | CompactError::Local(_)
            | CompactError::Dest(_)
            | CompactError::InputReplaced { .. }
            | CompactError::Input { .. }
            | CompactError::Encode(_)
            | CompactError::SnapshotLevel { .. }
            | CompactError::Inputs(_)
            | CompactError::Bug(_)),
        ) => Outcome::Failed(MaintainError::Compact(err)),
    }
}

/// Bytes read from the end of each copy: the trailer, and one more to see
/// that the local copy ends where the replica's does.
const TAIL: ReadLen = ReadLen::or_chunk(17);
const _: () = assert!(matches!(TRAILER_LEN.checked_add(1), Some(17)));

/// Whether every input's local copy is the replica's object under the same
/// key: the same trailer (which holds the checksum of the whole file) at the
/// listed size, and nothing after it. A staged file can verify and still
/// differ (a staging backup put back, a file staged again after the replica
/// took the first): building level 1 from it would leave the replica with two
/// contents for one transaction, since restores read level 0 from the
/// replica. One read of 17 bytes per input from staging; a local copy that
/// is gone or differs answers false.
///
/// What the replica holds under a key is not read back when this process put it there
/// itself: `sent` holds the token the put was checked against, on the read that produced
/// the bytes, and the store acknowledged the put (`docs/decisions/D236.md`). A file with no
/// token (a process before this one staged and sent it, or the put's answer was lost) costs
/// one read of 17 bytes from the replica, where an object that is gone is
/// [`CompactError::InputVanished`]. A listed length other than the one a token holds is
/// another writer's object put over this process's own: [`CompactError::InputReplaced`].
///
/// That replica read is the one request here Go does not make. Go merges any
/// local level-0 file that opens (`compactor.go:139-147`, `LocalFileOpener`),
/// with no check that it is the object the replica holds, so a stale staged copy
/// becomes the level-1 file restores read while the replica's level 0 says
/// otherwise. One 17-byte read per input is what tells the two apart.
async fn local_is_replica<L: Role, R: Role>(
    local: &L,
    replica: &R,
    inputs: &CompactionInputs,
    sent: &Sent,
) -> Result<bool, CompactError> {
    let trailer = u64::try_from(TRAILER_LEN).unwrap_or(u64::MAX);
    for info in inputs.files() {
        // The listed size is the replica's: an object of another length than this process
        // put is another writer's, and neither copy goes into the output.
        if let Some(put) = sent.get(&info.key).map(|token| token.len())
            && put != info.size
        {
            return Err(CompactError::InputReplaced {
                key: info.key,
                put,
                listed: info.size,
            });
        }
        let Some(at) = info.size.checked_sub(trailer) else {
            return Ok(false);
        };
        let ours = match local.read(&info.key, at, TAIL).await {
            Ok(bytes) => bytes,
            Err(StoreError::NotFound { .. }) => return Ok(false),
            Err(err) => return Err(L::compact_input(err)),
        };
        if ours.len() != TRAILER_LEN {
            return Ok(false);
        }
        if let Some(token) = sent.get(&info.key) {
            // A staged copy that changed is read from the replica.
            if token.ends_as(info.size, &ours) {
                continue;
            }
            return Ok(false);
        }
        let theirs = match replica.read(&info.key, at, TAIL).await {
            Ok(bytes) => bytes,
            Err(StoreError::NotFound { .. }) => {
                return Err(CompactError::InputVanished { key: info.key });
            }
            Err(err) => return Err(R::compact_input(err)),
        };
        if ours != theirs {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether a failed destination commit left an object of this attempt under the output key
/// that a listing would show and that may not decode: the store took the commit and said it
/// holds another size, or another number of parts.
///
/// A checksum refusal is not such proof. S3 checks a body against its signed hash before it
/// looks at the key (`docs/decisions/D280.md`), so the key may hold an earlier attempt's
/// output whose answer was lost, and a delete then would take the only copy retention left.
const fn leaves_bad_output(err: &StoreError) -> bool {
    match err {
        StoreError::Corrupt { cause, .. } => match cause {
            CorruptCause::CommitSizeMismatch { removed, .. } => !*removed,
            // Go leaves such an output listed, as cover a restore may not be able to read. Its
            // delete is the one request more than Go's (`docs/decisions/D377.md`).
            CorruptCause::PartCountMismatch { .. } => true,
            CorruptCause::ChecksumMismatch { .. }
            | CorruptCause::NotARegularFile
            | CorruptCause::TimestampOutOfRange
            | CorruptCause::BadCreatedAt => false,
        },
        StoreError::Transient { .. }
        | StoreError::Throttled { .. }
        | StoreError::Denied { .. }
        | StoreError::NotFound { .. }
        | StoreError::AlreadyExists { .. }
        | StoreError::ScratchExhausted { .. }
        | StoreError::CreateOnlyUnsupported { .. }
        | StoreError::ObjectTooLarge { .. }
        | StoreError::RootRefused { .. }
        | StoreError::Refused { .. } => false,
    }
}

async fn remove_rejected<R: ObjectStore>(replica: &R, key: FileKey, err: StoreError) -> Outcome {
    match crate::publish::remove_one(replica, key, crate::publish::Why::RejectedOutput).await {
        Ok(()) => Outcome::Failed(MaintainError::Compact(CompactError::Dest(err))),
        Err(_unremoved) => Outcome::Failed(MaintainError::OutputDistrusted {
            key,
            source: CompactError::Dest(err),
        }),
    }
}

/// Runs one delete call. A key already gone is not an error.
pub async fn run_delete<R: ObjectStore>(job: &DeleteJob, replica: &R) -> Outcome {
    let removal = crate::publish::Removal::new(job.keys(), crate::publish::Why::Retention);
    match crate::publish::remove(replica, &removal).await {
        Ok(()) => Outcome::Deleted {
            count: job.keys().len(),
        },
        Err(err) => Outcome::Failed(MaintainError::Delete(err)),
    }
}
