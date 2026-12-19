//! The judge: what the replica must be able to restore, against what the
//! database really was.
//!
//! Ground truth comes from two places, never from the code under test: the
//! [`RecorderLog`](crate::store::RecorderLog), which records every file the store really
//! took with its WAL origin, and the [`Model`], which holds every commit's page
//! image. A file's WAL origin names the commit that ended it, so the oracle maps
//! a transaction id to a commit without reading a single page of a file.
//!
//! What is checked, over the unfaulted store handle:
//!
//! - every transaction from 1 to the newest gets the answer the planner's
//!   contract gives for the listing ([`crate::contract`], derived from the
//!   contract's text, not the planner's code): a plan restores to the image of
//!   the commit it covers, and a refusal is accepted only where no chain of
//!   kept files reaches the transaction exactly. From the oldest snapshot on,
//!   only a refusal inside a kept compacted file is history the replica may
//!   lack;
//! - `Latest` restores to the image of its commit, and is not older than the
//!   newest transaction the engine acknowledged, except across a rewind;
//! - with the staging recorder, every created-at time the replica took is a
//!   stamp the simulator's clock allows, and `AsOf` restores at instants
//!   around each created-at time get the contract's answer and are never
//!   newer than the instant (`as_of`);
//! - with retention windows, no delete removed a file younger than its
//!   window, or a file at a level 1 to 8 that a promised restore may read
//!   (`retention`);
//! - after every tick, each level-0 file the replica took is bytes an engine
//!   staged (`witness`);
//! - after every tick, no second read of a staged file gave a store bytes the first read
//!   did not hold, and a refused one published nothing and was not blamed on the replica
//!   (`reread`);
//! - after every tick, no file the replica took at a level 1 to 8 leaves a hole in its
//!   level that holds a file of the level below (`levels`);
//! - every staged file the engine gave up before the replica took it was
//!   forced by something in effect (`lost_restore_points`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use lsr_core::{Did, FileInfo, FileKey, PlanOutcome, RestoreTarget};
use lsr_ltx::{Timestamp, Txid, TxidRange};
use lsr_wal::Salts;
use thiserror::Error;

use crate::contract::{self, Answer, Expected};
use crate::model::{CommitId, Model, PageImage};
use crate::store::{RecorderEvent, RecorderLog};

/// A resource the engine must keep bounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bound {
    /// Files kept on disk while nothing happens.
    IdleFiles,
    /// Checkpoints run while nothing happens.
    IdleCheckpoints,
    /// Listings made while nothing happens.
    IdleLists,
    /// Listing passes in a row of an engine at rest, for one wait it announced.
    IdlePasses,
    /// Waits of an engine at rest that ended in a listing, against its schedule.
    IdleWakes,
    /// Waits of an engine at rest, whether they listed or not, against its schedule.
    IdleWaits,
    /// Files put on the replica at rest, against the windows that came due.
    IdlePuts,
    /// Ticks in a row that moved nothing while the engine came to rest.
    StillTicks,
    /// Passive checkpoints in one tick.
    PassivePerTick,
    /// Bytes staged in one tick.
    StagedBytesPerTick,
    /// The WAL's length in frames.
    WalLength,
    /// Listing calls in one tick.
    ListCalls,
    /// The most bytes one upload buffered.
    UploadBuffer,
    /// Ticks the engine took to drain its queue, not counting ticks that sent a slice.
    DrainTicks,
    /// Ticks in one drain that sent a slice of a staged file ([`crate::run`]'s `drain_slices`).
    DrainSlices,
    /// Times a drain was asked again after its deadline.
    DrainsAskedAgain,
    /// Attempts a commit took to reach the replica under a rate of failing requests.
    DrainAttempts,
    /// Attempts in which every request was answered, that left the commit off the replica.
    CleanAttemptsUnpublished,
    /// Milliseconds a retry waits.
    RetryWait,
    /// Bytes of the distinct keys put at one compaction level.
    LevelBytes,
    /// Read calls to the replica over the run.
    ReadCalls,
    /// Commit calls to the replica over the run.
    CommitCalls,
    /// Bytes one upload tick handed the replica.
    SliceBytes,
    /// Slices of a staged file sent in a row while a commit waited for the WAL step.
    SlicesAhead,
    /// Microseconds one tick's replica calls take at the run's prices (`crate::cost`).
    RemoteTickMicros,
    /// Microseconds one tick's staging calls take at the run's prices.
    StagingTickMicros,
    /// Milliseconds from an application commit, the replica caught up, to the replica
    /// holding a newer transaction, in the healthy tail (`run::tail`).
    CommitLagMillis,
    /// Bytes the healthy tail handed to uploads the store never took.
    WastedBytes,
    /// Frames in the WAL once one of the healthy tail's commits reached the replica.
    WalFrames,
    /// Replica requests made while the engine held the write barrier (`crate::barrier`).
    BarrierRemoteRequests,
    /// Microseconds of store calls one tick made under the write barrier: the application's
    /// wait (`crate::barrier`).
    BarrierWaitMicros,
    /// Write barriers still held when a tick ended without a crash.
    BarrierHeldAfterTick,
    /// The most WAL frames the engine's own checkpoints copied into the database file while it
    /// held one write barrier, which every application writer waits out (`crate::barrier`).
    BarrierCopiedFrames,
    /// Write barriers one tick took.
    BarriersPerTick,
}

impl fmt::Display for Bound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::IdleFiles => "idle files",
            Self::IdleCheckpoints => "idle checkpoints",
            Self::IdleLists => "idle listings",
            Self::IdlePasses => "idle listing passes for one wait",
            Self::IdleWakes => "idle waits that ended in a listing",
            Self::IdleWaits => "idle waits",
            Self::IdlePuts => "files put on the replica while idle",
            Self::StillTicks => "ticks in a row that moved nothing on the way to rest",
            Self::PassivePerTick => "passive checkpoints per tick",
            Self::StagedBytesPerTick => "staged bytes per tick",
            Self::WalLength => "WAL length",
            Self::ListCalls => "listing calls",
            Self::UploadBuffer => "upload buffer",
            Self::DrainTicks => "ticks to drain",
            Self::DrainSlices => "slices to drain",
            Self::DrainsAskedAgain => "drains asked again",
            Self::DrainAttempts => "attempts to drain",
            Self::CleanAttemptsUnpublished => {
                "attempts with every request answered that did not publish"
            }
            Self::RetryWait => "retry wait in milliseconds",
            Self::LevelBytes => "bytes put at a compaction level",
            Self::ReadCalls => "replica reads",
            Self::CommitCalls => "replica commits",
            Self::SliceBytes => "bytes one upload tick handed the replica",
            Self::SlicesAhead => "slices in a row ahead of a waiting commit",
            Self::RemoteTickMicros => "microseconds of replica calls in one tick",
            Self::StagingTickMicros => "microseconds of staging calls in one tick",
            Self::CommitLagMillis => "milliseconds from a commit to the replica",
            Self::WastedBytes => "bytes sent to uploads the store never took",
            Self::WalFrames => "frames in the WAL after a commit reached the replica",
            Self::BarrierRemoteRequests => "replica requests made under the write barrier",
            Self::BarrierWaitMicros => {
                "microseconds the application waited on the write barrier in one tick"
            }
            Self::BarrierHeldAfterTick => "write barriers held when a tick ended",
            Self::BarrierCopiedFrames => "frames copied under one write barrier",
            Self::BarriersPerTick => "write barriers taken in one tick",
        };
        f.write_str(name)
    }
}

/// How Go's restore of a replica the contract plans went wrong.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum GoDisagreement {
    /// Go refused: its status and the tail of its output.
    #[error("it refused: {detail}")]
    Refused {
        /// What Go said.
        detail: String,
    },
    /// Go restored a database that differs from the model's, from this page on.
    #[error("it restored another database from page {page}")]
    DiffersAt {
        /// The first page that differs, or one past the shorter database when the sizes do.
        page: u32,
    },
}

/// How restoring one chain of the replica alone went wrong ([`Violation::PathDependent`]).
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum PathAnswer {
    /// The restore refused or failed: what it said.
    #[error("it failed: {detail}")]
    Failed {
        /// The restore's error.
        detail: String,
    },
    /// The restore ended at another transaction than the chain's end.
    #[error("it reached transaction {reached}")]
    Reached {
        /// Where it ended.
        reached: u64,
    },
    /// The restore built a database that differs from the model's, from this page on.
    #[error("it built another database from page {page}")]
    DiffersAt {
        /// The first page that differs, or one past the shorter database when the sizes do.
        page: u32,
    },
}

/// A property the run broke.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum Violation {
    /// A barrier SQLite refused because another connection held the write lock, the last call
    /// of its tick, and the engine reported that tick as something other than a deferred
    /// checkpoint: the application's write counted as a failure (`crate::barrier`,
    /// docs/decisions/D225.md).
    #[error("a barrier refused for a busy write lock ended its tick as {tick:?}")]
    RefusedBarrierCounted {
        /// How the engine reported the tick.
        tick: Box<lsr_core::Tick>,
    },
    /// A level-0 file's WAL range does not end on a commit.
    #[error("{key} covers part of a transaction")]
    CoversMidTx {
        /// The file.
        key: String,
    },
    /// One transaction id covers two different commits.
    #[error("transaction {txid} covers {first} and then {second}")]
    TxidReused {
        /// The id.
        txid: u64,
        /// The commit it covered first.
        first: CommitId,
        /// The commit it covered later.
        second: CommitId,
    },
    /// A restore gave the database as damage to the WAL left it: a state the
    /// world adopted as the database's truth so the run can go on, which no
    /// commit of the application made.
    #[error("restoring {target:?} gave the state WAL damage left, which no commit made")]
    CorruptionRestored {
        /// What was restored.
        target: RestoreTarget,
    },
    /// A condition of the permanent-fault tail did not show its row's outcome
    /// (`run/permanent.rs`).
    #[error("the permanent-fault tail: {missed:?}")]
    PermanentTail {
        /// What was missed.
        missed: crate::run::Missed,
    },
    /// A restore polled between the engine's ticks, while the engine compacts and deletes
    /// under it, broke the contract (`run/during_ticks.rs`).
    #[error("restoring {target:?} between ticks: {what}")]
    RestoredDuringTicks {
        /// What was restored.
        target: RestoreTarget,
        /// What it did.
        what: crate::run::DuringFault,
    },
    /// A replica key was put again with other bytes: an object is written
    /// once (retention may delete it), unless the replica lost it from
    /// outside, the store reported its first put failed, or a power loss cut
    /// the commit it first held.
    #[error("{key} was put again with other bytes")]
    KeyRewritten {
        /// The object.
        key: String,
    },
    /// A later transaction id covers an earlier commit. The same commit is
    /// allowed: a snapshot on request is a new id with nothing new in the WAL.
    #[error("transaction {lower} covers {low_commit} but {higher} covers {high_commit}")]
    CoversNotIncreasing {
        /// The smaller id.
        lower: u64,
        /// The commit it covers.
        low_commit: CommitId,
        /// The larger id.
        higher: u64,
        /// The commit it covers.
        high_commit: CommitId,
    },
    /// A restore built a different database.
    #[error("restoring {target:?} differs from {commit} first at page {first_diff}")]
    RestoreMismatch {
        /// What was restored.
        target: RestoreTarget,
        /// The commit it should equal.
        commit: CommitId,
        /// The first page that differs, or one past the shorter database.
        first_diff: u32,
    },
    /// The engine announced or staged a snapshot that no fault, damage or
    /// request since the evidence it overturns forces: a needless full upload
    /// (see `crate::needless_snapshot`).
    #[error("a needless snapshot for {cause:?}: nothing forces it; in effect: {window:?}")]
    NeedlessSnapshot {
        /// The cause.
        cause: lsr_core::SnapshotCauseKind,
        /// The forcings in effect.
        window: Vec<crate::forcing::Forcing>,
    },
    /// The engine deleted staged files no replica file holds, giving up
    /// their restore points, with nothing in effect that could force it
    /// (see `crate::oracle::lost_restore_points`).
    #[error("{lost} staged files given up with nothing forcing it; in effect: {window:?}")]
    UnforcedGiveUp {
        /// How many.
        lost: u64,
        /// The forcings in effect.
        window: Vec<crate::forcing::Forcing>,
    },
    /// A provider refused a request ([`crate::remote::refuses`]), and the engine reported no
    /// refusal.
    #[error("the store refused a request; the engine reported {got}")]
    DenialMisreported {
        /// What the engine's tasks reported after the tick.
        got: String,
    },
    /// The boot's sweep of open uploads was refused for want of permission (D206): the engine
    /// must skip it once, and note the skip, not ask again.
    #[error(
        "the sweep of open uploads met {refusals} permission refusals; the engine noted the skip: {noted}"
    )]
    SweepDenialMishandled {
        /// How many refusals the tick's sweep met.
        refusals: usize,
        /// Whether the engine noted the skip.
        noted: bool,
    },
    /// A running engine listed the replica while another writer's file stood
    /// past its own position, and did not stop.
    #[error("the engine listed {key}, another writer's file past its position, and kept going")]
    OtherWriterMissed {
        /// The other writer's file.
        key: String,
    },
    /// Fail-stop tripped where nothing the simulator knows explains it (`crate::failstop`).
    #[error("fail-stop tripped with no cause: {trip}: {detail}")]
    FalseTrip {
        /// The trip.
        trip: String,
        /// What the simulator found instead.
        detail: String,
    },
    /// Writes got through while the replicator held them (`docs/decisions/D192.md`): the
    /// held write lock went away without a crash or a release, or a commit landed under it.
    #[error("writes got through while the replicator held them: {detail}")]
    WritesLeaked {
        /// What got through.
        detail: String,
    },
    /// A restore the replica should answer was refused.
    #[error("restoring {target:?} was refused: {outcome:?}")]
    RestoreRefused {
        /// What was asked.
        target: RestoreTarget,
        /// The planner's reason.
        outcome: PlanOutcome,
    },
    /// `Latest` is older than something the engine acknowledged.
    #[error("latest is {latest:?} but {acked} was acknowledged")]
    LatestLostAck {
        /// The newest acknowledged transaction.
        acked: u64,
        /// What `Latest` reached, if anything.
        latest: Option<u64>,
    },
    /// A resource grew past its limit.
    #[error("{what}: {seen} is over the limit {limit}")]
    ResourceBound {
        /// The resource.
        what: Bound,
        /// What was seen.
        seen: u64,
        /// The most allowed.
        limit: u64,
    },
    /// The planner answered something its contract does not allow.
    #[error("restoring {target:?} gave {got} where the planner's contract says {expected}")]
    WrongAnswer {
        /// What was asked.
        target: RestoreTarget,
        /// What the contract allows, as the oracle derived it.
        expected: Expected,
        /// What the restore answered.
        got: Box<Answer>,
    },
    /// A replica file's created-at time is not the time its newest
    /// transaction was staged.
    #[error(
        "{key:?} was put as created at {created_at:?}, a time no staged file that ends at its last transaction was stamped with"
    )]
    WrongCreatedAt {
        /// The file.
        key: FileKey,
        /// The created-at time it was put with.
        created_at: Timestamp,
    },
    /// An `AsOf` restore reached a transaction that was first staged at or
    /// after the instant: a later state than the one asked for.
    #[error("restoring as of {instant:?} reached {reached}, first staged at {staged:?}")]
    AsOfTooNew {
        /// The instant asked for.
        instant: Timestamp,
        /// The transaction reached.
        reached: u64,
        /// When the first file ending at it was staged.
        staged: Timestamp,
    },
    /// An `AsOf` instant later than every file's created-at time restored
    /// something other than `Latest`.
    #[error("restoring {target:?}, after every file, gave {got} where latest reached {latest}")]
    NotLatest {
        /// What was asked.
        target: RestoreTarget,
        /// What it gave.
        got: Box<Answer>,
        /// What `Latest` reached.
        latest: u64,
    },
    /// Retention deleted a file younger than its window.
    #[error(
        "{key:?}, created at {created_at:?}, was deleted when the engine had been told {latest:?}"
    )]
    RetentionTooEager {
        /// The file.
        key: FileKey,
        /// Its created-at time.
        created_at: Timestamp,
        /// The latest time the engine had been told when it deleted it.
        latest: Timestamp,
    },
    /// A file at a level 1 to 8 was deleted that restores still promised may read.
    #[error(
        "{key:?} was deleted, but only transactions up to {unpromised:?} are past every promised restore"
    )]
    RetentionCutsRestores {
        /// The file.
        key: FileKey,
        /// The end of the last snapshot before the oldest kept one, if any.
        unpromised: Option<u64>,
    },
    /// The history judge (`lsr-history`), which reads only restored content and the commit
    /// log, does not accept a restore.
    #[error("history judge: {0}")]
    History(lsr_history::Anomaly),
    /// A level-0 file reached the replica that no engine incarnation staged:
    /// a staged file put back or replaced, uploaded on trust.
    #[error("{key} was put with bytes no engine staged")]
    UnstagedPut {
        /// The file.
        key: String,
    },
    /// A store that read a staged file a second time was given bytes other than the ones the
    /// engine first read, verified and handed over (`crate::oracle::reread`).
    #[error("a second read gave the store bytes the first read did not hold")]
    SecondReadDiffers,
    /// A tick in which a second read of a staged file was refused ended with a file
    /// published.
    #[error("a file was published by a tick that refused a second read of a staged file")]
    PublishedPastRefusedRead,
    /// A refused second read of a staged file was reported as a fault of the replica's,
    /// though none fired: the operator is sent to the wrong place.
    #[error("a refused second read of a staged file was reported as the replica's: {fault}")]
    RefusedReadBlamedOnReplica {
        /// The fault the engine reported.
        fault: String,
    },
    /// A part was sent for a multipart upload that was already completed or aborted. S3 may
    /// keep a part that is on its way while its upload is aborted, as storage nothing names
    /// any more (`crate::remote`).
    #[error("{parts} part(s) were sent for an upload that was already completed or aborted")]
    PartAfterTheEnd {
        /// How many.
        parts: u64,
    },
    /// A boot's sweep of abandoned multipart uploads reported success and left some open:
    /// their parts are stored, and billed, until a bucket rule removes them.
    #[error("a sweep of abandoned uploads succeeded and left {open} open")]
    UploadsLeftBySweep {
        /// How many multipart uploads the bucket still holds open.
        open: u64,
    },
    /// A compaction output left a hole in its level with a file of the level below inside
    /// it: the compaction jumped over that file, and Go's compaction of the level above
    /// refuses to read across the hole (`crate::oracle::levels`).
    #[error("{key} was put leaving a hole in its level that holds {skipped}")]
    LevelHole {
        /// The file put.
        key: String,
        /// A file of the level below inside the hole.
        skipped: String,
    },
    /// A restore made while a lasting fault held, through the fault as a restore
    /// would meet it, published another database than the replica holds for that
    /// target, or failed in a way the fault does not explain. The contract under a
    /// fault is the exact answer or an error, never another answer.
    #[error("restoring {target:?} while {hold} held: {got}")]
    HeldRestore {
        /// What was asked.
        target: RestoreTarget,
        /// The fault that held.
        hold: String,
        /// What the restore did instead.
        got: String,
    },
    /// A lasting fault kept anything from reaching the replica for long enough that the
    /// engine retried a failure of that fault at least its stall threshold of times while the app
    /// committed, and at the end no task reported a degraded state: health said all was well
    /// while replication was halted.
    #[error("{hold} halted replication through {retries} retries and health reported nothing")]
    HealthBlind {
        /// The fault that held.
        hold: String,
        /// The retries the engine made for failures of that fault.
        retries: u64,
    },
    /// A level-0 file was staged from WAL frames a power loss would take back: the engine's
    /// sync of the WAL before staging failed, was skipped, or covered frames an earlier failed
    /// sync lost.
    #[error("{key} was staged from WAL frames that are not durable")]
    StagedNotDurable {
        /// The file.
        key: String,
    },
    /// A staged file the staging store reported durable (its commit or its delete returned
    /// success) changed across a power loss. Judged when staging is the directory store on the
    /// in-memory filesystem (`crate::staging`).
    #[error("staged {key}: {how} across a power loss")]
    StagedReverted {
        /// The file.
        key: String,
        /// What happened to it.
        how: String,
    },
    /// On a store without conditional writes, a level-0 file was written as a replace while
    /// health called uploads healthy: a second writer under the same key would go unrefused and
    /// unreported (`docs/decisions.md` D79).
    #[error("{key} was replaced with nothing reporting that the store cannot refuse a taken key")]
    UnguardedReplace {
        /// The file.
        key: String,
    },
    /// The engine sent a put of a key it had sent before with other pages: when the answer to
    /// the first was lost, either may be what the key holds, and a restore that reads one
    /// builds another database than one that reads the other. A level-0 key a later process
    /// sends again is the accepted limit of `docs/decisions/D600.md`.
    #[error("{key} was sent again with other pages")]
    KeySentWithOtherPages {
        /// The file.
        key: String,
    },
    /// After every injected fault healed and the app let go, a task was
    /// still stalled on a retried fault the world no longer imposes: the
    /// engine is stuck retrying, and health says degraded for nothing.
    #[error(
        "the {task} task is still stalled on {stall} after {retries} failures with nothing causing it"
    )]
    StuckRetrying {
        /// The task.
        task: String,
        /// The stall's fault.
        stall: String,
        /// Failures in a row.
        retries: u32,
    },
    /// Maintenance reported a recovery while the inputs of a level whose merge failed on a
    /// damaged input, as the store's record of the reads showed, still held a file the store
    /// damaged: the next merge of that level fails again (`docs/decisions/D458.md`).
    #[error("maintenance recovered while level {level}'s inputs still hold damaged {key}")]
    RecoveredOverDamage {
        /// The inputs' level.
        level: u8,
        /// The damaged input.
        key: String,
    },
    /// A task is degraded by a persistent cause no fault of the run explains (or by the
    /// engine's own bug, which nothing explains).
    #[error("bug fault: a task is degraded: {cause:?}")]
    UnexpectedDegraded {
        /// The cause the engine reported.
        cause: lsr_core::DegradedCause,
    },
    /// Pinned Go restored the replica's `Latest` otherwise than the contract plans
    /// ([`crate::go_judge`]).
    #[error("Go restoring the replica's latest, transaction {reached}: {answer}")]
    GoDisagrees {
        /// The transaction the contract plans `Latest` to reach.
        reached: u64,
        /// What Go did instead.
        answer: GoDisagreement,
    },
    /// A chain of files the contract allows, alone in a store, did not restore to the pages
    /// the model holds for its end: what the replica restores to depends on which files the
    /// planner picks ([`crate::contract::chains`]).
    #[error("restoring the chain {chain} alone, which ends at transaction {end}: {answer}")]
    PathDependent {
        /// The chain's files, in order.
        chain: String,
        /// Where it ends.
        end: u64,
        /// What the restore did instead.
        answer: PathAnswer,
    },
    /// The engine reported its own bug, or the oracle could not decide.
    #[error("bug fault: {context}")]
    BugFault {
        /// Where.
        context: String,
    },
}

/// `Err(ResourceBound)` when `seen` is over `limit`.
///
/// # Errors
/// [`Violation::ResourceBound`].
pub fn within(what: Bound, seen: u64, limit: u64) -> Result<(), Violation> {
    if seen > limit {
        return Err(Violation::ResourceBound { what, seen, limit });
    }
    Ok(())
}

/// The context of the `BugFault` raised when the model's newest image is no longer the database
/// SQLite's rules hold: a check of the harness against itself.
pub const MODEL_DIVERGED: &str = "the model no longer matches SQLite's rules";

/// A `BugFault` naming `context`.
#[must_use]
pub fn bug_fault(context: impl Into<String>) -> Violation {
    Violation::BugFault {
        context: context.into(),
    }
}

/// The newest transaction the engine has told us is safe on the replica.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Acked {
    highest: Option<Txid>,
}

impl Acked {
    /// Nothing acknowledged.
    #[must_use]
    pub const fn new() -> Self {
        Self { highest: None }
    }

    /// The newest acknowledged transaction.
    #[must_use]
    pub const fn highest(&self) -> Option<Txid> {
        self.highest
    }

    /// What the acknowledgements still promise of `Latest`: the newest
    /// acknowledged transaction, or below it the newest one the replica has
    /// not lost from outside (`lost`), since an acknowledgement covers every
    /// transaction up to it and the bucket may have taken some since.
    #[must_use]
    pub fn binding(&self, lost: &BTreeSet<Txid>) -> Option<Txid> {
        let mut at = self.highest?;
        while lost.contains(&at) {
            at = Txid::new(at.get().saturating_sub(1))?;
        }
        Some(at)
    }

    /// Notes an acknowledgement.
    pub fn record(&mut self, txid: Txid) {
        self.highest = self.highest.max(Some(txid));
    }

    /// The replica lost every transaction from `txid` on from outside the
    /// engine (a bucket rollback, an operator's delete): acknowledgements of
    /// those are void, and every one below still binds `Latest`. A local power
    /// loss voids nothing: it does not touch the replica, so a `Latest` older
    /// than an acknowledgement after one is the engine's doing.
    pub fn forget_from(&mut self, txid: Txid) {
        if self.highest >= Some(txid) {
            self.highest = Txid::new(txid.get().saturating_sub(1));
        }
    }

    /// Reads an acknowledgement off one step's result: a commit or a listing
    /// that confirms a transaction.
    pub fn on_did(&mut self, did: &Did) {
        match did {
            Did::Put(info) => self.record(info.key.range().max()),
            Did::AlreadyPut(key) => self.record(key.range().max()),
            Did::Diverged { confirmed } => self.record(*confirmed),
            Did::Listed {
                newest: Some(newest),
            } => self.record(*newest),
            Did::Listed { newest: None } | Did::Nothing => {}
        }
    }
}

/// What a passing check looked at.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Checked {
    /// Transactions restored and compared.
    pub restored: u32,
    /// Transactions from the oldest snapshot on refused for lying inside a
    /// compacted file.
    pub inside_file: u32,
    /// Transactions below the oldest snapshot's end, refused as the
    /// contract says.
    pub below_base: u32,
    /// What `Latest` reached.
    pub latest: Option<Txid>,
    /// `AsOf` restores that met their instant exactly.
    pub as_of_planned: u32,
    /// `AsOf` restores whose instant fell inside a file.
    pub as_of_inside: u32,
    /// `AsOf` restores the contract refuses.
    pub as_of_refused: u32,
    /// Files in `AsOf`-judged listings whose created-at time the store fell
    /// back to (no stored metadata), counted once per judged listing.
    pub as_of_fallback: u32,
    /// Replica files whose created-at time was judged against the staging
    /// recorder.
    pub stamps: u32,
    /// Deleted keys judged against what retention must keep.
    pub deletes: retention::DeletesJudged,
    /// Keys put more than once whose bytes the write-once law compared, apart from the keys a
    /// level-0 resend excused ([`Ground::sent_twice`]).
    pub write_once_judged: u32,
    /// Keys excused that way and put with other bytes.
    pub write_once_excused: u32,
    /// Restores refused over a gap that a bucket rollback left.
    pub lost: u32,
    /// Restores that stopped on a file the store damaged.
    pub damaged: u32,
    /// Chains restored alone to `Latest`'s transaction ([`crate::contract::chains`]).
    pub chains: u32,
    /// Chains left unjudged because a file on them holds the older of two contents a level-0
    /// resend left ([`Ground::sent_twice`]).
    pub chains_excused: u32,
    /// Restores that reached past such a key holding its older content.
    pub restores_past_older: u32,
    /// Those of them judged as the same restore with the newer content put back.
    pub restores_through_older: Through,
    /// Files those chains held, counted once each.
    pub chain_files: u32,
    /// Replicas that offered more than one chain: the planner had a choice to force.
    pub chain_choice: u32,
}

impl Checked {
    /// Counts what the check judged into `reach`.
    pub fn tally(&self, reach: &mut crate::reach::Reach) {
        reach.bump("check.runs");
        reach.add("check.txid.restored", u64::from(self.restored));
        reach.add("check.txid.inside", u64::from(self.inside_file));
        reach.add("check.txid.below_base", u64::from(self.below_base));
        if self.latest.is_some() {
            reach.bump("check.latest");
        }
        reach.add("check.asof.planned", u64::from(self.as_of_planned));
        reach.add("check.asof.inside", u64::from(self.as_of_inside));
        reach.add("check.asof.refused", u64::from(self.as_of_refused));
        reach.add("check.asof.fallback", u64::from(self.as_of_fallback));
        reach.add("check.stamps", u64::from(self.stamps));
        reach.add("check.deletes", u64::from(self.deletes.aged));
        reach.add("check.deletes.compacted", u64::from(self.deletes.compacted));
        reach.add("check.write_once.judged", u64::from(self.write_once_judged));
        reach.add(
            "check.write_once.excused",
            u64::from(self.write_once_excused),
        );
        reach.add("check.lost", u64::from(self.lost));
        reach.add("check.damaged", u64::from(self.damaged));
        reach.add("check.paths.chains", u64::from(self.chains));
        reach.add("check.paths.excused", u64::from(self.chains_excused));
        reach.add("check.txid.past_older", u64::from(self.restores_past_older));
        reach.add(
            "check.txid.through_older",
            u64::from(self.restores_through_older.outside_hand),
        );
        reach.add(
            "check.late_put.no_create_only",
            u64::from(self.restores_through_older.no_create_only),
        );
        reach.add(
            "check.late_put.freed_by_retention",
            u64::from(self.restores_through_older.freed_by_retention),
        );
        reach.add("check.paths.files", u64::from(self.chain_files));
        reach.add("check.paths.choice", u64::from(self.chain_choice));
    }
}

fn range_str(range: TxidRange) -> String {
    format!("{}-{}", range.min().get(), range.max().get())
}

/// Which commit each transaction id covers, from the recorder and the model.
pub(crate) fn covers(
    model: &Model,
    recorder: &RecorderLog,
    ground: Ground<'_>,
) -> Result<BTreeMap<Txid, CommitId>, Violation> {
    covers_with_reuse(model, recorder, ground).map(|(cover, _)| cover)
}

/// Each id put again for another commit and excused, with the recorder position of the put that
/// took it over ([`covers_with_reuse`]).
pub(crate) type Reused = BTreeMap<Txid, usize>;

/// [`covers`], and each id that was put again for another commit and excused (a power loss cut
/// the first commit, the replica lost the id from outside, or the store reported a put failed),
/// with the recorder position of the put that took it over: a file put before that holds the
/// id's earlier commit, so the path-independence check leaves out such a file
/// ([`paths::stale_files`]), and only that.
pub(crate) fn covers_with_reuse(
    model: &Model,
    recorder: &RecorderLog,
    ground: Ground<'_>,
) -> Result<(BTreeMap<Txid, CommitId>, Reused), Violation> {
    let mut reused = BTreeMap::new();
    let mut cover: BTreeMap<Txid, CommitId> = BTreeMap::new();
    let span = ground.taint.and_then(|taint| taint.span(recorder));
    for (at, event) in recorder.events().iter().enumerate() {
        let RecorderEvent::Put {
            key,
            header: Some(header),
            origin,
            digest,
            ..
        } = event
        else {
            continue;
        };
        let max = key.range().max();
        // Another writer may have put over what the engine put under a tainted id, or the
        // engine compacted another writer's file into it: what the replica holds there is
        // judged by content alone (`crate::taint`).
        if span.is_some_and(|span| span.holds(max)) {
            continue;
        }
        // A snapshot taken against an empty WAL names the header and no frames.
        let commit = match origin.filter(|origin| origin.size() > 0) {
            Some(origin) => {
                let (salt1, salt2) = origin.salts();
                let end = origin.offset().saturating_add(origin.size());
                let salts = Salts { salt1, salt2 };
                let found = model
                    .staged_from(max, salts, end, at)
                    .or_else(|| model.find(salts, end, at));
                Some(found.ok_or_else(|| Violation::CoversMidTx {
                    key: format!("{} {}", key.level().get(), range_str(key.range())),
                })?)
            }
            // A staged snapshot lost before upload (power loss, wiped staging) leaves its
            // note behind, and the engine takes the same id again from a later commit.
            // Staging holds one file per id, so a level-0 put is the newest noted by then,
            // as is one put again after a bucket rollback, unless its bytes name an older
            // note: a put that lands late after the id was staged again from another commit.
            // A compacted file names no origin and carries the commit of the level-0 file
            // that ended it.
            None => {
                let _ = header;
                let noted = model.staged_as(max, at);
                let known = cover.get(&max).copied();
                if key.level().get() == 0 {
                    model.snapshot_of(max, *digest, at).or(noted).or(known)
                } else {
                    known.or(noted)
                }
            }
        };
        let Some(commit) = commit else { continue };
        match cover.get(&max) {
            // A put the store reported failed or wrong may be put again from
            // another commit under the same id.
            Some(first)
                if *first != commit
                    && !reusable(model, ground, max, *first, at)
                    && !ground.excuses(key)
                    && !ground.exempt.contains(key) =>
            {
                return Err(Violation::TxidReused {
                    txid: max.get(),
                    first: *first,
                    second: commit,
                });
            }
            Some(first) => {
                if *first != commit {
                    reused.insert(max, at);
                }
                cover.insert(max, commit);
            }
            None => {
                cover.insert(max, commit);
            }
        }
    }
    // A commit a power loss cut, or an id the replica lost, no longer orders
    // against the branch the database went on with; every other pair must.
    increasing(&cover, |txid, commit| {
        ground.lost.contains(&txid) || model.cut_by(commit, usize::MAX)
    })?;
    Ok((cover, reused))
}

/// Every replica key holds one byte string for good (TigerBeetle's grid
/// checker): a put of a key that was put before, deleted or not, must carry
/// the same bytes. The exceptions are the ones [`reusable`] grants an id, at
/// the level of the object: a key the store reported failed or wrong, a key
/// whose last transaction the replica lost from outside, and a level-0 key
/// whose first put held a commit a power loss cut before the second put. It returns how many
/// keys it compared, and how many keys an outside deletion of staging excused
/// ([`Ground::sent_twice`]) it saw put with other bytes, which are not compared.
fn write_once(
    model: &Model,
    recorder: &RecorderLog,
    ground: Ground<'_>,
) -> Result<(u32, u32), Violation> {
    let mut first: BTreeMap<FileKey, (u64, Option<CommitId>)> = BTreeMap::new();
    let mut judged: BTreeSet<FileKey> = BTreeSet::new();
    let mut excused: BTreeSet<FileKey> = BTreeSet::new();
    for (at, event) in recorder.events().iter().enumerate() {
        let RecorderEvent::Put {
            key,
            digest,
            origin,
            ..
        } = event
        else {
            continue;
        };
        let max = key.range().max();
        let commit = put_commit(model, max, (*origin, *digest), at);
        match first.get(key) {
            Some((was, _)) if ground.excuses(key) => {
                if was != digest {
                    excused.insert(*key);
                }
            }
            Some((was, held)) => {
                judged.insert(*key);
                if was != digest
                    && !ground.exempt.contains(key)
                    && !ground.lost.contains(&max)
                    && !held.is_some_and(|held| model.cut_by(held, at))
                {
                    return Err(Violation::KeyRewritten {
                        key: format!("{} {}", key.level().get(), range_str(key.range())),
                    });
                }
            }
            None => {
                first.insert(*key, (*digest, commit));
            }
        }
    }
    let count = |set: BTreeSet<FileKey>| u32::try_from(set.len()).unwrap_or(u32::MAX);
    Ok((count(judged), count(excused)))
}

/// The commit a put names, as of recorder position `at`: by its WAL origin, or for a file that
/// names no frames (a cap, a snapshot of an empty WAL) by the note made when its bytes
/// (`digest`) were staged, since a put that lands late may follow a newer file staged under
/// its id.
pub(crate) fn put_commit(
    model: &Model,
    max: Txid,
    (origin, digest): (Option<lsr_ltx::WalOrigin>, u64),
    at: usize,
) -> Option<CommitId> {
    let Some(o) = origin.filter(|o| o.size() > 0) else {
        return model.snapshot_of(max, digest, at);
    };
    let (salt1, salt2) = o.salts();
    let end = o.offset().saturating_add(o.size());
    let salts = Salts { salt1, salt2 };
    model
        .staged_from(max, salts, end, at)
        .or_else(|| model.find(salts, end, at))
}

/// The keys among `deleted` that the recorder shows put with two contents, each with them. A
/// content a bucket rollback took for good is none of them (`docs/decisions/D724.md`).
pub(crate) fn sent_twice_of(
    model: &Model,
    recorder: &RecorderLog,
    deleted: &[FileKey],
    past: Option<PastKey>,
) -> Vec<SentTwice> {
    let events = recorder.events();
    let mut out = Vec::new();
    for key in deleted {
        let mut contents: Vec<(u64, Option<CommitId>)> = Vec::new();
        let since = recorder.held_since(key);
        for (at, event) in events.iter().enumerate().skip(since) {
            let RecorderEvent::Put {
                key: put,
                digest,
                origin,
                ..
            } = event
            else {
                continue;
            };
            if put == key && !contents.iter().any(|(d, _)| d == digest) {
                let commit = put_commit(model, key.range().max(), (*origin, *digest), at);
                contents.push((*digest, commit));
            }
        }
        if contents.len() > 1 {
            let newer = contents
                .iter()
                .filter_map(|(digest, commit)| commit.map(|commit| (commit, *digest)))
                .max_by_key(|(commit, _)| *commit)
                .and_then(|(_, digest)| recorder.body(key, digest));
            // Every level-9 snapshot the bucket ever took, whatever retention deleted since: once
            // one ends at or past the key, a restore that far has had a chain that skips the key.
            let id = key.range().max();
            let snapshot = events
                .iter()
                .filter_map(|event| match event {
                    RecorderEvent::Put { key, .. } if key.level().is_snapshot() => {
                        Some(key.range().max())
                    }
                    RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                })
                .filter(|end| *end >= id)
                .min();
            out.push(SentTwice {
                key: *key,
                contents,
                newer,
                snapshot,
                past,
            });
        }
    }
    out
}

/// Why a restore that reads the older of two contents of a key may go on to build a database no
/// commit made: one accepted limit each, counted apart ([`OlderHeld`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PastKey {
    /// An outside hand deleted the staged file (docs/decisions/D435.md, D604.md).
    OutsideHand,
    /// An earlier process's put landed late on a store without create-only writes: every restore
    /// through the key (docs/decisions/D716.md).
    NoCreateOnly,
    /// An earlier process's put landed late on a store with create-only writes, under a name
    /// retention had freed, with the merged file that covers it in place: a restore to a
    /// transaction or an instant, never `Latest` (docs/decisions/D716.md).
    FreedByRetention,
}

/// Restores judged with a key's newer content put back, by the limit that allows it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Through {
    /// [`PastKey::OutsideHand`].
    pub outside_hand: u32,
    /// [`PastKey::NoCreateOnly`].
    pub no_create_only: u32,
    /// [`PastKey::FreedByRetention`].
    pub freed_by_retention: u32,
}

impl Through {
    /// Counts one more restore `past` allows.
    #[must_use]
    pub const fn and(mut self, past: PastKey) -> Self {
        let count = match past {
            PastKey::OutsideHand => &mut self.outside_hand,
            PastKey::NoCreateOnly => &mut self.no_create_only,
            PastKey::FreedByRetention => &mut self.freed_by_retention,
        };
        *count = count.saturating_add(1);
        self
    }
}

/// Whether retention freed `key` before the put that landed last under it, and a file above level
/// 0 that does not come from that put has covered it ever since, up to the replica as it stands
/// (listed as `files`). The recorder must show, with no other event of the key between them: a put
/// of the key, the engine's own delete of it while a file above level 0 covered it (what level-0
/// retention asks for), then the last put, with such a file there. A hand outside the engine
/// deletes past the recorder, so it frees nothing here, and a covering file it took is one the
/// recorder holds and the replica does not.
pub(crate) fn freed_by_retention(
    recorder: &RecorderLog,
    files: &[FileInfo],
    key: &FileKey,
) -> bool {
    let covers = |other: &FileKey| {
        let (outer, inner) = (other.range(), key.range());
        other.level() != lsr_core::Level::ZERO
            && outer.min() <= inner.min()
            && inner.max() <= outer.max()
    };
    let mut covering: BTreeSet<FileKey> = BTreeSet::new();
    // The key was last put; or last deleted, by retention; or last put under the name that freed,
    // and covered since.
    let (mut held, mut freed, mut landed) = (false, false, false);
    for event in &recorder.events() {
        match event {
            RecorderEvent::Put { key: put, .. } if put == key => {
                landed = freed && !covering.is_empty();
                (held, freed) = (true, false);
            }
            // A snapshot is read from the database, a merge from the files below it: one written
            // after the landing may hold the old content.
            RecorderEvent::Put { key: put, .. }
                if covers(put) && (!landed || put.level().is_snapshot()) =>
            {
                covering.insert(*put);
            }
            RecorderEvent::Put { .. } => {}
            RecorderEvent::Delete { keys, .. } => {
                if keys.contains(key) {
                    (held, freed) = (false, held && !covering.is_empty());
                }
                covering.retain(|cover| !keys.contains(cover));
                landed = landed && !keys.contains(key) && !covering.is_empty();
            }
        }
    }
    landed
        && covering
            .iter()
            .all(|cover| files.iter().any(|file| file.key == *cover))
}

/// A level-0 key the replica was sent with two contents: an outside hand deleted the staged file it
/// was sent from (docs/decisions/D435.md), or a later process made its id again with staging lost
/// (docs/decisions/D600.md). The key's first put was sent before that and answered with a failure
/// that may still land.
#[derive(Clone, Debug)]
pub struct SentTwice {
    /// The key.
    pub key: FileKey,
    /// Each distinct content put under it ([`crate::store::content_digest`]), with the commit
    /// its WAL origin names, when it names one.
    pub contents: Vec<(u64, Option<CommitId>)>,
    /// The bytes of the content that names the newest commit, the one later files were built
    /// on, when the recorder kept them.
    pub newer: Option<std::sync::Arc<Vec<u8>>>,
    /// The end of the first level-9 snapshot the bucket took that ends at or past the key, as
    /// the recorder saw it put: kept after retention deletes it, so the window it closed never
    /// opens again.
    pub snapshot: Option<Txid>,
    /// The limit that allows a restore to go on past the key while it holds the older content, or
    /// none: such a restore then fails as any wrong one does.
    pub past: Option<PastKey>,
}

/// Whether `txid` may cover a commit other than `first` from recorder position `at`: only when
/// the replica lost it from outside (a bucket rollback, a removed file) or the database lost
/// `first` to a power loss before then, so nothing still holds what the id first named. Any
/// other reuse is the engine's.
fn reusable(model: &Model, ground: Ground<'_>, txid: Txid, first: CommitId, at: usize) -> bool {
    ground.lost.contains(&txid) || model.cut_by(first, at)
}

/// A later transaction id never covers an earlier commit, among the ids
/// `off_branch` does not set aside.
fn increasing(
    cover: &BTreeMap<Txid, CommitId>,
    off_branch: impl Fn(Txid, CommitId) -> bool,
) -> Result<(), Violation> {
    let mut previous: Option<(Txid, CommitId)> = None;
    for (txid, commit) in cover.iter().filter(|(t, c)| !off_branch(**t, **c)) {
        if let Some((lower, low_commit)) = previous.filter(|(_, c)| c > commit) {
            return Err(Violation::CoversNotIncreasing {
                lower: lower.get(),
                low_commit,
                higher: txid.get(),
                high_commit: *commit,
            });
        }
        previous = Some((*txid, *commit));
    }
    Ok(())
}

/// The first page where the restored database differs from `image`.
pub(crate) fn first_diff(image: &PageImage, got: &lsr_core::Database) -> Option<u32> {
    let want = image.db_size();
    let have = got.page_count();
    if want != have {
        return Some(want.min(have).saturating_add(1));
    }
    (1..=want).find(|pgno| {
        let expected = image.page(*pgno);
        let actual = got.page(*pgno);
        match (expected, actual) {
            (Some(e), Some(a)) => e.as_slice() != a.as_slice(),
            (None, None) => false,
            (Some(_), None) | (None, Some(_)) => true,
        }
    })
}

/// What the oracle knows besides the model and the replica's recorder.
#[derive(Clone, Copy, Debug)]
pub struct Ground<'a> {
    /// What the staging store really did, read with the simulator's clock:
    /// the created-at time of every replica file is judged against it.
    pub staging: Option<&'a RecorderLog>,
    /// How long retention keeps files, when the run judges its deletes.
    pub retention: Option<Windows>,
    /// Keys the engine may delete whatever their age: commits the store
    /// reported failed or wrong.
    pub exempt: &'a [FileKey],
    /// Transactions taken from the replica for good from outside (a bucket
    /// rollback): an id the engine may give new content.
    pub lost: &'a BTreeSet<Txid>,
    /// Those of them the engine has not put again since: a gap over one is the loss, not a bug.
    pub still_lost: &'a BTreeSet<Txid>,
    /// The transactions another writer's files taint ([`crate::taint`]).
    pub taint: Option<&'a crate::taint::Taint>,
    /// Objects the store damaged as it published them: a restore may stop on
    /// one with a typed error.
    pub damaged: &'a [FileKey],
    /// The level-0 keys sent with two contents while a put of them was in doubt, by a later
    /// process or after an outside deletion of staging ([`crate::world::World::sent_twice`], the
    /// accepted limits of docs/decisions/D435.md and D600.md). The laws that one id names one commit and that one key holds
    /// one byte string excuse exactly these keys; a restore reaching one of their ids must
    /// build the database of a commit one of the two contents names.
    pub sent_twice: &'a [SentTwice],
    /// The restores the check shares with the history judge ([`crate::restores`]); without
    /// them every restore runs.
    pub restores: Option<&'a crate::restores::Restores>,
}

/// Nothing lost.
static NONE_LOST: BTreeSet<Txid> = BTreeSet::new();

impl Ground<'_> {
    /// Whether an outside deletion of staging excuses a second content under `key`: it excuses
    /// two contents, and a third is the engine's.
    fn excuses(&self, key: &FileKey) -> bool {
        self.sent_twice
            .iter()
            .any(|s| s.key == *key && s.contents.len() <= 2)
    }
}

impl Default for Ground<'_> {
    /// Nothing besides the model and the recorder.
    fn default() -> Self {
        Self {
            staging: None,
            retention: None,
            exempt: &[],
            lost: &NONE_LOST,
            still_lost: &NONE_LOST,
            taint: None,
            damaged: &[],
            sent_twice: &[],
            restores: None,
        }
    }
}

/// Judges the replica. `remote` is the raw store handle: no fault or yield
/// stands between the oracle and the bytes.
///
/// # Errors
/// The first [`Violation`] found.
pub fn check(
    model: &Model,
    recorder: &RecorderLog,
    remote: &crate::remote::Bucket,
    acked: &Acked,
) -> Result<Checked, Violation> {
    check_with(model, recorder, remote, acked, Ground::default())
}

/// [`check`] with what else the oracle knows: with the staging recorder it
/// also judges every created-at time and how new an `AsOf` restore may be.
///
/// # Errors
/// The first [`Violation`] found.
pub fn check_with(
    model: &Model,
    recorder: &RecorderLog,
    remote: &crate::remote::Bucket,
    acked: &Acked,
    ground: Ground<'_>,
) -> Result<Checked, Violation> {
    let (cover, reused) = covers_with_reuse(model, recorder, ground)?;
    let (write_once_judged, write_once_excused) = write_once(model, recorder, ground)?;
    let held = replica_files(remote);
    let files = held.as_slice();
    let mut out = Checked {
        write_once_judged,
        write_once_excused,
        ..Checked::default()
    };
    let stale = paths::stale_files(recorder, &reused, files);
    let unshared = crate::restores::Restores::default();
    let judge = as_of::Judge {
        remote,
        files,
        model,
        cover: &cover,
        stale: &stale,
        staging: ground.staging,
        still_lost: ground.still_lost,
        damaged: ground.damaged,
        sent_twice: ground.sent_twice,
        taint: ground
            .taint
            .and_then(|taint| taint.span(recorder).map(|span| (taint, span))),
        nodes: std::cell::OnceCell::new(),
        past_older: std::cell::Cell::new(0),
        through_older: std::cell::Cell::default(),
        restores: ground.restores.unwrap_or(&unshared),
    };
    let oldest = files
        .iter()
        .filter(|f| contract::begins_at_one(f))
        .map(|f| f.key.range().max())
        .min();
    let reach = contract::Reach::over(files, |_| true);
    let newest = newest_of(files).map_or(0, Txid::get);
    for txid in (1..=newest).filter_map(Txid::new) {
        judge.txid(txid, &reach, oldest, &mut out)?;
    }
    if files.is_empty() {
        return match acked.binding(ground.lost) {
            Some(acked) => Err(Violation::LatestLostAck {
                acked: acked.get(),
                latest: None,
            }),
            None => Ok(out),
        };
    }
    let Some(latest) = judge.latest(&reach, newest_of(files), &mut out)? else {
        return Ok(out);
    };
    if let Some(acked) = acked.binding(ground.lost).filter(|a| *a > latest) {
        return Err(Violation::LatestLostAck {
            acked: acked.get(),
            latest: Some(latest.get()),
        });
    }
    out.latest = Some(latest);
    if let Some(staging) = ground.staging {
        let span = ground.taint.and_then(|taint| taint.span(recorder));
        out.stamps = as_of::stamps(recorder, staging, span)?;
    }
    if let Some(windows) = ground.retention {
        out.deletes = retention::deletes(recorder.events(), windows, ground.exempt)?;
    }
    judge.all(latest, &mut out)?;
    judge.paths(latest, &mut out)?;
    out.restores_past_older = judge.past_older.get();
    out.restores_through_older = judge.through_older.get();
    Ok(out)
}

/// The replica's files ascending by key, read from the store's own objects
/// ([`crate::remote::Bucket::stored`]) and never through the engine's listing code, so a
/// listing defect cannot also hide a file from the judges.
#[must_use]
pub fn replica_files(remote: &crate::remote::Bucket) -> Vec<FileInfo> {
    remote.stored()
}

/// The last transaction any of `files` covers.
#[must_use]
pub fn newest_of(files: &[FileInfo]) -> Option<Txid> {
    files.iter().map(|file| file.key.range().max()).max()
}

mod as_of;
mod levels;
pub mod lost_restore_points;
mod paths;
pub use paths::OlderHeld;
pub(crate) use paths::{older_held, restored_with};
mod reread;
mod retention;
mod witness;

pub use levels::{LevelPut, judge_level_put, judge_level_put_own};
pub use reread::{SecondReads, judge_rereads};
pub use retention::{DeletesJudged, Windows, deletes};
pub use witness::{Judged, judge_put};

#[cfg(test)]
mod tests;
