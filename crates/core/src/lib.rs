//! The replication engine and everything it decides, with no I/O of its own.
//!
//! Sans-IO: this crate names no runtime, spawns no thread, reads no clock and
//! opens no file. What it needs comes in through traits: the replica and the
//! local staging directory are both an [`ObjectStore`] (`lsr-store-s3`,
//! `lsr-store-fs`; `MemStore`, behind the `testing` feature, is the model they are tested against), SQLite
//! is a [`WalSource`], a [`PageSource`] and a [`Checkpointer`] (`lsr-sqlite`),
//! a restore writes into a [`DatabaseSink`] (`lsr_replica::local`), and time, waiting
//! and chance are [`Clock`], [`Sleeper`] and [`Entropy`].
//!
//! What is here:
//! - the replica's layout and the store contract (`layout`, `store`,
//!   `inventory`);
//! - reading a replica: the restore planner and executor and the verifier
//!   (`plan`, `restore`, `verify`);
//! - writing one: position recovery, the sync step, the checkpoint policy
//!   and protocol, uploads, compaction, snapshots and retention (`recover`,
//!   `sync`, `checkpoint`, `upload`, `compact`, `snapshot`, `maintain`);
//! - the [`Actor`] that runs those in one priority order, one unit of work a
//!   tick, and the closed set of faults with a policy each (`actor`, `fault`).

#![forbid(unsafe_code)]

mod actor;
mod app;
mod chain_tip;
mod checkpoint;
mod compact;
#[cfg(any(test, feature = "testing"))]
pub mod conformance;
mod counts;
mod created_at;
mod env;
mod failstop;
mod fault;
mod identity;
mod inventory;
mod layout;
mod ltx_read;
mod maintain;
#[cfg(any(test, feature = "testing"))]
mod mem;
#[cfg(any(test, feature = "testing"))]
pub mod needs;
mod pages;
mod plan;
mod position;
mod publish;
mod reach;
mod recover;
mod restore;
mod retry;
mod snapshot;
mod source;
#[cfg(feature = "testing")]
pub mod spec_view;
mod store;
#[cfg(test)]
mod stuck;
mod sync;
mod takeover;
mod upload;
mod verify;
mod witness;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the witness record's rules are judged by the model; the engine calls them once publishing, boot and upload are wired to it"
    )
)]
mod witness_record;

pub use actor::{
    Actor, ActorConfig, Degraded, Env, Event, FinalRetention, FinalSnapshot, FinalSnapshotFailure,
    MaintainedEvent, Phase, Task, Tick, Unfinished, Waits,
};
pub use app::{
    AppCheckpoint, AppCheckpointObserver, AppCheckpoints, SQLITE_AUTOCHECKPOINT, Watch, observe,
};
pub use checkpoint::{
    Blocked, CheckpointConfig, CheckpointFailed, CheckpointOutcome, CheckpointState,
    CheckpointTrigger, Checkpointed, Decision, LOCK_BUSY_WAIT, Observed, Staged, checkpoint,
    decide, lock_busy_wait,
};
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use compact::compact_staged;
pub use compact::{
    CompactError, Compacted, CompactionInputs, InputFault, InputsError, MAX_INPUTS, compact,
};
pub use counts::{CallTotals, WorkCounts};
pub use created_at::{
    MAX_AHEAD, Need, Resolve, ResolveError, Resolved, ResolvedCreatedAt, Step as CreatedAtStep,
    resolve, resolve_counted,
};
pub use env::{Clock, Entropy, Sleeper};
#[cfg(any(test, feature = "testing"))]
pub use env::{FakeClock, RecordingSleeper, SeededEntropy};
pub use failstop::{
    AppGate, Gate, IfReplicationStops, Lag, MaxUnreplicatedAge, Trip, WhyBlocked, blocks_writes,
    gate, trip,
};
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub use fault::reporting_bugs;
pub use fault::{
    Backoff, BugSite, Clamped, DegradedCause, Fault, MAX_BACKOFF, Next, OtherWriter, Policy,
    Response, Responses, STALLED_AFTER, SnapshotCause, SnapshotCauseKind, SnapshotCounts, Stall,
    StopCause, VERIFY, backoff_wait, policy, retry_wait,
};
pub use inventory::{Inventory, InventoryError, is_snapshot_start};
pub use layout::{
    CreatedAt, CreatedAtSource, Dating, FileInfo, FileKey, Level, ListedTime, NonZeroCreatedAt,
    ParseKeyError, RangeSide, Stamp, cmp_range, file_name, is_scratch_name, parse_file_name,
};
pub use maintain::{
    CompactJob, ConfigError, DeleteJob, Due, Interval, IntervalError, Job, JobError, L0Retention,
    MAX_DELETE, MaintainError, MaintainState, Maintenance, Outcome, RetentionHold, RetentionMode,
    Setting, SnapshotJob, due, run_delete,
};
#[cfg(any(test, feature = "testing"))]
pub use mem::record::{MemRecordFile, RecordFault};
#[cfg(any(test, feature = "testing"))]
pub use mem::{MemStore, MemUpload};
pub use pages::{Mismatch, PageChecksumTable};
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use plan::plan_reference;
pub use plan::{AsOfPlanner, ContiguousChain, KeyTarget, PlanOutcome, RestoreTarget, plan};
pub use position::{
    Continuity, LastPage, Position, ReachedEnd, ReadLockHold, SyncedOffset, SyncedThrough,
    WalFileLen,
};
pub use recover::{
    BootWal, FrameCheck, LastPageCheck, Miss, NewestStagedFile, PositionSource, Probes,
    RecoverEvent, Recovered, Verdict, WalView, recover_traced,
};
pub use restore::{
    AsOfInside, DatabaseSink, FileFault, MAX_ATTEMPTS, MAX_TAIL_PLANS, NoPlan, PublishFailure,
    PublishLeft, Replan, RestoreError, RestoreOptions, Restored, SinkOp, restore, restore_noting,
    restore_with,
};
#[cfg(any(test, feature = "testing"))]
pub use restore::{Database, MemPublishError, MemSink};
pub use retry::{
    Class, ListingExpired, RetryPolicy, RetryStats, Retrying, RetryingUpload, classify,
};
pub use snapshot::SnapshotFailed;
pub use source::{
    Barrier, CheckpointMode, CheckpointRun, Checkpointer, CommittedRead, PageSource, SourceError,
    WalSource,
};
#[cfg(any(test, feature = "testing"))]
pub use source::{
    CheckpointCall, CheckpointEffect, CheckpointScript, FakeCheckpointer, FakeDb, FakeWal, SourceOp,
};
pub use store::{
    Again, BatchKind, BoxFuture, CorruptCause, Denied, DynUpload, Flight, ListAt, Listing,
    ListingStalled, ObjectStore, Opened, PageLimit, PartNumber, ReadLen, ReadStream, Reread, Rest,
    RootLayout, RootRefusal, SPAN_TO_END, Seeing, Seen, StoreError, StoreOp, Upload, WriteMode,
    build_listing,
};
pub use sync::{PageFrom, Step, StepEnd, StepFailed, SyncConfig, Synced, clamp, sync_step};
pub use takeover::{TakeoverRecord, TakeoverRecordError};
#[doc(hidden)]
pub use upload::staged_past;
pub use upload::{Did, UploadConfig, UploadFailed, UploadPlan, UploadState, Uploaded, upload_next};
pub use verify::{
    Compared, Depth, Finding, LevelSummary, LivePages, MAX_FINDINGS, Report, Severity, Verified,
    VerifyError, verify, verify_against,
};
pub use witness::{Witnessed, Witnesses};
pub use witness_record::log::{RecordFile, RecordIoError};
