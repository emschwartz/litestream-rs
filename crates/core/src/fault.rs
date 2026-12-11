//! What the library cannot prevent, and what to do about each.
//!
//! [`Fault`] is closed: one variant per thing that can go wrong, each with a
//! policy from [`policy`], a single exhaustive match. The policy never depends
//! on state, so the simulator can assert it per variant, and a new variant
//! breaks the build here before it can be mishandled anywhere.
//!
//! Core runs no timer. A [`Policy::Retry`] says how long to wait ([`Backoff`],
//! [`backoff_wait`]); the actor that owns the clock does the waiting and the
//! state machine hands it a [`Next`].
//!
//! A [`Policy::Persistent`] fault is one that waiting alone is not expected to
//! fix: the store refusing access, a corrupt object, a damaged WAL, a failed
//! WAL sync, another writer.
//! What happens then is configuration, one field of [`Responses`] per
//! [`DegradedCause`] (`docs/PLAN.md`, the degraded-state section). [`Response::KeepTrying`]
//! puts the task that failed in a degraded state: it retries with the doubling
//! wait, capped at [`MAX_BACKOFF`] as Go's sync loop is, the other tasks keep
//! running, and every retry that fails is reported. [`Response::Stop`] stops
//! the whole engine for a person.
//! [`Responses::GO_LIKE`] (the default) keeps trying everywhere except on
//! another writer; [`Responses::STRICT`] stops on every cause.
//!
//! What keeping trying never does, whatever the configuration, follows from
//! the code rather than from a check of the response: the engine has one
//! replica and never writes anywhere else; a WAL frame reaches a staged file
//! only from a scan that verified it; and every snapshot first scans the whole
//! WAL to the committed end, so a WAL corrupt below that end fails the snapshot
//! before a database page is read. Two causes cannot be retried from the
//! state they left: a bug rebuilds the engine and boots again, and a replica
//! that went backwards is listed again and taken as it now is.
//!
//! A [`Policy::Retry`] fault that keeps failing one task is a degraded state too: at the
//! [`STALLED_AFTER`]th failure in a row the task is degraded as [`DegradedCause::Stalled`],
//! naming the fault, and it keeps retrying on the same wait. An upload tick that put files before it failed breaks the run: the failure is the first of a new one. A stall is not configurable and
//! never stops the engine; it exists so that health never says healthy while a full disk,
//! a refusing store or the application's readers keep replication from moving. A wait that
//! a maintenance level keeps does not stall: maintenance blocks no write's way to the replica.
//!
//! Two things are deliberately not faults. A clock that steps backwards is
//! reported as [`Clamped`]; engine time never goes back and keeps moving
//! (`actor::clock`). A power-loss WAL rewind is a snapshot
//! with cause [`SnapshotCause::LocalRewound`]: it is expected under
//! `synchronous=NORMAL`, and stopping would leave every later write unreplicated.

use std::io;
use std::num::NonZeroU32;
use std::time::Duration;

use lsr_ltx::{PageNo, PageSize, Timestamp, Txid};
use lsr_wal::{PageMapError, ReadPageError, WalError, WalOffset};

use crate::compact::CompactError;
use crate::created_at::ResolveError;
use crate::maintain::MaintainError;
use crate::source::SourceError;
use crate::store::{CorruptCause, Denied, ListingStalled, RootRefusal, StoreError};

/// The longest a retry waits (Go `DefaultSyncBackoffMax`).
pub const MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);

/// A fault the sync engine can meet. The doc on each names what happened; the
/// action is [`policy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The store failed in a way that may pass.
    StoreTransient,
    /// The store asked for slower requests, and maybe said for how long.
    StoreThrottled {
        /// The wait the store named.
        retry_after: Option<Duration>,
    },
    /// The store refuses access, or could not be reached securely.
    StoreDenied(Denied),
    /// An object we listed or staged is gone from the replica.
    RemoteObjectMissing,
    /// An upload's commit failed after the object may have become visible.
    UploadAmbiguous,
    /// The store refused an upload's bytes against their digest. That says nothing about the
    /// key, so nothing is deleted and the same key is written again
    /// (`docs/decisions/D280.md`).
    UploadChecksumMismatch,
    /// The store refused a request that retrying cannot fix and that is not an
    /// authorization failure.
    StoreRefused,
    /// A replica object is unusable as stored.
    RemoteCorrupt,
    /// The replica's bucket, used whole, cannot be used so. Answered as [`Self::RemoteCorrupt`];
    /// a variant of its own so the reason reaches a person.
    RootRefused(RootRefusal),
    /// The replica is ahead of this database mid-run: another writer.
    RemoteAheadOfLocal,
    /// The replica's newest file is a single-id file at the second id of a bridge this engine
    /// staged and has not sent, and it does not claim the WAL chain checksum the bridge records
    /// there: another writer's (`docs/decisions/D497.md`).
    BridgeIdTaken,
    /// A level 0 to 8 file this process put is listed at another length: another writer put
    /// over it. Go's uploads replace whatever the key holds, so one transaction then has two
    /// contents in the bucket, and a compaction must not take the replaced file as this
    /// engine's (`docs/decisions/D321.md`).
    OwnFileReplaced,
    /// The replica's newest transaction went backwards mid-run.
    RemoteRegressed,
    /// A staged level-0 file is missing or fails verification. Staged files
    /// are derived state: when a read on a later tick fails on the same file
    /// too (one failed read says nothing about the stored bytes), the engine
    /// deletes that file and every staged file after it, and the next file is
    /// a snapshot taking the first transaction the replica lacks, so the chain
    /// has no hole (the upload task mid-run; elsewhere the task retries and
    /// the next boot's pass finds it). At boot (`witness::scan`) recovery then
    /// judges the newest file left, and when the WAL continues from it the
    /// deleted range is staged again from the WAL instead.
    ///
    /// A file that tears this way was never acknowledged as staged: its
    /// commit had not returned. The filesystem store syncs a file before its
    /// rename and the directory after, so it cannot tear one at all. The
    /// simulator's power loss tears unsynced keys anyway, harsher than a real
    /// filesystem; the handling is right either way, since nothing the
    /// replica promised depends on the lost file.
    StagedLost,
    /// A disk the engine writes to is full: the database's, staging's, or a filesystem
    /// replica's.
    LocalDiskFull,
    /// A local read or write failed.
    LocalIo,
    /// The fsync of a staged file failed: encode and write it again.
    LocalFsyncFailed,
    /// The witness record has no room for the version a publish would send: nothing is sent
    /// until a proof (the store's answer to a put, a verified read, a merge proven over the
    /// level-0 files) frees a slot. It waits; it never evicts a witness.
    WitnessRecordFull,
    /// The engine's fsync of the WAL before staging (`WalSource::sync`) failed.
    /// Nothing is staged from the frames it covered, and the sync is tried again. The kernel
    /// may call the pages clean after reporting the failure once, so a later sync that
    /// succeeds does not prove the frames reached the disk; v1 goes on, as Go does, and a
    /// power loss then is answered by the boot's check of the database against what was
    /// staged (`docs/decisions/D173.md`).
    WalSyncFailed,
    /// SQLite is busy, or the wal-index is mid-update.
    SqliteBusy,
    /// A TRUNCATE checkpoint was refused before SQLite was asked: the application
    /// said its readers hold the WAL (or tracks none). Not `SqliteBusy`:
    /// no lock was contended, and it lasts as long as the readers do.
    ReadersHeld,
    /// A step that writes to the database (a checkpoint, the write barrier, the sequence bump)
    /// was not attempted: the replicator holds the application's writes (`crate::failstop`).
    /// A wait, not a failure: no application commit can grow the WAL meanwhile, so nothing
    /// is lost by waiting, and it is never counted, never stalls and never degrades the task.
    WritesHeld,
    /// The WAL moved behind the reader; the next recover classifies how.
    WalMoved,
    /// The wal-index names a committed end inside a transaction.
    WalIndexInconsistent,
    /// A WAL page changed between the scan and the read.
    WalChangedUnderRead,
    /// The database has no pages to snapshot yet.
    NothingToSnapshot,
    /// The read transaction could not be retaken.
    ReadTxLost,
    /// The database's page size is not the one its replica holds.
    PageSizeChanged {
        /// The replica's page size.
        was: PageSize,
        /// The database's page size now.
        now: PageSize,
    },
    /// A committed WAL frame fails its checksum or salt.
    WalCorruptBelowCommitted,
    /// The WAL file ends inside the committed region.
    WalTruncatedBelowCommitted,
    /// The WAL file was deleted under us.
    WalUnlinked,
    /// A database-file page is not what the page checksum table holds for it
    /// (`crate::pages`): something other than SQLite's backfill changed it.
    DatabasePageMismatch {
        /// The page.
        pgno: PageNo,
    },
    /// The replica's store cannot make a create-only write (an S3 provider without conditional
    /// writes): the level-0 upload published nothing, and from now on uploads replace as Go's
    /// do, with nothing to refuse another writer's file under the same key (D79).
    CreateOnlyUnsupported,
    /// The shutdown deadline arrived mid-work.
    ShutdownDeadline,
    /// A condition the code rules out, and where it was met. A property test
    /// asserts it never fires.
    Bug(BugSite),
}

/// Where a condition the code rules out was met: the invariant to look at
/// when [`Fault::Bug`] is ever reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BugSite {
    /// The transaction after the newest has no successor.
    TxidExhausted,
    /// The encoder refused a header or a page the writer laid out itself.
    Encode,
    /// A staged file had neither a WAL frame nor a page to name its end.
    StepWithoutPages,
    /// A snapshot's scan of the WAL disagrees with the position it was
    /// proven for.
    SnapshotScan,
    /// The checkpoint's uncapped sync step stopped at a cap.
    CappedCheckpointStep,
    /// An upload had bytes to send and no open upload to send them to.
    UploadNeverOpened,
    /// The checkpoint protocol was asked for a FULL checkpoint, which only the cure after a
    /// failed WAL sync runs, or for a backlog copy or a waiting PASSIVE, which only the protocol
    /// itself runs.
    FullCheckpointInProtocol,
    /// The decoder took no byte of a non-empty chunk.
    DecoderStalled,
    /// Compaction was planned with inputs it cannot take.
    CompactionInputs,
    /// A short maintenance pass planned a compaction whose output would not start at the
    /// transaction after the newest file of its level: the level would gain a hole.
    CompactionLeavesAHole,
    /// A file's created-at time was asked for twice in one resolve.
    CreatedAtRepeated,
    /// A WAL page was read back into a buffer of the wrong size.
    WalPageRead,
    /// The page map was fed out of the order one scan produces.
    PageMap,
    /// The witness record's capacity sizes no file: its constructor rules that out.
    WitnessRecordCapacity,
    /// A publish came before boot loaded the witness record.
    WitnessRecordUnloaded,
    /// A whole LTX file handed to a publish did not end with its file checksum.
    PublishedNoChecksum,
}

impl BugSite {
    /// The fault to report for a condition the code rules out.
    ///
    /// Release builds never panic here: the result is [`Fault::Bug`], which
    /// rebuilds the engine instead of killing the host (`panic = "abort"` hosts
    /// included). Debug and test builds panic at the caller's line, so the
    /// simulator and fuzzers stop on the first bad step rather than on a
    /// restore diff many operations later.
    #[must_use]
    #[track_caller]
    #[cfg_attr(
        debug_assertions,
        expect(clippy::panic, reason = "the debug half of the invariant tier")
    )]
    pub fn hit(self) -> Fault {
        #[cfg(debug_assertions)]
        if PANIC_ON_BUG.with(std::cell::Cell::get) {
            panic!("invariant violated: {self:?}");
        }
        Fault::Bug(self)
    }
}

#[cfg(debug_assertions)]
thread_local! {
    static PANIC_ON_BUG: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

/// Runs `f` with [`BugSite::hit`] reporting instead of panicking, on this
/// thread, so a test can provoke a bug deliberately and read the fault.
/// A no-op wrapper in release builds, where `hit` never panics.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn reporting_bugs<R>(f: impl FnOnce() -> R) -> R {
    #[cfg(debug_assertions)]
    let before = PANIC_ON_BUG.with(|flag| flag.replace(false));
    let out = f();
    #[cfg(debug_assertions)]
    PANIC_ON_BUG.with(|flag| flag.set(before));
    out
}

/// Whether the `verify` feature is on: expensive checks run only when it is.
/// A const rather than a `cfg` at each site, so the check always compiles.
pub const VERIFY: bool = cfg!(feature = "verify");

/// Returns `Err(BugSite::hit(site))` from the enclosing function when `cond`
/// is false: a panic in debug and test builds, [`Fault::Bug`] in release.
///
/// For invariants whose violation release must report. A cheap pre or
/// postcondition that release may ignore is a `debug_assert!`; a check too
/// expensive for release goes behind [`VERIFY`].
///
/// ```ignore
/// invariant!(map.commit() == Some(commit), BugSite::SnapshotScan);
/// ```
#[macro_export]
macro_rules! invariant {
    ($cond:expr, $site:expr $(,)?) => {
        if !$cond {
            return ::core::result::Result::Err($crate::BugSite::hit($site));
        }
    };
}

/// Why a snapshot is taken instead of continuing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotCause {
    /// There is no local position.
    FirstSync,
    /// At boot the replica is ahead of the local position; `local` is ours.
    BehindRemote {
        /// The local transaction id.
        local: Txid,
    },
    /// The newest staged file cannot be read.
    NewestStagedFileUnreadable,
    /// The WAL file is missing or its header is torn.
    WalMissing,
    /// The WAL restarted and continuity does not prove nothing was lost.
    GenerationChanged,
    /// The frame before the position does not verify, or the position is mid-transaction.
    PrevFrameMismatch,
    /// The last page covered differs from the WAL at the position.
    LastPageMismatch,
    /// Same generation, but the committed end or the file ends before the
    /// synced end: a local rewind, as after a power loss under `synchronous=NORMAL`.
    LocalRewound {
        /// The synced end.
        synced: WalOffset,
        /// The committed end read now.
        committed: WalOffset,
    },
    /// An operator asked.
    OperatorRequested,
    /// At boot, staged files the replica did not have yet were not vouched
    /// for by the live WAL (a staging backup put back, a file replaced, or a
    /// chain from a WAL generation that is gone), and the WAL could not
    /// regenerate them: they were deleted unpublished, and the snapshot
    /// holds their end state. Their restore points are given up.
    StagedUnverified {
        /// The first transaction deleted.
        from: Txid,
    },
    /// At boot, with a brand-new meta directory, the database is not the replica's state at its
    /// newest transaction `tip` but reads as that state plus commits the replica never got: it
    /// was written after the replica's newest file and holds at least half of that state's
    /// pages (`crate::identity`). Nothing local vouches for the replica's files, so the
    /// snapshot goes above them.
    AheadOfReplica {
        /// The replica's newest transaction.
        tip: Txid,
    },
}

/// A [`SnapshotCause`] without its payload: what a counter or a label names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SnapshotCauseKind {
    /// [`SnapshotCause::FirstSync`].
    FirstSync,
    /// [`SnapshotCause::BehindRemote`].
    BehindRemote,
    /// [`SnapshotCause::NewestStagedFileUnreadable`].
    NewestStagedFileUnreadable,
    /// [`SnapshotCause::WalMissing`].
    WalMissing,
    /// [`SnapshotCause::GenerationChanged`].
    GenerationChanged,
    /// [`SnapshotCause::PrevFrameMismatch`].
    PrevFrameMismatch,
    /// [`SnapshotCause::LastPageMismatch`].
    LastPageMismatch,
    /// [`SnapshotCause::LocalRewound`].
    LocalRewound,
    /// [`SnapshotCause::OperatorRequested`].
    OperatorRequested,
    /// [`SnapshotCause::StagedUnverified`].
    StagedUnverified,
    /// [`SnapshotCause::AheadOfReplica`].
    AheadOfReplica,
}

impl SnapshotCauseKind {
    /// Every kind, in declaration order.
    pub const ALL: [Self; 11] = [
        Self::FirstSync,
        Self::BehindRemote,
        Self::NewestStagedFileUnreadable,
        Self::WalMissing,
        Self::GenerationChanged,
        Self::PrevFrameMismatch,
        Self::LastPageMismatch,
        Self::LocalRewound,
        Self::OperatorRequested,
        Self::StagedUnverified,
        Self::AheadOfReplica,
    ];
}

impl From<&SnapshotCause> for SnapshotCauseKind {
    fn from(cause: &SnapshotCause) -> Self {
        match cause {
            SnapshotCause::FirstSync => Self::FirstSync,
            SnapshotCause::BehindRemote { .. } => Self::BehindRemote,
            SnapshotCause::NewestStagedFileUnreadable => Self::NewestStagedFileUnreadable,
            SnapshotCause::WalMissing => Self::WalMissing,
            SnapshotCause::GenerationChanged => Self::GenerationChanged,
            SnapshotCause::PrevFrameMismatch => Self::PrevFrameMismatch,
            SnapshotCause::LastPageMismatch => Self::LastPageMismatch,
            SnapshotCause::LocalRewound { .. } => Self::LocalRewound,
            SnapshotCause::OperatorRequested => Self::OperatorRequested,
            SnapshotCause::StagedUnverified { .. } => Self::StagedUnverified,
            SnapshotCause::AheadOfReplica { .. } => Self::AheadOfReplica,
        }
    }
}

/// Snapshots staged since the actor began, per cause. A snapshot uploads the
/// whole database and keeps it for the retention window, so a cause that
/// keeps counting up is a cost to alert on, and one with no fault behind it is
/// a defect.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotCounts {
    counts: [u64; SnapshotCauseKind::ALL.len()],
}

impl SnapshotCounts {
    /// No snapshot staged yet.
    pub const ZERO: Self = Self {
        counts: [0; SnapshotCauseKind::ALL.len()],
    };

    /// Snapshots staged for `kind`.
    #[must_use]
    pub fn get(&self, kind: SnapshotCauseKind) -> u64 {
        self.iter()
            .find_map(|(k, n)| (k == kind).then_some(n))
            .unwrap_or(0)
    }

    /// Every kind with its count, zeros included, in [`SnapshotCauseKind::ALL`] order.
    pub fn iter(&self) -> impl Iterator<Item = (SnapshotCauseKind, u64)> + '_ {
        SnapshotCauseKind::ALL.into_iter().zip(self.counts)
    }

    /// The sum over every cause.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.counts.iter().fold(0, |sum, n| sum.saturating_add(*n))
    }

    /// Counts one snapshot staged for `cause`.
    pub(crate) fn count(&mut self, cause: &SnapshotCause) {
        let kind = SnapshotCauseKind::from(cause);
        if let Some((_, n)) = SnapshotCauseKind::ALL
            .iter()
            .zip(self.counts.iter_mut())
            .find(|(k, _)| **k == kind)
        {
            *n = n.saturating_add(1);
        }
    }
}

/// Why the engine stopped and waits for a person: a [`DegradedCause`]
/// whose configured response is to stop, or a drain whose deadline passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopCause {
    /// The store refuses access, or could not be reached securely; the kind
    /// says what a person must fix.
    StoreDenied(Denied),
    /// The store refuses a request outright (not an access refusal).
    StoreRefused,
    /// A replica object is corrupt.
    RemoteCorrupt,
    /// The replica's bucket, used whole, cannot be used so; the reason is for a person.
    RootRefused(RootRefusal),
    /// Another writer replicates into this replica.
    OtherWriter,
    /// The replica went backwards.
    RemoteRegressed,
    /// A committed WAL frame is corrupt.
    WalCorrupt,
    /// The WAL is truncated below its committed end.
    WalTruncated,
    /// The WAL file is gone.
    WalUnlinked,
    /// The engine's fsync of the WAL failed.
    WalSyncFailed,
    /// The database's page size is not the one its replica holds. A replica
    /// prefix holds one page size, as Go's does (it reads the size once,
    /// `db.go:1191`, and its compactor refuses mixed sizes,
    /// `ltx/compactor.go:122`); the way out is a new prefix, and the old one
    /// keeps every state up to the change.
    PageSizeChanged {
        /// The replica's page size.
        was: PageSize,
        /// The database's page size now.
        now: PageSize,
    },
    /// A database-file page is not what the page checksum table holds.
    DatabasePageMismatch {
        /// The page.
        pgno: PageNo,
    },
    /// The replica's store cannot make a create-only write, and the response is to stop.
    ConditionalWritesUnsupported,
    /// The shutdown deadline arrived.
    Shutdown,
    /// A bug in this program.
    Bug,
}

/// A failure that waiting alone is not expected to fix. The configured
/// [`Responses`] say whether the engine keeps trying or stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DegradedCause {
    /// The store refuses access, or could not be reached securely; the kind
    /// says what a person must fix.
    StoreDenied(Denied),
    /// The store refuses a request outright (not an access refusal).
    StoreRefused,
    /// A replica object is corrupt.
    RemoteCorrupt,
    /// The replica's bucket, used whole, cannot be used so; the reason is for a person.
    RootRefused(RootRefusal),
    /// Another writer replicates into this replica.
    OtherWriter,
    /// The replica went backwards.
    RemoteRegressed,
    /// A committed WAL frame is corrupt.
    WalCorrupt,
    /// The WAL is truncated below its committed end.
    WalTruncated,
    /// The WAL file is gone.
    WalUnlinked,
    /// The engine's fsync of the WAL failed.
    WalSyncFailed,
    /// The database's page size is not the one its replica holds.
    PageSizeChanged {
        /// The replica's page size.
        was: PageSize,
        /// The database's page size now.
        now: PageSize,
    },
    /// A database-file page is not what the page checksum table holds.
    DatabasePageMismatch {
        /// The page.
        pgno: PageNo,
    },
    /// The replica's store cannot make a create-only write: uploads replace, as Go's do, and a
    /// second writer under the same key is no longer refused by the bucket. Stands until the
    /// process restarts, whatever succeeds after it (D79).
    ConditionalWritesUnsupported,
    /// The pending staged files hold as many upload tokens as allowed (4,096,
    /// `crate::witness`): the sync step stages nothing, and new commits stay in the WAL until
    /// uploads drain the backlog below the cap. Never configurable and never a stop: a report on
    /// the sync task that ends by itself (`docs/decisions/D403.md`).
    PendingCapReached,
    /// A transaction after the newest snapshot that no file of the replica covers (a file was
    /// deleted or expired from outside, which `lsr` never does: its uploads are ordered and
    /// confirmed): a restore of the latest state refuses with a gap until the next snapshot.
    /// Report only, on the maintenance task: no repair, no retry, never configurable and never a
    /// stop. It ends when a whole listing shows no hole, as the next snapshot makes it
    /// (`docs/decisions/D423.md`).
    ReplicaHole,
    /// A bug in this program.
    Bug,
    /// A fault whose policy is to retry failed [`STALLED_AFTER`] times in a row on one task:
    /// waiting was expected to fix it and has not. Never configurable and never a stop (the
    /// fault is the kind that passes); the task keeps retrying, and health says why.
    Stalled(Stall),
}

/// How many failures in a row of a retried fault, on one task, make the task degraded
/// ([`DegradedCause::Stalled`]). With the doubling wait from Go's one-second interval the
/// eighth failure comes about two minutes after the first.
pub const STALLED_AFTER: NonZeroU32 = match NonZeroU32::new(8) {
    Some(n) => n,
    None => NonZeroU32::MIN,
};

/// A fault whose policy is to retry, as the cause of a stalled task: one variant per such
/// [`Fault`], so a new retried fault does not build until it is named here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stall {
    /// [`Fault::StoreTransient`].
    StoreTransient,
    /// [`Fault::StoreThrottled`].
    StoreThrottled,
    /// [`Fault::RemoteObjectMissing`].
    RemoteObjectMissing,
    /// [`Fault::UploadAmbiguous`].
    UploadAmbiguous,
    /// [`Fault::UploadChecksumMismatch`].
    UploadChecksumMismatch,
    /// [`Fault::StagedLost`].
    StagedLost,
    /// [`Fault::LocalDiskFull`].
    LocalDiskFull,
    /// [`Fault::LocalIo`].
    LocalIo,
    /// [`Fault::LocalFsyncFailed`].
    LocalFsyncFailed,
    /// [`Fault::WitnessRecordFull`].
    WitnessRecordFull,
    /// [`Fault::SqliteBusy`].
    SqliteBusy,
    /// [`Fault::ReadersHeld`], or TRUNCATE checkpoints that SQLite ran and reported blocked or
    /// that a reader held back (`CheckpointOutcome::HeldBack`).
    ReadersHeld,
    /// [`Fault::WalMoved`].
    WalMoved,
    /// [`Fault::WalIndexInconsistent`].
    WalIndexInconsistent,
    /// [`Fault::WalChangedUnderRead`].
    WalChangedUnderRead,
    /// [`Fault::NothingToSnapshot`].
    NothingToSnapshot,
    /// [`Fault::ReadTxLost`].
    ReadTxLost,
}

impl Stall {
    /// The stall a retried fault becomes; `None` for a fault whose policy is not to retry.
    #[must_use]
    pub const fn of(fault: &Fault) -> Option<Self> {
        match fault {
            Fault::StoreTransient => Some(Self::StoreTransient),
            Fault::StoreThrottled { .. } => Some(Self::StoreThrottled),
            Fault::RemoteObjectMissing => Some(Self::RemoteObjectMissing),
            Fault::UploadAmbiguous => Some(Self::UploadAmbiguous),
            Fault::UploadChecksumMismatch => Some(Self::UploadChecksumMismatch),
            Fault::StagedLost => Some(Self::StagedLost),
            Fault::LocalDiskFull => Some(Self::LocalDiskFull),
            Fault::LocalIo => Some(Self::LocalIo),
            Fault::LocalFsyncFailed => Some(Self::LocalFsyncFailed),
            Fault::WitnessRecordFull => Some(Self::WitnessRecordFull),
            Fault::SqliteBusy => Some(Self::SqliteBusy),
            Fault::ReadersHeld => Some(Self::ReadersHeld),
            Fault::WalMoved => Some(Self::WalMoved),
            Fault::WalIndexInconsistent => Some(Self::WalIndexInconsistent),
            Fault::WalChangedUnderRead => Some(Self::WalChangedUnderRead),
            Fault::NothingToSnapshot => Some(Self::NothingToSnapshot),
            Fault::ReadTxLost => Some(Self::ReadTxLost),
            Fault::WritesHeld
            | Fault::StoreDenied(_)
            | Fault::StoreRefused
            | Fault::RemoteCorrupt
            | Fault::RootRefused(_)
            | Fault::RemoteAheadOfLocal
            | Fault::BridgeIdTaken
            | Fault::OwnFileReplaced
            | Fault::RemoteRegressed
            | Fault::PageSizeChanged { .. }
            | Fault::WalCorruptBelowCommitted
            | Fault::WalTruncatedBelowCommitted
            | Fault::WalUnlinked
            | Fault::WalSyncFailed
            | Fault::DatabasePageMismatch { .. }
            | Fault::CreateOnlyUnsupported
            | Fault::ShutdownDeadline
            | Fault::Bug(_) => None,
        }
    }
}

impl DegradedCause {
    /// The persistent cause behind a stop cause; `None` for the one stop that
    /// is not configurable, the end of a drain.
    #[must_use]
    pub const fn of(cause: StopCause) -> Option<Self> {
        match cause {
            StopCause::StoreDenied(why) => Some(Self::StoreDenied(why)),
            StopCause::StoreRefused => Some(Self::StoreRefused),
            StopCause::RemoteCorrupt => Some(Self::RemoteCorrupt),
            StopCause::RootRefused(why) => Some(Self::RootRefused(why)),
            StopCause::OtherWriter => Some(Self::OtherWriter),
            StopCause::RemoteRegressed => Some(Self::RemoteRegressed),
            StopCause::WalCorrupt => Some(Self::WalCorrupt),
            StopCause::WalTruncated => Some(Self::WalTruncated),
            StopCause::WalUnlinked => Some(Self::WalUnlinked),
            StopCause::WalSyncFailed => Some(Self::WalSyncFailed),
            StopCause::PageSizeChanged { was, now } => Some(Self::PageSizeChanged { was, now }),
            StopCause::DatabasePageMismatch { pgno } => Some(Self::DatabasePageMismatch { pgno }),
            StopCause::ConditionalWritesUnsupported => Some(Self::ConditionalWritesUnsupported),
            StopCause::Bug => Some(Self::Bug),
            StopCause::Shutdown => None,
        }
    }

    /// Why the replica's bucket was refused, when that is the cause: its text tells a person what
    /// to do.
    #[must_use]
    pub const fn refusal(self) -> Option<RootRefusal> {
        if let Self::RootRefused(why) = self {
            Some(why)
        } else {
            None
        }
    }

    /// The stop this cause makes when its response is to stop; `None` for a stall, which
    /// never stops the engine.
    #[must_use]
    pub const fn stop(self) -> Option<StopCause> {
        Some(match self {
            Self::StoreDenied(why) => StopCause::StoreDenied(why),
            Self::StoreRefused => StopCause::StoreRefused,
            Self::RemoteCorrupt => StopCause::RemoteCorrupt,
            Self::RootRefused(why) => StopCause::RootRefused(why),
            Self::OtherWriter => StopCause::OtherWriter,
            Self::RemoteRegressed => StopCause::RemoteRegressed,
            Self::WalCorrupt => StopCause::WalCorrupt,
            Self::WalTruncated => StopCause::WalTruncated,
            Self::WalUnlinked => StopCause::WalUnlinked,
            Self::WalSyncFailed => StopCause::WalSyncFailed,
            Self::PageSizeChanged { was, now } => StopCause::PageSizeChanged { was, now },
            Self::DatabasePageMismatch { pgno } => StopCause::DatabasePageMismatch { pgno },
            Self::ConditionalWritesUnsupported => StopCause::ConditionalWritesUnsupported,
            Self::Bug => StopCause::Bug,
            Self::Stalled(_) | Self::PendingCapReached | Self::ReplicaHole => return None,
        })
    }
}

/// What the engine does about one [`DegradedCause`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Response {
    /// The task that failed is degraded and retries with the capped doubling
    /// wait; the other tasks keep running.
    KeepTrying,
    /// The engine stops until a person restarts it.
    Stop,
}

/// What the engine does when the replica holds another writer's files.
/// Its own type: continuing damages the history, so it cannot be set by
/// copying another cause's [`Response`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtherWriter {
    /// The engine stops: no upload, no compaction, no delete.
    Stop,
    /// The engine boots again and snapshots after the other writer's newest
    /// transaction, so the replica's one history interleaves two databases,
    /// and retention may delete the other writer's files.
    ContinueAndInterleaveHistories,
}

/// The response to each persistent cause: one named field per cause, never a
/// map, so a new cause does not build until every preset names its response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Responses {
    /// The store does not accept the credentials.
    pub credentials: Response,
    /// A policy refuses a request the credentials are accepted for.
    pub permission_denied: Response,
    /// The host clock is too far from the store's.
    pub clock_skew: Response,
    /// The bucket does not exist.
    pub bucket_missing: Response,
    /// The TLS handshake or certificate check failed.
    pub tls: Response,
    /// The store refuses a request outright.
    pub store_refused: Response,
    /// A replica object is corrupt.
    pub remote_corrupt: Response,
    /// The replica went backwards. Keeping trying lists the replica again and
    /// continues from what it now holds.
    pub remote_regressed: Response,
    /// A committed WAL frame is corrupt. Keeping trying rescans: nothing is
    /// staged until the frame verifies or the WAL starts a new generation.
    pub wal_corrupt: Response,
    /// The WAL is truncated below its committed end.
    pub wal_truncated: Response,
    /// The WAL file was deleted.
    pub wal_unlinked: Response,
    /// The engine's fsync of the WAL failed. Keeping trying (the default, as Go, which never
    /// syncs the WAL) reports `wal_sync_failed` and syncs again on the next try: nothing is
    /// staged from frames the failed sync covered until a sync succeeds, and nothing is
    /// remembered across a restart (`docs/decisions/D173.md`).
    pub wal_sync_failed: Response,
    /// The database's page size is not the replica's. Keeping trying never
    /// writes the new size: the way out is a restart onto a new prefix.
    pub page_size_changed: Response,
    /// A database-file page differs from the page checksum table. Keeping
    /// trying ships the page as the file holds it (the database the application
    /// serves), keeps the task degraded and retention pinned until a verified
    /// WAL frame rewrites the page or an operator accepts it.
    pub database_page_mismatch: Response,
    /// The replica's store cannot make a create-only write. Keeping trying uploads by replacing,
    /// as Go does, with the upload task degraded until the process restarts (D79).
    pub conditional_writes_unsupported: Response,
    /// A condition the code rules out happened. Keeping trying rebuilds the
    /// engine and boots again after the wait; it never continues from the
    /// state the failure left.
    pub bug: Response,
    /// Another writer replicates into this replica.
    pub other_writer: OtherWriter,
}

impl Responses {
    /// Go's behaviour (the default): keep trying on every cause, stop on
    /// another writer.
    pub const GO_LIKE: Self = Self::all(Response::KeepTrying);

    /// Stop on every cause.
    pub const STRICT: Self = Self::all(Response::Stop);

    /// `response` for every cause but the other writer, which always stops; the one place
    /// that names every field, so a new cause does not build until it is named.
    const fn all(response: Response) -> Self {
        Self {
            credentials: response,
            permission_denied: response,
            clock_skew: response,
            bucket_missing: response,
            tls: response,
            store_refused: response,
            remote_corrupt: response,
            remote_regressed: response,
            wal_corrupt: response,
            wal_truncated: response,
            wal_unlinked: response,
            wal_sync_failed: response,
            page_size_changed: response,
            database_page_mismatch: response,
            conditional_writes_unsupported: response,
            bug: response,
            other_writer: OtherWriter::Stop,
        }
    }

    /// Whether `cause` stops the engine. A stall never does.
    #[must_use]
    pub const fn stops(&self, cause: DegradedCause) -> bool {
        match self.action(cause) {
            Action::Stop => true,
            Action::Retry | Action::Relist | Action::Rebuild => false,
        }
    }

    /// The response to one kind of access refusal.
    const fn denied(&self, why: Denied) -> Response {
        match why {
            Denied::Credentials => self.credentials,
            Denied::Permission => self.permission_denied,
            Denied::ClockSkew => self.clock_skew,
            Denied::BucketMissing => self.bucket_missing,
            Denied::Tls => self.tls,
        }
    }

    /// What the actor does about `cause`.
    pub(crate) const fn action(&self, cause: DegradedCause) -> Action {
        let response = match cause {
            DegradedCause::StoreDenied(why) => self.denied(why),
            DegradedCause::StoreRefused => self.store_refused,
            DegradedCause::RemoteCorrupt | DegradedCause::RootRefused(_) => self.remote_corrupt,
            DegradedCause::WalCorrupt => self.wal_corrupt,
            DegradedCause::WalTruncated => self.wal_truncated,
            DegradedCause::WalUnlinked => self.wal_unlinked,
            DegradedCause::WalSyncFailed => self.wal_sync_failed,
            DegradedCause::PageSizeChanged { .. } => self.page_size_changed,
            DegradedCause::DatabasePageMismatch { .. } => self.database_page_mismatch,
            DegradedCause::ConditionalWritesUnsupported => self.conditional_writes_unsupported,
            DegradedCause::Stalled(_)
            | DegradedCause::PendingCapReached
            | DegradedCause::ReplicaHole => return Action::Retry,
            DegradedCause::RemoteRegressed => {
                return match self.remote_regressed {
                    Response::KeepTrying => Action::Relist,
                    Response::Stop => Action::Stop,
                };
            }
            DegradedCause::Bug => {
                return match self.bug {
                    Response::KeepTrying => Action::Rebuild,
                    Response::Stop => Action::Stop,
                };
            }
            DegradedCause::OtherWriter => {
                return match self.other_writer {
                    OtherWriter::ContinueAndInterleaveHistories => Action::Rebuild,
                    OtherWriter::Stop => Action::Stop,
                };
            }
        };
        match response {
            Response::KeepTrying => Action::Retry,
            Response::Stop => Action::Stop,
        }
    }
}

impl Default for Responses {
    fn default() -> Self {
        Self::GO_LIKE
    }
}

/// What the actor does about a persistent cause, from its [`Response`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Degrade the task and retry the same step after the wait.
    Retry,
    /// Degrade the upload task, forget what the replica was known to hold,
    /// and list it again after the wait.
    Relist,
    /// Degrade the sync task, drop every piece of engine state, and boot
    /// again after the wait.
    Rebuild,
    /// Stop the engine.
    Stop,
}

/// How long to wait before a retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backoff {
    /// [`retry_wait`] from the attempt count.
    Doubling,
    /// A wait the store named: the retry waits at least this long, and at
    /// least the doubling one ([`backoff_wait`]).
    After(Duration),
}

/// What to do about a [`Fault`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// Try again after a wait.
    Retry(Backoff),
    /// Keep trying in a degraded state, or stop: the configured [`Responses`]
    /// for this cause decide.
    Persistent(DegradedCause),
    /// Stop: a drain's deadline passed with work left. Not configurable.
    Shutdown,
    /// Wait without counting a failure, until writes are allowed again: the task never
    /// stalls or degrades for it ([`Fault::WritesHeld`]).
    Wait,
}

/// The action for a fault. Total and pure.
#[must_use]
pub const fn policy(fault: &Fault) -> Policy {
    match fault {
        Fault::StoreThrottled {
            retry_after: Some(wait),
        } => Policy::Retry(Backoff::After(*wait)),
        Fault::StoreThrottled { retry_after: None }
        | Fault::StoreTransient
        | Fault::RemoteObjectMissing
        | Fault::UploadAmbiguous
        | Fault::UploadChecksumMismatch
        | Fault::LocalDiskFull
        | Fault::LocalIo
        | Fault::LocalFsyncFailed
        | Fault::WitnessRecordFull
        | Fault::SqliteBusy
        | Fault::ReadersHeld
        | Fault::WalMoved
        | Fault::WalIndexInconsistent
        | Fault::WalChangedUnderRead
        | Fault::NothingToSnapshot
        | Fault::StagedLost
        | Fault::ReadTxLost => Policy::Retry(Backoff::Doubling),
        Fault::PageSizeChanged { was, now } => Policy::Persistent(DegradedCause::PageSizeChanged {
            was: *was,
            now: *now,
        }),
        Fault::StoreDenied(why) => Policy::Persistent(DegradedCause::StoreDenied(*why)),
        Fault::StoreRefused => Policy::Persistent(DegradedCause::StoreRefused),
        Fault::RemoteCorrupt => Policy::Persistent(DegradedCause::RemoteCorrupt),
        Fault::RootRefused(why) => Policy::Persistent(DegradedCause::RootRefused(*why)),
        Fault::RemoteAheadOfLocal | Fault::BridgeIdTaken | Fault::OwnFileReplaced => {
            Policy::Persistent(DegradedCause::OtherWriter)
        }
        Fault::RemoteRegressed => Policy::Persistent(DegradedCause::RemoteRegressed),
        Fault::WalCorruptBelowCommitted => Policy::Persistent(DegradedCause::WalCorrupt),
        Fault::WalTruncatedBelowCommitted => Policy::Persistent(DegradedCause::WalTruncated),
        Fault::WalUnlinked => Policy::Persistent(DegradedCause::WalUnlinked),
        Fault::WalSyncFailed => Policy::Persistent(DegradedCause::WalSyncFailed),
        Fault::DatabasePageMismatch { pgno } => {
            Policy::Persistent(DegradedCause::DatabasePageMismatch { pgno: *pgno })
        }
        Fault::CreateOnlyUnsupported => {
            Policy::Persistent(DegradedCause::ConditionalWritesUnsupported)
        }
        Fault::ShutdownDeadline => Policy::Shutdown,
        Fault::WritesHeld => Policy::Wait,
        Fault::Bug(_) => Policy::Persistent(DegradedCause::Bug),
    }
}

/// `interval * 2^(attempt - 1)`, at most [`MAX_BACKOFF`] (Go `replica.go:449-457`).
/// No jitter, as in Go: one actor retries one thing.
#[must_use]
pub fn retry_wait(attempt: NonZeroU32, interval: Duration) -> Duration {
    let doublings = attempt.get().saturating_sub(1);
    1u32.checked_shl(doublings)
        .and_then(|factor| interval.checked_mul(factor))
        .map_or(MAX_BACKOFF, |wait| wait.min(MAX_BACKOFF))
}

/// The wait before retry `attempt`: the later of the doubling
/// [`retry_wait`] and the store's named wait, never shorter than either. The
/// one throttle rule: every actor task and every `MaintainState` level waits
/// this long. The count, not the last wait, drives the doubling.
#[must_use]
pub fn backoff_wait(backoff: Backoff, attempt: NonZeroU32, interval: Duration) -> Duration {
    let doubling = retry_wait(attempt, interval);
    match backoff {
        Backoff::Doubling => doubling,
        Backoff::After(named) => doubling.max(named),
    }
}

impl Fault {
    /// An error from the replica's store.
    ///
    /// `NotFound` is `RemoteObjectMissing` whatever was being done: the answer
    /// is the same (list again, trust the listing).
    #[must_use]
    fn from_remote(err: &StoreError) -> Self {
        match err {
            // A filesystem replica out of room: the operator frees space, as for staging and
            // as Go's `no space left on device` asks, whichever disk it is.
            StoreError::Transient {
                kind: io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded,
                ..
            } => Self::LocalDiskFull,
            StoreError::Transient { .. } => Self::StoreTransient,
            StoreError::Throttled { retry_after, .. } => Self::StoreThrottled {
                retry_after: retry_after.filter(|wait| !wait.is_zero()),
            },
            StoreError::Denied { why, .. } => Self::StoreDenied(*why),
            // Retrying the same object cannot help, and a person must act on it: the object is
            // over the store's limit, which only a smaller replica or another store fixes.
            StoreError::Refused { .. } | StoreError::ObjectTooLarge { .. } => Self::StoreRefused,
            StoreError::NotFound { .. } => Self::RemoteObjectMissing,
            // The uploader reads the object back before it gets here; anywhere
            // else the key holds something the caller did not expect: list.
            StoreError::AlreadyExists { .. } => Self::UploadAmbiguous,
            StoreError::ScratchExhausted { .. } => Self::LocalDiskFull,
            StoreError::CreateOnlyUnsupported { .. } => Self::CreateOnlyUnsupported,
            StoreError::Corrupt { cause, .. } => match cause {
                CorruptCause::CommitSizeMismatch { .. }
                | CorruptCause::PartCountMismatch { .. } => Self::UploadAmbiguous,
                CorruptCause::ChecksumMismatch { .. } => Self::UploadChecksumMismatch,
                CorruptCause::NotARegularFile
                | CorruptCause::TimestampOutOfRange
                | CorruptCause::BadCreatedAt => Self::RemoteCorrupt,
            },
            StoreError::RootRefused { why } => Self::RootRefused(*why),
        }
    }

    /// An error from the staging store, a local directory nothing else writes.
    ///
    /// The same error means something else here. A missing or unusable staged
    /// file is lost, not a relist. A write whose stored size differs is the
    /// torn write to encode again. A permission error retries, so an operator
    /// can fix the directory without a restart. A write the disk or a quota
    /// has no room for is a full disk, whatever the store calls it.
    #[must_use]
    const fn from_staging(err: &StoreError) -> Self {
        match err {
            StoreError::Transient {
                kind: io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded,
                ..
            } => Self::LocalDiskFull,
            StoreError::Transient { .. }
            | StoreError::Throttled { .. }
            | StoreError::Denied { .. }
            | StoreError::AlreadyExists { .. }
            | StoreError::CreateOnlyUnsupported { .. }
            | StoreError::ObjectTooLarge { .. }
            | StoreError::Refused { .. } => Self::LocalIo,
            StoreError::NotFound { .. } => Self::StagedLost,
            StoreError::ScratchExhausted { .. } => Self::LocalDiskFull,
            StoreError::Corrupt { cause, .. } => match cause {
                CorruptCause::CommitSizeMismatch { .. }
                | CorruptCause::ChecksumMismatch { .. }
                | CorruptCause::PartCountMismatch { .. } => Self::LocalFsyncFailed,
                CorruptCause::NotARegularFile
                | CorruptCause::TimestampOutOfRange
                | CorruptCause::BadCreatedAt => Self::StagedLost,
            },
            // Only a bucket answers this; a staging directory never does.
            StoreError::RootRefused { .. } => Self::StagedLost,
        }
    }

    /// A staging listing whose cursor does not advance. The local store is
    /// misbehaving, so this is [`Self::LocalIo`]: retried with backoff and
    /// reported degraded, never [`Self::StagedLost`], which would delete
    /// staged files that may be sound.
    #[must_use]
    pub const fn from_staging_listing(_stalled: ListingStalled) -> Self {
        Self::LocalIo
    }

    /// A WAL scan error. Go turns every bad frame into end of file
    /// (`wal_reader.go:180-182`, `191-193`), so a corrupt committed frame looks
    /// like the end of the WAL there; here it is a persistent fault, and
    /// nothing past it is staged.
    #[must_use]
    pub fn from_wal(err: WalError) -> Self {
        match err {
            WalError::CorruptBelowCommitted { .. } => Self::WalCorruptBelowCommitted,
            WalError::TruncatedBelowCommitted { .. } => Self::WalTruncatedBelowCommitted,
            WalError::Restarted { .. } | WalError::CursorPastEnd { .. } => Self::WalMoved,
            WalError::PageSizeMismatch { expected, found } => Self::PageSizeChanged {
                was: found,
                now: expected,
            },
            WalError::EndNotAtCommit { .. } => Self::WalIndexInconsistent,
            WalError::TooManyFrames | WalError::Io(_) => Self::LocalIo,
        }
    }

    /// A page re-read error. A changed page is never encoded; the step rescans.
    #[must_use]
    pub fn from_read_page(err: ReadPageError) -> Self {
        match err {
            ReadPageError::Io(_) => Self::LocalIo,
            ReadPageError::ChangedSinceScan { .. } => Self::WalChangedUnderRead,
            ReadPageError::Truncated { .. } => Self::WalTruncatedBelowCommitted,
            ReadPageError::BufferSize { .. } | ReadPageError::PageSizeMismatch { .. } => {
                Self::Bug(BugSite::WalPageRead)
            }
        }
    }

    /// A page map error. The step feeds the map from one scan, so every one is a bug.
    #[must_use]
    pub const fn from_page_map(err: PageMapError) -> Self {
        match err {
            PageMapError::PageSizeMismatch { .. }
            | PageMapError::NotAfterEnd { .. }
            | PageMapError::Gap { .. }
            | PageMapError::Generation { .. } => Self::Bug(BugSite::PageMap),
        }
    }

    /// A source error. A short database page read is retried as local I/O:
    /// the file may be mid-truncate.
    #[must_use]
    pub const fn from_source(err: SourceError) -> Self {
        match err {
            SourceError::Io(_) | SourceError::Short { .. } => Self::LocalIo,
            SourceError::DiskFull => Self::LocalDiskFull,
            SourceError::FsyncFailed => Self::WalSyncFailed,
            SourceError::Busy => Self::SqliteBusy,
            SourceError::ReadersHeld => Self::ReadersHeld,
            SourceError::WritesHeld => Self::WritesHeld,
            SourceError::Unlinked => Self::WalUnlinked,
            SourceError::ReadTxLost => Self::ReadTxLost,
        }
    }

    /// An error from compaction.
    #[must_use]
    pub(crate) fn from_compact(err: &CompactError) -> Self {
        match err {
            CompactError::InputVanished { .. } => Self::RemoteObjectMissing,
            CompactError::InputReplaced { .. } => Self::OwnFileReplaced,
            CompactError::Source(err) | CompactError::Dest(err) => Self::from_remote(err),
            CompactError::Local(err) => Self::from_staging(err),
            CompactError::Input { .. } | CompactError::Encode(_) => Self::RemoteCorrupt,
            CompactError::Inputs(_) | CompactError::SnapshotLevel { .. } => {
                Self::Bug(BugSite::CompactionInputs)
            }
            CompactError::Unwitnessed(fault) | CompactError::Bug(fault) => *fault,
        }
    }

    /// Whether a failed snapshot left an object of its own under its key: the store answered
    /// the commit with a size, or a number of parts, that is not the one sent. A checksum refusal is no such proof
    /// (`docs/decisions/D280.md`): the key may hold an earlier attempt's snapshot.
    #[must_use]
    pub(crate) const fn leaves_bad_snapshot(self) -> bool {
        match self {
            Self::UploadAmbiguous => true,
            Self::UploadChecksumMismatch
            | Self::StoreTransient
            | Self::StoreThrottled { .. }
            | Self::StoreDenied(_)
            | Self::RemoteObjectMissing
            | Self::StoreRefused
            | Self::RemoteCorrupt
            | Self::RootRefused(_)
            | Self::RemoteAheadOfLocal
            | Self::BridgeIdTaken
            | Self::OwnFileReplaced
            | Self::RemoteRegressed
            | Self::StagedLost
            | Self::LocalDiskFull
            | Self::LocalIo
            | Self::LocalFsyncFailed
            | Self::WitnessRecordFull
            | Self::WalSyncFailed
            | Self::SqliteBusy
            | Self::ReadersHeld
            | Self::WritesHeld
            | Self::WalMoved
            | Self::WalIndexInconsistent
            | Self::WalChangedUnderRead
            | Self::NothingToSnapshot
            | Self::ReadTxLost
            | Self::PageSizeChanged { .. }
            | Self::WalCorruptBelowCommitted
            | Self::WalTruncatedBelowCommitted
            | Self::WalUnlinked
            | Self::DatabasePageMismatch { .. }
            | Self::CreateOnlyUnsupported
            | Self::ShutdownDeadline
            | Self::Bug(_) => false,
        }
    }

    /// An error resolving a file's created-at time.
    #[must_use]
    pub(crate) fn from_created_at(err: &ResolveError) -> Self {
        match err {
            ResolveError::Store(err) => Self::from_remote(err),
            ResolveError::Repeated { .. } => Self::Bug(BugSite::CreatedAtRepeated),
        }
    }

    /// An error from a maintenance step.
    #[must_use]
    pub(crate) fn from_maintain(err: &MaintainError) -> Self {
        match err {
            MaintainError::Compact(err) | MaintainError::OutputDistrusted { source: err, .. } => {
                Self::from_compact(err)
            }
            MaintainError::Delete(err) => Self::from_remote(err),
        }
    }
}

/// What the actor does after a step. A store may wake the step's waker sooner than this
/// says, when a part of the upload in flight ends: the driver steps then too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// Step again immediately.
    Now,
    /// Step again at this time.
    At(Timestamp),
    /// Step when the WAL changes.
    OnWalChange,
}

/// A checkpoint gate: when the decision may be asked again ([`crate::after_checkpoint`]'s
/// wake). `Now` asks on any tick, `At` from that time on, `OnWalChange` after the next sync
/// that stages a file.
impl Next {
    pub(crate) fn open(self, now: Timestamp) -> bool {
        match self {
            Self::Now => true,
            Self::At(at) => now >= at,
            Self::OnWalChange => false,
        }
    }

    pub(crate) const fn until(self) -> Option<Timestamp> {
        match self {
            Self::At(at) => Some(at),
            Self::Now | Self::OnWalChange => None,
        }
    }

    /// A passed `At` is open: the decision is asked on this tick.
    pub(crate) fn expire(self, now: Timestamp) -> Self {
        match self {
            Self::At(at) if at <= now => Self::Now,
            Self::At(_) | Self::Now | Self::OnWalChange => self,
        }
    }
}

/// The clock read earlier than its last reading. Engine time keeps its value
/// and advances at half the wall clock's rate until the wall clock catches up,
/// so no timer stops; each step back is reported once. An event, not a fault:
/// nothing is retried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clamped {
    /// Engine time at the step, which it keeps.
    pub prev: Timestamp,
    /// The earlier time the clock read.
    pub now: Timestamp,
}

pub(crate) mod role;

#[cfg(test)]
pub(crate) mod tests;
