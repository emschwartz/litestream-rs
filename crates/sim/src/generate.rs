//! The history generator: a seed and a length become a list of operations.
//!
//! A history is a pure function of its seed: it draws from one sequential
//! stream and looks at no state, so the first `k` operations of a history of
//! `n` are the history of `k` (what [`crate::shrink`] relies on to cut a failure to its prefix). Whatever
//! needs the world's state (which pages a commit touches, which other process ends)
//! is decided when the runner applies the operation, from the step number.
//!
//! A regression must keep reproducing its bug when the live generator gains a
//! draw, so it never replays through [`history`]: it is kept as its list of
//! operations, recorded by [`crate::record`] or written by hand, and replayed
//! through `run_ops`.

use std::io::ErrorKind;
use std::time::Duration;

use lsr_core::{Entropy, SeededEntropy, SourceError, SourceOp, StoreError, StoreOp};
use lsr_ltx::PageSize;

use crate::clock::ClockLaw;
use crate::seed::Seed;
use crate::sqlite::{CrashKind, OtherProcessMode};
use crate::store::FaultShape;

/// Which store a fault is scheduled on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The staging directory.
    Staging,
    /// The replica.
    Remote,
}

/// A fault in the app's or the machine's world rather than a store's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnvFault {
    /// The last connection closes and the WAL file is deleted (when no
    /// connection holds a transaction).
    DeleteWal,
    /// The staging directory is wiped and the process dies with it.
    WipeStaging,
    /// The next call of an operation on our SQLite handles fails.
    Source(SourceOp, SourceError),
    /// The next wal-index read finds its two header copies unequal, as when a
    /// writer is mid-update. Scenarios only.
    ShmMidUpdate,
    /// The next wal-index read reports an end inside a transaction. Scenarios
    /// only.
    ShmEndInsideTx,
    /// The last committed frame is overwritten between the scan that verified
    /// it and the read of its page. Scenarios only.
    OverwriteLastFrame,
    /// The WAL file is unlinked while SQLite keeps writing it. Scenarios only.
    UnlinkWal,
    /// The next page count of the database reads zero: the file exists and
    /// holds no page yet. Scenarios only.
    EmptyDatabase,
    /// The next TRUNCATE checkpoint that finishes resets the wal-index and
    /// fails to truncate the file, which keeps its old header. Scenarios only.
    TruncateFails,
    /// The next driver start writes no WAL header, as the real driver's open
    /// does not once `_litestream_seq` exists. Scenarios only.
    DriverWritesNothing,
}

/// The request an [`HttpFault`] waits for: the shapes the S3 store sends for the simulator's
/// files. At the store's own part size all of them are small enough for a single PUT; the
/// four multipart shapes are sent, and drawn, only by a run that sends in parts
/// ([`Weights::remote_parts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpShape {
    /// ListObjectsV2.
    List,
    /// HEAD of one object (a created-at time).
    Head,
    /// GET of one object, or a range of it.
    Get,
    /// A single PUT.
    Put,
    /// DeleteObjects.
    DeleteObjects,
    /// ListMultipartUploads (the boot's sweep of abandoned uploads).
    ListUploads,
    /// CreateMultipartUpload.
    CreateMultipart,
    /// One part of a multipart upload.
    UploadPart,
    /// CompleteMultipartUpload.
    Complete,
    /// AbortMultipartUpload.
    Abort,
}

/// A step on the parts the S3 store has started (`crate::remote::Landing`). Scenarios only: a
/// drawn run's parts land by its seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartsOp {
    /// From now on a part lands only by [`PartsOp::Land`], or when the store itself waits for
    /// one (then oldest first).
    ByHand,
    /// The started part at this index, counted from zero in the order they were started,
    /// lands: its request is sent and answered.
    Land(u8),
    /// From now on parts land by the seed's draw again.
    BySeed,
}

/// A provider behaviour the S3 store's fault layer answers the next request of a shape with
/// (`lsr_store_s3::Fault`). Applies only with the replica on S3 ([`Weights::remote_s3`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpFault {
    /// 503 `SlowDown`: a throttle.
    SlowDown(HttpShape),
    /// 429 with `Retry-After: 1`.
    TooManyRequests(HttpShape),
    /// 500 `InternalError`, the request never reaching the bucket.
    Internal(HttpShape),
    /// 408 `RequestTimeout`: Tigris shedding load.
    RequestTimeout(HttpShape),
    /// The request lands, and the caller sees 500: a lost acknowledgement.
    AfterPublish(HttpShape),
    /// The response body ends after 16 bytes, before its `Content-Length`.
    TruncateBody(HttpShape),
    /// The ETag answered belongs to other bytes. Neither Go nor the store judges a write by its
    /// ETag (the signed SHA-256 is the check), so this must change nothing.
    WrongEtag(HttpShape),
    /// 400 `XAmzContentSHA256Mismatch`: the body that arrived is not the one whose SHA-256
    /// was signed, so the store published nothing.
    BodyMismatch(HttpShape),
    /// No response: the connection is reset.
    ConnectionReset(HttpShape),
    /// No response before the client gives up: the request never reaches the bucket, and the
    /// tick spends the client's timeout on it (`crate::remote::client_timeout`). Drawn by the
    /// gray weather ([`Weights::gray`]), never by the provider-fault draw.
    Hang(HttpShape),
    /// As [`Self::Hang`], and the request is still on its way: [`Op::LandLate`] delivers it.
    LandsLate(HttpShape),
    /// The provider refuses the request with `code`'s status and S3 error code.
    Denied(HttpShape, DenialCode),
    /// A bucket policy refuses deleting each object the replica holds now, key by key inside a
    /// DeleteObjects that otherwise succeeds, until the next heal.
    DenyDeletes,
}

/// An S3 refusal, as a provider answers it: AWS's error codes, and a bare 401.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenialCode {
    /// 403 `AccessDenied`.
    AccessDenied,
    /// 403 `AllAccessDisabled`.
    AllAccessDisabled,
    /// 403 `InvalidAccessKeyId`.
    InvalidAccessKeyId,
    /// 403 `SignatureDoesNotMatch`.
    SignatureDoesNotMatch,
    /// 400 `ExpiredToken`.
    ExpiredToken,
    /// 401 with no code.
    Unauthorized,
    /// 403 `RequestTimeTooSkewed`.
    RequestTimeTooSkewed,
    /// 404 `NoSuchBucket`.
    NoSuchBucket,
    /// 400 `KMS.DisabledException`: the object's KMS key is disabled.
    KmsDisabled,
    /// 400 `KMS.NotFoundException`: the object's KMS key is gone.
    KmsNotFound,
}

/// One step of a history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// The app commits `pages` random pages (more when it grows).
    Commit {
        /// How many pages it writes besides those it adds.
        pages: u8,
        /// The database grows by a few pages.
        grow: bool,
    },
    /// The actor runs one tick, and the app commits `pages` random pages
    /// inside it: after the tick's sync read the committed end, right before a
    /// checkpoint takes its write barrier (nothing, if the tick takes none).
    /// The checkpoint's seal must stage that commit, and keep it staged when a
    /// later step fails.
    CommitInTick {
        /// How many pages it writes; it never grows the database.
        pages: u8,
    },
    /// The app writes frames of a transaction and does not commit.
    Spill,
    /// Another application connection, which stays open (another process: a second writer, a
    /// replicator writing its own table), commits `pages` random pages. It keeps its own
    /// checkpoint count, so the WAL header it writes after a restart whose writer rolled back
    /// carries the same salts and another seed.
    OtherConnectionCommit {
        /// How many pages it writes; it never grows the database.
        pages: u8,
    },
    /// The app rolls its open transaction back.
    Rollback,
    /// The app vacuums: into pages of `page_size`, or (`None`) at the same size,
    /// which is one large transaction that rewrites every page.
    Vacuum {
        /// The new page size.
        page_size: Option<PageSize>,
    },
    /// Another process begins a read transaction, or the oldest one ends.
    OtherProcessReader {
        /// Begin (otherwise end).
        begin: bool,
    },
    /// A checkpoint from outside the engine.
    OtherProcessCheckpoint(OtherProcessMode),
    /// The actor runs one tick, and the app does `op` inside it, right before one of
    /// the tick's calls into SQLite (`sqlite/in_tick.rs`), or not at all when the tick
    /// makes no such call.
    AppInTick {
        /// The call it comes before.
        at: AppAt,
        /// What the app does.
        op: AppOp,
    },
    /// The next tick is cut short, or the machine fails right after it.
    Crash(CrashKind),
    /// A store call fails `ahead` calls from now.
    StoreFault {
        /// Which store.
        target: Target,
        /// Which operation.
        op: StoreOp,
        /// How many calls of it pass first.
        ahead: u16,
        /// What the failure looks like.
        shape: FaultShape,
    },
    /// A fault outside the stores.
    EnvFault(EnvFault),
    /// The clock moves by this many milliseconds, either way.
    ClockJump(i64),
    /// The wall clock alone moves by this many milliseconds, and the engine's timers do not hear
    /// of it: forward as after a suspend, either way as a correction does, until the process
    /// ends. Scenarios only: a retry wait is judged against the wall clock, so no fault may
    /// stand beside it.
    WallStep(i64),
    /// The process stops for `millis` milliseconds just before the next tick's `read`th clock
    /// read, as an OS that suspends it would, and that tick runs (`SimClock::pause_at`). A
    /// tick with fewer reads is not paused. Drawn by the gray weather.
    Pause {
        /// The read it stops before, counted from 1 after the tick's own.
        read: u8,
        /// How long it stops.
        millis: u64,
    },
    /// The actor runs one tick.
    Tick,
    /// The actor ticks until it has nothing to do: a tick that ran nothing. Scenarios only: it
    /// waits on that condition, not on a count of ticks.
    Settle,
    /// The actor ticks until a tick publishes a staged file. Scenarios only, as [`Op::Settle`].
    UntilPublished,
    /// The operator stops the engine: it drains, then a fresh one boots later.
    Shutdown,
    /// The operator stops the engine as `replicate -once -force-snapshot` does: it drains and
    /// ends with a level-9 snapshot, then a fresh one boots later. Scenarios only.
    ShutdownWithSnapshot,
    /// The operator stops the engine as `replicate -once -enforce-retention` does: it drains
    /// and ends with a retention pass, then a fresh one boots later. Scenarios only.
    ShutdownWithRetention,
    /// The operator stops the engine with this many milliseconds to drain in (none: at its next
    /// tick), and a fresh one boots later, whatever the drain left: what it left is judged
    /// (`run/unfinished.rs`) and kept in the report. Scenarios only.
    Stop {
        /// The drain's time.
        grace_ms: u64,
    },
    /// The operator asks for a snapshot.
    RequestSnapshot,
    /// The oracle restores every transaction and `Latest` and judges them.
    Restore,
    /// The process dies between ticks and a new one starts. Scenarios only: a
    /// history never draws this.
    Restart,
    /// The operator runs `lsr trust-local`: a takeover record through the
    /// replica's newest transaction, read by the next process. Scenarios
    /// only.
    TrustLocal,
    /// The machine loses power between ticks. Scenarios only.
    PowerLoss,
    /// From now on the disk lies about the engine's own fsync of the WAL: it
    /// succeeds and keeps nothing. Scenarios only.
    LyingWalSync,
    /// A step on the staging directory, with the engine as it is: scenarios
    /// stop it first where they mean it down.
    Meta(MetaOp),
    /// Damage to the WAL file that SQLite would not do itself.
    Wal(WalOp),
    /// The application commits the pages of a database laid out as SQLite lays one out for the
    /// replicator's counter (page 1 the schema naming page 2, page 2 the counter table holding
    /// `seq`), with page 3 filled with `data`, growing the database to six pages. Scenarios
    /// only: the generated commits write opaque pages.
    Structured {
        /// The counter's value.
        seq: u32,
        /// The byte page 3 is filled with.
        data: u8,
    },
    /// A file backup of the database is taken, as it reads now. Scenarios only.
    SaveDatabase,
    /// The engine is down and the backup replaces the database file, with no WAL, as an
    /// operator's plain copy does (a modified time of now). Scenarios only.
    PutBackDatabase {
        /// The model takes the older database as the application's new truth, as it does after
        /// a loss the engine reported; without it the model still holds the commits the copy
        /// lacks, and the oracle judges the replica against them.
        adopt: bool,
    },
    /// The engine is down and another file with the same pages is at the database path, its WAL
    /// left in place: the driver tells the next engine so, as its record of the file does, and
    /// tells every engine after it until a snapshot is staged. Scenarios only.
    ReplaceDatabaseFile,
    /// Our own read transaction ends or begins, as at a checkpoint's lapse.
    /// Scenarios only.
    OurReader {
        /// Begin (otherwise end).
        begin: bool,
    },
    /// A step on the replica from outside the engine. Scenarios only.
    Remote(RemoteOp),
    /// The app's `wal_autocheckpoint` becomes this many frames (`None`: 0, the model's
    /// default), and the engine is told so. Scenarios only.
    AppAutocheckpoint(Option<u32>),
    /// The S3 store's fault layer answers a request with a provider fault. Skipped with the
    /// replica on `MemStore`.
    HttpFault(HttpFault),
    /// The late request at this index, oldest first ([`HttpFault::LandsLate`]), reaches the
    /// bucket. Scenarios only.
    LandLate(u8),
    /// A step on the parts the S3 store has started. Scenarios only.
    Parts(PartsOp),
    /// The app shrinks the database by up to this many pages (it keeps at
    /// least one): a commit of page 1 with a smaller size.
    Shrink {
        /// How many pages at most it drops.
        pages: u8,
    },
    /// Another writer puts a level-0 file one transaction past the replica's
    /// newest, the engine runs this many ticks with it there, then the
    /// operator removes it (if it still holds the other writer's bytes) and
    /// restarts the engine.
    SecondWriter {
        /// Ticks the engine runs while the other writer's file is there.
        ticks: u8,
    },
    /// The process dies, this is done to the staging directory, and a new
    /// process starts: a staging step while the engine is down.
    StagingDamage(MetaOp),
    /// Every store fault that fails at a rate stops failing.
    Heal,
    /// The WAL is damaged, the engine runs this many ticks, and then the app
    /// heals it as an application would: its connections let go, another
    /// process truncates the WAL, and it commits again (a flipped bit is
    /// flipped back first).
    WalDamage {
        /// The damage.
        op: WalOp,
        /// Ticks the engine runs with the damage in place.
        ticks: u8,
    },
    /// A fault that lasts: it is put in place, the app commits and the engine
    /// runs this many ticks under it, the replica is restored and judged in the
    /// middle of them and at their end while the fault still holds, and then
    /// the fault is lifted.
    Hold {
        /// The fault.
        hold: Hold,
        /// Ticks the engine runs under it.
        ticks: u8,
    },
    /// The scheduled verify runs once: the engine reads the live pages in a
    /// sync tick, the replica is checked at names depth and the live
    /// transaction restored and compared with them, and the verdict is judged
    /// against what the database really was.
    Verify,
}

/// A fault that lasts across ticks, for [`Op::Hold`]. A restore judged while
/// one holds is the evidence that the replica survives it, not merely
/// recovers from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// Every call of the operation on the replica fails as transient: the
    /// store is down for it. Restores made meanwhile go through the same fault.
    StoreDown(StoreOp),
    /// Every call on the replica is refused as unauthorized: credentials
    /// revoked. Restores made meanwhile are refused too.
    CredentialsRevoked,
    /// Every staging upload fails as the disk is full (`ENOSPC`, which the
    /// directory store reports as a transient `StorageFull`).
    DiskFull,
    /// Every read of the replica returns one byte flipped (a middlebox, or a
    /// store that returns bytes it never stored): a restore's, in the middle of
    /// what it read, and the engine's next reads, in the LTX header.
    LyingReads,
    /// Other processes hold read transactions on the WAL, so no checkpoint
    /// can pass them.
    ReadersHeld,
    /// The WAL is damaged.
    Wal(WalOp),
    /// The disk lies about the engine's fsync of the WAL, and the power fails
    /// while it lies, in the middle of the hold.
    LyingDisk,
    /// Every operation on the replica fails as transient: the store is down
    /// for all of them at once. Restores made meanwhile go through the same
    /// fault. Drawn only with [`Weights::overlap`].
    StoreDownAll,
    /// Another writer's file stands on the replica past the engine's
    /// position, and the replica is judged while it stands. Drawn only with
    /// [`Weights::overlap`].
    SecondWriter,
    /// Every call of the operation on the replica hangs until the client gives up
    /// ([`crate::FaultShape::HangEvery`]): an endpoint that takes requests and never answers.
    /// Restores made meanwhile meet the same timeouts. Drawn by the gray weather.
    Hang(StoreOp),
    /// The staging disk is this many times slower than its price (`crate::cost`): every
    /// tick's staging calls cost that much more time, and nothing fails. Drawn by the gray
    /// weather.
    SlowStaging(u16),
}

/// Where inside a tick the app acts ([`Op::AppInTick`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppAt {
    /// Before the call with this many calls before it, modulo the calls the tick before
    /// made, so that it falls inside a tick of that length.
    Call(u8),
    /// Before the tick's first call of this kind.
    Before(SourceOp),
}

/// What the app does inside a tick ([`Op::AppInTick`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppOp {
    /// It commits `pages` random pages, and the pages a growth adds.
    Commit {
        /// How many pages it writes, besides those it adds.
        pages: u8,
        /// The database grows by a few pages.
        grow: bool,
    },
    /// Another process begins a read transaction.
    ReaderBegin,
    /// The oldest other process's read transaction ends.
    ReaderEnd,
    /// A checkpoint from outside the engine.
    Checkpoint(OtherProcessMode),
    /// The last connection closes and the WAL is deleted, when no connection, ours
    /// included, holds a transaction.
    DeleteWal,
    /// It begins a write transaction and writes `pages` pages it does not commit yet: it
    /// holds SQLite's write lock from that call on, across the engine's later calls, until
    /// a commit or a rollback after the tick. An ordinary writer, not a fault: the engine's
    /// barrier and its sequence bump find the lock busy.
    Spill {
        /// How many pages it writes.
        pages: u8,
    },
}

/// What a scenario does to the staging directory, the engine's own memory of
/// where it stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaOp {
    /// Copies every staged file aside.
    Save,
    /// Replaces the staging directory with the last copy: a backup restored.
    Restore,
    /// Deletes the newest level-0 file.
    DeleteNewest,
    /// Flips one byte of the newest level-0 file: the middle one, or the first after it whose
    /// flip changes what the file reads as (`World::flip_newest_staged`).
    FlipNewestByte,
    /// Cuts the newest level-0 file to half its length.
    TruncateNewest,
    /// Rewrites the newest level-0 file with no WAL origin in its header.
    StripNewestOrigin,
    /// Deletes every staged file while the engine runs: the staging directory
    /// removed under it, with no restart.
    DeleteAll,
}

/// A step on the replica from outside the engine. Scenarios only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteOp {
    /// The replica's store turns out to have no conditional writes, as an S3 provider that
    /// answers `If-None-Match` with `NotImplemented`: from now on every create-only commit is
    /// refused with nothing published (`docs/decisions.md` D79).
    RefuseCreateOnly,
    /// Another writer puts a level-0 file one transaction past the newest:
    /// the newest file's pages under the next transaction.
    PutUnrecognized,
    /// A writer that puts without a condition (Go) writes its own file under the level-0 key
    /// just below the newest, which this engine uploaded: the same transaction and state, one
    /// page more, so the object's length is another. Only scenarios use it.
    PutOverBelowNewest,
    /// The Go-shaped writer of [`Op::SecondWriter`] starts on this bucket and puts nothing yet:
    /// it numbers from the newest file listed now. Only scenarios use it.
    GoStart,
    /// That writer puts one level-0 file: the pages changed since its last put (all of them at
    /// its first), under the next id it numbered, whoever wrote that id since. Only scenarios
    /// use it.
    GoPut,
    /// The operator removes the newest level-0 file, which is what
    /// [`RemoteOp::PutUnrecognized`] put when it ran last.
    RemoveUnrecognized,
    /// The bucket rolls back to an earlier version: every file, at every level,
    /// that ends at the newest transaction is gone, and the replica
    /// legitimately loses what the engine had confirmed. Only scenarios and recorded
    /// histories use it: the generators do not draw it (`docs/decisions/D173.md`).
    RollBack,
    /// A bucket copy that keeps no metadata (or a writer before Go v0.5.1)
    /// leaves the newest-ending level 0-8 file without its stored created-at
    /// time: the store now reports the object's last-modified time, the
    /// moment of the copy, which is after the transaction committed.
    DropCreatedAt,
}

/// Damage to the WAL. Each one leaves the database as SQLite's rules now read
/// it, which the harness takes as the database's new truth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalOp {
    /// Zeroes the header's page size, salts and checksum.
    TearHeader,
    /// Cuts the file just after this many frames.
    TruncateAtFrame(u32),
    /// A valid WAL of the same length in another generation.
    RewriteSameLength(u64),
    /// The same generation's frames with other bytes, and one more commit.
    RegrowSameSalts(u64),
    /// As [`WalOp::RegrowSameSalts`], with no commit mark left on the old frames.
    RegrowWithoutCommitMarks(u64),
    /// Flips one bit in the page of the last committed frame.
    FlipLastFrameBit,
}

/// How often each kind of operation is drawn, in relative weights.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Weights {
    /// [`Op::Tick`].
    pub tick: u32,
    /// [`Op::Commit`].
    pub commit: u32,
    /// [`Op::CommitInTick`].
    pub commit_in_tick: u32,
    /// [`Op::Spill`].
    pub spill: u32,
    /// [`Op::Rollback`].
    pub rollback: u32,
    /// [`Op::Vacuum`].
    pub vacuum: u32,
    /// [`Op::OtherProcessReader`].
    pub other_process_reader: u32,
    /// [`Op::OtherProcessCheckpoint`].
    pub other_process_checkpoint: u32,
    /// [`Op::Crash`].
    pub crash: u32,
    /// [`Op::StoreFault`].
    pub store_fault: u32,
    /// [`Op::EnvFault`].
    pub env_fault: u32,
    /// [`Op::ClockJump`].
    pub clock_jump: u32,
    /// [`Op::Shutdown`].
    pub shutdown: u32,
    /// [`Op::RequestSnapshot`].
    pub request_snapshot: u32,
    /// [`Op::Restore`].
    pub restore: u32,
    /// [`Op::Shrink`].
    pub shrink: u32,
    /// [`Op::SecondWriter`].
    pub second_writer: u32,
    /// [`Op::OtherConnectionCommit`].
    pub other_connection_commit: u32,
    /// [`Op::Remote`] with [`RemoteOp::DropCreatedAt`].
    pub drop_created_at: u32,
    /// [`Op::WalDamage`].
    pub wal_damage: u32,
    /// [`Op::StagingDamage`], and [`Op::Meta`] with the steps that need no
    /// restart.
    pub staging_damage: u32,
    /// [`Op::Heal`].
    pub heal: u32,
    /// The chance in a thousand that a step is an [`Op::Hold`] instead of
    /// what the history drew there. Not a weight: holds come from a stream of
    /// their own and replace the drawn step, so a run that draws no hold is
    /// the run it was, and every other step of one that does is unchanged.
    pub hold: u32,
    /// Whether a vacuum may change the page size. A replica prefix holds one
    /// page size, so after a resize the engine's next boot stops, or keeps
    /// retrying in a degraded state, on `PageSizeChanged`, and the states
    /// acknowledged before it still restore; the runner expects either.
    pub vacuum_resizes: bool,
    /// Whether a power loss keeps the block law's draw over the WAL writes
    /// since the last fsync (any subset of the dirty blocks, at 512 or 4096
    /// bytes, and a length of its own; [`crate::crash_law`]) instead of a
    /// drawn prefix of them. Not an operation: it changes what every power
    /// loss of the run leaves, so the history's draws are the same either way.
    pub block_crash_law: bool,
    /// Whether the disk lies about the engine's own fsync of the WAL (its
    /// barrier before staging) for the whole run: the sync succeeds and
    /// keeps nothing, while SQLite's own syncs hold. A power loss can then
    /// take frames the engine staged and published. Not an operation, for
    /// the same reason as `block_crash_law`.
    pub lying_wal_sync: bool,
    /// What the app does right after every restart (a crash, a power loss, a
    /// stop), before the new engine's first tick. Not an operation, for the
    /// same reason as `block_crash_law`.
    pub after_restart: AfterRestart,
    /// How the clock moves between reads inside a tick ([`ClockLaw`]): under
    /// [`ClockLaw::EachRead`] every read is later than the one before, and an
    /// app's commit inside a tick lands either right before the sync reads
    /// the committed end or right before a checkpoint's barrier. Not an
    /// operation, for the same reason as `block_crash_law`.
    pub clock_law: ClockLaw,
    /// Whether staging is the real directory store (`lsr-store-fs`) on the in-memory
    /// filesystem ([`crate::staging`]) instead of `MemStore`, so a power loss acts on the
    /// store's own syncs and renames. Not an operation, for the same reason as
    /// `block_crash_law`.
    pub staging_fs: bool,
    /// Whether the replica is the real S3 store (`lsr-store-s3`) over its in-memory bucket and
    /// recorded-fault layer ([`crate::remote`]) instead of `MemStore`. Not an operation, for
    /// the same reason as `block_crash_law`; drawn last in the swarm mix.
    pub remote_s3: bool,
    /// Whether the replica's store has no conditional writes for the whole run, as an S3
    /// provider that answers `If-None-Match` with `NotImplemented`: every create-only commit is
    /// refused (`docs/decisions.md` D79). Not an operation, for the same reason as
    /// `block_crash_law`.
    pub no_create_only: bool,
    /// Store and SQLite-side faults draw their error from the whole error domain
    /// ([`crate::domain`]): every operation, every error an implementation can return from
    /// it. When unset they draw from the older subset (two store errors, two SQLite errors on
    /// nine operations), so recorded histories keep their draws. Not an operation, for the
    /// same reason as `block_crash_law`.
    pub error_domain: bool,
    /// Faults overlap: a hold runs a drawn sub-history (commits and ticks, a process crash, a
    /// power loss, a shutdown, one-shot store faults) instead of committing and ticking, so it
    /// spans restarts and other faults; holds last up to 200 ticks; and the hold kinds that
    /// need it are drawn too (every store operation down at once, a second writer judged while
    /// it stands, the WAL regrowths). Not an operation, for the same reason as
    /// `block_crash_law`; drawn last in the swarm mix.
    pub overlap: bool,
    /// The process dies right after every tick in which an injected fault fired: a store fault,
    /// or a failure of a SQLite-side call. Whatever the fault left the engine owing must then
    /// be found again by the restarted engine, so an obligation held only in memory fails the
    /// run. Not an operation, for the same reason as `block_crash_law`; drawn last in the swarm
    /// mix.
    pub kill_after_fault: bool,
    /// [`Op::AppInTick`].
    pub app_in_tick: u32,
    /// [`Op::Verify`].
    pub verify: u32,
    /// The engine checkpoints TRUNCATE at this many synced frames instead of the simulator's
    /// usual 32, so its TRUNCATE and the snapshot it takes after one (CKPT-4) are reached in
    /// short runs. Never drawn by a mix: the nightly sets it.
    pub truncate_pages: Option<std::num::NonZeroU32>,
    /// [`Op::HttpFault`]: a step that does anything only with the replica on S3.
    pub http_fault: u32,
    /// Steps in a thousand that send a request to land late or land one ([`late`]), with the
    /// replica on S3. Drawn from streams of their own.
    pub late: u32,
    /// With the replica on S3, the store sends in parts of this size, this many at once, and
    /// the seed draws when each lands (`crate::remote`); the provider faults drawn then
    /// include the multipart requests. Without it every file here is one PUT, and nothing of
    /// a multipart upload is exercised. Not an operation, for the same reason as
    /// `block_crash_law`; drawn last in the swarm mix.
    pub remote_parts: Option<crate::remote::Parts>,
    /// The bytes of staged files the engine sends in one tick, when not its own 8 MiB (which
    /// no file here reaches): a level-0 file larger than this goes up a slice a tick, and
    /// whatever the history does next lands between two slices (`docs/decisions/D217.md`).
    /// Not an operation, for the same reason as `block_crash_law`; drawn last in the swarm
    /// mix.
    pub slice_bytes: Option<std::num::NonZeroU64>,
    /// The chance in a thousand that a step is gray weather instead of what the history drew
    /// there: a store call that hangs until the client gives up, an endpoint that hangs every
    /// call, a slow staging disk, or a pause of the process inside a tick ([`gray`]). As
    /// [`Weights::hold`], from a stream of its own, so a run that draws none is the run it was.
    pub gray: u32,
    /// Each replica request's latency is drawn from a heavy tail (`crate::cost::tail_factor`),
    /// and the run is charged for its I/O at [`crate::cost::Profile::DEFAULT`] plus the tail.
    /// Not an operation, for the same reason as `block_crash_law`; drawn last in the swarm mix.
    pub latency_tail: bool,
    /// A multiplier on the pages of every [`Op::Commit`] and [`Op::CommitInTick`], and on how
    /// often a commit grows the database (1 in 6 at 1, 1 in 2 from 3 up). Not an operation:
    /// the draws are the same at any scale. 1 in every mix; [`Weights::with_large_sizes`] sets
    /// the large profile's (`docs/decisions/D277.md`).
    pub size_scale: u8,
    /// Which constructors made this mix, so a replay line can be rendered from the mix the run
    /// had instead of written beside it ([`Weights::replay_line`]). Not an operation.
    pub origin: Origin,
    /// The maintenance schedule the run's engine follows and its retention oracle judges
    /// against, when not Go's defaults (`crate::ladder`). Not an operation, for the same
    /// reason as `block_crash_law`; drawn last in the swarm mix, in two seeds of three.
    pub ladder: Option<crate::ladder::Ladder>,
    /// How many times a restore of the replica is polled before each tick, up to; 0 runs none
    /// (`run/during_ticks.rs`). Not an operation: it reads the replica and writes nothing. Drawn
    /// last in the swarm mix, in three seeds of four.
    pub restore_polls: u8,
    /// The chance in a thousand that a commit is a bulk load, a transaction of 24 to 96 pages that
    /// grows the database (an import, a migration, a batch job), instead of the few pages an
    /// ordinary commit writes. From a stream of its own ([`history`]), so a mix that draws none
    /// leaves every other step as it was. A bulk transaction fills the sync step's byte cap, so
    /// the commits after it wait for a second step, and its file is sent in slices.
    pub bulk: u32,
    /// The chance in a thousand that a restart follows an outage and that a process comes back to
    /// an empty volume. After a hold in which the replica is down, hangs or refuses the engine,
    /// the next step stops the engine (a drain), kills it, or wipes staging and the process with
    /// it, by 2, 1 and 2 in 5 (an operator who restarts the service once the outage is over; a
    /// pod rescheduled without its disk). After a crash or a shutdown the next step wipes
    /// staging. Whatever was staged and unsent is gone, and the next start rebuilds it from
    /// the WAL or snapshots over it. From a stream of its own, as [`Weights::bulk`].
    pub volume_loss: u32,
    /// Uploads fail more often by losing their answer (half of the faults drawn for an upload,
    /// instead of an eighth): the failure a store that answers late shows, which leaves the
    /// engine not knowing what the replica holds. Not an operation, for the same reason as
    /// `block_crash_law`.
    pub upload_doubt: bool,
    /// The files a run's restores may apply before its checks are thinned
    /// ([`crate::run::Opts::restore_budget`]). Not an operation: it reads the replica and writes
    /// nothing. `None` in every mix; [`Weights::with_large_sizes`] sets the large profile's.
    pub restore_budget: Option<std::num::NonZeroU64>,
    /// The conditions the permanent-fault tail holds (`run/permanent.rs`), none in the default
    /// mix; drawn in the swarm from a stream of their own.
    pub permanent: Vec<crate::run::Condition>,
    /// The causes of failure this run may draw, when it is capped ([`Weights::capped`]).
    pub cap: Option<Cap>,
}

/// What a drawn fault comes from. One cause makes several kinds of error: a store outage gives
/// timeouts, refusals, lost answers and late landings together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// The replica or the network to it.
    Replica,
    /// The process dies or the power fails, and a disk that lied about a sync.
    Crash,
    /// The clock steps back. A step forward is how time passes here, and no fault.
    Clock,
    /// The local disk or SQLite's calls fail, or a file goes missing under the engine.
    Local,
    /// Another writer on the replica.
    SecondWriter,
    /// Somebody edits the staging directory, the bucket or the database file.
    StagingDamage,
    /// Somebody edits the WAL.
    WalDamage,
}

impl Cause {
    /// An operator's mistake rather than a failure of the world.
    const fn is_misuse(self) -> bool {
        matches!(
            self,
            Self::SecondWriter | Self::StagingDamage | Self::WalDamage
        )
    }

    /// One of five groups with even odds; the three mistakes share one.
    fn drawn(entropy: &SeededEntropy) -> Self {
        match below(entropy, 5) {
            0 => Self::Replica,
            1 => Self::Crash,
            2 => Self::Clock,
            3 => Self::Local,
            _ => match below(entropy, 3) {
                0 => Self::SecondWriter,
                1 => Self::StagingDamage,
                _ => Self::WalDamage,
            },
        }
    }

    /// What `op` is a fault of, or `None` for ordinary work.
    fn of(op: &Op) -> Option<Self> {
        match op {
            Op::Crash(_)
            | Op::Hold {
                hold: Hold::LyingDisk,
                ..
            } => Some(Self::Crash),
            Op::ClockJump(millis) if *millis < 0 => Some(Self::Clock),
            Op::StoreFault {
                target: Target::Staging,
                ..
            }
            | Op::EnvFault(_)
            | Op::Hold {
                hold: Hold::DiskFull | Hold::SlowStaging(_),
                ..
            } => Some(Self::Local),
            Op::StoreFault {
                target: Target::Remote,
                ..
            }
            | Op::HttpFault(_)
            | Op::LandLate(_)
            | Op::Hold {
                hold:
                    Hold::StoreDown(_)
                    | Hold::StoreDownAll
                    | Hold::CredentialsRevoked
                    | Hold::LyingReads
                    | Hold::Hang(_),
                ..
            } => Some(Self::Replica),
            Op::SecondWriter { .. }
            | Op::Hold {
                hold: Hold::SecondWriter,
                ..
            } => Some(Self::SecondWriter),
            Op::Meta(_) | Op::StagingDamage(_) => Some(Self::StagingDamage),
            Op::WalDamage { .. }
            | Op::Hold {
                hold: Hold::Wal(_), ..
            } => Some(Self::WalDamage),
            // Power fails and the disk lies only in scenarios; both are a crash's.
            Op::PowerLoss | Op::LyingWalSync => Some(Self::Crash),
            Op::Wal(_) => Some(Self::WalDamage),
            Op::Remote(_)
            | Op::SaveDatabase
            | Op::PutBackDatabase { .. }
            | Op::ReplaceDatabaseFile => Some(Self::StagingDamage),
            Op::Commit { .. }
            | Op::CommitInTick { .. }
            | Op::Spill
            | Op::OtherConnectionCommit { .. }
            | Op::Rollback
            | Op::Vacuum { .. }
            | Op::OtherProcessReader { .. }
            | Op::OtherProcessCheckpoint(_)
            | Op::AppInTick { .. }
            | Op::ClockJump(_)
            | Op::WallStep(_)
            | Op::Pause { .. }
            | Op::Tick
            | Op::Settle
            | Op::UntilPublished
            | Op::Shutdown
            | Op::ShutdownWithSnapshot
            | Op::ShutdownWithRetention
            | Op::Stop { .. }
            | Op::RequestSnapshot
            | Op::Restore
            | Op::Restart
            | Op::TrustLocal
            | Op::Structured { .. }
            | Op::OurReader { .. }
            | Op::AppAutocheckpoint(_)
            | Op::Parts(_)
            | Op::Shrink { .. }
            | Op::Heal
            | Op::Hold {
                hold: Hold::ReadersHeld,
                ..
            }
            | Op::Verify => None,
        }
    }
}

/// The one or two causes a capped run may draw, and how long each rests between two faults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cap {
    first: Cause,
    second: Option<Cause>,
    /// The steps after a fault in which its cause makes no other: 30 to 150, so 300 steps hold
    /// ten faults of a cause at the most and two at the least. Two causes may still coincide.
    rest: u32,
}

impl Cap {
    /// Two draws, one cause when they agree, and never two mistakes.
    fn drawn(entropy: &SeededEntropy) -> Self {
        let (first, second) = (Cause::drawn(entropy), Cause::drawn(entropy));
        let same = first == second || (first.is_misuse() && second.is_misuse());
        Self {
            first,
            second: (!same).then_some(second),
            rest: u32::try_from(below(entropy, 121))
                .unwrap_or(0)
                .saturating_add(30),
        }
    }

    fn allows(self, cause: Cause) -> bool {
        self.first == cause || self.second == Some(cause)
    }

    fn has_misuse(self) -> bool {
        self.first.is_misuse() || self.second.is_some_and(Cause::is_misuse)
    }
}

/// When each cause of a capped run last made a fault.
#[derive(Default)]
struct Rested(Vec<(Cause, u32)>);

impl Rested {
    /// Whether `op` may happen at `step` under `cap`; one that may starts its cause's rest. One
    /// failed call is held by its rate instead ([`Weights::capped`]).
    fn allows(&mut self, cap: Cap, step: u32, op: &Op) -> bool {
        let one_call = matches!(
            op,
            Op::StoreFault { .. }
                | Op::HttpFault(_)
                | Op::LandLate(_)
                | Op::EnvFault(EnvFault::Source(..))
        );
        let Some(cause) = Cause::of(op).filter(|_| !one_call) else {
            return true;
        };
        match self.0.iter_mut().find(|(made, _)| *made == cause) {
            Some((_, last)) if step.saturating_sub(*last) <= cap.rest => return false,
            Some((_, last)) => *last = step,
            None => self.0.push((cause, step)),
        }
        true
    }
}

/// The least and the most requests in a thousand the drawn rate of failures fails.
pub(crate) const MIN_FAIL_PER_MILLE: u16 = 10;
pub(crate) const MAX_FAIL_PER_MILLE: u16 = 100;

/// The conditions the permanent-fault tail holds, in three seeds of four: one of the seven drawn
/// evenly, and with the two that leave replication running (deletes refused, a rate of failures)
/// the readers held too in half of them. Never two that fail the same calls.
fn draw_permanent(entropy: &SeededEntropy) -> Vec<crate::run::Condition> {
    use crate::run::Condition;
    if below(entropy, 4) == 0 {
        return Vec::new();
    }
    let primary = match below(entropy, 7) {
        0 => Condition::DeletesDenied,
        1 => Condition::RequestsFail(
            u16::try_from(
                below(
                    entropy,
                    u64::from(MAX_FAIL_PER_MILLE.saturating_sub(MIN_FAIL_PER_MILLE))
                        .saturating_add(1),
                )
                .saturating_add(u64::from(MIN_FAIL_PER_MILLE)),
            )
            .unwrap_or(MIN_FAIL_PER_MILLE),
        ),
        2 => Condition::ReadersHeld,
        3 => Condition::StoreDown,
        4 => Condition::UploadsHang,
        5 => Condition::CredentialsRevoked,
        _ => Condition::DiskFull,
    };
    let mut set = vec![primary];
    if matches!(
        primary,
        Condition::DeletesDenied | Condition::RequestsFail(_)
    ) && below(entropy, 2) == 0
    {
        set.push(Condition::ReadersHeld);
    }
    set
}

/// What the application does when it comes back after a restart, before the engine has looked
/// at the WAL. Replayed work writes the same page images again, the one way a rewound WAL can
/// regrow frames identical to the ones it lost (see the anchor scenario in the correctness
/// review of the boot proof).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AfterRestart {
    /// It waits for its next drawn operation.
    #[default]
    Nothing,
    /// It replays its last `K` commits, verbatim (the same pages with the
    /// same bytes, at the database size each left), oldest first. `K` is
    /// drawn per restart from 1 to [`REDO_MAX`], so it often reaches back
    /// past the commits the restart lost.
    Redo,
    /// It commits new work until the WAL's committed end passes the end it
    /// had before the restart, so the regrown WAL climbs over every frame
    /// the restart left behind (at most [`BUSY_MAX`] commits).
    Busy,
    /// It replays its last `K` commits as [`AfterRestart::Redo`] does, but
    /// only some of its jobs are idempotent: each replayed commit, drawn
    /// apiece, writes the same pages at the same database size either
    /// verbatim or with a fresh stamp in every page (a job that records when
    /// it ran). The one law here that regrows a lost commit's frames with
    /// other bytes and the next lost commit's frames byte for byte.
    Retry,
}

/// The base mix a [`Weights`] came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Base {
    /// [`Weights::default`].
    Default,
    /// [`Weights::swarm`].
    Swarm,
    /// [`Weights::mixed`]: the default or a swarm, chosen by the seed.
    Mixed,
    /// [`Weights::capped`].
    Capped,
}

/// What built a [`Weights`]: its base and the settings put on top of it. Every constructor
/// and every `with_*` sets it, so [`Weights::replay_line`] cannot drift from the mix a run had.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    base: Base,
    nightly_laws: bool,
    large: bool,
}

impl Origin {
    const fn of(base: Base) -> Self {
        Self {
            base,
            nightly_laws: false,
            large: false,
        }
    }

    /// The environment settings that make `just sim-replay` build this mix, each followed by
    /// a space. `Mixed` is the bare replay's own mix, so it names nothing.
    fn env(self) -> String {
        let base = match self.base {
            Base::Default => "LSR_SIM_DEFAULT=1 ",
            Base::Swarm => "LSR_SIM_SWARM=1 ",
            Base::Mixed => "",
            Base::Capped => "LSR_SIM_CAPPED=1 ",
        };
        let large = if self.large { "LSR_SIM_LARGE=1 " } else { "" };
        let laws = if self.nightly_laws {
            "LSR_SIM_NIGHTLY_LAWS=1 "
        } else {
            ""
        };
        format!("{large}{base}{laws}")
    }
}

/// The large profile's [`Weights::size_scale`] (`docs/decisions/D277.md`).
pub const LARGE_SIZE_SCALE: u8 = 8;

/// The large profile's [`Weights::restore_budget`] (`docs/decisions/D697.md`).
pub const LARGE_RESTORE_BUDGET: Option<std::num::NonZeroU64> = std::num::NonZeroU64::new(5_000_000);

/// The most commits a [`AfterRestart::Redo`] replays, and the length of the
/// app's own log of commits.
pub const REDO_MAX: u64 = 16;

/// The most commits a [`AfterRestart::Busy`] makes after one restart.
pub const BUSY_MAX: u32 = 64;

impl Default for Weights {
    /// Ticks and commits dominate and faults are rare, so a history makes
    /// progress between them.
    fn default() -> Self {
        Self {
            tick: 40,
            commit: 25,
            commit_in_tick: 3,
            spill: 3,
            rollback: 2,
            vacuum: 1,
            other_process_reader: 4,
            other_process_checkpoint: 3,
            crash: 4,
            store_fault: 3,
            env_fault: 1,
            clock_jump: 2,
            shutdown: 1,
            request_snapshot: 1,
            restore: 2,
            shrink: 2,
            second_writer: 1,
            other_connection_commit: 0,
            // Off in the shared mixes so their recorded histories keep their
            // shape; `tests/sim/dropped_created_at.rs` turns it on.
            drop_created_at: 0,
            wal_damage: 1,
            staging_damage: 1,
            heal: 1,
            // Off in the default mix so its recorded histories keep their
            // shape; swarm mixes draw it, and `tests/sim/survival.rs` turns
            // it on.
            hold: 0,
            vacuum_resizes: true,
            block_crash_law: false,
            lying_wal_sync: false,
            after_restart: AfterRestart::Nothing,
            // One reading per tick in the default mix, so its recorded runs
            // keep their shape; swarm mixes draw the law.
            clock_law: ClockLaw::PerTick,
            staging_fs: false,
            remote_s3: false,
            no_create_only: false,
            error_domain: false,
            overlap: false,
            // Off in the default mix so its recorded histories keep their
            // shape; swarm mixes draw it.
            kill_after_fault: false,
            app_in_tick: 0,
            verify: 0,
            truncate_pages: None,
            http_fault: 0,
            remote_parts: None,
            slice_bytes: None,
            gray: 0,
            late: 0,
            latency_tail: false,
            size_scale: 1,
            origin: Origin::of(Base::Default),
            ladder: None,
            permanent: Vec::new(),
            cap: None,
            restore_polls: 0,
            restore_budget: None,
            bulk: 0,
            volume_loss: 0,
            upload_doubt: false,
        }
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Tick,
    Commit,
    CommitInTick,
    Spill,
    Rollback,
    Vacuum,
    OtherProcessReader,
    OtherProcessCheckpoint,
    Crash,
    StoreFault,
    EnvFault,
    ClockJump,
    Shutdown,
    RequestSnapshot,
    Restore,
    Shrink,
    SecondWriter,
    DropCreatedAt,
    WalDamage,
    StagingDamage,
    Heal,
    AppInTick,
    Verify,
    OtherConnectionCommit,
    HttpFault,
}

impl Weights {
    fn table(&self) -> [(Kind, u32); 25] {
        [
            (Kind::Tick, self.tick),
            (Kind::Commit, self.commit),
            (Kind::CommitInTick, self.commit_in_tick),
            (Kind::Spill, self.spill),
            (Kind::Rollback, self.rollback),
            (Kind::Vacuum, self.vacuum),
            (Kind::OtherProcessReader, self.other_process_reader),
            (Kind::OtherProcessCheckpoint, self.other_process_checkpoint),
            (Kind::Crash, self.crash),
            (Kind::StoreFault, self.store_fault),
            (Kind::EnvFault, self.env_fault),
            (Kind::ClockJump, self.clock_jump),
            (Kind::Shutdown, self.shutdown),
            (Kind::RequestSnapshot, self.request_snapshot),
            (Kind::Restore, self.restore),
            (Kind::Shrink, self.shrink),
            (Kind::SecondWriter, self.second_writer),
            (Kind::DropCreatedAt, self.drop_created_at),
            (Kind::WalDamage, self.wal_damage),
            (Kind::StagingDamage, self.staging_damage),
            (Kind::Heal, self.heal),
            (Kind::AppInTick, self.app_in_tick),
            (Kind::Verify, self.verify),
            (Kind::OtherConnectionCommit, self.other_connection_commit),
            (Kind::HttpFault, self.http_fault),
        ]
    }

    fn total(&self) -> u64 {
        self.table()
            .iter()
            .map(|(_, w)| u64::from(*w))
            .sum::<u64>()
            .max(1)
    }

    fn pick(&self, draw: u64) -> Kind {
        let mut left = draw;
        for (kind, weight) in self.table() {
            let weight = u64::from(weight);
            if left < weight {
                return kind;
            }
            left = left.saturating_sub(weight);
        }
        Kind::Tick
    }
}

impl Weights {
    /// A mix of its own for `seed` (swarm testing): about a third of the
    /// kinds besides ticks and commits are left out, the rest weigh 1 to
    /// 100, and a vacuum may or may not resize. One fixed mix suppresses
    /// states: interleaved crashes keep compaction shallow, a page-size
    /// change leaves the second half of most histories degraded, faults
    /// rarely overlap. Drawn from the seed's own stream, so the history's
    /// stream is untouched.
    #[must_use]
    pub fn swarm(seed: Seed) -> Self {
        let entropy = SeededEntropy::new(seed.stream(12));
        let weight = |keep_always: bool| {
            let left_out = !keep_always && below(&entropy, 3) == 0;
            let drawn = u32::try_from(below(&entropy, 100).saturating_add(1)).unwrap_or(1);
            if left_out { 0 } else { drawn }
        };
        let mut mix = Self {
            tick: weight(true),
            commit: weight(true),
            commit_in_tick: weight(false),
            spill: weight(false),
            rollback: weight(false),
            vacuum: weight(false),
            other_process_reader: weight(false),
            other_process_checkpoint: weight(false),
            crash: weight(false),
            store_fault: weight(false),
            env_fault: weight(false),
            clock_jump: weight(false),
            shutdown: weight(false),
            request_snapshot: weight(false),
            restore: weight(false),
            shrink: weight(false),
            second_writer: 0,
            other_connection_commit: 0,
            drop_created_at: 0,
            wal_damage: weight(false),
            staging_damage: weight(false),
            heal: weight(false),
            hold: 0,
            vacuum_resizes: below(&entropy, 2) == 0,
            block_crash_law: false,
            lying_wal_sync: false,
            after_restart: AfterRestart::Nothing,
            clock_law: ClockLaw::PerTick,
            staging_fs: false,
            remote_s3: false,
            no_create_only: false,
            error_domain: false,
            overlap: false,
            kill_after_fault: false,
            app_in_tick: 0,
            verify: 0,
            truncate_pages: None,
            http_fault: 0,
            remote_parts: None,
            slice_bytes: None,
            gray: 0,
            late: 0,
            latency_tail: false,
            size_scale: 1,
            origin: Origin::of(Base::Swarm),
            ladder: None,
            permanent: Vec::new(),
            cap: None,
            restore_polls: 0,
            restore_budget: None,
            bulk: 0,
            volume_loss: 0,
            upload_doubt: false,
        };
        // Each draw comes after the last, so every earlier one keeps its value.
        mix.second_writer = weight(false);
        mix.block_crash_law = below(&entropy, 2) == 0;
        // A third each.
        mix.after_restart = match below(&entropy, 3) {
            0 => AfterRestart::Nothing,
            1 => AfterRestart::Redo,
            _ => AfterRestart::Busy,
        };
        // Half the redoing apps retry jobs that are not all idempotent.
        if mix.after_restart == AfterRestart::Redo && below(&entropy, 2) == 0 {
            mix.after_restart = AfterRestart::Retry;
        }
        // A disk in four lies.
        mix.lying_wal_sync = below(&entropy, 4) == 0;
        // A rate of 1 to 30 in a thousand steps, left out a third of the time.
        mix.hold = if below(&entropy, 3) == 0 {
            0
        } else {
            u32::try_from(below(&entropy, 30).saturating_add(1)).unwrap_or(1)
        };
        mix.clock_law = if below(&entropy, 2) == 0 {
            ClockLaw::PerTick
        } else {
            ClockLaw::EachRead
        };
        // Staging on the real directory store in half the swarm.
        mix.staging_fs = below(&entropy, 2) == 0;
        mix.error_domain = below(&entropy, 2) == 0;
        mix.overlap = below(&entropy, 2) == 0;
        mix.app_in_tick = weight(false);
        mix.verify = weight(false);
        // A second application connection that commits, with its own checkpoint count (a WAL
        // header written again with the same salts).
        mix.other_connection_commit = weight(false);
        mix.kill_after_fault = below(&entropy, 2) == 0;
        // The replica on the real S3 store in half the swarm, and provider faults on its requests.
        mix.remote_s3 = below(&entropy, 2) == 0;
        mix.http_fault = weight(false);
        // A store without conditional writes in a quarter of the swarm.
        mix.no_create_only = below(&entropy, 4) == 0;
        // Half the swarm sends staged files a slice a tick, of 256 bytes or
        // 1 KiB with even odds (most staged files are a few hundred bytes, and a sync step
        // stages up to 16 KiB and a transaction).
        mix.slice_bytes = (below(&entropy, 2) == 0)
            .then(|| if below(&entropy, 2) == 0 { 256 } else { 1024 })
            .and_then(std::num::NonZeroU64::new);
        // Half the swarm's S3 replicas send in parts, of 64 or 256 bytes with
        // even odds, one to three at once (a staged file is a few hundred bytes, so most are
        // then two parts or more). Drawn whatever the replica is on, so a draw added after
        // these does not depend on it.
        let part = if below(&entropy, 2) == 0 { 64 } else { 256 };
        let lanes = usize::try_from(below(&entropy, 3))
            .unwrap_or(0)
            .saturating_add(1);
        mix.remote_parts = (below(&entropy, 2) == 0)
            .then(|| crate::remote::Parts::new(part, lanes))
            .flatten();
        // Gray weather in two thirds of the swarm, at 1 to 30 steps in a
        // thousand, and the latency tail in half (`docs/decisions/D276.md`).
        mix.gray = if below(&entropy, 3) == 0 {
            0
        } else {
            u32::try_from(below(&entropy, 30).saturating_add(1)).unwrap_or(1)
        };
        mix.latency_tail = below(&entropy, 2) == 0;
        // Go's defaults in a third of the swarm; in the rest a ladder compressed so that
        // compactions, snapshots and retention come due inside the history.
        mix.ladder = if below(&entropy, 3) == 0 {
            None
        } else {
            crate::ladder::Ladder::drawn(&entropy)
        };
        mix.permanent = draw_permanent(&SeededEntropy::new(seed.stream(48)));
        // Requests that land late in two thirds of the swarm's S3 replicas.
        let lateness = SeededEntropy::new(seed.stream(49));
        if mix.remote_s3 && below(&lateness, 3) > 0 {
            mix.late = u32::try_from(below(&lateness, 60).saturating_add(1)).unwrap_or(1);
        }
        // A restore polled one to three times before each tick in three seeds of four: few
        // enough that it lives across the ticks that compact.
        mix.restore_polls = if below(&entropy, 4) == 0 {
            0
        } else {
            u8::try_from(below(&entropy, 3).saturating_add(1)).unwrap_or(1)
        };
        // Bulk loads in half the swarm, at 50 to 400 commits in a thousand.
        mix.bulk = if below(&entropy, 2) == 0 {
            0
        } else {
            u32::try_from(below(&entropy, 351).saturating_add(50)).unwrap_or(50)
        };
        // The volume lost with an outage in half the swarm, in 10 to 90 outages in a hundred.
        mix.volume_loss = if below(&entropy, 2) == 0 {
            0
        } else {
            u32::try_from(below(&entropy, 81).saturating_add(10).saturating_mul(10)).unwrap_or(100)
        };
        mix.upload_doubt = below(&entropy, 2) == 0;
        mix
    }

    /// The swarm mix of `seed` held to at most two causes of failure ([`Cause`]), each resting
    /// between two faults ([`Cap`]), with requests and store calls failing in at most a tenth of
    /// the steps each, and no request landing late in a run with an operator's mistake. Ordinary
    /// work keeps the swarm's weights.
    #[must_use]
    pub fn capped(seed: Seed) -> Self {
        let cap = Cap::drawn(&SeededEntropy::new(seed.stream(53)));
        let mut mix = Self::swarm(seed);
        // A cause that was drawn acts, though the swarm left its kind out.
        let held = |weight: u32, on: bool| if on { weight.max(10) } else { 0 };
        let (replica, local) = (cap.allows(Cause::Replica), cap.allows(Cause::Local));
        let crash = cap.allows(Cause::Crash);
        mix.crash = held(mix.crash, crash);
        mix.lying_wal_sync &= crash;
        mix.kill_after_fault &= crash;
        mix.env_fault = held(mix.env_fault, local);
        mix.second_writer = held(mix.second_writer, cap.allows(Cause::SecondWriter));
        mix.staging_damage = held(mix.staging_damage, cap.allows(Cause::StagingDamage));
        mix.wal_damage = held(mix.wal_damage, cap.allows(Cause::WalDamage));
        if cap.allows(Cause::Clock) {
            mix.clock_jump = mix.clock_jump.max(10);
        }
        mix.store_fault = 0;
        mix.http_fault = 0;
        let tenth = u32::try_from(mix.total() / 8).unwrap_or(1).max(1);
        if replica || local {
            mix.store_fault = tenth;
        }
        if replica && mix.remote_s3 {
            mix.http_fault = tenth;
        }
        if !replica {
            mix.latency_tail = false;
            mix.upload_doubt = false;
        }
        if !replica || cap.has_misuse() {
            mix.late = 0;
        }
        if !(replica && crash) {
            mix.volume_loss = 0;
        }
        mix.permanent.retain(|condition| match condition {
            crate::run::Condition::ReadersHeld => true,
            crate::run::Condition::DiskFull => local,
            crate::run::Condition::DeletesDenied
            | crate::run::Condition::RequestsFail(_)
            | crate::run::Condition::StoreDown
            | crate::run::Condition::UploadsHang
            | crate::run::Condition::CredentialsRevoked => replica,
        });
        mix.cap = Some(cap);
        mix.origin = Origin::of(Base::Capped);
        mix
    }

    /// The nightly's settings on top of this mix: the laws no mix draws, from the seed's own
    /// stream (so a replay line with `LSR_SIM_NIGHTLY_LAWS` set gets them too): with even odds, a TRUNCATE threshold of 2 to 8 frames, with other processes'
    /// readers drawn at least at weight 10. The engine truncates only after a PASSIVE at the
    /// threshold that a reader held off, so the readers are what make the low threshold reach
    /// its TRUNCATE: over seeds 1 to 300 of the mixed set, the engine's TRUNCATE ran in 8 seeds
    /// as drawn, 25 at a threshold of 4, and 36 at a threshold of 2 with the readers.
    #[must_use]
    pub fn with_nightly_laws(mut self, seed: Seed) -> Self {
        let entropy = SeededEntropy::new(seed.stream(25));
        let frames = u32::try_from(below(&entropy, 7).saturating_add(2)).unwrap_or(2);
        self.truncate_pages = (below(&entropy, 2) == 0)
            .then_some(frames)
            .and_then(std::num::NonZeroU32::new);
        if self.truncate_pages.is_some() {
            self.other_process_reader = self.other_process_reader.max(10);
        }
        self.origin.nightly_laws = true;
        self
    }

    /// The large profile's sizes on top of this mix: [`LARGE_SIZE_SCALE`] times the pages per
    /// commit, a commit that grows the database half the time instead of a sixth, and no page-size
    /// change: after one the engine is degraded for the rest of the run
    /// ([`Weights::vacuum_resizes`]), which a long history would spend nearly all of.
    #[must_use]
    pub fn with_large_sizes(mut self) -> Self {
        self.size_scale = LARGE_SIZE_SCALE;
        self.vacuum_resizes = false;
        self.restore_budget = LARGE_RESTORE_BUDGET;
        self.origin.large = true;
        self
    }

    /// What the rotating seed sets run: the default mix for half the seeds
    /// and a swarm mix for the other half, chosen by the seed.
    #[must_use]
    pub fn mixed(seed: Seed) -> Self {
        let mut mix = if seed.stream(13).is_multiple_of(2) {
            Self::default()
        } else {
            Self::swarm(seed)
        };
        mix.origin = Origin::of(Base::Mixed);
        mix
    }

    /// The command that replays a run of `seed` under this mix: `just sim-replay` with the
    /// environment settings the replay needs to build it. Derived from how the mix was made,
    /// never written by hand, so a line cannot name a mix other than the one that ran. It carries
    /// the base, the laws, the large sizes, and `hold`, `remote_s3` and `http_fault`; any other
    /// field set directly after construction is not part of it.
    #[must_use]
    pub fn replay_line(&self, seed: Seed, steps: Option<u32>) -> String {
        let mut env = self.origin.env();
        // Settings that replay reads back from the environment onto any base mix.
        if self.hold > 0 {
            env.push_str(&format!("LSR_SIM_HOLD={} ", self.hold));
        }
        if self.remote_s3 {
            env.push_str("LSR_SIM_REMOTE_S3=1 ");
        }
        if self.http_fault > 0 {
            env.push_str(&format!("LSR_SIM_HTTP_FAULT={} ", self.http_fault));
        }
        format!("{env}{}", crate::seed::replay_line(seed, steps))
    }
}

fn below(entropy: &SeededEntropy, upper: u64) -> u64 {
    entropy.below(upper.max(1))
}

fn small(entropy: &SeededEntropy, upper: u64) -> u8 {
    u8::try_from(below(entropy, upper)).unwrap_or(u8::MAX)
}

/// The shapes a run draws faults for: with `parts`, the multipart requests too, which a run
/// that sends every file in one PUT never makes.
const fn http_shapes(parts: bool) -> &'static [HttpShape] {
    const ALL: [HttpShape; 10] = [
        HttpShape::List,
        HttpShape::Head,
        HttpShape::Get,
        HttpShape::Put,
        HttpShape::DeleteObjects,
        HttpShape::ListUploads,
        HttpShape::CreateMultipart,
        HttpShape::UploadPart,
        HttpShape::Complete,
        HttpShape::Abort,
    ];
    if parts { &ALL } else { ALL.split_at(6).0 }
}

fn http_fault(entropy: &SeededEntropy, parts: bool) -> HttpFault {
    let shape = choose(entropy, http_shapes(parts)).unwrap_or(HttpShape::Put);
    let make = choose(
        entropy,
        &[
            HttpFault::SlowDown,
            HttpFault::TooManyRequests,
            HttpFault::Internal,
            HttpFault::RequestTimeout,
            HttpFault::AfterPublish,
            HttpFault::TruncateBody,
            HttpFault::WrongEtag,
            HttpFault::BodyMismatch,
            HttpFault::ConnectionReset,
        ],
    )
    .unwrap_or(HttpFault::Internal);
    match below(entropy, 4) {
        // A refused DeleteObjects comes from `DenyDeletes`: a whole one refused may be the
        // store's own best-effort cleanup, whose failure it rightly does not report. So is
        // every abort of an upload outside the boot's sweep.
        0 if !matches!(shape, HttpShape::DeleteObjects | HttpShape::Abort) => {
            HttpFault::Denied(shape, denial(entropy))
        }
        1 if below(entropy, 4) == 0 => HttpFault::DenyDeletes,
        _ => make(shape),
    }
}

fn denial(entropy: &SeededEntropy) -> DenialCode {
    choose(
        entropy,
        &[
            DenialCode::AccessDenied,
            DenialCode::AllAccessDisabled,
            DenialCode::InvalidAccessKeyId,
            DenialCode::SignatureDoesNotMatch,
            DenialCode::ExpiredToken,
            DenialCode::Unauthorized,
            DenialCode::RequestTimeTooSkewed,
            DenialCode::NoSuchBucket,
            DenialCode::KmsDisabled,
            DenialCode::KmsNotFound,
        ],
    )
    .unwrap_or(DenialCode::AccessDenied)
}

fn choose<T: Copy>(entropy: &SeededEntropy, from: &[T]) -> Option<T> {
    let at = usize::try_from(below(entropy, u64::try_from(from.len()).unwrap_or(1))).ok()?;
    from.get(at).copied()
}

fn store_error(entropy: &SeededEntropy, op: StoreOp) -> StoreError {
    if below(entropy, 3) == 0 {
        StoreError::Throttled {
            op,
            retry_after: (below(entropy, 2) == 0).then_some(Duration::from_secs(2)),
        }
    } else {
        StoreError::Transient {
            op,
            kind: ErrorKind::ConnectionReset,
        }
    }
}

fn store_fault(entropy: &SeededEntropy, weights: &Weights) -> Op {
    let target = if below(entropy, 2) == 0 {
        Target::Staging
    } else {
        Target::Remote
    };
    let op = choose(
        entropy,
        &[
            StoreOp::List,
            StoreOp::Read,
            StoreOp::Upload,
            StoreOp::Upload,
            StoreOp::Delete,
        ],
    )
    .unwrap_or(StoreOp::Upload);
    let error = if weights.error_domain {
        crate::domain::draw_store(entropy, target, op)
    } else {
        crate::domain::possible_store(target, op, store_error(entropy, op))
    };
    Op::StoreFault {
        target,
        op,
        ahead: u16::from(small(entropy, 4)),
        shape: shape(entropy, op, error, weights.upload_doubt),
    }
}

/// A fault shape that means something for `op`: the commit shapes for an
/// upload, and a rate (between 1% and 10%, until an [`Op::Heal`]) or a plain
/// error for any. Transient lying reads (`FlipByteOnRead`) and torn publishes
/// (`CorruptPublish`) are retired from the random mix (`docs/decisions/D748.md`).
pub(crate) fn shape(
    entropy: &SeededEntropy,
    op: StoreOp,
    error: StoreError,
    doubt: bool,
) -> FaultShape {
    let rate = |entropy: &SeededEntropy, err| FaultShape::Rate {
        per_mille: u16::try_from(below(entropy, 91).saturating_add(10)).unwrap_or(10),
        err,
    };
    let mut which = below(entropy, 8);
    // The draw is made either way, so a history keeps its shape across the flag.
    if doubt && op == StoreOp::Upload && matches!(which, 4..=6) {
        which = 0;
    }
    match (op, which) {
        (StoreOp::Upload, 0) if !crate::domain::refused_before_acting(&error) => {
            FaultShape::ErrorAfterPublish(error)
        }
        (StoreOp::Upload, 1) => FaultShape::SizeMismatch,
        (StoreOp::Upload, 2) => FaultShape::ChecksumMismatch,
        (_, 7) => rate(entropy, error),
        (StoreOp::List | StoreOp::Read | StoreOp::Upload | StoreOp::Delete, _) => {
            FaultShape::Error(error)
        }
    }
}

/// Damage to the WAL. [`WalOp::RewriteSameLength`] is left out: it leaves the
/// wal-index naming a generation the file no longer holds, which SQLite's
/// next open would recover and the rules never do, so the engine would wait
/// for ever on a state no real database stays in.
fn wal_damage(entropy: &SeededEntropy) -> Op {
    let seed = below(entropy, u64::MAX);
    let op = match below(entropy, 5) {
        0 => WalOp::TearHeader,
        1 => WalOp::TruncateAtFrame(u32::try_from(below(entropy, 40)).unwrap_or(0)),
        2 => WalOp::RegrowSameSalts(seed),
        3 => WalOp::RegrowWithoutCommitMarks(seed),
        _ => WalOp::FlipLastFrameBit,
    };
    Op::WalDamage {
        op,
        ticks: small(entropy, 8),
    }
}

/// Damage to staged files. A copy saved and put back later is an operator's act
/// (`docs/decisions/D173.md`) and is drawn by no generator; the scenarios have it.
fn staging_damage(entropy: &SeededEntropy) -> Op {
    match below(entropy, 7) {
        0 => Op::Meta(MetaOp::DeleteAll),
        1 => Op::StagingDamage(MetaOp::DeleteNewest),
        2 => Op::StagingDamage(MetaOp::FlipNewestByte),
        3 => Op::StagingDamage(MetaOp::TruncateNewest),
        4 => Op::StagingDamage(MetaOp::StripNewestOrigin),
        // A copy cut short under a running engine: a filesystem that kept half a write.
        5 => Op::Meta(MetaOp::TruncateNewest),
        _ => Op::Meta(MetaOp::FlipNewestByte),
    }
}

/// A lasting fault, held for up to 11 ticks, or up to 200 with `overlap`, when a third of the
/// holds are of the kinds only overlapping faults draw.
fn hold(entropy: &SeededEntropy, overlap: bool) -> Op {
    let hold = match below(entropy, 6) {
        0 => Hold::StoreDown(
            choose(
                entropy,
                &[
                    StoreOp::List,
                    StoreOp::Read,
                    StoreOp::Upload,
                    StoreOp::Delete,
                ],
            )
            .unwrap_or(StoreOp::Upload),
        ),
        1 => Hold::CredentialsRevoked,
        2 => Hold::DiskFull,
        3 => Hold::ReadersHeld,
        4 => match below(entropy, 3) {
            0 => Hold::Wal(WalOp::TearHeader),
            1 => Hold::Wal(WalOp::TruncateAtFrame(
                u32::try_from(below(entropy, 4)).unwrap_or(0),
            )),
            _ => Hold::Wal(WalOp::FlipLastFrameBit),
        },
        _ => Hold::LyingDisk,
    };
    let hold = if overlap && below(entropy, 3) == 0 {
        let seed = below(entropy, u64::MAX);
        match below(entropy, 4) {
            0 => Hold::StoreDownAll,
            1 => Hold::SecondWriter,
            2 => Hold::Wal(WalOp::RegrowSameSalts(seed)),
            _ => Hold::Wal(WalOp::RegrowWithoutCommitMarks(seed)),
        }
    } else {
        hold
    };
    // A lying disk loses power in the middle of its hold, so it keeps the short length; the
    // draw is made either way, so the history keeps its shape.
    let long = overlap
        .then(|| u8::try_from(below(entropy, 199).saturating_add(2)).unwrap_or(u8::MAX))
        .filter(|_| hold != Hold::LyingDisk);
    let ticks = long.unwrap_or_else(|| small(entropy, 10).saturating_add(2));
    Op::Hold { hold, ticks }
}

fn env_fault(entropy: &SeededEntropy, weights: &Weights) -> Op {
    let fault = match below(entropy, 4) {
        0 => EnvFault::DeleteWal,
        1 => EnvFault::WipeStaging,
        _ if weights.error_domain => match crate::domain::draw_source(entropy) {
            crate::domain::SourceDraw::Inject(op, err) => EnvFault::Source(op, err),
            crate::domain::SourceDraw::World(fault) => fault,
        },
        _ => {
            let op = choose(
                entropy,
                &[
                    SourceOp::Open,
                    SourceOp::Len,
                    SourceOp::Committed,
                    SourceOp::PageCount,
                    SourceOp::ReadPage,
                    SourceOp::BeginBarrier,
                    SourceOp::Checkpoint,
                    SourceOp::BumpSeq,
                ],
            )
            .unwrap_or(SourceOp::Len);
            let err = if below(entropy, 2) == 0 {
                SourceError::Busy
            } else {
                SourceError::Io(ErrorKind::Other)
            };
            EnvFault::Source(op, crate::domain::possible_source(op, err))
        }
    };
    Op::EnvFault(fault)
}

fn clock_jump(entropy: &SeededEntropy) -> Op {
    let millis = match below(entropy, 10) {
        0 => 0_i64
            .saturating_sub(i64::try_from(below(entropy, 60_000).saturating_add(1)).unwrap_or(1)),
        1 => 93_600_000,
        _ => i64::try_from(below(entropy, 120_000).saturating_add(1)).unwrap_or(1),
    };
    Op::ClockJump(millis)
}

fn vacuum(entropy: &SeededEntropy, resizes: bool) -> Op {
    // The draw happens either way so a history keeps its shape across the flag.
    let page_size = match below(entropy, 3) {
        0 if resizes => PageSize::new(1024),
        1 if resizes => PageSize::new(2048),
        _ => None,
    };
    Op::Vacuum { page_size }
}

fn draw(weights: &Weights, entropy: &SeededEntropy) -> Op {
    match weights.pick(below(entropy, weights.total())) {
        Kind::Tick => Op::Tick,
        Kind::Commit => Op::Commit {
            pages: small(entropy, 4)
                .saturating_add(1)
                .saturating_mul(weights.size_scale),
            grow: below(entropy, 6) < u64::from(weights.size_scale.clamp(1, 3)),
        },
        Kind::CommitInTick => Op::CommitInTick {
            pages: small(entropy, 4)
                .saturating_add(1)
                .saturating_mul(weights.size_scale),
        },
        Kind::Spill => Op::Spill,
        Kind::Rollback => Op::Rollback,
        Kind::OtherConnectionCommit => Op::OtherConnectionCommit {
            pages: small(entropy, 4).saturating_add(1),
        },
        Kind::HttpFault => Op::HttpFault(http_fault(entropy, weights.remote_parts.is_some())),
        Kind::Vacuum => vacuum(entropy, weights.vacuum_resizes),
        Kind::OtherProcessReader => Op::OtherProcessReader {
            begin: below(entropy, 2) == 0,
        },
        Kind::OtherProcessCheckpoint => Op::OtherProcessCheckpoint(
            choose(
                entropy,
                &[
                    OtherProcessMode::Passive,
                    OtherProcessMode::Restart,
                    OtherProcessMode::Truncate,
                ],
            )
            .unwrap_or(OtherProcessMode::Passive),
        ),
        Kind::Crash => Op::Crash(if below(entropy, 4) == 0 {
            CrashKind::Power
        } else {
            CrashKind::Process
        }),
        Kind::StoreFault => store_fault(entropy, weights),
        Kind::EnvFault => env_fault(entropy, weights),
        Kind::ClockJump => clock_jump(entropy),
        Kind::Shutdown => Op::Shutdown,
        Kind::RequestSnapshot => Op::RequestSnapshot,
        Kind::Restore => Op::Restore,
        Kind::Shrink => Op::Shrink {
            pages: small(entropy, 3).saturating_add(1),
        },
        Kind::SecondWriter => Op::SecondWriter {
            ticks: small(entropy, 8),
        },
        Kind::DropCreatedAt => Op::Remote(RemoteOp::DropCreatedAt),
        Kind::WalDamage => wal_damage(entropy),
        Kind::StagingDamage => staging_damage(entropy),
        Kind::Heal => Op::Heal,
        Kind::AppInTick => app_in_tick(entropy),
        Kind::Verify => Op::Verify,
    }
}

/// An [`Op::AppInTick`]: at one of the tick's first 24 calls into SQLite or before its
/// first call of a kind, half each, a commit (a sixth of them growing), a reader
/// beginning or ending, a checkpoint of each mode, a deleted WAL, or a write transaction
/// left open.
fn app_in_tick(entropy: &SeededEntropy) -> Op {
    let at = if below(entropy, 2) == 0 {
        AppAt::Call(small(entropy, 24))
    } else {
        AppAt::Before(choose(entropy, &SOURCE_OPS).unwrap_or(SourceOp::Committed))
    };
    let op = match below(entropy, 8) {
        0 | 1 => AppOp::Commit {
            pages: small(entropy, 4).saturating_add(1),
            grow: below(entropy, 6) == 0,
        },
        2 => AppOp::ReaderBegin,
        3 => AppOp::ReaderEnd,
        4 => AppOp::Checkpoint(
            choose(
                entropy,
                &[
                    OtherProcessMode::Passive,
                    OtherProcessMode::Restart,
                    OtherProcessMode::Truncate,
                ],
            )
            .unwrap_or(OtherProcessMode::Passive),
        ),
        5 => AppOp::Checkpoint(OtherProcessMode::Truncate),
        6 => AppOp::DeleteWal,
        _ => AppOp::Spill {
            pages: small(entropy, 3).saturating_add(1),
        },
    };
    Op::AppInTick { at, op }
}

/// Every call the engine makes into SQLite, by kind.
const SOURCE_OPS: [SourceOp; 10] = [
    SourceOp::Open,
    SourceOp::Len,
    SourceOp::Committed,
    SourceOp::Sync,
    SourceOp::PageCount,
    SourceOp::ReadPage,
    SourceOp::BeginBarrier,
    SourceOp::EndBarrier,
    SourceOp::Checkpoint,
    SourceOp::BumpSeq,
];

/// The history of `steps` operations that `seed` names.
///
/// Each step draws its operation from the history's stream, and then, from a
/// stream of its own, whether a hold replaces it ([`Weights::hold`]). Both
/// draws happen at every step, so the steps a hold does not replace are the
/// steps a mix with no holds draws.
#[must_use]
pub fn history(seed: Seed, steps: u32, weights: &Weights) -> Vec<Op> {
    let entropy = SeededEntropy::new(seed.stream(10));
    let holds = SeededEntropy::new(seed.stream(41));
    let weather = SeededEntropy::new(seed.stream(42));
    let lateness = SeededEntropy::new(seed.stream(50));
    let bulks = SeededEntropy::new(seed.stream(51));
    let losses = SeededEntropy::new(seed.stream(52));
    let mut previous = Previous::Other;
    let mut rested = Rested::default();
    (0..steps)
        .map(|n| {
            let mut drawn = draw(weights, &entropy);
            // Drawn at every step, as the others are.
            let bulk = bulk_pages(&bulks, weights.bulk);
            if let (Op::Commit { pages, grow }, Some(bulk)) = (&mut drawn, bulk) {
                (*pages, *grow) = (bulk, true);
            }
            let lost =
                weights.volume_loss > 0 && below(&losses, 1000) < u64::from(weights.volume_loss);
            let held = (weights.hold > 0 && below(&holds, 1000) < u64::from(weights.hold))
                .then(|| hold(&holds, weights.overlap));
            // Drawn at every step, whatever the hold did, so neither moves the other.
            let gray = (weights.gray > 0 && below(&weather, 1000) < u64::from(weights.gray))
                .then(|| gray(&weather, weights.remote_s3));
            let late = (weights.late > 0 && below(&lateness, 1000) < u64::from(weights.late))
                .then(|| late(&lateness, weights.remote_parts.is_some()));
            let step = held.or(gray).or(late).unwrap_or(drawn);
            // Holds, weather and store faults each draw from several causes.
            let step = match (weights.cap, Cause::of(&step)) {
                (Some(cap), Some(cause)) if !cap.allows(cause) => Op::Tick,
                (Some(_) | None, _) => step,
            };
            let how = below(&losses, 5);
            let before = std::mem::replace(&mut previous, Previous::of(&step));
            let step = match before {
                // The operator restarts the service once the outage is over, or the pod comes
                // back on a fresh disk.
                Previous::Outage if lost => match how {
                    0 | 1 => Op::Shutdown,
                    2 => Op::Crash(CrashKind::Process),
                    _ => Op::EnvFault(EnvFault::WipeStaging),
                },
                Previous::Restart if lost => Op::EnvFault(EnvFault::WipeStaging),
                Previous::Outage | Previous::Restart | Previous::Other => step,
            };
            match weights.cap {
                Some(cap) if !rested.allows(cap, n, &step) => {
                    previous = Previous::Other;
                    Op::Tick
                }
                Some(_) | None => step,
            }
        })
        .collect()
}

/// What the step before was, for what follows it ([`Weights::volume_loss`]).
#[derive(Clone, Copy)]
enum Previous {
    /// A hold in which the replica is down, hangs or refuses the engine.
    Outage,
    /// A crash or a shutdown.
    Restart,
    Other,
}

impl Previous {
    const fn of(op: &Op) -> Self {
        if matches!(
            op,
            Op::Hold {
                hold: Hold::StoreDown(_)
                    | Hold::CredentialsRevoked
                    | Hold::StoreDownAll
                    | Hold::Hang(_),
                ..
            }
        ) {
            Self::Outage
        } else if matches!(op, Op::Crash(_) | Op::Shutdown) {
            Self::Restart
        } else {
            Self::Other
        }
    }
}

/// The pages of a bulk load, when this step's commit is one (`rate` in a thousand).
fn bulk_pages(entropy: &SeededEntropy, rate: u32) -> Option<u8> {
    let pages = small(entropy, 73).saturating_add(24);
    (rate > 0 && below(entropy, 1000) < u64::from(rate)).then_some(pages)
}

/// A request the client gives up on that is still on its way, or one of those arriving, with even
/// odds: so a request lands a few steps to a few hundred after it was sent, or never.
fn late(entropy: &SeededEntropy, parts: bool) -> Op {
    if below(entropy, 2) == 0 {
        Op::HttpFault(HttpFault::LandsLate(
            choose(entropy, late_shapes(parts)).unwrap_or(HttpShape::Put),
        ))
    } else {
        Op::LandLate(small(entropy, 3))
    }
}

/// The requests that change the bucket, which alone matter when they land late.
const fn late_shapes(parts: bool) -> &'static [HttpShape] {
    const ALL: [HttpShape; 6] = [
        HttpShape::Put,
        HttpShape::DeleteObjects,
        HttpShape::CreateMultipart,
        HttpShape::UploadPart,
        HttpShape::Complete,
        HttpShape::Abort,
    ];
    if parts { &ALL } else { ALL.split_at(2).0 }
}

/// The longest pause [`gray`] draws, in milliseconds: two days, past the snapshot interval
/// and the snapshot retention window (a day each in Go's defaults, which the simulator runs).
pub const MAX_PAUSE_MS: u64 = 2 * 86_400_000;

/// A step of gray weather (`docs/decisions/D276.md`), a fifth each: a replica call that hangs
/// until the client gives up (one in four of them after the commit published, and with the
/// replica on S3 half of them as the HTTP request that timed out); an endpoint that hangs every
/// call of one operation for 32 to 64 ticks (long enough for the health judge's sixteen
/// retries, ticks that sync between them included); a staging disk 10 to 1000 times slower for 2 to 11
/// ticks; or a pause of the process before one of a tick's first eight clock reads, of seconds,
/// minutes or hours (a third each, up to [`MAX_PAUSE_MS`]).
#[must_use]
pub fn gray(entropy: &SeededEntropy, remote_s3: bool) -> Op {
    let op = choose(
        entropy,
        &[
            StoreOp::List,
            StoreOp::Read,
            StoreOp::Upload,
            StoreOp::Upload,
            StoreOp::Delete,
        ],
    )
    .unwrap_or(StoreOp::Upload);
    match below(entropy, 5) {
        0 if remote_s3 && below(entropy, 2) == 0 => Op::HttpFault(HttpFault::Hang(
            choose(entropy, http_shapes(false)).unwrap_or(HttpShape::Put),
        )),
        0 => {
            let after = op == StoreOp::Upload && below(entropy, 4) == 0;
            Op::StoreFault {
                target: Target::Remote,
                op,
                ahead: u16::from(small(entropy, 4)),
                shape: if after {
                    FaultShape::HangAfterPublish
                } else {
                    FaultShape::Hang
                },
            }
        }
        1 => Op::Hold {
            hold: Hold::Hang(op),
            ticks: small(entropy, 33).saturating_add(32),
        },
        2 => Op::Hold {
            hold: Hold::SlowStaging(
                u16::try_from(below(entropy, 991).saturating_add(10)).unwrap_or(10),
            ),
            ticks: small(entropy, 10).saturating_add(2),
        },
        _ => {
            let read = small(entropy, 8).saturating_add(1);
            let millis = match below(entropy, 3) {
                0 => below(entropy, 60_000).saturating_add(1_000),
                1 => below(entropy, 3_600_000).saturating_add(60_000),
                _ => {
                    below(entropy, MAX_PAUSE_MS.saturating_sub(3_600_000)).saturating_add(3_600_000)
                }
            };
            Op::Pause { read, millis }
        }
    }
}

#[cfg(test)]
mod tests;
