//! The doors from core to SQLite and to the files beside it.
//!
//! Core decides; these traits do. Nothing in core opens the WAL, reads the
//! wal-index, stats a file or runs a pragma except through them, so the
//! simulator can stand a fake in for each and script every fault below.
//!
//! The one read that matters most is [`WalSource::committed`]: the frame
//! count, the salts and `nBackfill` come from a single read of the wal-index
//! header, never two. Go takes the count from `PRAGMA wal_checkpoint(NOOP)` and
//! then rereads the WAL header to learn the generation (`db.go:1927-1960`),
//! which leaves a window where the generation changes between the two.

use std::io::{self, Read, Seek};

use lsr_ltx::{DbPages, PageNo, Timestamp};
use lsr_wal::{CommittedEnd, OpenError, Salts, WalReader};
use thiserror::Error;

use crate::position::{ReadLockHold, WalFileLen};

#[cfg(any(test, feature = "testing"))]
mod fake;
#[cfg(any(test, feature = "testing"))]
pub use fake::{
    CheckpointCall, CheckpointEffect, CheckpointScript, FakeCheckpointer, FakeDb, FakeWal, SourceOp,
};

/// What went wrong reaching SQLite or a local file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum SourceError {
    /// A read, write or stat failed.
    #[error("local I/O failed ({0})")]
    Io(io::ErrorKind),
    /// The disk has no room.
    #[error("the disk is full")]
    DiskFull,
    /// An fsync failed: the bytes it covered may not be durable, so a caller
    /// writes them again from scratch and never fsyncs the old file twice.
    #[error("fsync failed")]
    FsyncFailed,
    /// SQLite reported busy, or the wal-index header is mid-update (its two copies differ).
    #[error("SQLite is busy")]
    Busy,
    /// The checkpoint was not attempted: the application's readers hold the WAL, and
    /// a TRUNCATE would wait on them. Nothing is wrong with SQLite.
    #[error("the application's readers hold the WAL")]
    ReadersHeld,
    /// The step needs to write to the database, and the replicator holds every writer out
    /// (fail-stop's write gate: its own write transaction on a connection of its own, see
    /// `crate::failstop`). It was not attempted: nothing is wrong with SQLite, and the step waits
    /// until writes are allowed again.
    #[error("the replicator holds the application's writes")]
    WritesHeld,
    /// A database page read returned fewer bytes than a page.
    #[error("short read of page {pgno:?}")]
    Short {
        /// The page.
        pgno: PageNo,
    },
    /// The WAL file was deleted while it was open.
    #[error("the WAL file was unlinked")]
    Unlinked,
    /// The read transaction could not be retaken after a checkpoint.
    #[error("the read transaction was lost")]
    ReadTxLost,
}

/// One read of the wal-index.
///
/// This is the header at `-shm` offset 0, read under the read lock:
/// the two 48-byte copies must be equal with a valid `aCksum`; `mxFrame` is at
/// byte 16, `aSalt` at byte 32, `nBackfill` at byte 96. Unequal copies mean a
/// writer is mid-update and the read is `SourceError::Busy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedRead {
    end: CommittedEnd,
    backfilled: u32,
    epoch: ReadLockHold,
}

impl CommittedRead {
    /// A read taken under the hold `epoch`; `None` when `backfilled` exceeds
    /// the frame count, which no wal-index holds.
    #[must_use]
    pub const fn new(end: CommittedEnd, backfilled: u32, epoch: ReadLockHold) -> Option<Self> {
        if backfilled > end.frame_count() {
            None
        } else {
            Some(Self {
                end,
                backfilled,
                epoch,
            })
        }
    }

    /// The hold of the read transaction this read was taken under. It comes
    /// with the read, not from a second call, so nothing can retake the
    /// transaction between the two.
    #[must_use]
    pub const fn epoch(&self) -> ReadLockHold {
        self.epoch
    }

    /// The committed end and the generation it counts frames of.
    #[must_use]
    pub const fn end(&self) -> CommittedEnd {
        self.end
    }

    /// How many frames of this generation SQLite has copied into the database file.
    #[must_use]
    pub const fn backfilled(&self) -> u32 {
        self.backfilled
    }

    /// Whether every frame is in the database file. A connection on read mark 0
    /// has no committed end of its own, but this read answers anyway.
    #[must_use]
    pub const fn fully_backfilled(&self) -> bool {
        self.backfilled == self.end.frame_count()
    }

    /// Whether the wal-index names a generation with no frame in it that the
    /// WAL file's header, whose salts are `header`, does not name.
    ///
    /// SQLite resets the wal-index before it writes the new header: a log
    /// restart whose header write failed, a truncating checkpoint whose
    /// truncate failed, and its recovery of a header-only WAL (which leaves the
    /// salts at zero) all stop here until the next commit writes a header.
    /// Either way the database file holds everything the index counted: a
    /// restart or a truncate needs every frame backfilled first, and a recovery
    /// that read no header found no frame.
    #[must_use]
    pub fn reset_ahead_of(&self, header: Salts) -> bool {
        self.end.frame_count() == 0 && self.end.salts() != header
    }
}

/// Result of opening a WAL file and reading its header.
pub type OpenedWal<R> = Result<WalReader<R>, OpenError>;

/// The WAL file and the wal-index beside it.
#[expect(
    clippy::len_without_is_empty,
    reason = "len is a fallible stat answering None for no file; an is_empty would blur that"
)]
pub trait WalSource {
    /// The open WAL file.
    type Wal: Read + Seek;

    /// Opens the WAL; `None` means there is no WAL file.
    ///
    /// # Errors
    /// [`SourceError`] when the file exists and cannot be opened.
    fn open(&mut self) -> Result<Option<Self::Wal>, SourceError>;

    /// Opens the WAL and reads its header; `None` means there is no WAL file.
    ///
    /// The default wraps [`Self::open`] in [`WalReader::open`] (seek plus read). Implementations
    /// backed by an OS file override this with [`WalReader::open_file`] so positional reads use
    /// `pread` (`FileExt::read_at` on Unix) without a separate seek syscall.
    ///
    /// # Errors
    /// [`SourceError`] when opening the file fails; the inner [`OpenError`] when reading or
    /// decoding the WAL header fails.
    fn open_reader(&mut self) -> Result<Option<OpenedWal<Self::Wal>>, SourceError> {
        Ok(self.open()?.map(WalReader::open))
    }

    /// The WAL file's length on disk; `None` when there is no file.
    ///
    /// # Errors
    /// [`SourceError`] when the stat fails.
    fn len(&mut self) -> Result<Option<WalFileLen>, SourceError>;

    /// One read of the wal-index.
    ///
    /// # Errors
    /// [`SourceError::Busy`] while a writer is mid-update; others when the read fails.
    fn committed(&mut self) -> Result<CommittedRead, SourceError>;

    /// Which hold of the read transaction the answers above belong to now;
    /// [`CommittedRead::epoch`] is the one a given read was taken under.
    fn epoch(&self) -> ReadLockHold;

    /// Makes every byte written to the WAL so far durable: an fsync of the
    /// file (`F_FULLFSYNC` on macOS). The engine calls it after a committed
    /// read and before it stages a frame that read counts, so nothing staged
    /// is a frame a power loss can take back; under `synchronous = NORMAL`
    /// SQLite itself syncs the WAL only before a checkpoint.
    ///
    /// # Errors
    /// [`SourceError::FsyncFailed`] when the sync failed. The kernel reports a
    /// failed writeback once and then calls the pages clean, so a later sync
    /// that succeeds proves nothing about them. The engine goes on as Go does
    /// (`docs/decisions/D173.md`): the failed step stages nothing, and the next
    /// step syncs again. An implementation remembers nothing across calls.
    fn sync(&mut self) -> Result<(), SourceError>;

    /// When the database was last written: the later of the database file's and the WAL
    /// file's modified times, the WAL's counted only while it holds a frame (SQLite creates an
    /// empty WAL when a connection opens it, which writes nothing). `None` when the platform
    /// gives no modified time. The replicator reports its progress against it.
    ///
    /// # Errors
    /// [`SourceError`] when a stat fails.
    fn modified(&mut self) -> Result<Option<Timestamp>, SourceError>;
}

/// The database file, read for snapshots.
pub trait PageSource {
    /// The database file length over the page size.
    ///
    /// # Errors
    /// [`SourceError`] when the stat fails.
    fn page_count(&mut self) -> Result<DbPages, SourceError>;

    /// Reads one page into `buf`, which is exactly one page long.
    ///
    /// # Errors
    /// [`SourceError::Short`] when the file ends inside the page (Go ignores
    /// short reads, `db.go:2493`); others when the read fails.
    fn read_page(&mut self, pgno: PageNo, buf: &mut [u8]) -> Result<(), SourceError>;
}

/// How hard a checkpoint tries. These are the only two modes Go's own policy
/// uses (`db.go:1524`, `1546`, `1555`, `1580`); its RESTART and FULL path
/// (`db.go:2743-2751`) is dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Copy what no reader needs and return.
    Passive,
    /// Copy everything, then truncate the WAL file to zero bytes; busy while a reader or the
    /// engine's own read holds frames back. After a [`Self::PassiveWaiting`] that copied every
    /// frame it waits, for what is left of that PASSIVE's bound, for readers on older marks to
    /// end, and never once a commit has landed past the engine's read (`docs/decisions/D565.md`).
    Truncate,
    /// Copy everything, waiting for readers, and leave the WAL as it is: its frame counts stay
    /// real, so a caller can tell exactly which frames were copied. The cure after a failed WAL
    /// sync runs it to prove what it copied (issue #197).
    Full,
    /// A PASSIVE that waits, for a bounded time, for readers on older snapshots to end so it
    /// can copy every frame, then retakes the read transaction. It runs under the barrier ahead
    /// of a TRUNCATE: with writers held out, readers that begin meanwhile need no frame it would
    /// copy, so a stream of short overlapping readers cannot hold it back for ever, and the read
    /// it retakes over a fully copied WAL is one that lets the TRUNCATE restart it
    /// (`docs/decisions/D565.md`).
    PassiveWaiting,
    /// Copy what no reader needs, from the writer connection, and keep the read transaction:
    /// the engine's own read holds the copy at or below its mark, so it copies only frames the
    /// engine has staged and never lets the WAL restart. It takes no write lock, so the
    /// application writes on while it runs (`docs/decisions/D307.md`).
    Backlog,
}

/// What a checkpoint reported: SQLite's three result columns, plus the epoch
/// of the read transaction retaken afterwards. Go discards `busy`
/// (`db.go:2838-2848`); here the caller decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointRun {
    /// The checkpoint could not finish.
    pub busy: bool,
    /// Frames in the WAL when it ended.
    pub log: u32,
    /// Frames copied into the database file.
    pub checkpointed: u32,
    /// The epoch of the read transaction retaken after the checkpoint.
    pub epoch: ReadLockHold,
    /// For a TRUNCATE: no other copy of SQLite in this process had the database's wal-index
    /// open, before the call or after it. Another copy keeps locks of its own, which the
    /// engine's read cannot hold back, so without this a TRUNCATE proves nothing. Always true
    /// for the other modes.
    pub one_sqlite: bool,
}

/// The write barrier on `_litestream_lock`, held between `begin_barrier` and `end_barrier`.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a barrier must be ended with Checkpointer::end_barrier"]
pub struct Barrier(u64);

impl Barrier {
    /// A token with the implementation's own id.
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// The implementation's id.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.0
    }
}

/// Everything the checkpoint protocol does to SQLite besides reading.
pub trait Checkpointer {
    /// `BEGIN; INSERT INTO _litestream_lock (id) VALUES (1)` (Go `db.go:2660-2674`).
    ///
    /// # Errors
    /// [`SourceError::Busy`] when a writer holds the lock; [`SourceError::WritesHeld`] while
    /// the replicator holds the application's writes; others on failure.
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError>;

    /// Rolls the barrier back.
    ///
    /// # Errors
    /// [`SourceError`] when the rollback fails.
    fn end_barrier(&mut self, barrier: Barrier) -> Result<(), SourceError>;

    /// Releases the read transaction, runs `PRAGMA wal_checkpoint(mode)`, then
    /// takes the read transaction again (Go `db.go:2805-2849`). A TRUNCATE instead runs on the
    /// writer connection and keeps the read transaction: the epoch does not move, and the
    /// engine's read makes it busy when anything was committed since that read began.
    ///
    /// # Errors
    /// [`SourceError::ReadTxLost`] when the retake fails, whatever the checkpoint itself
    /// answered; [`SourceError::WritesHeld`] while the replicator holds the application's
    /// writes; others on failure, with the read transaction held.
    fn checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointRun, SourceError>;

    /// Ends the read transaction and takes it again, copying nothing: the new hold's mark is
    /// the committed end. The checkpoint protocol calls it under the barrier, so that end is
    /// the one its seal staged.
    ///
    /// # Errors
    /// [`SourceError::ReadTxLost`] when the retake fails; others on failure.
    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError>;

    /// Writes the frame that moves the WAL past the checkpoint (Go `db.go:1667`).
    ///
    /// # Errors
    /// [`SourceError::WritesHeld`] while the replicator holds the application's writes;
    /// [`SourceError`] when the write fails.
    fn bump_seq(&mut self) -> Result<(), SourceError>;
}
