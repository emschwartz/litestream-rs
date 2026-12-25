//! Replicate a live SQLite database in the application's process, Litestream-compatible.
//!
//! An application builds a store (`S3Store` over reqwest, `FsStore`, or its own), wraps it once
//! in an `Arc`, and starts one [`Replicator`] per database ([`Replicator::start`]) before its connection pool
//! opens. The replicator owns one OS thread and three SQLite connections, holds a read
//! transaction that pins the WAL from before the application's first write, and returns a handle.
//!
//! Nothing runs on the application's threads, no async runtime is required, and time, waiting and
//! chance come in through [`Runtime`], so tests drive all of them ([`Runtime::fake`], feature
//! `testing`). Not covered by `Runtime`: an `S3Store` signs with its own clock, and HTTP request
//! deadlines run on real time inside the HTTP client.
//!
//! No panic crosses [`Replicator::start`], [`Replicator::stop`] or [`Replicator::health`]: the
//! thread catches its own (see the `thread` module), and a thread that ends without saying
//! why, or a process forked from the one that started it, reports [`Gone`].
//!
//! # Starting, and when writes go through
//!
//! Writes are held until the first boot is judged and while fail-stop holds
//! ([`Config::if_replication_stops`]): the replicator keeps the database's write lock, so every
//! writer, in this process or another, gets SQLite's "database is locked"
//! (`docs/decisions/D192.md`).
//!
//! - The boot is judged once it has listed the replica and decided how to start. A first
//!   snapshot it asks for is taken after, while the application writes
//!   (`docs/decisions/D201.md`).
//! - [`Replicator::ready`] (a future that needs no runtime) and [`Replicator::wait_booted`] say
//!   when writes go through. [`Health::writes`] and the `WritesBlocked` and `WritesAllowed`
//!   events say whether they are held, and why.
//!
//! [`Replicator::health`] can be read at any time: one lock, no I/O.
//!
//! # The application's connections
//!
//! - Each connection the application opens may go through `Replicator::app_connection`
//!   (feature `rusqlite`, any rusqlite from 0.39 to 0.43) or [`ConnectionSetup::apply_raw`] (any
//!   binding's raw handle: sqlx, diesel, its own FFI). It is optional. It checks the connection
//!   opens this database, sets `wal_autocheckpoint = 0` (PLAN section 6), and makes a blocked
//!   write fail at once instead of after the busy timeout.
//! - Each long read the application starts may hold a [`ReaderGuard`] from
//!   [`Replicator::long_reader`]; no TRUNCATE checkpoint runs while one lives.
//!
//! # One SQLite, and which builds
//!
//! The application and the replicator share one SQLite: 3.51.3 or newer (`libsqlite3-sys` 0.37
//! to 0.40 in this workspace), so an application's rusqlite, sqlx or other binding in that range
//! builds beside this crate. The default `bundled` feature compiles the SQLite `libsqlite3-sys`
//! bundles. With default features off the application links its own, which must be 3.51.3 or
//! newer, or [`Replicator::start`] refuses it ([`StartError::SqliteBuild`],
//! `docs/decisions/D743.md`). Builds at or above 3.51.3 that CI has not verified emit a one-time
//! [`Event::UntestedSqliteBuild`] at start and continue.
//!
//! # TLS
//!
//! An `S3Store`'s TLS provider is the one the application installed as rustls's process default,
//! else aws-lc-rs, which `lsr-store-s3` enables and its credential sources use. An application
//! whose build also enables rustls's ring must install one, or building the store is
//! `ConfigError::NoTlsProvider`.
//!
//! # Stopping
//!
//! [`Replicator::stop`] runs at shutdown, after the application's connections close, and reports
//! whether everything committed reached the replica ([`StopReport`]).
//!
//! The replicator's own connections keep the WAL when they close last, and the next start
//! continues from it. An application connection that closes after them deletes the WAL, as
//! SQLite does by default, and the next start takes a snapshot (`WalMissing`). The report counts
//! the connections this replicator set up that are still open, and
//! `Event::ConnectionsStillOpen` warns of them. Connections never set up, or in another process,
//! are not seen (`docs/decisions/D402.md`).
//!
//! # Restore and verify
//!
//! [`restore`], [`verify`] and [`restore_if_missing`] are free functions over the same
//! `Arc<dyn DynStore>`, never methods on the replicator: restoring over a live database must
//! not look easy. A restore retries a failed store request as `lsr restore` does
//! (`docs/decisions/D764.md`); [`verify`] and [`trust_local`] send each request once.
//!
//! A scheduled verify (`Config::verify_interval`, off by default as in Go) restores the
//! transaction the replica holds and compares it with the live database at that transaction.
//! Its store calls run on a thread of their own, and a mismatch is a degraded state in
//! [`Health::verification`], never a stop (see the `scheduled` module).
//!
//! # One engine per meta directory
//!
//! `start` takes an exclusive lock on `<meta>/lsr-lock` and refuses with
//! [`StartError::MetaLocked`] while another replicator, in this process or another on the same
//! host, holds it (the `meta` module says on which filesystems the lock excludes).
//!
//! Go takes no lock, so a Go process on the same meta directory is not refused; nor is a
//! second writer on the bucket prefix (`start` makes no store call). Either is caught when the
//! replica shows files above everything this engine staged, which stops the replicator. A restart stops again while the
//! other writer's files are on the replica, since the boot refuses replica files nothing local
//! vouches for. It replicates once an operator has done one of three things:
//!
//! - removed the other writer's files;
//! - run `lsr trust-local` because this database is the right one ([`trust_local`], which
//!   writes a [`lsr_core::TakeoverRecord`]);
//! - restored from the replica because the replica is ([`restore`], `lsr restore`).
//!
//! # Memory
//!
//! The live heap of the library's own buffers peaks at the sum of the terms below. Each is
//! pinned by a gate that fails when the buffer grows (the tests are named). The configuration
//! terms are: part size `P` (`S3Config::with_part_size`, 5 MiB by default and 16 MiB on
//! Tigris), upload concurrency `C` (`S3Config::with_concurrency`, 5), and the compaction fan-in
//! `F` (`MAX_INPUTS`, 128).
//! Larger parts raise `C x P` and nothing else; more concurrency raises it and a restore's window.
//!
//! - **Upload:** `C x P` plus 4 MiB, the parts of the batch being sent. For a file over 10000
//!   parts of `P` (48.8 GiB at 5 MiB, 977 GiB at 100 MB) the part is the file's length over
//!   10000 instead, 524 MB at S3's 5 TiB ceiling (`docs/decisions/D208.md`). A part body is sent by
//!   reference, so nothing holds it twice: 26 MiB at the defaults, at most 84 MiB on Tigris
//!   (`crates/store-s3/tests/store-s3/memory.rs`, `an_upload_through_the_real_client_holds_five_parts`
//!   and `the_bound_follows_part_size_and_concurrency`). A part is the one unit a request
//!   must hold whole (its SHA-256 is signed before the body goes out), so this term
//!   grows with the part size the operator sets; see `docs/decisions/D212.md`.
//! - **Compaction:** the inputs' windows plus a 256 KiB output buffer that is kept for the
//!   file. A level-1 compaction reads the staged files with a 4 MiB budget shared by its
//!   inputs, at most 128 KiB and at least 32 KiB each: 6 MiB at `F` = 128
//!   (`crates/store-fs/tests/store-fs/memory.rs`, `a_full_level_one_compaction_holds_the_staging_budget`).
//!   A compaction above level 1 reads the replica with a 16 MiB budget shared by its inputs,
//!   at most a mebibyte each: 18 MiB at `F` = 128, and a merge of 16 or fewer inputs still reads
//!   a mebibyte at a time (`a_compaction_holds_its_share_of_the_budget_per_replica_input`).
//!   Over S3 each input also holds its GET's connection, about 165 KiB: 39 MiB at `F` = 128,
//!   28 MiB at 64 (`crates/store-s3/tests/store-s3/memory.rs`,
//!   `a_compaction_from_s3_holds_its_budget_and_a_connection_per_input`; `docs/decisions/D295.md`).
//!   The output buffer is allocated once, not per flush (`a_compaction_allocates_few_large_blocks`).
//! - **Replicating:** the compaction and the upload of its output at once, the busiest moment:
//!   about 30 MiB with the defaults (`a_compaction_into_s3_holds_its_inputs_and_one_batch_of_parts`).
//!   A compaction above level 1 of `F` inputs from S3 holds its 39 MiB instead of 6, to about
//!   65 MiB (the sum of the two gates above); a steady writer's merges above level 1 take
//!   a few inputs each.
//! - **Restore:** one 4 MiB chunk of the file being read plus 3 MiB: 7 MiB, whatever the
//!   database's size or the chain's length, since each file is one GET whose body is read as the
//!   decoder takes it (`a_restore_through_the_real_client_holds_one_chunk`; the same law at one
//!   to four GiB in `crates/core/tests/core/mem_big.rs`). A restore into a file ([`local::FileSink`])
//!   adds its 1 MiB run of pages (`RUN_BYTES`; `docs/decisions/D453.md`), held once, and
//!   `consecutive_pages_are_written_in_runs` pins that a run is one write.
//!   That is one stream a file, which S3 gives at a concurrency of 1. Above it, a restore from
//!   S3 also holds up to `C` spans of a file of 16 MiB or more, 10 MiB each
//!   (`docs/decisions/D312.md`, `a_restore_through_a_window_of_spans_holds_the_window`), and up
//!   to 32 files of at most 1 MiB opened ahead (`docs/decisions/D316.md`): about 82 MiB at the
//!   default of 5, about 52 MiB on R2 at its 2.
//! - **Idle:** a replicator on a quiet database holds about 1 MiB of live heap (the HTTP
//!   client's idle connections: up to 16, 160 KiB of buffers each, which only a 16-wide batch
//!   leaves open).
//! - **Snapshot:** 9 to 10 bytes a page on top of the above, 2.5 MiB at 1 GiB of 4 KiB pages and
//!   40 MiB at 16 GiB: the file's page index, which it holds while the snapshot is written (`snapshot_peak_heap_is_linear_in_pages_with_a_pinned_coefficient`; issue #64 and
//!   `docs/decisions/D213.md`). A copy of the database file also holds one read-ahead buffer of at
//!   most 256 KiB, whatever its size, kept for the source's life and served only under the read
//!   transaction it was read in
//!   (`crates/sqlite/tests/sqlite/read_ahead.rs`, `a_sequential_copy_is_one_read_per_run_and_the_pages_are_the_same`;
//!   `docs/decisions/D454.md`).
//! - **Scheduled verify:** while one runs, a restore's buffers (above: up to about 82 MiB from S3
//!   at the defaults; `docs/decisions/D772.md`) and at its peak about 60 bytes a page, 15 MiB at
//!   1 GiB of 4 KiB pages: a map entry a page for the live database, one for the restored one,
//!   and the page numbers of both while they are compared. No gate pins the bytes a page.
//!
//! Not in these bounds: SQLite's own page cache, hyper's read buffer in the `reqwest`
//! transport (about 400 KiB a connection at most, `docs/decisions/D589.md`), and what the
//! process's allocator keeps after a free: a resident size can sit well above the live heap
//! (about three times on macOS, where freed large blocks stay mapped), which no gate here sees.

#![forbid(unsafe_code)]

mod config;
mod error;
mod events;
mod exec;
mod health;
#[doc(hidden)]
pub mod local;
mod meta;
mod pace;
mod readers;
mod replicator;
mod restore;
mod runtime;
mod scheduled;
#[doc(hidden)]
pub mod stack;
mod store;
mod thread;

pub use config::{Config, NonZeroDuration, SyncLimits};
pub use error::{RestoreError, StartError, TrustLocalError};
pub use events::{ChannelSink, Event, EventReceiver, EventSink, TrustRecordUnusable};
#[doc(hidden)]
pub use exec::block_on;
pub use health::{
    AppNotice, Counters, FailStop, Gone, Health, Mismatch, OpCounters, Phase, Readiness,
    StopOutcome, StopReport, StoreCounters, Verification, VerifyFailure, VerifyOutcome, VerifyRuns,
    Writes,
};
pub use local::{
    ClearError, CreateError, IntegrityCheck, IntegrityFailure, PublishError, PublishStep,
    clear_journal_files, create_parents, remove_created,
};
pub use readers::ReaderGuard;
pub use replicator::{Ready, Replicator, StartOptions, StopFuture};
pub use restore::{
    Cancel, IfMissing, Restore, record_trust, restore, restore_if_missing, restore_if_missing_with,
    trust_local, verify,
};
#[doc(hidden)]
pub use restore::{RESTORE_LISTING_BUDGET, retried_for_restore};
#[cfg(feature = "testing")]
pub use runtime::FakeClockHandle;
pub use runtime::{CALLER_SLICE, Park, Runtime};
#[doc(hidden)]
pub use runtime::{OsEntropy, ThreadSleeper, lock};
pub use store::{BoxFuture, DynStore, DynUpload};

pub use lsr_core::{
    AppCheckpoint, AppCheckpoints, AsOfInside, CallTotals, CheckpointConfig, CheckpointMode, Clock,
    Degraded, DegradedCause, Denial, Depth, Entropy, Event as EngineEvent, Fault, FileFault,
    FileKey, FinalRetention, FinalSnapshot, FinalSnapshotFailure, Gate, IfReplicationStops,
    InventoryError, L0Retention, Maintenance, NoPlan, PlanOutcome, Report,
    RestoreError as EngineRestoreError, RestoreOptions, RestoreTarget, Restored, RootRefusal,
    Severity, SinkOp, SnapshotCause, SnapshotCauseKind, SnapshotCounts, Stall, StopCause,
    StoreError, Task, Trip, Unfinished, VerifyError, WhyBlocked, WorkCounts,
};
pub use lsr_ltx::{DbChecksum, Timestamp, Txid};
pub use lsr_sqlite::{ConnectionSetup, Refusal, SetupError, ffi};
