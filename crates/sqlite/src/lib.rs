//! The sync engine's doors on a live SQLite database in the application's process.
//!
//! [`Sqlite`] implements `lsr_core`'s `WalSource`, `PageSource` and `Checkpointer` over two
//! connections opened on SQLite's C API (`libsqlite3-sys`, through the `capi` module), the way
//! Go's `db.go` uses its pool. The reader holds one long read
//! transaction (`BEGIN; SELECT COUNT(1) FROM _litestream_seq`, `db.go:1288`), so SQLite cannot
//! checkpoint past what has been replicated; it ends only inside `Checkpointer::checkpoint`,
//! which is what moves the `ReadLockHold`. The writer takes the write barrier, the write lock and
//! the sequence bump. Both connections have a zero busy timeout: a contended lock is
//! `SourceError::Busy` at once, and the caller's policy decides what waits. The one exception is
//! a TRUNCATE checkpoint, which waits up to a second for short readers, as Go's does
//! (`checkpoint` module, `docs/decisions/D565.md`).
//!
//! The writer also carries `PRAGMA journal_size_limit` ([`SqliteConfig::journal_size_limit`],
//! 64 MiB by default). SQLite cuts the WAL file back to that size only on the connection whose
//! commit restarts the log, and after the replicator's own checkpoint that commit is the
//! sequence bump; without it the file keeps its largest size for good (upstream Litestream
//! #1605). The cut drops only bytes past the new generation's first transaction, which hold
//! frames of the generation the restart just ended, every one of them already backfilled into
//! the database file. The limit is turned off again before the connections close, because a
//! last close with a limit set truncates the WAL to zero bytes and the next start would snapshot.
//!
//! The one rule this crate exists to keep: **no descriptor on the database file or its `-shm`
//! is ever opened and closed here.** Closing any descriptor on a file drops every POSIX lock the
//! process holds on it, the application's SQLite locks included. So the committed end comes from the
//! wal-index header through SQLite's own mapping of `-shm` (the `shm` module's doc explains the guard and
//! the read), and database pages through the reader's own `sqlite3_file` (`xRead`, `xFileSize`). Only
//! the `-wal` file is opened with `std::fs`: SQLite takes no POSIX lock on it. The crate's
//! `clippy.toml` disallows the `std::fs` opens; the WAL open is the one reasoned exception.
//!
//! The application is held to the same rule, and to one more: **one SQLite library per
//! process.** Its connections must use the copy of SQLite this crate links. Each copy keeps its
//! own table of the POSIX locks it holds, so a second copy (a second system library, SQLCipher, a
//! loadable-extension build) cannot see this copy's locks and drops them when it closes a
//! descriptor on the same file: SQLite's own "multiple copies of SQLite linked into the same
//! application" corruption case. `libsqlite3-sys` declares `links = "sqlite3"`, so Cargo allows
//! one version of it per build, and an application's rusqlite, sqlx or other binding that resolves
//! within this crate's range shares the copy. Nor may the application close a descriptor it
//! opened on the database file or its `-shm` while its connections are open, for the reason above.
//!
//! **Which SQLite.** `libsqlite3-sys` 0.37 to 0.40, SQLite 3.51.3 to 3.54.1. The `identity` and
//! `shm` modules read that copy's private file and wal-index layouts, so the open checks the
//! running library against a list of verified builds and refuses any other
//! (`OpenError::SqliteBuild`; the `version` module says how a build gets onto the list). The
//! `bundled` feature, on by default, compiles the SQLite `libsqlite3-sys` bundles; an application
//! that links its own turns default features off, and its SQLite must be a listed build. The
//! `rusqlite` feature adds the setup functions that take a rusqlite connection (any rusqlite from
//! 0.39 to 0.43); [`ConnectionSetup::apply_raw`] takes any binding's raw handle.
//!
//! Errors inside the trait methods are core's `SourceError`: `Busy` for a contended lock or a
//! wal-index header a writer is mid-way through (retry), `DiskFull`, `Short` for a page past the
//! end of the file, `ReadTxLost` when the read transaction cannot be retaken (the next call
//! retakes it, in a new epoch), `Unlinked` when the WAL path no longer names the file SQLite
//! holds open (deleted, or replaced, by another process: SQLite keeps writing the deleted file,
//! out of every reader's reach), `FsyncFailed` when its sync of the WAL failed (the next sync
//! is made again, with nothing remembered), and `Io` for the rest.
//!
//! [`WriteGate`] is fail-stop's write gate: a write transaction held on a third connection of the
//! replicator's own, which stops every other writer while it holds (the `gate` module).
//! `fail_fast_while` makes a blocked write on an application connection fail at once while
//! the gate holds, instead of waiting out its busy timeout.
//!
//! `app_connection` and `check_app_connection` (feature `rusqlite`) set up and check the application's own connections
//! (`wal_autocheckpoint = 0`, PLAN section 6; never `SQLITE_FCNTL_PERSIST_WAL`, which only the
//! replicator's own two connections set, see `app_connection`).
//! [`ConnectionSetup`] first checks that the connection opens a given [`DatabaseFile`]
//! (device and inode), on a rusqlite connection or on a raw handle for an application whose
//! connections are not rusqlite's; it is here because only this crate may use `unsafe`.
//! [`Sqlite::database_file`] says which file the reader opened, from SQLite's own descriptor
//! (the `identity` module), for a caller that must not trust a second stat of the path.
//!
//! The `testing` feature adds [`testing`]: the fault-injecting VFS and the harness of the
//! real-SQLite fault suite in `tests/`.
//!
//! `unsafe` is allowed in this crate only, one reasoned `#[expect(unsafe_code)]` per site. Every
//! call into SQLite's C API is in the `capi` module; the calls through a VFS's methods and the
//! reads of SQLite's private layouts are in `pages`, `shm` and `identity`, beside the
//! explanation of each.

mod capi;
mod checkpoint;
mod conn;
mod error;
mod gate;
mod identity;
mod pages;
mod shm;
#[cfg(feature = "testing")]
pub mod testing;
mod version;

pub use conn::{
    ConnectionSetup, DEFAULT_JOURNAL_SIZE_LIMIT, DatabaseFile, Sqlite, SqliteConfig,
    create_database, read_only_rows,
};
#[cfg(feature = "rusqlite")]
pub use conn::{app_connection, check_app_connection};
pub use error::{OpenError, Refusal, SetupError, SplitOpen, SqliteError, dotted};
#[cfg(feature = "rusqlite")]
pub use gate::fail_fast_while;
pub use gate::{OpenConnections, WriteGate, WritesHeld};
/// SQLite's C interface (`libsqlite3-sys`), for the raw handle [`ConnectionSetup::apply_raw`] takes.
pub use libsqlite3_sys as ffi;
