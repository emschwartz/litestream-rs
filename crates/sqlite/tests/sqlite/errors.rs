//! One test per error the backend returns: `OpenError` and `SetupError` at the boundary, and the
//! `SourceError` variants the trait methods produce on a live database. (The refusals of the
//! guard, `OpenError::PageSize` and the result-code sorting are unit tests inside the crate:
//! a real SQLite never reaches them from the outside.)

use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::Duration;

use lsr_core::{CheckpointMode, Checkpointer, PageSource, SourceError, WalSource};
use lsr_ltx::{PageNo, PageSize};
use lsr_sqlite::testing::{Effect, Fault, FaultVfs, FileKind, Op};
use lsr_sqlite::{
    ConnectionSetup, DatabaseFile, OpenConnections, OpenError, SetupError, Sqlite, SqliteConfig,
    WritesHeld, app_connection, check_app_connection,
};
use rusqlite::Connection;
use rusqlite::ffi;
use rusqlite::limits::Limit;
use tempfile::TempDir;

fn app(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::ZERO).unwrap();
    conn
}

fn fresh() -> (TempDir, PathBuf, Connection) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.db");
    let conn = app(&path);
    conn.query_row("PRAGMA journal_mode = wal", [], |_row| Ok(()))
        .unwrap();
    conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    (dir, path, conn)
}

#[test]
fn open_a_missing_database_is_a_sqlite_error_and_creates_nothing() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("missing.db");
    let err = Sqlite::open(&path).unwrap_err();
    assert!(
        matches!(&err, OpenError::Sqlite { path: p, .. } if *p == path),
        "{err:?}"
    );
    assert!(!path.exists(), "no empty database was created");
}

#[test]
fn open_with_an_unknown_vfs_is_a_sqlite_error() {
    let (_dir, path, _app) = fresh();
    let config = SqliteConfig {
        vfs: Some("no-such-vfs".to_owned()),
        ..SqliteConfig::default()
    };
    let err = Sqlite::open_with(&path, &config).unwrap_err();
    assert!(matches!(err, OpenError::Sqlite { .. }), "{err:?}");
    let named = SqliteConfig {
        vfs: Some("unix".to_owned()),
        ..SqliteConfig::default()
    };
    Sqlite::open_with(&path, &named).unwrap();
}

#[test]
fn open_an_in_memory_database_is_not_wal() {
    let err = Sqlite::open(Path::new(":memory:")).unwrap_err();
    assert!(
        matches!(&err, OpenError::NotWal { mode } if mode == "memory"),
        "{err:?}"
    );
}

#[test]
fn a_failing_setup_pragma_is_a_sqlite_error() {
    let (_dir, path, _app) = fresh();
    let conn = app(&path);
    conn.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 8).unwrap();
    assert!(matches!(app_connection(&conn), Err(SetupError::Sqlite(_))));
    assert!(matches!(
        check_app_connection(&conn),
        Err(SetupError::Sqlite(_))
    ));
}

#[test]
fn check_reports_automatic_checkpoints_left_on() {
    let (_dir, path, _app) = fresh();
    let conn = app(&path);
    assert!(matches!(
        check_app_connection(&conn),
        Err(SetupError::AutocheckpointOn { pages: 1000 })
    ));
    app_connection(&conn).unwrap();
    check_app_connection(&conn).unwrap();
    conn.pragma_update(None, "wal_autocheckpoint", 250).unwrap();
    assert!(matches!(
        check_app_connection(&conn),
        Err(SetupError::AutocheckpointOn { pages: 250 })
    ));
}

/// `synchronous = OFF` syncs nothing, so a power loss can take back commits the replica
/// already holds; the check refuses it and accepts NORMAL and FULL.
#[test]
fn check_refuses_a_connection_that_never_syncs() {
    let (_dir, path, _app) = fresh();
    let conn = app(&path);
    app_connection(&conn).unwrap();
    conn.pragma_update(None, "synchronous", "OFF").unwrap();
    assert!(matches!(
        check_app_connection(&conn),
        Err(SetupError::SynchronousOff)
    ));
    for level in ["NORMAL", "FULL", "EXTRA"] {
        conn.pragma_update(None, "synchronous", level).unwrap();
        check_app_connection(&conn).unwrap();
    }
}

/// The application's pool: every connection set up and checked. The replicator's connections are
/// the ones that keep the WAL, so it survives when the pool closes first and is deleted when
/// the pool closes last (docs/decisions.md D123).
#[test]
fn app_helpers_on_a_pooled_connection() {
    let (_dir, path, first) = fresh();
    let mut pool = vec![first];
    pool.extend((0..3).map(|_| app(&path)));
    for conn in &pool {
        app_connection(conn).unwrap();
    }
    for conn in &pool {
        check_app_connection(conn).unwrap();
    }
    let live = Sqlite::open(&path).unwrap();
    for (n, conn) in (0_i64..).zip(&pool) {
        conn.execute("INSERT INTO t(v) VALUES (?1)", [n]).unwrap();
    }
    let wal = live.wal_path();
    drop(pool);
    drop(live);
    assert!(wal.exists(), "the replicator closed last and kept the WAL");
    let last = app(&path);
    app_connection(&last).unwrap();
    // A connection that never read the database has no WAL open, and its close leaves the file.
    last.execute("INSERT INTO t(v) VALUES (4)", []).unwrap();
    let live = Sqlite::open(&path).unwrap();
    drop(live);
    drop(last);
    assert!(
        !wal.exists(),
        "an application connection closed last and deleted the WAL"
    );
}

#[test]
fn a_contended_write_lock_is_busy() {
    let (_dir, path, app) = fresh();
    let mut live = Sqlite::open(&path).unwrap();
    app.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(live.begin_barrier().err(), Some(SourceError::Busy));
    assert_eq!(live.bump_seq().err(), Some(SourceError::Busy));
    app.execute_batch("ROLLBACK").unwrap();
    live.bump_seq().unwrap();
}

#[test]
fn a_page_past_the_end_is_short_and_a_wrong_buffer_is_invalid_input() {
    let (_dir, path, _app) = fresh();
    let mut live = Sqlite::open(&path).unwrap();
    live.checkpoint(CheckpointMode::Passive).unwrap();
    let size = PageSize::new(4096).unwrap();
    let pages = live.page_count().unwrap().get();
    let beyond = PageNo::new(pages + 1, size).unwrap();
    let mut buf = vec![0; 4096];
    assert_eq!(
        live.read_page(beyond, &mut buf),
        Err(SourceError::Short { pgno: beyond })
    );
    let mut small = vec![0; 100];
    assert_eq!(
        live.read_page(PageNo::new(1, size).unwrap(), &mut small),
        Err(SourceError::Io(std::io::ErrorKind::InvalidInput))
    );
}

#[test]
fn ending_a_lock_that_is_not_held_is_invalid_input() {
    let (_dir, path, _app) = fresh();
    let mut live = Sqlite::open(&path).unwrap();
    let barrier = live.begin_barrier().unwrap();
    let stale = lsr_core::Barrier::new(barrier.id().wrapping_add(7));
    assert_eq!(
        live.end_barrier(stale),
        Err(SourceError::Io(std::io::ErrorKind::InvalidInput))
    );
    live.end_barrier(barrier).unwrap();
}

/// The table the read transaction selects from is gone: the retake after a checkpoint fails,
/// every read until it is back is `ReadTxLost`, and the next read after that pins a new epoch.
#[test]
fn a_read_transaction_that_cannot_be_retaken_is_lost_until_it_can() {
    let (_dir, path, app) = fresh();
    let mut live = Sqlite::open(&path).unwrap();
    let first = live.epoch();
    app.execute_batch("DROP TABLE _litestream_seq").unwrap();
    assert_eq!(
        live.checkpoint(CheckpointMode::Passive).err(),
        Some(SourceError::ReadTxLost)
    );
    assert_eq!(live.committed().err(), Some(SourceError::ReadTxLost));
    assert_eq!(live.page_count().err(), Some(SourceError::ReadTxLost));
    app.execute_batch("CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER)")
        .unwrap();
    live.committed().unwrap();
    assert_eq!(live.epoch(), first.next(), "a new hold of the read lock");
}

/// A checkpoint on a backend whose one armed call fails, with the table the read transaction
/// selects from there to retake it or gone.
fn failed_checkpoint(
    name: &str,
    kind: FileKind,
    op: Op,
    code: i32,
    mode: CheckpointMode,
    retakes: bool,
) -> SourceError {
    let (_dir, path, app) = fresh();
    let vfs = FaultVfs::register(&format!("lsr-errors-{name}-{mode:?}-{retakes}")).unwrap();
    let config = SqliteConfig {
        vfs: Some(vfs.name().to_owned()),
        ..SqliteConfig::default()
    };
    let mut live = Sqlite::open_with(&path, &config).unwrap();
    let first = live.epoch();
    if !retakes {
        app.execute_batch("DROP TABLE _litestream_seq").unwrap();
    }
    vfs.arm(Fault {
        kind,
        op,
        nth: NonZeroU32::MIN,
        effect: Effect::Error(code),
    });
    vfs.set_window(true);
    let failed = live.checkpoint(mode).unwrap_err();
    vfs.set_window(false);
    assert_eq!(vfs.fired().len(), 1, "the checkpoint met the fault");
    if retakes {
        assert_eq!(live.epoch(), first.next(), "the read is held again");
        live.committed().unwrap();
    } else {
        assert_eq!(live.committed().err(), Some(SourceError::ReadTxLost));
    }
    failed
}

/// A checkpoint that fails gives its own error only while the read transaction is held again:
/// a read that could not be retaken is `ReadTxLost` whatever SQLite answered, so the caller
/// never takes the hold for one still open. The PASSIVE that waits ahead of a TRUNCATE gives up
/// its read the same way and answers the same.
#[test]
fn a_failed_checkpoint_whose_read_cannot_be_retaken_is_a_lost_read() {
    let cases = [
        // The checkpoint lock is held elsewhere: nothing ran.
        (
            "busy",
            FileKind::Main,
            Op::ShmLock,
            ffi::SQLITE_BUSY,
            SourceError::Busy,
        ),
        (
            "full",
            FileKind::Main,
            Op::Write,
            ffi::SQLITE_FULL,
            SourceError::DiskFull,
        ),
        (
            "io",
            FileKind::Main,
            Op::Write,
            ffi::SQLITE_IOERR_WRITE,
            SourceError::Io(std::io::ErrorKind::Other),
        ),
    ];
    let modes = [CheckpointMode::Passive, CheckpointMode::PassiveWaiting];
    let got = cases.map(|(name, kind, op, code, _own)| {
        modes.map(|mode| {
            [true, false].map(|retakes| failed_checkpoint(name, kind, op, code, mode, retakes))
        })
    });
    let want = cases
        .map(|(_name, _kind, _op, _code, own)| modes.map(|_mode| [own, SourceError::ReadTxLost]));
    assert_eq!(
        got, want,
        "[read retaken, read lost] for each failure, plain and waiting"
    );
}

/// A reopen's first hold of the read transaction is not the closed one's first hold: a position
/// pinned under the old open must never count as pinned under the new one.
#[test]
fn a_reopen_never_repeats_an_epoch_of_the_open_before() {
    let (_dir, path, _app) = fresh();
    let mut before = Sqlite::open(&path).unwrap();
    let old = before.committed().unwrap().epoch();
    drop(before);
    let mut after = Sqlite::open(&path).unwrap();
    assert_ne!(after.committed().unwrap().epoch(), old);
    assert_ne!(after.epoch(), old);
}

/// A TRUNCATE that ran but could not finish under another reader is a run with `busy` set and
/// the read transaction retaken.
#[test]
fn a_checkpoint_blocked_by_readers_reports_busy_in_the_run() {
    let (_dir, path, app) = fresh();
    let mut live = Sqlite::open(&path).unwrap();
    let first = live.epoch();
    app.execute("INSERT INTO t(v) VALUES (zeroblob(5000))", [])
        .unwrap();
    let reader = Connection::open(&path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _n: i64 = reader
        .query_row("SELECT COUNT(1) FROM t", [], |row| row.get(0))
        .unwrap();
    let run = live.checkpoint(CheckpointMode::Truncate).unwrap();
    assert!(run.busy, "{run:?}");
    assert_eq!(
        run.epoch, first,
        "a TRUNCATE keeps the engine's read transaction"
    );
}

/// The setup a replicator on `database` hands out, its writes never held.
fn setup(database: &DatabaseFile) -> ConnectionSetup {
    ConnectionSetup::new(database.clone(), WritesHeld::new(), OpenConnections::new())
}

/// A connection is set up only for the database it names: an in-memory one has no file, one on
/// another file is refused, and a second path to the same file (a hard link) is the same file.
#[test]
fn setup_checks_which_file_the_connection_opens() {
    let (dir, path, original) = fresh();
    let database = DatabaseFile::of(&path).unwrap();
    // The other name gets its own `-wal` and `-shm`, which SQLite refuses to read beside an
    // open connection by the first name; closing it leaves one name in use.
    drop(original);
    let memory = Connection::open_in_memory().unwrap();
    assert!(matches!(
        setup(&database).apply(&memory),
        Err(SetupError::NoFile)
    ));
    let (_other_dir, other, _other_app) = fresh();
    assert!(matches!(
        setup(&database).apply(&app(&other)),
        Err(SetupError::OtherDatabase)
    ));
    let linked = dir.path().join("linked.db");
    std::fs::hard_link(&path, &linked).unwrap();
    let conn = app(&linked);
    setup(&database).apply(&conn).unwrap();
    check_app_connection(&conn).unwrap();
}

/// The file is replaced at its path after the open and before the identity check: the path now
/// names the new file, but the identity is the one SQLite opened, read from its descriptor.
#[cfg(unix)]
#[test]
fn the_opened_file_is_told_by_its_descriptor_after_the_path_is_replaced() {
    let (dir, path, app) = fresh();
    let original = DatabaseFile::of(&path).unwrap();
    let live = Sqlite::open(&path).unwrap();
    drop(app);
    let (_other_dir, other, other_app) = fresh();
    drop(other_app);
    let moved = dir.path().join("moved.db");
    std::fs::rename(&path, &moved).unwrap();
    std::fs::rename(&other, &path).unwrap();
    let now = DatabaseFile::of(&path).unwrap();
    assert_ne!(now, original, "the path names the replacement");
    assert_eq!(live.database_file(), Ok(Some(original)));
}

/// A VFS other than SQLite's unix ones keeps its own file layout: the identity cannot be read,
/// and the answer says so rather than guess.
#[test]
fn another_vfs_cannot_tell_which_file_it_opened() {
    let (_dir, path, _app) = fresh();
    let vfs = lsr_sqlite::testing::FaultVfs::register("lsr-errors-identity").unwrap();
    let config = SqliteConfig {
        vfs: Some(vfs.name().to_owned()),
        ..SqliteConfig::default()
    };
    let live = Sqlite::open_with(&path, &config).unwrap();
    assert_eq!(live.database_file(), Ok(None));
}

#[test]
fn a_connection_whose_file_is_gone_cannot_be_checked() {
    let (dir, path, _app) = fresh();
    let database = DatabaseFile::of(&path).unwrap();
    let doomed = dir.path().join("doomed.db");
    let conn = app(&doomed);
    conn.execute_batch("CREATE TABLE t(x)").unwrap();
    std::fs::remove_file(&doomed).unwrap();
    assert!(matches!(
        setup(&database).apply(&conn),
        Err(SetupError::Stat(std::io::ErrorKind::NotFound))
    ));
}

/// The raw-handle form does what the rusqlite form does, and leaves the handle open.
#[test]
fn a_raw_handle_is_set_up_and_stays_open() {
    let (_dir, path, _app) = fresh();
    let database = DatabaseFile::of(&path).unwrap();
    let conn = app(&path);
    #[expect(
        unsafe_code,
        reason = "rusqlite hands out the raw handle only through an unsafe fn"
    )]
    // SAFETY: the handle is used only while `conn` lives, by this thread.
    let handle = unsafe { conn.handle() };
    #[expect(
        unsafe_code,
        reason = "the test hands over the raw handle an application would"
    )]
    // SAFETY: `handle` is open on this crate's SQLite and used by no other thread during the call.
    let set_up = unsafe { setup(&database).apply_raw(handle) };
    set_up.unwrap();
    check_app_connection(&conn).unwrap();
    conn.execute_batch("INSERT INTO t(v) VALUES (x'01')")
        .unwrap();
}
/// A relative path that starts with `file:` is the file of that name, never a URI the bundled
/// SQLite (`SQLITE_USE_URI`) would read: opened as one, `file://<dir>/app.db` is the database
/// `app.db` of `<dir>`, which exists, so this open would succeed.
#[test]
fn a_path_starting_with_file_colon_is_never_read_as_a_uri() {
    let (dir, path, _conn) = fresh();
    let as_uri = format!("file://{}", path.display());
    let err = Sqlite::open(Path::new(&as_uri)).unwrap_err();
    assert!(matches!(err, OpenError::Sqlite { .. }), "{err:?}");
    assert!(path.exists());
    // A name made of query syntax is not the in-memory database it would ask for.
    let not_memory = Path::new("file:app.db?mode=memory");
    Sqlite::open(not_memory).unwrap_err();
    assert!(!dir.path().join("file:app.db?mode=memory").exists());
}
