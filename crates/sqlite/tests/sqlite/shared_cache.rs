//! The engine's connections in a process that turned SQLite's shared cache on for every
//! connection it opens (`sqlite3_enable_shared_cache`). Connections that share a cache lock
//! whole tables against each other, so the engine's own read would refuse its own write. The
//! switch is process-wide, so the check runs in a child process.

use std::path::Path;

use lsr_core::{CheckpointMode, Checkpointer};
use lsr_sqlite::{Sqlite, read_only_rows};
use rusqlite::{Connection, ffi};
use tempfile::TempDir;

use crate::common;

const ROLE: &str = "shared-cache";
const CHECKED: &str = "checked under a shared cache";

#[test]
fn the_engines_connections_stay_out_of_a_shared_cache() {
    let dir = TempDir::new().unwrap();
    let child = common::spawn("child_process_entry", ROLE, &dir.path().join("app.db"));
    let run = child.wait_with_output().unwrap();
    let out = String::from_utf8_lossy(&run.stdout);
    // The line says the role ran: a test binary that ran nothing also exits with success.
    assert!(run.status.success() && out.contains(CHECKED), "{out}");
}

/// This file's roles for the binary's `child_process_entry` (`common::spawn`): whether `role`
/// was one of them.
pub(super) fn child(role: &str, db: &Path) -> bool {
    if role != ROLE {
        return false;
    }
    enable_shared_cache();
    let app = Connection::open(db).unwrap();
    app.execute_batch(
        "PRAGMA journal_mode = wal; CREATE TABLE t(v); INSERT INTO t VALUES ('committed')",
    )
    .unwrap();

    // The read-only connection that checks a restored database, beside an open write.
    app.execute_batch("BEGIN; INSERT INTO t VALUES ('open')")
        .unwrap();
    let uri = format!("file:{}?mode=ro", db.display());
    let checked = read_only_rows(&uri, "SELECT v FROM t", 2).map_err(|e| e.to_string());
    app.execute_batch("ROLLBACK").unwrap();

    // The replicator's two: the sequence bump writes the table its own read transaction has
    // read, and a PASSIVE checkpoint runs beside an application's open read.
    let mut engine = Sqlite::open(db).unwrap();
    let bumped = engine.bump_seq().map_err(|e| e.to_string());
    app.execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
    let passive = engine
        .checkpoint(CheckpointMode::Passive)
        .map(|run| run.busy)
        .map_err(|e| e.to_string());

    assert_eq!(
        (checked, bumped, passive),
        (Ok(vec!["committed".to_owned()]), Ok(()), Ok(false))
    );
    println!("{CHECKED}");
    true
}

#[expect(unsafe_code, reason = "sqlite3_enable_shared_cache is a C call")]
fn enable_shared_cache() {
    // SAFETY: sets one process-wide flag; this process has opened no connection yet.
    let rc = unsafe { ffi::sqlite3_enable_shared_cache(1) };
    assert_eq!(rc, ffi::SQLITE_OK);
}
