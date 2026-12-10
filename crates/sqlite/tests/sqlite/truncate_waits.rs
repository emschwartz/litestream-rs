//! A TRUNCATE checkpoint past readers that overlap, on real SQLite (docs/decisions/D565.md).
//!
//! The engine's own read must sit on read mark 0 for its TRUNCATE to restart the WAL, which
//! takes a PASSIVE that copied every frame under the barrier, and a TRUNCATE succeeds only once
//! no reader holds a mark above 0. Readers here end only when the engine is inside the call
//! that has to wait for them, seen from another thread through the wal-index and the write
//! lock, so a call that does not wait finds them still there.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use lsr_core::{CheckpointMode, CheckpointOutcome, SourceOp};
use lsr_sqlite::testing::Stepper;
use rusqlite::Connection;

use crate::truncate_proof::{HOOK, Hooked, connect};

/// The frames SQLite has copied into the database file, as `PRAGMA wal_checkpoint(NOOP)` reports
/// them on `conn`.
fn backfilled(conn: &Connection) -> i64 {
    conn.query_row("PRAGMA wal_checkpoint(NOOP)", [], |row| row.get(2))
        .unwrap()
}

/// Spins until `ready` or `done`.
fn until(done: &AtomicBool, ready: impl Fn() -> bool) {
    while !ready() && !done.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
}

/// Whether another connection holds the write lock: a probe's `BEGIN IMMEDIATE` is busy.
fn write_lock_held(probe: &Connection) -> bool {
    if probe.execute_batch("BEGIN IMMEDIATE").is_err() {
        return true;
    }
    probe.execute_batch("ROLLBACK").unwrap();
    false
}

/// One reader began before the last commit, so the PASSIVE under the barrier stops at its mark;
/// another began after it, on a mark above 0, so a TRUNCATE that does not wait is busy. Each
/// ends only once the engine's call that must outlast it is running. The PASSIVE ahead of the
/// TRUNCATE waits for the first and copies everything; the TRUNCATE waits for the second and
/// empties the WAL.
#[test]
fn a_truncate_waits_out_readers_that_end_during_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut stepper = Stepper::<Hooked>::new(dir.path(), 1024).unwrap();
    let (db, vfs_name) = (stepper.db().to_owned(), stepper.vfs().name().to_owned());
    for _ in 0..4 {
        stepper.write(700).unwrap();
    }
    let older = connect(&db, &vfs_name);
    older
        .execute_batch("BEGIN; SELECT count(*) FROM t;")
        .unwrap();
    for _ in 0..4 {
        stepper.write(700).unwrap();
    }
    let newer = connect(&db, &vfs_name);
    newer
        .execute_batch("BEGIN; SELECT count(*) FROM t;")
        .unwrap();
    stepper.sync().unwrap();
    let probe = connect(&db, &vfs_name);
    let start = backfilled(&probe);

    // The engine's checkpoint calls, counted before each: the waiting PASSIVE, then the TRUNCATE.
    let asked = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&asked);
    HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |op: SourceOp| {
            if op == SourceOp::Checkpoint {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        }));
    });
    let done = Arc::new(AtomicBool::new(false));
    let readers = {
        let (asked, done) = (Arc::clone(&asked), Arc::clone(&done));
        std::thread::spawn(move || {
            until(&done, || asked.load(Ordering::SeqCst) >= 1);
            // The PASSIVE ran and stopped at the older reader's mark.
            until(&done, || backfilled(&probe) > start);
            older.execute_batch("COMMIT").unwrap();
            until(&done, || asked.load(Ordering::SeqCst) >= 2);
            // The TRUNCATE holds the write lock: it is past the point a reader joins its WAL.
            until(&done, || write_lock_held(&probe));
            newer.execute_batch("COMMIT").unwrap();
        })
    };
    let outcome = stepper.checkpoint(CheckpointMode::Truncate);
    done.store(true, Ordering::SeqCst);
    readers.join().unwrap();
    HOOK.with(|hook| hook.borrow_mut().take());
    assert_eq!(outcome.unwrap(), CheckpointOutcome::Truncated);
    // Emptied, then the engine's own frame (the sequence bump) in a new generation.
    let frame = 24 + 1024;
    assert_eq!(std::fs::metadata(stepper.wal()).unwrap().len(), 32 + frame);
}
