//! The checkpoint, the write barrier and the sequence bump.
//!
//! A PASSIVE checkpoint runs on the reader through `sqlite3_wal_checkpoint_v2`, after its
//! read transaction ends and before it is retaken, as Go defers the retake (`db.go:3328-3376`).
//! Ending and retaking is what moves the [`ReadLockHold`]. A TRUNCATE runs on the writer
//! connection instead and leaves the read transaction, and so the hold, as it was: the engine's
//! read is what makes a TRUNCATE busy when anything was committed since the hold began
//! (`lsr_core`'s checkpoint protocol). The C call, not the pragma, because its result
//! code tells a checkpoint that ran but was blocked by readers (`SQLITE_BUSY` with both frame
//! counts set: `busy` in the run) from one that never ran because another connection held the
//! checkpoint lock (`SQLITE_BUSY` with counts of -1: [`SourceError::Busy`]); the pragma reports
//! both as `busy = 1`.
//!
//! Ahead of a TRUNCATE the PASSIVE waits (`CheckpointMode::PassiveWaiting`): asked again after
//! SQLite's default busy handler's waits while readers on older snapshots keep it from copying
//! every frame. The barrier keeps writers out meanwhile, so every reader that begins sees the
//! WAL's end and needs nothing it would copy: short readers that always overlap cannot hold it
//! back. A read retaken over a WAL copied to its end sits on read mark 0, the one mark that does
//! not keep a TRUNCATE from restarting the WAL, and the TRUNCATE after it then waits too, with
//! what is left of the same budget, for the readers that began before the copy finished (and,
//! first, for an application write transaction that holds the write lock). It stops waiting the
//! moment the wal-index shows a commit past the engine's read: that commit keeps the TRUNCATE
//! busy on the engine's own read, which no wait ends. Both waits sleep with the backend's lock
//! held, as any call into it holds it. Go's connection has a
//! one-second busy timeout and its TRUNCATE waits inside SQLite the same way; the two waits here
//! share that second (docs/decisions/D565.md).
//!
//! A backlog copy is a PASSIVE on the writer connection too, after [`Checkpointer::renew_read`]
//! moved the read to the WAL's end under the barrier: it copies everything below that read with
//! no lock of ours held, so no application writer waits for it.

use std::ffi::c_int;
use std::io;

use crate::capi::{Handle, default_delay};
use crate::conn::Inner;
use crate::error::{rc_error, source_error};
use crate::shm::Header;
use crate::{Sqlite, ffi};
use lsr_core::{Barrier, CheckpointMode, CheckpointRun, Checkpointer, ReadLockHold, SourceError};

fn wal_checkpoint(conn: Handle<'_>, mode: CheckpointMode) -> (c_int, c_int, c_int) {
    let mode = match mode {
        CheckpointMode::Passive | CheckpointMode::PassiveWaiting | CheckpointMode::Backlog => {
            ffi::SQLITE_CHECKPOINT_PASSIVE
        }
        CheckpointMode::Truncate => ffi::SQLITE_CHECKPOINT_TRUNCATE,
    };
    conn.wal_checkpoint(mode)
}

/// How long the waiting PASSIVE and the TRUNCATE after it may keep writers out, together, in
/// milliseconds: Go's busy timeout (`DefaultBusyTimeout`).
const TRUNCATE_WAIT_MS: c_int = 1_000;

/// What a waiting PASSIVE that copied every frame leaves the TRUNCATE after it: the wal-index
/// header its retaken read began on, and what is left of the wait.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TruncateWait {
    held: Header,
    left_ms: c_int,
}

impl TruncateWait {
    /// How long the TRUNCATE sleeps before it asks again after busy wait `count` (from 0), with
    /// the wal-index header reading `now`; `None` to give up. Never once anything was committed
    /// after the engine's read began (or the header cannot be read whole, as while a writer
    /// commits): the TRUNCATE is then busy on that read whatever it waits for.
    fn wait_ms(&self, count: c_int, now: Result<Header, crate::shm::NotReady>) -> Option<c_int> {
        let held = &self.held;
        let unchanged = now.is_ok_and(|now| {
            (now.change, now.mx_frame, now.salt1, now.salt2)
                == (held.change, held.mx_frame, held.salt1, held.salt2)
        });
        default_delay(count, self.left_ms).filter(|_ms| unchanged)
    }
}

/// The PASSIVE ahead of a TRUNCATE, with the read transaction ended: asked again after each of
/// SQLite's default waits while it stops short of the WAL's end, for at most
/// [`TRUNCATE_WAIT_MS`]. The read comes back whatever SQLite answered; when the copy reached the
/// end, the hold carries the rest of the wait to the TRUNCATE.
fn passive_waiting(inner: &mut Inner) -> Result<(c_int, c_int, c_int), SourceError> {
    inner.end_read()?;
    let sleep = inner.reader.handle().sleeper();
    let (mut count, mut slept): (c_int, c_int) = (0, 0);
    let (rc, log, checkpointed) = loop {
        let run = wal_checkpoint(inner.reader.handle(), CheckpointMode::Passive);
        let (rc, log, checkpointed) = run;
        // Only a PASSIVE that ran and stopped short waits: one refused the checkpoint lock, or
        // one that failed, is the answer.
        if rc & 0xff != ffi::SQLITE_OK || checkpointed >= log {
            break run;
        }
        let Some(ms) = default_delay(count, TRUNCATE_WAIT_MS) else {
            break run;
        };
        sleep(ms);
        slept = slept.saturating_add(ms);
        count = count.saturating_add(1);
    };
    inner
        .begin_read()
        .map_err(|_lost| SourceError::ReadTxLost)?;
    if rc & 0xff == ffi::SQLITE_OK
        && checkpointed >= log
        && let Ok(held) = inner.wal_index_header()
        // The read began over a WAL copied to its end, so on mark 0. A torn read leaves the
        // TRUNCATE to ask once, as it always did.
        && held.backfilled >= held.mx_frame
    {
        inner.truncate_wait = Some(TruncateWait {
            held,
            left_ms: TRUNCATE_WAIT_MS.saturating_sub(slept),
        });
    }
    Ok((rc, log, checkpointed))
}

/// How many descriptors this process holds on the file at `path` (capped at 2 once a second
/// descriptor is found), `None` when they cannot be listed. One copy of SQLite opens `-shm`
/// once for all its connections in a process (`unixOpenSharedMemory`) and keeps its locks in
/// that one node, so a second descriptor is another copy (or another opener) on the wal-index
/// whose locks this copy cannot see.
#[cfg(unix)]
fn descriptors_on(path: &std::path::Path) -> Option<usize> {
    use std::os::unix::fs::MetadataExt;
    let target = std::fs::metadata(path).ok()?;
    let listed = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    let mut found = 0_usize;
    for entry in std::fs::read_dir(listed).ok()? {
        // A descriptor closed since the listing (the listing's own among them) names nothing.
        // macOS reports devfs's device for a `/dev/fd` entry, so there only the inode is
        // compared: a match on another file system's inode counts one too many, which costs a
        // snapshot, never a proof.
        if let Ok(meta) = std::fs::metadata(entry.ok()?.path())
            && (cfg!(target_os = "macos") || meta.dev() == target.dev())
            && meta.ino() == target.ino()
        {
            found = found.saturating_add(1);
            if found > 1 {
                break;
            }
        }
    }
    Some(found)
}

#[cfg(not(unix))]
const fn descriptors_on(_path: &std::path::Path) -> Option<usize> {
    None
}

/// Whether readers blocked the checkpoint, and its two frame counts; an error when it did not run.
pub(crate) fn sort_run(
    rc: c_int,
    log: c_int,
    checkpointed: c_int,
) -> Result<(bool, u32, u32), SourceError> {
    let busy = match rc & 0xff {
        ffi::SQLITE_OK => false,
        ffi::SQLITE_BUSY => true,
        _ => return Err(rc_error(rc)),
    };
    // -1 means it never ran: another connection held the checkpoint lock, or not WAL.
    let (Ok(log), Ok(checkpointed)) = (u32::try_from(log), u32::try_from(checkpointed)) else {
        return Err(if busy {
            SourceError::Busy
        } else {
            SourceError::Io(io::ErrorKind::InvalidData)
        });
    };
    Ok((busy, log, checkpointed))
}

impl Checkpointer for Sqlite {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        let mut inner = self.lock();
        inner.same_database()?;
        inner.begin_writer().map(Barrier::new)
    }

    fn end_barrier(&mut self, barrier: Barrier) -> Result<(), SourceError> {
        self.lock().end_writer(barrier.id())
    }

    fn checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        let mut inner = self.lock();
        inner.same_database()?;
        let (rc, log, checkpointed, check_shm) = if mode == CheckpointMode::Backlog {
            let (rc, log, checkpointed) = wal_checkpoint(inner.free_writer()?, mode);
            if rc & 0xff == ffi::SQLITE_LOCKED {
                return Err(SourceError::Busy);
            }
            (rc, log, checkpointed, None)
        } else if mode == CheckpointMode::Truncate {
            let wait = inner.truncate_wait.take();
            let writer = inner.free_writer()?;
            let (rc, log, checkpointed) = match wait {
                Some(wait) => {
                    let inner = &*inner;
                    let sleep = inner.writer.handle().sleeper();
                    inner
                        .writer
                        .handle()
                        .wal_checkpoint_waiting(ffi::SQLITE_CHECKPOINT_TRUNCATE, |count| {
                            wait.wait_ms(count, inner.wal_index_header())
                                .map(sleep)
                                .is_some()
                        })
                        .map_err(|e| source_error(&e))?
                }
                None => wal_checkpoint(writer, mode),
            };
            // The writer inside a transaction: SQLite ran nothing.
            if rc & 0xff == ffi::SQLITE_LOCKED {
                return Err(SourceError::Busy);
            }
            // Only a TRUNCATE that succeeded relies on the single-SQLite proof (D263, D746):
            // busy and failed runs never use it, and scanning after releasing the backend lock
            // avoids holding the lock across the descriptor walk.
            let shm = (rc & 0xff == ffi::SQLITE_OK).then(|| inner.shm_path());
            (rc, log, checkpointed, shm)
        } else if mode == CheckpointMode::PassiveWaiting {
            let (rc, log, checkpointed) = passive_waiting(&mut inner)?;
            (rc, log, checkpointed, None)
        } else {
            inner.end_read()?;
            let (rc, log, checkpointed) = wal_checkpoint(inner.reader.handle(), mode);
            // The read transaction comes back whether or not the checkpoint ran, as Go defers it.
            // One that does not is the answer whatever the checkpoint's was: the caller takes any
            // other error as the read still held.
            inner
                .begin_read()
                .map_err(|_lost| SourceError::ReadTxLost)?;
            (rc, log, checkpointed, None)
        };
        let epoch = inner.epoch;
        drop(inner);
        let (busy, log, checkpointed) = sort_run(rc, log, checkpointed)?;
        let one_sqlite = match check_shm {
            Some(shm) => !busy && descriptors_on(&shm) == Some(1),
            None => mode != CheckpointMode::Truncate,
        };
        Ok(CheckpointRun {
            busy,
            log,
            checkpointed,
            epoch,
            one_sqlite,
        })
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        let mut inner = self.lock();
        inner.end_read()?;
        inner
            .begin_read()
            .map_err(|_lost| SourceError::ReadTxLost)?;
        Ok(inner.epoch)
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        let mut inner = self.lock();
        inner.same_database()?;
        inner
            .free_writer()?
            .exec(
                "INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET seq = seq + 1",
            )
            .map_err(|e| source_error(&e))
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, c_char, c_void};

    use rusqlite::Connection;

    use super::*;

    #[expect(
        unsafe_code,
        reason = "SQLite calls the authorizer through a C function pointer"
    )]
    extern "C" fn deny_rollback(
        _arg: *mut c_void,
        action: c_int,
        what: *const c_char,
        _two: *const c_char,
        _db: *const c_char,
        _trigger: *const c_char,
    ) -> c_int {
        if action != ffi::SQLITE_TRANSACTION || what.is_null() {
            return ffi::SQLITE_OK;
        }
        // SAFETY: for SQLITE_TRANSACTION SQLite passes the operation as a NUL-terminated string.
        let what = unsafe { CStr::from_ptr(what) };
        if what.to_bytes() == b"ROLLBACK" {
            ffi::SQLITE_DENY
        } else {
            ffi::SQLITE_OK
        }
    }

    /// Sets or clears the writer's authorizer on the raw handle (rusqlite before 0.40 refuses an
    /// authorizer on a handle it does not own).
    #[expect(unsafe_code, reason = "sqlite3_set_authorizer is a C call")]
    fn deny_rollbacks(sqlite: &Sqlite, on: bool) {
        let db = sqlite.lock().writer.handle().as_ptr();
        // SAFETY: the writer is open for the test and used by this thread alone; the callback is
        // a plain function with no state.
        let rc = unsafe {
            ffi::sqlite3_set_authorizer(db, on.then_some(deny_rollback), std::ptr::null_mut())
        };
        assert_eq!(rc, ffi::SQLITE_OK);
    }

    fn open() -> (tempfile::TempDir, std::path::PathBuf, Sqlite) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let app = Connection::open(&path).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v);")
            .unwrap();
        let sqlite = Sqlite::open(&path).unwrap();
        (dir, path, sqlite)
    }

    fn seq(path: &std::path::Path) -> Option<i64> {
        Connection::open(path)
            .unwrap()
            .query_row("SELECT seq FROM _litestream_seq WHERE id = 1", [], |row| {
                row.get(0)
            })
            .ok()
    }

    /// A release whose ROLLBACK fails leaves the writer's transaction open. The next bump must
    /// not run inside it, where the next lock's ROLLBACK would undo it unseen.
    #[test]
    fn a_bump_after_a_release_that_failed_is_committed() {
        let (_dir, path, mut sqlite) = open();
        let barrier = sqlite.begin_barrier().unwrap();
        deny_rollbacks(&sqlite, true);
        assert!(
            sqlite.end_barrier(barrier).is_err(),
            "the ROLLBACK was refused"
        );
        deny_rollbacks(&sqlite, false);
        sqlite.bump_seq().unwrap();
        assert_eq!(seq(&path), Some(1), "another connection sees the bump");
        let barrier = sqlite.begin_barrier().unwrap();
        sqlite.end_barrier(barrier).unwrap();
        assert_eq!(seq(&path), Some(1), "the next barrier's release kept it");
    }

    /// A bump while a lock is outstanding would run inside the lock's transaction: refused.
    #[test]
    fn a_bump_under_a_lock_is_refused() {
        let (_dir, path, mut sqlite) = open();
        let barrier = sqlite.begin_barrier().unwrap();
        assert_eq!(
            sqlite.bump_seq(),
            Err(SourceError::Io(io::ErrorKind::InvalidInput))
        );
        sqlite.end_barrier(barrier).unwrap();
        sqlite.bump_seq().unwrap();
        assert_eq!(seq(&path), Some(1));
    }

    /// A backlog copy runs on the writer and keeps the read: it copies only below the read, so a
    /// read moved to the WAL's end first lets it copy everything with no lock of ours held.
    #[test]
    fn a_backlog_copy_keeps_the_read_and_copies_below_it() {
        let (_dir, path, mut sqlite) = open();
        let app = Connection::open(&path).unwrap();
        for _ in 0..4 {
            app.execute("INSERT INTO t (v) VALUES (randomblob(3000))", [])
                .unwrap();
        }
        let held = sqlite.lock().epoch;
        let run = sqlite.checkpoint(CheckpointMode::Backlog).unwrap();
        assert!(run.checkpointed < run.log, "{run:?}");
        assert_eq!(run.epoch, held, "the copy kept the read");
        let renewed = sqlite.renew_read().unwrap();
        assert_ne!(renewed, held);
        let run = sqlite.checkpoint(CheckpointMode::Backlog).unwrap();
        assert_eq!((run.busy, run.checkpointed), (false, run.log), "{run:?}");
        assert_eq!(run.epoch, renewed);
        app.execute("INSERT INTO t (v) VALUES (1)", []).unwrap();
    }

    /// A backlog copy while a lock is outstanding would run inside the lock's transaction:
    /// refused, as every other call on the writer is.
    #[test]
    fn a_backlog_copy_under_a_lock_is_refused() {
        let (_dir, _path, mut sqlite) = open();
        let barrier = sqlite.begin_barrier().unwrap();
        assert_eq!(
            sqlite.checkpoint(CheckpointMode::Backlog),
            Err(SourceError::Io(io::ErrorKind::InvalidInput))
        );
        sqlite.end_barrier(barrier).unwrap();
    }

    /// The TRUNCATE after a waiting PASSIVE waits while nothing was committed past the engine's
    /// read, for what is left of the shared budget, and not at all once a commit landed.
    #[test]
    fn a_truncate_waits_only_while_nothing_was_committed() {
        let held = Header {
            change: 7,
            mx_frame: 40,
            salt1: 1,
            salt2: 2,
            backfilled: 40,
        };
        let wait = TruncateWait { held, left_ms: 3 };
        assert_eq!(wait.wait_ms(0, Ok(held)), Some(1));
        assert_eq!(wait.wait_ms(1, Ok(held)), Some(2));
        assert_eq!(wait.wait_ms(2, Ok(held)), None, "the budget is spent");
        let copied = Header {
            backfilled: 41,
            ..held
        };
        assert_eq!(
            wait.wait_ms(0, Ok(copied)),
            Some(1),
            "another checkpoint copied"
        );
        for moved in [
            Header {
                change: 8,
                mx_frame: 41,
                ..held
            },
            Header { change: 8, ..held },
            Header {
                salt1: 2,
                mx_frame: 40,
                ..held
            },
        ] {
            assert_eq!(wait.wait_ms(0, Ok(moved)), None, "{moved:?}");
        }
        assert_eq!(wait.wait_ms(0, Err(crate::shm::NotReady::Torn)), None);
    }

    #[test]
    fn checkpoint_results_sort_by_code_and_counts() {
        assert_eq!(sort_run(ffi::SQLITE_OK, 4, 4), Ok((false, 4, 4)));
        assert_eq!(sort_run(ffi::SQLITE_BUSY, 4, 1), Ok((true, 4, 1)));
        assert_eq!(sort_run(ffi::SQLITE_BUSY, -1, -1), Err(SourceError::Busy));
        assert_eq!(
            sort_run(ffi::SQLITE_OK, -1, -1),
            Err(SourceError::Io(io::ErrorKind::InvalidData))
        );
        assert_eq!(
            sort_run(ffi::SQLITE_FULL, -1, -1),
            Err(SourceError::DiskFull)
        );
        assert_eq!(
            sort_run(ffi::SQLITE_IOERR_WRITE, -1, -1),
            Err(SourceError::Io(io::ErrorKind::Other))
        );
    }
}
