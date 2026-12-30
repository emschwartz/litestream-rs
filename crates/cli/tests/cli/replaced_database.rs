//! The database file replaced under a running `lsr replicate`, its `-wal` left in place
//! (`mv good.db app.db`), through the built `lsr`. The application is this process, so the two
//! hold SQLite's locks as two programs do.
//!
//! The replicator's connections then hold a file with no name, and the application writes to the
//! same WAL on top of the new one. Staged on top of the old file's pages those frames restore to
//! a database that never existed, and a checkpoint by the replicator copies them into the
//! nameless file and out of the application's reach. The replicator must stop at the last state
//! of the old file, leave the WAL alone, and never continue the old history in a later start.

use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Instant;

use lsr_replica::{DynStore, restore};
use lsr_store_fs::FsStore;
use rusqlite::Connection;
use tempfile::TempDir;

use crate::common::{Daemon, PATIENCE, database, lsr, rows, write};

type Rows = Vec<(i64, Vec<u8>)>;

const ROWS: usize = 300;

/// A replicated database whose newest state is a bad update, with a good copy from before it
/// moved over the path.
struct Replaced {
    dir: TempDir,
    db: PathBuf,
    replica: PathBuf,
    config: PathBuf,
    /// The running replicator; `None` between a stop and the next start.
    daemon: Option<Daemon>,
    /// The application's connection to the new file, open from its first commit on: a last close
    /// by the application would checkpoint and delete the WAL.
    app: Option<Connection>,
    /// The state the replica held before the file was replaced.
    before: Rows,
}

fn replicate(config: &Path) -> Daemon {
    let mut command = lsr();
    command
        .arg("replicate")
        .args(["-config", config.to_str().unwrap(), "-log-level", "debug"]);
    Daemon::spawn(command)
}

/// The rows of the database at `path`, which must be sound.
fn sound_rows(path: &Path) -> Rows {
    let conn = Connection::open(path).unwrap();
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok", "{}", path.display());
    rows(&conn)
}

/// Asks until `done` says yes, for at most [`PATIENCE`]; every ask is a read of the state waited on.
#[expect(
    clippy::disallowed_methods,
    reason = "a failure bound on a wait for another process, never a pacing wait"
)]
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let began = Instant::now();
    while !done() {
        assert!(began.elapsed() < PATIENCE, "{what}");
        std::thread::yield_now();
    }
}

/// How many frames the WAL at `conn`'s path holds. A PASSIVE checkpoint reports it.
fn wal_frames(conn: &Connection) -> i64 {
    conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| row.get(1))
        .unwrap()
}

impl Replaced {
    /// `paused` stops the daemon's process just before the file is replaced, so it sees none of
    /// what follows.
    fn new(paused: bool) -> Self {
        let dir = TempDir::new().unwrap();
        let db = dir.path().join("app.db");
        let replica = dir.path().join("replica");
        let config = dir.path().join("lsr.yml");
        let text = format!(
            "shutdown-sync-timeout: 100ms\ndbs:\n  - path: {}\n    monitor-interval: 20ms\n    \
             checkpoint-interval: 50ms\n    replica:\n      path: {}\n      sync-interval: 20ms\n",
            db.display(),
            replica.display()
        );
        std::fs::write(&config, text).unwrap();
        let app = database(&db);
        app.execute_batch("CREATE INDEX by_v ON t(v)").unwrap();
        write(&app, ROWS);
        let mut site = Self {
            daemon: Some(replicate(&config)),
            app: None,
            before: rows(&app),
            dir,
            db,
            replica,
            config,
        };
        site.wait_for_replica(&rows(&app));

        let good = site.dir.path().join("good.db");
        app.backup(
            rusqlite::MAIN_DB,
            &good,
            None::<fn(rusqlite::backup::Progress)>,
        )
        .unwrap();
        drop(database(&good));

        app.execute_batch("UPDATE t SET v = randomblob(2000)")
            .unwrap();
        site.before = rows(&app);
        let bad = site.before.clone();
        site.wait_for_replica(&bad);
        // The bad update is in the database file alone, no longer in the WAL SQLite would lay
        // over the good copy.
        until("the WAL never restarted", || wal_frames(&app) <= 4);
        drop(app);
        if paused {
            site.daemon().signal("STOP");
        }
        std::fs::rename(&good, &site.db).unwrap();
        site
    }

    fn daemon(&mut self) -> &mut Daemon {
        self.daemon.as_mut().unwrap()
    }

    /// Sends `signal` and waits for the daemon to end.
    fn stop(&mut self, signal: &str) -> (ExitStatus, Vec<String>) {
        let daemon = self.daemon.take().unwrap();
        daemon.signal(signal);
        daemon.finish()
    }

    /// The replica's newest state, which must restore to a sound database.
    fn newest(&self) -> Rows {
        let store: Arc<dyn DynStore> = Arc::new(FsStore::new(&self.replica));
        let to = self.dir.path().join("restored.db");
        for suffix in ["", "-wal", "-shm"] {
            drop(std::fs::remove_file(format!("{}{suffix}", to.display())));
        }
        restore(&*store, &to, &lsr_replica::Restore::default()).unwrap();
        sound_rows(&to)
    }

    /// Waits until the replica's newest state is `want`.
    fn wait_for_replica(&mut self, want: &Rows) {
        self.daemon().wait_for(&["msg=uploaded", "Put("]);
        until("the replica never got there", || self.newest() == *want);
    }

    /// Three commits by the application on the new file.
    fn commit_three(&mut self) {
        let app = Connection::open(&self.db).unwrap();
        lsr_sqlite::app_connection(&app).unwrap();
        for id in 1..=3 {
            app.execute(
                "UPDATE t SET v = CAST('after the swap' AS BLOB) WHERE id = ?1",
                [id],
            )
            .unwrap();
        }
        self.app = Some(app);
        self.assert_commits_kept();
    }

    fn live(&self) -> Rows {
        sound_rows(&self.db)
    }

    /// The application's three commits are in the database it reads.
    fn assert_commits_kept(&self) {
        let kept = self
            .live()
            .iter()
            .filter(|(_, v)| v == b"after the swap")
            .count();
        assert_eq!(kept, 3, "the application's commits after the swap");
    }

    /// A start over the new file: the replica takes its state whole, and follows it.
    fn assert_next_start_follows_the_new_file(mut self) {
        self.daemon = Some(replicate(&self.config));
        let live = self.live();
        self.wait_for_replica(&live);
        write(self.app.as_ref().unwrap(), 2);
        let live = self.live();
        self.wait_for_replica(&live);
        self.assert_commits_kept();
        // The start after that finds the file it followed: one snapshot answers a replacement,
        // not one a start.
        let (_killed, first) = self.stop("KILL");
        let snapshot = |line: &String| line.contains("DatabaseReplaced");
        assert!(first.iter().any(snapshot), "{first:#?}");
        self.daemon = Some(replicate(&self.config));
        write(self.app.as_ref().unwrap(), 1);
        let live = self.live();
        self.wait_for_replica(&live);
        let (_killed, second) = self.stop("KILL");
        assert!(!second.iter().any(snapshot), "{second:#?}");
    }
}

/// The running replicator reports the replacement, uploads nothing from it and checkpoints
/// nothing, so the application keeps its commits; the start after a clean stop takes the new
/// file's state whole.
#[test]
fn a_file_replaced_with_its_wal_kept_degrades_and_the_next_start_snapshots() {
    let mut site = Replaced::new(false);
    site.commit_three();
    site.daemon()
        .wait_for(&["msg=\"replication degraded\"", "WalUnlinked"]);
    site.assert_commits_kept();
    assert_eq!(
        site.newest(),
        site.before,
        "the replica's state is untouched"
    );
    let (status, lines) = site.stop("TERM");
    assert_ne!(status.code(), Some(0), "{lines:#?}");
    // The stop closes the replicator's connections, and a last close checkpoints.
    site.assert_commits_kept();
    assert_eq!(site.newest(), site.before, "nor by the stop");
    site.assert_next_start_follows_the_new_file();
}

/// A replicator killed before it could see the replacement leaves nothing behind that says so
/// but what it recorded about the file it followed.
#[test]
fn a_file_replaced_just_before_a_kill_is_not_continued_by_the_next_start() {
    let mut site = Replaced::new(true);
    site.commit_three();
    drop(site.stop("KILL"));
    assert_eq!(site.newest(), site.before);
    site.assert_next_start_follows_the_new_file();
}
