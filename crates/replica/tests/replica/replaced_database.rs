//! Which database file the staged files follow, across restarts (`lsr-database`): the WAL kept
//! beside a replaced file still continues them, so only the record tells the next start.

use crate::common;

use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{Site, assert_same, config, stopped_on_system_clock, wait};
use lsr_core::SnapshotCauseKind;
use lsr_replica::{Health, Replicator};
use lsr_replica::{Restore, StartError, StartOptions, restore};

fn start(site: &Site, store: std::sync::Arc<dyn lsr_replica::DynStore>) -> Replicator {
    Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            ..StartOptions::default()
        },
    )
    .unwrap()
}

fn record(site: &Site) -> std::path::PathBuf {
    site.dir.path().join(".app.db-litestream/lsr-database")
}

fn caught_up(health: &Health) -> bool {
    health.replicated.is_some()
        && health.synced.map(|(txid, _)| txid) == health.replicated.map(|(txid, _)| txid)
        && health.unreplicated_since.is_none()
}

/// Starts over the file at the path, waits for the replica, stops, and says how many snapshots
/// the start took because the file was another one.
fn replaced_snapshots(site: &Site) -> u64 {
    let replicator = start(site, site.store());
    let health = wait(&replicator, caught_up);
    stopped_on_system_clock(&replicator);
    health
        .counters
        .snapshots
        .get(SnapshotCauseKind::DatabaseReplaced)
}

/// Another file with the same content at the path, and the first one at `keep`. The connection is
/// the application's on the new file: without one, the replicator's stop is SQLite's last close,
/// which deletes the WAL.
fn copy_over(site: &Site, keep: &Path) -> rusqlite::Connection {
    let copy = site.path("copy");
    std::fs::copy(&site.db, &copy).unwrap();
    std::fs::rename(&site.db, keep).unwrap();
    std::fs::rename(&copy, &site.db).unwrap();
    let app = rusqlite::Connection::open(&site.db).unwrap();
    lsr_sqlite::app_connection(&app).unwrap();
    assert_eq!(Site::rows(&app).len(), 3);
    app
}

/// A start over a replaced file that never gets its snapshot staged (the store refuses it), and
/// then the first file put back: its number is the one recorded before, and the file is not what
/// it was, so that start snapshots too. The one after it does not.
#[test]
fn a_replacement_still_waiting_for_its_snapshot_is_not_forgotten() {
    let site = Site::new();
    site.commit(3);
    assert_eq!(replaced_snapshots(&site), 0, "a first start");
    let first = std::fs::read(record(&site)).unwrap();
    assert_eq!(replaced_snapshots(&site), 0, "the same file");

    let keep = site.path("first");
    let _app = copy_over(&site, &keep);
    let refusing = site.faulty();
    refusing.refuse.store(true, Ordering::SeqCst);
    let replicator = start(&site, refusing);
    wait(&replicator, |h| h.task(lsr_replica::Task::Sync).is_some());
    let _ = replicator.stop(Duration::ZERO).wait();
    drop(replicator);
    assert_eq!(
        std::fs::read(record(&site)).unwrap(),
        b"lsr-database 1 pending\n"
    );

    std::fs::rename(&keep, &site.db).unwrap();
    assert_eq!(replaced_snapshots(&site), 1, "nothing vouches for the file");
    assert_eq!(std::fs::read(record(&site)).unwrap(), first);
    assert_eq!(replaced_snapshots(&site), 0, "recorded again");
    let to = site.path("restored");
    restore(&*site.store(), &to, &Restore::default()).unwrap();
    assert_same(&rusqlite::Connection::open(&site.db).unwrap(), &to);
}

/// A meta directory that cannot hold the record fails the start: running without one, the next
/// start could not tell a replaced file.
#[test]
fn a_record_that_cannot_be_written_fails_the_start() {
    let site = Site::new();
    std::fs::create_dir_all(record(&site)).unwrap();
    let started = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: config(),
            ..StartOptions::default()
        },
    );
    assert!(
        matches!(started, Err(StartError::MetaDir { .. })),
        "{started:?}"
    );
}
