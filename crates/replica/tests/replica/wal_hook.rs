//! Coalesced `sqlite3_wal_hook` commit wakeups for embedded mode (`docs/decisions/D747.md`):
//! an idle replicator wakes at once on a commit made through a `ConnectionSetup`-configured
//! connection, sustained write bursts remain coalesced behind `sync_interval`, and closing the
//! replicator or connection in either order is memory-safe.

use std::time::Duration;

use lsr_replica::{Config, NonZeroDuration, Readiness, Replicator, StartOptions, StopOutcome};
use rusqlite::Connection;

use crate::common::{Site, booted, fake, stopped, stopped_report, wait};
use crate::waiting::seen_or;

fn long_poll_config() -> Config {
    Config {
        poll_interval: NonZeroDuration::new(Duration::from_secs(60)).unwrap(),
        sync_interval: Some(NonZeroDuration::SECOND),
        ..Config::default()
    }
}

/// An idle replicator with a 60 s `poll_interval` and 1 s `sync_interval` wakes immediately
/// when a `ConnectionSetup`-configured connection commits, replicating without waiting for the
/// next poll tick.
#[test]
fn an_idle_replicator_wakes_immediately_on_a_set_up_connection_commit() {
    let site = Site::new();
    let store = site.store();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store.clone(),
        StartOptions {
            config: long_poll_config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert_eq!(booted(&replicator), Readiness::Ready);
    let initial = wait(&replicator, |h| {
        h.resnapshot.is_none() && h.unreplicated_since.is_none() && h.replicated.is_some()
    });
    let initial_txid = initial.replicated.unwrap().0;

    // Wait for the thread to park, then advance past `sync_interval` (1 s) while staying well
    // short of `poll_interval` (60 s).
    assert!(seen_or(&replicator, &clock, &|_| false).unwrap().is_none());
    clock.advance(Duration::from_secs(2));

    let conn = Connection::open(&site.db).unwrap();
    replicator.app_connection(&conn).unwrap();
    let before_commit = clock.now();
    conn.execute("INSERT INTO t(v) VALUES (x'deadbeef')", [])
        .unwrap();

    // No further clock advance: the WAL hook wakes the parked thread immediately.
    let after = wait(&replicator, |h| {
        h.unreplicated_since.is_none() && h.replicated.is_some_and(|(txid, _)| txid > initial_txid)
    });
    assert_eq!(clock.now(), before_commit, "replicated without polling");
    assert!(after.replicated.unwrap().0 > initial_txid);
    site.assert_restores(&*store);

    drop(conn);
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
}

/// Rapid burst commits on a set-up connection do not bypass `sync_interval`: they are held
/// until one `sync_interval` after the prior sync and then staged together as one level-0 file.
#[test]
fn rapid_burst_commits_are_coalesced_behind_sync_interval() {
    let site = Site::new();
    let store = site.store();
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store.clone(),
        StartOptions {
            config: long_poll_config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert_eq!(booted(&replicator), Readiness::Ready);
    let initial = wait(&replicator, |h| {
        h.resnapshot.is_none() && h.unreplicated_since.is_none() && h.replicated.is_some()
    });
    let initial_txid = initial.replicated.unwrap().0;

    let conn = Connection::open(&site.db).unwrap();
    replicator.app_connection(&conn).unwrap();

    // Advance past `sync_interval` so the first commit syncs immediately.
    assert!(seen_or(&replicator, &clock, &|_| false).unwrap().is_none());
    clock.advance(Duration::from_secs(2));
    conn.execute("INSERT INTO t(v) VALUES (x'01')", []).unwrap();
    let after_first = wait(&replicator, |h| {
        h.unreplicated_since.is_none() && h.replicated.is_some_and(|(txid, _)| txid > initial_txid)
    });
    let first_txid = after_first.replicated.unwrap().0;
    let syncs_after_first = after_first.counters.syncs;

    // Wait for the thread to park after uploading the first commit.
    assert!(seen_or(&replicator, &clock, &|_| false).unwrap().is_none());

    // Now burst 20 commits within the same `sync_interval`.
    for i in 0_u8..20 {
        conn.execute("INSERT INTO t(v) VALUES (?1)", [vec![i]])
            .unwrap();
    }

    // Let the thread process the first wake and re-park until `sync_due`.
    assert!(seen_or(&replicator, &clock, &|_| false).unwrap().is_none());
    let during_burst = replicator.health();
    assert_eq!(
        during_burst.counters.syncs, syncs_after_first,
        "burst commits inside sync_interval must not stage extra L0 files"
    );
    assert_eq!(
        during_burst.replicated.unwrap().0,
        first_txid,
        "burst commits wait for sync_interval"
    );

    // Advance by `sync_interval` (1 s): all 20 commits coalesce into a single L0 sync.
    clock.advance(Duration::from_secs(1));
    let after_burst = wait(&replicator, |h| {
        h.unreplicated_since.is_none() && h.replicated.is_some_and(|(txid, _)| txid > first_txid)
    });
    assert_eq!(
        after_burst.counters.syncs,
        syncs_after_first + 1,
        "20 burst commits must coalesce into one level-0 sync"
    );
    site.assert_restores(&*store);

    drop(conn);
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
}

/// Dropping the replicator before closing a set-up connection (and committing afterwards), and
/// closing the connection before dropping the replicator, are both memory-safe.
#[test]
fn dropping_the_replicator_before_the_connection_or_vice_versa_is_safe() {
    let site = Site::new();
    let store = site.store();

    // Case 1: replicator stops and drops while the set-up connection stays open and commits.
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store.clone(),
        StartOptions {
            config: long_poll_config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert_eq!(booted(&replicator), Readiness::Ready);
    let lingering = Connection::open(&site.db).unwrap();
    replicator.app_connection(&lingering).unwrap();
    lingering
        .execute("INSERT INTO t(v) VALUES (x'aa')", [])
        .unwrap();

    let report = stopped_report(&replicator, &clock);
    assert!(matches!(report.outcome, StopOutcome::Drained { .. }));
    assert_eq!(report.open_connections, 1);
    drop(replicator);
    drop(clock);

    // The WAL hook still fires on `lingering`, sees the dropped replicator via `Weak`, and
    // returns SQLITE_OK without touching freed memory.
    lingering
        .execute("INSERT INTO t(v) VALUES (x'bb')", [])
        .unwrap();
    lingering
        .execute("INSERT INTO t(v) VALUES (x'cc')", [])
        .unwrap();
    drop(lingering);

    // Case 2: connection closes before the replicator stops.
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: long_poll_config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert_eq!(booted(&replicator), Readiness::Ready);
    let short_lived = Connection::open(&site.db).unwrap();
    replicator.connection_setup().apply(&short_lived).unwrap();
    short_lived
        .execute("INSERT INTO t(v) VALUES (x'dd')", [])
        .unwrap();
    drop(short_lived);

    let report = stopped_report(&replicator, &clock);
    assert!(matches!(report.outcome, StopOutcome::Drained { .. }));
    assert_eq!(report.open_connections, 0);
}
