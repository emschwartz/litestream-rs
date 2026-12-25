//! The engine rebuilt after a panic, end to end: what health and a stop report while the
//! fresh engine waits to boot, what a panic must not lose, and a database file that is not
//! the one the replicator started on by the time the connections reopen.
//!
//! Every test runs on `Runtime::fake`. A stop that should end at its deadline is awaited on a
//! thread of its own with a bound in real time, so a stop that never ends fails the test
//! instead of hanging it.

use crate::common;

use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use common::{Site, config, fake, moved_until, stopped, wait};
use lsr_replica::StartOptions;
use lsr_replica::{
    Config, DegradedCause, DynStore, Health, NonZeroDuration, Phase, Replicator, SnapshotCause,
    StopFuture, StopOutcome, Task, Unfinished,
};
use rusqlite::Connection;

const POLL: Duration = Duration::from_secs(1);

/// Real time a stop that ends at its deadline may take to say so; reached only by a stop that
/// never ends.
const BOUND: Duration = Duration::from_secs(60);

fn caught_up(health: &Health) -> bool {
    health.synced.is_some()
        && health.synced.map(|(txid, _)| txid) == health.replicated.map(|(txid, _)| txid)
        && health.unreplicated_since.is_none()
}

fn retrying_every(interval: Duration) -> Config {
    Config {
        retry_interval: NonZeroDuration::new(interval).unwrap(),
        ..config()
    }
}

/// The stop's outcome, or `None` if it did not end within [`BOUND`] of real time.
fn ended(sync: StopFuture) -> Option<StopOutcome> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || tx.send(sync.wait().outcome));
    rx.recv_timeout(BOUND).ok()
}

/// A stop does not sit out the wait before a rebuild: one boot is tried, and the drain gets the
/// commits through.
#[test]
fn a_stop_during_a_rebuild_wait_boots_and_drains() {
    let site = Site::new();
    let faulty = site.faulty();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(Duration::from_secs(60)),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    // The panic comes after a boot: one before the replica was first listed keeps the
    // application's writes held through the wait (`hold-start`).
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    faulty.upload_panics.store(1, Ordering::SeqCst);
    site.commit(1);
    moved_until(&replicator, &clock, (POLL, 30), |h| h.counters.panics == 1);
    site.commit(1);
    let stop = replicator.stop(Duration::from_secs(30));
    for _ in 0..10 {
        clock.advance(POLL);
    }
    let stopped = ended(stop);
    assert!(
        matches!(stopped, Some(StopOutcome::Drained { .. })),
        "{stopped:?}"
    );
    site.assert_restores(&*site.store());
}

/// A stop cut off inside the boot it released, here one stuck in its listing, still counts the
/// staged files the replica lacks: the wait before it had no stop to count them for.
#[test]
fn a_stop_cut_off_inside_the_boot_it_released_still_counts_the_staged_files() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.fail_uploads.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let retry = Duration::from_secs(60);
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(retry),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| {
        h.synced.is_some() && h.counters.retries > 0
    });
    faulty.upload_panics.store(1, Ordering::SeqCst);
    clock.advance(retry);
    wait(&replicator, |h| h.counters.panics == 1);
    let stall = faulty.stall_lists.lock().unwrap();
    faulty.listing.store(false, Ordering::SeqCst);
    let stop = replicator.stop(Duration::from_secs(5));
    wait(&replicator, |_| faulty.listing.load(Ordering::SeqCst));
    clock.advance(Duration::from_secs(5));
    let stopped = ended(stop);
    drop(stall);
    let Some(StopOutcome::DeadlineReached(Unfinished {
        staged_not_uploaded,
        ..
    })) = stopped
    else {
        panic!("{stopped:?}");
    };
    assert!(staged_not_uploaded >= Some(1), "{stopped:?}");
}

/// While a fresh engine waits to boot, health keeps what the engine the panic dropped knew:
/// a staged file the replica lacks is still behind, and a stop whose deadline passes in that
/// wait reports it, as the engine itself counts what it cannot read: high, never low.
#[test]
fn a_panic_keeps_what_is_left_in_health_and_the_deadline_report() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.fail_uploads.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let retry = Duration::from_secs(60);
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(retry),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let staged = wait(&replicator, |h| {
        h.synced.is_some() && h.counters.retries > 0
    });
    assert!(staged.unreplicated_since.is_some());
    // The upload's retry panics; the fresh engine waits a minute to boot.
    faulty.panic_always.store(true, Ordering::SeqCst);
    clock.advance(retry);
    let rebuilt = wait(&replicator, |h| h.counters.panics == 1);
    assert!(rebuilt.synced >= staged.synced, "{rebuilt:?}");
    assert_eq!(rebuilt.replicated, None, "{rebuilt:?}");
    assert_eq!(
        rebuilt.unreplicated_since, staged.unreplicated_since,
        "{rebuilt:?}"
    );
    // The next rebuild panics too: the same cause, so the degraded state keeps its start.
    let first = rebuilt.task(Task::Sync).unwrap();
    // Short of the wait, the fresh engine has not booted, so it has not panicked again.
    clock.advance(POLL);
    let parked = crate::waiting::seen_or(&replicator, &clock, &|h| h.counters.panics > 1);
    assert!(parked.unwrap().is_none(), "the fresh engine booted early");
    clock.advance(retry.saturating_mul(2));
    let again = wait(&replicator, |h| h.counters.panics == 2);
    let second = again.task(Task::Sync).unwrap();
    assert_eq!(second.cause, DegradedCause::Bug, "{again:?}");
    assert_eq!(second.since, first.since, "{again:?}");
    assert!(second.retries > first.retries, "{again:?}");
    let stop = replicator.stop(Duration::from_secs(5));
    clock.advance(Duration::from_secs(5));
    let stopped = ended(stop);
    let Some(StopOutcome::DeadlineReached(Unfinished {
        staged_not_uploaded,
        ..
    })) = stopped
    else {
        panic!("{stopped:?}");
    };
    assert!(staged_not_uploaded >= Some(1), "{stopped:?}");
}

/// A panic that recurs after each boot waits longer each time, to the cap, and health keeps
/// saying `Bug` while the booted engine runs, until it has run for `MAX_BACKOFF` without one.
/// The next panic then waits as a first one.
#[test]
fn a_panic_that_recurs_after_each_boot_waits_longer_until_a_clean_run() {
    let site = Site::new();
    let faulty = site.faulty();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(Duration::from_secs(10)),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    // The report of the first tick that saw more than `seen` panics is stamped with that tick's
    // own time: a reading of the clock taken here can be a step later.
    let next_panic = |seen: u64| {
        moved_until(&replicator, &clock, (POLL, 400), |h| {
            h.counters.panics > seen
        })
        .reported_at
    };
    // The fresh engine boots when `want` seconds are up and not before: a second short of it the
    // thread only waits, and at it the thread ticks with no further move of the clock.
    let boots_after = |from: lsr_ltx::Timestamp, want: u64| {
        let due = from.saturating_add(Duration::from_secs(want));
        let left = due.saturating_duration_since(clock.now());
        clock.advance(left.saturating_sub(POLL));
        let early = crate::waiting::seen_or(&replicator, &clock, &|h| h.reported_at > from);
        assert!(early.unwrap().is_none(), "booted before {want} s were up");
        clock.advance(POLL);
        wait(&replicator, |h| h.reported_at >= due);
    };
    faulty.upload_panics.store(7, Ordering::SeqCst);
    site.commit(1);
    let mut panicked = next_panic(0);
    for (seen, want) in (1..).zip([10, 20, 40, 80, 160, 300]) {
        boots_after(panicked, want);
        panicked = next_panic(seen);
    }
    boots_after(panicked, 300);
    // The eighth upload goes through: the engine booted and runs, and still says why it waited.
    let running = moved_until(&replicator, &clock, (POLL, 400), caught_up);
    assert_eq!(
        running.task(Task::Sync).map(|d| d.cause),
        Some(DegradedCause::Bug),
        "{running:?}"
    );
    clock.advance(lsr_core::MAX_BACKOFF);
    wait(&replicator, |h| !h.is_degraded());
    faulty.upload_panics.store(2, Ordering::SeqCst);
    site.commit(1);
    boots_after(next_panic(7), 10);
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
}

/// The deadline report while a fresh engine waits counts every staged file past the
/// newest transaction the replica held, the one staged in the tick that panicked among
/// them, and none the replica already holds, past the first listing page as well.
#[test]
fn a_deadline_report_after_a_panic_counts_the_staged_files_past_the_replica() {
    use lsr_core::{FileKey, Level, ObjectStore as _, PageLimit, Upload as _, WriteMode};
    use lsr_ltx::{Timestamp, Txid, TxidRange};
    let site = Site::new();
    let faulty = site.faulty();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let retry = Duration::from_secs(60);
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(retry),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    let first = moved_until(&replicator, &clock, (POLL, 240), caught_up);
    // The engine syncs new commits once per poll interval, so the replica holds a file of its
    // own beyond the first sync only after a commit and the interval it waits for.
    site.commit(1);
    let held = moved_until(&replicator, &clock, (POLL, 240), |h| {
        caught_up(h) && h.synced > first.synced
    })
    .replicated;
    faulty.fail_uploads.store(true, Ordering::SeqCst);
    site.commit(1);
    let failing = moved_until(&replicator, &clock, (POLL, 240), |h| {
        h.synced > held && h.counters.retries > 0
    });
    // The engine stages this commit before the retry, whose upload then panics: a retry owed
    // goes first in a tick, so a commit the engine has not yet synced is not staged by it.
    site.commit(1);
    moved_until(&replicator, &clock, (POLL, 30), |h| {
        h.synced > failing.synced
    });
    faulty.panic_always.store(true, Ordering::SeqCst);
    // The clock moves only once the engine is parked on it: a move while it still works is lost.
    let parked = crate::waiting::seen_or(&replicator, &clock, &|_| false);
    assert!(parked.unwrap().is_none(), "the engine never parked");
    clock.advance(retry);
    wait(&replicator, |h| h.counters.panics == 1);
    let meta = config().meta_dir_for(&site.db).unwrap();
    let listed = lsr_core::conformance::block_on(lsr_store_fs::FsStore::new(&meta).list(
        Level::ZERO,
        None,
        PageLimit::MAX,
    ))
    .unwrap();
    let held = held.map(|(txid, _)| txid);
    let past = listed
        .files
        .iter()
        .filter(|info| Some(info.key.range().max()) > held)
        .count();
    assert!(past >= 2, "{listed:?}");
    assert!(
        listed.files.len() > past,
        "nothing the replica holds is staged"
    );
    // A long outage stages more files than one listing page holds: the count reads every page.
    let extra = u64::from(PageLimit::MAX_RAW) + 1;
    let staging = lsr_store_fs::FsStore::new(&meta);
    for n in 1_000_000..1_000_000 + extra {
        let key = FileKey::new(Level::ZERO, TxidRange::single(Txid::new(n).unwrap()));
        lsr_core::conformance::block_on(async {
            let mut up = staging
                .begin_upload(&key, Timestamp::from_unix_millis(0), WriteMode::Replace)
                .await
                .unwrap();
            up.write(b"x").await.unwrap();
            up.commit().await.unwrap();
        });
    }
    let past = past + usize::try_from(extra).unwrap();
    let stop = replicator.stop(Duration::from_secs(5));
    clock.advance(Duration::from_secs(5));
    let stopped = ended(stop);
    let Some(StopOutcome::DeadlineReached(Unfinished {
        staged_not_uploaded,
        ..
    })) = stopped
    else {
        panic!("{stopped:?}");
    };
    assert_eq!(usize::try_from(staged_not_uploaded.unwrap()).unwrap(), past);
}

/// While a fresh engine waits to boot, a staging directory that cannot be listed leaves the number
/// of staged files unknown: the count kept from before the panic does not bound what it staged.
#[test]
fn a_deadline_report_after_a_panic_with_staging_unlistable_reports_the_files_unknown() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panic_always.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, _clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics > 0);
    // A file where the level's directory should be: no listing of it can succeed.
    let level = config().meta_dir_for(&site.db).unwrap().join("ltx/0");
    if level.exists() {
        std::fs::remove_dir_all(&level).unwrap();
    }
    std::fs::create_dir_all(level.parent().unwrap()).unwrap();
    std::fs::write(&level, b"").unwrap();
    let stopped = ended(replicator.stop(Duration::ZERO));
    assert!(
        matches!(
            stopped,
            Some(StopOutcome::DeadlineReached(Unfinished {
                unsynced_wal_bytes: Some(_),
                staged_not_uploaded: None,
            }))
        ),
        "{stopped:?}"
    );
}

/// A panic in a drain does not wait out the rebuild's wait: the stop ends at its deadline.
#[test]
fn a_panic_during_a_drain_still_stops_at_the_deadline() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.fail_uploads.store(true, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let retry = Duration::from_secs(10);
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(retry),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| {
        h.synced.is_some() && h.counters.retries > 0
    });
    // The drain waits for the upload's retry, which panics; the rebuild's wait (another ten
    // seconds) ends after the stop's deadline.
    let stop = replicator.stop(Duration::from_secs(15));
    wait(&replicator, |h| h.phase == Phase::Draining);
    faulty.panic_always.store(true, Ordering::SeqCst);
    clock.advance(retry);
    wait(&replicator, |h| h.counters.panics == 1);
    clock.advance(Duration::from_secs(5));
    let stopped = ended(stop);
    assert!(
        matches!(stopped, Some(StopOutcome::DeadlineReached(_))),
        "{stopped:?}"
    );
}

/// A database removed after a panic cannot be reopened; each wake tries again, and the stop
/// still ends at its deadline.
#[test]
fn a_database_removed_after_a_panic_still_stops_at_the_deadline() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panics.store(1, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics == 1);
    std::fs::remove_file(&site.db).unwrap();
    let stop = replicator.stop(Duration::from_secs(5));
    for _ in 0..20 {
        clock.advance(POLL);
    }
    let stopped = ended(stop);
    assert!(
        matches!(stopped, Some(StopOutcome::DeadlineReached(_))),
        "{stopped:?}"
    );
}

/// An operator's snapshot request is kept for every fresh engine until one takes the
/// snapshot, even when the engine it was handed to panics before its boot.
#[test]
fn an_operator_snapshot_request_survives_a_panic_before_the_boot() {
    let site = Site::new();
    let (runtime, clock) = fake();
    let first = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert!(matches!(
        stopped(&first, &clock),
        StopOutcome::Drained { .. }
    ));
    drop(first);
    let faulty = site.faulty();
    faulty.panics.store(2, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics == 1);
    // Taken by the thread before the boot it wakes for, which panics too.
    replicator.request_snapshot();
    clock.advance(POLL);
    let again = wait(&replicator, |h| h.counters.panics == 2);
    assert_eq!(
        again.resnapshot,
        Some(SnapshotCause::OperatorRequested),
        "{again:?}"
    );
    clock.advance(Duration::from_secs(2));
    wait(&replicator, |h| h.phase == Phase::Running);
    site.commit(1);
    clock.advance(POLL);
    moved_until(&replicator, &clock, (POLL, 240), |h| {
        caught_up(h) && h.resnapshot.is_none()
    });
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
    site.assert_restores(&*site.store());
}

/// A wall clock that steps back while the fresh engine waits to boot does not add the step to
/// the wait: the engine boots within minutes of clock, never the hour of the step. (The
/// engine's own retry wait is its own length of clock.)
#[test]
fn a_clock_step_back_does_not_lengthen_the_wait_before_a_rebuild() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panics.store(1, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let retry = Duration::from_secs(60);
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: retrying_every(retry),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics == 1);
    clock.step_back(Duration::from_secs(3600));
    let ten = Duration::from_secs(10);
    moved_until(&replicator, &clock, (ten, 60), |h| {
        h.phase == Phase::Running
    });
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
}

/// A task the dropped engine reported degraded is still reported while the fresh engine waits
/// to boot.
#[test]
fn a_degraded_task_is_still_reported_while_the_engine_is_rebuilt() {
    let site = Site::new();
    let faulty = site.faulty();
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    moved_until(&replicator, &clock, (POLL, 240), caught_up);
    faulty.refuse.store(true, Ordering::SeqCst);
    site.commit(1);
    clock.advance(POLL);
    let degraded = wait(&replicator, |h| h.task(Task::Upload).is_some());
    assert_eq!(
        degraded.task(Task::Upload).map(|d| d.cause),
        Some(DegradedCause::StoreDenied)
    );
    // The upload's retry panics.
    faulty.panic_always.store(true, Ordering::SeqCst);
    clock.release();
    let rebuilt = wait(&replicator, |h| h.counters.panics >= 1);
    assert_eq!(
        rebuilt.task(Task::Upload),
        degraded.task(Task::Upload),
        "{rebuilt:?}"
    );
    assert_eq!(
        rebuilt.task(Task::Sync).map(|d| d.cause),
        Some(DegradedCause::Bug)
    );
    faulty.panic_always.store(false, Ordering::SeqCst);
    faulty.refuse.store(false, Ordering::SeqCst);
    clock.release();
    // The panic's `Bug` outlasts the boot by `MAX_BACKOFF`.
    moved_until(&replicator, &clock, (POLL, 400), |h| {
        caught_up(h) && !h.is_degraded()
    });
    assert!(matches!(
        stopped(&replicator, &clock),
        StopOutcome::Drained { .. }
    ));
}

/// Moves another database over the replicated one's path, journal files and all, as a restore in
/// place would.
fn replace(site: &Site) -> std::path::PathBuf {
    let other = site.path("other");
    let conn = Connection::open(&other).unwrap();
    conn.execute_batch("CREATE TABLE other(x)").unwrap();
    drop(conn);
    for sidecar in ["-wal", "-shm"] {
        let mut path = site.db.clone().into_os_string();
        path.push(sidecar);
        std::fs::remove_file(path).unwrap();
    }
    std::fs::rename(&other, &site.db).unwrap();
    site.db.clone()
}

fn has_replicator_tables(db: &std::path::Path) -> bool {
    let conn = Connection::open(db).unwrap();
    conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name LIKE '_litestream%'",
        [],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        > 0
}

/// The connections reopen by path after a panic; a different file at that path is the
/// database gone from under the replicator (`WalUnlinked`, at its configured response), never
/// a second database replicated into the same replica, and it is not written to.
#[test]
fn a_database_replaced_after_a_panic_is_degraded_and_not_reopened() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panics.store(1, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics == 1);
    let replaced = replace(&site);
    clock.advance(POLL);
    let health = wait(&replicator, |h| {
        h.phase == Phase::Running
            || h.task(Task::Sync).map(|d| d.cause) == Some(DegradedCause::WalUnlinked)
    });
    assert_eq!(
        health.task(Task::Sync).map(|d| d.cause),
        Some(DegradedCause::WalUnlinked),
        "{health:?}"
    );
    assert!(!has_replicator_tables(&replaced));
    // It keeps trying, at the doubling wait, and keeps saying why.
    clock.advance(Duration::from_secs(2));
    let later = wait(&replicator, |h| {
        h.task(Task::Sync).is_some_and(|d| d.retries >= 2)
    });
    assert_eq!(
        later.task(Task::Sync).map(|d| d.cause),
        Some(DegradedCause::WalUnlinked)
    );
    assert!(matches!(
        replicator.stop(Duration::ZERO).wait().outcome,
        StopOutcome::DeadlineReached(_)
    ));
}

/// A database deleted after the panic is gone as a replaced one is: not reopened, and reported
/// as the WAL unlinked, not retried as a failure to open.
#[test]
fn a_database_deleted_after_a_panic_is_degraded_and_not_reopened() {
    let site = Site::new();
    let faulty = site.faulty();
    faulty.panics.store(1, Ordering::SeqCst);
    let store: Arc<dyn DynStore> = Arc::<common::Faulty>::clone(&faulty);
    let (runtime, clock) = fake();
    let replicator = Replicator::start(
        &site.db,
        store,
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            ..StartOptions::default()
        },
    )
    .unwrap();
    wait(&replicator, |h| h.counters.panics == 1);
    std::fs::remove_file(&site.db).unwrap();
    clock.advance(POLL);
    let health = wait(&replicator, |h| {
        h.phase == Phase::Running
            || h.task(Task::Sync).map(|d| d.cause) == Some(DegradedCause::WalUnlinked)
    });
    assert_eq!(
        health.task(Task::Sync).map(|d| d.cause),
        Some(DegradedCause::WalUnlinked),
        "{health:?}"
    );
    assert!(!site.db.exists(), "not reopened, which would create it");
    assert!(matches!(
        replicator.stop(Duration::ZERO).wait().outcome,
        StopOutcome::DeadlineReached(_)
    ));
}
