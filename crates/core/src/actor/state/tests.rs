//! One task's retry memory, on its own: what it counts, what a success keeps,
//! and what a level's own wait clears.

use super::*;

fn ts(n: i64) -> Timestamp {
    Timestamp::from_unix_millis(n)
}

fn fail(retry: &mut Retry, until: i64) {
    retry.fail(|_| ts(until));
}

/// A failure that only retries after the task degraded still counts in what
/// the degraded state reports.
#[test]
fn a_degraded_count_follows_the_retries_after_it() {
    let mut retry = Retry::default();
    fail(&mut retry, 10);
    retry.degrade(DegradedCause::StoreRefused, ts(1));
    assert_eq!(retry.degraded().map(|d| d.retries), Some(1));
    fail(&mut retry, 20);
    fail(&mut retry, 30);
    assert_eq!(retry.degraded().map(|d| d.retries), Some(3));
}

/// A success ends every degradation but a store without create-only writes, which
/// stays reported with its count started again.
#[test]
fn a_success_keeps_only_a_missing_create_only_write_and_counts_it_from_one() {
    let cases = [
        (DegradedCause::StoreRefused, None),
        (DegradedCause::ConditionalWritesUnsupported, Some(1)),
    ];
    for (cause, kept) in cases {
        let mut retry = Retry::default();
        for until in [10, 20, 30] {
            fail(&mut retry, until);
        }
        retry.degrade(cause, ts(1));
        assert_eq!(retry.degraded().map(|d| d.retries), Some(3), "{cause:?}");
        retry.succeed();
        assert_eq!(retry.degraded().map(|d| d.retries), kept, "{cause:?}");
        assert_eq!((retry.failures(), retry.until()), (0, None), "{cause:?}");
    }
}

/// A restore point is kept from a fault that a success ends until that success, and never for a
/// store without create-only writes, whose cause stands.
#[test]
fn only_a_cause_that_a_success_ends_holds_a_restore_point() {
    let mut tasks = Tasks::default();
    assert!(!tasks.hold_restore_point());
    let upload = tasks.get_mut(Task::Upload);
    upload.degrade(DegradedCause::ConditionalWritesUnsupported, ts(1));
    assert!(!tasks.hold_restore_point());
    let maintenance = tasks.get_mut(Task::Maintenance);
    maintenance.degrade(DegradedCause::StoreDenied, ts(2));
    assert!(tasks.hold_restore_point());
    tasks.get_mut(Task::Maintenance).succeed();
    assert!(!tasks.hold_restore_point());
    assert!(
        tasks.get(Task::Upload).degraded().is_some(),
        "the cause stands"
    );
}

/// A regression outlasts a success, and so does the restore point kept for it: a listing that
/// shows the replica whole ends both.
#[test]
fn a_regression_holds_its_restore_point_until_a_listing_ends_it() {
    let mut tasks = Tasks::default();
    let upload = tasks.get_mut(Task::Upload);
    upload.degrade(DegradedCause::RemoteRegressed, ts(1));
    upload.succeed();
    assert!(tasks.hold_restore_point());
    tasks.get_mut(Task::Upload).listing_confirms();
    assert!(!tasks.hold_restore_point());
}

/// A maintenance job whose level keeps its own wait clears the task's wait
/// and count, so the other levels run, and leaves its degraded state.
#[test]
fn clearing_the_wait_frees_the_task_and_keeps_the_degradation() {
    let mut retry = Retry::default();
    fail(&mut retry, 50);
    retry.degrade(DegradedCause::StoreRefused, ts(1));
    assert!(!retry.ready(ts(10)));
    retry.clear_wait();
    assert!(retry.ready(ts(10)));
    assert_eq!((retry.failures(), retry.until()), (0, None));
    assert_eq!(
        retry.degraded().map(|d| (d.cause, d.since)),
        Some((DegradedCause::StoreRefused, ts(1)))
    );
}
