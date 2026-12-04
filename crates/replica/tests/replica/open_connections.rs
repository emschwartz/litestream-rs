//! A stop counts the application connections this replicator set up that are still open
//! (`StopReport::open_connections`, `Event::ConnectionsStillOpen`): the last of them to close
//! deletes the WAL, and the next start takes a snapshot (docs/decisions/D402.md). The count
//! follows each connection's close, by drop or during a panic, and never stops the stop.

use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};

use lsr_replica::{
    ChannelSink, Event, EventReceiver, FakeClockHandle, Readiness, Replicator, StartOptions,
    StopOutcome,
};
use rusqlite::Connection;

use crate::common::{Site, booted, config, fake, stopped_report};

/// A booted replicator on `site` whose events go to the returned receiver.
fn started(site: &Site) -> (Replicator, FakeClockHandle, EventReceiver) {
    let (runtime, clock) = fake();
    let (sink, events) = ChannelSink::new(NonZeroUsize::new(256).unwrap());
    let replicator = Replicator::start(
        &site.db,
        site.store(),
        StartOptions {
            config: config(),
            runtime: Some(runtime),
            events: Some(Box::new(sink)),
            ..StartOptions::default()
        },
    )
    .unwrap();
    assert_eq!(booted(&replicator), Readiness::Ready);
    (replicator, clock, events)
}

fn warnings(events: &EventReceiver) -> Vec<Event> {
    events
        .drain()
        .into_iter()
        .filter(|event| matches!(event, Event::ConnectionsStillOpen { .. }))
        .collect()
}

/// With no connection set up by the replicator, the stop drains and counts none, and says
/// nothing. The site's own connection, set up without this replicator, is open throughout
/// and not counted: the count is a lower bound.
#[test]
fn a_stop_with_no_connection_set_up_counts_none() {
    let site = Site::new();
    let (replicator, clock, events) = started(&site);
    site.commit(1);
    let report = stopped_report(&replicator, &clock);
    assert!(
        matches!(report.outcome, StopOutcome::Drained { .. }),
        "{report:?}"
    );
    assert_eq!(report.open_connections, 0);
    drop(replicator);
    assert_eq!(warnings(&events), []);
}

/// A connection the replicator set up and the application left open is counted once, however
/// often it was set up, and the stop still drains and says so in the event sink.
#[test]
fn a_stop_with_a_connection_still_open_counts_it_and_warns() {
    let site = Site::new();
    let (replicator, clock, events) = started(&site);
    let pooled = Connection::open(&site.db).unwrap();
    replicator.app_connection(&pooled).unwrap();
    replicator.app_connection(&pooled).unwrap();
    pooled
        .execute("INSERT INTO t(v) VALUES (x'00')", [])
        .unwrap();
    let report = stopped_report(&replicator, &clock);
    assert!(
        matches!(report.outcome, StopOutcome::Drained { .. }),
        "{report:?}"
    );
    assert_eq!(report.open_connections, 1);
    drop(replicator);
    assert_eq!(warnings(&events), [Event::ConnectionsStillOpen { open: 1 }]);
    drop(pooled);
}

/// A connection closed by its drop leaves the count, and so does one dropped while a panic
/// unwinds through its owner.
#[test]
fn a_connection_closed_by_drop_or_a_panic_is_not_counted() {
    let site = Site::new();
    let (replicator, clock, events) = started(&site);
    let setup = replicator.connection_setup();
    let dropped = Connection::open(&site.db).unwrap();
    setup.apply(&dropped).unwrap();
    drop(dropped);
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        let conn = Connection::open(&site.db).unwrap();
        setup.apply(&conn).unwrap();
        std::panic::resume_unwind(Box::new("the owner panicked"));
    }));
    assert!(unwound.is_err());
    let report = stopped_report(&replicator, &clock);
    assert_eq!(report.open_connections, 0, "{report:?}");
    drop(replicator);
    assert_eq!(warnings(&events), []);
}
