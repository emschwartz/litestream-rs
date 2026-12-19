//! What puts off the stop another writer's file owes, and what does not.

use lsr_core::{Fault, Waits};

use super::*;

fn retrying(fault: Fault) -> Event {
    Event::Retrying {
        waits: Waits::Task(Task::Upload),
        fault,
        until: Timestamp::from_unix_millis(1),
    }
}

/// Staging that fails a step, by an error or by a full disk, may end the tick before it judged
/// its listing (docs/decisions/D726.md). A store's fault or a tick that went through may not.
#[test]
fn only_a_step_that_failed_on_the_disk_puts_the_stop_off() {
    for fault in [Fault::LocalIo, Fault::LocalDiskFull] {
        assert!(failed_on_disk(Some(&retrying(fault))), "{fault:?}");
    }
    for fault in [Fault::StoreTransient, Fault::StagedLost] {
        assert!(!failed_on_disk(Some(&retrying(fault))), "{fault:?}");
    }
    assert!(!failed_on_disk(Some(&Event::Idle)));
    assert!(!failed_on_disk(None));
}

/// The uploader lists to find where the replica ends and passes the lengths of the files it put
/// by; every other tick's listing is maintenance's (docs/decisions/D727.md).
#[test]
fn only_an_upload_tick_has_the_uploaders_listing() {
    let degraded = |cause| Event::Degraded {
        task: Task::Upload,
        cause,
        since: Timestamp::from_unix_millis(1),
        until: Timestamp::from_unix_millis(2),
    };
    let uploads = [
        Event::Uploaded(lsr_core::Did::Listed { newest: None }),
        Event::Resnapshot(lsr_core::SnapshotCause::NewestStagedFileUnreadable),
        retrying(Fault::StagedLost),
        Event::TakeoverWanted(lsr_core::TakeoverRecord::through(Txid::MIN)),
        degraded(DegradedCause::StoreDenied),
    ];
    for event in &uploads {
        assert!(uploader_listed(Some(event)), "{event:?}");
    }
    let events = [
        Event::Idle,
        Event::Resnapshot(lsr_core::SnapshotCause::GenerationChanged),
        degraded(DegradedCause::RemoteRegressed),
        Event::Retrying {
            waits: Waits::Task(Task::Maintenance),
            fault: Fault::StoreTransient,
            until: Timestamp::from_unix_millis(1),
        },
        Event::Retrying {
            waits: Waits::Level,
            fault: Fault::StoreTransient,
            until: Timestamp::from_unix_millis(1),
        },
        Event::Maintained {
            event: lsr_core::MaintainedEvent::Waiting { held: None },
        },
    ];
    for event in &events {
        assert!(!uploader_listed(Some(event)), "{event:?}");
    }
    assert!(!uploader_listed(None));
}
