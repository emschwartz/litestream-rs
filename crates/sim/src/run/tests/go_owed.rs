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
