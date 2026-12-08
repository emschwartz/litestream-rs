//! The ledger's rules, each over a short explicit history.

use lsr_ltx::Txid;

use super::{ReplicaReach, boot_doubt};
use crate::takeover::TakeoverRecord;
use crate::upload::UploadState;

fn txid(n: u64) -> Option<Txid> {
    Txid::new(n)
}

/// A boot leaves id 2 in doubt: staging held 2 and the replica ends at 1, so a put of 2 may
/// still land. A drop of the staged file at 2 then takes the last local sign of that doubt.
/// Its record reaches the two ids the bridge takes, so the boot after a restart still finds 2
/// in doubt and bridges over it, and the put of 2 never meets new content under its key.
#[test]
fn a_drop_of_the_file_in_doubt_keeps_the_doubt_across_a_restart() {
    let doubt = boot_doubt(txid(1), txid(2), None);
    assert_eq!(doubt, txid(2));
    let reach = ReplicaReach::booted(UploadState::At(txid(1)), None, doubt);
    let through = reach.drop_through(txid(2), txid(2).unwrap(), None);
    assert_eq!(through, txid(3));
    let record = through.map(TakeoverRecord::through);
    assert_eq!(boot_doubt(txid(1), txid(1), record), txid(2));
}

/// A drop above the id in doubt leaves its staged file, which still shows the doubt at the next
/// boot: the record reaches no further than the engine's own reach.
#[test]
fn a_drop_above_the_file_in_doubt_burns_nothing() {
    let reach = ReplicaReach::booted(UploadState::At(txid(1)), None, txid(2));
    assert_eq!(reach.drop_through(txid(3), txid(3).unwrap(), None), txid(1));
}
