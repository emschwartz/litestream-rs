use lsr_ltx::{FileChecksum, Txid, TxidRange};

use super::{Durable, Full, Record, Unproven, Verified, Version};
use crate::layout::{FileKey, Level};

fn version(level: u8, min: u64, max: u64, sum: u64) -> Version {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    let key = FileKey::new(Level::new(level).unwrap(), range);
    Version::new(key, 100, FileChecksum::from_raw((1 << 63) | sum).unwrap())
}

#[test]
fn a_record_needs_a_slot_beside_the_merge_outputs() {
    assert!(Record::new(1, 10).is_none());
    assert!(Record::new(2, 0).is_none());
    assert!(Record::new(2, 10).is_some());
}

#[test]
fn a_version_waits_for_a_slot_and_an_output_for_the_one_before_it() {
    let mut record = Record::new(2, 10).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    assert_eq!(record.append(version(0, 2, 2, 2)), Err(Full));
    let output = record.append(version(1, 1, 1, 3)).unwrap();
    // The first output's put may still land: the next waits until it is proven.
    assert_eq!(record.append(version(1, 1, 1, 4)), Err(Full));
    record.acknowledged(Durable::assumed(output));
    record.append(version(1, 1, 1, 4)).unwrap();
}

#[test]
fn only_the_version_witnessed_is_proven() {
    let mut record = Record::new(3, 10).unwrap();
    let durable = record.append(version(0, 1, 1, 1)).unwrap();
    assert_eq!(
        record.prove(Verified::decoded(version(0, 1, 1, 2))),
        Err(Unproven::Other)
    );
    assert_eq!(
        record.prove(Verified::decoded(version(0, 2, 2, 2))),
        Err(Unproven::Unwitnessed)
    );
    let own = record.acknowledged(Durable::assumed(durable));
    assert_eq!(own.version(), version(0, 1, 1, 1));
    // The proven version stays provable as the tip, and its pending slot is free.
    record
        .prove(Verified::decoded(version(0, 1, 1, 1)))
        .unwrap();
    record.append(version(0, 2, 2, 2)).unwrap();
}

#[test]
fn retention_cites_only_a_pinned_cover_that_holds_the_key() {
    let mut record = Record::new(2, 10).unwrap();
    let durable = record.append(version(1, 1, 2, 9)).unwrap();
    let cover = record.acknowledged(Durable::assumed(durable));
    assert_eq!(record.cover_for(version(0, 2, 2, 2).key()), Some(cover));
    assert_eq!(record.cover_for(version(0, 3, 3, 3).key()), None);
}

#[test]
fn a_later_disjoint_cover_keeps_the_one_before_pinned() {
    let mut record = Record::new(2, 10).unwrap();
    let first = record.append(version(1, 1, 1, 7)).unwrap();
    record.acknowledged(Durable::assumed(first));
    let second = record.append(version(1, 2, 2, 8)).unwrap();
    record.acknowledged(Durable::assumed(second));
    assert!(record.cover_for(version(0, 1, 1, 1).key()).is_some());
    // A cover above that holds both replaces them.
    let above = record.append(version(2, 1, 2, 9)).unwrap();
    record.acknowledged(Durable::assumed(above));
    assert!(record.pins(version(2, 1, 2, 9)));
    assert!(!record.pins(version(1, 1, 1, 7)));
}

#[test]
fn a_full_chain_takes_only_an_output_that_replaces_a_cover() {
    let mut record = Record::new(2, 10).unwrap();
    for id in 1..=10 {
        let durable = record.append(version(1, id, id, id)).unwrap();
        record.acknowledged(Durable::assumed(durable));
    }
    assert_eq!(record.append(version(1, 11, 11, 11)), Err(Full));
    record.append(version(2, 1, 10, 12)).unwrap();
}
