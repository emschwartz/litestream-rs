use std::time::Duration;

use lsr_ltx::{FileChecksum, Timestamp, Txid, TxidRange};

use super::{Durable, Full, Record, Unproven, Verified, Version};
use crate::layout::{FileKey, Level};

fn version(level: u8, min: u64, max: u64, sum: u64) -> Version {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    let key = FileKey::new(Level::new(level).unwrap(), range);
    Version::new(key, 100, FileChecksum::from_raw((1 << 63) | sum).unwrap())
}

#[test]
fn a_record_needs_a_slot_beside_the_merge_outputs() {
    assert!(Record::new(1, 10, 2).is_none());
    assert!(Record::new(2, 0, 2).is_none());
    assert!(Record::new(2, 10, 2).is_some());
}

#[test]
fn a_version_waits_for_a_slot_and_an_output_for_the_one_before_it() {
    let mut record = Record::new(2, 10, 2).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    assert_eq!(record.append(version(0, 2, 2, 2)), Err(Full));
    let output = record.append(version(1, 1, 1, 3)).unwrap();
    // The first output's put is unsettled: the next waits until it settles.
    assert_eq!(record.append(version(1, 1, 1, 4)), Err(Full));
    record.acknowledged(Durable::assumed(output));
    record.append(version(1, 1, 1, 4)).unwrap();
}

#[test]
fn only_the_version_witnessed_is_proven() {
    let mut record = Record::new(3, 10, 2).unwrap();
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
    let mut record = Record::new(2, 10, 2).unwrap();
    let durable = record.append(version(1, 1, 2, 9)).unwrap();
    let cover = record.acknowledged(Durable::assumed(durable));
    assert_eq!(record.cover_for(version(0, 2, 2, 2).key()), Some(cover));
    assert_eq!(record.cover_for(version(0, 3, 3, 3).key()), None);
}

#[test]
fn a_later_disjoint_cover_keeps_the_one_before_pinned() {
    let mut record = Record::new(2, 10, 2).unwrap();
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
    let mut record = Record::new(2, 10, 2).unwrap();
    for id in 1..=10 {
        let durable = record.append(version(1, id, id, id)).unwrap();
        record.acknowledged(Durable::assumed(durable));
    }
    assert_eq!(record.append(version(1, 11, 11, 11)), Err(Full));
    record.append(version(2, 1, 10, 12)).unwrap();
}
fn at(millis: i64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

fn proves(record: &mut Record, version: Version) -> bool {
    record.prove(Verified::decoded(version)).is_ok()
}

#[test]
fn an_unanswered_output_frees_its_slot_and_keeps_its_witness() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    // The slot is free for a retake, and a read of the first attempt still proves it.
    record.append(version(1, 1, 1, 4)).unwrap();
    assert!(proves(&mut record, version(1, 1, 1, 3)));
    assert!(record.pins(version(1, 1, 1, 3)));
}

#[test]
fn a_level_zero_version_a_load_found_unproven_is_settled_by_a_listing() {
    let mut record = Record::new(2, 10, 1).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    record.booted(at(0));
    assert_eq!(record.append(version(0, 1, 1, 2)), Err(Full));
    record.absent(version(0, 1, 1, 1).key(), at(1_000), Duration::from_secs(1));
    record.append(version(0, 1, 1, 2)).unwrap();
}

#[test]
fn a_retry_of_an_unanswered_version_starts_its_age_over() {
    let mut record = Record::new(2, 10, 1).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    record.booted(at(0));
    record.append(version(0, 1, 1, 1)).unwrap();
    record.absent(version(0, 1, 1, 1).key(), at(1_000), Duration::from_secs(1));
    assert!(record.holds(version(0, 1, 1, 1)));
}

#[test]
fn a_full_outstanding_set_holds_the_next_output_and_evicts_nothing() {
    let mut record = Record::new(2, 10, 1).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    assert_eq!(record.append(version(1, 2, 2, 4)), Err(Full));
    assert!(record.holds(version(1, 1, 1, 3)));
    record.aborted(version(1, 1, 1, 3));
    record.append(version(1, 2, 2, 4)).unwrap();
}

#[test]
fn a_refusal_retires_its_attempt_and_claims_nothing() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let taken = record.append(version(1, 1, 1, 3)).unwrap();
    record.not_landed(Durable::assumed(taken));
    assert_eq!(
        record.prove(Verified::decoded(version(1, 1, 1, 9))),
        Err(Unproven::Unwitnessed)
    );
    assert!(record.unsettled_keys().is_empty());
}

#[test]
fn a_refusal_after_an_unanswered_attempt_keeps_the_earlier_witness() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    let refused = record.append(version(1, 1, 1, 4)).unwrap();
    record.not_landed(Durable::assumed(refused));
    // The earlier put landed and took the key: the refusal was of the retake.
    assert!(proves(&mut record, version(1, 1, 1, 3)));
}

#[test]
fn only_a_listing_past_the_bound_that_finds_the_key_absent_clears_a_witness() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(1_000));
    let key = version(1, 1, 1, 3).key();
    assert_eq!(record.unsettled_keys(), [key]);
    record.absent(key, at(1_999), Duration::from_secs(1));
    assert!(record.holds(version(1, 1, 1, 3)));
    record.absent(key, at(2_000), Duration::from_secs(1));
    assert!(!record.holds(version(1, 1, 1, 3)));
}

#[test]
fn a_listing_that_finds_the_key_present_settles_it_by_the_read() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    let landed = Verified::decoded(version(1, 1, 1, 3));
    record
        .read_back(landed, at(5_000), Duration::from_secs(1))
        .unwrap();
    assert!(record.pins(version(1, 1, 1, 3)));
    assert!(record.unsettled_keys().is_empty());
    let lost = record.append(version(1, 2, 2, 4)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    let foreign = Verified::decoded(version(1, 2, 2, 9));
    assert_eq!(
        record.read_back(foreign, at(500), Duration::from_secs(1)),
        Err(Unproven::Other)
    );
    assert!(record.holds(version(1, 2, 2, 4)));
    // Past the bound the key holding another object clears the attempt, as an absent key does.
    assert_eq!(
        record.read_back(foreign, at(5_000), Duration::from_secs(1)),
        Err(Unproven::Other)
    );
    assert!(!record.holds(version(1, 2, 2, 4)));
}

#[test]
fn a_snapshot_key_holding_another_own_version_clears_a_due_attempt() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(9, 1, 5, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    let retake = record.append(version(9, 1, 5, 4)).unwrap();
    record.acknowledged(Durable::assumed(retake));
    let read = Verified::decoded(version(9, 1, 5, 4));
    record
        .read_back(read, at(999), Duration::from_secs(1))
        .unwrap();
    assert!(record.holds(version(9, 1, 5, 3)));
    record
        .read_back(read, at(1_000), Duration::from_secs(1))
        .unwrap();
    assert!(!record.holds(version(9, 1, 5, 3)));
}

#[test]
fn a_load_moves_the_output_slot_to_the_outstanding_set_and_restamps_it() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    record.append(version(1, 2, 2, 4)).unwrap();
    record.booted(at(5_000));
    record.append(version(1, 3, 3, 5)).unwrap_err();
    // Both age from the load, on the new process's clock.
    for key in record.unsettled_keys() {
        record.absent(key, at(5_999), Duration::from_secs(1));
    }
    assert!(record.holds(version(1, 1, 1, 3)));
    assert!(record.holds(version(1, 2, 2, 4)));
}

#[test]
fn a_proven_snapshot_keeps_other_attempts_at_its_key_outstanding() {
    let mut record = Record::new(2, 10, 2).unwrap();
    let lost = record.append(version(9, 1, 5, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    let retake = record.append(version(9, 1, 5, 4)).unwrap();
    record.acknowledged(Durable::assumed(retake));
    // A snapshot's put replaces what the key holds: the first may still land over it.
    assert!(record.holds(version(9, 1, 5, 3)));
}

#[test]
fn a_retry_of_an_outstanding_output_takes_the_slot_back() {
    let mut record = Record::new(2, 10, 1).unwrap();
    let lost = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(lost), at(0));
    // The set is full, yet the same bytes sent again take the slot back from it.
    let retry = record.append(version(1, 1, 1, 3)).unwrap();
    record.unanswered(Durable::assumed(retry), at(5_000));
    record.absent(version(1, 1, 1, 3).key(), at(5_999), Duration::from_secs(1));
    assert!(record.holds(version(1, 1, 1, 3)));
}

/// A cover proves only the pending versions it holds: an input the record never held is not
/// taken in, and the versions that wait stay where they are.
#[test]
fn a_cover_proves_only_the_pending_versions_it_holds() {
    let mut record = Record::new(4, 10, 2).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    record.merged_into_cover(version(0, 2, 2, 2));
    assert!(!record.holds(version(0, 2, 2, 2)));
    assert!(record.holds(version(0, 1, 1, 1)));
}

/// A record is resized only when every part of it fits: too many pending versions for the new
/// slots is enough to keep it as it is, though its chain and its unsettled set would fit.
#[test]
fn a_record_whose_pending_versions_do_not_fit_is_not_resized() {
    let mut record = Record::new(4, 10, 2).unwrap();
    for n in 1..=3 {
        record.append(version(0, n, n, n)).unwrap();
    }
    let smaller = super::Capacity {
        slots: std::num::NonZeroUsize::new(2).unwrap(),
        chain: std::num::NonZeroUsize::new(10).unwrap(),
        unsettled: std::num::NonZeroUsize::new(2).unwrap(),
    };
    assert!(record.resized(smaller).is_none());
}

fn capacity(slots: usize, chain: usize, unsettled: usize) -> super::Capacity {
    super::Capacity {
        slots: std::num::NonZeroUsize::new(slots).unwrap(),
        chain: std::num::NonZeroUsize::new(chain).unwrap(),
        unsettled: std::num::NonZeroUsize::new(unsettled).unwrap(),
    }
}

/// A full chain or a full unsettled set resizes to a capacity that holds exactly as many, and
/// not to one that holds one fewer, whatever the other parts fit.
#[test]
fn a_resize_keeps_a_chain_or_an_unsettled_set_only_where_it_fits() {
    let mut chain = Record::new(4, 3, 2).unwrap();
    for n in 1..=3 {
        let cover = chain.append(version(1, n, n, n)).unwrap();
        chain.acknowledged(Durable::assumed(cover));
    }
    assert!(chain.resized(capacity(8, 3, 2)).is_some());
    assert!(chain.resized(capacity(8, 2, 2)).is_none());
    let mut unsettled = Record::new(4, 3, 2).unwrap();
    for n in 1..=2 {
        let lost = unsettled.append(version(1, n, n, n)).unwrap();
        unsettled.unanswered(Durable::assumed(lost), at(0));
    }
    assert!(unsettled.resized(capacity(8, 3, 2)).is_some());
    assert!(unsettled.resized(capacity(8, 3, 1)).is_none());
}
