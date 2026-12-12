use lsr_ltx::{FileChecksum, Timestamp, Txid, TxidRange};
use proptest::prelude::*;

use super::{ImageError, decode, encode, half_len};
use crate::layout::{FileKey, Level};
use crate::witness_record::{Durable, Record, Version};

fn version(level: u8, min: u64, max: u64, sum: u64) -> Version {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    let key = FileKey::new(Level::new(level).unwrap(), range);
    Version::new(
        key,
        sum.checked_add(100).unwrap(),
        FileChecksum::from_raw((1 << 63) | sum).unwrap(),
    )
}

fn record() -> Record {
    let mut record = Record::new(4, 3, 2).unwrap();
    record.append(version(0, 1, 1, 1)).unwrap();
    let cover = record.append(version(1, 1, 1, 2)).unwrap();
    record.acknowledged(Durable::assumed(cover));
    record.append(version(0, 2, 2, 3)).unwrap();
    let lost = record.append(version(2, 1, 2, 4)).unwrap();
    record.unanswered(Durable::assumed(lost), Timestamp::from_unix_millis(0));
    record.append(version(2, 1, 2, 5)).unwrap();
    record
}

fn reseal(half: &mut [u8]) {
    let body = half.len().checked_sub(8).unwrap();
    let mut digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64GoIso);
    digest.update(&half[..body]);
    half[body..].copy_from_slice(&digest.finalize().to_be_bytes());
}

#[test]
fn a_record_comes_back_from_its_half() {
    let record = record();
    let half = encode(&record, 7).unwrap();
    assert_eq!(half.len(), half_len(record.capacity()).unwrap());
    assert_eq!(decode(&half), Ok((record, 7)));
}

#[test]
fn a_short_half_is_refused() {
    assert_eq!(decode(&[0; 10]), Err(ImageError::Short(10)));
}

#[test]
fn a_half_without_the_magic_is_refused() {
    let mut half = encode(&record(), 1).unwrap();
    half[0] = b'x';
    assert_eq!(decode(&half), Err(ImageError::Magic));
}

#[test]
fn a_torn_half_fails_its_checksum() {
    let mut half = encode(&record(), 1).unwrap();
    let last = half.len() - 9;
    half[last] ^= 1;
    assert_eq!(decode(&half), Err(ImageError::Checksum));
}

#[test]
fn a_half_of_another_length_than_its_capacity_is_refused() {
    let mut half = encode(&record(), 1).unwrap();
    half.truncate(half.len() - 8);
    half.extend_from_slice(&[0; 8]);
    half.insert(40, 0);
    reseal(&mut half);
    assert_eq!(decode(&half), Err(ImageError::Capacity));
}

#[test]
fn more_entries_than_the_capacity_holds_are_refused() {
    let mut half = encode(&record(), 1).unwrap();
    // The pending count, at the slots' value: one more than a record may hold.
    half[28..32].copy_from_slice(&4u32.to_be_bytes());
    reseal(&mut half);
    assert_eq!(decode(&half), Err(ImageError::Count));
}

#[test]
fn more_outstanding_outputs_than_the_capacity_holds_are_refused() {
    let mut half = encode(&record(), 1).unwrap();
    // The outstanding count, one past the two the record is sized for.
    half[38..42].copy_from_slice(&3u32.to_be_bytes());
    reseal(&mut half);
    assert_eq!(decode(&half), Err(ImageError::Count));
}

#[test]
fn an_entry_that_names_no_file_is_refused() {
    let mut half = encode(&record(), 1).unwrap();
    // The first entry's level.
    half[42] = 200;
    reseal(&mut half);
    assert_eq!(decode(&half), Err(ImageError::Entry));
}

proptest! {
    #[test]
    fn every_record_comes_back_from_its_half(
        ids in proptest::collection::vec(1u64..50, 0..6),
        covers in proptest::collection::vec((1u64..50, 1u64..20), 0..4),
        seq in any::<u64>(),
    ) {
        let mut record = Record::new(8, 4, 2).unwrap();
        for (n, id) in ids.iter().enumerate() {
            let _full = record.append(version(0, *id, *id, u64::try_from(n).unwrap()));
        }
        for (n, (min, len)) in covers.iter().enumerate() {
            let sum = u64::try_from(n).unwrap().checked_add(100).unwrap();
            let cover = version(1, *min, min.checked_add(*len).unwrap(), sum);
            if let Ok(appended) = record.append(cover) {
                // Every other output goes unanswered, and stays outstanding.
                if n % 2 == 0 {
                    record.acknowledged(Durable::assumed(appended));
                } else {
                    record.unanswered(Durable::assumed(appended), Timestamp::from_unix_millis(0));
                }
            }
        }
        let half = encode(&record, seq).unwrap();
        prop_assert_eq!(decode(&half), Ok((record, seq)));
    }
}

/// The file's layout, spelled out so a change to it shows here: a head of 42 bytes (magic,
/// sequence, the three capacities, the two entry counts, the output and tip flags, the
/// outstanding count), 33 bytes an entry (a level, then the range's two ids, the length and
/// the checksum), and an 8-byte checksum. A record of 4 slots, a chain of 3 and 2 unsettled
/// holds 10 entries: the output's and each slot's, chain's and unsettled's.
#[test]
fn a_half_is_the_head_its_entries_and_a_checksum() {
    let capacity = super::Capacity {
        slots: std::num::NonZeroUsize::new(4).unwrap(),
        chain: std::num::NonZeroUsize::new(3).unwrap(),
        unsettled: std::num::NonZeroUsize::new(2).unwrap(),
    };
    assert_eq!(super::half_len(capacity), Some(42 + 10 * 33 + 8));
    let record = Record::new(4, 3, 2).unwrap();
    assert_eq!(super::encode(&record, 1).map(|half| half.len()), Some(380));
}

/// A record with its chain full: three disjoint pinned covers.
fn full_chain() -> Record {
    let mut record = Record::new(4, 3, 2).unwrap();
    for n in 1..=3 {
        let cover = record.append(version(1, n, n, n)).unwrap();
        record.acknowledged(Durable::assumed(cover));
    }
    record
}

/// A record with its unsettled set full: two outputs with no answer.
fn full_unsettled() -> Record {
    let mut record = Record::new(4, 3, 2).unwrap();
    for n in 1..=2 {
        let lost = record.append(version(1, n, n, n)).unwrap();
        record.unanswered(Durable::assumed(lost), Timestamp::from_unix_millis(0));
    }
    record
}

/// A record filled to its chain, or to its unsettled set, comes back: the bounds are what the
/// capacity holds, not one short of it.
#[test]
fn a_full_chain_and_a_full_unsettled_set_come_back() {
    for record in [full_chain(), full_unsettled()] {
        let half = encode(&record, 1).unwrap();
        decode(&half).unwrap();
    }
}

/// A chain count one past the capacity is refused, as the other counts are.
#[test]
fn more_covers_than_the_chain_holds_are_refused() {
    let mut half = encode(&full_chain(), 1).unwrap();
    // The covers count, one past the chain of three.
    half[34..38].copy_from_slice(&4u32.to_be_bytes());
    reseal(&mut half);
    assert_eq!(decode(&half), Err(ImageError::Count));
}
