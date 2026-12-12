use std::io;
use std::num::NonZeroUsize;

use lsr_ltx::{FileChecksum, Timestamp, Txid, TxidRange};

use super::{Capacity, Opened, RecordLog, Unwritten};
use crate::fault::Fault;
use crate::layout::{FileKey, Level};
use crate::mem::record::{MemRecordFile, RecordFault};
use crate::witness_record::{Verified, Version};

fn version(level: u8, id: u64, sum: u64) -> Version {
    let range = TxidRange::new(Txid::new(id).unwrap(), Txid::new(id).unwrap()).unwrap();
    let key = FileKey::new(Level::new(level).unwrap(), range);
    Version::new(key, 100, FileChecksum::from_raw((1 << 63) | sum).unwrap())
}

fn n(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn sized(slots: usize, chain: usize) -> Capacity {
    Capacity {
        slots: n(slots),
        chain: n(chain),
        unsettled: n(2),
    }
}

const NOW: Timestamp = Timestamp::from_unix_millis(0);

fn open(file: &mut MemRecordFile) -> (RecordLog, Opened) {
    RecordLog::open(file, sized(4, 3), NOW).unwrap()
}

#[test]
fn a_first_boot_creates_the_record_and_the_next_loads_it() {
    let mut file = MemRecordFile::new();
    let (mut log, opened) = open(&mut file);
    assert_eq!(opened, Opened::Created);
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    let (mut again, opened) = open(&mut file);
    assert_eq!(opened, Opened::Loaded);
    again.prove(Verified::decoded(version(0, 1, 1))).unwrap();
}

#[test]
fn a_version_costs_one_sync_and_a_retry_of_it_none() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    let before = file.syncs();
    let durable = log.durable(&mut file, version(0, 1, 1)).unwrap();
    assert_eq!(durable.version(), version(0, 1, 1));
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    assert_eq!(file.syncs().checked_sub(before), Some(1));
    assert_eq!(log.syncs(), file.syncs());
}

#[test]
fn a_full_disk_leaves_the_version_unwritten_and_the_retry_writes_it() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    file.plant(RecordFault::WriteFails(io::ErrorKind::StorageFull));
    assert_eq!(
        log.durable(&mut file, version(0, 1, 1)),
        Err(Unwritten::Fault(Fault::LocalDiskFull))
    );
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    file.power_loss(false);
    let (mut again, _) = open(&mut file);
    again.prove(Verified::decoded(version(0, 1, 1))).unwrap();
}

#[test]
fn a_torn_write_leaves_the_half_before_it() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    file.plant(RecordFault::Torn);
    log.durable(&mut file, version(0, 2, 2)).unwrap_err();
    file.power_loss(true);
    let (mut again, opened) = open(&mut file);
    assert_eq!(opened, Opened::Loaded);
    again.prove(Verified::decoded(version(0, 1, 1))).unwrap();
    again
        .prove(Verified::decoded(version(0, 2, 2)))
        .unwrap_err();
}

#[test]
fn a_failed_sync_is_written_again_whole() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    file.plant(RecordFault::SyncFails);
    assert_eq!(
        log.durable(&mut file, version(0, 1, 1)),
        Err(Unwritten::Fault(Fault::LocalFsyncFailed))
    );
    let before = file.syncs();
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    assert_eq!(file.syncs().checked_sub(before), Some(1));
    file.power_loss(false);
    let (mut again, _) = open(&mut file);
    again.prove(Verified::decoded(version(0, 1, 1))).unwrap();
}

#[test]
fn a_failed_create_leaves_no_record_and_the_next_boot_creates_it() {
    let mut file = MemRecordFile::new();
    file.plant(RecordFault::SyncFails);
    RecordLog::open(&mut file, sized(4, 3), NOW).unwrap_err();
    assert_eq!(file.bytes(), None);
    assert_eq!(open(&mut file).1, Opened::Created);
}

#[test]
fn a_record_no_half_of_which_decodes_is_replaced_by_an_empty_one() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    file.set_bytes(vec![7; file.bytes().unwrap().len()]);
    let (mut again, opened) = open(&mut file);
    assert!(matches!(opened, Opened::Reset(_)));
    again
        .prove(Verified::decoded(version(0, 1, 1)))
        .unwrap_err();
}

#[test]
fn a_proof_is_written_with_the_next_version() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    let first = log.durable(&mut file, version(0, 1, 1)).unwrap();
    log.acknowledged(&mut file, first).1.unwrap();
    log.durable(&mut file, version(0, 2, 2)).unwrap();
    log.durable(&mut file, version(0, 3, 3)).unwrap();
    // Slots 4 hold three pending: the first, proven, left room for the two after it.
    log.durable(&mut file, version(0, 4, 4)).unwrap();
    assert_eq!(
        log.durable(&mut file, version(0, 5, 5)),
        Err(Unwritten::Full)
    );
    let (again, _) = open(&mut file);
    assert!(again.full());
}

#[test]
fn a_record_of_another_capacity_is_resized_when_its_entries_fit() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    let (mut bigger, opened) = RecordLog::open(&mut file, sized(8, 5), NOW).unwrap();
    assert_eq!(opened, Opened::Resized);
    bigger.prove(Verified::decoded(version(0, 1, 1))).unwrap();
    let (_, opened) = RecordLog::open(&mut file, sized(8, 5), NOW).unwrap();
    assert_eq!(opened, Opened::Loaded);
}

#[test]
fn a_record_whose_entries_do_not_fit_a_smaller_capacity_is_kept() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = RecordLog::open(&mut file, sized(8, 5), NOW).unwrap();
    for id in 1..=4 {
        log.durable(&mut file, version(0, id, id)).unwrap();
    }
    let (_, opened) = RecordLog::open(&mut file, sized(4, 3), NOW).unwrap();
    assert_eq!(opened, Opened::Kept);
}

#[test]
fn a_cover_answered_frees_the_pending_versions_it_holds() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    for id in 1..=3 {
        log.durable(&mut file, version(0, id, id)).unwrap();
    }
    assert!(log.full());
    log.merged([version(0, 1, 1), version(0, 2, 2)]);
    assert!(!log.full());
}
#[test]
fn an_answered_output_costs_one_sync_and_survives_a_crash_pinned() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    let cover = log.durable(&mut file, version(1, 1, 9)).unwrap();
    let before = file.syncs();
    log.acknowledged(&mut file, cover).1.unwrap();
    assert_eq!(file.syncs().checked_sub(before), Some(1));
    file.power_loss(false);
    let (mut again, _) = open(&mut file);
    // The slot is free for the next output, and the cover is still proven.
    again.durable(&mut file, version(1, 2, 10)).unwrap();
    again.prove(Verified::decoded(version(1, 1, 9))).unwrap();
}

#[test]
fn a_refusal_costs_one_sync_and_the_other_settlements_ride_the_next_write() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    let refused = log.durable(&mut file, version(1, 1, 9)).unwrap();
    let syncs = file.syncs();
    log.not_landed(&mut file, refused).unwrap();
    assert_eq!(file.syncs().checked_sub(syncs), Some(1));
    let lost = log.durable(&mut file, version(1, 2, 10)).unwrap();
    log.unanswered(lost, NOW);
    let aborted = log.durable(&mut file, version(1, 3, 11)).unwrap();
    log.unanswered(aborted, NOW);
    log.aborted(aborted.version());
    let syncs = file.syncs();
    for key in log.unsettled_keys() {
        log.absent(key, NOW, std::time::Duration::from_secs(1));
    }
    assert_eq!(file.syncs(), syncs);
    log.durable(&mut file, version(0, 4, 4)).unwrap();
    file.power_loss(false);
    let (mut again, _) = open(&mut file);
    // Only the unanswered put is still witnessed.
    again.prove(Verified::decoded(version(1, 2, 10))).unwrap();
    again
        .prove(Verified::decoded(version(1, 1, 9)))
        .unwrap_err();
    again
        .prove(Verified::decoded(version(1, 3, 11)))
        .unwrap_err();
}

#[test]
fn a_crash_before_the_next_write_leaves_a_read_back_to_do_again() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    let lost = log.durable(&mut file, version(1, 1, 9)).unwrap();
    log.unanswered(lost, NOW);
    let key = version(1, 1, 9).key();
    assert_eq!(log.unsettled_keys(), [key]);
    let read = Verified::decoded(version(1, 1, 9));
    log.read_back(read, NOW, std::time::Duration::from_secs(1))
        .unwrap();
    assert!(log.unsettled_keys().is_empty());
    file.power_loss(false);
    let (again, _) = open(&mut file);
    assert_eq!(again.unsettled_keys(), [key]);
}

#[test]
fn an_output_left_in_its_slot_by_a_crash_is_outstanding_after_the_load() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    log.durable(&mut file, version(1, 1, 9)).unwrap();
    file.power_loss(false);
    let (mut again, _) = open(&mut file);
    // The slot is free; the put that may still land is still witnessed.
    again.durable(&mut file, version(1, 2, 10)).unwrap();
    again.prove(Verified::decoded(version(1, 1, 9))).unwrap();
}

/// A record file deleted under a running engine (its meta directory gone) is created again by
/// the next write, holding the record in memory, which the next boot loads.
#[test]
fn a_record_file_deleted_under_the_engine_is_created_again_by_the_next_write() {
    let mut file = MemRecordFile::new();
    let (mut log, _) = open(&mut file);
    log.durable(&mut file, version(0, 1, 1)).unwrap();
    file.lose();
    log.durable(&mut file, version(0, 2, 2)).unwrap();
    assert_eq!(log.syncs(), file.syncs());
    let (mut again, opened) = open(&mut file);
    assert_eq!(opened, Opened::Loaded);
    again.prove(Verified::decoded(version(0, 1, 1))).unwrap();
    again.prove(Verified::decoded(version(0, 2, 2))).unwrap();
}

/// A witness names its record when debugged: what a failed publish's report prints.
#[test]
fn a_witness_prints_its_record() {
    let mut scratch = super::Scratch::new();
    let printed = format!("{:?}", scratch.witness());
    assert!(printed.starts_with("Witness"), "{printed}");
    assert!(printed.contains("RecordLog"), "{printed}");
}
