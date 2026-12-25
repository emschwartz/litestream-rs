use lsr_core::conformance::block_on;
use lsr_core::{
    Level, MemStore, ObjectStore, PageLimit, ReadLen, SeededEntropy, StoreError, StoreOp, Upload,
};
use lsr_ltx::Timestamp;

use super::*;
use crate::exec::{Polls, RunEnd, count_polls, run_until};
use crate::testkit::{fkey, ltx, origin, put};
use lsr_core::WriteMode;

fn listed<S: ObjectStore>(store: &S) -> usize {
    block_on(store.list(Level::new(0).unwrap(), None, PageLimit::MAX))
        .unwrap()
        .files
        .len()
}

fn boom() -> StoreError {
    StoreError::Transient {
        op: StoreOp::Upload,
        kind: std::io::ErrorKind::Other,
    }
}

async fn upload<S: ObjectStore>(store: &S, n: u64) -> Result<(), StoreError> {
    let mut up = store
        .begin_upload(
            &fkey(0, n, n),
            Timestamp::from_unix_millis(5),
            WriteMode::Replace,
        )
        .await?;
    up.write(&ltx(n, n, 1, 1, None)).await?;
    up.commit().await?;
    Ok(())
}

#[test]
fn yield_makes_every_store_call_a_crash_point() {
    let store = YieldEachCall::new(MemStore::new());
    let (done, polls) = count_polls(upload(&store, 1));
    done.unwrap();
    assert_eq!(polls, 3, "begin, write and commit are one await point each");
    let (_, polls) = count_polls(store.list(Level::new(0).unwrap(), None, PageLimit::MAX));
    assert_eq!(polls, 1);
    let one = ReadLen::new(1).unwrap();
    let (_, polls) = count_polls(store.read(&fkey(0, 1, 1), 0, one));
    assert_eq!(polls, 1);
    let (_, polls) = count_polls(store.delete(&[fkey(0, 1, 1)]));
    assert_eq!(polls, 1);
}

#[test]
fn a_crash_before_the_commit_publishes_nothing() {
    let raw = MemStore::new();
    let store = YieldEachCall::new(raw.clone());
    assert!(matches!(
        run_until(upload(&store, 1), Polls::new(2)),
        RunEnd::Crashed { polls: 2 }
    ));
    assert_eq!(listed(&raw), 0);
    assert!(matches!(
        run_until(upload(&store, 1), Polls::new(3)),
        RunEnd::Done(Ok(()))
    ));
    assert_eq!(listed(&raw), 1);
}

#[test]
fn faults_wrapper_leaves_raw_store_clean() {
    let raw = MemStore::new();
    put(&raw, 0, 1, 1, &ltx(1, 1, 1, 7, None));
    let faults = Faults::new(
        raw.clone(),
        vec![(StoreOp::Read, 0, FaultShape::FlipByteOnRead { at: 3 })],
        1,
    );
    let len = ReadLen::new(8).unwrap();
    let clean = block_on(raw.read(&fkey(0, 1, 1), 0, len)).unwrap();
    let flipped = block_on(faults.read(&fkey(0, 1, 1), 0, len)).unwrap();
    assert_ne!(clean, flipped);
    assert_eq!(clean.get(3).map(|b| b ^ 1), flipped.get(3).copied());
    assert_eq!(block_on(raw.read(&fkey(0, 1, 1), 0, len)).unwrap(), clean);
    assert_eq!(
        block_on(faults.read(&fkey(0, 1, 1), 0, len)).unwrap(),
        clean
    );
}

/// A lie reaches a read of an object's last bytes too, and not the one-byte read that asks
/// whether the object is there.
#[test]
fn a_flip_reaches_a_read_that_starts_past_its_byte() {
    let raw = MemStore::new();
    put(&raw, 0, 1, 1, &ltx(1, 1, 1, 7, None));
    let read = |offset: u64, len: u32| {
        let flip = FaultShape::FlipByteOnRead { at: 3 };
        let faults = Faults::new(raw.clone(), vec![(StoreOp::Read, 0, flip)], 1);
        let len = ReadLen::new(len).unwrap();
        let clean = block_on(raw.read(&fkey(0, 1, 1), offset, len)).unwrap();
        let got = block_on(faults.read(&fkey(0, 1, 1), offset, len)).unwrap();
        (clean, got)
    };
    let (clean, got) = read(20, 8);
    assert_eq!(got.first().copied(), clean.first().map(|b| b ^ 1));
    assert_eq!(got.get(1..), clean.get(1..));
    let (clean, got) = read(0, 1);
    assert_eq!(got, clean);
}

#[test]
fn err_before_publish_is_invisible() {
    let raw = MemStore::new();
    let recorder = Recorder::new(raw.clone());
    let log = recorder.log();
    // Upload calls count begin (0), write (1), commit (2).
    let faults = Faults::new(
        recorder,
        vec![(StoreOp::Upload, 2, FaultShape::Error(boom()))],
        1,
    );
    assert_eq!(block_on(upload(&faults, 1)), Err(boom()));
    assert_eq!(listed(&raw), 0);
    assert!(log.is_empty(), "the recorder saw no commit");
}

#[test]
fn recorder_records_err_after_publish() {
    let raw = MemStore::new();
    let recorder = Recorder::new(raw.clone());
    let log = recorder.log();
    let faults = Faults::new(
        recorder,
        vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
        1,
    );
    let wal = Some(origin(1, 1));
    let bytes = ltx(1, 1, 1, 1, wal);
    let result = block_on(async {
        let mut up = faults
            .begin_upload(
                &fkey(0, 1, 1),
                Timestamp::from_unix_millis(5),
                WriteMode::Replace,
            )
            .await?;
        up.write(&bytes).await?;
        up.commit().await
    });
    assert_eq!(result, Err(boom()), "the caller saw a failure");
    assert_eq!(listed(&raw), 1, "yet the object is published");
    let events = log.events();
    assert_eq!(events.len(), 1);
    let RecorderEvent::Put {
        key, origin: got, ..
    } = &events[0]
    else {
        panic!("expected a put, got {events:?}");
    };
    assert_eq!(*key, fkey(0, 1, 1));
    assert_eq!(*got, wal);
}

async fn create_only<S: ObjectStore>(store: &S) -> Result<(), StoreError> {
    let mut up = store
        .begin_upload(
            &fkey(0, 1, 1),
            Timestamp::from_unix_millis(5),
            WriteMode::New,
        )
        .await?;
    up.write(&ltx(1, 1, 1, 1, None)).await?;
    up.commit().await?;
    Ok(())
}

#[test]
fn bytes_refused_for_a_key_the_recorder_saw_land_are_counted_apart() {
    let recorder = Recorder::new(MemStore::new());
    let log = recorder.log();
    block_on(create_only(&recorder)).unwrap();
    let before = log.counts();
    assert!(matches!(
        block_on(create_only(&recorder)),
        Err(StoreError::AlreadyExists { .. })
    ));
    let after = log.counts();
    let sent = after.written_bytes - before.written_bytes;
    assert!(sent > 0);
    assert_eq!(after.refused_held_bytes - before.refused_held_bytes, sent);
    assert_eq!(after.committed_bytes, before.committed_bytes);
}

/// A create-only put refused while the bucket holds the same bytes at its key (an earlier put
/// landed and its answer was lost) went up once, so its bytes are in one count. The waste judge
/// subtracts the counts from what was written, and one upload in two of them hid as many bytes
/// of another.
#[test]
fn bytes_refused_over_the_same_object_are_in_one_count() {
    for conditional in [true, false] {
        let raw = MemStore::new();
        let digest = content_digest(&ltx(1, 1, 1, 1, None));
        let recorder = Recorder::new(raw.clone())
            .landed_through(Arc::new(move |_: &FileKey| Some(digest)), Arc::new(|| 0));
        let log = recorder.log();
        block_on(create_only(&recorder)).unwrap();
        if !conditional {
            raw.refuse_create_only();
        }
        let before = log.counts();
        let refused = block_on(create_only(&recorder)).unwrap_err();
        assert_eq!(
            matches!(refused, StoreError::CreateOnlyUnsupported { .. }),
            !conditional
        );
        let after = log.counts();
        let excused: u64 = log.create_only_refusals().iter().map(|r| r.bytes).sum();
        let counted = (after.committed_bytes - before.committed_bytes)
            + (after.refused_held_bytes - before.refused_held_bytes)
            + excused;
        let sent = after.written_bytes - before.written_bytes;
        assert!(sent > 0);
        assert_eq!(counted, sent, "conditional writes: {conditional}");
    }
}

#[test]
fn bytes_refused_for_a_key_the_recorder_never_saw_land_stay_wasted() {
    let raw = MemStore::new();
    block_on(create_only(&raw)).unwrap();
    let recorder = Recorder::new(raw);
    let log = recorder.log();
    assert!(matches!(
        block_on(create_only(&recorder)),
        Err(StoreError::AlreadyExists { .. })
    ));
    assert_eq!(log.counts().refused_held_bytes, 0);
}

/// A snapshot's writer may still read the database until its upload holds the whole file, and
/// not after: a commit that waits is no reason for a WAL that grows. A level-0 upload never is.
#[test]
fn a_snapshot_is_part_way_until_its_upload_holds_the_whole_file() {
    let recorder = Recorder::new(MemStore::new());
    let log = recorder.log();
    let bytes = ltx(1, 3, 1, 7, None);
    let begin = |level| {
        block_on(recorder.begin_upload(
            &fkey(level, 1, 3),
            Timestamp::from_unix_millis(5),
            WriteMode::Replace,
        ))
        .unwrap()
    };
    let _level_zero = begin(0);
    assert!(!log.snapshot_part_way());
    let mut snapshot = begin(9);
    assert!(log.snapshot_part_way());
    let (last, before) = bytes.split_last().unwrap();
    for byte in before {
        block_on(snapshot.write(&[*byte])).unwrap();
        assert!(log.snapshot_part_way());
    }
    block_on(snapshot.write(&[*last])).unwrap();
    assert!(!log.snapshot_part_way());
    assert_eq!(log.open_written().len(), 2, "its commit is still to come");
}

/// One size-mismatch level-0 upload through `faults`: the bytes sent and what
/// the commit acknowledged.
fn short_write(faults: &Faults<MemStore>, mode: WriteMode) -> (Vec<u8>, FileInfo) {
    short_write_at(faults, 0, mode)
}

/// As [`short_write`], at `level`.
fn short_write_at(faults: &Faults<MemStore>, level: u8, mode: WriteMode) -> (Vec<u8>, FileInfo) {
    let bytes = ltx(1, 1, 1, 1, None);
    let info = block_on(async {
        let mut up = faults
            .begin_upload(&fkey(level, 1, 1), Timestamp::from_unix_millis(5), mode)
            .await?;
        up.write(&bytes).await?;
        up.commit().await
    })
    .unwrap();
    (bytes, info)
}

#[test]
fn a_size_mismatch_publishes_a_byte_short_and_acknowledges_what_it_holds() {
    let raw = MemStore::new();
    let faults = Faults::new(
        raw.clone(),
        vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        1,
    )
    .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
    let (bytes, info) = short_write(&faults, WriteMode::New);
    let held = block_on(read_all(&raw, &info.key)).unwrap();
    assert_eq!(held.as_slice(), bytes.split_last().unwrap().1);
    assert_eq!(info.size, u64::try_from(held.len()).unwrap());
}

/// A short level-0 object is damage at once, whichever way it was written: the engine must not
/// delete it, so a restore may stop on it until the key is written again.
#[test]
fn a_short_level_0_object_is_damage_the_store_keeps() {
    for mode in [WriteMode::New, WriteMode::Replace] {
        let raw = MemStore::new();
        let faults = Faults::new(
            raw.clone(),
            vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
            1,
        )
        .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
        let (_, info) = short_write(&faults, mode);
        assert_eq!(faults.handle().damaged(), vec![info.key], "{mode:?}");
    }
}

/// An object the store corrupted, or a level-0 one it kept short, is damage until the key holds
/// other bytes: one sent again whole must read (docs/decisions/D733.md).
#[test]
fn a_damaged_object_sent_again_is_damage_no_more() {
    for shape in [FaultShape::CorruptPublish, FaultShape::SizeMismatch] {
        let raw = MemStore::new();
        let faults = Faults::new(raw.clone(), vec![(StoreOp::Upload, 0, shape)], 1)
            .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
        let key = fkey(0, 1, 1);
        let bytes = ltx(1, 1, 1, 1, None);
        let send = || {
            block_on(async {
                let at = Timestamp::from_unix_millis(5);
                let mut up = faults.begin_upload(&key, at, WriteMode::Replace).await?;
                up.write(&bytes).await?;
                up.commit().await
            })
        };
        drop(send());
        assert_eq!(faults.handle().damaged(), [key]);
        send().unwrap();
        assert!(faults.handle().damaged().is_empty());
        assert_eq!(faults.handle().dealt(), [key]);
    }
}

/// A short output the engine could not delete is damage the store keeps; one never deleted is
/// not, so a restore that meets it stays judged.
#[test]
fn a_short_object_whose_delete_fails_is_damage_the_store_keeps() {
    let raw = MemStore::new();
    let refused = StoreError::Refused {
        op: StoreOp::Delete,
        status: 405,
    };
    let faults = Faults::new(
        raw.clone(),
        vec![
            (StoreOp::Upload, 0, FaultShape::SizeMismatch),
            (StoreOp::Delete, 0, FaultShape::Error(refused)),
        ],
        1,
    )
    .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
    let (_, info) = short_write_at(&faults, 1, WriteMode::New);
    assert!(faults.handle().damaged().is_empty());
    assert!(block_on(faults.delete(&[info.key])).is_err());
    assert_eq!(faults.handle().damaged(), vec![info.key]);
}

/// A crash that drops the engine's delete of a short object before the store has run it
/// leaves the object in the store, as a failed delete does: damage a restore may meet, until a
/// later delete removes it.
#[test]
fn a_short_object_whose_delete_a_crash_cut_off_is_damage_the_store_keeps() {
    let raw = MemStore::new();
    let faults = Faults::new(
        YieldEachCall::new(raw.clone()),
        vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        1,
    )
    .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
    let info = block_on(async {
        let mut up = faults
            .begin_upload(
                &fkey(1, 1, 1),
                Timestamp::from_unix_millis(5),
                WriteMode::New,
            )
            .await?;
        up.write(&ltx(1, 1, 1, 1, None)).await?;
        up.commit().await
    })
    .unwrap();
    assert!(matches!(
        run_until(faults.delete(&[info.key]), Polls::new(0)),
        RunEnd::Crashed { polls: 0 }
    ));
    block_on(read_all(&raw, &info.key)).unwrap();
    assert_eq!(faults.handle().damaged(), vec![info.key]);
    block_on(faults.delete(&[info.key])).unwrap();
    block_on(read_all(&raw, &info.key)).unwrap_err();
    assert!(faults.handle().damaged().is_empty());
}

/// The store held the short bytes of an object whose delete a crash cut off until a later
/// delete removed them: the object stays among those the store damaged, so a repair that read
/// it rotten on the boot between is judged on the bytes the store really held.
#[test]
fn a_short_object_a_crash_kept_stays_dealt_after_a_later_delete() {
    let raw = MemStore::new();
    let faults = Faults::new(
        YieldEachCall::new(raw.clone()),
        vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        1,
    )
    .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
    let info = block_on(async {
        let mut up = faults
            .begin_upload(
                &fkey(9, 1, 3),
                Timestamp::from_unix_millis(5),
                WriteMode::New,
            )
            .await?;
        up.write(&ltx(1, 3, 1, 1, None)).await?;
        up.commit().await
    })
    .unwrap();
    assert!(faults.handle().dealt().is_empty());
    assert!(matches!(
        run_until(faults.delete(&[info.key]), Polls::new(0)),
        RunEnd::Crashed { polls: 0 }
    ));
    assert_eq!(faults.handle().dealt(), vec![info.key]);
    assert!(matches!(
        run_until(faults.delete(&[info.key]), Polls::new(0)),
        RunEnd::Crashed { polls: 0 }
    ));
    assert_eq!(faults.handle().dealt(), vec![info.key]);
    block_on(faults.delete(&[info.key])).unwrap();
    assert_eq!(faults.handle().dealt(), vec![info.key]);
}

/// A short object the engine deleted at once never stood in the store as damage.
#[test]
fn a_short_object_deleted_at_once_is_not_dealt() {
    let raw = MemStore::new();
    let faults = Faults::new(
        raw.clone(),
        vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        1,
    )
    .corrupting_through(crate::remote::Bucket::Mem(raw.clone()));
    let (_, info) = short_write_at(&faults, 1, WriteMode::New);
    block_on(faults.delete(&[info.key])).unwrap();
    assert!(faults.handle().dealt().is_empty());
}

#[test]
fn a_size_mismatch_without_the_raw_store_only_understates_the_size() {
    let raw = MemStore::new();
    let faults = Faults::new(
        raw.clone(),
        vec![(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        1,
    );
    let (bytes, info) = short_write(&faults, WriteMode::New);
    assert_eq!(block_on(read_all(&raw, &info.key)).unwrap(), bytes);
    assert_eq!(info.size, u64::try_from(bytes.len()).unwrap() - 1);
    assert!(faults.handle().damaged().is_empty());
}

#[test]
fn a_rate_fault_fires_from_its_call_on_and_never_exhausts() {
    let raw = MemStore::new();
    let faults = Faults::new(
        raw,
        vec![(
            StoreOp::List,
            1,
            FaultShape::Rate {
                per_mille: 1000,
                err: boom(),
            },
        )],
        3,
    );
    let list = || block_on(faults.list(Level::new(0).unwrap(), None, PageLimit::MAX));
    list().unwrap();
    assert_eq!(list().unwrap_err(), boom());
    assert_eq!(list().unwrap_err(), boom());
    assert_eq!(faults.handle().calls(StoreOp::List), 3);
}

#[test]
fn stage_power_loss_drops_or_tears_only_volatile() {
    let mut dropped = 0;
    let mut torn = 0;
    for seed in 0..40 {
        let raw = MemStore::new();
        let volatile = Volatile::new(raw.clone());
        let handle = volatile.handle();
        let durable = ltx(1, 1, 1, 1, None);
        let fresh = ltx(2, 2, 1, 2, None);
        block_on(async {
            let mut up = volatile
                .begin_upload(
                    &fkey(0, 1, 1),
                    Timestamp::from_unix_millis(5),
                    WriteMode::Replace,
                )
                .await
                .unwrap();
            up.write(&durable).await.unwrap();
            up.commit().await.unwrap();
        });
        put(&raw, 0, 2, 2, &fresh);
        handle.mark_volatile(fkey(0, 2, 2));
        let entropy = SeededEntropy::new(seed);
        let lost = block_on(handle.power_loss(&raw, &entropy)).unwrap();
        assert_eq!(lost.len(), 1);
        assert_eq!(lost[0].0, fkey(0, 2, 2));
        assert!(handle.volatile().is_empty());
        let len = ReadLen::new(1 << 16).unwrap();
        assert_eq!(
            block_on(raw.read(&fkey(0, 1, 1), 0, len)).unwrap(),
            durable,
            "a durable file is untouched"
        );
        match lost[0].1 {
            Lost::Dropped => {
                dropped += 1;
                assert_eq!(listed(&raw), 1);
            }
            Lost::Torn { kept } => {
                torn += 1;
                let left = block_on(raw.read(&fkey(0, 2, 2), 0, len)).unwrap();
                assert_eq!(u64::try_from(left.len()).unwrap(), kept);
                assert!(left.len() < fresh.len());
            }
            Lost::Restored => panic!("nothing was unlinked"),
        }
    }
    assert!(dropped > 0 && torn > 0, "{dropped} dropped, {torn} torn");
}

#[test]
fn a_late_error_leaves_the_key_volatile_until_a_later_commit_syncs() {
    let raw = MemStore::new();
    let volatile = Volatile::new(raw.clone());
    let handle = volatile.handle();
    let faults = Faults::new(
        volatile,
        vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
        1,
    )
    .volatile_on_late_error(handle.clone());
    assert_eq!(block_on(upload(&faults, 1)), Err(boom()));
    assert_eq!(handle.volatile(), vec![fkey(0, 1, 1)]);
    block_on(upload(&faults, 2)).unwrap();
    assert!(handle.volatile().is_empty());
}

/// The boot's scratch removal reaches the store under every simulator wrapper, with its count
/// and with no fault drawn.
#[test]
fn remove_scratch_is_forwarded_by_every_wrapper() {
    let raw = MemStore::new();
    raw.plant_scratch(1);
    assert_eq!(
        block_on(YieldEachCall::new(raw.clone()).remove_scratch()),
        Ok(1)
    );
    raw.plant_scratch(2);
    assert_eq!(block_on(Recorder::new(raw.clone()).remove_scratch()), Ok(2));
    raw.plant_scratch(3);
    assert_eq!(block_on(Volatile::new(raw.clone()).remove_scratch()), Ok(3));
    raw.plant_scratch(4);
    let faults = Faults::new(
        raw.clone(),
        vec![(StoreOp::Delete, 0, FaultShape::Error(boom()))],
        1,
    );
    assert_eq!(block_on(faults.remove_scratch()), Ok(4));
    assert_eq!(raw.scratch(), 0);
}

/// A staged file the engine unlinked, with no commit (a directory sync) after it.
fn unlinked_with_no_sync(revert: bool) -> (MemStore, VolatileHandle, Vec<u8>) {
    let raw = MemStore::new();
    let volatile = Volatile::new(raw.clone()).unsynced_deletes();
    let handle = volatile.handle();
    if revert {
        handle.revert_unsynced_entries();
    }
    let bytes = ltx(1, 1, 1, 1, None);
    block_on(async {
        let mut up = volatile
            .begin_upload(
                &fkey(0, 1, 1),
                Timestamp::from_unix_millis(5),
                lsr_core::WriteMode::Replace,
            )
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
        volatile.delete(&[fkey(0, 1, 1)]).await.unwrap();
    });
    assert_eq!(handle.unsynced_unlinks(), vec![fkey(0, 1, 1)]);
    (raw, handle, bytes)
}

/// Under the block law an unlink the directory never synced is undone or kept, on a coin per
/// entry: undone, the file is back with its bytes and created-at time.
#[test]
fn an_unsynced_unlink_comes_back_or_stays_done_under_the_block_law() {
    let (mut back, mut gone) = (0, 0);
    for seed in 0..32 {
        let (raw, handle, bytes) = unlinked_with_no_sync(true);
        let lost = block_on(handle.power_loss(&raw, &SeededEntropy::new(seed))).unwrap();
        assert!(
            handle.unsynced_unlinks().is_empty(),
            "the loss settles every entry"
        );
        if lost == vec![(fkey(0, 1, 1), Lost::Restored)] {
            back += 1;
            let len = ReadLen::new(1 << 16).unwrap();
            assert_eq!(block_on(raw.read(&fkey(0, 1, 1), 0, len)).unwrap(), bytes);
            let info = block_on(raw.list(Level::new(0).unwrap(), None, PageLimit::MAX))
                .unwrap()
                .files[0];
            assert_eq!(
                block_on(raw.created_at(&info)).unwrap().at(),
                Timestamp::from_unix_millis(5)
            );
        } else {
            assert!(lost.is_empty(), "{lost:?}");
            gone += 1;
            assert_eq!(listed(&raw), 0);
        }
    }
    assert!(back > 0 && gone > 0, "{back} back, {gone} gone");
}

/// Without the block law, as under the all-or-nothing law, an unlink stays done.
#[test]
fn an_unsynced_unlink_stays_done_without_the_block_law() {
    for seed in 0..8 {
        let (raw, handle, _) = unlinked_with_no_sync(false);
        let lost = block_on(handle.power_loss(&raw, &SeededEntropy::new(seed))).unwrap();
        assert!(lost.is_empty());
        assert_eq!(listed(&raw), 0);
    }
}

/// A later commit syncs the directory: the unlink before it is durable.
#[test]
fn a_commit_after_an_unlink_makes_it_durable() {
    for seed in 0..8 {
        let raw = MemStore::new();
        let volatile = Volatile::new(raw.clone()).unsynced_deletes();
        let handle = volatile.handle();
        handle.revert_unsynced_entries();
        block_on(upload(&volatile, 1)).unwrap();
        block_on(volatile.delete(&[fkey(0, 1, 1)])).unwrap();
        block_on(upload(&volatile, 2)).unwrap();
        assert!(handle.unsynced_unlinks().is_empty());
        let lost = block_on(handle.power_loss(&raw, &SeededEntropy::new(seed))).unwrap();
        assert!(lost.is_empty());
        assert_eq!(listed(&raw), 1, "only the second file");
    }
}

/// The directory store syncs each directory it deleted from, so a delete it returned from is
/// durable: no power loss brings the file back.
#[test]
fn a_delete_syncs_the_directory_as_the_directory_store_does() {
    for seed in 0..16 {
        let raw = MemStore::new();
        let volatile = Volatile::new(raw.clone());
        let handle = volatile.handle();
        handle.revert_unsynced_entries();
        block_on(upload(&volatile, 1)).unwrap();
        block_on(volatile.delete(&[fkey(0, 1, 1)])).unwrap();
        assert!(handle.unsynced_unlinks().is_empty());
        let lost = block_on(handle.power_loss(&raw, &SeededEntropy::new(seed))).unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        assert_eq!(listed(&raw), 0);
    }
}

async fn put_bytes<S: ObjectStore>(
    store: &S,
    key: FileKey,
    bytes: &[u8],
) -> Result<(), StoreError> {
    let mut up = store
        .begin_upload(&key, Timestamp::from_unix_millis(5), WriteMode::New)
        .await?;
    up.write(bytes).await?;
    up.commit().await.map(drop)
}

/// The canary of `Violation::KeySentWithOtherPages`: a put whose answer failed after the store
/// took it, then a put of the key with other pages, is noted; the same pages again is not, and
/// neither is a put after one the store answered.
#[test]
fn a_key_sent_again_with_other_pages_after_a_failed_answer_is_noted() {
    let failing = || {
        Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        )
    };
    let key = fkey(0, 1, 1);
    let recorder = Recorder::new(failing());
    let log = recorder.log();
    assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
    drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))));
    assert!(log.sent_other_pages().is_empty(), "the same pages again");
    drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
    assert_eq!(log.sent_other_pages(), vec![key]);
    let answered = Recorder::new(MemStore::new());
    let log = answered.log();
    block_on(put_bytes(&answered, key, &ltx(1, 1, 1, 1, None))).unwrap();
    drop(block_on(put_bytes(&answered, key, &ltx(1, 1, 1, 2, None))));
    assert!(
        log.sent_other_pages().is_empty(),
        "the first put was answered"
    );
}

/// A later process's resend of a doubted level-0 id with other pages is the accepted limit of
/// docs/decisions/D600.md only when a boot between lost the staged copy; with staging intact
/// it is not, and a process that itself sends the id with two contents never is.
#[test]
fn a_later_resend_is_excused_only_past_lost_staging_and_once_per_process() {
    let key = fkey(0, 1, 1);
    let run = |lost: bool, contents: &[u8]| {
        let recorder = Recorder::new(Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        ));
        let log = recorder.log();
        assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
        log.process_began();
        if lost {
            log.staging_lost();
        }
        for page in contents {
            drop(block_on(put_bytes(
                &recorder,
                key,
                &ltx(1, 1, 1, *page, None),
            )));
        }
        log.resent_later()
    };
    assert_eq!(run(true, &[2]), vec![key]);
    assert!(run(false, &[2]).is_empty(), "staging intact");
    assert!(run(true, &[1, 2]).is_empty(), "one process, two contents");
}

/// The same process that sent a doubted level-0 id sends it again with other pages: its own change
/// while staging held, and the accepted limit of docs/decisions/D600.md once staging lost files in
/// between (a wipe under a running engine numbers from what is left).
#[test]
fn a_same_process_resend_is_excused_only_past_a_staging_loss_between_the_sends() {
    let key = fkey(0, 1, 1);
    let run = |lost: bool| {
        let recorder = Recorder::new(Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        ));
        let log = recorder.log();
        assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
        if lost {
            log.staging_lost();
        }
        drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
        log.resent_later()
    };
    assert_eq!(run(true), vec![key]);
    assert!(run(false).is_empty(), "staging held between the sends");
}

/// A send counts from when its upload began. Staging lost between that and the answer is lost
/// between the two sends; staging lost before the first began, or after the second did, is not.
#[test]
fn a_staging_loss_is_placed_by_when_each_upload_began() {
    #[derive(Clone, Copy, PartialEq)]
    enum Lost {
        BeforeTheFirst,
        WhileTheFirstIsOpen,
        WhileTheSecondIsOpen,
    }
    let key = fkey(0, 1, 1);
    let run = |lost: Lost| {
        let recorder = Recorder::new(Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        ));
        let log = recorder.log();
        let send = |page: u8, loses: bool| {
            let at = Timestamp::from_unix_millis(5);
            let mut up = block_on(recorder.begin_upload(&key, at, WriteMode::New)).unwrap();
            block_on(up.write(&ltx(1, 1, 1, page, None))).unwrap();
            if loses {
                log.staging_lost();
            }
            block_on(up.commit()).map(drop)
        };
        if lost == Lost::BeforeTheFirst {
            log.staging_lost();
        }
        assert!(send(1, lost == Lost::WhileTheFirstIsOpen).is_err());
        drop(send(2, lost == Lost::WhileTheSecondIsOpen));
        log.resent_later()
    };
    assert_eq!(run(Lost::WhileTheFirstIsOpen), vec![key]);
    assert!(run(Lost::BeforeTheFirst).is_empty());
    assert!(run(Lost::WhileTheSecondIsOpen).is_empty());
}

/// The same pages sent again after a staging loss show that the loss did not take them: other
/// pages after that, with no further loss, are the engine's own change.
#[test]
fn a_loss_before_the_same_pages_went_again_excuses_no_other_pages() {
    let key = fkey(0, 1, 1);
    let run = |lost_again: bool| {
        let recorder = Recorder::new(Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        ));
        let log = recorder.log();
        assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
        log.staging_lost();
        drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))));
        if lost_again {
            log.staging_lost();
        }
        drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
        log.resent_later()
    };
    assert!(run(false).is_empty());
    assert_eq!(run(true), vec![key]);
}

/// A key above level 0 sent again with other pages after a failed answer is noted with the
/// inputs the bucket held at each send, so the judge can tell a merge of other inputs from the
/// engine's own other pages; unchanged inputs are noted as unchanged, a send is noted with the
/// merge of its inputs to compare its pages with (the canaries of the excuse,
/// docs/decisions/D445.md), and nothing is noted without an inputs probe.
#[test]
fn a_merge_sent_again_is_noted_with_the_inputs_at_each_send() {
    let failing = || {
        Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
            1,
        )
    };
    let key = fkey(1, 1, 1);
    let held = Arc::new(Mutex::new(BTreeMap::from([(
        fkey(0, 1, 1),
        ltx(1, 1, 1, 1, None),
    )])));
    let probe = Arc::clone(&held);
    let recorder = Recorder::new(failing())
        .with_inputs(Arc::new(move |_: &FileKey| probe.lock().unwrap().clone()));
    let log = recorder.log();
    assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
    drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
    let noted = log.sent_again();
    assert_eq!(noted.len(), 1);
    let unchanged = noted.first().unwrap();
    assert_eq!(unchanged.key, key);
    assert_eq!(unchanged.first.inputs, unchanged.again.inputs);
    // Other pages than the merge of the inputs as they stand.
    assert!(unchanged.again.merged.is_some());
    assert_ne!(unchanged.again.merged, Some(unchanged.pages));
    held.lock()
        .unwrap()
        .insert(fkey(0, 1, 1), ltx(1, 1, 1, 3, None));
    drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 3, None))));
    let changed = log.sent_again();
    let last = changed.last().unwrap();
    assert_ne!(last.first.inputs, last.again.inputs);
    // The merge of the changed input is the pages sent.
    assert_eq!(last.again.merged, Some(last.pages));
    let bare = Recorder::new(failing());
    let log = bare.log();
    assert!(block_on(put_bytes(&bare, key, &ltx(1, 1, 1, 1, None))).is_err());
    drop(block_on(put_bytes(&bare, key, &ltx(1, 1, 1, 2, None))));
    assert_eq!(log.sent_other_pages(), vec![key]);
    assert_eq!(
        log.sent_again().first().map(|s| s.first.inputs.len()),
        Some(0)
    );
}

/// The engine merges a chain of inputs (`lsr_core::CompactionInputs`): where another writer's
/// files overlap its own, each chain covering the key's range is a merge the excuse accepts, and
/// pages from none of them are not (docs/decisions/D448.md).
#[test]
fn a_merge_of_any_chain_of_overlapping_inputs_is_a_merge() {
    let inputs = BTreeMap::from([
        (fkey(0, 1, 1), ltx(1, 1, 1, 1, None)),
        (fkey(0, 1, 2), ltx(1, 2, 1, 2, None)),
        (fkey(0, 2, 2), ltx(2, 2, 1, 3, None)),
    ]);
    let at = InputsAt::of(0, &fkey(1, 1, 2), &inputs);
    assert_eq!(at.chains.len(), 2);
    let pages =
        |key: FileKey| merge_digest(&BTreeMap::from([(key, inputs[&key].clone())])).unwrap();
    // The wide file alone, and the two narrow ones (the later wins), are each a merge.
    assert!(at.merges_to(pages(fkey(0, 1, 2))));
    assert!(at.merges_to(pages(fkey(0, 2, 2))));
    // The narrow file that every chain covers over is no merge of them.
    assert!(!at.merges_to(pages(fkey(0, 1, 1))));
}

/// A merge reads its inputs after it begins, over as many ticks as it slices: the send in doubt
/// is noted with the inputs as they stood when it began, so an input another hand replaced
/// before its commit shows as changed (docs/decisions/D448.md).
#[test]
fn a_send_in_doubt_is_noted_with_the_inputs_as_it_began() {
    let key = fkey(1, 1, 1);
    let held = Arc::new(Mutex::new(BTreeMap::from([(
        fkey(0, 1, 1),
        ltx(1, 1, 1, 1, None),
    )])));
    let probe = Arc::clone(&held);
    let recorder = Recorder::new(Faults::new(
        MemStore::new(),
        vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))],
        1,
    ))
    .with_inputs(Arc::new(move |_: &FileKey| probe.lock().unwrap().clone()));
    let log = recorder.log();
    let mut up =
        block_on(recorder.begin_upload(&key, Timestamp::from_unix_millis(5), WriteMode::New))
            .unwrap();
    held.lock()
        .unwrap()
        .insert(fkey(0, 1, 1), ltx(1, 1, 1, 2, None));
    block_on(up.write(&ltx(1, 1, 1, 1, None))).unwrap();
    block_on(up.commit()).unwrap_err();
    drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
    let noted = log.sent_again();
    let last = noted.last().unwrap();
    assert_ne!(last.first.inputs, last.again.inputs);
    assert!(last.first.merges_to(last.first_pages));
    assert!(last.again.merges_to(last.pages));
}

/// A put that cannot land is no content of its key (`may_land`): a refusal the store makes before
/// publishing never may, whatever the bucket says; any other failure may while the bucket holds
/// the bytes or the request, and always when there is no bucket to ask.
#[test]
fn only_a_put_that_can_still_land_holds_its_key() {
    let refusals = [
        StoreError::AlreadyExists { key: fkey(0, 1, 1) },
        StoreError::CreateOnlyUnsupported {
            op: StoreOp::Upload,
            key: fkey(0, 1, 1),
        },
    ];
    let words = [
        None,
        Some(Beneath::Holds),
        Some(Beneath::HeldLate),
        Some(Beneath::Neither),
    ];
    for refusal in &refusals {
        for word in words {
            assert!(!may_land(refusal, word), "{refusal:?} {word:?}");
        }
    }
    assert!(may_land(&boom(), None));
    assert!(may_land(&boom(), Some(Beneath::Holds)));
    assert!(may_land(&boom(), Some(Beneath::HeldLate)));
    assert!(!may_land(&boom(), Some(Beneath::Neither)));
}

/// The bucket's word through the recorder: a failed put the bucket neither holds nor keeps to
/// land late leaves its key free, so other pages after it are not noted; one whose request the
/// bucket's fault layer kept during the commit holds the key, and other pages after it are.
#[test]
fn a_failed_put_holds_its_key_only_while_the_bucket_may_still_take_it() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let key = fkey(0, 1, 1);
    for kept in [false, true] {
        let failing = Faults::new(
            MemStore::new(),
            vec![(StoreOp::Upload, 2, FaultShape::Error(boom()))],
            1,
        );
        // The third upload call is the commit: it fails and publishes nothing.
        // Asked once before the commit and once after: a count that grows in between is a
        // request kept during it.
        let asked = AtomicUsize::new(0);
        let late: Late = Arc::new(move || {
            if kept {
                asked.fetch_add(1, Ordering::SeqCst)
            } else {
                0
            }
        });
        let recorder = Recorder::new(failing).landed_through(Arc::new(|_: &FileKey| None), late);
        let log = recorder.log();
        assert!(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).is_err());
        drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
        let noted = !log.sent_other_pages().is_empty();
        assert_eq!(noted, kept, "kept to land late: {kept}");
    }
}

/// A recorder over a store whose first commit fails, its bucket holding nothing at any key and
/// `held` requests to land late after that commit (none before it).
fn failing_once(held: &Arc<std::sync::atomic::AtomicUsize>) -> Recorder<Faults<MemStore>> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = AtomicUsize::new(0);
    let held = Arc::clone(held);
    let late: Late = Arc::new(move || {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            0
        } else {
            held.load(Ordering::SeqCst)
        }
    });
    Recorder::new(Faults::new(
        MemStore::new(),
        vec![(StoreOp::Upload, 2, FaultShape::Error(boom()))],
        1,
    ))
    .landed_through(Arc::new(|_: &FileKey| None), late)
}

/// A key deleted while the bucket holds a put of it to land late keeps the bytes it held: the
/// put may land over the key with older content, and a restore through it is judged with them.
/// Once the put lands, a delete drops them (docs/decisions/D463.md).
#[test]
fn a_key_with_a_put_in_doubt_keeps_its_bytes_through_a_delete() {
    let recorder = failing_once(&Arc::new(std::sync::atomic::AtomicUsize::new(1)));
    let log = recorder.log();
    let key = fkey(0, 3, 3);
    let older = ltx(3, 3, 1, 1, Some(origin(1, 1)));
    let newer = ltx(3, 3, 1, 2, Some(origin(2, 2)));
    let newer_digest = content_digest(&newer);
    assert!(block_on(put_bytes(&recorder, key, &older)).is_err());
    block_on(put_bytes(&recorder, key, &newer)).unwrap();
    log.forget(&[key]);
    assert!(log.body(&key, newer_digest).is_some(), "a put is in doubt");
    log.landed_late(vec![(key, Some((older.clone(), None, WriteMode::Replace)))]);
    assert!(log.body(&key, newer_digest).is_some());
    log.forget(&[key]);
    assert!(log.body(&key, newer_digest).is_none());
    assert!(log.body(&key, content_digest(&older)).is_none());
}

/// A failed put that can no longer land keeps nothing past a delete: one the bucket neither took
/// nor holds to land late, and one it held whose landing changed nothing, once it holds none.
#[test]
fn a_put_that_can_no_longer_land_keeps_no_bytes_past_a_delete() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let key = fkey(0, 3, 3);
    let newer = ltx(3, 3, 1, 2, Some(origin(2, 2)));
    for held in [0, 1] {
        let late = Arc::new(AtomicUsize::new(held));
        let recorder = failing_once(&late);
        let log = recorder.log();
        assert!(
            block_on(put_bytes(
                &recorder,
                key,
                &ltx(3, 3, 1, 1, Some(origin(1, 1)))
            ))
            .is_err()
        );
        block_on(put_bytes(&recorder, key, &newer)).unwrap();
        late.store(0, Ordering::SeqCst);
        log.landed_late(Vec::new());
        log.forget(&[key]);
        assert!(
            log.body(&key, content_digest(&newer)).is_none(),
            "held {held}"
        );
    }
}

/// Only a read of every byte from offset 0 counts as reading an object whole (the read budget's
/// sign of a merge, `docs/decisions/D458.md`): a header, a tail, an end probe and a whole read
/// that skipped its start do not, a read in chunks that reaches the end does, across takes too.
#[test]
fn only_every_byte_from_the_start_is_a_whole_read() {
    let recorder = Recorder::new(MemStore::new());
    let log = recorder.log();
    let bytes = ltx(1, 1, 1, 1, None);
    let size = u64::try_from(bytes.len()).unwrap();
    let (whole, ranged, chunked) = (fkey(0, 1, 1), fkey(0, 2, 2), fkey(0, 3, 3));
    for key in [whole, ranged, chunked] {
        block_on(put_bytes(&recorder, key, &bytes)).unwrap();
    }
    let len = |n: u64| ReadLen::new(u32::try_from(n).unwrap()).unwrap();
    let read = |key: FileKey, offset: u64, n: u64| {
        block_on(recorder.read(&key, offset, len(n))).unwrap();
    };
    // A read-back's header and tail, an end probe, and a read to the end that skipped bytes
    // 100 to 199.
    read(ranged, 0, 100);
    read(ranged, size - 25, 25);
    read(ranged, size - 1, 2);
    read(ranged, 200, size);
    // One read past the end, and one in chunks after a header read.
    read(whole, 0, size + 1_000);
    read(chunked, 0, 100);
    read(chunked, 0, 64);
    read(chunked, 64, size);
    let reads = log.take_whole_reads();
    assert_eq!(
        reads.whole.into_iter().collect::<Vec<_>>(),
        vec![whole, chunked]
    );
    assert_eq!(
        reads.opened.into_iter().collect::<Vec<_>>(),
        vec![whole, ranged, chunked]
    );
    assert_eq!(log.take_whole_reads(), Reads::default());
    // A run split across two takes, as a merge sliced across ticks reads, is one whole read.
    read(chunked, 0, 64);
    assert!(log.take_whole_reads().whole.is_empty());
    read(chunked, 64, size);
    assert_eq!(
        log.take_whole_reads().whole.into_iter().collect::<Vec<_>>(),
        vec![chunked]
    );
}

/// The same bytes sent twice while the bucket holds the first to land late have a begun time
/// each: the request that lands takes the earliest, from which a bucket may date it, and the
/// other, landing after it, keeps its own rather than the time it lands.
#[test]
fn held_requests_of_the_same_bytes_land_with_their_own_begun_times() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let clock = Arc::new(FakeClock::new(Timestamp::from_unix_millis(1_000)));
    // Read before and after each commit: one more held after each failed one.
    let calls = AtomicUsize::new(0);
    let late: Late = Arc::new(move || calls.fetch_add(1, Ordering::SeqCst).div_ceil(2));
    let recorder = Recorder::new(Faults::new(
        MemStore::new(),
        vec![
            (StoreOp::Upload, 2, FaultShape::Error(boom())),
            (StoreOp::Upload, 5, FaultShape::Error(boom())),
        ],
        1,
    ))
    .with_clock(Arc::clone(&clock), HighWater::default())
    .landed_through(Arc::new(|_: &FileKey| None), late);
    let log = recorder.log();
    let key = fkey(0, 3, 3);
    let bytes = ltx(3, 3, 1, 1, Some(origin(1, 1)));
    for _ in 0..2 {
        assert!(block_on(put_bytes(&recorder, key, &bytes)).is_err());
        clock.advance(std::time::Duration::from_secs(2));
    }
    for _ in 0..2 {
        log.landed_late(vec![(key, Some((bytes.clone(), None, WriteMode::New)))]);
    }
    let begun: Vec<i64> = log
        .events()
        .iter()
        .filter_map(|event| match event {
            RecorderEvent::Put { begun, .. } => Some(begun.unix_millis()),
            RecorderEvent::Delete { .. } => None,
        })
        .collect();
    assert_eq!(begun, vec![1_000, 3_000]);
}

/// A rollback ends what a key held, and settles a put of it that was in doubt, unless the bucket
/// still holds that put to land later: other pages sent under the key then race it
/// (docs/decisions/D724.md).
#[test]
fn a_rollback_settles_a_put_in_doubt_only_with_none_held_to_land() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum First {
        Answered,
        LandedUnanswered,
        HeldToLand,
        /// The bucket held the same bytes already, and holds the request that replaces them.
        HeldOverTheSame,
    }
    let key = fkey(0, 1, 1);
    let bytes = ltx(1, 1, 1, 1, None);
    let digest = content_digest(&bytes);
    let run = |first: First| {
        let faults = if first == First::Answered {
            vec![]
        } else {
            vec![(StoreOp::Upload, 0, FaultShape::ErrorAfterPublish(boom()))]
        };
        let asked = std::sync::atomic::AtomicUsize::new(0);
        // The count of held requests grows across the first put only when the bucket held it.
        let late = Arc::new(move || match first {
            First::HeldToLand | First::HeldOverTheSame => {
                asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            }
            First::Answered | First::LandedUnanswered => 0,
        });
        let landed = Arc::new(move |_: &FileKey| {
            matches!(first, First::LandedUnanswered | First::HeldOverTheSame).then_some(digest)
        });
        let store = Faults::new(MemStore::new(), faults, 1);
        let recorder = Recorder::new(store).landed_through(landed, late);
        let log = recorder.log();
        let put = block_on(put_bytes(&recorder, key, &bytes));
        assert_eq!(put.is_err(), first != First::Answered);
        log.rolled_back(&[key], true);
        let since = log.held_since(&key);
        drop(block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))));
        (since, log.sent_other_pages())
    };
    for first in [First::Answered, First::LandedUnanswered] {
        assert_eq!(run(first), (1, vec![]), "{first:?}");
    }
    // Nothing had landed when the rollback came, so no event came before it.
    assert_eq!(run(First::HeldToLand), (0, vec![key]));
    assert_eq!(run(First::HeldOverTheSame), (1, vec![key]));
}

/// The judge's copy of what the engine remembers putting: a file listed at another length is owed
/// a stop until the replica took a delete of the key or the engine committed another put of it,
/// whose answer it may never have got. One never committed says nothing, nor does an output
/// refused because its key is taken (docs/decisions/D723.md).
#[test]
fn another_length_is_owed_a_stop_only_until_the_key_is_put_again() {
    for (level, owed) in [(0, false), (1, true)] {
        let key = fkey(level, 1, 1);
        let recorder = Recorder::new(MemStore::new());
        let log = recorder.log();
        block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 1, None))).unwrap();
        let info = block_on(recorder.list(key.level(), None, lsr_core::PageLimit::ONE))
            .unwrap()
            .files[0];
        let mut known = crate::go_writer::EngineKnown::default();
        known.put(&info, log.len());
        assert!(!known.owes(&key, info.size, &log), "the length it put");
        assert!(known.owes(&key, info.size + 1, &log));
        // Another key's put says nothing of this one.
        block_on(put_bytes(&recorder, fkey(0, 2, 2), &ltx(2, 2, 1, 1, None))).unwrap();
        assert!(known.owes(&key, info.size + 1, &log));
        let at = Timestamp::from_unix_millis(5);
        let unsent = block_on(recorder.begin_upload(&key, at, WriteMode::New)).unwrap();
        block_on(unsent.abort()).unwrap();
        assert!(known.owes(&key, info.size + 1, &log));
        let refused = block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None)));
        assert!(matches!(refused, Err(StoreError::AlreadyExists { .. })));
        assert_eq!(known.owes(&key, info.size + 1, &log), owed, "level {level}");
        block_on(recorder.delete(&[key])).unwrap();
        known.put(&info, log.len());
        block_on(put_bytes(&recorder, key, &ltx(1, 1, 1, 2, None))).unwrap();
        assert!(!known.owes(&key, info.size + 1, &log), "level {level}");
    }
}

/// A bucket rollback that takes the file below a doubted key leaves a hole under it: the next
/// start drops the staged file and numbers again, the accepted limit of docs/decisions/D600.md as
/// widened by docs/decisions/D729.md. A rollback that took the key itself, or one before the put
/// was in doubt, leaves no such hole. Nor does one filled before the process ended, or one whose
/// doubted put a later rollback took. The process that sent the key first is never excused.
#[test]
fn a_rollback_below_a_doubted_key_lets_a_later_process_send_it_again() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Rollback {
        Below,
        OfTheKey,
        BeforeTheDoubt,
        None,
        /// The process puts the file below again before it ends.
        BelowPutAgain,
        /// The same after a restart, the rollback landing before that process booted.
        BeforeTheBoot,
        /// A second rollback takes the key too, and its next put is in doubt again.
        BelowThenTheKey,
    }
    let (below, key) = (fkey(0, 1, 1), fkey(0, 2, 2));
    let resent = |rollback: Rollback, restart: bool| {
        let lost = |nth| (StoreOp::Upload, nth, FaultShape::ErrorAfterPublish(boom()));
        let twice = rollback == Rollback::BelowThenTheKey;
        let faults = if twice {
            vec![lost(0), lost(1)]
        } else {
            vec![lost(0)]
        };
        let mut recorder = Recorder::new(Faults::new(MemStore::new(), faults, 1));
        if twice {
            // The bucket says the first put landed, so the rollback that takes it settles it.
            let held = content_digest(&ltx(2, 2, 1, 1, None));
            recorder = recorder.landed_through(Arc::new(move |_| Some(held)), Arc::new(|| 0));
        }
        let log = recorder.log();
        if rollback == Rollback::BeforeTheDoubt {
            log.rolled_back(&[below], true);
        }
        assert!(block_on(put_bytes(&recorder, key, &ltx(2, 2, 1, 1, None))).is_err());
        match rollback {
            Rollback::Below => log.rolled_back(&[below], true),
            Rollback::OfTheKey => log.rolled_back(&[key], true),
            Rollback::BelowPutAgain => {
                log.rolled_back(&[below], true);
                block_on(put_bytes(&recorder, below, &ltx(1, 1, 1, 1, None))).unwrap();
            }
            Rollback::BeforeTheBoot => {
                log.process_began();
                log.rolled_back(&[below], false);
                block_on(put_bytes(&recorder, below, &ltx(1, 1, 1, 1, None))).unwrap();
            }
            Rollback::BelowThenTheKey => {
                log.rolled_back(&[below], true);
                block_on(recorder.delete(&[key])).unwrap();
                log.rolled_back(&[key], true);
                assert!(block_on(put_bytes(&recorder, key, &ltx(2, 2, 1, 1, None))).is_err());
            }
            Rollback::BeforeTheDoubt | Rollback::None => {}
        }
        if restart {
            log.process_began();
        }
        drop(block_on(put_bytes(&recorder, key, &ltx(2, 2, 1, 2, None))));
        assert_eq!(log.sent_other_pages(), [key]);
        log.resent_later()
    };
    assert_eq!(resent(Rollback::Below, true), [key]);
    assert_eq!(resent(Rollback::Below, false), [], "one process");
    assert_eq!(resent(Rollback::BeforeTheBoot, false), [key]);
    for rollback in [
        Rollback::OfTheKey,
        Rollback::BeforeTheDoubt,
        Rollback::None,
        Rollback::BelowPutAgain,
        Rollback::BelowThenTheKey,
    ] {
        assert_eq!(resent(rollback, true), [], "{rollback:?}");
    }
}
