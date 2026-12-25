use lsr_core::WriteMode;

use super::*;
use crate::testkit::{fkey, txid};

const HOUR: i64 = 3_600_000;
const WINDOWS: Windows = Windows {
    snapshots: Duration::from_secs(24 * 3_600),
    level_zero: None,
};

fn at(hours: i64) -> Timestamp {
    Timestamp::from_unix_millis(hours.saturating_mul(HOUR))
}

fn put(level: u8, min: u64, max: u64, hours: i64) -> RecorderEvent {
    RecorderEvent::Put {
        key: fkey(level, min, max),
        mode: WriteMode::New,
        header: None,
        origin: None,
        created_at: at(hours),
        size: 0,
        digest: 0,
        begun: at(hours),
        at: at(hours),
        high: at(hours),
    }
}

fn delete(keys: &[FileKey], hours: i64) -> RecorderEvent {
    RecorderEvent::Delete {
        keys: keys.to_vec(),
        at: at(hours),
        high: at(hours),
    }
}

/// Snapshots a day apart ending at 10, 20 and 30, with level-1 files between them that level 2
/// has merged whole.
fn three_days() -> Vec<RecorderEvent> {
    vec![
        put(9, 1, 10, 0),
        put(1, 11, 15, 10),
        put(1, 16, 20, 20),
        put(9, 1, 20, 24),
        put(1, 21, 25, 34),
        put(1, 26, 30, 44),
        put(9, 1, 30, 48),
        put(2, 11, 30, 48),
    ]
}

fn after(deleted: RecorderEvent, exempt: &[FileKey]) -> Result<DeletesJudged, Violation> {
    let mut events = three_days();
    events.push(deleted);
    deletes(events, WINDOWS, exempt, &[], &[])
}

/// The checker can fail. At hour 60 the oldest kept snapshot ends at 30 and the one before it at
/// 20, so a file past 20 may be under a restore. That level 2 has merged it changes nothing: 25
/// is a restore point only this file ends at.
#[test]
fn a_merged_file_past_the_last_unkept_snapshot_may_not_go() {
    for key in [fkey(1, 21, 25), fkey(1, 26, 30), fkey(2, 11, 30)] {
        assert_eq!(
            after(delete(&[key], 60), &[]),
            Err(Violation::RetentionCutsRestores {
                key,
                unpromised: Some(20),
            })
        );
    }
}

#[test]
fn a_file_that_ends_by_the_last_unkept_snapshot_may_go() {
    let gone = delete(&[fkey(1, 11, 15), fkey(1, 16, 20)], 60);
    let judged = after(gone, &[]).unwrap();
    assert_eq!((judged.compacted, judged.aged), (2, 0));
}

/// With every snapshot older than the window the newest is kept all the same, and the files
/// since the one before it with it.
#[test]
fn when_every_snapshot_is_old_the_newest_is_still_kept() {
    after(delete(&[fkey(1, 16, 20)], 600), &[]).unwrap();
    after(delete(&[fkey(1, 21, 25)], 600), &[]).unwrap_err();
}

/// The first snapshot is kept and nothing precedes it, so no file may go.
#[test]
fn inside_the_window_of_the_first_snapshot_no_file_may_go() {
    let mut events = vec![put(9, 1, 10, 0), put(1, 2, 5, 0)];
    events.push(delete(&[fkey(1, 2, 5)], 20));
    assert_eq!(
        deletes(events, WINDOWS, &[], &[], &[]),
        Err(Violation::RetentionCutsRestores {
            key: fkey(1, 2, 5),
            unpromised: None,
        })
    );
}

/// Deleting the unkept snapshot itself does not free the files past its end, in the same
/// request or a later one: a restore that began on it still reads them.
#[test]
fn a_deleted_snapshot_frees_only_what_lies_below_its_end() {
    let gone = [fkey(9, 1, 10), fkey(9, 1, 20)];
    let mut events = three_days();
    events.push(delete(&gone, 60));
    events.push(delete(&[fkey(1, 16, 20)], 60));
    deletes(events.clone(), WINDOWS, &[], &[], &[]).unwrap();
    events.push(delete(&[fkey(1, 21, 25)], 60));
    deletes(events, WINDOWS, &[], &[], &[]).unwrap_err();
    let together = [gone[0], gone[1], fkey(1, 21, 25)];
    after(delete(&together, 60), &[]).unwrap_err();
}

/// An exempt key is that key's alone: the next one in the same request is judged.
#[test]
fn an_exempt_key_excuses_no_other() {
    let (bad, early) = (fkey(1, 21, 25), fkey(1, 26, 30));
    after(delete(&[bad], 60), &[bad]).unwrap();
    after(delete(&[bad, early], 60), &[bad]).unwrap_err();
    assert_eq!(early.range().max(), txid(30));
}

/// A bucket lists whole seconds, so a file the engine aged by its listed time may be a
/// second younger by its created-at time than the window says: a snapshot created 900 ms
/// inside the window, in the second the window begins, may go; one in the next second may not.
#[test]
fn a_file_created_in_the_second_the_window_ends_may_go() {
    let snapshot = |created_at: i64| {
        let mut event = put(9, 1, 5, 0);
        if let RecorderEvent::Put {
            created_at: time,
            begun,
            at,
            ..
        } = &mut event
        {
            *time = Timestamp::from_unix_millis(created_at);
            *begun = *time;
            *at = *time;
        }
        event
    };
    let window = 24 * HOUR;
    let high = 10 * window;
    let judged = |created_at: i64| {
        let delete = RecorderEvent::Delete {
            keys: vec![fkey(9, 1, 5)],
            at: Timestamp::from_unix_millis(high),
            high: Timestamp::from_unix_millis(high),
        };
        deletes(vec![snapshot(created_at), delete], WINDOWS, &[], &[], &[])
    };
    let boundary = high - window;
    assert_eq!(
        judged(boundary + 900),
        Ok(DeletesJudged {
            aged: 1,
            ..DeletesJudged::default()
        })
    );
    assert!(matches!(
        judged(boundary + 1_000),
        Err(Violation::RetentionTooEager { .. })
    ));
}

/// A file at `level` stamped at `created` ms whose upload began, and landed, at `begun` ms.
fn stamped(level: u8, created: i64, begun: i64) -> RecorderEvent {
    landed(level, created, begun, begun)
}

/// A file at `level` stamped at `created` ms whose upload began at `begun` ms and landed at
/// `landed` ms.
fn landed(level: u8, created: i64, begun: i64, landed: i64) -> RecorderEvent {
    let millis = Timestamp::from_unix_millis;
    RecorderEvent::Put {
        key: fkey(level, 1, 5),
        mode: WriteMode::New,
        header: None,
        origin: None,
        created_at: millis(created),
        size: 0,
        digest: 0,
        begun: millis(begun),
        at: millis(landed),
        high: millis(created),
    }
}

/// Judges deleting the file [`stamped`] puts, at `high` ms.
fn judged_at(put: RecorderEvent, high: i64, windows: Windows) -> Result<DeletesJudged, Violation> {
    let keys = match &put {
        RecorderEvent::Put { key, .. } => vec![*key],
        RecorderEvent::Delete { keys, .. } => keys.clone(),
    };
    let delete = RecorderEvent::Delete {
        keys,
        at: Timestamp::from_unix_millis(high),
        high: Timestamp::from_unix_millis(high),
    };
    deletes(vec![put, delete], windows, &[], &[], &[])
}

/// An engine whose clock stepped back stamps its files with the newest time it read, ahead of
/// the clock the bucket dates the upload by, and ages them by the bucket's date. A level-0 file
/// stamped at 36.7 s but uploaded at 27.1 s, deleted at 46.8 s under a 15.2 s window, aged as
/// the bucket dates it (a fresh simulator seed failed on it). One uploaded at 32.0 s may not go.
#[test]
fn a_file_stamped_ahead_of_a_stepped_back_clock_is_aged_by_its_upload() {
    let windows = Windows {
        snapshots: Duration::from_secs(3_600),
        level_zero: Some(Duration::from_millis(15_168)),
    };
    judged_at(stamped(0, 36_700, 27_121), 46_822, windows).unwrap();
    assert!(matches!(
        judged_at(stamped(0, 36_700, 32_000), 46_822, windows),
        Err(Violation::RetentionTooEager { .. })
    ));
}

/// S3 dates an object sent in one request when it lands, and a clock set back during the upload
/// puts that before both the stamp and the start. A level-0 file stamped at 88.652 s, begun at
/// 88.702 s and landed at 38.261 s is 22.9 s old when the clock is at 61.218 s and goes under a
/// 21.003 s window, though the engine was once told 88.727 s. One that landed at 68.000 s, inside
/// the window of that latest time, may not go, and neither may one that only landed late on a
/// clock that never went back: its upload's start still dates it.
#[test]
fn a_file_that_lands_on_a_clock_set_back_is_aged_by_its_landing() {
    let windows = Windows {
        snapshots: Duration::from_secs(3_600),
        level_zero: Some(Duration::from_millis(21_003)),
    };
    let told = 88_727;
    judged_at(landed(0, 88_652, 88_702, 38_261), told, windows).unwrap();
    assert!(matches!(
        judged_at(landed(0, 88_652, 88_702, 68_000), told, windows),
        Err(Violation::RetentionTooEager { .. })
    ));
    assert!(matches!(
        judged_at(landed(0, 68_000, 68_000, 88_000), told, windows),
        Err(Violation::RetentionTooEager { .. })
    ));
}

/// Another writer that puts over a level-0 file on a clock set back dates the object by its own
/// put, and the engine ages what the bucket lists. A file landed at 396.253 s and put over at
/// 349 s goes under a 22.39 s window when the engine was last told 410.061 s. Put over inside
/// the window it may not go, nor when only another key was put over, nor when the engine's own
/// file landed after the other writer's.
#[test]
fn a_file_put_over_by_another_writer_is_aged_by_that_put() {
    let windows = Windows {
        snapshots: Duration::from_secs(3_600),
        level_zero: Some(Duration::from_millis(22_390)),
    };
    let own = landed(0, 395_998, 396_253, 396_253);
    let key = fkey(0, 1, 5);
    let told = Timestamp::from_unix_millis(410_061);
    let events = [
        own,
        RecorderEvent::Delete {
            keys: vec![key],
            at: told,
            high: told,
        },
    ];
    let judged = |place, key, at| {
        let over = PutOver {
            place,
            key,
            at: Timestamp::from_unix_millis(at),
        };
        deletes(events.clone(), windows, &[], &[over], &[])
    };
    assert_eq!(judged(1, key, 349_000).unwrap().aged, 1);
    for (place, key, at) in [
        (1, key, 396_000),
        (1, fkey(0, 77, 77), 349_000),
        (0, key, 349_000),
    ] {
        assert!(matches!(
            judged(place, key, at),
            Err(Violation::RetentionTooEager { .. })
        ));
    }
}

/// S3 dates a multipart object from the request that began it, which can come just before the
/// snapshot is stamped. A snapshot stamped at 476.020 s whose upload began at 475.992 s lists
/// at 475 s, so at 486.753 s a 10.8 s window no longer keeps it (a fresh simulator seed failed
/// on it). Begun at 476.000 s it lists at 476 s and stays.
#[test]
fn a_snapshot_is_aged_from_the_second_its_upload_began() {
    let windows = Windows {
        snapshots: Duration::from_millis(10_800),
        level_zero: None,
    };
    judged_at(stamped(9, 476_020, 475_992), 486_753, windows).unwrap();
    assert!(matches!(
        judged_at(stamped(9, 476_020, 476_000), 486_753, windows),
        Err(Violation::RetentionTooEager { .. })
    ));
}

/// The same second's grace holds for the snapshot that bounds what restores still read: a
/// snapshot created 900 ms inside the window, in the second the window begins, goes with a
/// level-1 file below its end in one delete, and the newer snapshot is then the oldest kept one.
/// The bound once read the raw created-at time and still counted the snapshot as kept, so the
/// level-1 file seemed to lie under a promised restore (fresh seeds 0x4497a5cdf77841a5 and
/// 0x4497a5cdf7784235).
#[test]
fn a_snapshot_deleted_in_the_second_the_window_ends_frees_the_files_below_it() {
    let put_at = |level: u8, min: u64, max: u64, millis: i64| {
        let mut event = put(level, min, max, 0);
        if let RecorderEvent::Put {
            created_at,
            begun,
            at,
            ..
        } = &mut event
        {
            *created_at = Timestamp::from_unix_millis(millis);
            *begun = *created_at;
            *at = *created_at;
        }
        event
    };
    let window = 24 * HOUR;
    let high = 10 * window;
    let boundary = high - window;
    let events = vec![
        put_at(9, 1, 5, boundary - 2 * HOUR),
        put_at(1, 6, 8, boundary - HOUR),
        put_at(9, 1, 10, boundary + 900),
        put_at(9, 1, 20, boundary + HOUR),
        RecorderEvent::Delete {
            keys: vec![fkey(9, 1, 10), fkey(1, 6, 8)],
            at: Timestamp::from_unix_millis(high),
            high: Timestamp::from_unix_millis(high),
        },
    ];
    let judged = deletes(events, WINDOWS, &[], &[], &[]).unwrap();
    assert_eq!((judged.aged, judged.compacted), (1, 1));
}
