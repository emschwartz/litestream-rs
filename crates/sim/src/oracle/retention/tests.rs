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
    deletes(events, WINDOWS, exempt)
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
        deletes(events, WINDOWS, &[]),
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
    deletes(events.clone(), WINDOWS, &[]).unwrap();
    events.push(delete(&[fkey(1, 21, 25)], 60));
    deletes(events, WINDOWS, &[]).unwrap_err();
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
            created_at: time, ..
        } = &mut event
        {
            *time = Timestamp::from_unix_millis(created_at);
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
        deletes(vec![snapshot(created_at), delete], WINDOWS, &[])
    };
    let boundary = high - window;
    assert_eq!(
        judged(boundary + 900),
        Ok(DeletesJudged {
            aged: 1,
            compacted: 0
        })
    );
    assert!(matches!(
        judged(boundary + 1_000),
        Err(Violation::RetentionTooEager { .. })
    ));
}

/// A listing gives a file the second it was created in, and the engine ages it by that time:
/// a snapshot put 600 ms into a second is aged from the second's start. The files below it go
/// when the window counts from there, and the judge agrees (a fresh simulator seed failed on it
/// by 270 ms, `docs/decisions/D614.md`).
#[test]
fn a_snapshot_is_aged_from_the_second_a_listing_gives_it() {
    let millis = |ms: i64| Timestamp::from_unix_millis(ms);
    let put_at = |level, min, max, ms| RecorderEvent::Put {
        key: fkey(level, min, max),
        mode: WriteMode::New,
        header: None,
        origin: None,
        created_at: millis(ms),
        size: 0,
        digest: 0,
        begun: millis(ms),
        at: millis(ms),
        high: millis(ms),
    };
    let windows = Windows {
        snapshots: Duration::from_millis(60_400),
        level_zero: None,
    };
    let delete_at_160_9 = |keys: &[FileKey]| RecorderEvent::Delete {
        keys: keys.to_vec(),
        at: millis(160_900),
        high: millis(160_900),
    };
    let mut events = vec![
        put_at(9, 1, 10, 0),
        put_at(1, 11, 15, 1_000),
        put_at(9, 1, 20, 100_600),
        put_at(1, 21, 25, 100_700),
        put_at(9, 1, 30, 200_000),
    ];
    // At 160.9 s the window reaches back to 100.5 s. The snapshot ending at 20 was put at
    // 100.6 s but counts from 100.0 s, so it is outside the window, the one ending at 30 is the
    // oldest kept, and the files up to 20 are free; 21 to 25 are not.
    let mut freed = events.clone();
    freed.push(delete_at_160_9(&[fkey(1, 11, 15)]));
    deletes(freed, windows, &[]).unwrap();
    events.push(delete_at_160_9(&[fkey(1, 21, 25)]));
    assert!(matches!(
        deletes(events, windows, &[]),
        Err(Violation::RetentionCutsRestores { .. })
    ));
}
