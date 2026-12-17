use lsr_core::{Checkpointer, Event};
use lsr_ltx::Timestamp;

use super::*;
use crate::sqlite::SimSqlite;
use crate::testkit::ps;

fn stats(event: Option<Event>) -> TickStats {
    TickStats {
        event,
        remote: RecorderCounts::default(),
        staging: RecorderCounts::default(),
        passive: 0,
        checkpoints: 0,
    }
}

const LIMITS: Limits = Limits {
    staged_bytes: 100,
    slice_bytes: 1000,
    list_calls: LIST_CALLS_PER_TICK,
};

#[test]
fn the_counting_checkpointer_counts_by_mode_and_forwards() {
    let sqlite = SimSqlite::new(ps(), 4, 1);
    let tally = CheckpointTally::default();
    let mut ck = CountingCheckpointer::new(sqlite.checkpointer(), tally.clone());
    ck.checkpoint(CheckpointMode::Passive).unwrap();
    ck.checkpoint(CheckpointMode::Passive).unwrap();
    ck.checkpoint(CheckpointMode::Truncate).unwrap();
    assert_eq!(tally.count(CheckpointMode::Passive), 2);
    assert_eq!(tally.count(CheckpointMode::Truncate), 1);
    assert_eq!(tally.total(), 3);
}

#[test]
fn two_passive_checkpoints_in_a_tick_break_the_bound() {
    let mut s = stats(None);
    s.passive = 1;
    per_tick(&s, LIMITS).unwrap();
    s.passive = 2;
    let err = per_tick(&s, LIMITS).unwrap_err();
    assert!(matches!(
        err,
        Violation::ResourceBound {
            what: Bound::PassivePerTick,
            ..
        }
    ));
}

#[test]
fn staging_past_the_limit_breaks_the_bound() {
    let mut s = stats(None);
    s.staging.written_bytes = 101;
    let err = per_tick(&s, LIMITS).unwrap_err();
    assert!(matches!(
        err,
        Violation::ResourceBound {
            what: Bound::StagedBytesPerTick,
            ..
        }
    ));
}

#[test]
fn a_tick_may_list_but_only_so_often() {
    let mut s = stats(Some(Event::Synced { files: 1 }));
    s.remote.lists = 1;
    per_tick(&s, LIMITS).unwrap();
    s.remote.lists = LIST_CALLS_PER_TICK + 1;
    assert!(per_tick(&s, LIMITS).is_err());
}

#[test]
fn an_idle_tick_may_touch_no_remote_store() {
    let mut s = stats(Some(Event::Idle));
    per_tick(&s, LIMITS).unwrap();
    s.staging.lists = 1;
    per_tick(&s, LIMITS).unwrap();
    s.remote.reads = 1;
    assert!(per_tick(&s, LIMITS).is_err());
}

/// A tick that listed `lists` times and did nothing else.
fn pass(lists: u64) -> TickStats {
    let mut s = stats(None);
    s.remote.lists = lists;
    s
}

/// The bound a window breaks over five minutes of Go's schedule, if any.
fn broken(window: &IdleWindow) -> Option<Bound> {
    let schedule = Schedule::of(
        &lsr_core::Maintenance::go_default(),
        Duration::from_secs(60),
    );
    match window.check(Duration::from_secs(300), &schedule) {
        Ok(()) => None,
        Err(Violation::ResourceBound { what, .. }) => Some(what),
        Err(other) => panic!("{other}"),
    }
}

#[test]
fn an_engine_at_rest_stages_nothing_and_checkpoints_nothing() {
    let mut window = IdleWindow::after(Rest::Until);
    window.add(&stats(Some(Event::Idle)), Rest::Until, false, false);
    assert_eq!(broken(&window), None);
    let mut staged = stats(Some(Event::Idle));
    staged.staging.commits = 1;
    window.add(&staged, Rest::Until, false, false);
    assert_eq!(broken(&window), Some(Bound::IdleFiles));
    let mut checkpointed = stats(Some(Event::Idle));
    checkpointed.checkpoints = 1;
    let mut window = IdleWindow::after(Rest::Until);
    window.add(&checkpointed, Rest::Until, false, false);
    assert_eq!(broken(&window), Some(Bound::IdleCheckpoints));
}

/// A wait for a WAL change says no timer is pending, so a listing after it answers to nothing.
#[test]
fn a_listing_after_a_wait_for_a_wal_change_is_unasked() {
    let mut window = IdleWindow::after(Rest::WalChange);
    window.add(&stats(Some(Event::Idle)), Rest::Until, false, false);
    window.add(&pass(1), Rest::WalChange, false, false);
    assert_eq!(broken(&window), None);
    window.add(&pass(1), Rest::WalChange, false, false);
    assert_eq!(broken(&window), Some(Bound::IdleLists));
}

/// Five minutes hold 3 retention checks, and at most one opening of the snapshot's window and one
/// whole listing: 5 waits that may list for nothing. One more is an engine that lists more often
/// than its schedule says. A wait that put a file paid for itself, and so did one that removed a
/// file; one that deleted what was not there, or began an upload it never finished, did not.
#[test]
fn announced_waits_that_list_are_held_to_the_timers() {
    let mut put = stats(None);
    put.remote.commits = 1;
    let mut deleted = pass(2);
    deleted.remote.deletes = 1;
    let mut abandoned = pass(2);
    abandoned.remote.written_bytes = 10;
    for last in [pass(2), deleted.clone(), abandoned] {
        let mut window = IdleWindow::after(Rest::Until);
        for _ in 0..5 {
            window.add(&last, Rest::Until, false, false);
        }
        for _ in 0..3 {
            window.add(&pass(2), Rest::Working, false, false);
            window.add(&put, Rest::Until, false, false);
            window.add(&deleted, Rest::Until, true, false);
        }
        assert_eq!(broken(&window), None);
        window.add(&last, Rest::Until, false, false);
        assert_eq!(broken(&window), Some(Bound::IdleWakes));
    }
}

/// A wait that asks the replica nothing still spins the host: with the 15 times a window comes due
/// in the same five minutes, 26 may find nothing to do.
#[test]
fn waits_that_list_nothing_are_held_to_the_schedule() {
    let mut window = IdleWindow::after(Rest::Until);
    for _ in 0..26 {
        window.add(&stats(Some(Event::Idle)), Rest::Until, false, false);
    }
    assert_eq!(broken(&window), None);
    window.add(&stats(Some(Event::Idle)), Rest::Until, false, false);
    assert_eq!(broken(&window), Some(Bound::IdleWaits));
}

/// Go's windows let a level-1 file go up 11 times in five minutes, a level-2 file twice, a level-3
/// file and a snapshot once each. One file more is a job that repeats, whatever it paid for.
#[test]
fn files_put_at_rest_are_held_to_the_windows() {
    let mut window = IdleWindow::after(Rest::Until);
    let mut put = pass(2);
    put.remote.commits = 1;
    for _ in 0..15 {
        window.add(&put, Rest::Until, false, false);
    }
    assert_eq!(broken(&window), None);
    window.add(&put, Rest::Until, false, false);
    assert_eq!(broken(&window), Some(Bound::IdlePuts));
}

/// A pass over the tails may ask for a whole listing at once. A third listing in a row, with
/// nothing moved and no wait between, is a loop. A job's slices start the count again.
#[test]
fn one_wait_buys_two_listing_passes() {
    let mut window = IdleWindow::after(Rest::Until);
    let mut began = pass(2);
    began.remote.written_bytes = 10;
    for tick in [pass(2), began, pass(2), pass(10)] {
        window.add(&tick, Rest::Working, false, false);
    }
    assert_eq!(broken(&window), None);
    window.add(&pass(2), Rest::Until, false, false);
    assert_eq!(broken(&window), Some(Bound::IdlePasses));
}

/// A window that opens while a retention check is listing ends the wait for it before the engine can
/// announce it, so the engine goes straight on: the check, a pass over the tails of the level that
/// came due, and the whole listing that pass asks for (nightly seed 0x0000126d6ea45df4). Two
/// passes after the window opened are still the most.
#[test]
fn a_window_that_opens_during_a_pass_buys_its_own_two() {
    let mut window = IdleWindow::after(Rest::Until);
    window.add(&pass(2), Rest::Working, false, true);
    window.add(&pass(3), Rest::Working, false, false);
    window.add(&pass(5), Rest::Working, false, false);
    assert_eq!(broken(&window), None);
    window.add(&pass(5), Rest::Working, false, false);
    assert_eq!(broken(&window), Some(Bound::IdlePasses));
}

/// That seed's schedule and its three passes: every window but the snapshot's opened at the
/// instant the first pass ended, and none during the other two.
#[test]
fn a_window_opens_where_go_truncates_to_it() {
    let maintenance = lsr_core::Maintenance::new(
        [3_964, 15_856, 79_280].map(Duration::from_millis).to_vec(),
        Duration::from_millis(158_560),
        Duration::from_millis(209_287),
        lsr_core::L0Retention::After(Duration::from_millis(14_582)),
    )
    .unwrap();
    let schedule = Schedule::of(&maintenance, Duration::from_secs(60));
    let [check, tails, whole, done] = [
        1_700_193_747_096,
        1_700_193_747_120,
        1_700_193_747_143,
        1_700_193_747_164,
    ]
    .map(at);
    assert!(schedule.opened(check, tails));
    assert!(!schedule.opened(tails, whole));
    assert!(!schedule.opened(whole, done));
    assert!(!schedule.opened(tails, check));
}

#[test]
fn memory_bounds_one_write() {
    let mut big = RecorderCounts::default();
    memory(big, big).unwrap();
    big.max_write_bytes = WRITE_CHUNK_LIMIT + 1;
    assert!(memory(big, RecorderCounts::default()).is_err());
    assert!(memory(RecorderCounts::default(), big).is_err());
}

#[test]
fn delta_subtracts_counters_and_keeps_maxima() {
    let a = RecorderCounts {
        lists: 2,
        written_bytes: 10,
        max_write_bytes: 5,
        ..RecorderCounts::default()
    };
    let b = RecorderCounts {
        lists: 5,
        written_bytes: 40,
        max_write_bytes: 9,
        ..RecorderCounts::default()
    };
    let d = delta(a, b);
    assert_eq!((d.lists, d.written_bytes, d.max_write_bytes), (3, 30, 9));
}

fn sending() -> Option<Event> {
    Some(Event::Sending { bytes: 1 })
}

fn at(millis: i64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

#[test]
fn a_tick_that_hands_the_replica_more_than_a_slice_breaks_the_bound() {
    // Whatever the tick ended in: a compaction or a snapshot run whole ends in its own event.
    for event in [
        sending(),
        Some(Event::Uploaded(lsr_core::Did::Nothing)),
        Some(Event::Synced { files: 1 }),
        Some(Event::Idle),
    ] {
        let mut s = stats(event);
        s.remote.written_bytes = 1100;
        per_tick(&s, LIMITS).unwrap();
        s.remote.written_bytes = 1101;
        let err = per_tick(&s, LIMITS).unwrap_err();
        assert!(matches!(
            err,
            Violation::ResourceBound {
                what: Bound::SliceBytes,
                ..
            }
        ));
    }
}

/// The checker can fail: nine slices in a row after a commit are one too many, and a tick of
/// anything else among them is the turn the WAL step is owed. Slices before the commit are
/// not counted.
#[test]
fn nine_slices_in_a_row_after_a_commit_break_the_bound() {
    let mut reach = Reach::default();
    let mut turns = SendTurns::default();
    for now in 1..=20 {
        turns.tick(sending().as_ref(), at(now), &mut reach).unwrap();
    }
    turns.committed();
    for now in 21..=28 {
        turns.tick(sending().as_ref(), at(now), &mut reach).unwrap();
    }
    let synced = Event::Synced { files: 1 };
    turns.tick(Some(&synced), at(29), &mut reach).unwrap();
    turns.committed();
    for now in 30..=37 {
        turns.tick(sending().as_ref(), at(now), &mut reach).unwrap();
    }
    let err = turns
        .tick(sending().as_ref(), at(38), &mut reach)
        .unwrap_err();
    assert!(matches!(
        err,
        Violation::ResourceBound {
            what: Bound::SlicesAhead,
            seen: 9,
            limit: 8,
        }
    ));
    assert_eq!(reach.get("send.commit_between_slices"), 1);
    assert_eq!(reach.get("send.turns.judged"), 17);
}

/// A tick that published a file and began the next is a slice too: nine in a row after a
/// commit, with no turn for the WAL step, break the bound.
#[test]
fn nine_ticks_that_publish_a_file_each_after_a_commit_break_the_bound() {
    let mut reach = Reach::default();
    let mut turns = SendTurns::default();
    let published = Some(Event::Uploaded(lsr_core::Did::Nothing));
    turns.committed();
    for now in 1..=8 {
        turns.tick(published.as_ref(), at(now), &mut reach).unwrap();
    }
    let err = turns
        .tick(published.as_ref(), at(9), &mut reach)
        .unwrap_err();
    assert!(matches!(
        err,
        Violation::ResourceBound {
            what: Bound::SlicesAhead,
            seen: 9,
            limit: 8,
        }
    ));
}

/// While a task waits out a retry the slices are counted as excused, and judged again from
/// the tick the wait has passed.
#[test]
fn slices_during_a_retry_wait_are_excused_and_counted() {
    let mut reach = Reach::default();
    let mut turns = SendTurns::default();
    let retrying = Event::Retrying {
        waits: lsr_core::Waits::Task(lsr_core::Task::Upload),
        fault: lsr_core::Fault::StoreTransient,
        until: at(10),
    };
    turns.tick(sending().as_ref(), at(1), &mut reach).unwrap();
    turns.tick(Some(&retrying), at(2), &mut reach).unwrap();
    assert_eq!(reach.get("send.then_a_fault"), 1);
    turns.committed();
    for now in 3..10 {
        turns.tick(sending().as_ref(), at(now), &mut reach).unwrap();
    }
    assert_eq!(reach.get("send.turns.excused"), 7);
    assert_eq!(reach.get("send.turns.judged"), 0);
    for now in 10..18 {
        turns.tick(sending().as_ref(), at(now), &mut reach).unwrap();
    }
    assert!(turns.tick(sending().as_ref(), at(18), &mut reach).is_err());
    turns.tick(None, at(19), &mut reach).unwrap();
    assert_eq!(reach.get("send.then_the_process_ended"), 1);
}

/// Each of a boot's three scans of level 0 lists it in one call per page of 999 keys: a level of
/// 1000 files costs each scan a second call, so a boot over a long run's level 0 makes 24.
#[test]
fn the_listing_bound_grows_by_three_for_each_page_past_the_first() {
    assert_eq!(list_calls([0; 10]), LIST_CALLS_PER_TICK);
    assert_eq!(list_calls([999, 5, 0]), LIST_CALLS_PER_TICK);
    assert_eq!(list_calls([1000, 5, 0]), LIST_CALLS_PER_TICK + 3);
    assert_eq!(list_calls([1998, 5, 0]), LIST_CALLS_PER_TICK + 3);
    assert_eq!(list_calls([1999, 1000]), LIST_CALLS_PER_TICK + 9);
    let mut s = stats(None);
    s.remote.lists = LIST_CALLS_PER_TICK + 3;
    let wide = Limits {
        list_calls: list_calls([1138]),
        ..LIMITS
    };
    per_tick(&s, wide).unwrap();
    assert!(per_tick(&s, LIMITS).is_err());
}
