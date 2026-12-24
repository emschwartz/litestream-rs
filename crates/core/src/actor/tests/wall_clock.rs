//! The maintenance schedule on a host whose wall clock parts from the clock its timers run on.
//!
//! The timers' clock stands still while the machine is suspended, and no correction of the wall
//! clock reaches it. The files' times are the wall clock's, so the windows of compaction and
//! snapshots, and the ages retention measures, are the wall clock's too, as Go's are
//! (`store.go`, `CompactDB`: `Truncate` drops the monotonic reading, and a file's
//! `CreatedAt` has none).

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test clocks and counts are small bounded values"
)]

use std::collections::{BTreeMap, BTreeSet};

use super::*;

const DAY: i64 = 86_400_000;
/// A midnight, where a daily snapshot window opens.
const OPENS: i64 = 19_000 * DAY;
/// Go's default level-0 retention.
const L0_RETENTION: i64 = 300_000;

/// A database written once a second, and its replica.
struct Host {
    rig: Rig,
    actor: Actor,
    /// The timers' clock: time that passed while the host ran.
    now: i64,
    /// Time the machine slept, which the timers' clock did not count.
    slept: i64,
    /// When each level-0 file on the replica was first seen there, sleep counted.
    seen: BTreeMap<FileKey, i64>,
    /// Level-0 files deleted from the replica so far.
    deleted: usize,
}

impl Host {
    fn new(now: i64) -> Self {
        Self {
            rig: Rig::new(),
            actor: Actor::new(cfg()),
            now,
            slept: 0,
            seen: BTreeMap::new(),
            deleted: 0,
        }
    }

    /// The machine sleeps for `millis`: the wall clock goes on and the timers' clock does not.
    fn suspend(&mut self, millis: i64) {
        self.slept += millis;
        self.rig.wall_ahead += millis;
    }

    /// Runs for `seconds` with a commit in each. No level-0 file may be deleted before the
    /// retention time has passed, whatever the wall clock says.
    fn write_for(&mut self, seconds: i64) {
        for _ in 0..seconds {
            self.now += 1_000;
            self.rig
                .commit(u8::try_from(self.now / 1_000 % 250).unwrap());
            self.rig.settle(&mut self.actor, self.now);
            let real = self.now + self.slept;
            let listed: BTreeSet<FileKey> = Rig::files(&self.rig.remote, Level::ZERO)
                .iter()
                .map(|info| info.key)
                .collect();
            for (key, at) in &self.seen {
                if !listed.contains(key) {
                    let age = real - at;
                    assert!(age >= L0_RETENTION, "{key} was deleted after {age} ms");
                    self.deleted += 1;
                }
            }
            self.seen.retain(|key, _| listed.contains(key));
            for key in listed {
                self.seen.entry(key).or_insert(real);
            }
        }
    }

    /// The files put at `level` from the `mark`th request on.
    fn puts(&self, mark: usize, level: Level) -> usize {
        self.rig
            .remote
            .requests_from(mark)
            .get(&(Request::Put, level.get()))
            .copied()
            .unwrap_or(0)
    }
}

/// A day's suspend leaves the timers' clock a day behind for good. Each level-1 file then
/// carries a time a day past that clock: judged by it, the window would read as closed for a
/// day after every compaction.
#[test]
fn after_a_suspend_a_level_is_compacted_in_every_window() {
    let mut host = Host::new(OPENS + DAY / 2);
    host.write_for(120);
    host.suspend(DAY);
    // The pass armed before the suspend comes on time by the timers' clock, up to 15 seconds in.
    host.write_for(30);
    let mark = host.rig.remote.requests_made();
    host.write_for(300);
    assert_eq!(
        host.puts(mark, Level::ONE),
        10,
        "level-1 files in ten windows of 30 seconds"
    );
}

/// The machine sleeps from one noon to the next: the snapshot of the day it wakes in is taken
/// when it wakes, not when the timers' clock reaches that day, and it is taken once.
#[test]
fn after_a_suspend_the_days_snapshot_is_taken_on_the_wall_clock() {
    let mut host = Host::new(OPENS + DAY / 2);
    host.write_for(10);
    host.suspend(DAY);
    let mark = host.rig.remote.requests_made();
    host.write_for(60);
    assert_eq!(host.puts(mark, Level::SNAPSHOT), 1, "in the first minute");
    host.write_for(600);
    assert_eq!(host.puts(mark, Level::SNAPSHOT), 1, "in the whole window");
}

/// The wall clock steps back by `back` just after the midnight snapshot, so it reads the day
/// before again. The window that snapshot closed gets no second one, before or after the wall
/// clock passes midnight again, and [`Host::write_for`] sees no file deleted early.
fn a_step_back_past_midnight(back: i64) {
    let mut host = Host::new(OPENS - 600_000);
    host.write_for(590);
    let mark = host.rig.remote.requests_made();
    host.write_for(40);
    assert_eq!(host.puts(mark, Level::SNAPSHOT), 1, "at midnight");
    assert!(host.deleted > 0, "level-0 retention has begun");
    host.rig.wall_ahead = -back;
    host.write_for(700);
    assert_eq!(
        host.puts(mark, Level::SNAPSHOT),
        1,
        "after a step back of {back} ms"
    );
}

#[test]
fn a_minute_back_past_midnight_takes_no_second_snapshot_and_deletes_nothing_early() {
    a_step_back_past_midnight(60_000);
}

#[test]
fn an_hour_back_past_midnight_takes_no_second_snapshot_and_deletes_nothing_early() {
    a_step_back_past_midnight(3_600_000);
}

/// The wall clock loses half a second in the evening, too little to call a step. The midnight
/// snapshot still waits for the wall clock's midnight and is dated in the day it is for, so a
/// restart that day, which has only the listing to go by, takes no second one.
#[test]
fn half_a_second_back_before_midnight_dates_the_snapshot_in_its_own_day() {
    let mut host = Host::new(OPENS - 600_000);
    host.write_for(590);
    let mark = host.rig.remote.requests_made();
    host.rig.wall_ahead = -500;
    host.write_for(40);
    assert_eq!(host.puts(mark, Level::SNAPSHOT), 1, "at midnight");
    let newest = Rig::files(&host.rig.remote, Level::SNAPSHOT)
        .last()
        .unwrap()
        .listed_at()
        .at();
    assert!(newest >= ts(OPENS), "dated {newest:?}, the day before");
    host.actor = Actor::new(cfg());
    host.write_for(120);
    assert_eq!(host.puts(mark, Level::SNAPSHOT), 1, "after a restart");
}
