//! Engine time: the clock's readings, never moving backwards.
//!
//! Every timer the engine holds (retry waits, the checkpoint schedule, the wake for the next
//! compaction window or retention age) is a timestamp compared with engine time. Go times its timers with the
//! monotonic reading of `time.Now()`, which a wall-clock step cannot move. The host does the
//! same: its [`Clock::now`](crate::Clock::now) is the wall clock read once at start and then
//! moved by a monotonic clock, so a step in the wall clock never reaches a timer. A host whose
//! reading still goes back (a test clock, a simulated one) is reported as [`Clamped`] and
//! followed from the new reading: engine time advances by every forward move and none of a
//! backward one, so it runs ahead of that clock by the sum of the steps back, at its own full
//! rate, and no timer is held or slowed.
//!
//! The wake the engine asks its host for is on the host's clock ([`EngineClock::wall_at`]);
//! event times are engine time.
//!
//! A stamp is not engine time. A staged or snapshot file is stamped with the wall clock
//! ([`Clock::wall`](crate::Clock::wall)), never earlier than the last stamp the engine gave
//! (`Actor::stamp`), as Go stamps with `time.Now()`. Windows and ages compare such times, so
//! they are judged by the wall clock too (`MaintainState::see_wall`, `docs/decisions/D778.md`).
//!
//! [`Clamped`]: crate::Clamped

use lsr_ltx::Timestamp;

/// Engine time and the host reading it follows. The invariant: `engine` never decreases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct EngineClock {
    /// The host's last reading.
    read: i64,
    /// Engine time at that reading.
    engine: i64,
}

impl EngineClock {
    /// A clock whose first reading is `read`.
    pub(super) const fn start(read: Timestamp) -> Self {
        let read = read.unix_millis();
        Self { read, engine: read }
    }

    /// Takes a reading. The flag is set when it is earlier than the last one: engine time then
    /// stays where it was, and follows the host from the new reading.
    pub(super) fn read(self, read: Timestamp) -> (Self, bool) {
        let read = read.unix_millis();
        let moved = read.saturating_sub(self.read).max(0);
        let next = Self {
            read,
            engine: self.engine.saturating_add(moved),
        };
        (next, read < self.read)
    }

    /// Engine time at the last reading.
    pub(super) const fn now(self) -> Timestamp {
        Timestamp::from_unix_millis(self.engine)
    }

    /// Engine time when the host's clock reads `read`, if it steps back no more.
    pub(super) fn engine_when(self, read: Timestamp) -> Timestamp {
        let moved = read.unix_millis().saturating_sub(self.read).max(0);
        Timestamp::from_unix_millis(self.engine.saturating_add(moved))
    }

    /// The host reading at which engine time reaches `at`, if the clock steps back no more:
    /// the time a host sleeping on its clock wakes. The last reading when `at` has passed.
    pub(super) fn wall_at(self, at: Timestamp) -> Timestamp {
        let ahead = at.unix_millis().saturating_sub(self.engine).max(0);
        Timestamp::from_unix_millis(self.read.saturating_add(ahead))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn ts(n: i64) -> Timestamp {
        Timestamp::from_unix_millis(n)
    }

    #[test]
    fn a_clock_that_never_steps_back_is_the_host_clock() {
        let mut clock = EngineClock::start(ts(0));
        for read in [0, 5, 5, 1_000, 3_600_000] {
            let (next, stepped) = clock.read(ts(read));
            assert!(!stepped);
            assert_eq!(next.now(), ts(read));
            clock = next;
        }
    }

    #[test]
    fn a_step_back_holds_for_the_reading_and_then_runs_at_full_rate() {
        let mut clock = EngineClock::start(ts(10_000));
        let mut seen = Vec::new();
        for read in [0, 1_000, 10_000, 20_000] {
            let (next, stepped) = clock.read(ts(read));
            seen.push((next.now().unix_millis(), stepped));
            clock = next;
        }
        assert_eq!(
            seen,
            [
                (10_000, true),
                (11_000, false),
                (20_000, false),
                (30_000, false)
            ]
        );
    }

    #[test]
    fn a_wake_is_the_hosts_reading() {
        let clock = EngineClock::start(ts(10_000)).read(ts(0)).0;
        assert_eq!(clock.wall_at(ts(11_000)), ts(1_000));
        assert_eq!(clock.wall_at(ts(9_000)), ts(0));
        assert_eq!(clock.engine_when(ts(2_000)), ts(12_000));
    }

    proptest! {
        /// Engine time never goes back, and advances by every forward move of the reading.
        #[test]
        fn engine_time_is_monotone_and_follows_every_forward_move(
            start in -1_000_000_i64..1_000_000,
            steps in prop::collection::vec(-100_000_i64..100_000, 1..50),
        ) {
            let mut clock = EngineClock::start(ts(start));
            let mut read = start;
            for step in steps {
                read = read.saturating_add(step);
                let (next, stepped) = clock.read(ts(read));
                prop_assert_eq!(stepped, step < 0);
                prop_assert!(next.engine >= clock.engine);
                prop_assert_eq!(next.engine.saturating_sub(clock.engine), step.max(0));
                clock = next;
            }
        }

        /// The wake a host is given is the first reading at which the engine is due.
        #[test]
        fn a_wake_is_the_first_reading_that_is_due(
            start in 0_i64..1_000_000,
            back in 1_i64..100_000,
            at in 0_i64..2_000_000,
        ) {
            let clock = EngineClock::start(ts(start)).read(ts(start.saturating_sub(back))).0;
            let wake = clock.wall_at(ts(at)).unix_millis();
            prop_assert!(clock.engine_when(ts(wake)).unix_millis() >= at);
            if wake > clock.read {
                prop_assert!(clock.engine_when(ts(wake.saturating_sub(1))).unix_millis() < at);
            }
        }
    }
}
