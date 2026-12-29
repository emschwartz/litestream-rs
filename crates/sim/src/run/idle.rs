//! What an engine owes once the application has stopped, judged by the waits it announces
//! (docs/decisions/D665.md).
//!
//! Every tick ends in the engine's own word on when to call it again. After a boot with nothing
//! more to come from the application:
//!
//! 1. It comes to rest. Every tick moves something a store's record shows (bytes read or written,
//!    a file put, a file deleted) or brings the rest nearer: at most [`STILL_TICKS`] ticks in a row
//!    move nothing. A backlog may take as many ticks as it has slices.
//! 2. It is at rest when nothing staged waits for the replica and the tick waited for an instant
//!    the engine named, with every timer of the commit path behind it (the checkpoint interval
//!    since the boot, and each retry wait it announced), or for a WAL change alone.
//! 3. From then on it stages nothing and checkpoints nothing, and each wake, listing and file put
//!    is one its schedule owes ([`crate::resources::IdleWindow`]).
//!
//! Compactions go on at rest: a replica with ranges lost below level 3 closes one run of files
//! an hour, for hours, and that is the schedule and not a drain.

use std::time::Duration;

use lsr_core::{Did, Event, MaintainedEvent, Task};

use super::{DRAIN_TICKS, Runner, Step, actor_config};
use crate::oracle::{Bound, Violation, within};
use crate::resources::{IdleWindow, Rest, Schedule, moved};

/// Ticks in a row that may move nothing before the engine is at rest. The longest such stretch a
/// sound engine has is its retention checks (one a second at the shortest) through the checkpoint
/// interval of a minute.
pub(super) const STILL_TICKS: u64 = 200;
/// Ticks at rest the idle bounds are judged over.
pub(super) const IDLE_TICKS: u32 = 100;

/// The caps on the ticks of one wait for a backlog (docs/decisions/D786.md): a flat one on the
/// ticks in a row that do not move it on, which ends a run whose engine is stuck, and one that
/// grows with the backlog and ends a run whose engine moves for ever. A tick that sends a slice past
/// the furthest byte of the file in flight counts apart, against the growing cap alone.
#[derive(Clone, Copy, Debug)]
pub(super) struct TickCap {
    all: u64,
    flat: u64,
    ticks: u64,
    still: u64,
    slices: u64,
    reached: u64,
}

impl TickCap {
    /// The caps where the backlog may take `work` ticks beyond `flat`.
    pub(super) fn new(work: u64, flat: u32) -> Self {
        let flat = u64::from(flat);
        Self {
            all: work.saturating_add(flat),
            flat,
            ticks: 0,
            still: 0,
            slices: 0,
            reached: 0,
        }
    }

    /// Asks for one more tick.
    ///
    /// # Errors
    /// [`Bound::DrainTicks`] or [`Bound::DrainSlices`] once a cap is spent.
    pub(super) fn ask(&self) -> Result<(), Violation> {
        within(Bound::DrainTicks, self.still.saturating_add(1), self.flat)?;
        within(Bound::DrainTicks, self.ticks.saturating_add(1), self.all)?;
        within(Bound::DrainSlices, self.slices, self.all)
    }

    /// Counts a tick that ended in `event`, and says whether it sent a new slice. A new slice, a
    /// file staged and a file published move the backlog on. Only a finished file starts the next:
    /// a listing is no progress through one, and a slice sent again is none either.
    pub(super) fn count(&mut self, event: Option<&Event>) -> bool {
        if let Some(Event::Sending { bytes }) = event
            && *bytes > self.reached
        {
            (self.slices, self.reached) = (self.slices.saturating_add(1), *bytes);
            self.still = 0;
            return true;
        }
        self.ticks = self.ticks.saturating_add(1);
        self.still = self.still.saturating_add(1);
        match event {
            Some(Event::Uploaded(Did::Put(_))) => (self.still, self.reached) = (0, 0),
            Some(Event::Uploaded(Did::AlreadyPut(_))) => self.reached = 0,
            Some(Event::Synced { files: 1.. }) => self.still = 0,
            _ => {}
        }
        false
    }

    /// Notes that a new engine sends the file in flight from its start.
    pub(super) const fn send_again(&mut self) {
        self.reached = 0;
    }
}

impl Runner {
    /// Runs the engine until it is at rest (module doc); false when a step ended the check first
    /// ([`Runner::ends_idle`]).
    pub(super) fn come_to_rest(&mut self) -> Result<bool, Violation> {
        self.rest_counted(true)
    }

    /// [`Runner::come_to_rest`], counted in the reach as a rest (`idle.came_to_rest`) only when
    /// `counted`: a second rest at the end of a run (`later_windows`) is no idle check's.
    pub(super) fn rest_counted(&mut self, counted: bool) -> Result<bool, Violation> {
        let every = actor_config().checkpoint.interval.unwrap_or(Duration::ZERO);
        let cap = self.work_cap()?;
        let mut timers = self.now().saturating_add(every);
        let (mut ticks, mut still) = (0_u64, 0_u64);
        loop {
            let began = self.now();
            let (step, stats) = self.step(None)?;
            if self.ends_idle(&step)? {
                return Ok(false);
            }
            ticks = ticks.saturating_add(1);
            // A merge reads its inputs, from staging or the replica, for many ticks before it
            // writes.
            let read = stats.remote.read_bytes > 0 || stats.staging.read_bytes > 0;
            still = if read || moved(&stats) {
                0
            } else {
                still.saturating_add(1)
            };
            match stats.event {
                Some(Event::Retrying { until, .. } | Event::Degraded { until, .. }) => {
                    timers = timers.max(until);
                }
                // A process killed on the way starts its timers again.
                Some(Event::Booted { .. }) => {
                    timers = timers.max(self.now().saturating_add(every));
                }
                _ => {}
            }
            let waited = matches!(
                stats.event,
                Some(
                    Event::Idle
                        | Event::Maintained {
                            event: MaintainedEvent::Waiting { .. }
                        }
                )
            );
            let due = match self.rest {
                Rest::Working => false,
                Rest::Until => began > timers,
                Rest::WalChange => true,
            };
            // A process that died in the tick waits for nothing.
            let ran = matches!(step, Step::Ran);
            if ran && waited && due && self.nothing_staged_waits() {
                self.no_stall_left(&Task::ALL)?;
                if counted {
                    self.report.reach.bump("idle.came_to_rest");
                }
                return Ok(true);
            }
            if still > STILL_TICKS || ticks > cap {
                self.no_stall_left(&Task::ALL)?;
                within(Bound::StillTicks, still, STILL_TICKS)?;
                within(Bound::DrainTicks, ticks, cap)?;
            }
        }
    }

    /// The cap on a drain asked for now: a drain runs no maintenance, so its backlog is staged
    /// and sent once, a tick or more each.
    pub(super) fn drain_cap(&self) -> Result<TickCap, Violation> {
        let work = self.drain_slices()?.saturating_mul(2);
        Ok(TickCap::new(work, DRAIN_TICKS))
    }

    /// The most ticks the work staged now may take: the tick cap, plus [`Self::work_ticks`].
    pub(super) fn work_cap(&self) -> Result<u64, Violation> {
        Ok(self.work_ticks()?.saturating_add(u64::from(DRAIN_TICKS)))
    }

    /// The most ticks an engine that moves its backlog on at each may spend on the WAL and the
    /// staged files it has now: their slices once for level 0, once for each compaction level and
    /// once for the level-9 snapshot, since maintenance sends every byte up again at each. A tick
    /// cap without this fails a sound engine once an outage leaves a backlog long enough
    /// (docs/decisions/D786.md).
    pub(super) fn work_ticks(&self) -> Result<u64, Violation> {
        let copies = u64::from(self.maintenance.top().get()).saturating_add(2);
        Ok(self.drain_slices()?.saturating_mul(copies))
    }

    /// Ticks an engine at rest, judging what it spends against its schedule; false when a fault the
    /// history queued fired in it: the ticks before the fault are judged, and the engine must
    /// come to rest again for the rest.
    /// True when a step ended the check ([`Runner::ends_idle`]).
    pub(super) fn rest_window(&mut self) -> Result<bool, Violation> {
        let from = self.now();
        let every = actor_config().checkpoint.interval.unwrap_or(Duration::MAX);
        let schedule = Schedule::of(&self.maintenance, every);
        let faults = self.faults_fired();
        let mut window = IdleWindow::after(self.rest);
        let mut faulted = false;
        let mut to = from;
        for _ in 0..IDLE_TICKS {
            let (began, held) = (self.now(), self.w.remote_raw.stored().len());
            let (step, stats) = self.step(None)?;
            if self.ends_idle(&step)? {
                return Ok(true);
            }
            faulted = self.faults_fired() != faults;
            if faulted {
                break;
            }
            let removed = self.w.remote_raw.stored().len() < held;
            to = self.now();
            window.add(&stats, self.rest, removed, schedule.opened(began, to));
        }
        let spent = to.saturating_duration_since(from);
        window.check(spent, &schedule)?;
        if faulted {
            self.report.reach.bump("idle.faulted");
            return Ok(false);
        }
        self.report.reach.bump("idle.judged");
        self.report.reach.add("idle.wakes", window.wakes());
        self.report.reach.add("idle.jobs", window.jobs());
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ticks a cap allows when each ends in `event`.
    fn allowed(mut cap: TickCap, event: &Event) -> u64 {
        let spent = |_: &u64| {
            let spent = cap.ask().is_err();
            cap.count(Some(event));
            spent
        };
        (0..).find(spent).unwrap()
    }

    /// An engine that moves nothing runs out at the flat cap however long its backlog is; one that
    /// stages a file at every tick has the backlog's ticks too, and no more.
    #[test]
    fn a_backlog_gives_more_ticks_only_to_an_engine_that_moves_it() {
        let cap = TickCap::new(5_000, 100);
        assert_eq!(allowed(cap, &Event::Idle), 100);
        assert_eq!(allowed(cap, &Event::Synced { files: 0 }), 100);
        assert_eq!(allowed(cap, &Event::Synced { files: 1 }), 5_100);
    }

    /// A slice past the furthest byte sent moves the backlog on, as many as the growing cap; the
    /// same slice sent again does not.
    #[test]
    fn only_a_new_slice_starts_the_count_of_still_ticks_again() {
        let same = Event::Sending { bytes: 1 };
        assert_eq!(allowed(TickCap::new(5_000, 100), &same), 101);
        let mut cap = TickCap::new(5_000, 100);
        for sent in 1..=5_100 {
            cap.ask().unwrap();
            assert!(cap.count(Some(&Event::Sending { bytes: sent })));
        }
        cap.ask().unwrap();
        assert!(cap.count(Some(&Event::Sending { bytes: 5_101 })));
        assert!(cap.ask().is_err());
    }
}
