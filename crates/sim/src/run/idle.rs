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

use lsr_core::{Event, MaintainedEvent, Task};

use super::{DRAIN_TICKS, Runner, Step, actor_config};
use crate::oracle::{Bound, Violation, within};
use crate::resources::{IdleWindow, Rest, Schedule, moved};

/// Ticks in a row that may move nothing before the engine is at rest. The longest such stretch a
/// sound engine has is its retention checks (one a second at the shortest) through the checkpoint
/// interval of a minute.
pub(super) const STILL_TICKS: u64 = 200;
/// Ticks at rest the idle bounds are judged over.
pub(super) const IDLE_TICKS: u32 = 100;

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

    /// The most ticks the work staged now may take: the tick cap, plus the slices of what is
    /// staged once for level 0, once for each compaction level and once for the level-9
    /// snapshot, since maintenance sends every byte up again at each.
    pub(super) fn work_cap(&self) -> Result<u64, Violation> {
        let copies = u64::from(self.maintenance.top().get()).saturating_add(2);
        Ok(self
            .drain_slices()?
            .saturating_mul(copies)
            .saturating_add(u64::from(DRAIN_TICKS)))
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
