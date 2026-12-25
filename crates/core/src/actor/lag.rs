//! What the actor tells fail-stop (`crate::failstop`): whether this process's boot has been
//! judged, whether the store refused it, and the oldest pending staged file's stamp for the
//! unreplicated-since gauge. A commit that waits long for the replica trips nothing
//! (`docs/decisions/D603.md`).

use std::time::Duration;

use lsr_ltx::Timestamp;

use super::{Actor, Tick, Waiter};
use crate::failstop::{Trip, trip};
use crate::fault::{Fault, Next};

/// How long boot attempts may keep failing, none by a refusal, before the boot is judged without
/// having decided how to start, so a store that is down does not hold the application's writes
/// (Go holds nothing at start). One failed attempt never judges it: the boot fails on purpose to
/// read a staged file twice, and one transient error says nothing about the replica's files, so
/// the attempt after it may still find another writer (`docs/decisions/D207.md`).
pub(crate) const BOOT_UNDECIDED_BOUND: Duration = Duration::from_secs(15);

impl Actor {
    /// Notes a failure for the refusal at boot.
    pub(super) fn note_attempt_failed(
        &mut self,
        waiter: Waiter,
        fault: Option<Fault>,
        now: Timestamp,
    ) {
        let (Waiter::Task(task) | Waiter::AtOnce(task)) = waiter else {
            return;
        };
        // Held writes judge no boot: nothing a boot does before it decides writes to the
        // database, so a hold can only meet a judged start. Nor does a failure of any task
        // but the boot's (a local course's own sync step fails on the sync task).
        if task != self.boot_task() || matches!(fault, Some(Fault::WritesHeld)) {
            return;
        }
        if !self.kept.listed {
            self.kept.refused_at_boot = matches!(fault, Some(Fault::StoreDenied));
            // A refusal ends the run: it holds while it lasts, and what follows starts afresh.
            self.kept.boot_failing_since = if self.kept.refused_at_boot {
                None
            } else {
                self.kept.boot_failing_since.or(Some(now))
            };
        }
    }

    /// Counts a boot attempt that panicked toward [`BOOT_UNDECIDED_BOUND`], as a failed one
    /// counts (`docs/decisions/D775.md`). Called on the engine that replaces the panicked one.
    pub fn note_boot_panicked(&mut self, now: Timestamp) {
        let now = self.clock(now).unwrap_or_else(|clamped| clamped.prev);
        self.note_attempt_failed(Waiter::Task(self.boot_task()), None, now);
    }

    /// Judges that bound for a driver that waits to rebuild and so runs no tick. How long is
    /// left of it, while failed attempts are short of it.
    pub fn judge_waiting_boot(&mut self, now: Timestamp) -> Option<Duration> {
        let now = self.clock(now).unwrap_or_else(|clamped| clamped.prev);
        self.observe_listed(now);
        let due = self.boot_overdue_at().filter(|_| !self.kept.boot_overdue)?;
        Some(due.saturating_duration_since(now))
    }

    /// The time the boot is judged for having failed too long, if a run of failures is on.
    pub(super) fn boot_overdue_at(&self) -> Option<Timestamp> {
        self.kept
            .boot_failing_since
            .filter(|_| !self.kept.listed && !self.kept.refused_at_boot)
            .map(|since| since.saturating_add(BOOT_UNDECIDED_BOUND))
    }

    /// After a tick: whether the boot is overdue, whether this process has listed the
    /// replica, and the oldest pending staged file.
    pub(super) fn observe_listed(&mut self, now: Timestamp) {
        self.kept.boot_overdue = self.boot_overdue_at().is_some_and(|at| now >= at);
        if self.booted() {
            self.kept.listed = true;
            self.kept.refused_at_boot = false;
            self.kept.unreplicated_since = self.engine.in_flight.oldest();
        }
    }

    /// The tick, waking no later than the bound on a failing boot.
    pub(super) fn wake_for_boot_bound(&self, tick: Tick) -> Tick {
        // A boot that keeps failing is judged at the bound, however long its retry waits.
        let Some(overdue) = self.boot_overdue_at().filter(|_| !self.kept.boot_overdue) else {
            return tick;
        };
        tick.map_next(|next| match next {
            Next::Now => Next::Now,
            Next::At(at) => Next::At(at.min(overdue)),
            Next::OnWalChange => Next::At(overdue),
        })
    }

    /// Why fail-stop trips for this engine now, if it does (`crate::failstop`).
    #[must_use]
    pub fn trip(&self) -> Option<Trip> {
        let stopped = match self.phase() {
            super::Phase::Stopped(cause) => Some(cause),
            super::Phase::Boot | super::Phase::Running | super::Phase::Draining { .. } => None,
        };
        let refused = self.kept.refused_at_boot && !self.kept.listed;
        trip(stopped, refused)
    }

    /// The stamp of the oldest staged file the replica lacked at the last booted tick, `None`
    /// while every staged file is on it or before the first boot. The unreplicated-since gauge
    /// reads it.
    #[must_use]
    pub const fn unreplicated_since(&self) -> Option<Timestamp> {
        self.kept.unreplicated_since
    }

    /// Whether this process's boot has been judged, for [`crate::AppGate`]: the replica was
    /// listed and the boot decided how this start proceeds (continue from a position, or
    /// snapshot for a named cause), without waiting for that snapshot to be staged; a stop the
    /// snapshot finds later is an ordinary stop (`docs/decisions/D201.md`). Or boot attempts
    /// have kept failing for [`BOOT_UNDECIDED_BOUND`], none of the last run by the store refusing
    /// access (a store that is down at boot does not hold the application for long). One
    /// transient error judges nothing.
    #[must_use]
    pub const fn boot_judged(&self) -> bool {
        self.kept.listed || self.kept.boot_overdue
    }

    /// Whether an engine of this process has listed the replica.
    #[must_use]
    pub const fn listed(&self) -> bool {
        self.kept.listed
    }
}
