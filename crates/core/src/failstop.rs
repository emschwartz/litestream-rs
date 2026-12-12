//! Fail-stop: whether replication's state holds the application (`if-replication-stops`, issue
//! #115; the trade-offs are in `docs/decisions.md` D14 to D22, and `docs/decisions/D603.md`
//! says what was removed).
//!
//! Two things trip it, and nothing else ([`Trip`]):
//!
//! 1. **An unsafe stop.** The engine stopped for any cause but the end of a drain. A stop is
//!    terminal, so this has no bound and never clears by itself.
//! 2. **Refused at boot.** Before this process has listed the replica once, the store refuses
//!    it ([`crate::Denied`]). Timeouts, 5xx and throttling never hold. The first successful
//!    listing ends it for the life of the process.
//!
//! **What the trip does** is [`gate`]'s answer, per [`IfReplicationStops`]: `report` never
//! holds; `hold-start` holds an application that has not been released yet (an unsafe stop or
//! a refusal at boot). [`AppGate`] latches the release. A commit that waits long for the
//! replica trips nothing: it shows in the unreplicated-since gauge and the degraded state.
//!
//! **Holding the application's writes** is [`blocks_writes`]'s answer: a held gate, and under
//! `hold-start` also a boot not judged yet ([`Gate::Pending`]). The replicator holds them with
//! a write transaction of its own, which stops every writer whatever its binding or process
//! (`docs/decisions/D192.md`).

use crate::fault::StopCause;
use crate::store::Denied;

/// What a trip does to the application (`docs/decisions.md` D13, D14).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IfReplicationStops {
    /// Health and metrics say so; the application is never held.
    Report,
    /// An unsafe stop or a refusal at boot holds an application not yet started; once it has
    /// been released, a trip only reports.
    #[default]
    HoldStart,
}

/// Why fail-stop tripped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trip {
    /// The engine stopped for a cause other than the end of a drain.
    Stopped(StopCause),
    /// The store refused this process before it listed the replica once.
    RefusedAtStart(Denied),
}

impl Trip {
    /// Whether the trip ends without an operator: the first listing. A stop never does.
    #[must_use]
    #[cfg(test)]
    pub const fn clears_by_itself(self) -> bool {
        match self {
            Self::Stopped(_) => false,
            Self::RefusedAtStart(_) => true,
        }
    }
}

/// Whether the application may run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    /// The boot has not been judged yet (no listing, and no boot attempt that failed for
    /// anything but a refusal): an application not yet started waits, writes are held except
    /// under `report` ([`blocks_writes`]), and nothing is released.
    Pending,
    /// It may: started, writes accepted.
    Allowed,
    /// It is held: not started, writes refused, or stopped.
    Held(Trip),
}

/// Why the application's writes are held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhyBlocked {
    /// The boot is still being judged ([`Gate::Pending`]): listing the replica and deciding how
    /// this start proceeds. Bounded, since a boot attempt that fails judges the boot.
    Booting,
    /// The boot is still being judged and is comparing the database with the replica's newest
    /// state (a brand-new meta directory, `crate::identity`): it restores that state and reads
    /// every local page, so it lasts as long as a restore. The host names it from the
    /// [`crate::Event::CheckingIdentity`] notice ([`crate::Env::notice`]) while the tick runs;
    /// [`blocks_writes`] says [`WhyBlocked::Booting`].
    CheckingIdentity,
    /// Fail-stop tripped and holds the application ([`Gate::Held`]).
    Tripped(Trip),
}

/// Whether the application's writes are held under `mode` while the gate is `gate`, and why:
/// a held gate always, and a boot still being judged under `hold-start`.
#[must_use]
pub const fn blocks_writes(mode: IfReplicationStops, gate: Gate) -> Option<WhyBlocked> {
    match (gate, mode) {
        (Gate::Held(trip), _) => Some(WhyBlocked::Tripped(trip)),
        (Gate::Pending, IfReplicationStops::HoldStart) => Some(WhyBlocked::Booting),
        (Gate::Pending, IfReplicationStops::Report) | (Gate::Allowed, _) => None,
    }
}

/// The engine's trip, from what it knows. A stop wins over the others: it is terminal.
#[must_use]
pub const fn trip(stopped: Option<StopCause>, refused_at_boot: Option<Denied>) -> Option<Trip> {
    match (stopped, refused_at_boot) {
        (Some(StopCause::Shutdown) | None, None) => None,
        (Some(StopCause::Shutdown) | None, Some(why)) => Some(Trip::RefusedAtStart(why)),
        (
            Some(
                cause @ (StopCause::StoreDenied(_)
                | StopCause::StoreRefused
                | StopCause::RemoteCorrupt
                | StopCause::RootRefused(_)
                | StopCause::OtherWriter
                | StopCause::RemoteRegressed
                | StopCause::WalCorrupt
                | StopCause::WalTruncated
                | StopCause::WalUnlinked
                | StopCause::WalSyncFailed
                | StopCause::PageSizeChanged { .. }
                | StopCause::DatabasePageMismatch { .. }
                | StopCause::ConditionalWritesUnsupported
                | StopCause::Bug),
            ),
            _,
        ) => Some(Trip::Stopped(cause)),
    }
}

/// What a trip does under `mode`, for an application that has (`released`) or has not yet
/// been let run.
#[must_use]
pub const fn gate(mode: IfReplicationStops, released: bool, trip: Option<Trip>) -> Gate {
    let Some(trip) = trip else {
        return Gate::Allowed;
    };
    let holds = match (mode, trip) {
        (IfReplicationStops::Report, _) => false,
        (IfReplicationStops::HoldStart, Trip::Stopped(_) | Trip::RefusedAtStart(_)) => !released,
    };
    if holds {
        Gate::Held(trip)
    } else {
        Gate::Allowed
    }
}

/// Whether the application has been let run, which only the first open gate decides: under
/// `hold-start` an application released once is never held again.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppGate {
    released: bool,
}

impl AppGate {
    /// The gate now, for a boot that has (`judged`) or has not been judged yet, latching the
    /// release when it is open. A trip is judgment enough: a stop or a refusal holds at once.
    pub fn judge(&mut self, mode: IfReplicationStops, trip: Option<Trip>, judged: bool) -> Gate {
        let gate = gate(mode, self.released, trip);
        match gate {
            Gate::Allowed if !judged && !self.released => Gate::Pending,
            Gate::Allowed => {
                self.released = true;
                gate
            }
            Gate::Pending | Gate::Held(_) => gate,
        }
    }

    /// Whether the application was ever let run.
    #[must_use]
    pub const fn released(self) -> bool {
        self.released
    }
}

#[cfg(test)]
mod tests;
