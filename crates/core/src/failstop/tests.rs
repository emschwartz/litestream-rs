use super::*;
use crate::fault::StopCause;
use crate::store::Denied;

const MODES: [IfReplicationStops; 2] = [IfReplicationStops::Report, IfReplicationStops::HoldStart];

/// The design's table, every cell.
#[test]
fn the_gate_follows_the_table() {
    let stop = Trip::Stopped(StopCause::OtherWriter);
    let refused = Trip::RefusedAtStart(Denied::Permission);
    let held = |trip| Gate::Held(trip);
    let cases = [
        // (mode, released, trip, gate)
        (IfReplicationStops::Report, false, stop, Gate::Allowed),
        (IfReplicationStops::Report, true, stop, Gate::Allowed),
        (IfReplicationStops::Report, false, refused, Gate::Allowed),
        (IfReplicationStops::HoldStart, false, stop, held(stop)),
        (IfReplicationStops::HoldStart, true, stop, Gate::Allowed),
        (IfReplicationStops::HoldStart, false, refused, held(refused)),
        (IfReplicationStops::HoldStart, true, refused, Gate::Allowed),
    ];
    for (mode, released, trip, want) in cases {
        assert_eq!(
            gate(mode, released, Some(trip)),
            want,
            "{mode:?} released={released} {trip:?}"
        );
    }
    for mode in MODES {
        assert_eq!(gate(mode, false, None), Gate::Allowed);
        assert_eq!(gate(mode, true, None), Gate::Allowed);
    }
}

/// Writes are held while the gate is held, and while the boot is still being judged under
/// `hold-start`; `report` never holds them, and an open gate never does.
#[test]
fn writes_are_blocked_by_a_held_gate_and_by_a_pending_boot_except_under_report() {
    let stop = Trip::Stopped(StopCause::OtherWriter);
    for mode in MODES {
        assert_eq!(blocks_writes(mode, Gate::Allowed), None, "{mode:?}");
        assert_eq!(
            blocks_writes(mode, Gate::Held(stop)),
            Some(WhyBlocked::Tripped(stop)),
            "{mode:?}"
        );
        let pending = match mode {
            IfReplicationStops::Report => None,
            IfReplicationStops::HoldStart => Some(WhyBlocked::Booting),
        };
        assert_eq!(blocks_writes(mode, Gate::Pending), pending, "{mode:?}");
    }
}

#[test]
fn the_default_mode_is_hold_start() {
    assert_eq!(IfReplicationStops::default(), IfReplicationStops::HoldStart);
}

/// A released application is never held again under `hold-start`.
#[test]
fn the_release_latches() {
    let stop = Some(Trip::Stopped(StopCause::RemoteCorrupt));
    let mut app = AppGate::default();
    assert_eq!(
        app.judge(IfReplicationStops::HoldStart, None, false),
        Gate::Pending,
        "nothing is released before the boot is judged"
    );
    assert!(!app.released());
    assert_eq!(
        app.judge(IfReplicationStops::HoldStart, stop, false),
        Gate::Held(Trip::Stopped(StopCause::RemoteCorrupt))
    );
    assert!(!app.released());
    assert_eq!(
        app.judge(IfReplicationStops::HoldStart, None, true),
        Gate::Allowed
    );
    assert!(app.released());
    assert_eq!(
        app.judge(IfReplicationStops::HoldStart, stop, true),
        Gate::Allowed
    );
}

/// Every stop cause but the end of a drain is a trip, and a stop wins over the others.
#[test]
fn a_stop_trips_and_wins() {
    let causes = [
        StopCause::StoreDenied(Denied::Tls),
        StopCause::StoreRefused,
        StopCause::RemoteCorrupt,
        StopCause::OtherWriter,
        StopCause::RemoteRegressed,
        StopCause::WalCorrupt,
        StopCause::WalTruncated,
        StopCause::WalUnlinked,
        StopCause::WalSyncFailed,
        StopCause::Bug,
    ];
    for cause in causes {
        assert_eq!(
            trip(Some(cause), Some(Denied::Credentials)),
            Some(Trip::Stopped(cause))
        );
        assert!(!Trip::Stopped(cause).clears_by_itself());
    }
    assert_eq!(trip(Some(StopCause::Shutdown), None), None);
    assert_eq!(
        trip(Some(StopCause::Shutdown), Some(Denied::Tls)),
        Some(Trip::RefusedAtStart(Denied::Tls))
    );
    assert!(Trip::RefusedAtStart(Denied::Tls).clears_by_itself());
}
