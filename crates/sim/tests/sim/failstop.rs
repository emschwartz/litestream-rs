//! Fail-stop in named runs: the refusal at boot that must trip, and one run for each class of
//! fault that must never trip (`docs/decisions/D603.md`: a commit that waits long for the
//! replica trips nothing). The judge of every run (`lsr_sim::failstop`) watches all of them too.

use std::io::ErrorKind;
use std::time::Duration;

use lsr_core::{StoreError, StoreOp, Trip};
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Op, Opts, RunReport, Seed, Target};

/// The first instant of every run (`lsr_sim::world::EPOCH_MILLIS`).
const EPOCH: i64 = lsr_sim::world::EPOCH_MILLIS;

fn down(op: StoreOp, err: StoreError) -> Op {
    Op::StoreFault {
        target: Target::Remote,
        op,
        ahead: 0,
        shape: FaultShape::Rate {
            per_mille: 1000,
            err,
        },
    }
}

const fn timeout(op: StoreOp) -> StoreError {
    StoreError::Transient {
        op,
        kind: ErrorKind::TimedOut,
    }
}

fn commit() -> Op {
    Op::Commit {
        pages: 2,
        grow: false,
    }
}

fn ticks(n: usize) -> impl Iterator<Item = Op> {
    std::iter::repeat_n(Op::Tick, n)
}

fn run(ops: &[Op]) -> RunReport {
    run_with(ops, &Opts::default())
}

/// A run whose store refusal is expected: a task it degrades is not a bug.
fn run_refused(ops: &[Op]) -> RunReport {
    run_with(
        ops,
        &Opts {
            allow_stop: true,
            ..Opts::default()
        },
    )
}

fn run_with(ops: &[Op], opts: &Opts) -> RunReport {
    if std::env::var_os("LSR_FAILSTOP_TRACE").is_some() {
        let traced = Opts {
            trace: true,
            ..opts.clone()
        };
        if let Ok(report) = run_ops(Seed::new(0x115), ops, &traced) {
            eprintln!("{}", report.trace.join("\n"));
        }
    }
    match run_ops(Seed::new(0x115), ops, opts) {
        Ok(report) => report,
        Err(failure) => panic!("{}\n{}", failure.violation, failure.message(failure.steps)),
    }
}

/// The first trip of a run, with its time from the run's start.
fn first_trip(report: &RunReport) -> Option<(i64, Trip)> {
    report
        .trips
        .iter()
        .find_map(|(at, trip)| trip.map(|trip| (at.unix_millis().saturating_sub(EPOCH), trip)))
}

/// A store down for twice the old age bound trips nothing: the commit waits, and the health
/// handle reports the lag.
#[test]
fn a_store_down_for_a_long_time_never_trips() {
    let mut ops = vec![down(StoreOp::Upload, timeout(StoreOp::Upload)), commit()];
    ops.extend(ticks(60));
    ops.push(Op::Heal);
    ops.extend(ticks(60));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// A blip, a few minutes of timeouts, never trips.
#[test]
fn a_short_outage_never_trips() {
    let mut ops = vec![down(StoreOp::Upload, timeout(StoreOp::Upload)), commit()];
    ops.extend(ticks(8));
    ops.push(Op::Heal);
    ops.extend(ticks(40));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// Throttling with a long `retry_after`, healed inside the bound, never trips.
#[test]
fn throttling_inside_the_bound_never_trips() {
    let throttled = StoreError::Throttled {
        op: StoreOp::Upload,
        retry_after: Some(Duration::from_secs(120)),
    };
    let mut ops = vec![down(StoreOp::Upload, throttled), commit()];
    ops.extend(ticks(3));
    ops.push(Op::Heal);
    ops.extend(ticks(40));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// Timeouts at boot with nothing unreplicated yet start: no trip.
#[test]
fn a_store_down_at_boot_does_not_trip() {
    let mut ops = vec![down(StoreOp::List, timeout(StoreOp::List))];
    ops.extend(ticks(6));
    ops.push(Op::Heal);
    ops.extend(ticks(20));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// A refusal before the first listing trips, and the first listing releases it by itself.
#[test]
fn a_refusal_at_boot_holds_until_it_heals() {
    let denied = StoreError::Denied {
        op: StoreOp::List,
        denial: lsr_core::Denial::said("denied"),
    };
    let mut ops = vec![down(StoreOp::List, denied)];
    ops.extend(ticks(4));
    ops.push(Op::Heal);
    ops.extend(ticks(20));
    let report = run_refused(&ops);
    assert_eq!(
        first_trip(&report).map(|(_, trip)| trip),
        Some(Trip::RefusedAtStart),
        "{:?}",
        report.trips
    );
    assert_eq!(report.trips.last().map(|(_, trip)| *trip), Some(None));
}

/// The boot's sweep of open uploads is best effort: a replica whose policy refuses it (Go's
/// published S3 policy does) still lists, so the start is judged, nothing trips, and the
/// replica holds every commit.
#[test]
fn a_refused_scratch_sweep_never_holds_the_boot() {
    let denied = StoreError::Denied {
        op: StoreOp::Upload,
        denial: lsr_core::Denial::said("denied"),
    };
    let mut ops = vec![Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead: 0,
        shape: FaultShape::Scratch(denied),
    }];
    ops.extend(ticks(4));
    ops.push(commit());
    ops.extend(ticks(20));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// A refusal after the first listing, healed inside the bound, never trips.
#[test]
fn a_refusal_after_the_first_listing_inside_the_bound_never_trips() {
    let denied = StoreError::Denied {
        op: StoreOp::Upload,
        denial: lsr_core::Denial::said("denied"),
    };
    let mut ops: Vec<Op> = ticks(4).collect();
    ops.extend([down(StoreOp::Upload, denied), commit()]);
    ops.extend(ticks(7));
    ops.push(Op::Heal);
    ops.extend(ticks(30));
    let report = run_refused(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// Clock steps either way with a healthy store never trip: a step forward is found by the
/// probe, which succeeds.
#[test]
fn clock_steps_never_trip() {
    let mut ops: Vec<Op> = ticks(4).collect();
    ops.extend([commit(), Op::ClockJump(3_600_000), Op::Tick, commit()]);
    ops.extend(ticks(10));
    ops.extend([commit(), Op::ClockJump(-3_600_000), Op::Tick, commit()]);
    ops.extend(ticks(10));
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}

/// Restarts, crashes and power losses with an honest disk and a healthy store never trip.
#[test]
fn restarts_never_trip() {
    let mut ops: Vec<Op> = ticks(4).collect();
    for _ in 0..4 {
        ops.extend([commit(), Op::Tick, Op::Restart, commit(), Op::PowerLoss]);
        ops.extend(ticks(6));
    }
    let report = run(&ops);
    assert_eq!(first_trip(&report), None, "{:?}", report.trips);
}
