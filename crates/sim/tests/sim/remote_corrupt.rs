//! A short object the store kept stands on the replica, and the permanent-fault tail judges
//! maintenance's report of it as true, not as a bug.

use std::io::ErrorKind;

use lsr_core::{DegradedCause, Event, SourceError, SourceOp, StoreOp, Task};
use lsr_sim::generate::WalOp;
use lsr_sim::run::{Condition, Seen, run_ops};
use lsr_sim::{AfterRestart, ClockLaw, EnvFault, FaultShape, Hold, Op, Opts, Seed, Target};

/// A replace (the store has no conditional writes) of level-0 file 2 stores 659 bytes of its
/// 660. The engine must not delete it (the key may hold an acknowledged object), a kill and a
/// lying disk take the staged copy it would write again, and later files stand above the short
/// one. Maintenance reads it when it merges and degrades on `RemoteCorrupt`: true, since the
/// replica does not restore until a snapshot covers the key. The tail's table lists conditions
/// the run imposes, and believed no other cause could degrade a task.
#[test]
fn a_short_object_left_on_the_replica_is_reported_as_remote_corrupt_in_the_permanent_tail() {
    let ops = [
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 9,
        },
        Op::Pause { read: 8, millis: 0 },
        Op::SecondWriter { ticks: 2 },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::SecondWriter { ticks: 1 },
        Op::SecondWriter { ticks: 2 },
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Redo,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(2),
        remote_parts: lsr_sim::remote::Parts::new(256, 3),
        permanent: vec![Condition::DeletesDenied, Condition::ReadersHeld],
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x33e1b1), &ops, &opts).expect("the run passes");
    // What the excuse rests on: the store's own record of the short object, and the engine saying so.
    assert!(
        !report.remote_damaged.is_empty(),
        "the store left no short object"
    );
    assert!(
        report.seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )),
        "maintenance did not report the short object"
    );
}

/// The same report while a condition halts replication (the disk is full): the corrupted file
/// the store kept stands on the replica, and maintenance, which needs no staging, reads it.
/// The halted phase accepted only its own condition's cause.
#[test]
fn a_corrupted_object_is_reported_as_remote_corrupt_while_the_disk_is_full() {
    let ops = [
        Op::SecondWriter { ticks: 4 },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Open,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Read),
            ticks: 3,
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::EnvFault(EnvFault::Source(
            SourceOp::Len,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::SecondWriter { ticks: 1 },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 1,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 2,
            shape: FaultShape::CorruptPublish,
        },
        Op::SecondWriter { ticks: 1 },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        staging_fs: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Busy,
        clock_law: ClockLaw::EachRead,
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3206, 9618, 48090],
                96180,
                184_026,
                Some(27562),
                3466,
            )
            .expect("a ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        restore_polls: 1,
        record: true,
        ..Opts::default()
    };
    let mut reported = 0;
    for seed in 1..=64 {
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        let said = report.seen.iter().any(|seen| {
            matches!(
                seen,
                Seen::Event(Event::Degraded {
                    task: Task::Maintenance,
                    cause: DegradedCause::RemoteCorrupt,
                    ..
                })
            )
        });
        if said {
            reported += 1;
            // What the excuse rests on: the store's own record of what it damaged.
            assert!(!report.remote_damaged.is_empty(), "seed {seed}: no damage");
        }
    }
    assert!(reported > 0, "maintenance reported the object in no run");
}
