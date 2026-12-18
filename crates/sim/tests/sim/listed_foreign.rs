//! A boot with a brand-new meta directory may build above another writer's files when the local
//! database's counter is not below the replica's (`docs/decisions/D609.md`): the judge holds it
//! to the pages being the replica's, not to the stop.

use std::io::ErrorKind;

use lsr_core::{
    Event, Fault, SnapshotCause, SourceError, SourceOp, StopCause, StoreError, StoreOp,
};
use lsr_ltx::PageSize;
use lsr_sim::generate::{MetaOp, RemoteOp, Target, WalOp};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::{Condition, Seen, run_ops};
use lsr_sim::store::FaultShape;
use lsr_sim::{AfterRestart, CrashKind, EnvFault, Hold, Op, Opts, Seed};

/// Another writer's file stands past nothing the engine staged because its staging was wiped
/// and WAL damage stopped it once, so the supervisor's restart boots with no staged file and no
/// takeover record. The WAL, healed, holds the database the replica's newest file restores to:
/// the boot finds no counter below the replica's and builds above the file. The run's
/// other-writer judge believed any foreign file past the (empty) staging position was a miss.
/// The test also asserts the engine took that path, so the judge's excuse is exercised and not
/// merely never needed.
#[test]
fn a_boot_that_found_no_older_counter_may_build_above_a_foreign_file() {
    let ops = [
        Op::Vacuum {
            page_size: PageSize::new(2048),
        },
        Op::Shutdown,
        Op::Hold {
            hold: Hold::SecondWriter,
            ticks: 1,
        },
        Op::Tick,
        Op::CommitInTick { pages: 0 },
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 0,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::FlipByteOnRead { at: 3857 },
        },
        Op::SecondWriter { ticks: 1 },
    ];
    let opts = Opts {
        kill_after_fault: true,
        record: true,
        ..Opts::default()
    };
    let failed: Vec<String> = (1..=16)
        .filter_map(|n| match run_ops(Seed::new(n), &ops, &opts) {
            Err(failure) => Some(format!("seed {n}: {}", failure.violation)),
            // The engine took the counter path: each of the two writer starts stops it once, and
            // the boot that found no older counter adds no stop of its own before it snapshots.
            Ok(report) => {
                let stops = report
                    .seen
                    .iter()
                    .filter(|seen| matches!(seen, Seen::Stop(StopCause::OtherWriter)))
                    .count();
                let snapshot_after_boot = report
                    .seen
                    .iter()
                    .rposition(|seen| {
                        matches!(
                            seen,
                            Seen::Event(Event::Booted {
                                cause: Some(SnapshotCause::AheadOfReplica { .. })
                            })
                        )
                    })
                    .is_some_and(|at| {
                        report.seen.get(at..).is_some_and(|after| {
                            after.iter().any(|seen| matches!(seen, Seen::Snapshot(_)))
                        })
                    });
                (stops != 2 || !snapshot_after_boot)
                    .then(|| format!("seed {n}: not the counter path ({stops} stops)"))
            }
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// Another writer's file comes up in a listing, and staging fails in the same tick. The engine
/// used to pass the file in that listing: one of its own drops had marked the file's id as its
/// own, though the engine never sent a put for it. It then failed reading staging, and stopped
/// only at the next listing. A drop now marks only ids the engine sent, so the engine stops in
/// the listing's own tick, and no run here needs the judge's excuse for a stop put off
/// (`second_writer.owed_after_local_fault`, docs/decisions/D381.md and D400.md).
#[test]
fn a_staging_failure_after_the_listing_does_not_put_the_stop_off() {
    let mut stopped = 0;
    for seed in 1..=64 {
        let ops = [
            Op::Commit {
                pages: 1,
                grow: true,
            },
            Op::Commit {
                pages: 3,
                grow: false,
            },
            Op::Tick,
            Op::StoreFault {
                target: Target::Staging,
                op: StoreOp::List,
                ahead: 3,
                shape: FaultShape::Rate {
                    per_mille: 83,
                    err: StoreError::Transient {
                        op: StoreOp::List,
                        kind: ErrorKind::ConnectionReset,
                    },
                },
            },
            Op::Tick,
            Op::Tick,
            Op::Tick,
            Op::Tick,
            Op::Tick,
            Op::Commit {
                pages: 1,
                grow: false,
            },
            Op::Tick,
            Op::Commit {
                pages: 1,
                grow: false,
            },
            Op::Meta(MetaOp::FlipNewestByte),
            Op::SecondWriter { ticks: 1 },
            Op::SecondWriter { ticks: 6 },
        ];
        let opts = Opts {
            drawn: true,
            record: true,
            ..Opts::default()
        };
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        assert_eq!(
            report.reach.get("second_writer.owed_after_local_fault"),
            0,
            "seed {seed}: the stop was put off past the listing that showed the file"
        );
        if report
            .seen
            .iter()
            .any(|seen| matches!(seen, Seen::Stop(StopCause::OtherWriter)))
        {
            stopped += 1;
        }
    }
    assert!(stopped > 0, "no run stopped for the other writer");
}

/// A running engine that any listing shows another writer's file past its position stops in that
/// tick. Maintenance lists only the levels it needs, so a judge that waits for a listing of every
/// level never asks. Which turns the other writer puts in is its own draw, so the scenario runs
/// under several seeds, and some must reach the stop.
#[test]
fn another_writers_file_shown_by_any_listing_stops_the_engine() {
    let mut ops = Vec::new();
    for _ in 0..6 {
        ops.push(Op::Commit {
            pages: 2,
            grow: false,
        });
        ops.extend(std::iter::repeat_n(Op::Tick, 4));
    }
    ops.push(Op::ClockJump(60_000));
    // Two ticks past the jump put the next one on the maintenance listing: the other writer's
    // file first shows up in a listing that reads only the levels maintenance needs.
    ops.extend([Op::Tick, Op::Tick]);
    ops.push(Op::SecondWriter { ticks: 8 });
    let mut stops = 0;
    for n in 1..=16 {
        let report = run_ops(Seed::new(n), &ops, &Opts::default())
            .unwrap_or_else(|failure| panic!("seed {n}: {}", failure.violation));
        stops += report.reach.get("stop.OtherWriter");
    }
    assert!(stops > 0, "no run stopped for the other writer");
}

/// Staging is wiped while the engine sends its put of transaction 4, whose answer is lost: the
/// running drop vouches for 4, and another writer then puts its own file at 4. No writer identity
/// tells that file from the engine's own put, so the listing that shows it owes no stop
/// (docs/decisions/D400.md). The run counted only what the engine staged or confirmed as its own
/// and failed the listing; it now also counts the ids this process began a put for, read at the
/// store.
#[test]
fn a_file_at_an_id_the_engine_sent_before_a_drop_is_owed_no_stop() {
    let ops = [
        Op::Hold {
            hold: Hold::SlowStaging(973),
            ticks: 7,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 2,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Read,
                denial: lsr_core::Denial::said("denied"),
            }),
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::SecondWriter { ticks: 7 },
        Op::Meta(MetaOp::DeleteAll),
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 6,
        },
        Op::SecondWriter { ticks: 1 },
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        remote_s3: true,
        latency_tail: true,
        after_restart: AfterRestart::Retry,
        slice_bytes: std::num::NonZeroU64::new(1024),
        ladder: Some(
            Ladder::new(vec![4029, 12087, 60435], 241_740, 363_476, None, 3773)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::RequestsFail(23), Condition::ReadersHeld],
        restore_polls: 1,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x0000_126d_6ded_42f1), &ops, &opts) {
        panic!("{failure}");
    }
}
/// The replica refuses every upload, so the engine stages four commits past what it sent. Then
/// staging is deleted under the running engine, and it drops what it staged. Another writer then
/// puts files past the engine's sent ids. The drop may vouch only for ids the engine sent, so the
/// engine stops by the time a listing shows the writer's file past those. A drop that vouched for every staged id would take the writer's files there as its own,
/// and the run's judge must not excuse them by the drop's own record (docs/decisions/D550.md).
#[test]
fn a_running_drop_vouches_for_no_staged_id_the_engine_never_sent() {
    let mut ops = Vec::new();
    for grow in [true, false] {
        ops.push(Op::Commit { pages: 1, grow });
        ops.extend(std::iter::repeat_n(Op::Tick, 6));
    }
    ops.extend([Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead: 0,
        shape: FaultShape::Rate {
            per_mille: 1000,
            err: StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::ConnectionReset,
            },
        },
    }]);
    for _ in 0..4 {
        ops.push(Op::Commit {
            pages: 1,
            grow: false,
        });
        ops.extend([Op::Tick, Op::Tick]);
    }
    ops.extend([
        Op::Meta(MetaOp::DeleteAll),
        Op::Remote(RemoteOp::GoStart),
        Op::Remote(RemoteOp::GoPut),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Remote(RemoteOp::GoPut),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Remote(RemoteOp::GoPut),
        Op::SecondWriter { ticks: 10 },
    ]);
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let mut stopped = 0;
    for seed in 1..=16 {
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        if report
            .seen
            .iter()
            .any(|seen| matches!(seen, Seen::Stop(StopCause::OtherWriter)))
        {
            stopped += 1;
        }
    }
    assert!(stopped > 0, "no run stopped for the other writer");
}

/// A page read that fails while a restart reads the database's counter is a fault the boot runs
/// again for, never a counter that says nothing. The working folder is wiped while another
/// writer's file stands past it, the engine stops for that writer, and the supervisor's restart
/// meets an I/O error reading the local database. The old boot took the failed read as no
/// evidence and built above the other writer's file with no comparison made; the run failed
/// with "another writer's file past its position, and kept going". Now the boot retries and
/// carries on only on the counter's word (`docs/decisions/D609.md`).
#[test]
fn a_failed_local_read_during_the_counter_check_is_retried() {
    let ops = [
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::CorruptPublish,
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 0,
        },
        Op::EnvFault(EnvFault::DeleteWal),
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 3,
        },
        Op::Crash(CrashKind::Power),
        Op::SecondWriter { ticks: 3 },
        Op::EnvFault(EnvFault::Source(
            SourceOp::ReadPage,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::Meta(MetaOp::DeleteAll),
        Op::SecondWriter { ticks: 1 },
    ];
    let opts = Opts {
        drawn: true,
        kill_after_fault: true,
        record: true,
        ..Opts::default()
    };
    for seed in 1..=16 {
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {}", failure.violation),
        };
        // The failed read reached the boot and was retried, so the test exercises the fault.
        assert!(
            report.seen.iter().any(|seen| matches!(
                seen,
                Seen::Event(Event::Retrying {
                    fault: Fault::LocalIo,
                    ..
                })
            )),
            "seed {seed}: no boot retried a failed local read"
        );
    }
}
