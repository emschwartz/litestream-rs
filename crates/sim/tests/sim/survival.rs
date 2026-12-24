//! Restores judged while a fault still holds (`Op::Hold`), not only after it heals.
//!
//! Every hold judges the replica in the middle of its ticks and at their end, before the fault
//! is lifted: both judges over the raw replica, and, for the faults a restore itself meets,
//! restores made through the fault, each held to the raw replica's answer (see
//! `crates/sim/src/run/hold.rs`).
//!
//! The campaign's budget, registered before its first run, in the commit that added this file:
//!
//! | configuration | seeds | steps | judges |
//! |---|---|---|---|
//! | the default mix with holds at 40 in a thousand steps | 1..=2000 | 300 | both, every failure listed |
//! | each seed's swarm mix (`Weights::swarm`) with holds at no less than 20 in a thousand | 1..=2000 | 300 | both, every failure listed |
//!
//! Each failure is triaged as an engine defect, a checker defect, or the fault's own doing, and
//! the counts are reported with the change. The budget does not grow after a result is seen.
//! A failure prints its replay line; replay it under the campaign's mix with `LSR_SIM_DEFAULT=1
//! LSR_SIM_HOLD=40` (the default mix) or `LSR_SIM_SWARM=1 LSR_SIM_HOLD=20` (the swarm) set.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test code: an overflow panic is a test failure, which is what a test wants"
)]

use lsr_sim::generate::WalOp;
use lsr_sim::run::run_ops;
use lsr_sim::{Hold, Op, Opts, RunReport, Seed, Weights, run};

const STEPS: u32 = 300;

/// A written history: the app commits and the engine uploads, then `hold` lasts six ticks with
/// commits under it, then the run heals and settles.
fn under(hold: Hold) -> Vec<Op> {
    under_for(hold, 6)
}

/// [`under`], with the hold lasting `ticks` ticks.
fn under_for(hold: Hold, ticks: u8) -> Vec<Op> {
    let mut ops = Vec::new();
    for _ in 0..6 {
        ops.push(Op::Commit {
            pages: 2,
            grow: true,
        });
        ops.push(Op::Tick);
        ops.push(Op::Tick);
    }
    ops.push(Op::Hold { hold, ticks });
    for _ in 0..6 {
        ops.push(Op::Commit {
            pages: 1,
            grow: false,
        });
        ops.push(Op::Tick);
    }
    ops.push(Op::Restore);
    ops
}

fn held(hold: Hold) -> RunReport {
    match run_ops(Seed::new(7), &under(hold), &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{hold:?}: {failure}"),
    }
}

/// The key a hold's reach is counted under.
fn key(hold: Hold) -> String {
    match hold {
        Hold::StoreDown(op) => format!("hold.store_down.{op:?}"),
        Hold::CredentialsRevoked => "hold.CredentialsRevoked".into(),
        Hold::DiskFull => "hold.DiskFull".into(),
        Hold::LyingReads => "hold.LyingReads".into(),
        Hold::ReadersHeld => "hold.ReadersHeld".into(),
        Hold::Wal(op) => {
            let name = format!("{op:?}");
            let name = name.split('(').next().unwrap_or_default().to_owned();
            format!("hold.wal.{name}")
        }
        Hold::LyingDisk => "hold.LyingDisk".into(),
        Hold::StoreDownAll => "hold.StoreDownAll".into(),
        Hold::SecondWriter => "hold.SecondWriter".into(),
        Hold::Hang(op) => format!("hold.hang.{op:?}"),
        Hold::SlowStaging(_) => "hold.SlowStaging".into(),
    }
}

#[test]
fn a_store_down_for_each_operation_leaves_restorable_files_and_restores_fail_cleanly() {
    for op in [
        lsr_core::StoreOp::List,
        lsr_core::StoreOp::Read,
        lsr_core::StoreOp::Upload,
        lsr_core::StoreOp::Delete,
    ] {
        let hold = Hold::StoreDown(op);
        let report = held(hold);
        assert_eq!(report.reach.get(&format!("{}.judged", key(hold))), 2);
    }
}

#[test]
fn revoked_credentials_degrade_and_restores_meanwhile_are_refused_or_exact() {
    let hold = Hold::CredentialsRevoked;
    let report = held(hold);
    assert_eq!(report.reach.get(&format!("{}.judged", key(hold))), 2);
    assert!(report.reach.get("degraded.StoreDenied") > 0);
    assert!(report.reach.get(&format!("{}.refused", key(hold))) > 0);
}

#[test]
fn a_full_staging_disk_leaves_the_replica_restorable_while_it_lasts() {
    let report = held(Hold::DiskFull);
    assert_eq!(report.reach.get("hold.DiskFull.judged"), 2);
    // ENOSPC on staging is a full disk, not unnamed local I/O.
    assert!(report.reach.get("retrying.LocalDiskFull") > 0);
    assert_eq!(report.reach.get("retrying.LocalIo"), 0);
}

#[test]
fn a_restore_whose_reads_return_other_bytes_fails_and_never_publishes() {
    let report = held(Hold::LyingReads);
    assert_eq!(report.reach.get("hold.LyingReads.judged"), 2);
    assert_eq!(report.reach.get("hold.LyingReads.same"), 0);
    assert!(report.reach.get("hold.LyingReads.refused") > 0);
}

/// The boot has no staged copy, so it reads the replica's newest file from its header, the byte
/// the hold damages. A boot that holds a copy reads only the file's last bytes.
#[test]
fn an_engine_booting_through_lying_reads_leaves_the_replica_restorable() {
    let mut ops = under(Hold::LyingReads);
    let at = ops
        .iter()
        .position(|op| matches!(op, Op::Hold { .. }))
        .unwrap();
    ops.insert(at, Op::EnvFault(lsr_sim::EnvFault::WipeStaging));
    let report = match run_ops(Seed::new(7), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_eq!(report.reach.get("hold.LyingReads.judged"), 2);
    // The boot's own reads of the replica met the fault.
    assert!(report.reach.get("hold.LyingReads.engine_reads_flipped") > 0);
}

/// The prefix holds 512-byte pages, the app vacuums to 2048, the
/// operator removes another writer's level-0 file after it was compacted upward, and the
/// engine boots while every read of the replica lies. The boot read the newest file's header,
/// could not decode it, took that as no page size at all, and snapshotted 2048-byte pages onto
/// the prefix; restores of the next transaction stopped on the change.
#[test]
fn a_boot_whose_replica_reads_lie_never_writes_a_new_page_size() {
    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::{EnvFault, FaultShape, Target};
    let seed = Seed::new(0x13);
    let ops = [
        Op::Shutdown,
        Op::Vacuum {
            page_size: lsr_ltx::PageSize::new(2048),
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 11,
        },
        Op::Shutdown,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 1,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Read,
                kind: std::io::ErrorKind::ConnectionReset,
            }),
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 2,
        },
        Op::EnvFault(EnvFault::DeleteWal),
        Op::SecondWriter { ticks: 7 },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 9,
        },
    ];
    let opts = Opts {
        drawn: true,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(seed, &ops, &opts) {
        panic!("{failure}");
    }
}

/// Health tells the truth about a halt: an outage that keeps every upload from landing, held
/// long enough for the engine to retry past its stall threshold, leaves a task degraded at
/// its end (oracle `HealthBlind` otherwise), for the replica store refusing uploads and for a
/// full staging disk.
#[test]
fn a_halt_long_enough_to_stall_is_reported_degraded() {
    for hold in [
        Hold::StoreDown(lsr_core::StoreOp::Upload),
        Hold::DiskFull,
        Hold::CredentialsRevoked,
    ] {
        let report = match run_ops(Seed::new(7), &under_for(hold, 40), &Opts::default()) {
            Ok(report) => report,
            Err(failure) => panic!("{hold:?}: {failure}"),
        };
        assert_eq!(
            report.reach.get(&format!("{}.halted", key(hold))),
            1,
            "{hold:?}: the hold never halted replication long enough to judge health"
        );
    }
}

/// A halt is judged by the calls the hold's own fault failed, never by the retries of another
/// fault: here an upload hang fails seven uploads in its 32 ticks (fewer than the engine's stall
/// threshold of eight in a row), while a staging fault at a rate fails the sync task nine more
/// times between its successes. No task failed eight in a row, so no task is stalled and health
/// owes nothing; counting every announced retry (16) took that for a silent halt
/// (`HealthBlind`, shrunk from swarm seed 0x43631d7baa7a20e1).
#[test]
fn retries_of_another_fault_do_not_count_against_a_hold() {
    use std::io::ErrorKind;

    use lsr_core::{StoreError, StoreOp};
    use lsr_sim::run::Condition;
    use lsr_sim::{FaultShape, Target};

    let ops = [
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Hang,
        },
        Op::Shutdown,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Rate {
                per_mille: 95,
                err: StoreError::Transient {
                    op: StoreOp::Upload,
                    kind: ErrorKind::ConnectionReset,
                },
            },
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 2,
        },
        Op::OtherProcessReader { begin: true },
        Op::Hold {
            hold: Hold::Hang(StoreOp::Upload),
            ticks: 32,
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        staging_fs: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Retry,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(4),
        slice_bytes: std::num::NonZeroU64::new(256),
        remote_parts: lsr_sim::remote::Parts::new(256, 1),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4314, 21570], 86280, 107753, None, 4194)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        restore_polls: 2,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x4363_1d7b_aa7a_20e1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    let stall = u64::from(lsr_core::STALLED_AFTER.get());
    assert!(
        report.reach.get("event.Retrying") > 2 * stall,
        "the engine announced fewer retries than the old count needed: the scenario no longer \
         holds the shape it pins"
    );
    assert_eq!(report.reach.get("hold.hang.Upload.halted"), 0);
    assert_eq!(report.reach.get("hold.hang.Upload.judged"), 2);
}

/// A halt is owed a report by one task's failures, never by retries spread over tasks: here an
/// upload hang fails the upload task 7 times in its 42 ticks (one short of its stall) and a
/// maintenance job's upload once, and a wait a maintenance level keeps never stalls. No task
/// failed 8 times in a row, so health owes nothing; counting the hold's retries over every task
/// (8) took that for a silent halt (`HealthBlind`, shrunk from swarm seed 0x40039832a695d013).
#[test]
fn a_hold_s_retries_on_two_tasks_do_not_add_up_to_a_stall() {
    use lsr_core::StoreOp;
    use lsr_sim::generate::{AppAt, AppOp};
    use lsr_sim::sqlite::CrashKind;

    let ops = [
        Op::Spill,
        Op::OtherConnectionCommit { pages: 4 },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 0,
        },
        Op::OtherConnectionCommit { pages: 2 },
        Op::Crash(CrashKind::Process),
        Op::Vacuum { page_size: None },
        Op::Shutdown,
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 0,
        },
        Op::OtherConnectionCommit { pages: 3 },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 5,
        },
        Op::Tick,
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 4,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 6,
        },
        Op::CommitInTick { pages: 0 },
        Op::OtherConnectionCommit { pages: 2 },
        Op::OtherProcessReader { begin: true },
        Op::Vacuum { page_size: None },
        Op::CommitInTick { pages: 0 },
        Op::Shutdown,
        Op::Shutdown,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 2,
                grow: false,
            },
        },
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 4,
        },
        Op::Shutdown,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Spill { pages: 1 },
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 1,
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 4,
        },
        Op::Vacuum { page_size: None },
        Op::Crash(CrashKind::Process),
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Delete),
            ticks: 10,
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 5,
        },
        Op::Tick,
        Op::Hold {
            hold: Hold::Hang(StoreOp::Upload),
            ticks: 42,
        },
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Busy,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(8),
        slice_bytes: std::num::NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4003, 20015, 60045], 120090, 141544, None, 2350)
                .expect("a drawn ladder"),
        ),
        restore_polls: 3,
        ..Opts::default()
    };

    let report = match run_ops(Seed::new(432), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // The shape this pins: the upload task one failure short of its stall, and one failure a
    // maintenance level waits out.
    assert_eq!(
        report.reach.get("failed.task.Upload"),
        7,
        "the upload task's failures"
    );
    assert_eq!(report.reach.get("retrying.level"), 1, "the level's retries");
    assert_eq!(report.reach.get("hold.hang.Upload.halted"), 0);
    assert_eq!(report.reach.get("hold.hang.Upload.judged"), 2);
}

#[test]
fn readers_holding_the_wal_leave_the_replica_restorable_while_they_hold() {
    let report = held(Hold::ReadersHeld);
    assert_eq!(report.reach.get("hold.ReadersHeld.judged"), 2);
}

#[test]
fn wal_damage_leaves_the_replica_restorable_while_it_lasts() {
    for op in [
        WalOp::FlipLastFrameBit,
        WalOp::TearHeader,
        WalOp::TruncateAtFrame(1),
    ] {
        let hold = Hold::Wal(op);
        let report = held(hold);
        assert_eq!(
            report.reach.get(&format!("{}.judged", key(hold))),
            2,
            "{op:?}"
        );
    }
}

#[test]
fn a_store_down_for_every_operation_at_once_leaves_restorable_files() {
    let report = held(Hold::StoreDownAll);
    assert_eq!(report.reach.get("hold.StoreDownAll.judged"), 2);
}

/// The WAL regrown under the engine, judged while the regrowth stands (the plain WAL damage
/// operations judge only after it is healed).
#[test]
fn a_regrown_wal_leaves_the_replica_restorable_while_it_lasts() {
    for op in [
        WalOp::RegrowSameSalts(7),
        WalOp::RegrowWithoutCommitMarks(7),
    ] {
        let hold = Hold::Wal(op);
        let report = held(hold);
        assert_eq!(
            report.reach.get(&format!("{}.judged", key(hold))),
            2,
            "{op:?}"
        );
    }
}

/// Another writer's file past the engine's position, judged while it stands.
#[test]
fn a_second_writer_s_file_leaves_the_replica_restorable_while_it_stands() {
    let report = held(Hold::SecondWriter);
    assert_eq!(report.reach.get("remote.second_writer"), 1);
    assert_eq!(report.reach.get("hold.SecondWriter.judged"), 2);
}

#[test]
fn a_power_loss_on_a_lying_disk_leaves_the_replica_restorable_while_it_lies() {
    let report = held(Hold::LyingDisk);
    assert_eq!(report.reach.get("hold.LyingDisk.judged"), 2);
    assert_eq!(report.reach.get("hold.lying_disk.power_lost"), 1);
}

/// Drawn holds, in the gate: a few seeds of the default mix with holds on, and every hold the
/// generator can draw is drawn and judged at least once over them.
#[test]
fn drawn_holds_are_judged_while_they_hold() {
    let weights = Weights {
        hold: 60,
        ..Weights::default()
    };
    let mut judged = std::collections::BTreeMap::new();
    for n in 1..=8 {
        let seed = Seed::new(n);
        match run(seed, STEPS, &weights) {
            Ok(report) => {
                for (name, count) in report.reach.iter() {
                    if name.starts_with("hold.") && name.ends_with(".judged") {
                        *judged.entry(name.to_owned()).or_insert(0) += count;
                    }
                }
            }
            Err(failure) => panic!("{failure}"),
        }
    }
    assert!(judged.len() >= 6, "too few holds drawn: {judged:?}");
}

/// Runs `seeds` from `base` under `mix`, printing each failure and what each hold reached;
/// the number of failures.
fn campaign(base: u64, seeds: u64, mix: impl Fn(Seed) -> Weights) -> usize {
    let mut failed = 0;
    let mut reached = std::collections::BTreeMap::<String, u64>::new();
    for n in base..base + seeds {
        let seed = Seed::new(n);
        let weights = mix(seed);
        match run(seed, STEPS, &weights) {
            Ok(report) => {
                for (name, count) in report.reach.iter() {
                    if name.starts_with("hold.") {
                        *reached.entry(name.to_owned()).or_insert(0) += count;
                    }
                }
            }
            Err(failure) => {
                failed += 1;
                println!(
                    "survival FAIL {}: {failure}",
                    weights.replay_line(seed, Some(failure.steps))
                );
            }
        }
    }
    let judged: u64 = reached
        .iter()
        .filter(|(name, _)| name.ends_with(".judged"))
        .map(|(_, count)| count)
        .sum();
    println!("survival: {seeds} seeds from {base}, {failed} failed, {judged} held judgments");
    for (name, count) in &reached {
        println!("survival reach {name} {count}");
    }
    failed
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map_or(default, |v| v.parse().expect("a number"))
}

/// The registered campaign over the default mix: `LSR_SIM_BASE_SEED` (1) and `LSR_SIM_SEEDS`
/// (2000) shard it.
#[test]
#[ignore = "a campaign; run by hand"]
fn survival_campaign_default_mix() {
    let failed = campaign(
        env("LSR_SIM_BASE_SEED", 1),
        env("LSR_SIM_SEEDS", 2000),
        |_| Weights {
            hold: 40,
            ..Weights::default()
        },
    );
    assert_eq!(failed, 0);
}

/// The registered campaign over each seed's swarm mix.
#[test]
#[ignore = "a campaign; run by hand"]
fn survival_campaign_swarm() {
    let failed = campaign(
        env("LSR_SIM_BASE_SEED", 1),
        env("LSR_SIM_SEEDS", 2000),
        |seed| {
            let mut weights = Weights::swarm(seed);
            weights.hold = weights.hold.max(20);
            weights
        },
    );
    assert_eq!(failed, 0);
}
