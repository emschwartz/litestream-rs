//! The store is down across a restart, and the application commits throughout
//! (`docs/decisions/D220.md`): once boot attempts have failed for the bound, the engine stages
//! and checkpoints from local state, so the WAL stays short, and the boot that at last lists
//! the replica judges it as any boot does. One scenario for the store coming back as it was,
//! and one each for it coming back with another writer's file, rolled back, refusing, and
//! with the WAL damaged since the course staged from it; and one for a course that runs its own
//! TRUNCATE.

use lsr_core::{CheckpointMode, Event, StopCause, StoreError, StoreOp};

use super::{EventMatch, Expect, FIRST, SETTLE, Scenario, build, commit, ticks};
use crate::generate::{Op, RemoteOp, Target, WalOp};
use crate::run::{RunReport, Seen};
use crate::store::FaultShape;

/// Rounds of one commit and one tick the application runs while the store is down.
const ROUNDS: u32 = 40;

/// The most frames the WAL may ever hold in [`store_down_across_a_restart`]: the engine's
/// TRUNCATE threshold in these runs (`crate::run`), which the PASSIVE checkpoints of a local
/// course keep the WAL under. The application writes about `3 * ROUNDS` frames meanwhile.
pub const OUTAGE_WAL_FRAMES: u32 = 32;

const LOCAL_COURSE: &str = "boot.local_course";

const OPS: [StoreOp; 4] = [
    StoreOp::List,
    StoreOp::Read,
    StoreOp::Upload,
    StoreOp::Delete,
];

fn failing(op: StoreOp, err: StoreError) -> Op {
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

fn store_down() -> Vec<Op> {
    OPS.into_iter()
        .map(|op| {
            let err = StoreError::Transient {
                op,
                kind: std::io::ErrorKind::TimedOut,
            };
            failing(op, err)
        })
        .collect()
}

fn restarted_while_down() -> Vec<Op> {
    restarted_while_down_for(ROUNDS)
}

/// [`restarted_while_down`] with `rounds` commits after the restart.
fn restarted_while_down_for(rounds: u32) -> Vec<Op> {
    let mut ops = vec![commit(3, false)];
    ops.extend(ticks(FIRST));
    ops.extend(store_down());
    ops.extend([commit(2, false), Op::Tick, commit(2, false), Op::Tick]);
    ops.push(Op::Restart);
    for _ in 0..rounds {
        ops.extend([commit(2, false), Op::Tick]);
    }
    ops
}

/// The store is down across a restart and through `ROUNDS` commits after it, then answers.
/// The engine stages every commit and checkpoints while it is down, so the WAL never holds
/// more than [`OUTAGE_WAL_FRAMES`] frames; the boot that lists the replica continues with no
/// snapshot, and the replica restores every commit.
#[must_use]
pub fn store_down_across_a_restart() -> Scenario {
    let mut s = build(
        "store_down_across_a_restart",
        vec![
            restarted_while_down(),
            vec![Op::Heal],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Checkpointed(CheckpointMode::Passive)),
            Expect::Event(EventMatch::Booted(None)),
            Expect::Oracle,
        ],
    );
    s.check = Some(short_wal_and_no_snapshot);
    s
}

fn while_down(report: &RunReport) -> Result<&[Seen], String> {
    let seen = &report.seen;
    let down = seen
        .iter()
        .position(|seen| matches!(seen, Seen::Event(Event::Retrying { .. })))
        .ok_or("no call on the replica ever failed")?;
    let after = seen.get(down..).unwrap_or_default();
    let back = after
        .iter()
        .position(|seen| matches!(seen, Seen::Event(Event::Booted { .. })) || stop(seen))
        .unwrap_or(after.len());
    Ok(after.get(..back).unwrap_or_default())
}

const fn stop(seen: &Seen) -> bool {
    matches!(seen, Seen::Stop(_))
}

/// While the store was down the engine ran on a local course, staged files and checkpointed,
/// and sent nothing.
fn ran_from_local_state(report: &RunReport) -> Result<(), String> {
    if report.reach.get(LOCAL_COURSE) == 0 {
        return Err("the engine never staged before it booted".to_owned());
    }
    let down = while_down(report)?;
    let staged: u32 = down
        .iter()
        .map(|seen| match seen {
            Seen::Event(Event::Synced { files }) => *files,
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => 0,
        })
        .sum();
    if staged < ROUNDS / 2 {
        return Err(format!("{staged} files staged while the store was down"));
    }
    let checkpoints = down
        .iter()
        .filter(|seen| matches!(seen, Seen::Event(Event::Checkpointed { .. })))
        .count();
    if checkpoints < 2 {
        return Err(format!(
            "{checkpoints} checkpoints while the store was down"
        ));
    }
    let sent = down.iter().any(|seen| {
        matches!(
            seen,
            Seen::Event(Event::Uploaded(_) | Event::Maintained { .. }) | Seen::Snapshot(_)
        )
    });
    if sent {
        return Err(
            "the engine wrote to the replica, or took a snapshot, before a boot".to_owned(),
        );
    }
    Ok(())
}

fn short_wal_and_no_snapshot(report: &RunReport) -> Result<(), String> {
    if report.max_wal_frames > OUTAGE_WAL_FRAMES {
        return Err(format!(
            "the WAL grew to {} frames, past {OUTAGE_WAL_FRAMES}",
            report.max_wal_frames
        ));
    }
    ran_from_local_state(report)
}

/// The WAL is truncated and regrown under its old salts while the store is still down,
/// after a local course staged from it, and then the store answers. The course's files were
/// cut from the WAL as it was, each from frames that were durable then. They no longer match
/// the WAL, and the boot takes a snapshot, which the damage forces.
#[must_use]
pub fn store_returns_after_the_wal_was_regrown() -> Scenario {
    wal_damaged_as_the_store_returns(
        "store_returns_after_the_wal_was_regrown",
        WalOp::RegrowSameSalts(7),
    )
}

/// The WAL's header is torn as the store answers, and a later boot takes the snapshot the
/// torn header forces.
#[must_use]
pub fn store_returns_after_the_wal_lost_its_header() -> Scenario {
    wal_damaged_as_the_store_returns(
        "store_returns_after_the_wal_lost_its_header",
        WalOp::TearHeader,
    )
}

fn wal_damaged_as_the_store_returns(name: &'static str, damage: WalOp) -> Scenario {
    let mut ops = restarted_while_down();
    ops.push(Op::Heal);
    ops.push(Op::WalDamage {
        op: damage,
        ticks: 7,
    });
    let mut s = build(
        name,
        vec![ops, ticks(SETTLE), vec![Op::Restore]],
        vec![Expect::Oracle],
    );
    s.check = Some(ran_from_local_state);
    s
}

/// A reader in another process holds the WAL through the first rounds of an outage after a
/// restart, so the course's PASSIVE checkpoints cannot restart it and it passes the TRUNCATE
/// threshold; the reader ends, and the course's TRUNCATE empties the WAL and follows it into
/// the new generation without a snapshot, as a booted engine's does (docs/decisions/D263.md):
/// the course goes on.
#[must_use]
pub fn store_down_and_the_course_truncates() -> Scenario {
    let mut ops = vec![commit(3, false)];
    ops.extend(ticks(FIRST));
    ops.extend(store_down());
    ops.extend([commit(2, false), Op::Tick, commit(2, false), Op::Tick]);
    ops.push(Op::Restart);
    for round in 0..ROUNDS {
        if round == 8 {
            ops.push(Op::OtherProcessReader { begin: true });
        }
        if round == 30 {
            ops.push(Op::OtherProcessReader { begin: false });
        }
        ops.extend([commit(2, false), Op::Tick]);
    }
    let mut s = build(
        "store_down_and_the_course_truncates",
        vec![ops, vec![Op::Heal], ticks(SETTLE), vec![Op::Restore]],
        vec![
            Expect::Event(EventMatch::Checkpointed(CheckpointMode::Truncate)),
            Expect::Oracle,
        ],
    );
    s.check = Some(|report| {
        let truncated = while_down(report)?.iter().any(|seen| {
            matches!(
                seen,
                Seen::Event(Event::Checkpointed {
                    mode: CheckpointMode::Truncate,
                    busy: false
                })
            )
        });
        if !truncated {
            return Err("no TRUNCATE finished while the store was down".to_owned());
        }
        Ok(())
    });
    s
}

/// The store comes back with another writer's file where this engine's first staged file
/// would go: the boot refuses it as a boot from nothing does, with nothing staged during
/// the outage sent; once the operator removes the file and restarts, the engine replicates.
#[must_use]
pub fn store_returns_with_another_writers_file() -> Scenario {
    let mut s = build(
        "store_returns_with_another_writers_file",
        vec![
            restarted_while_down(),
            vec![Op::Remote(RemoteOp::PutUnrecognized), Op::Heal],
            ticks(SETTLE),
            vec![
                Op::Remote(RemoteOp::RemoveUnrecognized),
                Op::Restart,
                commit(1, false),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle],
    );
    s.check = Some(|report| {
        ran_from_local_state(report)?;
        super::refused_until_removed(report)
    });
    s
}

fn restarted_while_down_past_two_files() -> Vec<Op> {
    let mut ops = vec![commit(3, false)];
    ops.extend(ticks(FIRST));
    ops.extend([commit(2, false), Op::Tick, Op::Tick]);
    ops.extend(restarted_while_down().into_iter().skip(1 + FIRST));
    ops
}

/// The bucket rolls back by one transaction while the store is down. Staging still holds
/// the file after the replica's new newest, so the boot continues and sends the staged
/// files again: no snapshot, and the replica restores every commit.
#[must_use]
pub fn store_returns_rolled_back() -> Scenario {
    let mut s = build(
        "store_returns_rolled_back",
        vec![
            restarted_while_down_past_two_files(),
            vec![Op::Remote(RemoteOp::RollBack), Op::Heal],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Event(EventMatch::Booted(None)), Expect::Oracle],
    );
    s.check = Some(ran_from_local_state);
    s
}

/// The store comes back refusing the credentials, and the application goes on committing.
/// The engine keeps staging and checkpointing from local state and reports the refusal;
/// when the refusal ends, the boot continues with no snapshot.
#[must_use]
pub fn store_returns_refusing() -> Scenario {
    let refusing = OPS.into_iter().map(|op| {
        let err = StoreError::Denied {
            op,
            denial: lsr_core::Denial::said("denied"),
        };
        failing(op, err)
    });
    let mut ops = restarted_while_down();
    ops.push(Op::Heal);
    ops.extend(refusing);
    for _ in 0..ROUNDS {
        ops.extend([commit(2, false), Op::Tick]);
    }
    let mut s = build(
        "store_returns_refusing",
        vec![ops, vec![Op::Heal], ticks(SETTLE), vec![Op::Restore]],
        vec![
            Expect::Stopped(StopCause::StoreDenied),
            Expect::Event(EventMatch::Booted(None)),
            Expect::Oracle,
        ],
    );
    s.check = Some(short_wal_and_no_snapshot);
    s
}

/// The course begins behind the replica (docs/decisions/D604.md): the replica holds a
/// transaction past staging's newest file because an outside step deleted that file, and the
/// engine restarts while the store is down and stages the course at level 0 over transaction
/// ids the replica already holds. The boot that lists the replica finds files above staging
/// that nothing vouches for and stops for another writer, as for any staged files (BOOT-28);
/// the course's files are not hidden in a slot of their own.
#[must_use]
pub fn store_returns_after_a_course_began_behind_the_replica() -> Scenario {
    let mut ops = vec![commit(3, false)];
    ops.extend(ticks(FIRST));
    ops.extend([commit(2, false), Op::Tick, Op::Tick]);
    ops.extend(store_down());
    ops.push(Op::StagingDamage(crate::generate::MetaOp::DeleteNewest));
    for _ in 0..ROUNDS {
        ops.extend([commit(2, false), Op::Tick]);
    }
    let mut s = build(
        "store_returns_after_a_course_began_behind_the_replica",
        vec![ops, vec![Op::Heal], ticks(SETTLE)],
        vec![Expect::Stopped(StopCause::OtherWriter)],
    );
    s.check = Some(course_then_other_writer_stop);
    s
}

/// A course staged while the store was down, and the engine stopped for another writer only
/// after it, at the boot that listed the replica (the run then resolves the stop as for any).
fn course_then_other_writer_stop(report: &RunReport) -> Result<(), String> {
    if report.reach.get(LOCAL_COURSE) == 0 {
        return Err("no course began".to_owned());
    }
    let course = report
        .seen
        .iter()
        .position(|seen| matches!(seen, Seen::Event(Event::Synced { .. })))
        .ok_or("the course staged nothing")?;
    let stop = report
        .seen
        .iter()
        .position(|seen| matches!(seen, Seen::Stop(StopCause::OtherWriter)))
        .ok_or("the engine never stopped for another writer")?;
    if stop < course {
        return Err("the stop came before the course staged".to_owned());
    }
    Ok(())
}
