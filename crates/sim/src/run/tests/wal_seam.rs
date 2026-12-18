//! An older put of a level-0 file that lands after a later process reused its id, seen by what a
//! restore then says: the file after it does not continue the WAL where the older one ended, so a
//! restore across the two is refused, never a database no commit made (docs/decisions/D718.md).

use lsr_core::{Level, RestoreError, RestoreTarget, StoreOp};

use super::*;
use crate::FaultShape;
use crate::generate::{EnvFault, HttpFault, HttpShape};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn apply(r: &mut Runner, ops: &[Op]) {
    for op in ops {
        r.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// The level-0 file of `id` is in the replica.
fn held(r: &Runner, id: u64) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| f.key.level() == Level::ZERO && f.key.range().max().get() == id)
}

/// What a restore gives.
#[derive(Debug, PartialEq, Eq)]
enum Gives {
    /// A state some commit made.
    AState,
    /// A database no commit made, with no error.
    Wrong,
    /// The refusal that names this level-0 file and the one before it.
    Seam { at: u64 },
    /// Another error.
    Refused,
}

fn gives(r: &Runner, target: RestoreTarget) -> Gives {
    match crate::history::restored_digest(&r.w.remote_raw, target).unwrap() {
        Ok((digest, _)) if r.w.history.log().find(&digest).is_empty() => Gives::Wrong,
        Ok(_) => Gives::AState,
        Err(RestoreError::File { key, fault })
            if fault.to_string().starts_with("continues the WAL at byte") =>
        {
            Gives::Seam {
                at: key.range().max().get(),
            }
        }
        Err(_) => Gives::Refused,
    }
}

fn to(id: u64) -> RestoreTarget {
    RestoreTarget::Txid(Txid::new(id).unwrap())
}

/// The put of the next id times out, staging is lost, and the next process makes that id again
/// from other changes.
fn reused() -> [Op; 6] {
    [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        commit(),
    ]
}

fn runner(seed: u64, no_create_only: bool, ladder: Option<crate::ladder::Ladder>) -> Runner {
    let opts = Opts {
        remote_s3: true,
        no_create_only,
        allow_stop: true,
        ladder,
        ..Opts::default()
    };
    Runner::configured(Seed::new(seed), &opts)
}

/// A store without create-only writes: the old put replaces the new file, the newest but three.
#[test]
fn without_create_only_writes_latest_is_refused() {
    for seed in [1, 2] {
        let mut r = runner(seed, true, None);
        let mut ops = vec![
            commit(),
            Op::UntilPublished,
            Op::OtherProcessReader { begin: true },
        ];
        ops.extend(reused());
        for _ in 0..3 {
            ops.extend([commit(), Op::UntilPublished]);
        }
        apply(&mut r, &ops);
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
        apply(&mut r, &[Op::LandLate(0)]);
        assert_eq!(
            gives(&r, RestoreTarget::Latest),
            Gives::Seam { at: 3 },
            "seed {seed}"
        );
        assert_eq!(gives(&r, to(3)), Gives::Seam { at: 3 }, "seed {seed}");
        assert_eq!(gives(&r, to(1)), Gives::AState, "seed {seed}");
    }
}

/// A store with create-only writes: the old put of 2 takes the name retention freed, beside 3 and
/// 4 and under the merged file over all three.
#[test]
fn after_retention_freed_the_name_a_later_id_is_refused_and_latest_is_right() {
    let ladder =
        crate::ladder::Ladder::new(vec![2525, 26_090], 277_039, 400_000, Some(16_256), 1000);
    let mut r = runner(11778, false, ladder);
    let mut ops = vec![Op::UntilPublished, Op::Tick];
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(6000),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(6000),
        Op::Tick,
        Op::Tick,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(5000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ]);
    apply(&mut r, &ops);
    assert!(
        !held(&r, 2) && held(&r, 3),
        "retention stopped between them"
    );
    apply(&mut r, &[Op::LandLate(0)]);
    assert!(held(&r, 2), "the old put took the freed name");
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
    assert_eq!(gives(&r, to(3)), Gives::Seam { at: 3 });
    assert_eq!(gives(&r, to(1)), Gives::AState);
}

/// The same, with the merged file over the reused id 5 gone too: the store took it at a wrong size,
/// and the engine's one delete of it landed late (docs/decisions/D612.md).
fn no_merged_file_left() -> Runner {
    let ladder = crate::ladder::Ladder::new(
        vec![2525, 15_000],
        50_000_000,
        60_000_000,
        Some(90_000),
        1000,
    );
    let mut r = runner(7, false, ladder);
    let mut ops = vec![commit(), Op::UntilPublished, Op::Tick];
    for _ in 0..3 {
        ops.extend([commit(), Op::UntilPublished, Op::ClockJump(15_000)]);
        ops.extend(vec![Op::Tick; 3]);
    }
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(5000),
        commit(),
        Op::UntilPublished,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
        commit(),
        Op::UntilPublished,
    ]);
    apply(&mut r, &ops);
    for round in 1..=150 {
        if !held(&r, 5) {
            break;
        }
        apply(&mut r, &[Op::ClockJump(1200), Op::Tick]);
        if round % 6 == 0 {
            apply(&mut r, &[commit(), Op::UntilPublished]);
        }
    }
    assert!(
        !held(&r, 5) && held(&r, 6),
        "retention stopped between them"
    );
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Refused);
    apply(&mut r, &[Op::LandLate(0), Op::LandLate(0)]);
    assert!(held(&r, 5), "the old put took the freed name");
    r
}

fn maintenance(r: &Runner) -> Option<lsr_core::Degraded> {
    r.actor.degraded(lsr_core::Task::Maintenance)
}

/// A file above level 0 that holds the reused id 5 and is no snapshot.
fn merged_the_old_file(r: &Runner) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| {
            f.key.level() != Level::ZERO
                && !f.key.level().is_snapshot()
                && f.key.range().min().get() <= 5
                && f.key.range().max().get() >= 5
        })
}

/// Until a snapshot passes the two files, the latest state is refused and the merge over them
/// waits: reported, tried once a level interval, never published.
#[test]
fn with_the_merged_file_gone_latest_is_refused_and_no_merge_takes_the_old_file() {
    const LEVEL_ONE: i64 = 2525;
    let mut r = no_merged_file_left();
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
    let mut tries: Vec<i64> = Vec::new();
    let mut seen = maintenance(&r).map_or(0, |d| d.retries);
    for _ in 0..20 {
        apply(&mut r, &[commit(), Op::UntilPublished]);
        for _ in 0..6 {
            apply(&mut r, &[Op::ClockJump(500), Op::Tick]);
            let retries = maintenance(&r).map_or(0, |d| d.retries);
            assert!(retries <= seen + 1, "more than one try in a tick");
            if retries > seen {
                tries.push(r.w.clock.now().unix_millis());
                seen = retries;
            }
        }
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
        assert!(!merged_the_old_file(&r));
    }
    assert!(tries.len() > 3, "the merge is tried again: {tries:?}");
    assert!(
        tries.windows(2).all(|two| two[1] - two[0] >= LEVEL_ONE),
        "{tries:?}"
    );
    assert_eq!(
        maintenance(&r).map(|d| d.cause),
        Some(lsr_core::DegradedCause::RemoteCorrupt)
    );
}

fn snapshot_past(r: &Runner, id: u64) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| f.key.level().is_snapshot() && f.key.range().max().get() >= id)
}

fn a_while(r: &mut Runner) {
    apply(r, &[commit(), Op::UntilPublished, Op::ClockJump(2_000_000)]);
    apply(r, &vec![Op::Tick; 10]);
}

/// The next snapshot makes the latest state right. The merge stays refused: the restore point
/// kept while maintenance is degraded is made of the same two files, so retention cannot delete
/// them until a new process lets that point go.
#[test]
fn the_next_snapshot_clears_the_refused_restore_and_a_restart_lets_the_merge_go_on() {
    let mut r = no_merged_file_left();
    for _ in 0..40 {
        if snapshot_past(&r, 6) {
            break;
        }
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
        a_while(&mut r);
    }
    assert!(snapshot_past(&r, 6));
    // Past the snapshot interval and the retention period, in one process.
    for _ in 0..70 {
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
        a_while(&mut r);
    }
    assert!(maintenance(&r).is_some() && held(&r, 5));
    apply(&mut r, &[Op::Restart]);
    for _ in 0..40 {
        a_while(&mut r);
    }
    assert_eq!(maintenance(&r), None);
    assert!(!held(&r, 5) && !merged_the_old_file(&r));
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
}
