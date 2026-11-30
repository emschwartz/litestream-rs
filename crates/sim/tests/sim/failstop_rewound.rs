//! A trip while a snapshot is owed after a rewind is not a false trip (the engine's own rule,
//! `lsr_core::actor` lag tests): the replica's newest image can equal the database's while the
//! engine, which cannot tell, still owes the snapshot the clock waits for.

use lsr_core::{Denied, StoreError, StoreOp};
use lsr_sim::run::run_ops;
use lsr_sim::{CrashKind, FaultShape, Op, Opts, Seed, Target};

/// A disk that lies about the WAL sync loses commits the engine already staged; the next boot
/// owes a snapshot for the rewind. A long pause, and a failing staging read after it, trip the
/// age while that snapshot is still owed and the replica's newest image equals the database's.
#[test]
fn an_age_trip_while_a_rewind_snapshot_is_owed_is_not_a_false_trip() {
    let ops = [
        Op::Vacuum { page_size: None },
        Op::Shrink { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::OtherConnectionCommit { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::Crash(CrashKind::Power),
        Op::Tick,
        Op::CommitInTick { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::CommitInTick { pages: 0 },
        Op::Crash(CrashKind::Power),
        Op::Pause {
            read: 2,
            millis: 686_138,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 2,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Read,
                why: Denied::Permission,
            }),
        },
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        ..Opts::default()
    };
    // The disk's tearing of the unsynced WAL is the seed's draw: several seeds, none may fail.
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
