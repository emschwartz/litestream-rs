//! A boot with a brand-new meta directory may build above another writer's files when the local
//! database is the replica's state: the judge holds it to that equality, not to the stop.

use lsr_core::StoreOp;
use lsr_ltx::PageSize;
use lsr_sim::generate::{Target, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::store::FaultShape;
use lsr_sim::{EnvFault, Hold, Op, Opts, Seed};

/// Another writer's file stands past nothing the engine staged because its staging was wiped
/// and WAL damage stopped it once, so the supervisor's restart boots with no staged file and no
/// takeover record. The WAL, healed, holds the database the replica's newest file restores to:
/// the boot's identity check passes and it builds above the file. The run's other-writer judge
/// believed any foreign file past the (empty) staging position was a miss.
#[test]
fn a_boot_that_proved_the_database_is_the_replica_may_build_above_a_foreign_file() {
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
            ticks: 1,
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
        ..Opts::default()
    };
    let failed: Vec<String> = (1..=16)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {}", failure.violation))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
