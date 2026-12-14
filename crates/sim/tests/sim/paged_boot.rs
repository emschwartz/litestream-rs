//! A boot over a replica whose level 0 holds more files than one listing page lists each
//! page of it on each of its passes, and no more (`docs/decisions/D360.md`).

use lsr_core::{StoreError, StoreOp};
use lsr_sim::run::run_ops;
use lsr_sim::store::FaultShape;
use lsr_sim::{EnvFault, Judges, Op, Opts, OtherProcessMode, Seed, Target};

/// Level-0 files the history leaves on the replica: past one full-scan page of 999 keys.
const FILES: usize = 1050;

/// The engine stages and uploads one file a commit until level 0 holds two pages, then loses
/// its meta directory and boots into a brand-new one: whole listings of the replica, each
/// paying a second call for level 0. The listing bound grown by pages lets those ticks by. The
/// test pins the count itself, since that bound leaves room for a second whole pass of the
/// levels: an engine that lists the replica again whenever a level spills past one page (the
/// plant `relists-the-replica-past-one-page`) stays under the bound and breaks this count.
#[test]
fn a_boot_over_two_pages_of_level_zero_lists_each_page_once_a_pass() {
    let mut ops = Vec::new();
    for _ in 0..FILES {
        ops.push(Op::Commit {
            pages: 1,
            grow: false,
        });
        ops.push(Op::Tick);
    }
    // As `lsr_sim::scenario::meta_lost_with_commits_not_uploaded`: a commit staged and not
    // uploaded dies with the meta directory, and the checkpointed database is ahead of the
    // replica, so the boot over the new meta directory compares the counter.
    ops.extend([
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Upload,
                kind: std::io::ErrorKind::ConnectionReset,
            }),
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::OurReader { begin: false },
        Op::OtherProcessCheckpoint(OtherProcessMode::Truncate),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ]);
    // Only the per-tick bounds are wanted: the restore judges over a thousand files would take
    // minutes, and other scenarios judge every restore this one could.
    let opts = Opts {
        record: true,
        judges: Judges {
            oracle: false,
            history: false,
        },
        ..Opts::default()
    };
    let report = run_ops(Seed::new(7), &ops, &opts).unwrap_or_else(|f| panic!("{f}"));
    let most = report
        .seen
        .iter()
        .filter_map(|seen| {
            if let lsr_sim::run::Seen::Tick { remote_lists, .. } = seen {
                Some(*remote_lists)
            } else {
                None
            }
        })
        .max();
    // One whole listing over ten levels with level 0 in two pages is eleven calls: fewer is a
    // tick that never reached level 0's second page, more is a level listed twice in one pass.
    let levels = u64::try_from(lsr_core::Level::ALL.len()).unwrap();
    assert_eq!(
        most,
        Some(levels + 1),
        "the busiest tick should list each level once and level 0's second page once"
    );
}
