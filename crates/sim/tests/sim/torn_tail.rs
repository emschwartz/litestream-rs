//! The accepted limit of docs/decisions/D604.md: a staging folder an outside hand set behind
//! the replica, a local course that stages the replica's ids again from other commits, and a
//! replica object that reads torn. The boot takes the object for its own torn upload and puts
//! the course's file over it, so one transaction id holds two contents. The simulator excuses
//! exactly this history (`Runner::judge_torn_replaced`), and this scenario pins it.

use lsr_core::{Level, WriteMode};
use lsr_ltx::Txid;
use lsr_sim::generate::{Hold, MetaOp};
use lsr_sim::ladder::Ladder;
use lsr_sim::remote::Parts;
use lsr_sim::run::{Condition, run_ops};
use lsr_sim::store::RecorderEvent;
use lsr_sim::{AfterRestart, ClockLaw, Op, Opts, Seed};

/// The engine replicates a commit and drains. Staging then loses its newest file, and the
/// replica's reads lie, so the next process cannot list it and begins a local course: the
/// application's next commit is staged again at the id the replica already holds, with other
/// content. When a listing answers, the replica's object there reads torn on both reads the
/// tail judge makes, and the boot replaces it with the course's file: transaction 3 holds
/// commit 3 and then another commit. The run passes only because the judge excuses that history,
/// once. Shrunk from simulator seed 0x4b54a91a6b0f7193.
#[test]
fn a_torn_tail_over_an_outside_staged_delete_is_replaced_and_excused() {
    let ops = [
        Op::Tick,
        Op::Tick,
        Op::CommitInTick { pages: 1 },
        Op::Tick,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 17,
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        staging_fs: true,
        latency_tail: true,
        after_restart: AfterRestart::Busy,
        clock_law: ClockLaw::EachRead,
        slice_bytes: std::num::NonZeroU64::new(256),
        remote_parts: Parts::new(64, 2),
        ladder: Some(Ladder::new(vec![3545], 14180, 20090, None, 1895).expect("a drawn ladder")),
        permanent: vec![Condition::UploadsHang],
        restore_polls: 1,
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4b54_a91a_6b0f_7193), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("judge.torn_replace.judged"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        1
    );
    // Transaction 3 was put by the drain, then replaced with the course's file.
    let puts_at_4: Vec<WriteMode> = report
        .remote_events
        .iter()
        .filter_map(|event| match event {
            RecorderEvent::Put { key, mode, .. }
                if key.level() == Level::ZERO
                    && key.range().max() == Txid::new(3).expect("nonzero") =>
            {
                Some(*mode)
            }
            RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
        })
        .collect();
    assert_eq!(puts_at_4, [WriteMode::New, WriteMode::Replace]);
}
