//! The accepted limit of docs/decisions/D604.md: a staging folder an outside hand set behind
//! the replica, a local course that stages the replica's ids again from other commits, and a
//! replica object that reads torn. The boot takes the object for its own torn upload and puts
//! the course's file over it, so one transaction id holds two contents. The simulator excuses
//! exactly this history (`Runner::judge_torn_replaced`), and this scenario pins it.
//!
//! The other scenario is a torn object whose staged copy the boot itself drops: the object stays
//! the engine's own (docs/decisions/D731.md).

use lsr_core::{Level, StoreOp, WriteMode};
use lsr_ltx::Txid;
use lsr_sim::generate::{Hold, MetaOp, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::store::RecorderEvent;
use lsr_sim::{FaultShape, Op, Opts, Seed, Target};

/// The engine replicates two commits and drains. Staging then loses its newest file, and the store
/// is down, so the next process begins a local course: the application's next commit is staged at
/// the id the replica already holds, with other content. The store then answers with reads that
/// lie. The replica's object there reads torn on both reads the tail judge makes, and the
/// boot replaces it with the course's file: the transaction holds one commit and then another. The
/// run passes only because the judge excuses that history, once. Every file holds both pages of a
/// two-page database, so the two are of one length and the judge's first read, of the last bytes,
/// finds some to read (docs/decisions/D766.md).
#[test]
fn a_torn_tail_over_an_outside_staged_delete_is_replaced_and_excused() {
    let commit = || Op::Commit {
        pages: 2,
        grow: false,
    };
    let ops = [
        Op::Shrink { pages: 6 },
        Op::UntilPublished,
        commit(),
        Op::Shutdown,
        commit(),
        Op::Shutdown,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Hold {
            hold: Hold::StoreDownAll,
            ticks: 40,
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 60,
        },
    ];
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(2), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("judge.torn_replace.judged"), 1);
    assert_eq!(
        report.reach.get("judge.torn_replace.outside_staged_delete"),
        1
    );
    // The drain put the newest file, and the boot then replaced it with the course's.
    let mut puts: std::collections::BTreeMap<Txid, Vec<WriteMode>> =
        std::collections::BTreeMap::new();
    for event in &report.remote_events {
        match event {
            RecorderEvent::Put { key, mode, .. } if key.level() == Level::ZERO => {
                puts.entry(key.range().max()).or_default().push(*mode);
            }
            RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => {}
        }
    }
    let twice: Vec<&Vec<WriteMode>> = puts.values().filter(|modes| modes.len() > 1).collect();
    assert_eq!(twice, [&vec![WriteMode::New, WriteMode::Replace]]);
}

/// The store keeps the put of the newest file one byte short, and its process ends before it can
/// put the file again. An older staged file has rotted, so the next boot drops it with every file
/// after it, the whole copy of the short one among them. The WAL does not read then, so nothing is
/// staged when maintenance lists the replica and finds the short file. No other writer ever ran:
/// the engine goes on, and its next file goes over the short one.
#[test]
fn a_torn_tail_whose_copy_the_boot_dropped_is_not_another_writers() {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let ops = [
        commit.clone(),
        Op::Settle,
        commit.clone(),
        Op::Settle,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        commit.clone(),
        Op::Tick,
        Op::Tick,
        Op::Restart,
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 6,
        },
        commit,
        Op::UntilPublished,
        Op::Settle,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    // The boot dropped staged files the replica may hold, and maintenance listed the short file
    // before anything was staged again.
    assert_eq!(report.reach.get("takeover.wanted"), 1);
    let at = |wanted: &str, from: usize| {
        (report.trace.iter().skip(from))
            .position(|line| line.contains(wanted))
            .map(|found| found + from)
            .unwrap_or_else(|| panic!("no {wanted} past {from}: {:#?}", report.trace))
    };
    let booted = at("cause: Some(NewestStagedFileUnreadable)", 0);
    assert!(at("Maintained", booted) < at("Synced", booted));
}
