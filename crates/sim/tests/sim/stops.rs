//! Stops that land inside each kind of long job, and processes that restart again and again.
//!
//! A stop with no time to drain ends the job at its next tick. What the engine reports as left
//! must be exactly what the replica lacks (`lsr_sim::run::CutDrain`), and the next process must
//! carry on from there: every run ends with the drain and the judges of any other run.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use lsr_core::{Did, Event, MaintainedEvent, SourceError, SourceOp, StoreError, StoreOp};
use lsr_sim::generate::MetaOp;
use lsr_sim::remote::Parts;
use lsr_sim::run::{CutDrain, Seen, run_ops};
use lsr_sim::{
    EnvFault, FaultShape, Op, Opts, OtherProcessMode, RecorderEvent, RunReport, Seed, Target,
};

/// A tick's bytes.
const SLICE: u64 = 128;
/// The bytes of a frame: a 512-byte page and its header.
const FRAME: u64 = 536;

fn opts() -> Opts {
    Opts {
        slice_bytes: NonZeroU64::new(SLICE),
        record: true,
        ..Opts::default()
    }
}

fn in_parts() -> Opts {
    Opts {
        remote_s3: true,
        remote_parts: Parts::new(SLICE, 2),
        ..opts()
    }
}

fn run(ops: &[Op], opts: &Opts) -> RunReport {
    run_ops(Seed::new(1), ops, opts).unwrap_or_else(|failure| panic!("{failure}\n{ops:?}"))
}

fn ticks(n: usize) -> impl Iterator<Item = Op> {
    std::iter::repeat_n(Op::Tick, n)
}

fn commit(pages: u8) -> Op {
    Op::Commit { pages, grow: false }
}

fn first_commit() -> Op {
    Op::Commit {
        pages: 3,
        grow: true,
    }
}

const NOW: Op = Op::Stop { grace_ms: 0 };

/// A job sent a slice a tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    /// A staged file's upload, in one request or in parts.
    Upload,
    /// The first snapshot, merged from level 0.
    MergedSnapshot,
    /// A later snapshot, read from the database.
    Snapshot,
    /// A compaction of several files.
    Compaction,
    /// A compaction whose one input is copied whole to the next level.
    Copy,
}

/// `ops` and the ticks until the engine says it is idle with no job part-way, so nothing
/// committed is left to stage and nothing staged is left to send. (Between two parts of an
/// upload the engine is idle too, with the job part-way.)
fn until_idle(mut ops: Vec<Op>, opts: &Opts) -> Vec<Op> {
    let at = ops.len();
    ops.extend(ticks(200));
    let report = run(&ops, opts);
    let mut sending = false;
    for (tick, event) in tick_events(&ops, &report) {
        sending = match event {
            Event::Sending { .. } => true,
            Event::Uploaded(Did::Put(_))
            | Event::Maintained {
                event: MaintainedEvent::Snapshot(_) | MaintainedEvent::Compacted(_),
                ..
            } => false,
            Event::Idle if tick >= at && !sending => {
                return ops[..=tick].to_vec();
            }
            Event::Booted { .. }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::Uploaded(_)
            | Event::Maintained { .. }
            | Event::Idle
            | Event::Degraded { .. }
            | Event::Retrying { .. }
            | Event::CheckpointDeferred { .. }
            | Event::WritesHeld { .. }
            | Event::Resnapshot(_)
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::CheckingIdentity { .. }
            | Event::StagingShort { .. }
            | Event::Replaced { .. }
            | Event::CorruptInput { .. } => sending,
        };
    }
    panic!("the engine never came to rest");
}

/// Each tick operation's index and the event it ended with.
fn tick_events<'a>(
    ops: &'a [Op],
    report: &'a RunReport,
) -> impl Iterator<Item = (usize, &'a Event)> {
    let at = (0..ops.len()).filter(|at| ops[*at] == Op::Tick);
    at.zip(report.seen.iter().filter_map(|seen| {
        if let Seen::Event(event) = seen {
            Some(event)
        } else {
            None
        }
    }))
}

/// Every kind of job: the first upload and snapshot, then three rounds of commits a level's
/// window apart, the last a day on. Each commit is made with the engine at rest, so whatever a
/// job takes, no stop in the middle of one finds an earlier commit unstaged.
fn history(opts: &Opts) -> Vec<Op> {
    let mut ops = vec![first_commit()];
    for millis in [40_000, 40_000, 86_500_000] {
        ops = until_idle(ops, opts);
        ops.extend([commit(6), Op::ClockJump(millis)]);
    }
    ops.extend(ticks(60));
    ops
}

/// For each job the history ran, in order: what it was and the operations up to its middle
/// slice.
fn middles(ops: &[Op], opts: &Opts) -> Vec<(Work, usize)> {
    let report = run(ops, opts);
    let mut sending = Vec::new();
    let mut found = Vec::new();
    let mut snapshots = 0_u32;
    let mut compacted = None;
    for (at, event) in tick_events(ops, &report) {
        let work = match event {
            Event::Sending { .. } => {
                sending.push(at.saturating_add(1));
                continue;
            }
            Event::Uploaded(Did::Put(_)) => Work::Upload,
            Event::Maintained {
                event: MaintainedEvent::Snapshot(_),
                ..
            } => {
                snapshots = snapshots.saturating_add(1);
                if snapshots == 1 {
                    Work::MergedSnapshot
                } else {
                    Work::Snapshot
                }
            }
            Event::Maintained {
                event: MaintainedEvent::Compacted(info),
                ..
            } => {
                let same = compacted.replace(info.key.range()) == Some(info.key.range());
                if same { Work::Copy } else { Work::Compaction }
            }
            Event::Booted { .. }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::Uploaded(_)
            | Event::Maintained { .. }
            | Event::Idle
            | Event::Degraded { .. }
            | Event::Retrying { .. }
            | Event::CheckpointDeferred { .. }
            | Event::WritesHeld { .. }
            | Event::Resnapshot(_)
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::CheckingIdentity { .. }
            | Event::StagingShort { .. }
            | Event::Replaced { .. }
            | Event::CorruptInput { .. } => continue,
        };
        if !sending.is_empty() {
            found.push((work, sending[sending.len() / 2]));
            sending.clear();
        }
    }
    found
}

/// What the engine reported is what the world holds, to the byte and the file.
fn assert_exact(cut: &CutDrain, unstaged_bytes: u64, at: &str) {
    let reported = cut.reported;
    assert_eq!(cut.unstaged_bytes, unstaged_bytes, "{at}: {cut:?}");
    assert_eq!(
        (
            reported.unsynced_wal_bytes,
            reported.staged_not_uploaded.map(u64::from)
        ),
        (Some(cut.unstaged_bytes), Some(cut.staged)),
        "{at}: {cut:?}"
    );
}

/// A stop with no time, in the middle of each job, with a commit the engine has not staged and
/// without one. The report is exact, and with nothing left at all the drain finishes.
fn stopped_in_each_job(opts: &Opts) {
    let history = history(opts);
    let mut seen = BTreeSet::new();
    for (work, end) in middles(&history, opts) {
        let at = format!("{work:?} after {end} operations");
        for unstaged in [false, true] {
            let mut ops = history[..end].to_vec();
            if unstaged {
                ops.push(commit(1));
            }
            ops.extend([NOW, Op::Restore]);
            ops.extend(ticks(40));
            ops.push(Op::Restore);
            let report = run(&ops, opts);
            assert_eq!(report.reach.get("drain_report.skipped"), 0, "{at}");
            if let Some(cut) = report.cut_drains.first() {
                assert_exact(cut, if unstaged { FRAME } else { 0 }, &at);
                assert!(work != Work::Upload || cut.staged > 0, "{at}: {cut:?}");
                assert!(unstaged || cut.staged > 0, "{at}: nothing was left");
            } else {
                assert!(
                    !unstaged && work != Work::Upload,
                    "{at}: the drain finished"
                );
            }
        }
        seen.insert(work);
    }
    for work in [
        Work::Upload,
        Work::MergedSnapshot,
        Work::Snapshot,
        Work::Compaction,
        Work::Copy,
    ] {
        assert!(seen.contains(&work), "no stop inside {work:?}: {seen:?}");
    }
}

#[test]
fn a_stop_inside_each_long_job_reports_exactly_what_the_replica_lacks() {
    stopped_in_each_job(&opts());
}

#[test]
fn a_stop_inside_each_long_job_sent_in_parts_reports_exactly_what_the_replica_lacks() {
    stopped_in_each_job(&in_parts());
}

/// Two frames of commits that another process checkpointed out of the WAL while the engine was
/// down: they are in the database file alone.
fn truncated() -> Vec<Op> {
    vec![
        first_commit(),
        Op::Settle,
        Op::Shutdown,
        Op::OurReader { begin: false },
        commit(2),
        Op::OtherProcessCheckpoint(OtherProcessMode::Truncate),
    ]
}

/// Known wrong, and kept here so a fix is noticed: commits that another process checkpointed
/// out of the WAL while the engine was down are in no WAL frame, and the report counts only WAL
/// bytes. A stop before the boot's snapshot stages them reports the 32 bytes of an empty WAL's
/// header, though two frames of commits are missing from the replica. The next start replicates
/// them all the same.
#[test]
fn a_stop_before_the_boot_snapshot_counts_only_the_wal_that_is_left() {
    for booted in [0, 1] {
        let mut ops = truncated();
        ops.extend(ticks(booted));
        ops.push(NOW);
        ops.push(Op::Settle);
        ops.push(Op::Restore);
        let report = run(&ops, &opts());
        let [cut] = report.cut_drains[..] else {
            panic!("{:?}", report.cut_drains);
        };
        assert!(cut.unstaged, "{cut:?}");
        assert_eq!(cut.unstaged_bytes, 2 * FRAME, "{cut:?}");
        assert_eq!(cut.reported.unsynced_wal_bytes, Some(32), "{cut:?}");
        assert_eq!(report.reach.get("drain_report.out_of_the_wal"), 1);
    }
}

/// A boot with its meta directory gone restores the replica to compare it with the database,
/// over several ticks, and is stopped part-way. The next boots begin the restore again, and
/// the replica ends up whole. (The report has the gap above: the WAL is empty here too.)
#[test]
fn a_stop_inside_the_restore_at_boot_is_carried_on_by_the_next_process() {
    let mut ops = vec![first_commit(), Op::Settle];
    for _ in 0..4 {
        ops.extend([commit(2), Op::Settle]);
    }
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
        commit(2),
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::OurReader { begin: false },
        Op::OtherProcessCheckpoint(OtherProcessMode::Truncate),
    ]);
    for _ in 0..3 {
        ops.extend([Op::Tick, Op::Tick, NOW]);
    }
    ops.extend([Op::Settle, Op::Restore]);
    let report = run(&ops, &opts());
    assert_eq!(report.cut_drains.len(), 3);
    let checks = report
        .seen
        .iter()
        .filter(|seen| matches!(seen, Seen::Event(Event::CheckingIdentity { .. })))
        .count();
    assert!(checks >= 6, "{checks} ticks of the restore");
}

/// A process that starts while the replica cannot be listed stages commits from local state and
/// keeps those files apart until it can (`lsr_sim::slot`). A stop then counts every one of them,
/// and the file below them, which no listing has shown the replica holds.
#[test]
fn a_stop_while_the_replica_cannot_be_listed_counts_the_files_kept_apart() {
    let mut ops = vec![first_commit(), Op::Settle, Op::Shutdown];
    ops.push(Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::List,
        ahead: 0,
        shape: FaultShape::Rate {
            per_mille: 1000,
            err: StoreError::Transient {
                op: StoreOp::List,
                kind: std::io::ErrorKind::TimedOut,
            },
        },
    });
    for _ in 0..8 {
        ops.extend([commit(1), Op::Tick, Op::ClockJump(10_000), Op::Tick]);
    }
    ops.extend([NOW, Op::Heal, Op::Settle, Op::Restore]);
    let opts = Opts {
        slice_bytes: None,
        ..opts()
    };
    let report = run(&ops, &opts);
    let [cut] = report.cut_drains[..] else {
        panic!("{:?}", report.cut_drains);
    };
    assert!(report.reach.get("boot.local_course") > 0);
    assert!(cut.staged >= 8 && !cut.unstaged, "{cut:?}");
    let reported = u64::from(
        cut.reported
            .staged_not_uploaded
            .expect("staging was listed"),
    );
    assert!(
        (cut.staged..=cut.staged.saturating_add(1)).contains(&reported),
        "{cut:?}"
    );
}

/// The engine drops staged files it cannot send, newest first, and a failed listing ends the drop
/// after the newest is gone. The engine still has that file's position when the stop comes. The
/// stop counts the WAL the file held: no file holds it now.
#[test]
fn a_stop_after_a_drop_of_staged_files_ended_part_way_counts_the_wal_they_held() {
    let list_fails = |ahead, kind| Op::StoreFault {
        target: Target::Staging,
        op: StoreOp::List,
        ahead,
        shape: FaultShape::Error(StoreError::Transient {
            op: StoreOp::List,
            kind,
        }),
    };
    let ops = [
        Op::CommitInTick { pages: 0 },
        Op::Tick,
        Op::Tick,
        // The takeover record and the cap of the first files (`docs/decisions/D431.md`).
        Op::Tick,
        Op::Tick,
        list_fails(0, std::io::ErrorKind::Other),
        commit(1),
        list_fails(2, std::io::ErrorKind::ConnectionReset),
        Op::Tick,
        Op::Meta(MetaOp::DeleteAll),
        Op::RequestSnapshot,
        Op::Shutdown,
    ];
    let opts = Opts {
        slice_bytes: None,
        ..opts()
    };
    let report = run(&ops, &opts);
    let [cut] = report.cut_drains[..] else {
        panic!("{:?}", report.cut_drains);
    };
    assert_eq!(report.reach.get("drain_report.judged"), 1);
    assert!(cut.unstaged && cut.in_wal && cut.staged == 0, "{cut:?}");
    assert!(
        cut.unstaged_bytes > 0 && cut.reported.unsynced_wal_bytes >= Some(cut.unstaged_bytes),
        "{cut:?}"
    );
}

/// A stop before the boot has no position to count from. With staging unlistable too, the number of
/// staged files is unknown, and the report says so: it does not say 0 over the file that is there.
#[test]
fn a_stop_before_the_boot_that_cannot_list_staging_does_not_report_no_files() {
    let fails = |target, op, ahead| Op::StoreFault {
        target,
        op,
        ahead,
        shape: FaultShape::Error(StoreError::Transient {
            op,
            kind: std::io::ErrorKind::Other,
        }),
    };
    let ops = [
        first_commit(),
        Op::Settle,
        fails(Target::Remote, StoreOp::Upload, 0),
        commit(2),
        Op::Tick,
        NOW,
        fails(Target::Staging, StoreOp::List, 0),
        NOW,
        Op::Settle,
        Op::Restore,
    ];
    let opts = Opts {
        slice_bytes: None,
        ..opts()
    };
    let report = run(&ops, &opts);
    let [first, second] = report.cut_drains[..] else {
        panic!("{:?}", report.cut_drains);
    };
    assert!(first.staged > 0 && first.staged == second.staged);
    assert!(first.reported.staged_not_uploaded.is_some(), "{first:?}");
    assert_eq!(second.reported.staged_not_uploaded, None, "{second:?}");
    assert_eq!(report.reach.get("drain_report.unknown_files"), 1);
}

/// The wal-index and then the WAL file's length cannot be read at the stop: how many bytes are
/// not staged is unknown, and the report does not say 0 over the commit that is there.
#[test]
fn a_stop_that_cannot_read_the_wal_does_not_report_no_bytes() {
    let fails = |op| Op::EnvFault(EnvFault::Source(op, SourceError::Busy));
    let ops = [
        first_commit(),
        Op::Settle,
        commit(2),
        // One for the read at the start of the tick, one for the report's.
        fails(SourceOp::Committed),
        fails(SourceOp::Committed),
        fails(SourceOp::Len),
        NOW,
        Op::Settle,
        Op::Restore,
    ];
    let report = run(&ops, &opts());
    let [cut] = report.cut_drains[..] else {
        panic!("{:?}", report.cut_drains);
    };
    assert!(cut.unstaged && cut.in_wal, "{cut:?}");
    assert_eq!(cut.reported.unsynced_wal_bytes, None, "{cut:?}");
    assert_eq!(report.reach.get("drain_report.unknown_bytes"), 1);
}

/// Among the replica's first `commits` puts: the level-0 files that hold the whole database, and
/// the day each snapshot began on. One snapshot a day is the schedule, and the clock crosses
/// midnight in some loops.
fn whole_copies(report: &RunReport, commits: u64) -> (usize, Vec<i64>) {
    let mut whole = 0_usize;
    let mut days = Vec::new();
    let puts = report
        .remote_events
        .iter()
        .filter(|event| matches!(event, RecorderEvent::Put { .. }))
        .take(usize::try_from(commits).unwrap());
    for put in puts {
        if let RecorderEvent::Put {
            key, size, begun, ..
        } = put
        {
            match key.level().get() {
                0 if *size > 2_000 => whole = whole.saturating_add(1),
                9 => days.push(begun.unix_millis().div_euclid(86_400_000)),
                _ => {}
            }
        }
    }
    (whole, days)
}

/// One whole level-0 file, and no two snapshots in one day.
fn assert_uploaded_once((whole, days): &(usize, Vec<i64>), at: &str) {
    assert_eq!(*whole, 1, "{at}");
    assert!(!days.is_empty(), "{at}: no snapshot");
    assert!(days.is_sorted_by(|a, b| a < b), "{at}: {days:?}");
}

/// Twelve processes, each stopped or killed after `life` ticks, over `before`. Nothing is
/// committed meanwhile. Returns the whole copies of the database the replica took until the
/// engine was idle after `after` and, for the loop alone, the bytes written to the replica and
/// those of them in files it took.
fn restarts(before: &[Op], after: &[Op], life: usize, end: &Op) -> ((usize, Vec<i64>), u64, u64) {
    let mut ops = before.to_vec();
    for _ in 0..LIVES {
        ops.extend(ticks(life));
        ops.push(end.clone());
    }
    let loop_end = ops.len().saturating_sub(1);
    ops.extend_from_slice(after);
    ops.push(Op::Settle);
    let settled = ops.len().saturating_sub(1);
    ops.push(Op::Restore);
    let report = run(&ops, &opts());
    let (first, last) = (
        report.remote_counts[before.len().saturating_sub(1)],
        report.remote_counts[loop_end],
    );
    let written = last.written_bytes.saturating_sub(first.written_bytes);
    let committed = last.committed_bytes.saturating_sub(first.committed_bytes);
    let copies = whole_copies(&report, report.remote_counts[settled].commits);
    (copies, written, committed)
}

const LIVES: usize = 12;
/// A lifetime longer than any upload here.
const OUTLASTS: usize = 40;
/// The size of the file that holds the whole database.
const DATABASE_FILE: u64 = 2_940;

/// From a process that never gets past its boot to one that finishes every job.
const LIFETIMES: [usize; 6] = [1, 2, 3, 10, 20, OUTLASTS];

/// A loop of restarts puts the database on the replica once, as one level-0 file and one
/// snapshot a day, however short the lives. What an upload part-way sent is sent again from its
/// first byte by the next process, so lives shorter than the upload never finish it. Once a
/// life outlasts the upload, the twelve together throw away less than one copy of the database.
#[test]
fn a_restart_loop_uploads_the_database_once() {
    let mut replicated = vec![first_commit()];
    replicated.extend(ticks(60));
    replicated.push(commit(2));
    for (before, first) in [(vec![first_commit(), commit(2)], true), (replicated, false)] {
        for end in [NOW, Op::Restart] {
            for life in LIFETIMES {
                let at = format!("{end:?} after {life} ticks, first upload {first}");
                let (copies, written, committed) = restarts(&before, &[], life, &end);
                assert_uploaded_once(&copies, &at);
                let wasted = written.saturating_sub(committed);
                assert!(
                    life < OUTLASTS || wasted < DATABASE_FILE,
                    "{at}: {written} bytes sent, {committed} of them kept"
                );
            }
        }
    }
}

/// The staging disk is full through the loop, so a boot cannot stage the snapshot it owes. No
/// process uploads the database for that, and once there is space it goes up once.
#[test]
fn a_restart_loop_on_a_full_disk_uploads_the_database_once() {
    let full = Op::StoreFault {
        target: Target::Staging,
        op: StoreOp::Upload,
        ahead: 0,
        shape: FaultShape::Rate {
            per_mille: 1000,
            err: StoreError::Transient {
                op: StoreOp::Upload,
                kind: std::io::ErrorKind::StorageFull,
            },
        },
    };
    let mut replicated = vec![first_commit()];
    replicated.extend(ticks(60));
    replicated.extend([commit(2), full.clone()]);
    for (before, first) in [(vec![first_commit(), full], true), (replicated, false)] {
        for end in [NOW, Op::Restart] {
            for life in LIFETIMES {
                let at = format!("{end:?} after {life} ticks, first upload {first}");
                let (copies, written, _) = restarts(&before, &[Op::Heal], life, &end);
                assert!(!first || written == 0, "{at}: {written} bytes sent");
                assert_uploaded_once(&copies, &at);
            }
        }
    }
}
