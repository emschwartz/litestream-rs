//! The wall clock steps and the engine's timers do not hear of it ([`Op::WallStep`]): after a
//! suspend, or a correction of the host's clock (docs/decisions/D778.md).
//!
//! The files carry the wall clock's times. An engine that compared them with its timers' clock
//! passed every run before this step existed, because the two clocks were one.

use lsr_core::{Event, Level, MaintainedEvent};
use lsr_sim::run::{Seen, run_ops};
use lsr_sim::world::EPOCH_MILLIS;
use lsr_sim::{Op, Opts, RecorderEvent, RunReport, Seed};

const HOUR: i64 = 3_600_000;
/// Level 1's window.
const WINDOW: i64 = 30_000;

/// `n` windows of level 1 with a commit replicated in each.
fn windows(n: usize) -> impl Iterator<Item = Op> {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    std::iter::repeat_n([commit, Op::Settle, Op::ClockJump(WINDOW)], n).flatten()
}

/// `n` rounds with every window closed: a commit replicated in each, then four ticks, so that
/// maintenance has its turns. Not [`Op::Settle`], which ends at a tick with nothing to do: while
/// a window stays closed the engine wakes for each next one, asks the store nothing and waits
/// again, so a settle would run on until the wall clock had caught up.
fn closed_rounds(n: usize) -> impl Iterator<Item = Op> {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let round = [
        commit,
        Op::UntilPublished,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::ClockJump(WINDOW),
    ];
    std::iter::repeat_n(round, n).flatten()
}

fn run(ops: &[Op]) -> RunReport {
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    run_ops(Seed::new(1), ops, &opts).unwrap_or_else(|failure| panic!("{}", failure.violation))
}

/// The level and the wall-clock time of every file the replica took, in order.
fn puts(report: &RunReport) -> Vec<(Level, i64)> {
    report
        .remote_events
        .iter()
        .filter_map(|event| match event {
            RecorderEvent::Put { key, at, .. } => Some((key.level(), at.unix_millis())),
            RecorderEvent::Delete { .. } => None,
        })
        .collect()
}

/// The time of each level-1 file the run's first process compacted: of its newest input, so of a
/// commit. The checks that close a run boot the engine again, and a new process starts with both
/// clocks together. Counted by event and not by the time that passed, because a settle can run
/// on for several of the engine's wakes.
fn merged_by_the_first_process(report: &RunReport) -> Vec<i64> {
    let mut boots = 0_u32;
    let mut merged = Vec::new();
    for seen in &report.seen {
        let Seen::Event(event) = seen else { continue };
        if matches!(event, Event::Booted { .. }) {
            boots = boots.saturating_add(1);
        }
        if boots > 1 {
            break;
        }
        if let Event::Maintained {
            event: MaintainedEvent::Compacted(info),
        } = event
            && info.key.level().get() == 1
        {
            merged.push(info.listed_at().at().unix_millis());
        }
    }
    merged
}

/// Two days' suspend, then ten windows of level 1. Compared with the timers' clock, the first
/// level-1 file put after it would close every window of the next two days.
#[test]
fn a_suspend_leaves_every_window_open_to_compaction() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(48 * HOUR));
    ops.extend(windows(10));
    let compacted = merged_by_the_first_process(&run(&ops))
        .iter()
        .filter(|at| at.saturating_sub(EPOCH_MILLIS) >= 48 * HOUR)
        .count();
    assert!(compacted >= 8, "{compacted} level-1 files in ten windows");
}

/// The wall clock steps back ten days, more than the run takes after it, so the clock is still
/// behind at the last check. Commits still go up, and until it passes the time it had read no level
/// is compacted again and no second snapshot is taken: the pause a running Go
/// makes too. The run's judges see to it that nothing is deleted early and, once the engine has
/// booted again, that the files left waiting are compacted when the clock has passed.
#[test]
fn a_wall_clock_set_back_pauses_compaction_and_snapshots() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(-240 * HOUR));
    ops.extend(closed_rounds(5));
    let report = run(&ops);
    let mut latest = i64::MIN;
    let mut paused = Vec::new();
    for (level, at) in puts(&report) {
        latest = latest.max(at);
        if at < latest.saturating_sub(HOUR / 2) {
            paused.push(level);
        }
    }
    assert!(paused.contains(&Level::ZERO), "nothing went up: {paused:?}");
    assert!(
        paused.iter().all(|level| *level == Level::ZERO),
        "a window closed before the step was opened again: {paused:?}"
    );
    assert_eq!(
        report.reach.get("later_windows.judged_behind"),
        1,
        "the closing check waited for the clock set back"
    );
}

/// The wall clock steps back an hour, and the process runs on until the clock has passed the time
/// it had read: it compacts level 1 again in window after window. The run's own check cannot say
/// so, because it boots the engine first, and a new process remembers no closed window.
#[test]
fn compaction_goes_on_in_the_same_process_once_the_clock_has_passed() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(-HOUR));
    ops.extend(windows(5));
    ops.push(Op::ClockJump(HOUR));
    ops.extend(windows(8));
    let compacted = merged_by_the_first_process(&run(&ops)).len();
    // At most three before the step, none in the pause, and one in each window after it.
    assert!(compacted >= 8, "{compacted} level-1 files");
}
