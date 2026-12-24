//! The wall clock steps and the engine's timers do not hear of it ([`Op::WallStep`]): after a
//! suspend, or a correction of the host's clock (docs/decisions/D778.md).
//!
//! The files carry the wall clock's times. An engine that compared them with its timers' clock
//! passed every run before this step existed, because the two clocks were one.

use lsr_core::Level;
use lsr_sim::run::run_ops;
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

/// Two days' suspend, then ten windows of level 1. Compared with the timers' clock, the first
/// level-1 file put after it would close every window of the next two days.
#[test]
fn a_suspend_leaves_every_window_open_to_compaction() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(48 * HOUR));
    ops.extend(windows(10));
    let puts = puts(&run(&ops));
    let one = Level::new(1).expect("a level");
    let began = puts.first().expect("a first file").1;
    // The three windows before the step and the ten after it.
    let after = |at: i64| (48 * HOUR..48 * HOUR + 13 * WINDOW).contains(&at.saturating_sub(began));
    let compacted = puts
        .iter()
        .filter(|(level, at)| *level == one && after(*at))
        .count();
    assert!(compacted >= 8, "{compacted} level-1 files in ten windows");
}

/// The wall clock steps back two days, more than the closing checks take to run, so the clock is
/// still behind at the last. Commits still go up, and until it passes the time it had read no level
/// is compacted again and no second snapshot is taken: the pause a running Go
/// makes too. The run's judges see to it that nothing is deleted early and, once the engine has
/// booted again, that the files left waiting are compacted when the clock has passed.
#[test]
fn a_wall_clock_set_back_pauses_compaction_and_snapshots() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(-48 * HOUR));
    ops.extend(windows(5));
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

/// The wall clock steps back an hour, and the process runs on until the clock has passed the time it had read: it
/// compacts level 1 again in window after window. The run's own check cannot say so, because it
/// boots the engine first, and a new process remembers no closed window.
#[test]
fn compaction_goes_on_in_the_same_process_once_the_clock_has_passed() {
    let mut ops: Vec<Op> = windows(3).collect();
    ops.push(Op::WallStep(-HOUR));
    ops.extend(windows(5));
    ops.push(Op::ClockJump(HOUR));
    ops.extend(windows(6));
    let puts = puts(&run(&ops));
    let one = Level::new(1).expect("a level");
    let began = puts.first().expect("a first file").1;
    // Eight windows had passed when the hour was made up, and six more follow.
    let after = |at: i64| (8 * WINDOW..14 * WINDOW).contains(&at.saturating_sub(began));
    let compacted = puts
        .iter()
        .filter(|(level, at)| *level == one && after(*at))
        .count();
    assert!(compacted >= 4, "{compacted} level-1 files in six windows");
}
