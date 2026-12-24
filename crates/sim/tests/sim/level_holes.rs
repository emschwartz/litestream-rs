//! Several level-1 files in one window, then the level above compacts in the same breath.
//!
//! A level is compacted once per window, unless more files wait than one compaction takes:
//! a full job leaves the window open, and the jobs that drain the backlog follow at once,
//! each a level-1 file in the same window. When that window is also where level 2's opens,
//! the level-2 compaction runs straight after them, from a listing made before any of them
//! existed. An engine that then knew only the newest file of level 1 left the others out of
//! level 2: behind a hole, which Go's compaction of level 3 refuses to read across
//! (`docs/decisions/D228.md`) and the level judge (`crates/sim/src/oracle/levels.rs`) fails
//! the run for, or, with an older level-1 file still waiting below them, for another window.

use lsr_sim::run::run_ops;
use lsr_sim::{Op, Opts, Reach, RecorderEvent, Seed};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn ticks(n: usize) -> impl Iterator<Item = Op> {
    std::iter::repeat_n(Op::Tick, n)
}

/// Runs this file's script, started `lead` milliseconds into the run, and returns what it put
/// at levels 1, 2 and 9, in order (level, first and last transaction), with what it reached. The
/// times in the script's comments are seconds after the lead of the first scenario below.
fn script(lead: i64) -> (Vec<(u8, u64, u64)>, Reach) {
    let mut ops = vec![Op::ClockJump(lead), commit()];
    // The first sync, the first files of every level, and then an idle stretch (a tick goes to
    // the engine's next wake): the first window of level 2 opens and closes, so what follows is
    // the engine's steady state, whose maintenance passes list only what each one decides from
    // and plan from a listing carried over from the pass before.
    ops.extend(ticks(12));
    // The next commit's ticks land, at 150, in a new window of both level 1 (30 seconds) and
    // level 2 (five minutes).
    ops.push(Op::ClockJump(30_000));
    ops.push(commit());
    ops.extend(ticks(3));
    // More commits behind those: level 1 takes the first in its own window, and the engine goes
    // idle.
    ops.push(commit());
    ops.extend(ticks(4));
    ops.push(commit());
    ops.extend(ticks(6));
    // At 465, in level 2's next window, levels 1 and 2 take what waits. Then a writer that never
    // lets the engine idle leaves 73 level-0 files behind, which one compaction takes.
    ops.push(Op::ClockJump(255_000));
    ops.push(commit());
    ops.extend(ticks(4));
    ops.push(commit());
    ops.extend(ticks(4));
    for _ in 0..70 {
        ops.push(commit());
        ops.push(Op::Tick);
    }
    // The idle engine wakes at 700, where level 2's next window opens.
    ops.extend(ticks(14));
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{}", failure.violation),
    };
    let puts = report
        .remote_events
        .iter()
        .filter_map(|event| match event {
            RecorderEvent::Put { key, .. } if matches!(key.level().get(), 1 | 2 | 9) => Some((
                key.level().get(),
                key.range().min().get(),
                key.range().max().get(),
            )),
            RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
        })
        .collect();
    (puts, report.reach)
}

#[test]
fn level_one_files_that_share_a_window_all_reach_level_two() {
    // The simulator's day ends 6400 seconds into a run, and an idle engine wakes exactly
    // there: a snapshot it takes then is stamped at its window's first instant. Start two
    // hours later, which moves no level's window, and stay idle for less than that day, so no
    // snapshot window opens before the files this is about are written.
    let (puts, reach) = script(7_200_000);
    // One snapshot, the first (the end of the run takes the next day's, after these). Levels 1
    // and 2 start above it, at transaction 2. Then come the files of the commits after the idle
    // stretch; then one level-1 file of every file behind (73, fewer than one compaction takes,
    // `MAX_INPUTS`), one more written after that compaction, and one level-2 file over
    // everything level 1 holds above its own.
    let expected = [
        (9, 1, 1),
        (1, 2, 2),
        (2, 2, 2),
        (1, 3, 5),
        (2, 3, 5),
        (1, 6, 6),
        (1, 7, 8),
        (2, 6, 8),
        (1, 9, 81),
        (1, 82, 82),
        (2, 9, 82),
    ];
    assert!(puts.starts_with(&expected), "{puts:?}");
    assert!(reach.get("levels.Joins") > 0, "{reach:?}");
}

#[test]
fn a_days_snapshot_between_the_levels_leaves_no_level_one_file_behind() {
    // The second day starts 92,800 seconds into the run, 165 after this lead. Its snapshot, the
    // only one that day, is taken while the level-1 file of transactions 7 and 8 waits for
    // level 2, and every level-1 file still reaches level 2.
    let (puts, _) = script(92_635_000);
    let expected = [
        (9, 1, 1),
        (1, 2, 2),
        (2, 2, 2),
        (1, 3, 5),
        (1, 6, 6),
        (2, 3, 6),
        (1, 7, 8),
        (9, 1, 9),
        (1, 9, 81),
        (2, 7, 81),
        (1, 82, 82),
        (2, 82, 82),
    ];
    assert!(puts.starts_with(&expected), "{puts:?}");
}
