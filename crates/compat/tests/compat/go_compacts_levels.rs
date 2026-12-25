//! Go compacts the levels the Rust engine wrote under a writer.
//!
//! Go's compaction (through v0.5.19) reads every file of the level below that starts above its destination's
//! newest transaction and refuses the set when one does not start where the one before ended
//! (`non-contiguous transaction ids in input files`, ltx `compactor.go:125`), at every tick
//! for as long as the hole is there. An engine whose level 2 skipped a level-1 file left
//! exactly that, and a rollback to Go then logged `compaction failed` at level 3 until
//! retention took the files (`docs/decisions/D228.md`).
//!
//! The writer here commits while the engine compacts: once more right after each window's
//! first level-1 file, which is how a window once gained a second one and where the skip
//! happened; a level is now compacted once per window, so the commit lands in the next one.
//! The run stops with three level-2 files above level 3's newest, so Go's first compaction
//! into level 3 has to read across the places a hole would be.
//!
//! The second test shows what Go does at a hole this engine left alone. One of those level-2
//! files is taken away while level 1 still holds its transactions. The Rust engine then runs on
//! the replica and does not write the file again; Go through v0.5.19 refuses the hole, at once
//! and by name, and Go from upstream 27b5e33da (#1673) on, v0.5.20 and later, compacts up to
//! it, warns and goes on after it (`GoBuild::compacts_past_a_hole`). Every restore, Go's and
//! ours, returns the same pages: its plan takes level 1 there.
//!
//! The third test shows the one hole that costs data under Go: a range level 1 lost and only
//! level 0 still holds. Every Go deletes a level-0 file once it is old enough and ends at or
//! below level 1's newest transaction (`enforceL0Retention`, `db.go`), whether or not a
//! level-1 file holds it. No Rust process runs between the loss and Go's start, so the test
//! says what Go does with the shape, whatever this engine does with it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use lsr_compat::{
    AppFixture, BEYOND_A_RUN, Chain, GoBuild, GoRestore, PageEncoding, Point, Remote, ReplicaFile,
    Replicator, STEP_MS, Schedule, Shape, Target, Written, builds_in, clock_ending_now, fresh,
    go_restore, hash_pages, integrity_check, list, real_now_ms, restore_replica, restore_with_go,
    rust_restore, snapshots, wait_until, write_config_for,
};
use lsr_core::{
    Event, FileKey, L0Retention, MaintainedEvent, Maintenance, PlanOutcome, RestoreError,
    RestoreTarget,
};

/// The longest level, in milliseconds: level 3 compacts every 8 seconds, level 2 every 2.
const LEVEL_THREE_MS: i64 = 8000;
/// 23 seconds of commits: the run crosses two of level 3's windows and ends late in a third.
const COMMITS: u32 = 230;

/// Levels of 1 and 2 seconds under a level 3 of `level_three` seconds.
fn schedule(level_three: u64) -> Maintenance {
    let secs = Duration::from_secs;
    Maintenance::new(
        vec![secs(1), secs(2), secs(level_three)],
        secs(172_800),
        secs(172_800),
        L0Retention::After(secs(2)),
    )
    .expect("schedule")
}

/// The same levels for Go, and no snapshot of its own: it works with the levels as they are.
const GO_SCHEDULE: Schedule<'static> = Schedule {
    levels: &["1s", "2s", "8s"],
    snapshot_interval: BEYOND_A_RUN,
    snapshot_retention: BEYOND_A_RUN,
};

/// A start such that the run ends half a second before one of level 3's windows opens, at
/// least a second ago: levels 2 and 1 have compacted three times since level 3 last did.
fn start_ms() -> i64 {
    let latest = real_now_ms().expect("clock").saturating_sub(1000);
    let window = latest
        .div_euclid(LEVEL_THREE_MS)
        .saturating_mul(LEVEL_THREE_MS);
    let end = window.saturating_sub(500);
    end.saturating_sub(STEP_MS.saturating_mul(i64::from(COMMITS)))
}

fn level_one_output(event: &Event) -> Option<FileKey> {
    if let Event::Maintained {
        event: MaintainedEvent::Compacted(info),
        ..
    } = event
        && info.key.level().get() == 1
    {
        return Some(info.key);
    }
    None
}

/// A writer that commits every tenth of a second, and once more right after the first
/// level-1 file each of those commits brings.
fn write_levels() -> Written {
    let fixture = AppFixture::create(4096, 3).expect("fixture");
    let mut chain = Chain::start_scheduled(fixture, start_ms(), schedule(8)).expect("start");
    for _ in 0..COMMITS {
        chain
            .fixture
            .commit(Shape::Insert { bytes: 64 })
            .expect("commit");
        let mut landed = false;
        chain
            .catch_up_with(|chain, event| {
                if !landed && level_one_output(event).is_some() {
                    landed = true;
                    chain.fixture.commit(Shape::Tiny)?;
                }
                Ok(())
            })
            .expect("catch up");
    }
    chain.finish().expect("finish")
}

fn ranges(replica: &Path, level: u8) -> Vec<(u64, u64)> {
    list(replica)
        .expect("list")
        .files
        .iter()
        .filter(|file| file.key.level().get() == level)
        .map(|file| (file.key.range().min().get(), file.key.range().max().get()))
        .collect()
}

/// The first two neighbours where the later does not start right after the earlier ends.
fn first_hole(ranges: &[(u64, u64)]) -> Option<((u64, u64), (u64, u64))> {
    let pairs = ranges.iter().zip(ranges.iter().skip(1));
    pairs
        .into_iter()
        .find_map(|(a, b)| (b.0 != a.1.saturating_add(1)).then_some((*a, *b)))
}

fn pages(path: &Path) -> Vec<String> {
    integrity_check(path).expect("integrity_check");
    hash_pages(path).expect("hash").page_hashes
}

/// What the run must have reached for the Go half to mean anything: several level-2 files
/// for Go's level 3 to read. A level is compacted once per window, so level 1 no longer gains
/// two files in one window here (it takes a backlog of more than 32 level-0 files, which the
/// simulator's `level_holes` scenario builds); the writer's extra commit after each level-1
/// file stays, since the engine's next windows still have to take it
/// (`docs/decisions/D242.md`).
fn assert_shape(written: &Written) {
    let replica = &written.fixture.replica;
    let three = ranges(replica, 3).last().expect("level 3").1;
    let above = ranges(replica, 2).iter().filter(|r| r.0 > three).count();
    assert!(above >= 3, "{above} level-2 files above level 3's newest");
}

/// Needs no Go: every level the engine wrote under the writer is whole.
#[test]
#[ignore = "runs 230 commits; just compat"]
fn levels_written_under_a_writer_have_no_hole() {
    let written = write_levels();
    assert_shape(&written);
    for level in 1..=3 {
        let ranges = ranges(&written.fixture.replica, level);
        assert!(ranges.len() >= 3, "level {level} holds {ranges:?}");
        assert_eq!(first_hole(&ranges), None, "level {level}: {ranges:?}");
    }
}

fn go_config(fixture: &AppFixture) -> PathBuf {
    let config = fixture.dir().join("go.yml");
    let remote = Remote::Dir(fixture.replica.clone());
    write_config_for(&config, &fixture.db, &remote, GO_SCHEDULE).expect("config");
    config
}

/// Runs `build` on the fixture until its level 3 holds everything level 2 held when it
/// started, or it logs that a compaction failed. Returns those log lines: none when it
/// compacted. Go compacts each level when it starts: level 3's newest file is older than its
/// window.
fn go_compacts(build: &GoBuild, fixture: &AppFixture, log: &str) -> Vec<String> {
    let bin = build.binary().expect("the build under test is present");
    let replica = &fixture.replica;
    let two = ranges(replica, 2).last().expect("level 2").1;
    let mut go =
        Replicator::start(&bin, &go_config(fixture), &fixture.dir().join(log)).expect("start");
    let refused = |go: &Replicator| -> Vec<String> {
        let log = go.log_text();
        let failed = log
            .lines()
            .filter(|line| line.contains("compaction failed"));
        failed.map(str::to_owned).collect()
    };
    wait_until(
        "Go's compaction into level 3",
        Duration::from_secs(60),
        || {
            go.ensure_running()?;
            let reached = ranges(replica, 3).last().is_some_and(|r| r.1 >= two);
            Ok(reached || !refused(&go).is_empty())
        },
    )
    .map_err(|err| go.explain(err))
    .expect("Go compacts level 2 into level 3, or says why not");
    let said = refused(&go);
    go.stop().expect("stop");
    said
}

/// Go and Rust both restore the newest state from the fixture's replica to `want`.
fn both_restore(build: &GoBuild, fixture: &AppFixture, want: &[String], tag: &str) {
    let name = build.name();
    let bin = build.binary().expect("the build under test is present");
    let out = fixture.dir().join(format!("go-{tag}.db"));
    let restored = restore_with_go(&bin, &go_config(fixture), &fixture.db, &out, Target::Latest);
    assert_eq!(
        restored.expect("Go runs"),
        GoRestore::Restored,
        "{name} {tag}"
    );
    assert_eq!(pages(&out), want, "{name} {tag}");
    let rs = fixture.dir().join(format!("rs-{tag}.db"));
    restore_replica(&fixture.replica, RestoreTarget::Latest, &rs)
        .expect("sink")
        .expect("Rust restores");
    assert_eq!(pages(&rs), want, "{name} {tag}");
}

fn go_compacts_and_restores(build: &GoBuild) {
    let name = build.name();
    let written = write_levels();
    assert_shape(&written);
    let refused = go_compacts(build, &written.fixture, "go.log");
    assert_eq!(refused, Vec::<String>::new(), "{name}");
    for level in 1..=3 {
        let ranges = ranges(&written.fixture.replica, level);
        assert_eq!(
            first_hole(&ranges),
            None,
            "{name} level {level}: {ranges:?}"
        );
    }
    let want = &written.points.last().expect("points").page_hashes;
    both_restore(build, &written.fixture, want, "after");
}

/// A replica with a hole in level 2, level 1 still holding its transactions.
struct Holed {
    fixture: AppFixture,
    /// The level-2 file that was taken away.
    gone: PathBuf,
    /// The level-2 files above level 3's newest, the missing one included.
    above: Vec<ReplicaFile>,
    /// The newest state's pages.
    want: Vec<String>,
}

/// The replica an engine that skipped a level-1 file left: one of the level-2 files above
/// level 3's newest is gone.
fn holed() -> Holed {
    let written = write_levels();
    assert_shape(&written);
    let want = written.points.last().expect("points").page_hashes.clone();
    let fixture = written.fixture;
    let three = ranges(&fixture.replica, 3).last().expect("level 3").1;
    let above: Vec<ReplicaFile> = list(&fixture.replica)
        .expect("list")
        .files
        .into_iter()
        .filter(|file| file.key.level().get() == 2 && file.key.range().min().get() > three)
        .collect();
    let gone = fixture.replica.join(&above[1].rel);
    std::fs::remove_file(&gone).expect("remove a level-2 file");
    Holed {
        fixture,
        gone,
        above,
        want,
    }
}

/// Starts the Rust engine on the fixture with a level 3 whose window, a day long, stays closed
/// during the run, so level 2 keeps the files Go is to compact.
fn run_rust(fixture: AppFixture) -> AppFixture {
    let now = real_now_ms().expect("clock");
    let mut chain = Chain::start_scheduled(fixture, now, schedule(86_400)).expect("start");
    chain.settle().expect("the engine boots and settles");
    chain.finish().expect("finish").fixture
}

/// The log lines in which Go says it stopped a compaction at a hole.
fn hole_warnings(fixture: &AppFixture, log: &str) -> Vec<String> {
    let log = std::fs::read_to_string(fixture.dir().join(log)).expect("Go's log");
    log.lines()
        .filter(|line| line.contains("compacting contiguous inputs before TXID gap"))
        .map(str::to_owned)
        .collect()
}

/// The hole at `level`: the last transaction before it and the first after it.
fn hole_at(fixture: &AppFixture, level: u8) -> Option<(u64, u64)> {
    first_hole(&ranges(&fixture.replica, level)).map(|(before, after)| (before.1, after.0))
}

/// Go up to v0.5.19 refuses the hole by name and still restores.
fn go_refuses_a_hole(build: &GoBuild, fixture: &AppFixture, want: &[String]) {
    let name = build.name();
    // The checker can fail: this is the line the first test asserts Go never logs.
    let said = go_compacts(build, fixture, "go-hole.log");
    assert!(
        said.iter()
            .any(|line| line.contains("non-contiguous transaction ids in input files")),
        "{name} read across a hole, or refused for another reason: {said:?}"
    );
    // The hole costs Go's restore nothing: its plan takes level 1 there.
    both_restore(build, fixture, want, "hole");
}

/// Go from `HOLE_PASSED_COMMIT` on compacts up to the hole, warns, and goes on after it: level
/// 3 then has the same hole. Restores take level 1 there.
fn go_passes_a_hole(build: &GoBuild, fixture: &AppFixture, hole: (u64, u64), want: &[String]) {
    let name = build.name();
    let refused = go_compacts(build, fixture, "go-hole.log");
    assert_eq!(refused, Vec::<String>::new(), "{name}");
    let warned = hole_warnings(fixture, "go-hole.log");
    assert!(!warned.is_empty(), "{name} passed a hole without a warning");
    assert_eq!(hole_at(fixture, 3), Some(hole), "{name}: level 3's hole");
    both_restore(build, fixture, want, "passed");
}

fn rust_leaves_a_hole_and_go_meets_it(build: &GoBuild) {
    let name = build.name();
    let Holed {
        fixture,
        gone,
        above,
        want,
    } = holed();
    let hole = (
        above[0].key.range().max().get(),
        above[2].key.range().min().get(),
    );
    let fixture = run_rust(fixture);
    assert!(
        !gone.is_file(),
        "{name}: {} was written again",
        gone.display()
    );
    assert_eq!(hole_at(&fixture, 2), Some(hole), "{name}: level 2's hole");
    both_restore(build, &fixture, &want, "left");
    if build.compacts_past_a_hole() {
        go_passes_a_hole(build, &fixture, hole, &want);
    } else {
        go_refuses_a_hole(build, &fixture, &want);
    }
}

/// Six seconds of commits: several one-second level-1 files.
const LEVEL_ONE_COMMITS: u32 = 60;

/// One compaction level of a second, and no snapshot of Go's own.
const LEVEL_ONE_ONLY: Schedule<'static> = Schedule {
    levels: &["1s"],
    snapshot_interval: BEYOND_A_RUN,
    snapshot_retention: BEYOND_A_RUN,
};

/// A replica the Rust engine wrote with every level-0 file still there, and a level-1 file in
/// the middle taken away after the engine stopped: level 0 alone holds its transactions.
/// Returns what was written and the transactions of the missing file. Level 1 is the only
/// compaction level, so no higher level holds them either.
fn level_one_with_a_hole() -> (Written, (u64, u64)) {
    let secs = Duration::from_secs;
    let maintenance = Maintenance::new(vec![secs(1)], secs(7200), secs(7200), L0Retention::Keep)
        .expect("schedule");
    let fixture = AppFixture::create(4096, 3).expect("fixture");
    let start = clock_ending_now(LEVEL_ONE_COMMITS).expect("clock");
    let mut chain = Chain::start_scheduled(fixture, start, maintenance).expect("start");
    for _ in 0..LEVEL_ONE_COMMITS {
        chain.commit(Shape::Insert { bytes: 64 }).expect("commit");
    }
    let written = chain.finish().expect("finish");
    let replica = &written.fixture.replica;
    let one: Vec<ReplicaFile> = list(replica)
        .expect("list")
        .files
        .into_iter()
        .filter(|file| file.key.level().get() == 1)
        .collect();
    assert!(one.len() >= 4, "level 1 holds {one:?}");
    let gone = &one[2];
    std::fs::remove_file(replica.join(&gone.rel)).expect("remove a level-1 file");
    let range = gone.key.range();
    let hole = (range.min().get(), range.max().get());
    assert!(!level_zero_inside(replica, hole).is_empty(), "{hole:?}");
    (written, hole)
}

/// The level-0 files that lie inside `hole`.
fn level_zero_inside(replica: &Path, hole: (u64, u64)) -> Vec<(u64, u64)> {
    let mut inside = ranges(replica, 0);
    inside.retain(|range| range.0 >= hole.0 && range.1 <= hole.1);
    inside
}

/// Go deletes the level-0 files inside level 1's hole, the only ones that hold those
/// transactions. A restore of the newest state, of one inside the hole, or of one after it
/// worked before Go ran and is refused after; a state before the hole still restores.
fn go_deletes_what_only_level_zero_holds(build: &GoBuild) {
    let name = build.name();
    let bin = build.binary().expect("the build under test is present");
    let (written, hole) = level_one_with_a_hole();
    let fixture = &written.fixture;
    let replica = &fixture.replica;
    let points = &written.points;
    let newest = points.last().expect("points");
    let within = |point: &&Point| (hole.0..=hole.1).contains(&point.txid.get());
    let inside = points.iter().rfind(within).expect("a point in the hole");
    let below = |point: &&Point| point.txid.get().checked_add(1) == Some(hole.0);
    let before = points.iter().find(below).expect("a point before the hole");
    // The end of the level-1 file right after the hole: only the hole keeps it from restoring.
    let after = ranges(replica, 1).into_iter().find(|r| r.0 > hole.1);
    let after = after.expect("a level-1 file after the hole").1;
    let later = points.iter().find(|point| point.txid.get() == after);
    let later = later.expect("a point where that file ends");
    assert!(later.txid < newest.txid, "{name}: {after} is the newest");
    let at = RestoreTarget::Txid;

    let whole = rust_restore(fixture, RestoreTarget::Latest, "rs-whole.db");
    assert_eq!(whole, newest.page_hashes, "{name}");
    let whole = rust_restore(fixture, at(inside.txid), "rs-whole-inside.db");
    assert_eq!(whole, inside.page_hashes, "{name}");
    let whole = rust_restore(fixture, at(later.txid), "rs-whole-later.db");
    assert_eq!(whole, later.page_hashes, "{name}");

    // Both keys are Go's own, five minutes and fifteen seconds by default.
    let config = fixture.dir().join("go-level-one.yml");
    let remote = Remote::Dir(replica.clone());
    write_config_for(&config, &fixture.db, &remote, LEVEL_ONE_ONLY).expect("config");
    let text = std::fs::read_to_string(&config).expect("config");
    let text = format!("l0-retention: 1s\nl0-retention-check-interval: 1s\n{text}");
    std::fs::write(&config, text).expect("config");

    let snapshots_before = snapshots(replica).expect("list");
    let log = fixture.dir().join("go-level-one.log");
    let mut go = Replicator::start(&bin, &config, &log).expect("start");
    wait_until(
        "Go to delete the level-0 files in level 1's hole",
        Duration::from_secs(60),
        || {
            go.ensure_running()?;
            Ok(level_zero_inside(replica, hole).is_empty())
        },
    )
    .map_err(|err| go.explain(err))
    .expect("Go deletes level-0 files no level-1 file holds");
    go.stop().expect("stop");
    // A snapshot past the hole would make the newest state restore again.
    assert_eq!(
        snapshots(replica).expect("list"),
        snapshots_before,
        "{name}"
    );

    let txid = |point: &Point| Target::Txid {
        txid: point.txid.get(),
    };
    for target in [Target::Latest, txid(inside), txid(later)] {
        let out = fresh(fixture, "go-lost.db");
        let refused = restore_with_go(&bin, &config, &fixture.db, &out, target).expect("Go runs");
        assert!(
            matches!(refused, GoRestore::Refused { .. }),
            "{name} {target:?}: {refused:?}"
        );
    }
    for target in [RestoreTarget::Latest, at(later.txid)] {
        let out = fresh(fixture, "rs-lost.db");
        let refused = restore_replica(replica, target, &out).expect("sink");
        assert!(
            matches!(&refused, Err(RestoreError::NoPlan(no))
                if matches!(no.outcome(), PlanOutcome::Gap { .. })),
            "{name} {target:?}: {refused:?}"
        );
    }
    let kept = go_restore(&bin, &config, fixture, txid(before), "go-before.db");
    assert_eq!(kept, before.page_hashes, "{name}");
    let kept = rust_restore(fixture, at(before.txid), "rs-before.db");
    assert_eq!(kept, before.page_hashes, "{name}");
}

/// The tests that run the Go builds under test (`LSR_COMPAT_VERSIONS`).
/// `just compat-live` selects the tests by this module (`test(/(^|::)live::/)`).
mod live {
    use super::*;

    /// Every build that reads Rust's files runs its own compaction over levels 1 to 3 as the
    /// Rust engine left them under a writer, logs no refusal, and restores the database.
    #[test]
    #[ignore = "runs the Go binaries; just compat"]
    fn go_compacts_and_restores_levels_rust_wrote_under_a_writer() {
        let builds = builds_in(PageEncoding::Block);
        if builds.is_empty() {
            println!(
                "no block-encoding build under test: a frame-encoding Go cannot read Rust's files"
            );
            return;
        }
        for build in &builds {
            go_compacts_and_restores(build);
        }
    }

    /// The Rust engine leaves a hole in level 2 above level 3's newest file. A Go build then
    /// refuses the compaction by name or goes past the hole with a warning, as its version
    /// does, and both restore the same pages throughout.
    #[test]
    #[ignore = "runs the Go binaries; just compat"]
    fn go_meets_a_hole_rust_left_in_a_level_and_restores_the_same_pages() {
        let builds = builds_in(PageEncoding::Block);
        if builds.is_empty() {
            println!(
                "no block-encoding build under test: a frame-encoding Go cannot read Rust's files"
            );
            return;
        }
        for build in &builds {
            rust_leaves_a_hole_and_go_meets_it(build);
        }
    }

    /// A hole in level 1 that only level 0 covers is data under Go: every build deletes the
    /// level-0 files inside it, and the newest state no longer restores.
    #[test]
    #[ignore = "runs the Go binaries; just compat"]
    fn go_deletes_level_zero_files_inside_a_hole_in_level_one() {
        let builds = builds_in(PageEncoding::Block);
        if builds.is_empty() {
            println!(
                "no block-encoding build under test: a frame-encoding Go cannot read Rust's files"
            );
            return;
        }
        for build in &builds {
            go_deletes_what_only_level_zero_holds(build);
        }
    }
}
