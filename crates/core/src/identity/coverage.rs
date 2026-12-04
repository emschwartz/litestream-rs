//! How often the counter walk finds the replica's newest counter bump within its cap, measured
//! on a model of the files a replica holds under Go's default schedule: one level-0 file per
//! second with a write, a counter bump at each 60-second checkpoint that had writes, level 1
//! every 30 s, level 2 every 5 min, level 3 every hour, level-0 files kept 5 min after level 1
//! holds them, and staging holding what level 1 does not yet hold plus the newest staged file.
//! The restore chain is the real planner's. File sizes are not modelled: the byte cap is a
//! separate limit (`docs/decisions/D397.md`).

use lsr_ltx::{Timestamp, TxidRange};

use super::COUNTER_FILES;
use crate::inventory::Inventory;
use crate::layout::{CreatedAt, FileInfo, FileKey, Level, ListedTime};
use crate::plan::{KeyTarget, plan};
use lsr_ltx::Txid;

/// The replica and staging at the moment the engine stopped.
struct Stopped {
    files: Vec<FileInfo>,
    /// The first transaction staging holds, every one after it to the tip staged too.
    staged_from: u64,
    tip: u64,
    /// The newest counter bump.
    bump: Option<u64>,
}

fn info(level: u8, min: u64, max: u64, second: u64) -> FileInfo {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    FileInfo {
        key: FileKey::new(Level::new(level).unwrap(), range),
        size: 1,
        listed: ListedTime::Created(CreatedAt::mtime(Timestamp::from_unix_millis(
            i64::try_from(second * 1000).unwrap(),
        ))),
    }
}

/// Runs the schedule from second 1 to `stop`, writing in the seconds `writes` names.
fn run(stop: u64, writes: impl Fn(u64) -> bool) -> Stopped {
    // Transaction 1 is the database as first snapshotted.
    let mut files = vec![info(9, 1, 1, 0)];
    let mut next = 2_u64;
    let mut dirty = false;
    let mut bump = None;
    // The newest transaction each of levels 1 to 3 holds.
    let mut ends = [1_u64; 4];
    // When level 1 came to hold each end, for level-0 retention.
    let mut level_one_at: Vec<(u64, u64)> = vec![(0, 1)];
    for second in 1..=stop {
        if writes(second) {
            files.push(info(0, next, next, second));
            next += 1;
            dirty = true;
        }
        if second % 60 == 0 && dirty {
            files.push(info(0, next, next, second));
            bump = Some(next);
            next += 1;
            dirty = false;
        }
        for (level, period) in [(1_usize, 30), (2, 300), (3, 3600)] {
            if second % period != 0 {
                continue;
            }
            let end = if level == 1 {
                next - 1
            } else {
                ends[level - 1]
            };
            if end > ends[level] {
                files.push(info(
                    u8::try_from(level).unwrap(),
                    ends[level] + 1,
                    end,
                    second,
                ));
                ends[level] = end;
                if level == 1 {
                    level_one_at.push((second, end));
                }
            }
        }
    }
    // Level-0 files level 1 has held for 5 minutes are gone from the replica.
    let expired = level_one_at
        .iter()
        .filter(|(at, _)| *at + 300 <= stop)
        .map(|(_, end)| *end)
        .max()
        .unwrap_or(0);
    files.retain(|file| file.key.level() != Level::ZERO || file.key.range().max().get() > expired);
    let tip = next - 1;
    Stopped {
        files,
        staged_from: (ends[1] + 1).min(tip),
        tip,
        bump,
    }
}

/// The replica files the walk reads to reach the newest bump: 0 when staging holds it.
fn reads(stopped: &Stopped) -> usize {
    let bump = stopped.bump.unwrap();
    if bump >= stopped.staged_from {
        return 0;
    }
    let inventory = Inventory::from_files(stopped.files.iter().copied()).unwrap();
    let chain = plan(&inventory, KeyTarget::Txid(Txid::new(stopped.tip).unwrap()))
        .into_chain()
        .unwrap();
    let below = chain
        .files()
        .iter()
        .rev()
        .filter(|file| file.key.range().min().get() < stopped.staged_from);
    for (n, file) in below.enumerate() {
        let range = file.key.range();
        if (range.min().get()..=range.max().get()).contains(&bump) {
            return n + 1;
        }
    }
    usize::MAX
}

/// Of the stops at each second in `stops` (every seventh second: seven shares no factor with the 30, 60 and 300 second marks, so every phase of the schedule is sampled), how many reach the bump within the cap, and the
/// most replica files any of them reads.
fn coverage(
    stops: impl Iterator<Item = u64>,
    writes: impl Fn(u64) -> bool + Copy,
) -> (usize, usize, usize) {
    let (mut covered, mut most, mut all) = (0, 0, 0);
    for stop in stops {
        let n = reads(&run(stop, writes));
        all += 1;
        most = most.max(n);
        if n <= COUNTER_FILES {
            covered += 1;
        }
    }
    (covered, all, most)
}

/// A writer that commits every second, stopped at any second of its second hour (an ordinary
/// restart, or the application's last close deleting the WAL with no bump after its last
/// write): the bump is always within two replica files, never in staging alone.
#[test]
fn a_steady_writer_stopped_at_any_second_has_its_bump_within_the_cap() {
    let (covered, all, most) = coverage((3601..=7200).step_by(7), |_| true);
    eprintln!("steady: {covered}/{all} within {COUNTER_FILES} files, most {most}");
    assert_eq!((covered, all), (515, 515));
    assert!(most <= 2, "{most}");
}

/// A writer that commits every tenth second: the same.
#[test]
fn a_sparse_writer_stopped_at_any_second_has_its_bump_within_the_cap() {
    let (covered, all, most) = coverage((3601..=7200).step_by(7), |second| second % 10 == 0);
    eprintln!("sparse: {covered}/{all} within {COUNTER_FILES} files, most {most}");
    assert_eq!((covered, all), (515, 515));
    assert!(most <= 2, "{most}");
}

/// Writes for half an hour, then an idle stretch of up to two hours before the stop: the
/// checkpoint after the last write bumps the counter, and that bump is the newest staged file,
/// which staging always keeps, so the walk reads no replica file.
#[test]
fn after_an_idle_stretch_the_bump_is_in_staging() {
    let (covered, all, most) = coverage((1801..=9000).step_by(7), |second| second <= 1790);
    eprintln!("idle: {covered}/{all} within {COUNTER_FILES} files, most {most}");
    assert_eq!((covered, all, most), (1029, 1029, 0));
}
