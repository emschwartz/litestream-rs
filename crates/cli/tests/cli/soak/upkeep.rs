//! What a check holds the maintenance half of `lsr replicate` to, judged from what the replica
//! lists and what the process holds. Each rule is a function of what was seen, so the ones that
//! take hours to fire in a soak have tests of their own.

use std::fmt;
use std::time::Duration;

use lsr_core::Level;

/// The shortest stretch without a gain that counts: two intervals of a compressed schedule are a
/// couple of seconds, which one stall of a loaded machine can fill.
const MIN_STALL: Duration = Duration::from_secs(10);
/// A process figure is a finding once it passes this multiple of its first reading, and its floor.
const GROWTH: u64 = 4;
const RSS_FLOOR_KIB: u64 = 256 * 1024;
const THREADS_FLOOR: u64 = 64;
const FILES_FLOOR: u64 = 256;

/// How long work due `every` so often may be missing before a check calls it stopped.
fn overdue(every: Duration) -> Duration {
    every.saturating_mul(2).max(MIN_STALL)
}

/// When a compaction level last gained a file, as the checks saw it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Gain {
    /// The last transaction the level held.
    newest: u64,
    /// The newest acknowledged transaction then.
    head: u64,
    /// The time since the soak began.
    at: Duration,
}

/// Judges one compaction level at one check: `newest` is the last transaction it holds (0 when
/// empty), `head` the newest acknowledged one and `at` the time since the soak began. A level
/// that gained nothing for two intervals (at least `MIN_STALL`) although transactions were
/// acknowledged since is a finding. The first check only notes where the level stands.
pub(super) fn level(
    gain: &mut Option<Gain>,
    level: Level,
    every: Duration,
    at: Duration,
    head: u64,
    newest: u64,
) -> Option<String> {
    let seen = Gain { newest, head, at };
    let last = gain.get_or_insert(seen);
    if newest > last.newest || head <= last.head {
        *last = seen;
        return None;
    }
    let quiet = at.saturating_sub(last.at);
    if quiet < overdue(every) {
        return None;
    }
    let from = last.head;
    *last = seen;
    Some(format!(
        "level {level} (every {every:?}) gained no file in {} s, while the head went from {from:x} to {head:x}",
        quiet.as_secs()
    ))
}

/// One snapshot as a check listed it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Snapshot {
    /// The last transaction it holds.
    pub(super) txid: u64,
    /// How long ago it was written.
    pub(super) age: Duration,
}

/// Judges the snapshot level, `at` after the soak began: the newest snapshot is at most two
/// intervals old, and no other one older than the retention plus two intervals (retention runs
/// after a snapshot, and keeps the newest whatever its age).
pub(super) fn snapshots(
    every: Duration,
    retention: Duration,
    at: Duration,
    listed: &[Snapshot],
) -> Vec<String> {
    let mut findings = Vec::new();
    let newest = listed.iter().min_by_key(|s| s.age);
    match newest {
        Some(s) if s.age > overdue(every) => findings.push(format!(
            "the newest snapshot ({:x}) is {} s old, more than two intervals of {every:?}",
            s.txid,
            s.age.as_secs()
        )),
        None if at > overdue(every) => findings.push(format!(
            "no snapshot {} s into the run, more than two intervals of {every:?}",
            at.as_secs()
        )),
        Some(_) | None => {}
    }
    let limit = retention.saturating_add(overdue(every));
    let expired = listed
        .iter()
        .filter(|s| s.age > limit && newest.is_some_and(|n| n.txid != s.txid))
        .max_by_key(|s| s.age);
    if let Some(s) = expired {
        findings.push(format!(
            "snapshot {:x} is still listed {} s after it was written, past the retention of {retention:?} plus two intervals",
            s.txid,
            s.age.as_secs()
        ));
    }
    findings
}

/// Resident memory, threads and open files of one process; `None` for one that was not read.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Resources {
    pub(super) rss_kib: Option<u64>,
    pub(super) threads: Option<u64>,
    pub(super) files: Option<u64>,
}

impl Resources {
    /// `self` with each figure it lacks taken from `later`: the first reading of each.
    pub(super) fn or(self, later: Self) -> Self {
        Self {
            rss_kib: self.rss_kib.or(later.rss_kib),
            threads: self.threads.or(later.threads),
            files: self.files.or(later.files),
        }
    }

    /// A finding for each figure that passed both [`GROWTH`] times its `first` reading and its floor.
    pub(super) fn outgrown(self, first: Self) -> Vec<String> {
        [
            ("resident KiB", self.rss_kib, first.rss_kib, RSS_FLOOR_KIB),
            ("threads", self.threads, first.threads, THREADS_FLOOR),
            ("open files", self.files, first.files, FILES_FLOOR),
        ]
        .into_iter()
        .filter_map(|(what, now, first, floor)| {
            let (now, first) = (now?, first?);
            (now > first.saturating_mul(GROWTH).max(floor)).then(|| {
                format!(
                    "lsr {what}: {now}, more than {GROWTH} times the first check's {first} and above {floor}"
                )
            })
        })
        .collect()
    }
}

impl fmt::Display for Resources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |v: Option<u64>| v.map_or_else(|| "unread".to_owned(), |v| v.to_string());
        write!(
            f,
            "rss_kib {} threads {} files {}",
            show(self.rss_kib),
            show(self.threads),
            show(self.files)
        )
    }
}

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

#[test]
fn a_level_is_a_finding_only_when_it_stops_gaining_while_the_head_moves() {
    let mut gain = None;
    let mut judge = |at, head, newest| level(&mut gain, Level::ALL[1], secs(30), at, head, newest);
    assert_eq!(judge(secs(0), 10, 0), None, "the first check");
    assert_eq!(judge(secs(3600), 500, 480), None, "it gained");
    assert_eq!(judge(secs(3659), 600, 480), None, "not yet two intervals");
    let finding = judge(secs(3660), 600, 480).expect("two intervals without a gain");
    assert!(finding.contains("from 1f4 to 258"), "{finding}");
    assert_eq!(
        judge(secs(3661), 601, 480),
        None,
        "the stretch starts again"
    );
    assert!(judge(secs(3720), 601, 480).is_some());
    assert_eq!(
        judge(secs(7200), 601, 480),
        None,
        "no commit, nothing to compact"
    );
    assert_eq!(
        judge(secs(7259), 602, 480),
        None,
        "the idle time does not count"
    );
    assert!(judge(secs(7260), 602, 480).is_some());
}

#[test]
fn a_snapshot_that_is_late_missing_or_kept_too_long_is_a_finding() {
    let judge = |at, ages: &[(u64, u64)]| {
        let listed: Vec<_> = ages
            .iter()
            .map(|&(txid, age)| Snapshot {
                txid,
                age: secs(age),
            })
            .collect();
        snapshots(secs(3600), secs(6 * 3600), secs(at), &listed)
    };
    assert_eq!(judge(7200, &[]), Vec::<String>::new());
    assert!(judge(7201, &[])[0].starts_with("no snapshot"));
    assert_eq!(
        judge(90_000, &[(9, 7200), (5, 8 * 3600)]),
        Vec::<String>::new()
    );
    let late = judge(90_000, &[(9, 7201)]);
    assert!(
        late.len() == 1 && late[0].contains("newest snapshot (9)"),
        "{late:?}"
    );
    let kept = judge(90_000, &[(9, 10), (5, 8 * 3600 + 1)]);
    assert!(
        kept.len() == 1 && kept[0].starts_with("snapshot 5 "),
        "{kept:?}"
    );
    // Retention keeps the newest whatever its age: only its lateness is a finding.
    assert_eq!(judge(90_000, &[(9, 30_000)]).len(), 1);
}

#[test]
fn a_process_figure_is_a_finding_past_four_times_the_first_and_past_its_floor() {
    let read = |rss_kib, threads, files| Resources {
        rss_kib: Some(rss_kib),
        threads: Some(threads),
        files: Some(files),
    };
    let first = read(100_000, 4, 100);
    // Four times the first but under the floor, or over the floor but not four times.
    assert_eq!(read(262_144, 64, 400).outgrown(first), Vec::<String>::new());
    assert_eq!(read(400_000, 16, 300).outgrown(first), Vec::<String>::new());
    assert_eq!(read(400_001, 65, 401).outgrown(first).len(), 3);
    assert_eq!(Resources::default().outgrown(first), Vec::<String>::new());
    let later = Resources::default().or(first);
    assert_eq!(later.files, Some(100));
}
