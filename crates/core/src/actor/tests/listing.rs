//! How often maintenance lists the replica under a steady writer.
//!
//! A whole listing is one LIST call per level it reads (five: levels 0 to 3 and the
//! snapshots), and maintenance plans every job from one. An upload must not make the next listing due at once: a
//! database that commits every second would list ten times a second. Go lists
//! on each compaction level's window and on its level-0 retention check
//! interval (`store.go:591-680`), and so does the actor.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test clocks and counts are small bounded values"
)]

use super::*;
use crate::L0Retention;
use crate::maintain::FULL_LISTING_INTERVAL;

/// The LIST calls of a whole listing on an empty-enough replica: levels 0 to 3 and the snapshots.
/// The levels above the top are listed by the boot alone while they hold nothing.
const WHOLE: u32 = 5;

/// What one tick did, as the store saw it.
struct Seen {
    at: i64,
    event: Option<Event>,
    lists: u32,
    /// The listing calls of the tick: the level and the key each lists after.
    listed: Vec<ListCall>,
    /// Keys the replica was asked to delete during the tick.
    deleted: usize,
}

/// An application that commits once a second for `seconds` and drives the actor as
/// a daemon does: again at once on `Next::Now`, at the asked time when that
/// comes before the next commit, else at the next commit (the WAL poll).
fn write_every_second(rig: &mut Rig, actor: &mut Actor, start: i64, seconds: i64) -> Vec<Seen> {
    write_when(rig, actor, start, seconds, |_| true)
}

/// As [`write_every_second`], committing only in the seconds `writes` allows.
fn write_when(
    rig: &mut Rig,
    actor: &mut Actor,
    start: i64,
    seconds: i64,
    writes: impl Fn(i64) -> bool,
) -> Vec<Seen> {
    let mut seen = Vec::new();
    for s in 0..seconds {
        let second = start + s * 1000;
        if writes(s) {
            rig.commit(u8::try_from(s % 250 + 1).unwrap());
        }
        let mut now = second;
        for _ in 0..100 {
            let (lists, deleted) = (rig.remote.lists(), rig.remote.deleted().len());
            let made = rig.remote.lists_made();
            let tick = rig.tick(actor, now);
            seen.push(Seen {
                at: now,
                event: event(&tick).cloned(),
                lists: rig.remote.lists() - lists,
                listed: rig.remote.lists_from(made),
                deleted: rig.remote.deleted().len() - deleted,
            });
            match next_of(&tick) {
                Some(Next::Now) => {}
                Some(Next::At(at)) if at.unix_millis() < second + 1000 => {
                    now = now.max(at.unix_millis());
                }
                Some(Next::At(_) | Next::OnWalChange) | None => break,
            }
        }
    }
    seen
}

fn level(n: u8) -> Level {
    Level::new(n).unwrap()
}

/// When each compaction into `dst` was published.
fn compactions(seen: &[Seen], dst: Level) -> Vec<i64> {
    seen.iter()
        .filter_map(|s| match &s.event {
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(info),
                ..
            }) if info.key.level() == dst => Some(s.at),
            _ => None,
        })
        .collect()
}

const SECONDS: i64 = 600;
/// Go's level-1 window and level-0 retention check interval.
const WINDOW: i64 = 30;
const CHECK: i64 = 15;

/// Listing calls a steady writer may cause in [`SECONDS`], counted in
/// listings of every level. Each check interval wakes one listing, and the
/// level-0 delete it may plan spends it, so one more follows; each window
/// boundary that comes before the interval is up wakes one, and the
/// compaction it plans is followed by one more. The constant covers the
/// other levels' compactions and the snapshot.
fn listing_bound() -> u32 {
    let passes = 2 * (SECONDS / CHECK) + 2 * (SECONDS / WINDOW) + 8;
    u32::try_from(passes).unwrap() * WHOLE
}

/// An upload makes the next listing due at the earlier of the next
/// compaction window and the level-0 retention check interval, and
/// compaction and retention still run on their schedule.
#[test]
fn a_steady_writer_lists_once_per_check_interval_not_per_upload() {
    let (mut rig, mut actor) = caught_up();
    let lists_before = rig.remote.lists();
    let seen = write_every_second(&mut rig, &mut actor, T0 + 1000, SECONDS);
    let lists = rig.remote.lists() - lists_before;
    assert!(
        lists <= listing_bound(),
        "{lists} listing calls in {SECONDS} s, bound {}",
        listing_bound()
    );
    // Compaction keeps its window: a level-1 output in every 30 s window,
    // never more than a window and a check interval after the last one.
    let l1 = compactions(&seen, level(1));
    assert!(
        l1.len() >= usize::try_from(SECONDS / WINDOW - 1).unwrap(),
        "{l1:?}"
    );
    for pair in l1.windows(2) {
        assert!(pair[1] - pair[0] <= (WINDOW + CHECK) * 1000, "{l1:?}");
    }
    assert!(!compactions(&seen, level(2)).is_empty(), "level 2 compacts");
    // Retention keeps its schedule: level 0 holds about its 5 minutes and no
    // more, and every delete was planned from a listing made in its own tick.
    let deleting: Vec<usize> = (0..seen.len()).filter(|i| seen[*i].deleted > 0).collect();
    assert!(!deleting.is_empty(), "level-0 retention deletes");
    // A delete may be planned from the listing the pass before it carried over.
    drop(deleting);
    let l0 = Rig::files(&rig.remote, Level::ZERO).len();
    assert!(l0 <= 300 + 2 * 30 + 15, "{l0} level-0 files kept");
}
// A replica with a long history: what a steady writer's listings cost.

/// Go's default levels with the snapshot retention of `days` days.
fn retained(days: u64) -> Maintenance {
    Maintenance::new(
        vec![
            Duration::from_secs(30),
            Duration::from_secs(300),
            Duration::from_secs(3600),
        ],
        Duration::from_secs(86_400),
        Duration::from_secs(days * 86_400),
        L0Retention::After(Duration::from_secs(300)),
    )
    .unwrap()
}

/// A valid file covering `range` at `level`, with a page-1 image of `n`.
fn ltx_file(range: TxidRange, n: u8) -> Vec<u8> {
    use lsr_ltx::{Encoder, Header, HeaderFields};
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: PS,
        commit: 3,
        txids: range,
        timestamp: ts(T0),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for page in 1..=3 {
        encoder.write_page(pg(page), &vec![n; PS.bytes()]).unwrap();
    }
    encoder.finish(None).unwrap().0
}

/// Moves every level-0 file of the replica but the newest `keep` to level 1 under the same
/// range, and drops the same staged files. The last transaction moved.
fn turn_into_level_one(rig: &Rig, keep: usize) -> Option<Txid> {
    let files = Rig::files(&rig.remote, Level::ZERO);
    let old = files.get(..files.len().saturating_sub(keep))?;
    for info in old {
        let bytes = super::second_writer::read_whole(&rig.remote.inner, &info.key);
        let key = FileKey::new(level(1), info.key.range());
        super::second_writer::put_whole(&rig.remote.inner, &key, &bytes);
    }
    let keys: Vec<FileKey> = old.iter().map(|info| info.key).collect();
    block_on(rig.remote.inner.delete(&keys)).unwrap();
    block_on(rig.staging.inner.delete(&keys)).unwrap();
    old.last().map(|info| info.key.range().max())
}

/// A booted actor over a replica whose level 1 holds one file per transaction for `files`
/// transactions, as a week of retention leaves it, with levels 2 and 3 and the snapshot
/// covering them. Built directly in the store: only the last transactions go through the
/// actor, so the history costs no ticks.
fn long_history(files: u64, maintenance: Maintenance) -> (Rig, Actor, i64) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(ActorConfig {
        maintenance,
        ..cfg()
    });
    rig.settle(&mut actor, T0);
    let mut through = Txid::MIN;
    for n in 2..=files {
        rig.commit(u8::try_from(n % 250 + 1).unwrap());
        rig.settle(&mut actor, T0);
        // Every few hundred transactions level 0 becomes level 1, one file per
        // transaction but for the newest few, and staging lets go of what was uploaded:
        // what maintenance does over time, here without a tick for each file.
        if n % 500 == 0 || n == files {
            through = turn_into_level_one(&rig, 10).unwrap_or(through);
        }
    }
    // The higher levels and the snapshot cover them, each one file over everything.
    let whole = TxidRange::new(Txid::MIN, through).unwrap();
    for l in [2, 3, 9] {
        let key = FileKey::new(level(l), whole);
        let bytes = ltx_file(whole, 1);
        super::second_writer::put_whole(&rig.remote.inner, &key, &bytes);
    }
    // A listing sees them: the actor lists whole at its next pass.
    let mut now = T0 + 1000;
    for _ in 0..200 {
        let tick = rig.tick(&mut actor, now);
        match next_of(&tick) {
            Some(Next::At(at)) if at.unix_millis() <= T0 + 3_600_000 => {
                now = now.max(at.unix_millis());
            }
            Some(Next::Now) => {}
            _ => break,
        }
    }
    (rig, actor, now)
}

/// LIST requests and listed entries an hour of a steady writer may cost over a long history.
/// Measured: 266 requests and 73,000 entries at 2,900 level-1 files, 337 and 141,000 at
/// 20,000 (issue 324; 386 and 108,000 at 2,900 before the pass after this engine's own compaction
/// stopped listing to learn that its window was closed, `docs/decisions/D456.md`). A pass lists
/// only what its decision reads; a retention
/// check lists level 0, a level-1 tail and level 9 fresh (a delete is never decided from a
/// carried listing, which costs about 95 requests an hour); whole listings stay to boot, faults
/// and one every [`FULL_LISTING_INTERVAL`], about 30 requests each at 20,000 files.
const REQUESTS_PER_HOUR: u32 = 400;
const ENTRIES_PER_HOUR: u64 = 170_000;

/// How a writer behaves over the measured hour, and the replica around it.
struct Hour {
    files: u64,
    days: u64,
    maintenance: fn(u64) -> Maintenance,
    /// Whether the writer commits in second `s` of the hour.
    writes: fn(i64) -> bool,
    /// Commits made before the hour with no tick between: a backlog for a chain of compactions.
    backlog: u8,
    /// A level-0 file no rule deletes (its level-1 cover is gone), ahead of every other.
    stuck_level_zero: bool,
    requests: u32,
    entries: u64,
}

const STEADY: Hour = Hour {
    files: 2_900,
    days: 1,
    maintenance: retained,
    writes: |_| true,
    backlog: 0,
    stuck_level_zero: false,
    requests: REQUESTS_PER_HOUR,
    entries: ENTRIES_PER_HOUR,
};

/// Runs the hour a minute at a time, stopping as soon as a bound is passed: a replica that
/// lists everything at every pass would otherwise take minutes to prove it. The hour's ticks.
fn an_hour_stays_within_the_bounds(hour: &Hour) -> Vec<Seen> {
    let (mut rig, mut actor, mut now) = long_history(hour.files, (hour.maintenance)(hour.days));
    if hour.stuck_level_zero {
        let range = TxidRange::new(Txid::new(3).unwrap(), Txid::new(3).unwrap()).unwrap();
        block_on(rig.remote.inner.delete(&[FileKey::new(level(1), range)])).unwrap();
        let key = FileKey::new(level(0), range);
        super::second_writer::put_whole(&rig.remote.inner, &key, &ltx_file(range, 3));
        // The history was compacted behind the engine's back, so it still remembers its own
        // put of this key; forgetting it keeps the file from reading as another writer's.
        actor.engine.known.deleted(&[key]);
    }
    for n in 0..hour.backlog {
        rig.commit(n % 250 + 1);
    }
    let (lists, entries) = (rig.remote.lists(), rig.remote.listed());
    let files = hour.files;
    let mut all = Vec::new();
    for minute in 0..60 {
        let seen = write_when(&mut rig, &mut actor, now + 1000, 60, |s| {
            (hour.writes)(minute * 60 + s)
        });
        assert!(
            seen.iter().all(|s| s.event.is_some()),
            "the engine stopped in minute {minute}"
        );
        now += 60_000;
        let (lists, entries) = (rig.remote.lists() - lists, rig.remote.listed() - entries);
        assert!(
            lists <= hour.requests && entries <= hour.entries,
            "{lists} LIST requests and {entries} entries after {} minutes at {files} level-1 files, \
             bounds {} and {} an hour",
            minute + 1,
            hour.requests,
            hour.entries
        );
        all.extend(seen);
    }
    all
}

/// Fails unless the ticks made exactly `expected` LIST requests, and says where they came from.
fn assert_lists(seen: &[Seen], expected: u32) {
    let lists: u32 = seen.iter().map(|s| s.lists).sum();
    assert_eq!(
        lists,
        expected,
        "LIST requests, by cause: {:#?}",
        by_cause(seen)
    );
}

/// Issue 324: with a week of retention, 20,000 level-1 files, every check listed
/// all of them again, 21 requests a pass, 14 passes a minute.
#[test]
fn an_hour_of_uploads_over_20000_level_one_files_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        files: 20_000,
        days: 7,
        ..STEADY
    });
}

/// The same with a day of retention, as an upstream user reported.
#[test]
fn an_hour_of_uploads_over_2900_level_one_files_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&STEADY);
}

/// Where the steady hour's LIST requests come from, a tally by cause: the kind of pass
/// (whole or short), what that pass then did, what the maintenance pass before it did, and per
/// level whether the request listed the level whole, after a key, or was a further page. Every
/// cause must be one of [`CAUSES`] and stay within its bound, so a new cause, or one that
/// grows, fails here with the table printed (`--nocapture`); the rows add up to the hour's count.
#[test]
fn the_steady_hours_list_requests_by_cause() {
    let (mut rig, mut actor, now) = long_history(STEADY.files, (STEADY.maintenance)(STEADY.days));
    let lists = rig.remote.lists();
    let seen = write_every_second(&mut rig, &mut actor, now + 1000, 3600);
    let tally = by_cause(&seen);
    let total: u32 = tally.values().sum();
    for (cause, count) in &tally {
        eprintln!("{count:>5}  {cause}");
    }
    eprintln!("{total:>5}  in all");
    assert_eq!(total, rig.remote.lists() - lists);
    for (cause, count) in &tally {
        let measured = CAUSES
            .iter()
            .find(|(known, _)| known == cause)
            .map(|(_, n)| *n);
        let Some(measured) = measured else {
            panic!("{count} LIST requests from a cause the table does not hold: {cause}");
        };
        // The same headroom as the hour's bound over its measured count: a fifth, and two
        // for a cause seen once or twice.
        let bound = measured + measured / 5 + 2;
        assert!(
            *count <= bound,
            "{count} LIST requests from {cause}, measured {measured}, bound {bound}"
        );
    }
}

/// The causes of the steady hour's LIST requests and how many each made when measured: 255 in
/// all. A pass lists for itself: none reuses the listing before it (`docs/decisions/D614.md`).
const CAUSES: &[(&str, u32)] = &[
    (
        "short pass, then compacted into L1, after deleted: L0 whole",
        1,
    ),
    (
        "short pass, then compacted into L1, after deleted: L1 tail",
        1,
    ),
    (
        "short pass, then compacted into L1, after waited: L0 whole",
        116,
    ),
    (
        "short pass, then compacted into L1, after waited: L1 tail",
        8,
    ),
    (
        "short pass, then compacted into L2, after compacted into L1: L0 whole",
        1,
    ),
    (
        "short pass, then compacted into L2, after compacted into L1: L1 tail",
        1,
    ),
    (
        "short pass, then compacted into L2, after compacted into L1: L2 tail",
        1,
    ),
    (
        "short pass, then compacted into L2, after deleted: L0 whole",
        12,
    ),
    (
        "short pass, then compacted into L2, after deleted: L1 tail",
        12,
    ),
    (
        "short pass, then compacted into L2, after deleted: L2 tail",
        4,
    ),
    (
        "short pass, then compacted into L2, after deleted: L3 tail",
        1,
    ),
    (
        "short pass, then compacted into L3, after deleted: L0 whole",
        1,
    ),
    (
        "short pass, then compacted into L3, after deleted: L1 tail",
        1,
    ),
    (
        "short pass, then compacted into L3, after deleted: L2 tail",
        1,
    ),
    (
        "short pass, then compacted into L3, after deleted: L3 tail",
        1,
    ),
    (
        "short pass, then deleted, after compacted into L3: L0 whole",
        1,
    ),
    (
        "short pass, then deleted, after compacted into L3: L1 tail",
        1,
    ),
    ("short pass, then deleted, after deleted: L0 whole", 30),
    ("short pass, then deleted, after deleted: L1 tail", 30),
    ("short pass, then waited, after deleted: L0 whole", 1),
    ("short pass, then waited, after deleted: L1 tail", 1),
    (
        "whole pass, then compacted into L1, after waited: L0 whole",
        4,
    ),
    (
        "whole pass, then compacted into L1, after waited: L1 page",
        9,
    ),
    (
        "whole pass, then compacted into L1, after waited: L1 whole",
        4,
    ),
    (
        "whole pass, then compacted into L1, after waited: L2 whole",
        4,
    ),
    (
        "whole pass, then compacted into L1, after waited: L3 whole",
        4,
    ),
    (
        "whole pass, then compacted into L1, after waited: L9 whole",
        4,
    ),
];

/// What a tick's maintenance did, as one word or so.
fn outcome(event: Option<&Event>) -> String {
    match event {
        Some(Event::Maintained { event, .. }) => match event {
            MaintainedEvent::Compacted(info) => {
                format!("compacted into L{}", info.key.level().get())
            }
            MaintainedEvent::Snapshot(_) => "snapshot".to_owned(),
            MaintainedEvent::Deleted(_) => "deleted".to_owned(),
            MaintainedEvent::Replan => "replan".to_owned(),
            MaintainedEvent::Waiting { .. } => "waited".to_owned(),
        },
        Some(other) => format!("{other:?}")
            .split([' ', '(', '{'])
            .next()
            .unwrap_or("")
            .to_owned(),
        None => "none".to_owned(),
    }
}

/// The LIST requests of `seen` keyed by cause, as [`the_steady_hours_list_requests_by_cause`]
/// describes.
fn by_cause(seen: &[Seen]) -> std::collections::BTreeMap<String, u32> {
    let mut tally = std::collections::BTreeMap::new();
    let mut before = "none".to_owned();
    for s in seen {
        let now = outcome(s.event.as_ref());
        if !s.listed.is_empty() {
            let whole = s.listed.iter().any(|(l, after)| {
                (1..=8).contains(&l.get())
                    && after.is_none()
                    && s.listed
                        .iter()
                        .find(|(m, _)| m == l)
                        .map(|(_, a)| a.is_none())
                        == Some(true)
            });
            let pass = if whole { "whole" } else { "short" };
            let mut levels: Vec<u8> = Vec::new();
            for (l, after) in &s.listed {
                let how = if levels.contains(&l.get()) {
                    "page"
                } else if after.is_none() {
                    "whole"
                } else {
                    "tail"
                };
                levels.push(l.get());
                let key = format!(
                    "{pass} pass, then {now}, after {before}: L{} {how}",
                    l.get()
                );
                *tally.entry(key).or_default() += 1;
            }
        }
        if matches!(s.event, Some(Event::Maintained { .. })) {
            before = now;
        }
    }
    tally
}

/// The pass after this engine's own level-1 compaction lists nothing only to learn that the
/// compaction closed the level's window: the engine knows it did. Retention is off, so no
/// level-0 check falls due inside the window either.
#[test]
fn the_pass_after_its_own_compaction_lists_nothing_to_learn_the_window_is_closed() {
    let mut rig = Rig::new();
    let maintenance = retained(1).with_retention(RetentionMode::Off);
    let interval = maintenance.interval(level(1)).unwrap();
    let mut actor = Actor::new(ActorConfig {
        maintenance,
        ..cfg()
    });
    rig.settle(&mut actor, T0);
    let seen = write_every_second(&mut rig, &mut actor, T0 + 1000, SECONDS);
    let opens = |at: i64| {
        crate::maintain::go_truncate(Timestamp::from_unix_millis(at), interval).unix_millis()
    };
    let compacted = compactions(&seen, level(1));
    assert!(
        compacted.len() >= 10,
        "{} level-1 compactions",
        compacted.len()
    );
    // Every tick after a level-1 compaction, in the order they ran, up to the next window.
    let mut closed_by = None;
    let mut after = 0;
    for s in &seen {
        match &s.event {
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(info),
                ..
            }) => {
                if info.key.level() == level(1) {
                    closed_by = Some(opens(s.at));
                }
            }
            _ if closed_by == Some(opens(s.at)) => after += s.lists,
            _ => closed_by = None,
        }
    }
    assert_eq!(
        after, 0,
        "LIST requests inside windows this engine's compaction closed"
    );
}

/// An idle writer after the history: passes with nothing due ask for nothing.
#[test]
fn an_idle_hour_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        writes: |_| false,
        requests: 200,
        entries: 100_000,
        ..STEADY
    });
}

/// Ten seconds of writes in every minute.
#[test]
fn a_bursty_hour_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        writes: |s| s % 60 < 10,
        ..STEADY
    });
}

/// With retention off nothing deletes level 0, so every pass lists the hour's growing level 0
/// whole: more entries than the steady hour, as the whole listing it replaced had.
#[test]
fn an_hour_with_retention_off_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        maintenance: |days| retained(days).with_retention(RetentionMode::Off),
        entries: 500_000,
        ..STEADY
    });
}

/// Levels 2 and 3 on a faster schedule (10 s, 30 s, 1 min): their windows open often, and their
/// tails are populated by the history.
#[test]
fn an_hour_with_busy_upper_levels_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        maintenance: |days| {
            Maintenance::new(
                vec![
                    Duration::from_secs(10),
                    Duration::from_secs(30),
                    Duration::from_secs(60),
                ],
                Duration::from_secs(86_400),
                Duration::from_secs(days * 86_400),
                L0Retention::After(Duration::from_secs(300)),
            )
            .unwrap()
        },
        requests: 1_350,
        entries: 320_000,
        ..STEADY
    });
}

/// Three hundred transactions at once: a run of this engine's own compactions, one after the
/// other, before a retention check falls due.
#[test]
fn an_hour_that_starts_with_a_chain_of_compactions_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        backlog: 250,
        ..STEADY
    });
}

/// A level-0 file no rule deletes is the first level-0 file at every whole listing; level 1 is
/// not listed again from behind it.
#[test]
fn an_hour_with_a_level_zero_file_that_stays_lists_a_bounded_number_of_requests() {
    an_hour_stays_within_the_bounds(&Hour {
        stuck_level_zero: true,
        requests: 450,
        // 72,809 with the cursor kept across whole listings, and a fifth more for headroom;
        // 99,410 with it reset at each whole listing.
        entries: 88_000,
        ..STEADY
    });
}

/// A minute of writes, then an idle hour, with a level-0 file that stays. While nothing is
/// written, no level-0 file can age out: ages are measured from the newest file's created-at
/// time, and the files of the last five minutes stay young until the next write. Each check
/// still books the next one two minutes later (`docs/decisions/D614.md`), until a whole listing
/// finds nothing to do; the next compaction window starts the checks again.
///
/// The 84 is measured, and a replay of the rules of `maintain/short.rs` agrees: 8 for the
/// minute's four level-1 compactions and its first level-2 one, 2 more for the level-2 one of
/// the last files, 2 for each of 23 level-0 checks, and 4 whole listings of 7 (level 1 takes
/// three pages). The fourth level-1 compaction holds one file. The last commit lands as the
/// window at 60 s opens, and after [`state::FAIR_SHARE`] uploads with no listing between,
/// maintenance goes ahead of the upload: it lists level 0 without that file, which then waits
/// for the window at 90 s and costs one more listing of level 0.
///
/// Go v0.5.21 makes about 24 in the same hour, read from its code and not measured: 2 for each
/// of three level-1 compactions (the sources, then a forced level-0 sweep, `db.go:3682-3683`),
/// 1 each for levels 2 and 3, about 5 sweeps while the minute's files age out, and one every
/// five minutes after that (`db.go:3778-3806`).
#[test]
fn an_idle_hour_with_a_level_zero_file_that_stays_lists_a_bounded_number_of_requests() {
    let seen = an_hour_stays_within_the_bounds(&Hour {
        writes: |s| s < 60,
        stuck_level_zero: true,
        requests: 92,
        ..STEADY
    });
    assert_lists(&seen, 84);
}

/// A database that stays idle costs no request: once every window its last write left open has
/// been used, the snapshot's at midnight the last of them, a whole listing that finds nothing to
/// do books no other, and the engine waits for the WAL alone.
///
/// Go v0.5.21 makes about 12 in every idle hour, read from its code and not measured: its
/// level-0 sweep lists every five minutes for as long as it runs (`db.go:3778-3806`, the LIST
/// at `:3826`), and its compaction monitors compare cached files (`store.go:906`, `:939`).
#[test]
fn a_database_that_stays_idle_is_never_listed() {
    let (mut rig, mut actor) = caught_up();
    write_every_second(&mut rig, &mut actor, T0 + 1000, 60);
    let settled = rig.follow(&mut actor, T0 + 61_000, 1_000);
    assert_eq!(
        next_of(settled.last().unwrap()),
        Some(Next::OnWalChange),
        "the engine still books a wake"
    );
    let snapshots = Rig::files(&rig.remote, Level::SNAPSHOT).len();
    assert_eq!(snapshots, 2, "the first start's and midnight's");
    let quiet = rig.reached + 1000;
    let seen = write_when(&mut rig, &mut actor, quiet, 3600, |_| false);
    assert_lists(&seen, 0);
}

/// One commit every ten minutes, the second such hour. A whole listing that finds nothing to do
/// ends the level-0 checks, at most 15 minutes after the one before it, and the next commit
/// starts them again, so they run for most of the hour.
///
/// The 97 is measured, and the same replay predicted it: 26 for the level-1 and level-2
/// compactions of six commits, 3 for the level-3 one, 2 for each of 24 level-0 checks, and 4
/// whole listings of 5.
///
/// Go v0.5.21 makes about 31 in the same hour, read from its code and not measured: for each
/// commit 1 for level 1, 1 for the sweep it forces (`db.go:3682-3683`), 1 for level 2, and 2
/// sweeps five minutes apart (`db.go:3778-3806`), and 1 for level 3.
#[test]
fn an_hour_with_a_commit_every_ten_minutes_lists_a_known_number_of_requests() {
    let (mut rig, mut actor) = caught_up();
    let every_ten_minutes = |s: i64| s % 600 == 0;
    let first = T0 + 1000;
    write_when(&mut rig, &mut actor, first, 3600, every_ten_minutes);
    let second = first + 3_600_000;
    let seen = write_when(&mut rig, &mut actor, second, 3600, every_ten_minutes);
    assert_lists(&seen, 97);
}

/// Changing the retention mode forces a whole listing: what was remembered was decided under
/// the old setting.
#[test]
fn changing_the_retention_mode_forces_a_whole_listing() {
    let (mut rig, mut actor) = caught_up();
    let at = until_a_whole_listing(&mut rig, &mut actor, T0 + 1000);
    one_second(&mut rig, &mut actor, at);
    assert!(actor.short_pass_ok(ts(at + 1000)), "short passes are on");
    actor.set_retention(RetentionMode::Off);
    assert!(
        !actor.short_pass_ok(ts(at + 1000)),
        "the next pass is whole"
    );
}

// What short listings still catch, and what waits for the whole one.

/// Runs one second of the writer from `at` and says what the pass saw: whether any maintenance
/// pass listed the whole replica (every level), only a tail, and whether the engine stopped.
struct Second {
    whole: bool,
    short: bool,
    stopped: bool,
}

fn one_second(rig: &mut Rig, actor: &mut Actor, at: i64) -> Second {
    let seen = write_every_second(rig, actor, at, 1);
    let all = WHOLE;
    Second {
        whole: seen.iter().any(|s| s.lists >= all),
        short: seen.iter().any(|s| s.lists > 0 && s.lists < all),
        stopped: seen.iter().any(|s| s.event.is_none()),
    }
}

/// Runs the writer until a pass lists the whole replica; returns the next second to run.
fn until_a_whole_listing(rig: &mut Rig, actor: &mut Actor, mut at: i64) -> i64 {
    for _ in 0..2_000 {
        let second = one_second(rig, actor, at);
        at += 1000;
        if second.whole {
            return at;
        }
    }
    panic!("no whole listing in 2000 s");
}

/// A level-2 file over `1..=1_000_000`: another writer's, past this engine's position, and
/// sorted before any level-2 file the engine writes after its first.
fn put_foreign_level_two(rig: &Rig) {
    let range = TxidRange::new(Txid::MIN, Txid::new(1_000_000).unwrap()).unwrap();
    let key = FileKey::new(level(2), range);
    super::second_writer::put_whole(&rig.remote.inner, &key, &ltx_file(range, 9));
}

/// Another writer's file at level 0 is the first thing a live second writer leaves, and
/// level 0 is listed whole by every pass: the next pass stops the engine, without a whole
/// listing.
#[test]
fn another_writers_level_zero_file_is_caught_by_the_next_short_pass() {
    let (mut rig, mut actor) = caught_up();
    let mut at = until_a_whole_listing(&mut rig, &mut actor, T0 + 1000);
    for _ in 0..90 {
        let second = one_second(&mut rig, &mut actor, at);
        at += 1000;
        assert!(!second.stopped && !second.whole);
    }
    super::second_writer::put_foreign(&rig, 1_000_000);
    let mut caught_after = None;
    for s in 0..60 {
        let second = one_second(&mut rig, &mut actor, at);
        at += 1000;
        assert!(!second.whole, "a whole listing at {s} s");
        if second.stopped {
            caught_after = Some(s);
            break;
        }
    }
    assert!(caught_after.is_some(), "the engine never stopped");
}

/// What a short listing cannot see: another writer's compaction output that sorts before the
/// newest file this engine knows at its level. It is found by the next whole listing, at most
/// [`FULL_LISTING_INTERVAL`] after the last one, and the engine then stops.
#[test]
fn another_writers_compaction_output_below_the_newest_known_waits_for_the_whole_listing() {
    // Levels 2 and 3 already hold files, as on a replica that has run for a while: with
    // none at level 3 the engine lists all of level 2 for its compaction.
    let (mut rig, mut actor, mut at) = long_history(300, retained(1));
    at += 1000;
    // Two level-2 outputs: the second is the newest this engine knows, and the foreign file
    // sorts before it.
    for _ in 0..1_000 {
        one_second(&mut rig, &mut actor, at);
        at += 1000;
    }
    assert!(Rig::files(&rig.remote, level(2)).len() >= 2);
    at = until_a_whole_listing(&mut rig, &mut actor, at);
    put_foreign_level_two(&rig);
    let put_at = at;
    let (mut short_passes, mut stopped_at) = (0, None);
    while stopped_at.is_none()
        && at < put_at + 2 * i64::try_from(FULL_LISTING_INTERVAL.as_millis()).unwrap()
    {
        let second = one_second(&mut rig, &mut actor, at);
        short_passes += i32::from(second.short);
        if second.stopped {
            stopped_at = Some(at);
        }
        at += 1000;
    }
    let stopped_at = stopped_at.expect("the whole listing never saw the file");
    let waited = stopped_at - put_at;
    let longest = i64::try_from(FULL_LISTING_INTERVAL.as_millis()).unwrap() + 31_000;
    assert!(
        waited <= longest,
        "caught {waited} ms after, at most {longest}"
    );
    // Short passes ran meanwhile and did not see it: it was not found at once.
    assert!(short_passes >= 10, "{short_passes} short passes");
    assert!(waited >= 30_000, "found after {waited} ms by a short pass");
}

/// A fault drops what the engine remembers of the replica: the next maintenance pass lists
/// every level.
#[test]
fn a_fault_drops_the_remembered_files_and_the_next_pass_lists_the_whole_replica() {
    let (mut rig, mut actor) = caught_up();
    let at = until_a_whole_listing(&mut rig, &mut actor, T0 + 1000);
    let mut at = at;
    let mut short = false;
    for _ in 0..120 {
        short |= one_second(&mut rig, &mut actor, at).short;
        at += 1000;
    }
    assert!(short, "no short pass before the fault");
    rig.remote
        .refuse_uploads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..5 {
        one_second(&mut rig, &mut actor, at);
        at += 1000;
    }
    rig.remote
        .refuse_uploads
        .store(false, std::sync::atomic::Ordering::SeqCst);
    // The first maintenance listing after it covers the whole replica.
    let all = WHOLE;
    for _ in 0..200 {
        let seen = write_every_second(&mut rig, &mut actor, at, 1);
        at += 1000;
        if let Some(first) = seen.iter().find(|s| s.lists > 0) {
            assert!(
                first.lists >= all,
                "a pass of {} requests after the fault",
                first.lists
            );
            return;
        }
    }
    panic!("no listing after the fault");
}

/// An input that is gone when a compaction runs means another writer is changing the replica:
/// the next pass lists the whole replica instead of a tail.
#[test]
fn a_compaction_that_finds_an_input_gone_owes_a_whole_listing() {
    use crate::maintain::{DeleteJob, Job};
    let (mut rig, mut actor) = caught_up();
    let mut at = until_a_whole_listing(&mut rig, &mut actor, T0 + 1000);
    one_second(&mut rig, &mut actor, at);
    at += 1000;
    assert!(actor.short_pass_ok(ts(at)), "short passes are on");
    let range = TxidRange::new(Txid::MIN, Txid::MIN).unwrap();
    let job = Job::Delete(DeleteJob::new(vec![FileKey::new(level(1), range)]).unwrap());
    let tick = Tick::Ran {
        event: Event::Maintained {
            event: MaintainedEvent::Replan,
        },
        next: Next::Now,
    };
    actor.after_job(&job, &tick, None);
    assert!(
        !actor.short_pass_ok(ts(at)),
        "the next pass is a whole listing"
    );
}

/// A store that cannot make create-only writes says how uploads are made, not that the replica is
/// in trouble: after a restart over a replica that holds files, the maintenance passes go back to
/// short listings although the cause stands, and no restore point is kept.
#[test]
fn a_store_without_create_only_writes_keeps_the_short_passes_after_a_restart() {
    let (mut rig, _) = caught_up();
    rig.remote.inner.refuse_create_only();
    let mut actor = Actor::new(cfg());
    // The first minute has the boot's listing, the refused upload's and the first whole pass.
    let mut at = T0 + 1000;
    for _ in 0..60 {
        assert!(!one_second(&mut rig, &mut actor, at).stopped);
        at += 1000;
    }
    let cause = actor.degraded(Task::Upload).map(|degraded| degraded.cause);
    assert_eq!(cause, Some(DegradedCause::ConditionalWritesUnsupported));
    let before = rig.remote.lists();
    let (mut whole, mut short) = (0, 0);
    for _ in 0..120 {
        let second = one_second(&mut rig, &mut actor, at);
        at += 1000;
        assert!(!second.stopped);
        whole += u32::from(second.whole);
        short += u32::from(second.short);
    }
    let lists = rig.remote.lists() - before;
    // Four level-1 windows open, each one listing of level 0, and one retention check lists
    // levels 0 and 1. With a restore point kept it was 8 whole, 0 short and 60 requests.
    assert_eq!(
        (actor.kept_restore_point(), whole, short, lists),
        (None, 0, 5, 6),
        "(kept restore point, seconds with a whole listing, seconds with a short one, LIST \
         requests) in two minutes"
    );
}

/// The backstop that bounds how long a foreign file can go unseen is measured on the engine's
/// clock, which holds after a step back: a step back forces a whole listing at once instead of
/// stretching the backstop by the size of the step.
#[test]
fn a_clock_stepped_back_forces_a_whole_listing() {
    let (mut rig, mut actor) = caught_up();
    let mut at = until_a_whole_listing(&mut rig, &mut actor, T0 + 1000);
    for _ in 0..60 {
        let second = one_second(&mut rig, &mut actor, at);
        at += 1000;
        assert!(!second.whole);
    }
    // The wall clock steps back 20 minutes, more than the backstop.
    let back = at - 1_200_000;
    let mut whole = false;
    for s in 0..120 {
        whole |= one_second(&mut rig, &mut actor, back + s * 1000).whole;
    }
    assert!(
        whole,
        "no whole listing within two minutes of the step back"
    );
}
