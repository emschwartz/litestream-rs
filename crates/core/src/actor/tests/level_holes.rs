//! Levels above 1 have no hole when level 1 gains two files in one window.
//!
//! Level 1 gains two files in one window when its sources outnumber what one compaction
//! takes: the first job is full and leaves the window open for the rest. The trial
//! drill saw level 2 then take the files before the first of the two and the second alone,
//! never the first: a hole Go's compaction refuses to read across
//! (`non-contiguous transaction ids in input files`, ltx `compactor.go:125`).

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test clocks and counts are small bounded values"
)]

use super::*;
use crate::{DegradedCause, L0Retention, PlanOutcome, RestoreError, Restored};

/// The trial drill's levels: 10, 20 and 40 seconds.
fn drill_levels() -> Maintenance {
    Maintenance::new(
        vec![
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(40),
        ],
        Duration::from_secs(86_400),
        Duration::from_secs(86_400),
        L0Retention::After(Duration::from_secs(300)),
    )
    .unwrap()
}

fn is_level_one_output(tick: &Tick) -> bool {
    matches!(
        event(tick),
        Some(Event::Maintained {
            event: MaintainedEvent::Compacted(info),
            ..
        }) if info.key.level() == Level::new(1).unwrap()
    )
}

/// A writer that commits half a second into every second from `from` to `until` (seconds
/// after `T0`), and once more while each window's first level-1 compaction runs (the tick
/// after it sees the commit). Returns every tick.
fn write_through_compactions(rig: &mut Rig, actor: &mut Actor, from: i64, until: i64) -> Vec<Tick> {
    let mut seen = Vec::new();
    for s in from..until {
        let second = T0 + 500 + s * 1000;
        rig.commit(u8::try_from(s % 250 + 1).unwrap());
        let mut now = second;
        let mut landed = false;
        for _ in 0..100 {
            let tick = rig.tick(actor, now);
            let (first_output, next) = (is_level_one_output(&tick) && !landed, next_of(&tick));
            seen.push(tick);
            if first_output {
                landed = true;
                rig.commit(u8::try_from(s % 250 + 2).unwrap());
                now += 1;
                continue;
            }
            match next {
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

/// A writer that commits twenty times a second from `from` to `until` (seconds after `T0`):
/// more level-0 files in each of level 1's ten-second windows than one compaction takes.
/// Returns every tick, and each compaction output with the time of the tick that wrote it.
fn write_more_than_one_compaction_takes(
    rig: &mut Rig,
    actor: &mut Actor,
    from: i64,
    until: i64,
) -> (Vec<Tick>, Vec<(i64, FileKey)>) {
    let (mut seen, mut outputs) = (Vec::new(), Vec::new());
    for twentieth in from * 20..until * 20 {
        let begins = T0 + 100 + twentieth * 50;
        rig.commit(u8::try_from(twentieth % 250 + 1).unwrap());
        let mut now = begins;
        for _ in 0..100 {
            let tick = rig.tick(actor, now);
            if let Some(Event::Maintained {
                event: MaintainedEvent::Compacted(info),
                ..
            }) = event(&tick)
            {
                outputs.push((now, info.key));
            }
            let next = next_of(&tick);
            seen.push(tick);
            match next {
                Some(Next::Now) => {}
                Some(Next::At(at)) if at.unix_millis() < begins + 50 => {
                    now = now.max(at.unix_millis());
                }
                Some(Next::At(_) | Next::OnWalChange) | None => break,
            }
        }
    }
    (seen, outputs)
}

fn outputs_at(seen: &[Tick], level: u8) -> Vec<FileKey> {
    seen.iter()
        .filter_map(|tick| match event(tick) {
            Some(Event::Maintained {
                event: MaintainedEvent::Compacted(info),
                ..
            }) if info.key.level() == Level::new(level).unwrap() => Some(info.key),
            _ => None,
        })
        .collect()
}

/// Levels of 10 and 20 seconds under an hour-long level 3: level 2 keeps its files above
/// level 3's newest for the length of a test.
fn slow_level_three() -> ActorConfig {
    ActorConfig {
        maintenance: Maintenance::new(
            vec![
                Duration::from_secs(10),
                Duration::from_secs(20),
                Duration::from_secs(3600),
            ],
            Duration::from_secs(86_400),
            Duration::from_secs(86_400),
            L0Retention::After(Duration::from_secs(300)),
        )
        .unwrap(),
        ..cfg()
    }
}

fn ranges_at(rig: &Rig, level: u8) -> Vec<(u64, u64)> {
    Rig::files(&rig.remote, Level::new(level).unwrap())
        .iter()
        .map(|f| (f.key.range().min().get(), f.key.range().max().get()))
        .collect()
}

/// The first pair of neighbours in `ranges` where the later does not start right after the
/// earlier ends.
fn first_hole(ranges: &[(u64, u64)]) -> Option<((u64, u64), (u64, u64))> {
    ranges
        .iter()
        .zip(ranges.iter().skip(1))
        .find_map(|(a, b)| (b.0 != a.1 + 1).then_some((*a, *b)))
}

#[test]
fn two_level_one_files_in_one_window_leave_no_hole_in_the_levels_above() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(ActorConfig {
        maintenance: drill_levels(),
        ..cfg()
    });
    rig.settle(&mut actor, T0);
    let (seen, outputs) = write_more_than_one_compaction_takes(&mut rig, &mut actor, 0, 130);
    no_stop(&seen);
    // The scenario is the one meant: some ten-second window gave level 1 two files.
    let at_level = |level: u8| {
        let level = Level::new(level).unwrap();
        outputs.iter().filter(move |(_, key)| key.level() == level)
    };
    assert!(
        at_level(1)
            .zip(at_level(1).skip(1))
            .any(|(a, b)| a.0 / 10_000 == b.0 / 10_000),
        "level 1 never gained two files in one window: {outputs:?}"
    );
    // A level compacts what the one below just produced: each level-2 file ends where the
    // newest level-1 file written before it ends, the second of a window's two included.
    let mut below = None;
    for (_, key) in &outputs {
        if key.level() == Level::new(1).unwrap() {
            below = Some(key.range().max());
        } else if key.level() == Level::new(2).unwrap() {
            assert_eq!(Some(key.range().max()), below, "{key} of {outputs:?}");
        }
    }
    assert!(at_level(2).count() >= 5, "{outputs:?}");
    for level in 1..=3 {
        let ranges = ranges_at(&rig, level);
        assert!(ranges.len() >= 2, "level {level} holds {ranges:?}");
        assert_eq!(
            first_hole(&ranges),
            None,
            "level {level} has a hole: {ranges:?}"
        );
    }
}

/// A replica left with holes in level 2 (level 1 whole, level 3 behind): the first listing
/// writes nothing into them, and the latest state restores as before.
#[test]
fn holes_already_on_the_replica_are_left() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(slow_level_three());
    rig.settle(&mut actor, T0);
    write_through_compactions(&mut rig, &mut actor, 0, 95);
    let two = Rig::files(&rig.remote, Level::new(2).unwrap());
    assert!(two.len() >= 5, "level 2 holds {two:?}");
    let latest = restored(&rig);
    let gone = [two[1].key, two[3].key];
    block_on(rig.remote.inner.delete(&gone)).unwrap();
    let mut actor = Actor::new(slow_level_three());
    let seen = rig.settle(&mut actor, T0 + 95_600);
    no_stop(&seen);
    let left = Rig::files(&rig.remote, Level::new(2).unwrap());
    assert!(left.iter().all(|f| !gone.contains(&f.key)), "{left:?}");
    assert_eq!(restored(&rig), latest);
}

/// A level-1 file removed from the replica while the engine runs (not by it), its transactions
/// still in level 0: the hole stays and level 2 goes on past it. Level-0 retention deletes only
/// what a higher level covers, so the files in the hole outlive their age, and every state in
/// it still restores. Go deletes them (docs/decisions/D781.md).
#[test]
fn level_zero_files_in_a_level_one_hole_outlive_their_age_and_restore() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(slow_level_three());
    rig.settle(&mut actor, T0);
    write_through_compactions(&mut rig, &mut actor, 0, 35);
    let two_max = ranges_at(&rig, 2).last().unwrap().1;
    let gone = Rig::files(&rig.remote, Level::new(1).unwrap())
        .into_iter()
        .find(|f| f.key.range().min().get() > two_max)
        .unwrap()
        .key;
    let hole = (gone.range().min().get(), gone.range().max().get());
    block_on(rig.remote.inner.delete(&[gone])).unwrap();
    no_stop(&write_through_compactions(&mut rig, &mut actor, 35, 45));
    // Level-0 files are kept for 300 seconds: those written so far are now older.
    no_stop(&write_through_compactions(&mut rig, &mut actor, 400, 430));

    let one = ranges_at(&rig, 1);
    let around = first_hole(&one).map(|(before, after)| (before.1 + 1, after.0 - 1));
    assert_eq!(around, Some(hole), "{one:?}");
    assert!(ranges_at(&rig, 2).last().unwrap().1 > hole.1);
    let zero = ranges_at(&rig, 0);
    // From level 1's first transaction on: the one the first snapshot holds was never merged.
    let old = zero.iter().filter(|r| r.0 >= one[0].0 && r.1 <= hole.1);
    let old: Vec<_> = old.copied().collect();
    let kept: Vec<_> = (hole.0..=hole.1).map(|n| (n, n)).collect();
    assert_eq!(old, kept, "aged and covered files go, the hole's stay");
    let left = block_on(Inventory::load(&rig.remote.inner)).unwrap();
    for n in hole.0..=hole.1 {
        let target = crate::plan::KeyTarget::Txid(Txid::new(n).unwrap());
        let outcome = crate::plan::plan(&left, target);
        assert!(
            matches!(&outcome, PlanOutcome::Plan(chain) if chain.reaches().get() == n),
            "{n}: {outcome:?}"
        );
    }
    let sink = MemSink::new();
    let latest = block_on(restore(&rig.remote.inner, RestoreTarget::Latest, sink));
    assert!(latest.is_ok(), "{:?}", latest.map(|_| ()));
    assert_eq!(actor.degraded(Task::Maintenance), None);
}

/// Levels of 10, 20 and 40 seconds and a snapshot every 100 seconds.
fn quick_snapshots() -> ActorConfig {
    ActorConfig {
        maintenance: Maintenance::new(
            vec![
                Duration::from_secs(10),
                Duration::from_secs(20),
                Duration::from_secs(40),
            ],
            Duration::from_secs(100),
            Duration::from_secs(86_400),
            L0Retention::After(Duration::from_secs(300)),
        )
        .unwrap(),
        ..cfg()
    }
}

/// Writes through compactions, then deletes a level-0 file above level 1's newest from the
/// replica from outside, the staged copy still on disk, and writes on until `until`. lsr never
/// makes such a hole itself (uploads are ordered and confirmed) and does not repair one
/// (docs/decisions/D423.md).
fn delete_a_level_zero_file_and_write_on(
    rig: &mut Rig,
    actor: &mut Actor,
    until: i64,
) -> (FileKey, Vec<Tick>) {
    rig.settle(actor, T0);
    write_through_compactions(rig, actor, 0, 35);
    let one_max = ranges_at(rig, 1).last().unwrap().1;
    let above: Vec<FileInfo> = Rig::files(&rig.remote, Level::ZERO)
        .into_iter()
        .filter(|f| f.key.range().min().get() > one_max)
        .collect();
    assert!(above.len() >= 3, "{above:?}");
    let gone = above[1].key;
    block_on(rig.remote.inner.delete(&[gone])).unwrap();
    let seen = write_through_compactions(rig, actor, 35, until);
    (gone, seen)
}

fn is_gap(latest: &Result<Restored, RestoreError>) -> bool {
    matches!(latest, Err(RestoreError::NoPlan(no)) if matches!(no.outcome(), PlanOutcome::Gap { .. }))
}

/// A level-0 file deleted from the replica from outside: a restore of the latest state
/// refuses with a gap, never a shorter history, and the engine keeps running with the hole on
/// its maintenance task's health.
#[test]
fn a_level_zero_file_deleted_from_outside_makes_restore_refuse_with_a_gap() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(slow_level_three());
    let (_, seen) = delete_a_level_zero_file_and_write_on(&mut rig, &mut actor, 60);
    no_stop(&seen);
    let latest = block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        MemSink::new(),
    ));
    assert!(is_gap(&latest), "{:?}", latest.map(|_| ()));
    let reports = Task::ALL.map(|task| actor.degraded(task).map(|d| d.cause));
    assert_eq!(
        reports,
        [None, None, None, None, Some(DegradedCause::ReplicaHole)]
    );
}

/// The report ends when a snapshot passes the hole: a whole listing then holds on nothing, and
/// a restore of the latest state works again.
#[test]
fn the_hole_report_ends_when_a_snapshot_passes_the_hole() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(quick_snapshots());
    let (gone, seen) = delete_a_level_zero_file_and_write_on(&mut rig, &mut actor, 50);
    no_stop(&seen);
    assert_eq!(
        actor.degraded(Task::Maintenance).map(|d| d.cause),
        Some(DegradedCause::ReplicaHole)
    );
    let seen = write_through_compactions(&mut rig, &mut actor, 50, 200);
    no_stop(&seen);
    let snapshot_end = Rig::files(&rig.remote, Level::SNAPSHOT)
        .last()
        .map(|f| f.key.range().max().get());
    assert!(
        snapshot_end > Some(gone.range().max().get()),
        "{snapshot_end:?}"
    );
    assert_eq!(actor.degraded(Task::Maintenance), None);
    let latest = block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        MemSink::new(),
    ));
    assert!(latest.is_ok(), "{:?}", latest.map(|_| ()));
}

fn act_on_short(rig: &mut Rig, actor: &mut Actor, due: Due, now: i64) -> Tick {
    let (staging, remote) = (Staging(&rig.staging), Replica(&rig.remote));
    let mut env = Env {
        wal: &mut rig.wal,
        db: &mut rig.db,
        ck: &mut rig.ck,
        staging: &staging,
        remote: &remote,
        clock: &FakeClock::new(ts(now)),
        notice: &mut |_| {},
    };
    block_on(actor.act_on(&mut env, due, Some(None), ts(now)))
}

/// The check before the write: a short pass's compaction that would not start right after
/// its level's newest file is a bug, reported before anything is written. The planner never
/// plans one (it asks for a whole listing instead), so this is what a listing that lost a
/// file runs into.
#[test]
fn a_short_pass_compaction_that_would_leave_a_hole_is_a_bug_and_writes_nothing() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(slow_level_three());
    rig.settle(&mut actor, T0);
    // A level-1 file above the first snapshot, then three files in the window after it.
    rig.commit(1);
    rig.settle(&mut actor, T0 + 1000);
    rig.settle(&mut actor, T0 + 11_000);
    for n in 2..=4 {
        rig.commit(n);
        rig.settle(&mut actor, T0 + 11_000 + 1000 * i64::from(n));
    }
    let one = ranges_at(&rig, 1);
    let newest = one.last().unwrap().1;
    let zero: Vec<FileInfo> = Rig::files(&rig.remote, Level::ZERO)
        .into_iter()
        .filter(|f| f.key.range().min().get() > newest)
        .collect();
    assert_eq!(zero.len(), 3, "{zero:?}");
    let job = |files: &[FileInfo]| {
        let inputs = crate::CompactionInputs::new(files.to_vec()).unwrap();
        Job::Compact(crate::maintain::CompactJob::new(inputs, Level::new(1).unwrap()).unwrap())
    };
    let skipping = job(&zero[1..]);
    let tick = crate::fault::reporting_bugs(|| {
        assert_eq!(
            actor.follows_its_level(&skipping),
            Err(Fault::Bug(crate::BugSite::CompactionLeavesAHole))
        );
        act_on_short(&mut rig, &mut actor, Due::Run(skipping), T0 + 4000)
    });
    assert!(super::degraded_by(&tick, DegradedCause::Bug), "{tick:?}");
    assert_eq!(ranges_at(&rig, 1), one, "the job ran");
    assert_eq!(actor.follows_its_level(&job(&zero)), Ok(()));
}

/// The same pass with the job the planner gives: it follows, and runs.
#[test]
fn a_short_pass_compaction_that_follows_its_level_runs() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(slow_level_three());
    rig.settle(&mut actor, T0);
    rig.commit(1);
    rig.settle(&mut actor, T0 + 1000);
    // Level 1 holds nothing: it starts above the first snapshot, which ends at 1.
    let newest = ranges_at(&rig, 1).last().map_or(1, |range| range.1);
    let zero: Vec<FileInfo> = Rig::files(&rig.remote, Level::ZERO)
        .into_iter()
        .filter(|f| f.key.range().min().get() > newest)
        .collect();
    let inputs = crate::CompactionInputs::new(zero).unwrap();
    let job = crate::maintain::CompactJob::new(inputs, Level::new(1).unwrap()).unwrap();
    let key = job.output_key();
    let tick = act_on_short(&mut rig, &mut actor, Due::Run(Job::Compact(job)), T0 + 2000);
    assert_eq!(outputs_at(&[tick], 1), vec![key]);
}

// Go v0.5.21 uploads a boundary snapshot to level 9 only: the replica holds L9 [1,k] and no
// level-0 file for k (the local copy stays in the staging directory).

/// Writes second by second like [write_through_compactions], and removes from the replica the
/// level-0 file of each snapshot's last transaction as soon as the snapshot is published, which
/// leaves the shape Go v0.5.21 writes. Returns every tick and the snapshots' last transactions.
fn write_as_go_does(
    rig: &mut Rig,
    actor: &mut Actor,
    from: i64,
    until: i64,
) -> (Vec<Tick>, Vec<u64>) {
    let (mut seen, mut ends) = (Vec::new(), Vec::new());
    for s in from..until {
        let ticks = write_through_compactions(rig, actor, s, s + 1);
        for tick in &ticks {
            let Some(Event::Maintained {
                event: MaintainedEvent::Snapshot(info),
                ..
            }) = event(tick)
            else {
                continue;
            };
            let end = info.key.range().max();
            ends.push(end.get());
            let l0: Vec<FileKey> = Rig::files(&rig.remote, Level::ZERO)
                .iter()
                .map(|f| f.key)
                .filter(|key| key.range().max() == end)
                .collect();
            assert_eq!(l0, [FileKey::new(Level::ZERO, TxidRange::single(end))]);
            block_on(rig.remote.inner.delete(&l0)).unwrap();
        }
        seen.extend(ticks);
    }
    (seen, ends)
}

fn held_hole(tick: &Tick) -> bool {
    matches!(
        event(tick),
        Some(Event::Maintained {
            event: MaintainedEvent::Waiting {
                held: Some(crate::maintain::RetentionHold::Hole { .. })
            },
            ..
        })
    )
}

#[test]
fn maintenance_over_a_level_nine_only_boundary_snapshot_holds_on_no_hole() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(quick_snapshots());
    rig.settle(&mut actor, T0);
    let (seen, ends) = write_as_go_does(&mut rig, &mut actor, 0, 330);
    no_stop(&seen);
    assert!(ends.len() >= 3, "{ends:?}");
    let l0 = ranges_at(&rig, 0);
    assert!(!l0.iter().any(|r| r.1 == ends[0]), "{l0:?}");
    assert!(ends.iter().all(|end| *end > 1), "{ends:?}");
    assert!(
        !seen.iter().any(held_hole),
        "{:?}",
        seen.iter().filter(|t| held_hole(t)).count()
    );
    assert_eq!(actor.degraded(Task::Maintenance), None);
    let latest = block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        MemSink::new(),
    ));
    assert!(latest.is_ok(), "{:?}", latest.map(|_| ()));
    let at_end = block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Txid(Txid::new(ends[1]).unwrap()),
        MemSink::new(),
    ));
    assert!(at_end.is_ok(), "{:?}", at_end.map(|_| ()));
    let report = block_on(crate::verify(&rig.remote.inner, crate::Depth::Contents)).unwrap();
    assert!(report.findings().is_empty(), "{:?}", report.findings());
}

/// The covered hole at a snapshot's end is no excuse for a real one after it.
#[test]
fn a_real_hole_after_a_level_nine_only_boundary_snapshot_still_holds() {
    let mut rig = Rig::new();
    let mut actor = Actor::new(quick_snapshots());
    rig.settle(&mut actor, T0);
    let (seen, _) = write_as_go_does(&mut rig, &mut actor, 0, 35);
    no_stop(&seen);
    assert_eq!(actor.degraded(Task::Maintenance), None);
    let one_max = ranges_at(&rig, 1).last().unwrap().1;
    let above: Vec<FileInfo> = Rig::files(&rig.remote, Level::ZERO)
        .into_iter()
        .filter(|f| f.key.range().min().get() > one_max)
        .collect();
    assert!(above.len() >= 3, "{above:?}");
    block_on(rig.remote.inner.delete(&[above[1].key])).unwrap();
    let (seen, _) = write_as_go_does(&mut rig, &mut actor, 35, 95);
    no_stop(&seen);
    assert_eq!(
        actor.degraded(Task::Maintenance).map(|d| d.cause),
        Some(DegradedCause::ReplicaHole)
    );
    let latest = block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        MemSink::new(),
    ));
    assert!(is_gap(&latest), "{:?}", latest.map(|_| ()));
}

/// A rig stopped right after its first boundary snapshot, with the replica in Go v0.5.21's
/// shape. It boots just before `T0`, where a snapshot window opens, so the boot's snapshot is
/// the window before's and the writes get the boundary one.
fn just_after_a_go_boundary() -> (Rig, u64) {
    let mut rig = Rig::new();
    let mut actor = Actor::new(quick_snapshots());
    rig.settle(&mut actor, T0 - 1);
    let (seen, ends) = write_as_go_does(&mut rig, &mut actor, 0, 16);
    no_stop(&seen);
    assert_eq!(ends.len(), 1, "{ends:?}");
    assert!(ends[0] > 1);
    (rig, ends[0])
}

fn snapshot_ends(rig: &Rig) -> Vec<u64> {
    Rig::files(&rig.remote, Level::SNAPSHOT)
        .iter()
        .map(|f| f.key.range().max().get())
        .collect()
}

/// A takeover keeps replicating from the staged copy of the boundary file (as with Go's meta
/// directory) or from a fresh meta directory: no stop, no snapshot beyond the replica's.
#[test]
fn a_takeover_of_a_level_nine_only_boundary_snapshot_keeps_replicating() {
    for fresh in [false, true] {
        let (mut rig, k) = just_after_a_go_boundary();
        let snapshots = snapshot_ends(&rig);
        if fresh {
            rig.staging = Counting::default();
        }
        let mut actor = Actor::new(quick_snapshots());
        let mut seen = rig.settle(&mut actor, T0 + 17_000);
        assert!(
            seen.iter()
                .any(|t| matches!(event(t), Some(Event::Booted { cause: None }))),
            "fresh {fresh}: {seen:?}"
        );
        rig.commit(7);
        seen.extend(rig.settle(&mut actor, T0 + 17_500));
        assert_eq!(restored(&rig), 7, "fresh {fresh}");
        seen.extend(write_as_go_does(&mut rig, &mut actor, 17, 40).0);
        assert!(
            seen.iter().all(|t| !matches!(t, Tick::Stopped(_))),
            "fresh {fresh}: {seen:?}"
        );
        assert_eq!(snapshot_ends(&rig), snapshots, "fresh {fresh}, k {k}");
        let latest = block_on(restore(
            &rig.remote.inner,
            RestoreTarget::Latest,
            MemSink::new(),
        ));
        assert!(latest.is_ok(), "fresh {fresh}: {:?}", latest.map(|_| ()));
        let report = block_on(crate::verify(&rig.remote.inner, crate::Depth::Contents)).unwrap();
        assert!(
            report.findings().is_empty(),
            "fresh {fresh}: {:?}",
            report.findings()
        );
    }
}
