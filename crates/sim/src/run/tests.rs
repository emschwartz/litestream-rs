use super::*;

mod corrupt_report;
mod denied_job_part;
mod denied_waiting_part;
mod go_owed;
mod held_back;
mod in_flight;
mod late;
mod late_landing;
mod late_page_size;
mod lost_again;
mod newer_landing;
mod put_over;
mod torn_replace;
mod wal_backlog;
mod wal_seam;

fn ops(trace: &[String]) -> Vec<&str> {
    trace
        .iter()
        .map(String::as_str)
        .filter(|l| {
            l.split(':')
                .next()
                .is_some_and(|n| n.parse::<u32>().is_ok())
        })
        .collect()
}

#[test]
fn a_short_run_passes() {
    let report = run(Seed::new(1), 40, &Weights::default()).unwrap_or_else(|f| panic!("{f}"));
    assert_eq!(report.steps, 40);
    assert!(report.ticks > 0);
}

/// A seed replays: two runs give the same report down to every trace line,
/// event, recorder entry (with the clock it read) and reach count. A
/// `HashMap` on a sim path, a clock or a thread would show here first.
#[test]
fn the_same_seed_gives_the_same_full_report() {
    let opts = Opts {
        trace: true,
        record: true,
        ..Opts::default()
    };
    for n in 1..=8 {
        let seed = Seed::new(n);
        let weights = Weights::mixed(seed);
        let first = run_with(seed, 300, &weights, &opts);
        let second = run_with(seed, 300, &weights, &opts);
        match (first, second) {
            (Ok(a), Ok(b)) => {
                assert!(!a.trace.is_empty() && !a.seen.is_empty() && !a.remote_events.is_empty());
                assert_eq!(a, b, "seed {n}");
            }
            (Err(a), Err(b)) => assert_eq!(a, b, "seed {n}"),
            (a, b) => panic!("seed {n} passed once and failed once: {a:?} {b:?}"),
        }
    }
}

#[test]
fn history_is_prefix_stable() {
    let opts = Opts {
        plant: None,
        trace: true,
        ..Opts::default()
    };
    let short =
        run_with(Seed::new(5), 60, &Weights::default(), &opts).unwrap_or_else(|f| panic!("{f}"));
    let long =
        run_with(Seed::new(5), 120, &Weights::default(), &opts).unwrap_or_else(|f| panic!("{f}"));
    let (short, long) = (ops(&short.trace), ops(&long.trace));
    assert_eq!(short.len(), 60);
    assert_eq!(short.as_slice(), long.get(..60).unwrap_or_default());
}

fn planted(step: u32) -> Opts {
    Opts {
        plant: Some((step, bug_fault("planted"))),
        trace: false,
        ..Opts::default()
    }
}

#[test]
fn failure_prints_replay_line() {
    let failure = run_with(Seed::new(2), 200, &Weights::default(), &planted(117)).unwrap_err();
    assert_eq!(failure.step, 117);
    let text = failure.message(118);
    let mut lines = text.lines();
    assert_eq!(
        lines.next(),
        Some("seed 0x0000000000000002 failed at step 117: bug fault: planted")
    );
    assert_eq!(
        lines.next(),
        Some("replay: just sim-replay 0x0000000000000002 118")
    );
    let told = failure.told("LSR_SIM_LARGE=1 just sim-replay 0x2 118");
    assert_eq!(
        told.lines().nth(1),
        Some("replay: LSR_SIM_LARGE=1 just sim-replay 0x2 118")
    );
}

#[test]
fn idle_resource_property() {
    let report = run(Seed::new(1), 120, &Weights::default()).unwrap_or_else(|f| panic!("{f}"));
    assert!(report.checks > 0);
}

/// A first sync over a replica that already holds files is the engine starting history over
/// with nothing to prove continuity, so it reports a loss; over an empty replica it does not.
#[test]
fn a_first_sync_over_files_reports_a_loss() {
    use lsr_core::SnapshotCause;
    assert!(snapshot_reports_loss(&SnapshotCause::FirstSync, true));
    assert!(!snapshot_reports_loss(&SnapshotCause::FirstSync, false));
    assert!(!snapshot_reports_loss(
        &SnapshotCause::OperatorRequested,
        true
    ));
}

fn staged_key(txid: u64) -> lsr_core::FileKey {
    lsr_core::FileKey::staged(lsr_ltx::Txid::new(txid).unwrap())
}

/// A backlog staged before one of the tail's commits goes up unchanged and says nothing of the
/// commit: its newest transaction stays the one the commit must pass, up on the replica or not.
#[test]
fn a_backlog_staged_before_a_tail_commit_counts_as_before_it() {
    let mut before = tail::Before::new(None, vec![(staged_key(1), 10), (staged_key(2), 20)]);
    let unchanged = |key: &lsr_core::FileKey| {
        if *key == staged_key(1) {
            vec![10, 10]
        } else {
            vec![20]
        }
    };
    assert_eq!(before.newest(unchanged, None), lsr_ltx::Txid::new(2));
    assert_eq!(
        before.newest(|_| Vec::new(), lsr_ltx::Txid::new(2)),
        lsr_ltx::Txid::new(2)
    );
}

/// A staged file the engine could not trust is written again under its name with the commit in
/// it: once staging or the bucket holds other bytes there, it no longer counts as before the
/// commit, and does not again once its name holds nothing.
#[test]
fn a_staged_file_written_again_after_a_tail_commit_counts_as_after_it() {
    let one = lsr_ltx::Txid::new(1);
    let mut before = tail::Before::new(one, vec![(staged_key(2), 20)]);
    assert_eq!(before.newest(|_| vec![20], None), lsr_ltx::Txid::new(2));
    assert_eq!(before.newest(|_| vec![20, 35], None), one);
    assert_eq!(before.newest(|_| vec![20], None), one);
    assert_eq!(before.newest(|_| Vec::new(), None), one);
}

/// A maintenance job that fails on a retried fault ends as surely as one that degrades: fresh
/// simulator seed 0x414f3612da52925a had a level-1 merge read its level-0 inputs whole (one of
/// them damaged by the store) and fail on a throttled upload, then a level-2 merge over a
/// damaged level-1 file degrade `RemoteCorrupt`. The first attempt's reads were still counted
/// as the second's, so the judge took the failing merge for level 1's and held the level-2 wait
/// to level 1's interval ("retry wait in milliseconds: 15491 is over the limit 3881").
#[test]
fn a_maintenance_retry_ends_the_attempt_its_reads_belong_to() {
    let until = Timestamp::from_unix_millis(1_000);
    let retrying = |waits| Event::Retrying {
        waits,
        fault: Fault::StoreThrottled { retry_after: None },
        until,
    };
    for waits in [
        lsr_core::Waits::Level,
        lsr_core::Waits::Task(Task::Maintenance),
        lsr_core::Waits::AtOnce(Task::Maintenance),
    ] {
        assert!(ends_attempt(&retrying(waits)), "{waits:?}");
    }
    assert!(ends_attempt(&Event::Degraded {
        task: Task::Maintenance,
        cause: DegradedCause::RemoteCorrupt,
        since: until,
        until,
    }));
    // Another task's failure ends no maintenance job.
    assert!(!ends_attempt(&retrying(lsr_core::Waits::Task(
        Task::Upload
    ))));
    assert!(!ends_attempt(&Event::Degraded {
        task: Task::Sync,
        cause: DegradedCause::RemoteCorrupt,
        since: until,
        until,
    }));
}

/// Two set-backs of 30 s add up: engine time leads the clock by both for good, so a full retry
/// wait may look 60 s longer, and not one millisecond more.
#[test]
fn two_clock_set_backs_add_up_in_the_retry_allowance() {
    let at = Timestamp::from_unix_millis;
    let held = at(1_000_000);
    let cap = i64::try_from(MAX_BACKOFF.as_millis()).unwrap();
    let waits = |millis: i64| Event::Retrying {
        waits: lsr_core::Waits::Task(lsr_core::Task::Upload),
        fault: Fault::StoreTransient,
        until: at(held.unix_millis() + cap + millis),
    };
    capped(&waits(60_000), held, 60_000, None).unwrap();
    capped(&waits(60_001), held, 60_000, None).unwrap_err();
}

/// The bytes of an LTX file of `pages` pages of `page` bytes that LZ4 cannot compress.
fn incompressible_ltx_len(pages: u32, page: u32) -> u64 {
    use lsr_ltx::{Encoder, Header, HeaderFields, TxidRange};
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut noise = |len: usize| -> Vec<u8> {
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    };
    let size = PageSize::new(page).unwrap();
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: size,
        commit: pages,
        txids: TxidRange::new(Txid::new(1).unwrap(), Txid::new(2).unwrap()).unwrap(),
        timestamp: Timestamp::from_unix_millis(1_000),
        pre_apply: None,
        wal: None,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for n in 1..=pages {
        let data = noise(size.bytes());
        encoder
            .write_page(PageNo::new(n, size).unwrap(), &data)
            .unwrap();
    }
    u64::try_from(encoder.finish(None).unwrap().0.len()).unwrap()
}

/// The drain's slice cap counts a file of the whole database at the size the LTX encoder can
/// reach: pages LZ4 cannot compress, at the smallest, a middling and the largest page size, are
/// never larger than `ltx_bytes_at_most` says, and not far below it.
#[test]
fn an_ltx_file_of_incompressible_pages_fits_its_bound() {
    for page in [512_u32, 4096, 65_536] {
        for pages in [1_u32, 3] {
            let len = incompressible_ltx_len(pages, page);
            let bound = ltx_bytes_at_most(u64::from(pages), u64::from(page));
            assert!(len <= bound, "{pages} pages of {page}: {len} over {bound}");
            assert!(
                bound - len < 64 * u64::from(pages) + 64,
                "{pages} pages of {page}: {len} far below {bound}"
            );
        }
    }
}

/// A first start over a one-page database drains its snapshot in slices of 64 bytes: the
/// snapshot fits the drain, and the same file sent twice overruns it.
#[test]
fn a_drain_fits_one_snapshot_and_not_two() {
    let (slice, page) = (64, 4096);
    let file = slices_of(incompressible_ltx_len(1, 4096), slice);
    let owed = slices_to_drain(slice, page, 1, 0, &[]);
    assert!(file <= owed, "a snapshot alone fits the drain");
    assert!(2 * file > owed, "a snapshot sent twice overruns");
}

/// Maintenance degraded `RemoteCorrupt` may wait its failing level's interval and no longer, as
/// Go's merge over a damaged input runs again at that level's next interval
/// (`docs/decisions/D458.md`): a level-1 merge held five minutes, or an hour, fails. Any other
/// degraded wait keeps the five-minute cap.
#[test]
fn a_merge_over_a_damaged_input_may_wait_its_own_level_interval() {
    let at = Timestamp::from_unix_millis;
    let began = at(1_000_000);
    let degraded = |cause, millis: i64| Event::Degraded {
        task: lsr_core::Task::Maintenance,
        cause,
        since: began,
        until: at(began.unix_millis() + millis),
    };
    let corrupt = lsr_core::DegradedCause::RemoteCorrupt;
    let cap = i64::try_from(MAX_BACKOFF.as_millis()).unwrap();
    let level_one = Some(Duration::from_secs(30));
    capped(&degraded(corrupt, 30_000), began, 0, level_one).unwrap();
    capped(&degraded(corrupt, 30_001), began, 0, level_one).unwrap_err();
    capped(&degraded(corrupt, cap), began, 0, level_one).unwrap_err();
    capped(&degraded(corrupt, 3_600_000), began, 0, level_one).unwrap_err();
    let level_three = Some(Duration::from_secs(3_600));
    capped(&degraded(corrupt, 3_600_000), began, 0, level_three).unwrap();
    capped(&degraded(corrupt, 3_600_001), began, 0, level_three).unwrap_err();
    let other = lsr_core::DegradedCause::StoreRefused;
    capped(&degraded(other, cap), began, 0, level_three).unwrap();
    capped(&degraded(other, cap + 1), began, 0, level_three).unwrap_err();
}

/// A wait is kept per task, the later of two, and a task's success clears its own alone.
#[test]
fn an_announced_wait_is_cleared_by_its_own_tasks_success() {
    let at = Timestamp::from_unix_millis;
    let mut waits = Announced::default();
    waits.note(Task::Upload, at(30));
    waits.note(Task::Upload, at(20));
    waits.note(Task::Sync, at(10));
    waits.note(Task::Maintenance, at(99));
    assert_eq!(waits.until(), Some(at(30)));
    waits.succeeded(Task::Upload);
    assert_eq!(waits.until(), Some(at(10)));
    waits.succeeded(Task::Sync);
    assert_eq!(waits.until(), None);
    let mut kept = Announced::default();
    kept.keep(waits);
    assert_eq!(kept.until(), None);
}

/// A failed request is its task's by key: a level-0 file is a commit's way up, and a compaction's
/// or snapshot's output is maintenance's, which holds no commit's wait.
#[test]
fn a_failed_request_is_its_tasks_by_key() {
    use crate::generate::Target;
    use lsr_core::StoreOp;
    let range = |lo, hi| {
        lsr_ltx::TxidRange::new(
            lsr_ltx::Txid::new(lo).unwrap(),
            lsr_ltx::Txid::new(hi).unwrap(),
        )
        .unwrap()
    };
    let l0 = Some(FileKey::new(lsr_core::Level::ZERO, range(3, 3)));
    let l1 = Some(FileKey::new(lsr_core::Level::new(1).unwrap(), range(1, 3)));
    let first_snapshot = Some(FileKey::snapshot(lsr_ltx::Txid::MIN));
    let snapshot = Some(FileKey::snapshot(lsr_ltx::Txid::new(3).unwrap()));
    assert_eq!(
        task_of_failure(Target::Staging, StoreOp::Upload, l0),
        Some(Task::Sync)
    );
    assert_eq!(
        task_of_failure(Target::Staging, StoreOp::Read, l0),
        Some(Task::Upload)
    );
    assert_eq!(
        task_of_failure(Target::Remote, StoreOp::Upload, l0),
        Some(Task::Upload)
    );
    // Transaction 1 is staged at level 0 and uploaded directly to level 9 (D749).
    assert_eq!(
        task_of_failure(Target::Remote, StoreOp::Upload, first_snapshot),
        Some(Task::Upload)
    );
    assert_eq!(
        task_of_failure(Target::Remote, StoreOp::Read, first_snapshot),
        Some(Task::Upload)
    );
    assert_eq!(
        task_of_failure(Target::Staging, StoreOp::Upload, first_snapshot),
        None
    );
    for key in [l1, snapshot, None] {
        for store in [Target::Staging, Target::Remote] {
            assert_eq!(
                task_of_failure(store, StoreOp::Upload, key),
                None,
                "{key:?}"
            );
        }
    }
    // The upload task reads its own level-0 upload back from the replica (D580).
    assert_eq!(
        task_of_failure(Target::Remote, StoreOp::Read, l0),
        Some(Task::Upload)
    );
    assert_eq!(task_of_failure(Target::Remote, StoreOp::Read, l1), None);
}

/// The key a drain's excuse for a damaged newest file rests on (`torn_tip`): the level-0 file a
/// boot reads back at the newest id, damaged by the store and still not decoding whole. The
/// store's record alone names more than that (docs/decisions/D478.md).
#[test]
fn a_damaged_tip_is_the_tail_a_boot_reads_and_still_torn() {
    let range = |lo, hi| {
        lsr_ltx::TxidRange::new(
            lsr_ltx::Txid::new(lo).unwrap(),
            lsr_ltx::Txid::new(hi).unwrap(),
        )
        .unwrap()
    };
    let tip = lsr_ltx::Txid::new(3).unwrap();
    let single = FileKey::new(lsr_core::Level::ZERO, range(3, 3));
    let wide = FileKey::new(lsr_core::Level::ZERO, range(1, 3));
    let snapshot = FileKey::new(lsr_core::Level::new(9).unwrap(), range(1, 3));
    let torn = |key: &FileKey| *key == single;
    let none_torn = |_: &FileKey| false;
    // Damaged, still torn, and the only level-0 file at the tip.
    assert_eq!(torn_tip(tip, &[single], &[single], torn), Some(single));
    // A file of more than one id ending at the tip is not the one a boot reads.
    assert_eq!(
        torn_tip(tip, &[wide], &[wide], |key: &FileKey| *key == wide),
        None
    );
    // A whole write went over the damaged key since: the record still names it.
    assert_eq!(torn_tip(tip, &[single], &[single], none_torn), None);
    // The damaged key is gone, and a snapshot holds the tip: the record still names it.
    assert_eq!(torn_tip(tip, &[snapshot], &[single], torn), None);

    // Torn bytes the store did not make, and damage below the tip.
    assert_eq!(torn_tip(tip, &[single], &[], torn), None);
    let below = FileKey::new(lsr_core::Level::ZERO, range(2, 2));
    assert_eq!(
        torn_tip(tip, &[below, single], &[below], |_: &FileKey| true),
        None
    );
}

/// The judge's counter excuse (`docs/decisions/D609.md`) reads the two counters from the pages
/// the simulator holds: at or above the replica's excuses a boot above another writer's file,
/// below it or no counter on either side does not, whatever the other pages hold.
#[test]
fn the_counter_excuse_rests_on_the_counters_alone() {
    let size = PageSize::new(4096).unwrap();
    let bytes = size.bytes();
    let database = |seq: u32, data: u8| {
        let mut image = crate::structured::schema_page(size);
        image.extend(crate::structured::counter_page(size, seq));
        image.extend(vec![data; bytes]);
        image
    };
    let replica = (
        crate::structured::schema_page(size),
        crate::structured::counter_page(size, 2),
    );
    let excuses = |image: &[u8], replica: Option<&(Vec<u8>, Vec<u8>)>, new: bool| {
        counter_excuses(image, bytes, replica, new)
    };
    // Pages differ (page 3), counters say above and equal: excused over a new folder.
    assert!(excuses(&database(3, 9), Some(&replica), true));
    assert!(excuses(&database(2, 9), Some(&replica), true));
    // A kept folder is never excused, whatever the counters say.
    assert!(!excuses(&database(3, 9), Some(&replica), false));
    // Below: not excused.
    assert!(!excuses(&database(1, 9), Some(&replica), true));
    // No counter table in the database: not excused.
    assert!(!excuses(&vec![0; 3 * bytes], Some(&replica), true));
    // The replica's counter cannot be read: nothing to compare, so a new folder carries on.
    let unreadable = (vec![0; bytes], vec![0; bytes]);
    assert!(excuses(&database(3, 9), Some(&unreadable), true));
    assert!(excuses(&database(3, 9), None, true));
    assert!(!excuses(&database(3, 9), None, false));
}

/// A step that takes files from the replica and finds none to take excuses nothing: the replica
/// going back by another hand afterwards still fails.
#[test]
fn a_removal_that_took_nothing_excuses_no_regression() {
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut runner = Runner::configured(
        Seed::new(1),
        &Opts {
            drawn: true,
            ..Opts::default()
        },
    );
    for op in [
        commit.clone(),
        Op::Settle,
        Op::ShutdownWithSnapshot,
        commit,
        Op::UntilPublished,
    ] {
        runner.apply(&op).unwrap();
    }
    runner
        .judge_history(crate::history::Ask::default())
        .unwrap();
    let level_zero: Vec<_> = (runner.w.remote_level_zero().unwrap().iter())
        .filter(|info| info.key.level() == lsr_core::Level::ZERO)
        .map(|info| info.key)
        .collect();
    runner.w.remote_delete(&level_zero).unwrap();
    runner
        .apply(&Op::Remote(crate::generate::RemoteOp::RemoveUnrecognized))
        .unwrap();
    let judged = runner.judge_history(crate::history::Ask::default());
    assert!(
        matches!(
            judged,
            Err(Violation::History(
                lsr_history::Anomaly::WentBackwards { .. }
            ))
        ),
        "{judged:?}"
    );
}

/// A gap a restore in flight reports is excused only when a rollback took every transaction in it
/// and none was put again before the restore began, and never for a restore to a transaction it
/// could plan when it began.
#[test]
fn a_gap_is_explained_only_by_a_lost_transaction_inside_it() {
    use lsr_core::RestoreTarget::{Latest, Txid as To};
    let commit = || Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut runner = Runner::configured(
        Seed::new(1),
        &Opts {
            allow_stop: true,
            ..Opts::default()
        },
    );
    let apply = |runner: &mut Runner, ops: &[Op]| {
        for op in ops {
            runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
        }
    };
    let published = [commit(), Op::UntilPublished];
    for _ in 0..3 {
        apply(&mut runner, &published);
    }
    apply(
        &mut runner,
        &[Op::Remote(crate::generate::RemoteOp::RollBack)],
    );
    apply(&mut runner, &published);
    let lost: Vec<u64> = runner.w.lost.iter().map(|id| id.get()).collect();
    let [id] = *lost.as_slice() else {
        panic!("one transaction is lost: {lost:?}");
    };
    let txid = |n| lsr_ltx::Txid::new(n).unwrap();
    let gap = |have, next| lsr_core::PlanOutcome::Gap {
        have_through: txid(have),
        next_starts: txid(next),
    };
    let before = runner.w.remote_recorder.len();
    for (target, have, next, explained) in [
        (Latest, id - 1, id + 1, true),
        (To(txid(id + 2)), id - 1, id + 1, false),
        (Latest, id - 2, id + 1, false),
        (Latest, id - 1, id + 2, false),
        (Latest, id, id + 1, false),
    ] {
        assert_eq!(
            runner.gap_over_lost(before, target, &gap(have, next)),
            explained,
            "{target:?}: {have} to {next}"
        );
    }
    // A snapshot puts the transaction again: a restore begun since has no such excuse.
    apply(
        &mut runner,
        &[Op::Settle, Op::ClockJump(60_000), Op::Settle],
    );
    let after = runner.w.remote_recorder.len();
    let over = gap(id - 1, id + 1);
    assert!(runner.gap_over_lost(before, Latest, &over));
    assert!(!runner.gap_over_lost(after, Latest, &over));
}
