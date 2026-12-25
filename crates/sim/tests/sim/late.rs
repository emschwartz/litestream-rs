//! Requests that reach the bucket after the client gave up on them
//! (`HttpFault::LandsLate`, `Op::LandLate`).

use std::io::ErrorKind;

use lsr_core::{StoreError, StoreOp};
use lsr_sim::generate::{AppAt, AppOp, EnvFault, Hold, HttpFault, HttpShape, MetaOp, Op, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::{FaultShape, Opts, Seed, Target};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn s3() -> Opts {
    Opts {
        remote_s3: true,
        ..Opts::default()
    }
}

/// An upload timed out, its retry landed, and then the first one arrives: before and after
/// more commits, and across a restart.
#[test]
fn a_put_that_lands_after_its_retry_changes_nothing() {
    for restart in [false, true] {
        let mut ops = vec![
            commit(),
            Op::Settle,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            commit(),
            Op::Tick,
            Op::ClockJump(120_000),
            Op::Settle,
            commit(),
            Op::Settle,
        ];
        if restart {
            ops.push(Op::Restart);
        }
        ops.extend([
            Op::LandLate(0),
            Op::Restore,
            commit(),
            Op::Settle,
            Op::Restore,
        ]);
        let report = run_ops(Seed::new(1), &ops, &s3())
            .unwrap_or_else(|failure| panic!("restart {restart}: {failure}"));
        assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    }
}

/// An upload timed out, the process restarted, and the upload arrives before the new process
/// has sent its own.
#[test]
fn a_put_that_lands_after_a_restart_is_taken_as_the_file_it_is() {
    let ops = [
        commit(),
        Op::Settle,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restart,
        Op::LandLate(0),
        Op::Settle,
        commit(),
        Op::Settle,
        Op::Restore,
    ];
    let report = run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
}

/// On a bucket without create-only writes, a replace that lands late was sent by a process that
/// had reported it, and stays excused after a restart took that report with it.
#[test]
fn a_reported_replace_that_lands_late_is_excused_across_a_restart() {
    for restart in [false, true] {
        let mut ops = vec![
            commit(),
            Op::Settle,
            commit(),
            Op::Settle,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            commit(),
            Op::Tick,
            Op::Tick,
        ];
        if restart {
            ops.push(Op::Restart);
        }
        ops.extend([Op::LandLate(0), Op::Tick, commit(), Op::Settle, Op::Restore]);
        let opts = Opts {
            no_create_only: true,
            allow_stop: true,
            ..s3()
        };
        let report = run_ops(Seed::new(1), &ops, &opts)
            .unwrap_or_else(|failure| panic!("restart {restart}: {failure}"));
        assert_eq!(
            report.reach.get("remote.replaced_unguarded.late"),
            1,
            "restart {restart}"
        );
    }
}

/// The store takes an upload one byte short. No delete is sent, so none can land after the key is
/// written again; a restore before the retry may stop on the short object, one after it may not.
#[test]
fn a_short_upload_sends_no_delete_that_could_land_late() {
    let mut ops = vec![
        commit(),
        Op::Settle,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restore,
        Op::UntilPublished,
        Op::Restore,
    ];
    run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
    // A delete sent would wait here to land late.
    ops.push(Op::LandLate(0));
    let failure = run_ops(Seed::new(1), &ops, &s3()).expect_err("a delete was sent");
    assert!(
        failure.violation.to_string().contains("nothing to act on"),
        "{failure}"
    );
}

/// The store takes a snapshot one byte short, and the answer to the engine's one delete of it is
/// lost. The short object stays listed inside the current snapshot window, but the job failed, so
/// the snapshot is taken again after its wait. When the old delete then reaches the bucket, a
/// restore of the latest state still has a snapshot to start from, though retention has deleted
/// the one from the day before (`docs/decisions/D783.md`).
#[test]
fn a_rejected_snapshot_whose_delete_lands_late_was_taken_again_before() {
    use lsr_sim::store::RecorderEvent;
    let opts = Opts {
        record: true,
        ..s3()
    };
    let run = |ops: &[Op]| {
        run_ops(Seed::new(1), ops, &opts).unwrap_or_else(|failure| panic!("{failure}: {ops:?}"))
    };
    // What the bucket took, in order: the keys put and the keys deleted.
    let took = |events: &[RecorderEvent]| -> Vec<(&'static str, Vec<lsr_core::FileKey>)> {
        let one = |event: &RecorderEvent| match event {
            RecorderEvent::Put { key, .. } => ("put", vec![*key]),
            RecorderEvent::Delete { keys, .. } => ("delete", keys.clone()),
        };
        events.iter().map(one).collect()
    };
    let snapshot = |(what, keys): &(&str, Vec<lsr_core::FileKey>)| {
        *what == "put" && keys.iter().all(|key| key.level().is_snapshot())
    };

    // A day and an hour on, the next snapshot is due and the one before it is past retention.
    let mut ops = vec![
        commit(),
        Op::Settle,
        commit(),
        Op::Settle,
        Op::ClockJump(90_000_000),
        commit(),
    ];
    // The same history with no fault says which upload from here is the snapshot, and which tick
    // ends it.
    let armed = ops.len();
    let ticks = |count: usize| vec![Op::Tick; count];
    let plain = run(&[ops.as_slice(), &ticks(60)].concat());
    let commits = |op: usize| usize::try_from(plain.remote_counts[op].commits).unwrap();
    let before = commits(armed - 1);
    let saw = took(&plain.remote_events);
    let puts: Vec<_> = saw.iter().filter(|(what, _)| *what == "put").collect();
    let ahead = puts[before..]
        .iter()
        .position(|put| snapshot(put))
        .unwrap_or_else(|| panic!("no snapshot after put {before}: {saw:?}"));
    let ends = (armed..armed + 60)
        .find(|op| commits(*op) > before + ahead)
        .expect("a tick puts the snapshot");

    ops.extend([
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: u16::try_from(ahead).unwrap(),
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
    ]);
    ops.extend(ticks(ends - armed + 1));
    // Committed in the snapshot's wait, so the retry writes a later key and the late delete
    // cannot take it.
    ops.push(commit());
    ops.extend(ticks(40));
    ops.extend([Op::LandLate(0), Op::Restore]);
    let report = run(&ops);
    let saw = took(&report.remote_events);
    let [short] = report.remote_damaged[..] else {
        panic!("damaged {:?}: {saw:?}", report.remote_damaged);
    };
    assert!(short.level().is_snapshot(), "{short}: {saw:?}");
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    // The late delete took the short object and nothing else, after a later snapshot went up.
    let landed = saw
        .iter()
        .position(|event| *event == ("delete", vec![short]))
        .unwrap_or_else(|| panic!("the delete of {short} never landed: {saw:?}"));
    let again = saw[..landed]
        .iter()
        .find(|put| snapshot(put) && put.1[0].range().max() > short.range().max())
        .unwrap_or_else(|| panic!("no snapshot after {short}: {saw:?}"))
        .1[0];
    // In the same snapshot window, a day by default: an engine that takes the short object for
    // the window's snapshot writes one too, in the next.
    let day = |wanted: lsr_core::FileKey| {
        let put_at = |event: &RecorderEvent| match event {
            RecorderEvent::Put { key, at, .. } if *key == wanted => Some(at.unix_millis()),
            RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
        };
        let at = report.remote_events.iter().find_map(put_at);
        at.unwrap_or_else(|| panic!("no put of {wanted}: {saw:?}")) / 86_400_000
    };
    assert_eq!(day(again), day(short), "{again} after {short}: {saw:?}");
}

/// A snapshot is stamped when its upload begins and sent over several ticks. Here its put times
/// out and lands later, after the clock moved on. The judge of created-at times must take the
/// time the upload began, not the time it landed (recorded from nightly simulator seed
/// 0x0000126d6dde0888, shortened).
#[test]
fn a_snapshot_that_lands_late_keeps_the_time_its_upload_began() {
    use lsr_core::{SourceError, SourceOp};
    use lsr_sim::generate::EnvFault;
    use lsr_sim::run::Condition;
    let ops = [
        Op::Shrink { pages: 3 },
        Op::Shutdown,
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Shrink { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::CommitInTick { pages: 4 },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::HttpFault(HttpFault::TruncateBody(HttpShape::Get)),
        Op::EnvFault(EnvFault::Source(SourceOp::BumpSeq, SourceError::Busy)),
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::ClockJump(11005),
        Op::Tick,
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4064, 20320], 40640, 58143, None, 3001)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x0000126d6dde0888), &ops, &opts) {
        panic!("{failure}");
    }
}

/// The accepted limit of `docs/decisions/D600.md` (`docs/limitations.md`, nightly seed
/// 0x0000126d6ded42c2, shortened): a put of level-0 file 2 times out and the process shuts down;
/// the next start, its staging gone, stages other changes under id 2, retention deletes that file,
/// and the first put then lands under the freed name. A restore to transaction 2 returns the old
/// file's database with no error. The judge counts the key as sent twice and passes the run, as
/// the limit allows; no restore past the key is wrong in this history (`late_put` holds those
/// that are, docs/decisions/D716.md).
#[test]
fn a_late_put_after_retention_at_a_reused_id_is_the_accepted_limit() {
    use lsr_sim::generate::{Hold, MetaOp, WalOp};
    let ops = vec![
        Op::Tick,
        Op::Tick,
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 10,
        },
        Op::Tick,
        Op::Meta(MetaOp::FlipNewestByte),
        Op::Tick,
        commit(),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(7),
        slice_bytes: std::num::NonZeroU64::new(1024),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![2858, 8574, 34296],
                102_888,
                1_300_000,
                Some(20147),
                2441,
            )
            .expect("a drawn ladder"),
        ),
        permanent: vec![lsr_sim::run::Condition::RequestsFail(83)],
        restore_polls: 0,
        restore_script: Some(lsr_sim::run::ScriptedRestore {
            after_txid: 6,
            wait_ticks: 0,
            as_of_txid: 2,
            plus_millis: -62_000,
            polls: 1,
        }),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x0000_126d_6ded_42c2), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("http_fault.landed_late") >= 1);
    assert_eq!(report.reach.get("judge.sent_again.level_zero_resent"), 1);
    assert_eq!(report.reach.get("history.judged.level_zero_resent"), 1);
    // A restore made while the snapshot over id 2 replaced the level-0 files reads the other
    // content, and is judged against either.
    assert!(report.reach.get("restore.during.resent_key") >= 1);
}

/// Nightly simulator seed 0x436ad7c336870236 (the per-push job), shortened: the put of level-0
/// file 12 is answered 500 without reaching the bucket, the newest staged file is deleted, and
/// the next put of id 12 holds other pages. The bucket never held the first put and holds no
/// request of it to land late, so the second races nothing. The send-time oracle once counted
/// every failed answer as a put that may still land and failed the run with
/// `KeySentWithOtherPages`; it now asks the bucket.
#[test]
fn a_put_after_one_that_never_reached_the_bucket_races_nothing() {
    use std::num::NonZeroU64;

    use lsr_sim::ClockLaw;
    use lsr_sim::generate::{Hold, MetaOp};
    use lsr_sim::ladder::Ladder;
    use lsr_sim::remote::Parts;
    let ops = [
        Op::Hold {
            hold: Hold::SlowStaging(817),
            ticks: 3,
        },
        Op::Hold {
            hold: Hold::SlowStaging(560),
            ticks: 11,
        },
        Op::Shutdown,
        Op::HttpFault(HttpFault::Internal(HttpShape::Put)),
        Op::Hold {
            hold: Hold::SlowStaging(176),
            ticks: 3,
        },
        commit(),
        Op::StagingDamage(MetaOp::DeleteNewest),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        remote_s3: true,
        clock_law: ClockLaw::EachRead,
        slice_bytes: NonZeroU64::new(256),
        remote_parts: Parts::new(256, 3),
        ladder: Ladder::new(vec![2265, 6795], 13590, 21176, Some(18873), 4972),
        restore_polls: 2,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x436a_d7c3_3687_0236), &ops, &opts) {
        panic!("{failure}");
    }
}
fn outside_delete_ops(deletes: usize) -> Vec<Op> {
    let mut ops = vec![
        commit(),
        Op::Settle,
        // A reader holds the WAL so no checkpoint restarts it: the next start continues it.
        Op::OtherProcessReader { begin: true },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    ops.extend(vec![Op::StagingDamage(MetaOp::DeleteNewest); deletes]);
    ops.extend([
        Op::Restart,
        commit(),
        Op::Settle,
        Op::LandLate(0),
        Op::Settle,
        Op::Restore,
    ]);
    ops
}

fn outside_delete_opts() -> Opts {
    Opts {
        no_create_only: true,
        allow_stop: true,
        ..s3()
    }
}

/// An outside hand deletes the newest staged files while a put of one can still land: the next
/// start finds staging at the replica's tip, so it stages other pages under the id the old put
/// is on its way to, and the old put lands over them. The engine never deletes a staged file it
/// has not uploaded, so only this deletion makes it possible (docs/decisions/D435.md). The judge
/// excuses that key, and counts the excuse.
#[test]
fn a_put_landing_late_after_an_outside_staged_delete_is_excused() {
    let ops = outside_delete_ops(2);
    let report = run_ops(Seed::new(1), &ops, &outside_delete_opts())
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("http_fault.landed_late") >= 1);
    assert!(report.reach.get("judge.sent_again.level_zero_resent") >= 1);
    assert!(report.reach.get("check.write_once.excused") >= 1);
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
}

/// The same ops with no outside deletion: the engine never takes the id again, so nothing is
/// sent twice and the excuse is never used.
#[test]
fn the_same_history_without_the_outside_delete_uses_no_excuse() {
    let ops = outside_delete_ops(0);
    let report = run_ops(Seed::new(1), &ops, &outside_delete_opts())
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("judge.sent_again.level_zero_resent"), 0);
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
    assert_eq!(report.reach.get("history.excused.level_zero_resent"), 0);
}

/// A deletion with nothing in flight excuses nothing: only the key whose put was sent before
/// the deletion is excused, however many ids an earlier deletion covered.
#[test]
fn an_early_outside_delete_with_nothing_in_flight_excuses_nothing_later() {
    let mut ops = vec![
        commit(),
        Op::Settle,
        Op::StagingDamage(MetaOp::DeleteNewest),
    ];
    ops.extend(outside_delete_ops(0));
    let report = run_ops(Seed::new(1), &ops, &outside_delete_opts())
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("judge.sent_again.level_zero_resent"), 0);
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
    // The deletion-site guard: the early deletion had no put in doubt, so it recorded no key.
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 0);
}

/// The accepted limit of an outside staged delete (docs/decisions/D435.md), seen by the history
/// judge: the first process sends file 2, its answer is lost and the put is still on its way, the
/// app shrinks the database, and an outside hand deletes the newest two staged files. The next
/// process stages other pages under id 2 and puts them, and then the old put lands over them:
/// the replica's `Latest` goes back from the shrunk state to the one before. No report of the
/// engine's can follow it (nothing it can see shows the id was sent), so the run excuses that
/// `Latest` once, for the key sent with two contents. The judge failed it before (fresh seed
/// 0x4e5a2fec9914122f, shrunk; docs/decisions/D460.md).
#[test]
fn a_late_put_over_a_reused_key_after_an_outside_staged_delete_takes_latest_back() {
    let mut ops = vec![
        commit(),
        Op::Settle,
        // A reader holds the WAL so no checkpoint restarts it: the next start continues it.
        Op::OtherProcessReader { begin: true },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Shrink { pages: 1 },
    ];
    ops.extend(vec![Op::StagingDamage(MetaOp::DeleteNewest); 2]);
    ops.extend([
        Op::Restart,
        commit(),
        Op::Settle,
        Op::LandLate(0),
        Op::Settle,
        Op::Restore,
    ]);
    let report = run_ops(Seed::new(1), &ops, &outside_delete_opts())
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    assert!(report.reach.get("http_fault.landed_late") >= 1);
    assert_eq!(report.reach.get("history.excused.level_zero_resent"), 1);
    assert_eq!(report.reach.get("history.judged.level_zero_resent"), 1);
}

/// A lying disk and a power loss rewind the database; a put of the snapshot staged after the
/// rewind (id 3) times out and lands late; an outside hand deletes the staged file, so a later
/// start stages id 3 again from a newer commit and builds 4 and 5 on it; then the old put lands
/// over 3. A restore to 4 or 5 passes through the older content of 3 and builds a database no
/// commit had: the cost docs/decisions/D435.md accepts for restores through the key, which the
/// judges excused only at the key's own id (nightly seed 0x4bf6a67b5b7b1018, shrunk; "restoring
/// Txid(4) differs from commit 10 first at page 1" on the old judges).
fn older_content_ops(outside_delete: bool) -> Vec<Op> {
    let mut ops = vec![
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 7,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Meta(MetaOp::FlipNewestByte),
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Read,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 6,
        },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 6,
        },
        Op::LandLate(0),
        Op::StagingDamage(MetaOp::FlipNewestByte),
    ];
    if !outside_delete {
        ops.retain(|op| *op != Op::StagingDamage(MetaOp::DeleteNewest));
    }
    ops
}

fn older_content_opts() -> Opts {
    Opts {
        kill_after_fault: true,
        no_create_only: true,
        ..s3()
    }
}

/// Without the outside deletion the engine never stages id 3 twice, and nothing is excused.
#[test]
fn without_the_outside_delete_no_restore_passes_older_content() {
    let report = run_ops(
        Seed::new(0x4bf6a67b5b7b1018),
        &older_content_ops(false),
        &older_content_opts(),
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("check.txid.past_older"), 0);
    assert_eq!(report.reach.get("history.past_older"), 0);
    assert_eq!(report.reach.get("check.late_put.unseen"), 0);
    assert_eq!(report.reach.get("history.late_put.unseen"), 0);
}

/// On a bucket without create-only writes, a replacing put is held and its process crashes;
/// staging then loses the file it sent and the app commits on. The put lands after the next
/// process booted from the WAL: that engine meets a whole file at the id it staged its own
/// different file under, cannot tell it from another writer's, and stops. The operator starts
/// it again and it replicates on (docs/decisions/D491.md).
fn own_late_ops(damage: bool) -> Vec<Op> {
    let mut ops = vec![
        commit(),
        Op::Settle,
        Op::Restart,
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Tick,
        Op::Restart,
    ];
    if damage {
        ops.push(Op::StagingDamage(MetaOp::DeleteNewest));
    }
    ops.extend([
        commit(),
        Op::Tick,
        Op::LandLate(0),
        Op::Settle,
        commit(),
        Op::Settle,
        Op::Restore,
    ]);
    ops
}

/// How many stops the run excused as over an earlier process's late put, and how many boot
/// refusals the operator answered with `lsr trust-local`.
fn own_late_stops(damage: bool) -> (u64, u64) {
    let opts = Opts {
        no_create_only: true,
        ..s3()
    };
    let report = run_ops(Seed::new(1), &own_late_ops(damage), &opts)
        .unwrap_or_else(|failure| panic!("damage {damage}: {failure}"));
    (
        report.reach.get("stop.other_writer.own_late"),
        report.reach.get("refusal.trust_local"),
    )
}

#[test]
fn an_earlier_process_put_landing_over_a_lost_staged_file_is_a_stop_then_a_restart() {
    // The restart's boot refuses the object as recovery does, and the operator trusts local.
    assert_eq!(own_late_stops(true), (1, 1));
}

/// With staging intact the next process sends the same file the late put carries: nothing to stop
/// for, and nothing excused.
#[test]
fn the_same_late_put_over_an_intact_staged_file_uses_no_excuse() {
    assert_eq!(own_late_stops(false), (0, 0));
}

/// A held put of the engine's own file lands over a file another writer put at the same id,
/// while the engine, restarted over that file, is stopped for it. It stays stopped and reports
/// the same refusal on every later tick; the runner judged each one again against the replica
/// as it now is, found no other writer's file standing and staging intact, and called the
/// refusal an engine bug. A refusal is judged in the tick that made it, against the replica
/// that boot listed.
#[test]
fn a_late_put_over_another_writers_file_does_not_reopen_the_refusal() {
    use lsr_sim::generate::RemoteOp;
    let ops = [
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Settle,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Remote(RemoteOp::GoStart),
        Op::Remote(RemoteOp::GoPut),
        Op::Restart,
        Op::Tick,
        Op::Tick,
        Op::LandLate(0),
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("refusal.foreign") > 0 && report.reach.get("http_fault.landed_late") > 0,
        "the refusal and the late landing were not both reached"
    );
}

/// A put timed out and stayed on its way; the process died and staging lost every file, so the
/// next process, with the replica still lacking the transaction, staged it again from a snapshot
/// at the same id and put that. When the first put lands over the new copy, the replica holds the
/// earlier process's file under a key below its tip, and the boot after stops for another writer,
/// as it must (it cannot tell its own stale put from another writer's, and the two files are
/// of another length: docs/decisions/D600.md). The judge counts the staged copy that departs
/// from the replica as the refusal's cause, and the operator's trust-local lets the run go on.
#[test]
fn a_lost_staged_file_whose_put_lands_late_under_the_tip_is_a_cause_for_a_refusal() {
    let ops = [
        commit(),
        Op::Settle,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Restart,
        Op::StagingDamage(MetaOp::DeleteAll),
        Op::Tick,
        Op::Tick,
        commit(),
        Op::Tick,
        Op::Tick,
        Op::LandLate(0),
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    assert_eq!(report.reach.get("refusal.trust_local"), 1);
}
/// Staging is wiped under a running engine while a put of its first file is held on its way: the
/// engine numbers again from the empty replica and sends the same id with the pages it holds now.
/// Either content may be what the key holds once the held put lands, the accepted limit of
/// docs/decisions/D600.md, and no process death is needed for it: the judge excuses the resend
/// though one process sent both contents.
#[test]
fn a_wipe_under_a_running_engine_excuses_its_resend_of_a_held_id() {
    let ops = [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 3,
        },
        Op::Meta(MetaOp::DeleteAll),
    ];
    let opts = Opts {
        remote_s3: true,
        ..Opts::default()
    };
    run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
}

/// The first file's put timed out and stays on its way; the process ends and the staged copy is
/// lost as `lost` says, whose last tick is the next process's boot over an empty replica. The put
/// lands before that process stages anything (its WAL does not read yet): a listing shows a file
/// at the first id that nothing local accounts for, and the engine stops for another writer.
fn first_put_lands_before_anything_is_staged(lost: &[Op]) -> Vec<Op> {
    let mut ops = vec![
        commit(),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    ops.extend_from_slice(lost);
    ops.extend([
        Op::LandLate(0),
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 2,
        },
        Op::Settle,
        commit(),
        Op::Settle,
        Op::Restore,
    ]);
    ops
}

/// A wipe, or a staging backup put back, takes the sent copy, so the stop is the accepted one. Starting the engine again is
/// enough: with nothing staged, the boot judges the file by the database's own counter, and no
/// `lsr trust-local` is needed.
#[test]
fn a_first_put_landing_after_a_wipe_is_a_stop_that_a_restart_clears() {
    let wipe =
        first_put_lands_before_anything_is_staged(&[Op::EnvFault(EnvFault::WipeStaging), Op::Tick]);
    // A staging backup from before the first file, put back, takes the copy as a wipe does.
    let mut put_back = vec![Op::Meta(MetaOp::Save)];
    put_back.extend(first_put_lands_before_anything_is_staged(&[
        Op::Meta(MetaOp::Restore),
        Op::Restart,
        Op::Tick,
    ]));
    for ops in [wipe, put_back] {
        let report =
            run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
        assert_eq!(report.reach.get("stop.other_writer.own_late"), 1);
        assert_eq!(report.reach.get("refusal.trust_local"), 0);
    }
}

/// The same stop where the staged copy rotted on disk after the send, with no hand touching
/// staging: the boot that reads it deletes it, and the late put stops the engine. The owner
/// accepted this stop (docs/decisions/D690.md), so it is excused as a wipe is, and a restart
/// clears it. A copy damaged before the send excuses nothing
/// (`run::tests::late::a_copy_damaged_before_the_send_excuses_no_stop_over_the_first_file`).
#[test]
fn a_first_put_landing_after_its_staged_copy_rotted_is_excused() {
    let rot = [
        Op::Restart,
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let ops = first_put_lands_before_anything_is_staged(&rot);
    let report = run_ops(Seed::new(1), &ops, &s3()).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("stop.other_writer.own_late"), 1);
    assert_eq!(report.reach.get("refusal.trust_local"), 0);
}
