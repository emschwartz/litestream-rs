//! Requests that reach the bucket after the client gave up on them
//! (`HttpFault::LandsLate`, `Op::LandLate`).

use std::io::ErrorKind;

use lsr_core::{StoreError, StoreOp};
use lsr_sim::generate::{AppAt, AppOp, Hold, HttpFault, HttpShape, MetaOp, Op, WalOp};
use lsr_sim::ladder::Ladder;
use lsr_sim::run::run_ops;
use lsr_sim::{AfterRestart, FaultShape, Opts, Seed, Target};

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

/// Nightly seed 0x0000126d6ded42c2, shortened: a put of level-0 file 2 times out and the process
/// shuts down, and the put lands late. The next start cannot show the put is over, so it never
/// stages other changes under id 2: its snapshot takes 2 and 3 and a cap follows
/// (`docs/decisions/D425.md`). Before that, retention deleted the next start's own file 2 and the
/// late put came back under the freed name, and a restore to transaction 2 returned the old
/// file's database with no error.
#[test]
fn a_late_put_after_retention_never_brings_back_an_older_file_at_a_reused_id() {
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
                118_275,
                Some(20147),
                2441,
            )
            .expect("a drawn ladder"),
        ),
        permanent: vec![lsr_sim::run::Condition::RequestsFail(83)],
        restore_polls: 1,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x0000_126d_6ded_42c2), &ops, &opts) {
        panic!("{failure}");
    }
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
    assert!(report.reach.get("judge.sent_again.outside_staged_delete") >= 1);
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
    assert_eq!(
        report.reach.get("judge.sent_again.outside_staged_delete"),
        0
    );
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
    assert_eq!(report.reach.get("history.excused.outside_staged_delete"), 0);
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
    assert_eq!(
        report.reach.get("judge.sent_again.outside_staged_delete"),
        0
    );
    assert_eq!(report.reach.get("check.write_once.excused"), 0);
    // The deletion-site guard: the early deletion had no put in doubt, so it recorded no key.
    assert_eq!(report.reach.get("outside_delete.nothing_in_flight"), 1);
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 0);
}

/// The accepted limit of an outside staged delete (docs/decisions/D435.md), seen by the history
/// judge: the first process sends `3-3`, its answer is lost and the put is still on its way, the
/// drain is cut, the app shrinks the database, and an outside hand deletes the newest staged file.
/// The next process stages other pages under `3-3` and puts them, and then the old put lands
/// over them: the replica's `Latest` goes back from the shrunk state to the one before. No report
/// of the engine's can follow it (nothing it can see shows the id was sent), so the run excuses
/// that `Latest` once, for the key sent with two contents. The judge failed it before (fresh seed
/// 0x4e5a2fec9914122f, shrunk; docs/decisions/D460.md).
#[test]
fn a_late_put_over_a_reused_key_after_an_outside_staged_delete_takes_latest_back() {
    let ops = [
        Op::Vacuum { page_size: None },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shrink { pages: 0 },
        Op::OtherProcessReader { begin: true },
        Op::LandLate(0),
        Op::Meta(MetaOp::FlipNewestByte),
        Op::OtherProcessReader { begin: true },
        Op::Shrink { pages: 0 },
        Op::Spill,
        Op::LandLate(0),
        Op::CommitInTick { pages: 0 },
        Op::Commit {
            pages: 0,
            grow: false,
        },
        Op::Meta(MetaOp::FlipNewestByte),
        Op::EnvFault(lsr_sim::EnvFault::WipeStaging),
        Op::Verify,
        Op::Shutdown,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::FlipByteOnRead { at: 1442 },
        },
        Op::Shrink { pages: 1 },
        Op::Verify,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Shutdown,
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::Restore,
        Op::Spill,
        Op::Meta(MetaOp::DeleteAll),
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        error_domain: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3415, 17075, 51225],
                153_675,
                199_538,
                Some(9885),
                3951,
            )
            .expect("a ladder"),
        ),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4e5a_2fec_9914_122f), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    assert!(report.reach.get("http_fault.landed_late") >= 1);
    assert_eq!(report.reach.get("history.excused.outside_staged_delete"), 1);
    assert_eq!(report.reach.get("history.judged.outside_staged_delete"), 1);
}

/// The first process stages the bridge `1-2` and its cap `3-3`, uploads the bridge, and the
/// put of the cap times out and lands later. The next boot's listing reads the replica's
/// newest file torn (every read of the replica lies), so it confirms nothing, and it drops the
/// staged cap (its header no longer names a WAL origin). Staging held id 3 past the listed
/// tail, so 3 is in doubt: the engine bridges over it (`3-4`) instead of staging other pages
/// under `3-3` while the old put may still land. Judging the doubt from the confirmed tip
/// alone, as over an empty replica, sent `3-3` again with other pages (nightly seed
/// 0x4c7cf73b846a32c5, shrunk).
#[test]
fn a_staged_file_past_a_tail_read_torn_stays_in_doubt() {
    let ops = [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 1,
        },
    ];
    let opts = Opts {
        no_create_only: true,
        ..s3()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("judge.sent_again.judged") >= 1);
    assert_eq!(
        report.reach.get("judge.sent_again.outside_staged_delete"),
        0
    );
}

/// A cap (a level-0 file that names no WAL frames) is sent and its answer lost, an outside hand
/// deletes it from staging, and the next start stages another commit under its id but stops on
/// that file's stripped origin before sending it. The lost put then lands: the replica holds the
/// cap, and only the cap, under that id. A restore through the id builds the commit the cap was
/// staged from, which is right; the judge once took the commit of the newest file staged under
/// the id instead and called it a wrong restore (sim-pr seed 0x4d27ae0b4f35220c, shrunk).
#[test]
fn a_late_cap_is_judged_by_the_commit_its_own_bytes_were_staged_from() {
    use lsr_sim::generate::{AppAt, AppOp, MetaOp};
    use lsr_sim::sqlite::OtherProcessMode;
    let in_tick = |op| Op::AppInTick {
        at: AppAt::Call(0),
        op,
    };
    let ops = [
        Op::Shrink { pages: 2 },
        Op::Vacuum { page_size: None },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        in_tick(AppOp::Spill { pages: 0 }),
        Op::Tick,
        in_tick(AppOp::Spill { pages: 1 }),
        Op::Tick,
        // The checkpoint leaves nothing past the replica's tip: the engine stages and starts
        // sending the cap, a slice a tick, and the answer to its put is lost.
        in_tick(AppOp::Checkpoint(OtherProcessMode::Passive)),
        in_tick(AppOp::Commit {
            pages: 0,
            grow: false,
        }),
        Op::StagingDamage(MetaOp::DeleteNewest),
        in_tick(AppOp::Spill { pages: 0 }),
        Op::Tick,
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        Op::LandLate(0),
    ];
    let opts = Opts {
        slice_bytes: std::num::NonZeroU64::new(256),
        ..s3()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
}

/// On a store without conditional writes, the other writer puts its own files over two of the
/// engine's level-0 keys, and a merge of them into a level-9 snapshot is sent with its answer
/// lost. The dead process's late put of one of those keys then lands over the other writer's file,
/// and the next process merges the snapshot again from the inputs as they now stand: other pages
/// under the same key. No condition could have kept the inputs as they were (`docs/decisions.md` D79
/// accepts the replace and reports it), so the judge excuses that key, and only because the one
/// input that changed between the two sends was changed by another hand (docs/decisions/D445.md).
#[test]
fn a_merge_sent_again_over_inputs_another_hand_replaced_is_excused() {
    use lsr_sim::generate::WalOp;
    let wal = |op, ticks| Op::WalDamage { op, ticks };
    let late = || Op::HttpFault(HttpFault::LandsLate(HttpShape::Put));
    let crash = || Op::Crash(lsr_sim::CrashKind::Process);
    let ops = [
        late(),
        Op::Tick,
        Op::Shrink { pages: 1 },
        Op::OtherConnectionCommit { pages: 1 },
        Op::SecondWriter { ticks: 4 },
        Op::Shrink { pages: 1 },
        Op::SecondWriter { ticks: 3 },
        late(),
        late(),
        wal(WalOp::RegrowWithoutCommitMarks(0), 6),
        crash(),
        Op::SecondWriter { ticks: 1 },
        wal(WalOp::FlipLastFrameBit, 3),
        crash(),
        Op::LandLate(1),
        wal(WalOp::TearHeader, 4),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        error_domain: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        truncate_pages: std::num::NonZeroU32::new(3),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4223, 16892], 67568, 129_672, Some(12699), 4823)
                .expect("a drawn ladder"),
        ),
        permanent: vec![
            lsr_sim::run::Condition::RequestsFail(98),
            lsr_sim::run::Condition::ReadersHeld,
        ],
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4803_ff88_eca8_f042), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("judge.sent_again.foreign_input"), 1);
    assert!(
        report.reach.get("judge.sent_again.merged")
            >= report.reach.get("judge.sent_again.foreign_input")
    );
}

/// Shrunk from fresh seed 0x4bd15930e4ab01d4 (S3 store with conditional writes): a level-1 merge
/// is sent with its answer lost, the other writer puts its own file over one of the engine's
/// level-0 inputs, and the next send merges the inputs as they now stand, other pages under the
/// key. The engine merges a chain of inputs, never the other writer's overlapping files beside
/// it, and the change came at the same place in the recorder as the first send: the judge failed
/// it on all three counts before (docs/decisions/D448.md).
#[test]
fn a_merge_whose_input_another_writer_replaced_is_excused_with_conditional_writes() {
    use lsr_sim::CrashKind;
    use lsr_sim::generate::WalOp;
    let ops = [
        Op::Pause { read: 8, millis: 0 },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Pause { read: 7, millis: 0 },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 0,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 0,
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 0,
        },
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 0,
        },
        Op::Crash(CrashKind::Process),
        Op::SecondWriter { ticks: 3 },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 6,
        },
        Op::Commit {
            pages: 4,
            grow: true,
        },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 5,
        },
        Op::Meta(MetaOp::DeleteAll),
        Op::SecondWriter { ticks: 6 },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Crash(CrashKind::Process),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 2,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::SecondWriter { ticks: 6 },
        Op::SecondWriter { ticks: 6 },
        Op::Meta(MetaOp::FlipNewestByte),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 3,
        },
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 3,
        },
        Op::Tick,
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::SecondWriter { ticks: 1 },
        Op::SecondWriter { ticks: 2 },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 7,
        },
        Op::SecondWriter { ticks: 6 },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 4,
        },
        Op::SecondWriter { ticks: 6 },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        lying_wal_sync: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(7),
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4bd1_5930_e4ab_01d4), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("judge.sent_again.foreign_input") >= 1);
}

/// Shrunk from fresh seed 0x435417a2f3b032a6 (S3 store with conditional writes): a level-1
/// merge reads its inputs over several ticks, the other writer replaces one of them between
/// those ticks, and the send's answer is lost; the next send merges the input as it now stands.
/// The bucket's inputs at the first send's commit already held the other writer's file, so only
/// the inputs as the merge began show the change (docs/decisions/D448.md).
#[test]
fn a_merge_whose_input_was_replaced_while_it_sliced_is_excused() {
    use lsr_sim::OtherProcessMode;
    use lsr_sim::generate::{AppAt, AppOp, WalOp};
    use lsr_sim::run::Condition;
    let ops = [
        Op::CommitInTick { pages: 4 },
        Op::CommitInTick { pages: 4 },
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 0,
        },
        Op::Commit {
            pages: 2,
            grow: true,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 0,
        },
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::CommitInTick { pages: 1 },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 0,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowWithoutCommitMarks(792_710_619_891_005_358)),
            ticks: 18,
        },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 0,
        },
        Op::SecondWriter { ticks: 2 },
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowSameSalts(16_946_851_867_567_577_275)),
            ticks: 21,
        },
        Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 4,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::SecondWriter { ticks: 1 },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 0,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 75,
        },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::ReaderEnd,
        },
        Op::SecondWriter { ticks: 2 },
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Checkpoint(OtherProcessMode::Passive),
        },
        Op::HttpFault(HttpFault::ConnectionReset(HttpShape::Put)),
        Op::SecondWriter { ticks: 7 },
        Op::ClockJump(664),
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::ReaderEnd,
        },
        Op::SecondWriter { ticks: 6 },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::SecondWriter { ticks: 4 },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        lying_wal_sync: true,
        overlap: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        latency_tail: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        slice_bytes: std::num::NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![3665, 14660], 29320, 45272, Some(9477), 2151)
                .expect("a drawn ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        restore_polls: 1,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4354_17a2_f3b0_32a6), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.reach.get("judge.sent_again.foreign_input") >= 1);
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

/// Both judges hold a restore past id 3 that built no commit's database to the same restore with
/// the newer content of 3 put back, and judge the restores past it that need no such help
/// (docs/decisions/D463.md).
#[test]
fn a_restore_past_a_key_holding_its_older_content_is_judged_with_the_newer_content() {
    let report = run_ops(
        Seed::new(0x4bf6a67b5b7b1018),
        &older_content_ops(true),
        &older_content_opts(),
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    for judge in ["check.txid", "history"] {
        let (past, through) = (
            report.reach.get(&format!("{judge}.past_older")),
            report.reach.get(&format!("{judge}.through_older")),
        );
        assert!(through > 0, "{judge}: no restore needed the newer content");
        assert!(past > through, "{judge}: {past} past, {through} repaired");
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
    assert_eq!(report.reach.get("check.txid.through_older"), 0);
    assert_eq!(report.reach.get("history.through_older"), 0);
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

/// Another writer's file at transaction 3 stands when a boot refuses replica files through 3, so
/// the engine stops for it. The engine's own put of 3, sent before and answered as lost, then lands
/// over that file. The engine stays stopped and reports the same refusal on every later tick; the
/// runner judged each one again against the replica as it now is, found no other writer's file
/// standing and staging intact, and called the refusal an engine bug. A refusal is judged in the
/// tick that made it, against the replica that boot listed.
#[test]
fn a_late_put_over_another_writers_file_does_not_reopen_the_refusal() {
    let ops = [
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 30,
        },
        Op::Shrink { pages: 3 },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 7,
        },
        Op::CommitInTick { pages: 0 },
        Op::SecondWriter { ticks: 1 },
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Read),
            ticks: 2,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 2,
        },
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        after_restart: AfterRestart::Busy,
        slice_bytes: std::num::NonZeroU64::new(1024),
        ladder: Some(
            Ladder::new(vec![3688, 14752], 44256, 85236, Some(19114), 3159)
                .expect("a drawn ladder"),
        ),
        restore_polls: 1,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4fb7_e940_9e1e_f1fa), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("refusal.foreign") > 0 && report.reach.get("http_fault.landed_late") > 0,
        "the refusal and the late landing were not both reached"
    );
}

/// A put timed out and stayed on its way; staging then lost that file, and the next process
/// staged its transaction again with other bytes and put it. When the first put lands over the
/// new copy, the replica holds the earlier process's file under a key below its tip, and the
/// boot after stops for another writer, as it must (it cannot tell its own stale put from
/// another writer's). The judge counts the staged copy below the tip that departs from the
/// replica as the refusal's cause, and the operator's trust-local lets the run go on.
#[test]
fn a_lost_staged_file_whose_put_lands_late_under_the_tip_is_a_cause_for_a_refusal() {
    let ops = [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::Vacuum { page_size: None },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Shutdown,
        Op::Tick,
        Op::LandLate(0),
    ];
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        after_restart: AfterRestart::Retry,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("http_fault.landed_late"), 1);
    assert_eq!(report.reach.get("refusal.trust_local"), 1);
}

/// Nightly simulator seed 0x0000126d6e6ef261 (large, swarm, hold 23, S3, HTTP fault 34), shrunk: a
/// put in doubt, an outside deletion of the staged file, and the old put landing late over the
/// id the next start staged again (the history docs/decisions/D435.md accepts), with `Latest`
/// restores polled between ticks. `ticks` ticks run before the last landing, and the restores are
/// polled up to `polls` times before each tick.
fn late_over_restaged(ticks: usize, polls: u8) -> (Vec<Op>, Opts) {
    use std::num::{NonZeroU32, NonZeroU64};

    let mut ops = vec![
        Op::Vacuum { page_size: None },
        Op::Shutdown,
        Op::Spill,
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 3,
        },
        Op::Meta(MetaOp::DeleteAll),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        Op::Shutdown,
        Op::LandLate(0),
        Op::Commit {
            pages: 10,
            grow: true,
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 4,
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 4,
        },
    ];
    ops.extend(std::iter::repeat_n(Op::Tick, ticks));
    ops.push(Op::LandLate(0));
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        after_restart: AfterRestart::Busy,
        truncate_pages: NonZeroU32::new(7),
        slice_bytes: NonZeroU64::new(256),
        ladder: Ladder::new(vec![4364, 17456], 52368, 90226, Some(6603), 3754),
        permanent: vec![lsr_sim::run::Condition::UploadsHang],
        restore_polls: polls,
        ..Opts::default()
    };
    (ops, opts)
}

/// The restore begins after the last landing, so it builds the same pages as the restore at its
/// start, but it passes through the key that holds the older content to a state no commit made.
/// A restore to the id it reached builds the same pages from the replica, and the same restore
/// with the newer content put back builds a committed state (docs/decisions/D463.md, and D585.md
/// for `AsOf`).
#[test]
fn a_latest_restore_past_a_key_holding_its_older_content_is_judged_with_the_newer() {
    let (ops, opts) = late_over_restaged(0, 2);
    let report = run_ops(Seed::new(0x0000_126d_6e6e_f261), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    assert_eq!(
        report.reach.get("restore.during.past_older"),
        1,
        "{:?}",
        report.reach
    );
}

/// The restore begins before the last landing and reads the key after it: its pages differ from
/// the restore at its start. They equal a restore to the same id made from the replica after the
/// landing, and with the newer content put back, that restore builds the start's pages.
#[test]
fn a_latest_restore_across_a_late_landing_over_a_restaged_id_is_judged_with_the_newer() {
    let (mut ops, opts) = late_over_restaged(2, 3);
    ops.extend([Op::Tick, Op::Tick, Op::Tick, Op::Tick]);
    let report = run_ops(Seed::new(3), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("outside_delete.in_doubt"), 1);
    assert_eq!(
        report.reach.get("restore.during.older_landed"),
        1,
        "{:?}",
        report.reach
    );
}
