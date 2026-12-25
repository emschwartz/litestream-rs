//! The needless-snapshot check (`crates/sim/src/needless_snapshot.rs`) judges
//! every run; these runs give it something to judge on purpose.

use lsr_core::SourceOp;
use lsr_sim::generate::{AppAt, AppOp, EnvFault, WalOp};
use lsr_sim::run::run_ops;
use lsr_sim::{CrashKind, Op, Opts, Seed};

fn commit() -> Op {
    Op::Commit {
        pages: 2,
        grow: false,
    }
}

/// Restarts and clean stops with nothing damaged in between: every boot
/// after the first must continue from the newest staged file. A boot that
/// snapshots anyway costs a whole-database upload per restart and fails the
/// oracle, though every restore still matches.
#[test]
fn restarts_with_nothing_damaged_never_snapshot() {
    let mut ops = vec![commit(), Op::Tick, Op::Tick, Op::Tick];
    for _ in 0..3 {
        ops.extend([
            commit(),
            Op::Tick,
            Op::Tick,
            Op::Restart,
            Op::Tick,
            Op::Tick,
        ]);
        ops.extend([commit(), Op::Tick, Op::Shutdown, Op::Tick, Op::Tick]);
        ops.extend([commit(), Op::Tick, Op::Crash(CrashKind::Process), Op::Tick]);
    }
    ops.push(Op::Restore);
    if let Err(failure) = run_ops(Seed::new(1), &ops, &Opts::default()) {
        panic!("{failure}");
    }
}

/// On a disk that lies about the engine's fsync of the WAL, a power loss
/// takes commits the replica holds. The boot stages a snapshot of the
/// database as it now is, and the process dies before uploading it. The
/// next boot uploads that snapshot: deleting it as an earlier state of the
/// WAL gives up its restore point and snapshots a second time, with nothing
/// in the window to justify either.
#[test]
fn a_staged_snapshot_of_a_rewound_database_survives_a_restart() {
    let mut ops = vec![Op::LyingWalSync, commit(), commit()];
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.extend([commit(), commit()]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.extend([Op::PowerLoss, Op::Tick, Op::Tick, Op::Restart]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.push(Op::Restore);
    if let Err(failure) = run_ops(Seed::new(1), &ops, &Opts::default()) {
        panic!("{failure}");
    }
}

/// A power loss takes the only commit, the boot snapshots the database with
/// an empty WAL, and the next commit writes a new WAL header whose salts
/// SQLite draws at random. The running engine, pinned on read mark 0 at the
/// first frame, follows it: nothing committed can have gone with a
/// generation that held no frame.
#[test]
fn a_new_wal_header_over_an_empty_pinned_generation_is_followed() {
    let commit = || Op::Commit {
        pages: 4,
        grow: false,
    };
    let mut ops = vec![commit(), Op::Crash(CrashKind::Power)];
    ops.extend(std::iter::repeat_n(Op::Tick, 3));
    ops.push(commit());
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.push(Op::Restore);
    // The power loss has to keep the WAL header and lose its frames. The block crash law does
    // that in about half the seeds, so several run.
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        ..Opts::default()
    };
    for n in 1..=16 {
        if let Err(failure) = run_ops(Seed::new(n), &ops, &opts) {
            panic!("seed {n}: {failure}");
        }
    }
}

/// Staging can hold nothing while the replica holds the newest file: the swarm reached it
/// through a boot under lying replica reads that took the staged file for a divergence and
/// dropped it (seed 0x7d, under crash points inside the SQLite seam that were later dropped:
/// docs/decisions.md D120); here staging is wiped, which reaches it without depending on how
/// many of the engine's reads the lying hold covers. A bucket then rolled back past its only
/// transaction leaves nothing on either side, and a first sync is the only way on.
#[test]
fn a_rollback_that_empties_the_replica_justifies_a_first_sync() {
    let ops = vec![
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Restart,
        Op::EnvFault(lsr_sim::EnvFault::WipeStaging),
        Op::Restart,
        Op::Remote(lsr_sim::generate::RemoteOp::RollBack),
        Op::Tick,
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        ..Opts::default()
    };
    match run_ops(Seed::new(0x7d), &ops, &opts) {
        Ok(report) => {
            assert!(
                report.reach.get("needless_snapshot.forced.FirstSync") >= 2,
                "{:#?}",
                report.trace
            );
        }
        Err(failure) => panic!("{failure}\n{:#?}", failure.trace),
    }
}

/// A power loss stops the engine before it stages the last commit, and another process
/// checkpoints every frame into the database. The boot continues from the newest staged file,
/// short of the WAL's committed end, so no read transaction pins its position. The next commit
/// restarts the WAL before the engine stages the rest; that commit's frames are only in the
/// database file now, and the engine snapshots for `GenerationChanged`. The judge takes that
/// snapshot as needed, not as one a running engine's read lock rules out. (Shrunk from a mixed
/// campaign run, where the second writer stopped the first engine; a restart makes the boot a fresh
/// process's the same way.)
#[test]
fn a_restart_after_a_boot_behind_the_committed_end_justifies_a_snapshot() {
    let ops = [
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Shrink { pages: 1 },
        Op::Crash(CrashKind::Power),
        Op::OtherProcessCheckpoint(lsr_sim::OtherProcessMode::Restart),
        Op::Restart,
        Op::Tick,
        Op::Commit {
            pages: 3,
            grow: false,
        },
    ];
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("step {}: {}", failure.step, failure.violation),
    };
    assert!(
        report.reach.get("snapshot.GenerationChanged") > 0,
        "the engine snapshots"
    );
}

/// An application's TRUNCATE checkpoint lands inside a running sync step, between the engine's
/// read of the WAL length and its read of the frames: the frames are gone from a file now
/// shorter than the one first statted. That is what a power loss leaves, but the checkpoint
/// copied every frame into the database, so the step runs again over the file as it is and
/// takes no snapshot for a rewound WAL (seed 0x6b06509b, reduced).
#[test]
fn a_truncate_checkpoint_inside_a_sync_step_is_not_a_rewound_wal() {
    use lsr_core::{SourceError, SourceOp};
    use lsr_sim::OtherProcessMode;
    use lsr_sim::generate::{AppAt, AppOp, EnvFault};
    let ops = [
        Op::EnvFault(EnvFault::Source(SourceOp::BumpSeq, SourceError::Busy)),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Spill,
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
        Op::RequestSnapshot,
        Op::AppInTick {
            at: AppAt::Call(5),
            op: AppOp::Checkpoint(OtherProcessMode::Truncate),
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        after_restart: lsr_sim::AfterRestart::Redo,
        staging_fs: true,
        truncate_pages: std::num::NonZeroU32::new(7),
        remote_s3: true,
        no_create_only: true,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x6b06_509b), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A staged file's rename is done and the sync of its directory fails. The process ends, the
/// next one finds the file whole and sends it, and then the power goes between two ticks and
/// takes the file from staging, whole or in part. The replica now holds a transaction staging
/// does not, and the boot snapshots above it. The power loss forces that snapshot wherever it
/// falls: one between two ticks went unnoted, and the run failed for a needless snapshot.
#[test]
fn a_power_loss_between_ticks_that_takes_a_sent_staged_file_forces_the_snapshot() {
    let reset = lsr_core::StoreError::Transient {
        op: lsr_core::StoreOp::Upload,
        kind: std::io::ErrorKind::ConnectionReset,
    };
    let mut ops = vec![commit()];
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.extend([
        Op::StoreFault {
            target: lsr_sim::Target::Staging,
            op: lsr_core::StoreOp::Upload,
            ahead: 0,
            shape: lsr_sim::FaultShape::ErrorAfterPublish(reset),
        },
        commit(),
        Op::Tick,
        Op::Restart,
        Op::Tick,
        Op::Tick,
        Op::PowerLoss,
    ]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.push(Op::Restore);
    // The law draws what the power loss does to the file, on a coin the run's seed feeds: both
    // ways are run, and the count below says so.
    let (mut torn, mut dropped, mut snapshots) = (0, 0, 0);
    for coin in 1..=8 {
        let report = match run_ops(Seed::new(coin), &ops, &Opts::default()) {
            Ok(report) => report,
            Err(failure) => panic!("{failure}"),
        };
        torn += report.reach.get("staged.Torn");
        dropped += report.reach.get("staged.Dropped");
        snapshots += report
            .reach
            .get("needless_snapshot.forced.NewestStagedFileUnreadable");
    }
    assert_eq!(torn + dropped, 8, "torn {torn}, dropped {dropped}");
    assert!(torn > 0 && dropped > 0, "torn {torn}, dropped {dropped}");
    // A torn file is dropped by the boot, which snapshots above the replica's copy of it.
    assert_eq!(snapshots, torn);
}

/// A power loss leaves the wal-index reset ahead of the WAL header, so the boot's snapshot step
/// runs under a reset and proves no continuity. The application commits inside that step, after
/// its committed read: the commit writes the new header, so by the end of the tick the index and
/// the header agree again, and the running engine meets a generation it cannot follow. Its
/// snapshot is forced by the reset the step saw, though nothing after the tick shows it
/// (`docs/decisions/D280.md`).
#[test]
fn a_commit_inside_a_step_under_a_reset_index_justifies_the_next_snapshot() {
    let mut ops = vec![commit(), Op::Crash(CrashKind::Power), Op::Tick];
    ops.push(Op::AppInTick {
        at: AppAt::Before(SourceOp::PageCount),
        op: AppOp::Commit {
            pages: 3,
            grow: true,
        },
    });
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.push(Op::Restore);
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_eq!(
        report.reach.get("event.Resnapshot"),
        1,
        "{:?}",
        report.reach
    );
    assert_eq!(
        report
            .reach
            .get("needless_snapshot.forced.GenerationChanged"),
        1,
        "{:?}",
        report.reach
    );
}

/// The engine is down while the application commits more than one sync step takes (the
/// simulator's cap is 16 KiB of WAL) and another process checkpoints every frame into the
/// database. The boot continues from the newest staged file, behind the committed end, under
/// a read transaction on mark 0, which blocks no restart. Its first step stops at the cap, and
/// the next commit restarts the WAL: the frames past that step are now only in the database
/// file, and the engine snapshots for `GenerationChanged`. The step that stopped short proved
/// nothing, so the judge takes the snapshot as forced (a 5,000-step large-profile seed, shrunk).
#[test]
fn a_restart_after_a_sync_step_stopped_short_of_a_boot_backlog_justifies_a_snapshot() {
    let big = || Op::Commit {
        pages: 32,
        grow: true,
    };
    let mut ops = vec![commit()];
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.extend(std::iter::repeat_n(big(), 8));
    ops.extend([
        // The next process's read transaction lands on a slot at the committed end, which lets
        // another process checkpoint every frame; the process after it then reads on mark 0.
        Op::Crash(CrashKind::Process),
        Op::OtherProcessCheckpoint(lsr_sim::OtherProcessMode::Passive),
        Op::Crash(CrashKind::Process),
        // The boot, then one step that stops at the cap, and a commit that restarts the WAL.
        Op::Tick,
        Op::Tick,
        commit(),
    ]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops.push(Op::Restore);
    let opts = Opts {
        trace: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!(
            "step {}: {}\n{:#?}",
            failure.step, failure.violation, failure.trace
        ),
    };
    assert!(
        report
            .reach
            .get("needless_snapshot.forced.GenerationChanged")
            > 0,
        "{:#?}",
        report.trace
    );
}

/// A running engine's snapshot is staged in a tick, and in the same tick the WAL is emptied again
/// (the engine's own TRUNCATE checkpoint over a WAL an earlier step had already lost) while an
/// injected failure stops the step. The next tick finds no WAL and snapshots for `WalMissing`.
/// The first emptying's forcing was already in the
/// window, so the judge took the second as nothing new and forgot both with the staging. A
/// change to the WAL a tick sees outlives that tick's staging, new to the window or not.
#[test]
fn a_wal_emptied_again_in_the_tick_that_staged_a_snapshot_justifies_the_next_one() {
    let ops = [
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::ReaderBegin,
        },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 1,
        },
        Op::EnvFault(EnvFault::DeleteWal),
        Op::EnvFault(EnvFault::Source(
            SourceOp::BumpSeq,
            lsr_core::SourceError::Io(std::io::ErrorKind::Other),
        )),
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 3,
        },
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        truncate_pages: std::num::NonZeroU32::new(2),
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(1), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A put lands late, after its file is gone from staging. The engine sends its newest staged
/// file, and the request is held on its way to the bucket; the file is then deleted from
/// staging, and the held put lands. The replica now holds a transaction staging does not, and
/// the next boot snapshots above it (`BehindRemote`). The deletion forces that snapshot: an
/// upload that took the replica past staging is no proof that the replica holds what staging
/// does and nothing more, so it does not clear the edit from the forcing window (shrunk from a
/// fresh nightly-mix seed, where the window forgot the edit and called the snapshot needless).
/// A shutdown, a WAL regrown without commit marks and the newest staged file deleted are what
/// the search kept (seed 4033, found by a seed search after D600). The draw is the seed's;
/// the assertion on the forced snapshot fails loudly if a change to the draws stops the run
/// reaching the case. The forcing window's own unit test
/// (`an_upload_past_the_newest_staged_file_keeps_the_staging_edit`) pins the rule without draws.
#[test]
fn a_late_put_of_a_file_gone_from_staging_forces_the_boot_snapshot() {
    use lsr_sim::Hold;
    use lsr_sim::generate::WalOp;
    use lsr_sim::generate::{HttpFault, HttpShape, MetaOp};
    let ops = [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Abort)),
        Op::Shutdown,
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowWithoutCommitMarks(13_836_751_638_987_981_526)),
            ticks: 3,
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::SecondWriter { ticks: 3 },
        Op::LandLate(0),
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        overlap: true,
        slice_bytes: std::num::NonZeroU64::new(1024),
        kill_after_fault: true,
        remote_s3: true,
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![4084, 16336], 49008, 92_697, Some(20_630), 1071)
                .expect("a ladder"),
        ),
        restore_polls: 0,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(4033), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("step {}: {}", failure.step, failure.violation),
    };
    assert!(
        report.reach.get("needless_snapshot.forced.BehindRemote") > 0,
        "the boot snapshots above the replica"
    );
}

/// The engine's PASSIVE ends with its read transaction retaken on mark 0 over a WAL whose every
/// frame is in the database. Before its sequence bump, the application starts a transaction that
/// restarts the WAL (`salt1 + 1`) and spills a page into the new generation, then rolls it back:
/// that generation holds no frame. Another connection, one that never restarted the WAL, commits
/// next and writes a fresh header with random salts. Nothing committed was lost, but the pinned
/// position at the end of the old generation sees two changes it cannot tell from a WAL replaced
/// outside SQLite, and the engine snapshots for `GenerationChanged`. The judge takes the second
/// change as forcing it (simulator seed 0x467047be241e8091, shrunk; docs/decisions/D578.md).
#[test]
fn a_fresh_wal_header_over_the_empty_generation_a_restart_left_justifies_a_snapshot() {
    let ops = [
        Op::Shutdown,
        Op::Tick,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::OtherConnectionCommit { pages: 4 },
        Op::Shrink { pages: 1 },
        // The tick checkpoints; the application spills between the PASSIVE and the bump.
        Op::AppInTick {
            at: AppAt::Before(SourceOp::BumpSeq),
            op: AppOp::Spill { pages: 1 },
        },
        Op::Rollback,
        Op::OtherConnectionCommit { pages: 1 },
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        // A low TRUNCATE threshold makes the tick with the spill run a checkpoint.
        truncate_pages: std::num::NonZeroU32::new(7),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!(
            "step {}: {}\n{:#?}",
            failure.step, failure.violation, failure.trace
        ),
    };
    assert!(
        report
            .reach
            .get("needless_snapshot.forced.GenerationChanged")
            > 0,
        "{:#?}",
        report.trace
    );
}

/// The same two changes of the WAL's header as above, a restart whose writer rolls back and then
/// a fresh header from a connection that never restarted the WAL, with a tick between them that
/// only sends a slice of a staged file: a file part-way sent goes ahead of the WAL step
/// (docs/decisions/D217.md), so that tick never reads the WAL. The engine meets both changes at
/// once in its next WAL step, as if no tick had run between them, and snapshots for
/// `GenerationChanged`. A tick follows the changes before it only if it read the WAL.
#[test]
fn two_wal_header_changes_around_a_tick_that_only_uploads_justify_a_snapshot() {
    use lsr_sim::OtherProcessMode;
    let ops = [
        // Every frame is in the database, so the read transaction the next process begins sits
        // on mark 0, which lets a writer restart the WAL once.
        Op::OtherProcessCheckpoint(OtherProcessMode::Passive),
        Op::Shutdown,
        Op::RequestSnapshot,
        // The boot, the requested snapshot staged, and its first slice sent.
        Op::Tick,
        Op::Tick,
        Op::Tick,
        // The first change: the write restarts the WAL.
        Op::Spill,
        // Another slice of the file goes up, and the WAL is not read.
        Op::Tick,
        Op::Rollback,
        // The second change: a fresh header with random salts over the empty generation.
        Op::OtherConnectionCommit { pages: 1 },
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        // Smaller than the staged snapshot, so sending it takes more than one tick.
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!(
            "step {}: {}\n{:#?}",
            failure.step, failure.violation, failure.trace
        ),
    };
    let trace = &report.trace;
    assert!(only_sent(trace, "7: Tick"), "{trace:#?}");
    assert!(
        report
            .reach
            .get("needless_snapshot.forced.GenerationChanged")
            > 0,
        "{trace:#?}"
    );
    assert_eq!(
        report.reach.get("snapshot.GenerationChanged"),
        1,
        "{trace:#?}"
    );
}

/// Whether the tick that is operation `step` of a traced run only sent a slice of a staged file.
fn only_sent(trace: &[String], step: &str) -> bool {
    trace
        .iter()
        .skip_while(|line| line.as_str() != step)
        .nth(1)
        .is_some_and(|line| line.contains("event: Sending {"))
}

/// One change of the WAL's header between two ticks that only send a slice of a staged file. The
/// change before it, a restart whose writer rolled back, came before the tick that staged the
/// file, which read the WAL and followed it to a generation with no frame. The engine must follow
/// the fresh header the next commit writes, whatever its salts: one change forces no snapshot,
/// however many ticks pass before the WAL is read. An engine that snapshots here
/// (docs/planted-bugs/entries/mark-zero-empty-generation-sending.toml) must fail the run, which
/// it does only if the check forgot the change the engine had followed.
#[test]
fn one_wal_header_change_between_ticks_that_only_upload_is_followed() {
    use lsr_sim::OtherProcessMode;
    let ops = [
        // Every frame is in the database, so the read transaction the next process begins sits
        // on mark 0, which lets a writer restart the WAL once.
        Op::OtherProcessCheckpoint(OtherProcessMode::Passive),
        Op::Shutdown,
        Op::Tick,
        // The write restarts the WAL and rolls back: the new generation holds no frame.
        Op::Spill,
        Op::Rollback,
        // The requested snapshot is staged from the new generation, and its first slice sent.
        Op::RequestSnapshot,
        Op::Tick,
        Op::Tick,
        // The one change: a fresh header with random salts over the empty generation.
        Op::OtherConnectionCommit { pages: 1 },
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        slice_bytes: std::num::NonZeroU64::new(256),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!(
            "step {}: {}\n{:#?}",
            failure.step, failure.violation, failure.trace
        ),
    };
    let trace = &report.trace;
    assert!(only_sent(trace, "7: Tick"), "{trace:#?}");
    assert!(only_sent(trace, "9: Tick"), "{trace:#?}");
    assert_eq!(
        report.reach.get("snapshot.GenerationChanged"),
        0,
        "{trace:#?}"
    );
}

/// The application restarts the WAL while a boot reads it: the engine reads the WAL header and
/// the wal-index of the old generation, and the commit that restarts the WAL overwrites the
/// frames it reads after. The staged range no longer reads back, which is what a power loss
/// leaves, but the checkpoint before had copied every frame into the database and nothing left
/// the disk. The boot runs again over the WAL as it is and snapshots for the new generation,
/// not for a rewound WAL (simulator seed 0x49714f4b443060e7, shrunk).
#[test]
fn a_wal_restart_during_the_boot_is_not_a_rewound_wal() {
    use lsr_sim::OtherProcessMode;
    let one = Op::Commit {
        pages: 1,
        grow: false,
    };
    let ops = [
        Op::OtherConnectionCommit { pages: 1 },
        Op::Shutdown,
        Op::OtherConnectionCommit { pages: 1 },
        Op::Shutdown,
        one,
        Op::Crash(CrashKind::Process),
        // A boot that stops short of the commit it never staged.
        Op::Tick,
        // Every frame copied into the database, so the next commit restarts the WAL.
        Op::OtherProcessCheckpoint(OtherProcessMode::Passive),
        Op::Crash(CrashKind::Process),
        // The boot has read the header and the wal-index, not yet the frames.
        Op::AppInTick {
            at: AppAt::Call(4),
            op: AppOp::Commit {
                pages: 1,
                grow: false,
            },
        },
        Op::Tick,
        Op::Restore,
    ];
    let opts = Opts {
        trace: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!(
            "step {}: {}\n{:#?}",
            failure.step, failure.violation, failure.trace
        ),
    };
    assert_eq!(
        report.reach.get("snapshot.LocalRewound"),
        0,
        "{:#?}",
        report.trace
    );
}
