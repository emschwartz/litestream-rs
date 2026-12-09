//! A short object the store kept stands on the replica, and the judges take the engine's report
//! of it as true, not as a bug: maintenance's in the permanent-fault tail, and the upload task's
//! in a drain when the local copy it would send again is gone.

use std::io::ErrorKind;

use lsr_core::{DegradedCause, Event, SourceError, SourceOp, StoreError, StoreOp, Task};
use lsr_sim::generate::{HttpFault, HttpShape, MetaOp, WalOp};
use lsr_sim::run::{Condition, Seen, run_ops};
use lsr_sim::{
    AfterRestart, AppAt, AppOp, ClockLaw, CrashKind, EnvFault, FaultShape, Hold, Op, Opts, Seed,
    Target,
};

/// A replace (the store has no conditional writes) of level-0 file 4 stores 659 bytes of its
/// 660. The engine must not delete it (the key may hold an acknowledged object), a kill and a
/// lying disk take the staged copy it would write again, and later files stand above the short
/// one. Maintenance reads it when it merges and degrades on `RemoteCorrupt`: true, since the
/// replica does not restore until a snapshot covers the key. The tail's table lists conditions
/// the run imposes, and believed no other cause could degrade a task.
#[test]
fn a_short_object_left_on_the_replica_is_reported_as_remote_corrupt_in_the_permanent_tail() {
    let ops = [
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 9,
        },
        Op::Pause { read: 8, millis: 0 },
        // Two ticks more than the run recorded before every first start took a takeover record
        // and staged a cap after its bridge (`docs/decisions/D431.md`).
        Op::SecondWriter { ticks: 4 },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::SecondWriter { ticks: 1 },
        Op::SecondWriter { ticks: 2 },
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Redo,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(2),
        remote_parts: lsr_sim::remote::Parts::new(256, 3),
        permanent: vec![Condition::DeletesDenied, Condition::ReadersHeld],
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x33e1b1), &ops, &opts).expect("the run passes");
    // What the excuse rests on: the store's own record of the short object, and the engine saying so.
    assert!(
        !report.remote_damaged.is_empty(),
        "the store left no short object"
    );
    assert!(
        report.seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )),
        "maintenance did not report the short object"
    );
}

/// The same report while a condition halts replication (the disk is full): the corrupted file
/// the store kept stands on the replica, and maintenance, which needs no staging, reads it.
/// The halted phase accepted only its own condition's cause.
#[test]
fn a_corrupted_object_is_reported_as_remote_corrupt_while_the_disk_is_full() {
    let ops = [
        // Two ticks more than the run recorded before every first start took a takeover record
        // and staged a cap after its bridge (`docs/decisions/D431.md`).
        Op::SecondWriter { ticks: 6 },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Open,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Read),
            ticks: 3,
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::EnvFault(EnvFault::Source(
            SourceOp::Len,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::SecondWriter { ticks: 1 },
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 1,
        },
        // The fourth upload, a single put: a bridge before it goes in parts whose checksums
        // catch the damage, and the store must keep a whole put's corrupted bytes.
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 3,
            shape: FaultShape::CorruptPublish,
        },
        Op::SecondWriter { ticks: 1 },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        staging_fs: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Busy,
        clock_law: ClockLaw::EachRead,
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3206, 9618, 48090],
                96180,
                184_026,
                Some(27562),
                3466,
            )
            .expect("a ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        restore_polls: 1,
        record: true,
        ..Opts::default()
    };
    let mut reported = 0;
    for seed in 1..=64 {
        let report = match run_ops(Seed::new(seed), &ops, &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        let said = report.seen.iter().any(|seen| {
            matches!(
                seen,
                Seen::Event(Event::Degraded {
                    task: Task::Maintenance,
                    cause: DegradedCause::RemoteCorrupt,
                    ..
                })
            )
        });
        if said {
            reported += 1;
            // What the excuse rests on: the store's own record of what it damaged.
            assert!(!report.remote_damaged.is_empty(), "seed {seed}: no damage");
        }
    }
    assert!(reported > 0, "maintenance reported the object in no run");
}

/// Another writer's files at ids the engine burned as its own, and a shrink between them and
/// the engine's next file: the replica holds the Go-shaped writer's `6-6` and `7-7` (the
/// database vacuumed to 6 pages before the second) where the engine had staged its bridge
/// `6-7`, and the engine, taking those ids as its own (`docs/decisions/D425.md`), puts its
/// cap `8-8` of 7 pages and page 1 above them. The first snapshot merges both writers' files,
/// finds page 7 surviving the shrink in `6-6`, and maintenance degrades `RemoteCorrupt`:
/// a true report of a chain no database ever was. The judge failed it as a bug before
/// (`docs/decisions/D439.md`); the next snapshot reads the database and the run passes.
#[test]
fn a_chain_of_both_writers_files_is_reported_as_remote_corrupt() {
    let ops = [
        Op::Vacuum { page_size: None },
        Op::SecondWriter { ticks: 4 },
        Op::Spill,
        Op::Rollback,
        Op::OtherConnectionCommit { pages: 2 },
        Op::SecondWriter { ticks: 2 },
        Op::Tick,
        Op::Spill,
        Op::Crash(CrashKind::Process),
        Op::SecondWriter { ticks: 3 },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Spill,
        Op::SecondWriter { ticks: 1 },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Vacuum { page_size: None },
        Op::SecondWriter { ticks: 1 },
        Op::Hold {
            hold: Hold::Wal(WalOp::TearHeader),
            ticks: 4,
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        remote_s3: true,
        latency_tail: true,
        after_restart: AfterRestart::Redo,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![2184], 8736, 16501, Some(7688), 3023)
                .expect("a ladder"),
        ),
        record: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x44d0_aa1f_00bb_92b2), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )),
        "maintenance did not report the mixed chain"
    );
    // What the excuse rests on: the engine named the other writer's `6-6` as the input it could
    // not merge, that file still stands, and the store damaged nothing.
    assert!(
        report.remote_damaged.is_empty(),
        "the store damaged an object"
    );
    assert!(
        report.reach.get("second_writer.remote_corrupt_excused") > 0,
        "the excuse was not counted"
    );
    // One refusal, judged once and excused once: a second refusal of the same chain, or one the
    // excuse did not take, shows here.
    assert_eq!(
        (
            report.reach.get("second_writer.remote_corrupt_judged"),
            report.reach.get("second_writer.remote_corrupt_excused"),
        ),
        (1, 1),
        "{:?}",
        report.reach
    );
}

/// The same mixed chain, named at the engine's own file: the engine stages `1-2` (8 pages) and
/// `3-3`, the database shrinks to 7 pages, the Go-shaped other writer puts `4-4` and `5-5` of 7
/// pages at ids the engine took as its own (`docs/decisions/D425.md`), and the engine puts `6-6`
/// of 8 pages, page 5 alone, over the state it staged. The first snapshot finds page 8 in `1-2`
/// surviving the shrink in the other writer's `4-4` and names `1-2`, the engine's own. Every
/// file of the engine's holds the commit it was staged from, so the other writer's files are the
/// only ones to blame: the judge failed this as a bug before (fresh seed 0x46965a02acf1824c,
/// shrunk; `docs/decisions/D459.md`).
/// The mixed chain of `a_mixed_chain_named_at_the_engines_own_file_is_reported_as_remote_corrupt`,
/// with the database shrunk before the other writer's files (`shrink`) or left at its size.
fn mixed_chain(shrink: bool) -> Vec<Op> {
    let mut ops = vec![
        Op::Shutdown,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Error(StoreError::ScratchExhausted {
                key: lsr_core::FileKey::snapshot(lsr_ltx::Txid::MIN),
            }),
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::Tick,
        Op::HttpFault(HttpFault::BodyMismatch(HttpShape::List)),
        Op::CommitInTick { pages: 2 },
        Op::CommitInTick { pages: 3 },
        Op::CommitInTick { pages: 0 },
        Op::Tick,
        Op::CommitInTick { pages: 1 },
        Op::Shrink { pages: 1 },
        Op::Meta(MetaOp::FlipNewestByte),
        Op::SecondWriter { ticks: 1 },
        Op::SecondWriter { ticks: 1 },
        Op::CommitInTick { pages: 0 },
        Op::CommitInTick { pages: 0 },
        Op::CommitInTick { pages: 0 },
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 1,
        },
        Op::WalDamage {
            op: WalOp::RegrowWithoutCommitMarks(0),
            ticks: 1,
        },
    ];
    if !shrink {
        ops.retain(|op| !matches!(op, Op::Shrink { .. }));
        // Time for the merges into level 1 and the snapshot, while the run judges each tick.
        ops.push(Op::ClockJump(31_000));
        ops.extend(std::iter::repeat_n(Op::Tick, 8));
    }
    ops
}

fn mixed_chain_opts() -> Opts {
    Opts {
        drawn: true,
        block_crash_law: true,
        error_domain: true,
        staging_fs: true,
        remote_s3: true,
        no_create_only: true,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(6),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![3072, 12288, 36864],
                73728,
                113_073,
                Some(22426),
                2951,
            )
            .expect("a ladder"),
        ),
        permanent: vec![Condition::DeletesDenied, Condition::ReadersHeld],
        restore_polls: 3,
        record: true,
        ..Opts::default()
    }
}

#[test]
fn a_mixed_chain_named_at_the_engines_own_file_is_reported_as_remote_corrupt() {
    let report = match run_ops(
        Seed::new(0x4696_5a02_acf1_824c),
        &mixed_chain(true),
        &mixed_chain_opts(),
    ) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )),
        "maintenance did not report the mixed chain"
    );
    // What the excuse rests on: the other writer's files stand above the named key, and the
    // store damaged nothing.
    assert!(
        report.remote_damaged.is_empty(),
        "the store damaged an object"
    );
    assert!(
        report.reach.get("second_writer.remote_corrupt_excused") > 0,
        "the excuse was not counted"
    );
    // One refusal, judged once and excused once: a second refusal of the same chain, or one the
    // excuse did not take, shows here.
    assert_eq!(
        (
            report.reach.get("second_writer.remote_corrupt_judged"),
            report.reach.get("second_writer.remote_corrupt_excused"),
        ),
        (1, 1),
        "{:?}",
        report.reach
    );
}

/// The mixed chain with the database never shrunk: the other writer's `4-4` and `5-5` stand
/// above the engine's files at the same size, so no merge of them can find a page surviving a
/// shrink. A clean engine merges them. The plant `judge-excuses-a-refusal-the-other-writer-did-not-cause`
/// makes the merge's shrink check refuse a page at the commit size, naming the engine's `1-2`
/// while the other writer's files are among the inputs; none of them shrank, so the refusal is
/// the engine's and the run must fail (`docs/decisions/D459.md`).
#[test]
fn a_mixed_chain_with_no_shrink_excuses_no_refusal() {
    let report = run_ops(
        Seed::new(0x4696_5a02_acf1_824c),
        &mixed_chain(false),
        &Opts {
            permanent: Vec::new(),
            ..mixed_chain_opts()
        },
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    // The other writer's files stood and the snapshot merged them; nothing was refused.
    assert_eq!(
        report.reach.get("second_writer.put"),
        2,
        "{:?}",
        report.reach
    );
    assert!(report.reach.get("put.level.9") > 0, "{:?}", report.reach);
    assert_eq!(
        report.reach.get("second_writer.remote_corrupt_judged"),
        0,
        "{:?}",
        report.reach
    );
}

/// The shrunk mixed chain cut after the other writer's files: the engine staged `1-2` at 8
/// pages, the database shrank to 7, and the other writer's `4-4` and `5-5` hold 7 pages; no
/// later file grows the database back. A merge skips page 8 of `1-2` as above the output's
/// commit, so a clean engine refuses nothing. The plant
/// `judge-excuses-a-surviving-page-the-database-never-regrew-to` checks the shrink before that
/// bound and refuses `1-2`; the other writer did shrink below its top page, but nothing grew back
/// past it, so the refusal is the engine's and the run must fail (`docs/decisions/D459.md`).
#[test]
fn a_shrunk_mixed_chain_that_never_regrows_excuses_no_refusal() {
    let mut ops = mixed_chain(true);
    let last_other = ops
        .iter()
        .rposition(|op| matches!(op, Op::SecondWriter { .. }))
        .expect("the other writer's ops");
    ops.truncate(last_other + 1);
    ops.push(Op::ClockJump(31_000));
    ops.extend(std::iter::repeat_n(Op::Tick, 8));
    let report = run_ops(
        Seed::new(0x4696_5a02_acf1_824c),
        &ops,
        &Opts {
            permanent: Vec::new(),
            ..mixed_chain_opts()
        },
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    // The other writer's files stood, the snapshot merged the chain, and nothing was refused.
    assert_eq!(
        report.reach.get("second_writer.put"),
        2,
        "{:?}",
        report.reach
    );
    assert!(report.reach.get("put.level.9") > 0, "{:?}", report.reach);
    assert_eq!(
        report.reach.get("second_writer.remote_corrupt_judged"),
        0,
        "{:?}",
        report.reach
    );
}

/// The shrunk mixed chain with the engine's `6-6` holding page 8 at commit 8: the engine
/// stages `1-2` at 8 pages and `6-6` over page 8 again before the database shrinks to 7, and
/// the other writer's `4-4` and `5-5` hold 7 pages between them. A merge takes the newest copy
/// of page 8, `6-6`'s, which no later shrink is below, so a clean engine refuses nothing. The plant
/// `judge-excuses-a-merge-that-took-an-older-copy` lets the oldest copy win, finds `1-2`'s page 8
/// below the other writer's shrink, and refuses `1-2`; every other condition of the excuse holds,
/// but a newer copy of the page stands above the shrink, so the run must fail
/// (`docs/decisions/D459.md`).
#[test]
fn a_mixed_chain_whose_page_is_rewritten_above_the_shrink_excuses_no_refusal() {
    let mut ops = mixed_chain(true);
    let shrink = ops
        .iter()
        .position(|op| matches!(op, Op::Shrink { .. }))
        .expect("the shrink");
    // The commit before the shrink writes 8 random pages: with this seed, page 8 among them.
    if let Some(op) = shrink.checked_sub(1).and_then(|at| ops.get_mut(at)) {
        *op = Op::CommitInTick { pages: 8 };
    }
    let report = run_ops(Seed::new(0x4696_5a02_acf1_824c), &ops, &mixed_chain_opts())
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(
        report.reach.get("second_writer.put"),
        2,
        "{:?}",
        report.reach
    );
    assert_eq!(
        report.reach.get("second_writer.remote_corrupt_judged"),
        0,
        "{:?}",
        report.reach
    );
}

/// Fresh seed 0x4b774a0aac38a2d6, shrunk. The engine puts `1-2` (8 pages) and `3-3`; the
/// Go-shaped other writer puts `4-4` (8 pages, all of them) and `5-5` (6 pages) at ids the
/// engine took as its own; the engine puts `6-6` (commit 8, page 8 alone). The merge finds page
/// 7's newest copy in `4-4`, below the other writer's shrink in `5-5`, and refuses the chain
/// naming `4-4`. Page 8, the named file's highest, was rewritten by `6-6` above the shrink, so
/// an excuse that looked at the highest page alone called this true report a bug; the page that
/// survives is a lower one (`docs/decisions/D500.md`).
#[test]
fn a_mixed_chain_whose_surviving_page_is_below_the_named_files_top_is_excused() {
    let ops = [
        Op::EnvFault(EnvFault::Source(
            SourceOp::Checkpoint,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::Shutdown,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Open,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::SecondWriter { ticks: 6 },
        Op::Shrink { pages: 2 },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Len,
            SourceError::Io(ErrorKind::Other),
        )),
        Op::SecondWriter { ticks: 4 },
    ];
    let opts = Opts {
        drawn: true,
        staging_fs: true,
        no_create_only: true,
        after_restart: AfterRestart::Busy,
        truncate_pages: std::num::NonZeroU32::new(6),
        remote_parts: lsr_sim::remote::Parts::new(64, 1),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(
                vec![2149, 8596, 25788],
                51576,
                100_379,
                Some(27179),
                3755,
            )
            .expect("a ladder"),
        ),
        permanent: vec![Condition::ReadersHeld],
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4b77_4a0a_ac38_a2d6), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.remote_damaged.is_empty(),
        "the store damaged an object"
    );
    assert_eq!(
        (
            report.reach.get("second_writer.remote_corrupt_judged"),
            report.reach.get("second_writer.remote_corrupt_excused"),
        ),
        (1, 1),
        "{:?}",
        report.reach
    );
}

/// The engine's own level-1 files, merged into level 2: a refusal there names a file the
/// engine wrote, never the other writer's, and the excuse of `docs/decisions/D439.md` is for
/// level 0 alone (`docs/decisions/D459.md`). A clean engine merges them and degrades nothing; the
/// plant `judge-excuses-a-refused-level-one-merge` writes level-1 file `5-5` one page short, the
/// merge into level 2 refuses it, and the run must fail. Only the degraded judge runs, so the
/// failure is that judge's and not a restore's.
#[test]
fn a_refused_merge_of_the_engines_level_one_files_is_judged_in_full() {
    let mut ops = vec![
        Op::Commit {
            pages: 1,
            grow: true,
        },
        Op::Settle,
        Op::ClockJump(31_000),
    ];
    ops.extend(vec![Op::Tick; 6]);
    ops.extend([
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Settle,
    ]);
    let opts = Opts {
        record: true,
        judges: lsr_sim::run::Judges {
            oracle: false,
            history: false,
        },
        ..Opts::default()
    };
    let report = run_ops(Seed::new(7), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    // The merges into level 2 ran: the plant's short file is among their inputs.
    assert!(report.reach.get("put.level.2") > 0, "{:?}", report.reach);
}

/// The store keeps 1 byte less than it was sent of the newest level-0 file, and then `lost` says
/// whether the meta directory, with the local copy in it, is deleted.
fn short_newest_file(lost: bool) -> Vec<Op> {
    // The first files are the bridge and its cap (`docs/decisions/D431.md`): the bridge goes
    // first and is the newest until the cap follows, and the takeover record and the cap take
    // two ticks more.
    let mut ops = vec![
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    if lost {
        ops.push(Op::Meta(MetaOp::DeleteAll));
    }
    ops.extend([
        Op::Spill,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::CommitInTick { pages: 0 },
        Op::CommitInTick { pages: 0 },
        Op::Tick,
        Op::Tick,
    ]);
    ops
}

/// Nothing can repair the newest file, so uploads stay degraded and no drain ends. The run takes
/// that as an end once the store's own record shows the damage and no local copy is left.
#[test]
fn a_drain_ends_when_the_newest_file_is_short_and_its_local_copy_is_gone() {
    let opts = Opts {
        drawn: true,
        record: true,
        ..Opts::default()
    };
    let mut behind = 0;
    for seed in 1..=64 {
        let report = match run_ops(Seed::new(seed), &short_newest_file(true), &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        if report.reach.get("drain.damaged_tip") > 0 {
            behind += 1;
            // What the excuse rests on: the store's own record of what it damaged.
            assert!(!report.remote_damaged.is_empty(), "seed {seed}: no damage");
        }
    }
    assert!(behind > 0, "no drain waited behind the short file");
}

/// The engine's own snapshot at the replica's next id is on its way when another writer puts
/// a file at that id and merges it into a level-1 file. The engine's upload then goes over the
/// other writer's file (the store has no conditional writes) and the store keeps it short. A
/// drain runs out of time, and every boot after it finds the newest level-0 file torn under a
/// level-1 file that holds it, so it reports `RemoteCorrupt` and never writes its staged copy
/// there (docs/decisions/D063.md). The drain asked again ends at that report, and the staged
/// files stay (docs/decisions/D477.md).
#[test]
fn a_drain_ends_when_a_higher_file_holds_the_short_newest_file() {
    let ops = [
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 85,
        },
        Op::Hold {
            hold: Hold::SlowStaging(470),
            ticks: 3,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Rate {
                per_mille: 54,
                err: StoreError::Denied {
                    op: StoreOp::Upload,
                    why: lsr_core::Denied::Credentials,
                },
            },
        },
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 42,
        },
        Op::Shutdown,
        Op::Shutdown,
        Op::Hold {
            hold: Hold::SlowStaging(900),
            ticks: 8,
        },
        Op::Shutdown,
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 19,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowSameSalts(3_337_186_835_801_210_476)),
            ticks: 34,
        },
        Op::Hold {
            hold: Hold::SecondWriter,
            ticks: 9,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        no_create_only: true,
        after_restart: AfterRestart::Retry,
        slice_bytes: std::num::NonZeroU64::new(256),
        record: true,
        ..Opts::default()
    };
    // The history the simulator shrank to; the seed draws the other writer's turns.
    let report = run_ops(Seed::new(0x4be5_a72a_e123_4076), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("drain.damaged_tip_held_above") > 0,
        "no drain waited behind the short file a level-1 file holds"
    );
    assert!(!report.remote_damaged.is_empty(), "no damage on record");
}

/// The same short file with its local copy still there is sent again, and the drain ends with
/// everything on the replica: an upload that stays degraded then is stuck.
#[test]
fn a_short_newest_file_with_its_local_copy_is_sent_again_in_a_drain() {
    let opts = Opts {
        drawn: true,
        record: true,
        ..Opts::default()
    };
    let mut short = 0;
    for seed in 1..=64 {
        let report = match run_ops(Seed::new(seed), &short_newest_file(false), &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        short += u32::from(!report.remote_damaged.is_empty());
        assert_eq!(report.reach.get("drain.damaged_tip"), 0, "seed {seed}");
        assert_eq!(
            report.reach.get("drain.damaged_tip_held_above"),
            0,
            "seed {seed}"
        );
    }
    assert!(short > 0, "the store left no short object in any run");
}
