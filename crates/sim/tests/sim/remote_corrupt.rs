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

/// Another writer's files at ids the engine burned as its own, and a shrink between them: the
/// replica holds the Go-shaped writer's `6-6` and `7-7` (the database vacuumed to 6 pages before
/// the second) where the engine had staged its bridge `6-7` and not sent it. The engine took
/// those ids as its own (`docs/decisions/D425.md`), put its cap `8-8` of 7 pages and page 1
/// above them, and its first snapshot refused the merge of both writers' files
/// (`docs/decisions/D439.md`). Now the listing that would confirm `7-7` finds no chain checksum in
/// it where the staged bridge records one, and the engine stops for another writer before it puts
/// anything above it (`docs/decisions/D497.md`, fresh seed 0x44d0aa1f00bb92b2).
fn d439_ops() -> Vec<Op> {
    vec![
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
    ]
}

fn d439_opts() -> Opts {
    Opts {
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
    }
}

/// The engine never stopped for the other writer: a scenario judging the merges of both writers'
/// files needs the chain built, and a stop would let its assertions of "nothing refused" pass for
/// nothing.
fn assert_built_on_the_other_writer(report: &lsr_sim::run::RunReport) {
    assert!(
        !report
            .seen
            .iter()
            .any(|seen| matches!(seen, Seen::Stop(lsr_core::StopCause::OtherWriter))),
        "the engine stopped for the other writer before the chain was built"
    );
}

/// The responses that continue past another writer: the engine builds on its files.
fn interleave() -> lsr_core::Responses {
    lsr_core::Responses {
        other_writer: lsr_core::OtherWriter::ContinueAndInterleaveHistories,
        ..lsr_core::Responses::GO_LIKE
    }
}

#[test]
fn a_chain_of_both_writers_files_stops_for_another_writer_before_any_merge() {
    let report = match run_ops(Seed::new(0x44d0_aa1f_00bb_92b2), &d439_ops(), &d439_opts()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_stopped_before_any_merge(&report);
}

/// The engine stopped for another writer, and no merge of both writers' files was refused.
fn assert_stopped_before_any_merge(report: &lsr_sim::run::RunReport) {
    assert!(
        report
            .seen
            .iter()
            .any(|seen| matches!(seen, Seen::Stop(lsr_core::StopCause::OtherWriter))),
        "the engine did not stop for the other writer"
    );
    assert_eq!(
        report.reach.get("second_writer.remote_corrupt_judged"),
        0,
        "{:?}",
        report.reach
    );
}

/// The same mixed chain, named at the engine's own file: the engine stages `1-2` (8 pages) and
/// `3-3`, the database shrinks to 7 pages, the Go-shaped other writer puts `4-4` and `5-5` of 7
/// pages at ids the engine took as its own (`docs/decisions/D425.md`), and the engine put `6-6`
/// of 8 pages, page 5 alone, over the state it staged; the first snapshot found page 8 in `1-2`
/// surviving the shrink in the other writer's `4-4` and named `1-2`, the engine's own (fresh seed
/// 0x46965a02acf1824c, shrunk; `docs/decisions/D459.md`). Under the default responses the engine
/// now stops for another writer at the listing that would confirm `5-5` (`docs/decisions/D497.md`);
/// a configuration that continues past another writer still builds the chain. The ops, with the
/// database shrunk before the other writer's files (`shrink`) or left at its size.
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
fn a_mixed_chain_named_at_the_engines_own_file_stops_for_another_writer_before_any_merge() {
    let report = match run_ops(
        Seed::new(0x4696_5a02_acf1_824c),
        &mixed_chain(true),
        &mixed_chain_opts(),
    ) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert_stopped_before_any_merge(&report);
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
            // The default responses stop at the listing that would confirm the other writer's
            // file inside the engine's bridge (`docs/decisions/D497.md`); this configuration builds
            // the chain the merges are judged on.
            responses: interleave(),
            ..mixed_chain_opts()
        },
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    assert_built_on_the_other_writer(&report);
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
            // As `a_mixed_chain_with_no_shrink_excuses_no_refusal`: the default responses stop
            // before the chain exists.
            responses: interleave(),
            ..mixed_chain_opts()
        },
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    assert_built_on_the_other_writer(&report);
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
/// (`docs/decisions/D459.md`). Since the default responses stop at the other writer's file inside
/// the engine's bridge, it runs under the responses that continue past another writer, where no
/// seed of these operations reaches the older-copy merge, so this stays a regression run
/// (`docs/decisions/D497.md`). The plant's ledger entry names `faults::app_autocheckpoints`,
/// where the stale page it keeps gives a restore no commit made.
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
    let report = run_ops(
        Seed::new(0x4696_5a02_acf1_824c),
        &ops,
        &Opts {
            // As `a_mixed_chain_with_no_shrink_excuses_no_refusal`: the default responses stop
            // before the chain exists.
            responses: interleave(),
            ..mixed_chain_opts()
        },
    )
    .unwrap_or_else(|failure| panic!("{failure}"));
    assert_built_on_the_other_writer(&report);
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
/// survives is a lower one (`docs/decisions/D500.md`). The other writer's files stand at the
/// ids of a bridge the engine staged and had not sent, where the default responses now stop
/// (`docs/decisions/D497.md`), so the run continues past another writer to build the chain
/// (`docs/decisions/D520.md`); there the merge is refused, and excused, twice.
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
        responses: interleave(),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4b77_4a0a_ac38_a2d6), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_built_on_the_other_writer(&report);
    assert!(
        report.remote_damaged.is_empty(),
        "the store damaged an object"
    );
    assert_eq!(
        (
            report.reach.get("second_writer.remote_corrupt_judged"),
            report.reach.get("second_writer.remote_corrupt_excused"),
        ),
        (2, 2),
        "{:?}",
        report.reach
    );
}

/// The other writer's level-1 compaction named by a merge into level 2 (fresh seed
/// 0x4365b319afbbd330, shrunk; `docs/decisions/D530.md`). The store has no conditional writes:
/// the Go-shaped other writer puts level-0 files at ids the engine holds (`3-3`, `6-6`) and
/// compacts each run of level-0 files into level 1 with its own copies, `0001/1-3` (commit 7)
/// and `0001/4-7` (commit 10, pages 1 to 7, 9 and 10). The engine's own `1-2` holds page 8 at
/// commit 8. Merging the two level-1 files, page 8 is held by neither while the output's commit
/// holds it, so the merge refuses `PageNotRewritten { pgno: 8 }` naming `0001/1-3`: a true
/// report of a chain the other writer built and no database was. The plant
/// `judge-excuses-a-refusal-naming-the-wrong-input` has the merge name its newest input, `0001/4-7`
/// (commit 10), which shrank nothing, and the run must fail.
fn level_one_refusal_ops() -> Vec<Op> {
    vec![
        Op::CommitInTick { pages: 4 },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::CommitInTick { pages: 1 },
        Op::CommitInTick { pages: 1 },
        Op::SecondWriter { ticks: 7 },
        Op::Commit {
            pages: 1,
            grow: true,
        },
        Op::Tick,
        Op::Tick,
        Op::Pause { read: 4, millis: 0 },
        Op::Vacuum { page_size: None },
        Op::OtherConnectionCommit { pages: 2 },
        Op::Tick,
        Op::CommitInTick { pages: 4 },
        Op::Shrink { pages: 3 },
        Op::SecondWriter { ticks: 5 },
        Op::SecondWriter { ticks: 3 },
    ]
}

fn level_one_refusal_opts() -> Opts {
    Opts {
        drawn: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(4),
        remote_parts: lsr_sim::remote::Parts::new(256, 1),
        permanent: vec![Condition::DiskFull],
        restore_polls: 1,
        record: true,
        ..Opts::default()
    }
}

#[test]
fn a_merge_refusing_the_other_writers_level_one_compaction_is_excused() {
    let report = run_ops(
        Seed::new(0x4365_b319_afbb_d330),
        &level_one_refusal_ops(),
        &level_one_refusal_opts(),
    )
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
        (2, 2),
        "{:?}",
        report.reach
    );
}

/// The engine's own level-1 files, merged into level 2: a refusal there names a file the
/// engine wrote, never the other writer's, and the excuse of `docs/decisions/D439.md` is for
/// level 0 alone (`docs/decisions/D459.md`); above level 0 only a file the other writer put is
/// excused (`docs/decisions/D530.md`). A clean engine merges them and degrades nothing; the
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

/// The store keeps the newest level-0 file 1 byte short, and before the engine sends it again a
/// flipped byte tears its local copy and the WAL that could rebuild it is deleted. Both copies
/// now fail to verify, so nothing the engine may do repairs the newest file: every boot reports
/// `RemoteCorrupt`, as when the local copy is gone. The run took the torn copy for one that could
/// repair it and failed a drain asked again with "ticks to drain" (fresh seed 0x4f46d9c82ff823b1,
/// at an HTTP fault rate of 87 in 100). The drain now ends at that report
/// (docs/decisions/D579.md).
#[test]
fn a_drain_ends_when_the_newest_file_is_short_and_its_local_copy_is_torn() {
    let ops = [
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::AppInTick {
            at: AppAt::Before(SourceOp::BumpSeq),
            op: AppOp::Commit {
                pages: 2,
                grow: false,
            },
        },
        Op::StagingDamage(MetaOp::TruncateNewest),
        Op::HttpFault(HttpFault::LandsLate(HttpShape::CreateMultipart)),
        Op::Shutdown,
        Op::HttpFault(HttpFault::Internal(HttpShape::Complete)),
        Op::Meta(MetaOp::DeleteAll),
        Op::OtherProcessReader { begin: true },
        Op::HttpFault(HttpFault::TruncateBody(HttpShape::Complete)),
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::Crash(CrashKind::Process),
        Op::StagingDamage(MetaOp::TruncateNewest),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 2,
            shape: FaultShape::SizeMismatch,
        },
        Op::StagingDamage(MetaOp::StripNewestOrigin),
        Op::SecondWriter { ticks: 7 },
        Op::Pause { read: 3, millis: 0 },
        Op::SecondWriter { ticks: 7 },
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Meta(MetaOp::FlipNewestByte),
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::DeleteWal,
        },
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Spill { pages: 0 },
        },
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        error_domain: true,
        staging_fs: true,
        remote_s3: true,
        after_restart: AfterRestart::Redo,
        clock_law: ClockLaw::EachRead,
        remote_parts: lsr_sim::remote::Parts::new(256, 1),
        permanent: vec![Condition::CredentialsRevoked],
        restore_polls: 3,
        record: true,
        ..Opts::default()
    };
    // The history the simulator shrank to; the seed draws the HTTP faults' turns. Shorter
    // explicit histories (a short upload, a flipped byte, the WAL deleted, then a drain) end in
    // the first drain, which sees the engine degraded; only a drain whose grace runs out before
    // the engine's next try is asked again, which is where the judge was wrong.
    let report = run_ops(Seed::new(0x4f46_d9c8_2ff8_23b1), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("drain.damaged_tip_torn_copy") > 0,
        "no drain waited behind the short file with its torn local copy"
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

/// A level-0 file the store kept damaged behind a sound header and tail, below six later ones:
/// the boot's read-back passes it (`docs/decisions/D272.md`) and every retry of the level-1
/// compaction reads all seven inputs again before maintenance reports `RemoteCorrupt` once
/// more. The read budget allowed each retry two reads, as if it read one header and one
/// file, and failed the run (fresh simulator seed 0x4fdc8f597c7fa0e6: 104 retries over about
/// 124 inputs each). A retry is charged the inputs of the compaction over the damaged file.
#[test]
fn each_retry_of_a_merge_over_a_damaged_input_is_charged_its_inputs() {
    let ladder = lsr_sim::ladder::Ladder::new(
        vec![2943, 14715, 73575],
        220_725,
        339_802,
        Some(25751),
        1638,
    )
    .expect("a ladder");
    let (report, retries) = merge_over_a_damaged_input(Some(ladder));
    assert!(retries >= 50, "maintenance retried {retries} times");
    // Judged against excused: every report is counted as charged or not, and most are charged.
    let charged = report.reach.get("budget.corrupt_retry.charged");
    let uncharged = report.reach.get("budget.corrupt_retry.uncharged");
    assert_eq!(charged + uncharged, retries);
    assert!(charged >= 50, "charged {charged} of {retries}");
    assert!(
        report.reach.get("budget.corrupt_retry_inputs") >= 7 * charged,
        "{:?}",
        report.reach
    );
}

/// A merge that fails on a damaged input is run again no sooner than its level's interval, as
/// Go's compaction monitor runs it again only at the next interval
/// (`.upstream/litestream/store.go`, `monitorCompactionLevel`). Under Go's intervals (30 s for
/// level 1) the engine retried 10 s and then 20 s after a failure, reading every input again.
#[test]
fn a_merge_over_a_damaged_input_waits_its_level_interval_before_running_again() {
    retries_wait(None, std::time::Duration::from_secs(30), 10);
}

/// The same wait for a level whose interval is longer than the five minutes every other retry
/// wait is capped at: Go waits the whole interval, and so does the engine (the owner's ruling in
/// `docs/decisions/D458.md`). The engine waited at most five minutes.
#[test]
fn a_merge_over_a_damaged_input_waits_a_level_interval_past_five_minutes() {
    let ladder =
        lsr_sim::ladder::Ladder::new(LONG_LEVELS.to_vec(), 86_400_000, 86_400_000, None, 1_000);
    retries_wait(ladder, std::time::Duration::from_secs(600), 2);
}

/// Level intervals of ten minutes, an hour and two hours.
const LONG_LEVELS: [u64; 3] = [600_000, 3_600_000, 7_200_000];

/// Runs the shrunk merge under `ladder` and asserts at least `least` reports of maintenance
/// degraded `RemoteCorrupt`. Each retry of one process's spell ran at least `interval` after the
/// last and no later than the first tick past the until the engine announced, and each announced
/// wait is no longer than `interval` past its tick, plus that tick's step.
fn retries_wait(
    ladder: Option<lsr_sim::ladder::Ladder>,
    interval: std::time::Duration,
    least: usize,
) {
    assert!(ladder.is_some() || interval == std::time::Duration::from_secs(30));
    let (report, _) = merge_over_a_damaged_input(ladder);
    // Each attempt: its spell's start, the instant of the tick it ran in, the instant of the last
    // maintenance pass before that one, its until, and the step from the last tick at an earlier
    // instant, which the engine's clock may have reached.
    let mut ticks: (Option<lsr_ltx::Timestamp>, Option<lsr_ltx::Timestamp>) = (None, None);
    let mut passes: Vec<lsr_ltx::Timestamp> = Vec::new();
    // Each tick that did other work: a job other than this merge may take the turn at its until.
    let mut busy: Vec<lsr_ltx::Timestamp> = Vec::new();
    let mut attempts = Vec::new();
    for seen in &report.seen {
        if let Seen::Event(event) = seen
            && !matches!(
                event,
                Event::Idle
                    | Event::Maintained {
                        event: lsr_core::MaintainedEvent::Waiting { .. },
                        ..
                    }
                    | Event::Degraded { .. }
            )
        {
            busy.extend(ticks.0);
        }
        match seen {
            Seen::Tick { at, .. } if ticks.0 != Some(*at) => ticks = (Some(*at), ticks.0),
            Seen::Tick { .. } => {}
            Seen::Event(Event::Maintained { .. }) => passes.extend(ticks.0),
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                since,
                until,
            }) => {
                if let (Some(at), earlier) = ticks {
                    let before = passes.iter().rev().find(|pass| **pass < at).copied();
                    let step = earlier.map_or(std::time::Duration::ZERO, |earlier| {
                        at.saturating_duration_since(earlier)
                    });
                    attempts.push((*since, at, before, *until, step));
                    passes.push(at);
                }
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle => {}
        }
    }
    assert!(attempts.len() >= least, "{} reports", attempts.len());
    // When each retry really ran, from the ticks it ran in, not from what the engine announced:
    // no sooner than the interval after the last, and in the first maintenance pass after the
    // announced until or the one at it, give or take the announcing tick's step, as below. Past
    // that only while other work held every tick since.
    for pair in attempts.windows(2) {
        let [
            (since_a, at_a, _, until_a, step_a),
            (since_b, at_b, before_b, _, _),
        ] = pair
        else {
            continue;
        };
        if since_a != since_b {
            continue;
        }
        let gap = at_b.saturating_duration_since(*at_a);
        assert!(
            gap >= interval,
            "retried {gap:?} after the last: {attempts:?}"
        );
        let due = until_a.saturating_add(*step_a);
        assert!(
            before_b.is_none_or(|before| before <= due),
            "retried at {at_b:?}, a pass past {until_a:?} went by first: {attempts:?}"
        );
        assert!(
            *at_b <= due || busy.iter().any(|tick| *tick >= *until_a && tick < at_b),
            "retried at {at_b:?}, past {until_a:?} and a {step_a:?} step with nothing else to do: {attempts:?}"
        );
    }
    // What the engine announced: the level's interval from the attempt's tick, give or take the
    // step from the tick before, which the engine's clock may have reached.
    for (_, at, _, until, step) in &attempts {
        let wait = until.saturating_duration_since(*at);
        assert!(
            wait <= interval.saturating_add(*step),
            "announced {wait:?} past its tick, over {interval:?} and a {step:?} step"
        );
    }
}

/// Nine operations shrunk from the seed: a corrupt publish of a level-0 file a kill leaves on the
/// replica, then a long hold while maintenance retries the merge over it. Returns the report and
/// how many times maintenance reported `RemoteCorrupt`.
fn merge_over_a_damaged_input(
    ladder: Option<lsr_sim::ladder::Ladder>,
) -> (lsr_sim::RunReport, u64) {
    let ops = [
        Op::SecondWriter { ticks: 4 },
        Op::CommitInTick { pages: 0 },
        Op::SecondWriter { ticks: 2 },
        Op::CommitInTick { pages: 0 },
        Op::SecondWriter { ticks: 4 },
        Op::SecondWriter { ticks: 2 },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::CorruptPublish,
        },
        Op::Hold {
            hold: Hold::ReadersHeld,
            ticks: 4,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::TruncateAtFrame(0)),
            ticks: 185,
        },
    ];
    let opts = Opts {
        overlap: true,
        latency_tail: true,
        after_restart: AfterRestart::Busy,
        truncate_pages: std::num::NonZeroU32::new(2),
        ladder,
        record: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x4fdc_8f59_7c7f_a0e6), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // What the charge rests on: the store's own record of the damaged object, and the engine
    // reporting it again and again.
    assert!(
        !report.remote_damaged.is_empty(),
        "the store damaged nothing"
    );
    let retries = report
        .seen
        .iter()
        .filter(|seen| {
            matches!(
                seen,
                Seen::Event(Event::Degraded {
                    task: Task::Maintenance,
                    cause: DegradedCause::RemoteCorrupt,
                    ..
                })
            )
        })
        .count();
    (report, u64::try_from(retries).expect("a count"))
}

/// A level-2 merge over a damaged level-1 file fails and holds level 2 for its interval. Levels
/// are planned lowest first, so when the hold ends a level-1 merge runs and succeeds before level
/// 2 runs again. Maintenance must not report that success as a recovery while level 2 is still
/// held over the damaged file: the next level-2 merge degrades again, and health flaps.
#[test]
fn maintenance_does_not_recover_while_a_level_waits_over_a_damaged_input() {
    let mut scenario = lsr_sim::scenario::corrupt_l1_publish_then_power_loss();
    // Past the power loss and its restore, half an hour in five-minute steps: level 2's
    // interval, so level 2 merges over the damaged file again at each.
    let restore = scenario
        .ops
        .iter()
        .position(|op| matches!(op, Op::Restore))
        .unwrap();
    scenario.ops.truncate(restore + 1);
    for _ in 0..6 {
        scenario.ops.push(Op::Commit {
            pages: 2,
            grow: false,
        });
        scenario.ops.extend(std::iter::repeat_n(Op::Tick, 4));
        scenario.ops.push(Op::ClockJump(300_000));
        scenario.ops.extend(std::iter::repeat_n(Op::Tick, 8));
    }
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = match run_ops(scenario.seed, &scenario.ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        !report.remote_damaged.is_empty(),
        "the store damaged nothing"
    );
    let mut recovered = false;
    let mut degraded = 0;
    for seen in &report.seen {
        match seen {
            Seen::Recovered(Task::Maintenance) => recovered = true,
            Seen::Event(Event::Booted { .. }) => recovered = false,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            }) => {
                degraded += 1;
                assert!(
                    !recovered,
                    "recovered, then degraded again: {:?}",
                    report.seen
                );
            }
            Seen::Recovered(_)
            | Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => {}
        }
    }
    assert!(degraded >= 3, "{degraded} reports");
}

/// With retention off and no writes, the snapshot that covers a damaged level-1 file is the last
/// job for a day. The next listing shows level 2 starting above it, which ends the hold over the
/// damage, and that pass reports the recovery as it waits: no other job's success comes first
/// (`docs/decisions/D458.md`).
#[test]
fn an_idle_database_recovers_on_the_listing_that_shows_the_damage_covered() {
    let scenario = lsr_sim::scenario::corrupt_l1_publish_then_power_loss();
    let opts = Opts {
        record: true,
        retention: lsr_core::RetentionMode::Off,
        ..Opts::default()
    };
    let report = match run_ops(scenario.seed, &scenario.ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        !report.remote_damaged.is_empty(),
        "the store damaged nothing"
    );
    let job = |seen: &Seen| match seen {
        Seen::Event(Event::Maintained { event, .. }) => !matches!(
            event,
            lsr_core::MaintainedEvent::Waiting { .. } | lsr_core::MaintainedEvent::Replan
        ),
        Seen::Event(_)
        | Seen::Stop(_)
        | Seen::Recovered(_)
        | Seen::Snapshot(_)
        | Seen::Oracle
        | Seen::Tick { .. } => false,
    };
    let snapshot = report
        .seen
        .iter()
        .rposition(|seen| {
            matches!(
                seen,
                Seen::Event(Event::Maintained {
                    event: lsr_core::MaintainedEvent::Snapshot(_),
                    ..
                })
            )
        })
        .unwrap();
    let after = report.seen.get(snapshot + 1..).unwrap_or_default();
    let recovered = after
        .iter()
        .position(|seen| matches!(seen, Seen::Recovered(Task::Maintenance)));
    let next_job = after.iter().position(job);
    assert!(
        recovered.is_some_and(|recovered| next_job.is_none_or(|job| recovered < job)),
        "recovered at {recovered:?}, the next job at {next_job:?}: {:?}",
        report.seen
    );
    // The recovery judge's floor: this recovery came after a level held over the damage.
    assert!(
        report.reach.get("recovery_over_damage.judged") >= 1,
        "{:?}",
        report.reach
    );
}
