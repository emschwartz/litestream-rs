//! A short object the store kept stands on the replica, and the judges take the engine's report
//! of it as true, not as a bug: maintenance's in the permanent-fault tail, and the boot's in a
//! drain that cannot finish without the object. A drain that needs no more than its header does
//! finish.

use std::io::ErrorKind;

use lsr_core::{DegradedCause, Did, Event, FinalSnapshot, StopCause, StoreError, StoreOp, Task};
use lsr_sim::generate::{MetaOp, WalOp};
use lsr_sim::run::{Condition, Seen, run_ops};
use lsr_sim::{AfterRestart, ClockLaw, EnvFault, FaultShape, Hold, Op, Opts, Seed, Target};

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
        Op::SecondWriter { ticks: 2 },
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
    let mut scenario = lsr_sim::scenario::corrupt_l1_publish_then_power_loss();
    let at = scenario
        .ops
        .iter()
        .position(|op| matches!(op, Op::PowerLoss))
        .unwrap();
    scenario.ops.truncate(at + 1);
    let opts = Opts {
        permanent: vec![Condition::DiskFull],
        record: true,
        ..Opts::default()
    };
    let report =
        run_ops(scenario.seed, &scenario.ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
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
    assert!(said, "maintenance did not report the corrupted object");
    // What the excuse rests on: the store's own record of what it damaged.
    assert!(!report.remote_damaged.is_empty(), "no damage on record");
}

/// The other writer's level-1 compaction named by a merge into level 2 (`docs/decisions/D530.md`).
/// The store has no conditional writes: the engine stages two pre-shrink commits (commit 10/11,
/// one page each) while remote uploads back off, the database shrinks by 3 pages, and the
/// Go-shaped other writer puts a shrunk level-0 file and compacts level 1 at the shrunk commit,
/// dropping the tail pages. When uploads recover, the engine uploads its pre-shrink commits,
/// compacts the next level-1 file at the larger commit without those pages, and merges both
/// level-1 files into level 2: `PageNotRewritten` names the other writer's shrunk level-1 file,
/// a true report of a chain the other writer built and no database was. The plant
/// `judge-excuses-a-refusal-naming-the-wrong-input` has the merge name its newest input, which
/// shrank nothing, and the run must fail.
fn level_one_refusal_ops() -> Vec<Op> {
    let list_err = StoreError::Transient {
        op: StoreOp::List,
        kind: ErrorKind::ConnectionReset,
    };
    let upload_err = StoreError::Transient {
        op: StoreOp::Upload,
        kind: ErrorKind::ConnectionReset,
    };
    let mut ops = vec![
        Op::Commit {
            pages: 10,
            grow: true,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        // Upload L0 [2, 2] and compact L1 [2, 2] + L2 [2, 2] so L1 waits 5s and L2 waits 120s.
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        // Upload L0 [3, 3] at commit 11.
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
    ];
    // Queue remote List failures across SecondWriter and upload recovery so the engine does not
    // stop on OtherWriter and resnapshot before uploading its pre-shrink staged commits.
    for _ in 0..20 {
        ops.push(Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(list_err.clone()),
        });
    }
    // Fail remote uploads 3 times so the upload task stays backed off while SecondWriter puts the
    // commit-7 L0 file and compacts L1 [4, 5] at commit 7 before the engine's pre-shrink commits
    // upload.
    for _ in 0..3 {
        ops.push(Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Error(upload_err.clone()),
        });
    }
    ops.extend([
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Rate {
                per_mille: 1000,
                err: StoreError::Transient {
                    op: StoreOp::Upload,
                    kind: ErrorKind::StorageFull,
                },
            },
        },
        Op::Shrink { pages: 3 },
        Op::SecondWriter { ticks: 12 },
        // Advance clock past upload backoff while List faults still hold so the engine uploads its
        // pre-shrink commits (commit 11, 1 page each).
        Op::ClockJump(5_000),
        Op::Tick,
        Op::Tick,
        Op::ClockJump(5_000),
        Op::Tick,
        Op::Tick,
        // Drain any remaining List faults, then compact L1 (commit 11, missing pages 9..=11) and
        // merge with the other writer's commit-8 L1 into L2.
        Op::ClockJump(10_000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::ClockJump(125_000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ]);
    ops
}

fn level_one_refusal_opts() -> Opts {
    Opts {
        no_create_only: true,
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![5_000, 120_000], 86_400_000, 86_400_000, None, 5_000)
                .expect("a ladder"),
        ),
        permanent: vec![Condition::DiskFull],
        record: true,
        ..Opts::default()
    }
}

#[test]
fn a_merge_refusing_the_other_writers_level_one_compaction_is_excused() {
    let mut found = None;
    for seed in 1..=64 {
        let report = run_ops(
            Seed::new(seed),
            &level_one_refusal_ops(),
            &level_one_refusal_opts(),
        )
        .unwrap_or_else(|failure| panic!("seed {seed}: {failure}"));
        if report.remote_damaged.is_empty()
            && report.reach.get("second_writer.remote_corrupt_judged") >= 1
            && report.reach.get("second_writer.remote_corrupt_excused")
                == report.reach.get("second_writer.remote_corrupt_judged")
        {
            found = Some((
                seed,
                report.reach.get("second_writer.remote_corrupt_judged"),
                report.reach.get("second_writer.remote_corrupt_excused"),
            ));
            break;
        }
    }
    assert!(
        found.is_some(),
        "no seed refused the other writer's level-1 compaction"
    );
}

/// The engine's own level-1 files, merged into level 2: a refusal there names a file the
/// engine wrote, never the other writer's, and the excuse of `docs/decisions/D439.md` is for
/// level 0 alone (`docs/decisions/D459.md`); above level 0 only a file the other writer put is
/// excused (`docs/decisions/D530.md`). A clean engine merges them and degrades nothing; the
/// plant `judge-excuses-a-refused-level-one-merge` writes level-1 file `3-3` one page short, the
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

/// What the run saw from the first drain its deadline cut on.
fn after_a_cut_drain(seen: &[Seen]) -> impl Iterator<Item = &Seen> {
    seen.iter()
        .skip_while(|seen| !matches!(seen, Seen::Stop(StopCause::Shutdown)))
}

fn puts<'a>(seen: impl Iterator<Item = &'a Seen>) -> usize {
    seen.filter(|seen| matches!(seen, Seen::Event(Event::Uploaded(Did::Put(_)))))
        .count()
}

/// The files that went up between the first drain its deadline cut and the check of the replica
/// that follows the last drain. That check comes before the end of the run commits anything of its
/// own, so these are files the drains owed. A drain that ended at a report of the damage is not
/// asked again and sends none.
fn puts_when_asked_again(seen: &[Seen]) -> usize {
    puts(after_a_cut_drain(seen).take_while(|seen| !matches!(seen, Seen::Oracle)))
}

/// The same history, then what an operator meets after the drain: a restore, a stop that ends with
/// a level-9 snapshot, and a restore again. The files the drain sent stand above the short one, so
/// the first restore of the latest state is refused, and it works from the snapshot on. The
/// simulator fails any restore that gives other pages than were committed, and any refusal but one
/// that names a file the store damaged, so what is left to count here is how many were refused.
fn restores_from_the_next_snapshot_on(seed: u64, mut ops: Vec<Op>, opts: &Opts) {
    ops.extend([
        Op::Shutdown,
        Op::Restore,
        Op::ShutdownWithSnapshot,
        Op::Restore,
    ]);
    let report = run_ops(Seed::new(seed), &ops, opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        puts_when_asked_again(&report.seen) > 0,
        "the start after the cut drain sent nothing"
    );
    assert!(
        matches!(report.final_snapshots[..], [FinalSnapshot::Written(_)]),
        "{:?}",
        report.final_snapshots
    );
    assert!(
        report.reach.get("check.damaged") > 0,
        "no restore stopped on the short file"
    );
    assert_eq!(
        report.reach.get("check.latest").saturating_add(1),
        report.reach.get("check.runs"),
        "only the restore before the snapshot is refused the latest state"
    );
}

/// Nothing can repair the newest file, and the running engine, which read it whole after its
/// upload failed, sends nothing after it: the drain runs out of its 10 seconds with the later
/// commits staged. The next start has their files to go on with and reads no more of the short
/// one than its header, so it sends them and the drain asked again finishes. The short file is the
/// first snapshot, which no merge reads, so nothing reports it after that
/// (docs/decisions/D766.md). The latest state restores again from the next level-9 snapshot on.
/// Before, no start went past the file, and the commits stayed on the local disk alone.
#[test]
fn a_drain_ends_when_the_newest_file_is_short_and_its_local_copy_is_gone() {
    let opts = Opts {
        drawn: true,
        record: true,
        ..Opts::default()
    };
    let mut sent = Vec::new();
    for seed in 1..=64 {
        let report = match run_ops(Seed::new(seed), &short_newest_file(true), &opts) {
            Ok(report) => report,
            Err(failure) => panic!("seed {seed}: {failure}"),
        };
        // No drain that was asked again still owed files behind the damage.
        assert_eq!(report.reach.get("drain.damaged_tip"), 0, "seed {seed}");
        let cut = report.cut_drains.iter().any(|cut| cut.staged > 0);
        if cut && !report.remote_damaged.is_empty() && puts_when_asked_again(&report.seen) > 0 {
            sent.push(seed);
        }
    }
    let seed = *(sent.first()).expect("no start sent the files above the short one");
    restores_from_the_next_snapshot_on(seed, short_newest_file(true), &opts);
}

/// The staging directory goes with the local copy, so the next start has nothing but the short
/// file to go on from. It reads that file whole and does not boot, now or later. The commit made
/// since is in the WAL alone, and the drain gives up at its deadline and says so.
///
/// The simulator does not ask a drain again that reported the damage before its deadline. The
/// clock runs to the next try of a start, so the stop's drain begins with one, and only a try that
/// fails for another reason leaves that drain without the report: here the listing fails once as
/// the stop begins, and by then the wait before the try after it is longer than the drain's 10
/// seconds. So that drain is asked again. The new process reads the short file and does not boot
/// either. The drain is asked again all the same, as nothing is staged: that process is idle at
/// its second tick, while it waits to try again. The excuse for a damaged newest file
/// (docs/decisions/D478.md) ends the wait one tick sooner; this scenario would pass without it.
#[test]
fn a_drain_gives_up_when_a_start_has_only_the_short_newest_file() {
    let ops = [
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        // The boot, the sync, and the upload the store keeps short.
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Commit {
            pages: 1,
            grow: false,
        },
        // Starts that fail, each with twice the wait before the next.
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Shutdown,
    ];
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(!report.remote_damaged.is_empty(), "no damage on record");
    let boots = (report.seen.iter())
        .filter(|seen| matches!(seen, Seen::Event(Event::Booted { .. })))
        .count();
    assert_eq!(boots, 1, "a start went on from the short file");
    assert!(
        report.seen.iter().any(|seen| matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Sync,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )),
        "no start reported the short file"
    );
    // The stop's drain, the same drain asked again, and the one that ends every run, which meets
    // the damage itself. Without the one asked again there are two.
    assert_eq!(report.cut_drains.len(), 3, "{:?}", report.cut_drains);
    for cut in &report.cut_drains {
        // The commit is in the WAL and nowhere else.
        assert!(cut.unstaged && cut.in_wal && cut.staged == 0, "{cut:?}");
        // The engine says how much it leaves there. The simulator holds that report to account by
        // itself only in a run whose staging was not changed from outside.
        assert!(
            cut.unstaged_bytes > 0 && cut.reported.unsynced_wal_bytes >= Some(cut.unstaged_bytes),
            "{cut:?}"
        );
    }
    assert_eq!(puts(after_a_cut_drain(&report.seen)), 0);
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
                    denial: lsr_core::Denial::said("denied"),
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
    // The history the simulator shrank to; the seed draws the other writer's turns, and moved
    // when each upload step began to list staging (`docs/decisions/D602.md`) and when the first
    // transaction moved to level 9 (`docs/decisions/D749.md`).
    let report = run_ops(Seed::new(82), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("drain.damaged_tip_held_above") > 0,
        "no drain waited behind the short file a level-1 file holds"
    );
    assert!(!report.remote_damaged.is_empty(), "no damage on record");
}

/// The store keeps the newest level-0 file, transaction 3, 1 byte short, and before the engine
/// sends it again a meta operation flips a byte of its staged copy and the WAL that could rebuild
/// it is deleted. Neither copy verifies, so nothing the engine may do repairs that file, and the
/// drain runs out of its 10 seconds with a later commit staged above it. The next start reads its
/// own copy torn twice, drops the staged files from there on, and snapshots the database as
/// transaction 4. The snapshot holds the later commit, it goes up, and the drain asked again
/// finishes. Maintenance then reports the short file, and the latest state restores again from the
/// next level-9 snapshot on.
///
/// Before the start compared the two copies by their last bytes alone, it read the replica's
/// whole and reported `RemoteCorrupt` on every try (docs/decisions/D579.md, D766).
///
/// Each failed try doubles the upload's wait, so after the ticks below the next try is further
/// off than the drain's 10 seconds: that drain sees no failure to end on, and is asked again.
#[test]
fn a_drain_ends_when_the_newest_file_is_short_and_its_local_copy_is_torn() {
    let commit = || Op::Commit {
        pages: 1,
        grow: false,
    };
    let mut ops = vec![
        commit(),
        Op::Settle,
        // The store's second upload from here on is kept 1 byte short: the newest level-0 file,
        // which the commit below and the checkpoint after it stage. The engine is told the size
        // and reads the object back before it trusts it.
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        commit(),
        Op::Tick,
        Op::Tick,
        Op::Meta(MetaOp::FlipNewestByte),
        commit(),
        Op::EnvFault(EnvFault::DeleteWal),
    ];
    ops.extend(vec![Op::Tick; 12]);
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert!(!report.remote_damaged.is_empty(), "no damage on record");
    // No drain that was asked again needed the excuse for a torn local copy.
    assert_eq!(report.reach.get("drain.damaged_tip_torn_copy"), 0);
    assert!(report.cut_drains.iter().any(|cut| cut.staged > 0));
    assert!(
        puts_when_asked_again(&report.seen) > 0,
        "the start after the cut drain sent nothing"
    );
    let reported = after_a_cut_drain(&report.seen).any(|seen| {
        matches!(
            seen,
            Seen::Event(Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::RemoteCorrupt,
                ..
            })
        )
    });
    assert!(reported, "maintenance did not report the short file");
    restores_from_the_next_snapshot_on(1, ops, &opts);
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
    assert!(retries >= 40, "maintenance retried {retries} times");
    // Judged against excused: every report is counted as charged or not, and most are charged.
    let charged = report.reach.get("budget.corrupt_retry.charged");
    let uncharged = report.reach.get("budget.corrupt_retry.uncharged");
    assert_eq!(charged + uncharged, retries);
    assert!(charged >= 40, "charged {charged} of {retries}");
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

/// A corrupt publish of a level-0 file a kill leaves on the replica, then a long hold while
/// maintenance retries the merge over it, after eight commits that leave the WAL frames the
/// hold's truncation needs to act on. Returns the report and how many times maintenance reported
/// `RemoteCorrupt`.
fn merge_over_a_damaged_input(
    ladder: Option<lsr_sim::ladder::Ladder>,
) -> (lsr_sim::RunReport, u64) {
    let mut ops = vec![
        Op::Commit {
            pages: 1,
            grow: false,
        };
        8
    ];
    ops.extend([
        Op::SecondWriter { ticks: 2 },
        Op::CommitInTick { pages: 0 },
        Op::SecondWriter { ticks: 2 },
        Op::CommitInTick { pages: 0 },
        Op::SecondWriter { ticks: 2 },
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
    ]);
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

/// A compaction output the store took one byte short (it holds the size it reports) is deleted
/// once; that delete fails, so the output stays listed and the level writes over it on its retry
/// (`docs/decisions/D612.md`). Retention runs while the level backs off, and restores in the
/// meantime stop with a typed refusal or answer from the files below it; none returns another
/// database. The oracle judges every restore, and rests on the store's own record of the short
/// object.
#[test]
fn a_short_compaction_output_whose_delete_failed_stays_listed_and_restores_are_judged() {
    let mut scenario = lsr_sim::scenario::corrupt_l1_publish_then_power_loss();
    let at = scenario
        .ops
        .iter()
        .position(|op| matches!(op, Op::PowerLoss))
        .unwrap();
    scenario.ops.truncate(at);
    for op in &mut scenario.ops {
        if let Op::StoreFault { shape, .. } = op
            && matches!(shape, FaultShape::CorruptPublish)
        {
            *shape = FaultShape::SizeMismatch;
        }
    }
    // Past the level-0 retention, with the level still waiting out its failed merge.
    for _ in 0..3 {
        scenario.ops.push(Op::ClockJump(1_000_000));
        scenario.ops.extend(std::iter::repeat_n(Op::Tick, 4));
    }
    scenario.ops.push(Op::Restore);
    let opts = Opts {
        record: true,
        ladder: lsr_sim::ladder::Ladder::new(
            vec![30_000],
            3_600_000,
            3_600_000,
            Some(10_000),
            5_000,
        ),
        ..Opts::default()
    };
    let report =
        run_ops(scenario.seed, &scenario.ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    let [short] = report.remote_damaged[..] else {
        panic!("the store damaged {:?}", report.remote_damaged);
    };
    assert_eq!(short.level().get(), 1, "{short}");
    assert!(
        report.reach.get("check.asof.refused") > 0,
        "no restore was refused over the short output"
    );
}

/// The same for a snapshot: the store took it one byte short, its one delete failed, and a day
/// later the next snapshot is written under a later key, so nothing replaces it. Restores stop
/// with a typed refusal, never a shorter history, and the judge rests on the store's own record
/// of the short object.
#[test]
fn a_short_snapshot_whose_delete_failed_stays_listed_and_restores_refuse() {
    let commit = |pages| Op::Commit { pages, grow: false };
    let mut ops = vec![commit(3)];
    ops.extend(std::iter::repeat_n(Op::Tick, 3));
    ops.push(commit(2));
    ops.extend(std::iter::repeat_n(Op::Tick, 2));
    ops.push(Op::ClockJump(86_400_000));
    ops.extend(std::iter::repeat_n(Op::Tick, 7));
    ops.extend([
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Delete,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::Delete,
                kind: ErrorKind::ConnectionReset,
            }),
        },
        Op::Tick,
        commit(2),
    ]);
    ops.extend(std::iter::repeat_n(Op::Tick, 4));
    ops.push(Op::ClockJump(86_400_000));
    ops.extend(std::iter::repeat_n(Op::Tick, 8));
    ops.push(commit(2));
    ops.extend(std::iter::repeat_n(Op::Tick, 8));
    ops.push(Op::Restore);
    let opts = Opts {
        record: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    let [short] = report.remote_damaged[..] else {
        panic!("the store damaged {:?}", report.remote_damaged);
    };
    assert_eq!(short.level().get(), 9, "{short}");
    assert!(
        report.reach.get("check.asof.refused") > 0,
        "no restore was refused over the short snapshot"
    );
}
