//! The large profile, with each tick's I/O charged to the clock (`lsr_sim::cost`): a database
//! of tens of thousands of pages, so a snapshot or a compaction input is hundreds of slices,
//! and the judges that only time can feed: every tick's cost against its bound, and the healthy
//! tail's commits reaching the replica in time (`run::tail`).

use std::num::{NonZeroU32, NonZeroU64};

use lsr_core::StoreOp;
use lsr_sim::cost::Profile;
use lsr_sim::run::run_ops;
use lsr_sim::{EnvFault, FaultShape, Op, Opts, RunReport, Seed, Target};

/// The large profile: 20,000 pages of 512 bytes (10 MiB), sent 64 KiB a tick.
fn large() -> Opts {
    Opts {
        first_db_pages: NonZeroU32::new(20_000),
        slice_bytes: NonZeroU64::new(64 << 10),
        cost: Some(Profile::DEFAULT),
        ..Opts::default()
    }
}

fn run(ops: &[Op]) -> RunReport {
    match run_ops(Seed::new(1), ops, &large()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    }
}

/// The replica on S3 sending 64-byte parts one at a time, 256 bytes a tick: the tail's
/// snapshot often finds its part in the way, and goes on from where it stood once the part
/// lands; a job that started again each time would waste a slice a time with nothing failing.
#[test]
fn a_job_behind_its_parts_goes_on_from_where_it_stood() {
    let opts = Opts {
        remote_s3: true,
        remote_parts: lsr_sim::remote::Parts::new(64, 1),
        slice_bytes: NonZeroU64::new(256),
        cost: Some(Profile::DEFAULT),
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &commits(20, 4), &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("liveness.judged") > 0,
        "{:?}",
        report.reach
    );
}

/// Commits of `pages` pages each, `n` of them, two ticks apart.
fn commits(n: usize, pages: u8) -> Vec<Op> {
    (0..n)
        .flat_map(|_| [Op::Commit { pages, grow: false }, Op::Tick, Op::Tick])
        .collect()
}

/// The level-9 snapshot of the whole database goes up a slice a tick, and the boot's
/// read-back reads only the header and tail of each level's newest file
/// (`docs/decisions/D272.md`): no tick passes its bound, and the run judges the tail's lag.
/// Read whole in one maintenance tick, the read-back held the replica for ten seconds here
/// and for the whole database at any size.
#[test]
fn the_boot_read_back_of_a_large_snapshot_stays_within_the_tick_bound() {
    let report = run(&commits(4, 2));
    assert!(
        report.reach.get("liveness.judged") > 0,
        "{:?}",
        report.reach
    );
}

/// Sixty commits of 200 pages each stage about 6 MiB of level-0 files, which the level-1
/// compaction in the tail merges: a hundred slices of input, each tick at most one, and every
/// commit made meanwhile reaches the replica in time.
#[test]
fn commits_made_during_a_large_compaction_reach_the_replica_in_time() {
    let report = run(&commits(60, 200));
    assert!(
        report.reach.get("liveness.judged") > 0,
        "{:?}",
        report.reach
    );
    assert!(report.reach.get("put.level.1") > 0, "{:?}", report.reach);
}

/// A boot that finds nothing staged and another writer's files on the replica restores the
/// replica to compare it with the database, a slice a tick: no tick of it goes past the
/// per-tick bound, which allows a boot nothing past it on the replica.
#[test]
fn a_boot_over_another_writer_reads_the_replica_a_slice_a_tick() {
    let mut ops = commits(200, 1);
    ops.extend([
        Op::EnvFault(EnvFault::WipeStaging),
        Op::SecondWriter { ticks: 2 },
        Op::Tick,
        Op::Tick,
    ]);
    let report = match run_ops(Seed::new(1), &ops, &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("tick_cost.judged") > 0,
        "{:?}",
        report.reach
    );
}

/// Commits two ticks apart, then the healthy tail: once each tail commit reaches the replica,
/// the WAL holds no more than Go's PASSIVE minimum, the commit's frames and the engine's bump
/// frame (`lsr_sim::run::tail::wal_bound`).
#[test]
fn the_wal_stays_near_the_passive_minimum_through_the_tail() {
    let report = match run_ops(Seed::new(1), &commits(6, 2), &Opts::default()) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("wal_bound.judged") >= 30,
        "{:?}",
        report.reach
    );
}

/// On a store without conditional writes the engine replaces, as Go does, and reports the cause
/// while it goes on (docs/decisions.md D79), so the healthy tail must still see each commit
/// reach the replica. A tail that ended at the engine's report of the cause judged no commit in
/// those runs (3 of the 44 swarm seeds that draw the store, in seeds 1 to 200). This history is
/// the shrunk one: a staged file whose write failed its checksum, after which the process is
/// killed (`kill_after_fault`), so the first refused write of the new process is in the tail.
#[test]
fn the_tail_judges_commits_on_a_store_without_conditional_writes() {
    // The third staged write: a first start stages its bridge and its cap first.
    let ops = [Op::StoreFault {
        target: Target::Staging,
        op: StoreOp::Upload,
        ahead: 2,
        shape: FaultShape::ChecksumMismatch,
    }];
    let opts = Opts {
        no_create_only: true,
        kill_after_fault: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(1), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    assert!(
        report.reach.get("liveness.judged.no_create_only") >= 30,
        "{:?}",
        report.reach
    );
    assert_eq!(
        report.reach.get("liveness.unarmed"),
        0,
        "{:?}",
        report.reach
    );
}

/// Each of three vacuums leaves a file of about 700 KB at level 1, and one merge reads all three
/// from the replica. Each is read in windows far larger than the slice, so opening them in one
/// tick, or reading on in all of them at once, passes what a tick may read. Spread over the
/// ticks the merge ends, and level 2 gets its file.
#[test]
fn a_merge_of_large_replica_files_stays_within_the_tick_bound() {
    let mut ops = vec![Op::Settle];
    for _ in 0..3 {
        ops.push(Op::Vacuum { page_size: None });
        ops.extend(vec![Op::Tick; 20]);
        ops.push(Op::ClockJump(62_000));
        ops.extend(vec![Op::Tick; 20]);
    }
    ops.push(Op::Settle);
    let report = run(&ops);
    assert!(report.reach.get("put.level.2") > 0, "{:?}", report.reach);
}

/// The newest level-0 file on the replica is the first snapshot, the whole database, when the
/// engine restarts. The boot confirms it against its staged copy by their ends, a header and a
/// tail of each (`docs/decisions/D405.md`): compared whole, the replica's copy was read in the
/// boot's one tick, 1.6 MB here against a bound of a slice and one read, and the whole database
/// at any size on every restart while it stays the newest file.
#[test]
fn a_boot_over_a_snapshot_at_the_tip_reads_only_its_ends() {
    let opts = Opts {
        first_db_pages: NonZeroU32::new(3_000),
        slice_bytes: NonZeroU64::new(128),
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(1), &[Op::Settle], &opts) {
        panic!("{failure}");
    }
}

/// The healthy tail's first commit begins while the upload task still serves a 32 s retry wait
/// it announced in the final drain (a store refusal dealt by the history, after four other
/// failures in a row). The commit cannot go up before that wait ends, so its window opens there,
/// as it does after a fault inside the tail. The judge counted from the commit and failed the
/// run (fresh seed 0x4e5a2fec99141395, shrunk; docs/decisions/D461.md).
#[test]
fn a_tail_commit_waits_out_a_retry_wait_announced_before_the_tail() {
    let ops = [
        Op::Hold {
            hold: lsr_sim::Hold::SecondWriter,
            ticks: 20,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 3,
            shape: FaultShape::Error(lsr_core::StoreError::Transient {
                op: StoreOp::Read,
                kind: std::io::ErrorKind::QuotaExceeded,
            }),
        },
        Op::StagingDamage(lsr_sim::generate::MetaOp::FlipNewestByte),
        Op::Meta(lsr_sim::generate::MetaOp::DeleteAll),
        Op::Hold {
            hold: lsr_sim::Hold::StoreDown(StoreOp::Read),
            ticks: 73,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 1,
            shape: FaultShape::Error(lsr_core::StoreError::Transient {
                op: StoreOp::Read,
                kind: std::io::ErrorKind::Other,
            }),
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::Error(lsr_core::StoreError::Refused {
                op: StoreOp::Upload,
                status: 400,
            }),
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::Error(lsr_core::StoreError::Transient {
                op: StoreOp::Read,
                kind: std::io::ErrorKind::StorageFull,
            }),
        },
        Op::Hold {
            hold: lsr_sim::Hold::LyingDisk,
            ticks: 3,
        },
        Op::StagingDamage(lsr_sim::generate::MetaOp::StripNewestOrigin),
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 2,
            shape: FaultShape::Error(lsr_core::StoreError::Denied {
                op: StoreOp::Read,
                why: lsr_core::Denied::Permission,
            }),
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        overlap: true,
        error_domain: true,
        no_create_only: true,
        truncate_pages: NonZeroU32::new(3),
        slice_bytes: NonZeroU64::new(1024),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![2713], 5426, 6920, Some(13097), 3330)
                .expect("a ladder"),
        ),
        permanent: vec![lsr_sim::run::Condition::StoreDown],
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4e5a_2fec_9914_1395), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("tail.first_commit_waits_announced"), 1);
    assert!(report.reach.get("liveness.judged") > 0);
}

/// The final drain's restart boots while staging's listings fail (a full disk, a permission
/// denial, other I/O errors) and then the replica's listing is refused: boot attempts back off
/// and degrade with a wait that runs into the tail, and nothing goes up until a boot lists. The
/// judge took a failed listing, which names no key, as no commit's, so it dropped the boot's
/// wait and counted the tail's first commit from the commit: "milliseconds from a commit to the
/// replica: 5272 is over the limit 4939" (fresh seed 0x4dd04be98c403309, shrunk;
/// docs/decisions/D583.md).
#[test]
fn a_tail_commit_waits_out_a_failed_boot_listings_wait() {
    use lsr_core::{Denied, StoreError};
    use std::io::ErrorKind;
    let list_fault = |target, ahead, error| Op::StoreFault {
        target,
        op: StoreOp::List,
        ahead,
        shape: FaultShape::Error(error),
    };
    let transient = |kind| StoreError::Transient {
        op: StoreOp::List,
        kind,
    };
    let ops = [
        Op::Tick,
        list_fault(Target::Staging, 1, transient(ErrorKind::StorageFull)),
        list_fault(
            Target::Staging,
            3,
            StoreError::Denied {
                op: StoreOp::List,
                why: Denied::Permission,
            },
        ),
        list_fault(Target::Staging, 0, transient(ErrorKind::Other)),
        list_fault(Target::Staging, 2, transient(ErrorKind::QuotaExceeded)),
        list_fault(
            Target::Remote,
            0,
            StoreError::Refused {
                op: StoreOp::List,
                status: 400,
            },
        ),
    ];
    let opts = Opts {
        drawn: true,
        error_domain: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Redo,
        clock_law: lsr_sim::ClockLaw::EachRead,
        truncate_pages: NonZeroU32::new(5),
        slice_bytes: NonZeroU64::new(1024),
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![2324, 9296], 18592, 23606, Some(10434), 3079)
                .expect("a ladder"),
        ),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4dd0_4be9_8c40_3309), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("tail.first_commit_waits_announced"), 1);
    assert!(report.reach.get("liveness.judged") > 0);
}

/// A process that dies while a retry wait it announced still runs takes the wait with it: the
/// next process knows none of its failures and waits on none of them. Here the replica's
/// listings fail now and then (the sync task's wait is announced in a failing tick), a second
/// writer and a page-size change follow, and a shutdown restarts the engine. The idle check
/// starts one more process, whose boot meets the page-size change and degrades, ending the
/// check before that process announced anything. The judge kept the dead process's wait and
/// started the healthy tail's first commit window at its end (docs/decisions/D584.md).
#[test]
fn a_dead_process_wait_holds_no_commit_of_the_next_process() {
    use lsr_core::StoreError;
    use std::io::ErrorKind;
    let ops = [
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Vacuum {
            page_size: lsr_ltx::PageSize::new(2048),
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Rate {
                per_mille: 91,
                err: StoreError::Transient {
                    op: StoreOp::List,
                    kind: ErrorKind::ConnectionReset,
                },
            },
        },
        Op::SecondWriter { ticks: 6 },
        Op::Shutdown,
    ];
    let opts = Opts {
        drawn: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(7), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.shutdowns, 1);
    assert!(report.reach.get("restart.dropped_waits") > 0);
    assert_eq!(report.reach.get("tail.first_commit_waits_announced"), 0);
}

/// The upload task reads the replica's level-0 file back to judge an upload whose answer it
/// could not trust (a checksum the store reported wrong). In the final drain that read is
/// denied, and the task degrades with an 8 s wait that runs into the tail. The judge took a
/// failed replica read of a level-0 file as maintenance's, so it dropped that wait and counted
/// the tail's first commit from the commit: "milliseconds from a commit to the replica: 6282 is
/// over the limit 5448" (fresh seed 0x456fad57af322013, shrunk; docs/decisions/D580.md).
#[test]
fn a_tail_commit_waits_out_a_wait_announced_after_a_failed_read_back() {
    use lsr_core::{Denied, SourceError, SourceOp, StoreError};
    use lsr_sim::generate::WalOp;
    use std::time::Duration;
    let page = lsr_ltx::PageNo::new(2, lsr_ltx::PageSize::new(4096).expect("a page size"))
        .expect("a page number");
    let ops = [
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 3,
            shape: FaultShape::SizeMismatch,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Throttled {
                op: StoreOp::Read,
                retry_after: Some(Duration::from_millis(2000)),
            }),
        },
        Op::EnvFault(EnvFault::Source(
            SourceOp::Committed,
            SourceError::Io(std::io::ErrorKind::InvalidData),
        )),
        Op::EnvFault(EnvFault::Source(
            SourceOp::ReadPage,
            SourceError::Short { pgno: page },
        )),
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 7,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::ChecksumMismatch,
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 1,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 1,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Read,
                why: Denied::Credentials,
            }),
        },
        Op::Tick,
        Op::Tick,
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Upload,
                why: Denied::Permission,
            }),
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: std::io::ErrorKind::QuotaExceeded,
            }),
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::List,
                why: Denied::BucketMissing,
            }),
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Read,
            ahead: 1,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Read,
                why: Denied::Permission,
            }),
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::CorruptPublish,
        },
        Op::EnvFault(EnvFault::WipeStaging),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        remote_s3: true,
        after_restart: lsr_sim::AfterRestart::Busy,
        clock_law: lsr_sim::ClockLaw::EachRead,
        slice_bytes: NonZeroU64::new(1024),
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![3395], 13580, 20805, Some(8352), 4643)
                .expect("a ladder"),
        ),
        restore_polls: 1,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x456f_ad57_af32_2013), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert_eq!(report.reach.get("tail.first_commit_waits_announced"), 1);
    assert!(report.reach.get("liveness.judged") > 0);
}

/// The last boot runs the identity check (staging wiped with the process, the WAL emptied
/// since) and reads the replica 256 bytes a tick, so the check takes about 200 ticks. Each
/// reads on; the check then refuses, the operator trusts the local database, and the engine
/// settles a few ticks later. Counted as settle ticks, the check's reads left the engine no
/// budget to settle in and failed the run with "ticks to drain: 1 is over the limit 0" (fresh
/// seed 0x46a53fc5947c216e, shrunk; docs/decisions/D510.md).
#[test]
fn an_identity_check_after_the_last_boot_reads_as_slices() {
    use lsr_sim::Hold;
    let ops = [
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 86,
        },
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 11,
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 184,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 145,
        },
        Op::Hold {
            hold: Hold::ReadersHeld,
            ticks: 173,
        },
        Op::Hold {
            hold: Hold::Hang(StoreOp::Upload),
            ticks: 58,
        },
        Op::Hold {
            hold: Hold::ReadersHeld,
            ticks: 21,
        },
        Op::EnvFault(EnvFault::WipeStaging),
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: lsr_sim::AfterRestart::Retry,
        truncate_pages: NonZeroU32::new(4),
        slice_bytes: NonZeroU64::new(256),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x46a5_3fc5_947c_216e), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        report.reach.get("idle.identity_slices") > 0,
        "{:?}",
        report.reach
    );
}

/// A power loss inside a hold, under a disk that lies about the engine's own sync of the WAL,
/// takes frames a level-0 file was already staged from. The final drain runs out of grace and
/// the next process boots: it finds staging's newest file unlike the WAL, and as one read
/// decides no snapshot (docs/decisions/D168.md) it fails the boot with `StagedLost` and waits
/// out its sync task's backoff, which the earlier failed attempts had doubled to 6.9 s, before
/// reading again. No injected fault fired in that tick, so the backlog's window ran on from
/// before the wait: "milliseconds from a commit to the replica: 7802 is over the limit 7630"
/// (fresh seed 0x4ec100e288993233, shrunk; docs/decisions/D586.md).
#[test]
fn a_backlog_waits_out_a_boot_doubt_of_a_staged_file_a_power_loss_cut() {
    use lsr_sim::Hold;
    let ops = [
        Op::Hold {
            hold: Hold::StoreDown(StoreOp::Read),
            ticks: 172,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        lying_wal_sync: true,
        overlap: true,
        remote_s3: true,
        clock_law: lsr_sim::ClockLaw::EachRead,
        slice_bytes: NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![3234], 12936, 24234, Some(5294), 2695)
                .expect("a drawn ladder"),
        ),
        restore_polls: 3,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(0x4ec1_00e2_8899_3233), &ops, &opts)
        .unwrap_or_else(|failure| panic!("{failure}"));
    // The circumstance, so the test cannot pass on a history that drifted off it.
    assert!(report.reach.get("hold.overlap.power_loss") > 0);
    assert!(report.reach.get("drain.backlog.excused_by_cut_staged") > 0);
}
