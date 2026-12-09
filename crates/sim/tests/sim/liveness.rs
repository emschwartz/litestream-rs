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
