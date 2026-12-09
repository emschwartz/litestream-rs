//! A replica store without conditional writes (`docs/decisions.md` D79), under the responses
//! that keep trying: uploads go on as replacing writes, and the runner's judge
//! (`crates/sim/src/run/create_only.rs`) requires the standing cause on every one of them.

use lsr_core::{Denied, Responses, StoreError, StoreOp};
use lsr_sim::generate::{Op, RemoteOp};
use lsr_sim::run::run_ops;
use lsr_sim::{AfterRestart, ClockLaw, FaultShape, Opts, OtherProcessMode, Seed, Target};

fn ops() -> Vec<Op> {
    let mut ops = vec![
        Op::Commit {
            pages: 1,
            grow: false,
        },
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Remote(RemoteOp::RefuseCreateOnly),
    ];
    for _ in 0..3 {
        ops.extend([
            Op::Commit {
                pages: 2,
                grow: false,
            },
            Op::Tick,
            Op::Tick,
            Op::ClockJump(5_000),
            Op::Tick,
            Op::Tick,
        ]);
    }
    ops.extend([
        Op::Shutdown,
        Op::Commit {
            pages: 1,
            grow: false,
        },
    ]);
    ops.extend(std::iter::repeat_n(Op::Tick, 6));
    ops
}

/// The refused upload raises the cause, the uploads after it replace with the cause standing,
/// and a restart asks again: every replace the replica took is reported. Some seeds must reach
/// a replace, or the judge judged nothing.
#[test]
fn every_replace_on_a_store_without_create_only_writes_is_reported() {
    let ops = ops();
    let mut replaced = 0;
    for seed in 1..=8 {
        let opts = Opts {
            responses: Responses::GO_LIKE,
            ..Opts::default()
        };
        let report =
            run_ops(Seed::new(seed), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
        replaced += report.reach.get("remote.replaced_unguarded");
    }
    assert!(replaced > 0, "no replace reached the judge");
}

/// Three uploads fail, then the store refuses the condition. The refused upload goes out again on
/// the very next tick, with the clock standing still, and not after the fourth failure's 8 s
/// (docs/decisions/D394.md).
#[test]
fn a_refused_upload_goes_out_again_with_no_wait_for_the_failures_before_it() {
    let mut ops = vec![Op::Settle, Op::Remote(RemoteOp::RefuseCreateOnly)];
    ops.extend((0..3).map(|ahead| Op::StoreFault {
        target: Target::Remote,
        op: StoreOp::Upload,
        ahead,
        shape: FaultShape::Error(StoreError::Transient {
            op: StoreOp::Upload,
            kind: std::io::ErrorKind::TimedOut,
        }),
    }));
    ops.push(Op::Commit {
        pages: 1,
        grow: false,
    });
    for wait in [0, 1_000, 2_000, 4_000] {
        ops.extend([Op::ClockJump(wait), Op::Tick, Op::Tick, Op::Tick]);
    }
    let opts = Opts {
        responses: Responses::GO_LIKE,
        trace: true,
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|failure| panic!("{failure}"));
    let ticks: Vec<&String> = report
        .trace
        .iter()
        .filter(|line| line.contains("tick: "))
        .collect();
    let refused = ticks
        .iter()
        .position(|line| line.contains("ConditionalWritesUnsupported"))
        .expect("an upload is refused");
    let failed = ticks[..refused]
        .iter()
        .filter(|line| line.contains("StoreTransient"))
        .count();
    assert_eq!(failed, 3, "{ticks:#?}");
    assert!(
        ticks[refused].contains("next: Now")
            && ticks
                .get(refused + 1)
                .is_some_and(|line| line.contains("Uploaded(Put")),
        "{ticks:#?}"
    );
}

/// Nightly simulator seed 0x436ad7c3368702e4 (the per-push job), shortened: on a store without
/// conditional writes the put of level-0 file 3 is refused before anything is published, the
/// newest staged file is deleted, and the next start stages other pages under id 3. A refused
/// put can never land, so the second put races nothing. The send-time oracle once counted the
/// refusal as a put that may still land and failed the run with `KeySentWithOtherPages`.
#[test]
fn a_put_after_a_refused_create_only_put_of_its_key_races_nothing() {
    use std::io::ErrorKind;

    use lsr_sim::generate::{MetaOp, WalOp};
    use lsr_sim::ladder::Ladder;
    use lsr_sim::{AppAt, AppOp, ClockLaw, Hold};
    let ops = [
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 10,
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::Rate {
                per_mille: 48,
                err: StoreError::Transient {
                    op: StoreOp::Upload,
                    kind: ErrorKind::ConnectionReset,
                },
            },
        },
        Op::StoreFault {
            target: Target::Staging,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::CorruptPublish,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 0,
        },
        Op::Shutdown,
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::Commit {
                pages: 0,
                grow: false,
            },
        },
        Op::StagingDamage(MetaOp::DeleteNewest),
        Op::OtherConnectionCommit { pages: 1 },
    ];
    let opts = Opts {
        drawn: true,
        staging_fs: true,
        no_create_only: true,
        clock_law: ClockLaw::EachRead,
        ladder: Ladder::new(vec![3644, 10932], 43728, 84708, None, 4617),
        restore_polls: 3,
        ..Opts::default()
    };
    if let Err(failure) = run_ops(Seed::new(0x436a_d7c3_3687_02e4), &ops, &opts) {
        panic!("{failure}");
    }
}

/// A store without conditional writes and a process that starts again before the healthy tail
/// (the idle check starts one): the new process's first upload is a whole
/// snapshot of the database, sent create-only and refused only once all of it was sent. That
/// is how each process finds out (D79), not bytes wasted, and the tail's judge failed it as
/// waste over its bound before (`docs/decisions/D440.md`). A second refusal in one process
/// still counts.
#[test]
fn the_first_refused_upload_of_the_tail_process_is_no_waste() {
    let ops = [
        Op::OtherProcessCheckpoint(OtherProcessMode::Passive),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Read,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Denied {
                op: StoreOp::Read,
                why: Denied::Credentials,
            }),
        },
    ];
    let opts = Opts {
        drawn: true,
        lying_wal_sync: true,
        error_domain: true,
        staging_fs: true,
        no_create_only: true,
        latency_tail: true,
        after_restart: AfterRestart::Busy,
        clock_law: ClockLaw::EachRead,
        slice_bytes: std::num::NonZeroU64::new(256),
        ladder: Some(
            lsr_sim::ladder::Ladder::new(vec![3908], 11724, 12377, Some(16305), 3301)
                .expect("a ladder"),
        ),
        restore_polls: 2,
        record: true,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x4ce5_2638_0841_e312), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // What the excuse rests on: the tail's process met the store's refusal once.
    assert_eq!(report.reach.get("tail.create_only_refusal_excused"), 1);
}
/// Simulator seed 0x217, shortened: a store without conditional writes, multipart uploads and
/// the healthy tail. A level-1 merge was planned create-only while its inputs had yet to open;
/// a level-0 upload was refused meanwhile, and the merge then began its output create-only all
/// the same, so the store refused that too once every byte of it was sent. The merge now writes
/// under the guard of the tick that begins its output, and the tail's process meets one refusal.
#[test]
fn a_merge_planned_before_a_refused_upload_begins_its_output_as_a_replace() {
    use lsr_sim::generate::{MetaOp, WalOp};
    use lsr_sim::{EnvFault, Hold};
    let ops = [
        Op::Spill,
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 133,
        },
        Op::Hold {
            hold: Hold::LyingReads,
            ticks: 87,
        },
        Op::Hold {
            hold: Hold::LyingDisk,
            ticks: 9,
        },
        Op::Hold {
            hold: Hold::Hang(StoreOp::Read),
            ticks: 42,
        },
        Op::Hold {
            hold: Hold::Wal(WalOp::RegrowWithoutCommitMarks(1_544_240_318_731_800_801)),
            ticks: 38,
        },
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Hold {
            hold: Hold::ReadersHeld,
            ticks: 26,
        },
        Op::Hold {
            hold: Hold::DiskFull,
            ticks: 186,
        },
        Op::CommitInTick { pages: 0 },
        Op::Meta(MetaOp::DeleteAll),
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 198,
        },
    ];
    let opts = Opts {
        drawn: true,
        overlap: true,
        error_domain: true,
        staging_fs: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        latency_tail: true,
        clock_law: ClockLaw::EachRead,
        slice_bytes: std::num::NonZeroU64::new(256),
        remote_parts: lsr_sim::remote::Parts::new(64, 2),
        permanent: vec![lsr_sim::run::Condition::UploadsHang],
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x217), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // What the scenario rests on: the tail's process met the store's refusal, once.
    assert_eq!(report.reach.get("tail.create_only_refusal_excused"), 1);
}

/// Simulator seed 0x496bef42e3b041bb, shortened: a store without conditional writes and
/// multipart uploads, two at once. A level-0 upload and a merge's output were both begun
/// create-only before the store refused either; both were sent whole and refused. The engine
/// could not have known when it began the second, so neither counts as waste in the healthy
/// tail (docs/decisions/D472.md).
#[test]
fn a_refused_upload_begun_before_the_first_refusal_was_answered_is_no_waste() {
    use std::io::ErrorKind;

    use lsr_ltx::PageSize;
    use lsr_sim::generate::{MetaOp, WalOp};
    use lsr_sim::{Hold, ladder::Ladder};
    let ops = [
        Op::Vacuum {
            page_size: PageSize::new(2048),
        },
        Op::OtherConnectionCommit { pages: 3 },
        Op::Hold {
            hold: Hold::Wal(WalOp::TruncateAtFrame(1)),
            ticks: 7,
        },
        Op::Hold {
            hold: Hold::CredentialsRevoked,
            ticks: 4,
        },
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 0,
        },
        Op::Commit {
            pages: 1,
            grow: true,
        },
        Op::Tick,
        Op::WalDamage {
            op: WalOp::RegrowSameSalts(0),
            ticks: 4,
        },
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::ChecksumMismatch,
        },
        Op::StagingDamage(MetaOp::FlipNewestByte),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::List,
            ahead: 0,
            shape: FaultShape::Error(StoreError::Transient {
                op: StoreOp::List,
                kind: ErrorKind::ConnectionReset,
            }),
        },
    ];
    let opts = Opts {
        drawn: true,
        block_crash_law: true,
        kill_after_fault: true,
        remote_s3: true,
        no_create_only: true,
        clock_law: ClockLaw::EachRead,
        truncate_pages: std::num::NonZeroU32::new(2),
        slice_bytes: std::num::NonZeroU64::new(256),
        remote_parts: lsr_sim::remote::Parts::new(256, 2),
        ladder: Some(
            Ladder::new(vec![4908, 14724], 58896, 92918, Some(13236), 2574).expect("a ladder"),
        ),
        restore_polls: 2,
        ..Opts::default()
    };
    let report = match run_ops(Seed::new(0x496b_ef42_e3b0_41bb), &ops, &opts) {
        Ok(report) => report,
        Err(failure) => panic!("{failure}"),
    };
    // What the excuse rests on: a refusal of an upload begun while the first was in flight.
    assert!(
        report
            .reach
            .get("tail.create_only_refusal_in_flight_excused")
            >= 1
    );
}
