//! An earlier process's put of the first file that lands late beside files staged at another page
//! size (docs/decisions/D719.md): what a restore gives, what the engine does, and each condition
//! under which the page-size check lets it pass.

use lsr_core::{Level, ObjectStore, RestoreTarget, Upload};

use super::*;
use crate::generate::{EnvFault, HttpFault, HttpShape};

const COMMIT: Op = Op::Commit {
    pages: 1,
    grow: false,
};

fn apply(r: &mut Runner, ops: &[Op]) {
    for op in ops {
        r.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

fn counted(r: &Runner) -> u64 {
    r.report.reach.get("check.late_put.first_file")
}

/// On a store with create-only writes, process 1's put of 1 is held on its way over an empty
/// replica, staging is lost and the page size changes. Process 2 boots, the old put lands, and
/// process 2 stages its own 1 at the new size.
fn landed(seed: u64) -> Runner {
    let mut r = in_doubt(seed);
    apply(&mut r, &[Op::LandLate(0), COMMIT, Op::Tick]);
    let sizes = r.w.page_sizes(0).unwrap();
    let [(staged, new), (held, old)] = sizes.as_slice() else {
        panic!("one file staged and one on the replica: {sizes:?}");
    };
    assert_eq!(
        (staged.range(), held.range()),
        (
            lsr_ltx::TxidRange::single(Txid::MIN),
            lsr_ltx::TxidRange::single(Txid::MIN)
        )
    );
    assert_ne!(new, old);
    r
}

/// The put is sent, staging is lost, and the page size changes with the engine down.
const fn lose_and_resize() -> [Op; 4] {
    [
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        Op::Vacuum {
            page_size: PageSize::new(2048),
        },
    ]
}

/// As [`landed`], with the put still on its way and nothing staged since the loss.
fn in_doubt(seed: u64) -> Runner {
    let opts = Opts {
        remote_s3: true,
        ..Opts::default()
    };
    let mut r = Runner::configured(Seed::new(seed), &opts);
    apply(
        &mut r,
        &[
            Op::Tick,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            COMMIT,
        ],
    );
    apply(&mut r, &lose_and_resize());
    apply(&mut r, &[COMMIT, Op::Tick]);
    assert!(r.w.staged_keys().unwrap().is_empty());
    r
}

/// Every target that names the old file gives the commit it was made from, an instant before it is
/// refused, the engine stops for another writer, and the check counts the two sizes before and after a
/// restart. Trusted by the operator, it reports the page size and publishes nothing.
#[test]
fn the_old_first_file_restores_and_the_engine_stops() {
    let mut r = landed(1);
    let restored = |r: &Runner, target| crate::history::restored_digest(&r.w.remote_raw, target);
    let (latest, reached) = restored(&r, RestoreTarget::Latest).unwrap().unwrap();
    assert_eq!(reached, Txid::MIN);
    assert!(!r.w.history.log().find(&latest).is_empty(), "a commit's");
    for target in [
        RestoreTarget::Txid(Txid::MIN),
        RestoreTarget::AsOf(Timestamp::MAX),
    ] {
        assert_eq!(restored(&r, target).unwrap().unwrap(), (latest, reached));
    }
    let events = r.w.remote_recorder.events();
    let [crate::RecorderEvent::Put { created_at, .. }] = events.as_slice() else {
        panic!("one put landed: {events:?}");
    };
    let after = RestoreTarget::AsOf(Timestamp::from_unix_millis(created_at.unix_millis() + 1));
    assert_eq!(restored(&r, after).unwrap().unwrap(), (latest, reached));
    assert!(matches!(
        restored(&r, RestoreTarget::AsOf(*created_at)).unwrap(),
        Err(lsr_core::RestoreError::NoPlan(_))
    ));
    assert_eq!(counted(&r), 0);
    apply(&mut r, &[Op::Restore]);
    let first = counted(&r);
    assert!(first > 0);
    apply(&mut r, &[COMMIT, Op::Tick, Op::Tick, Op::Tick]);
    assert_eq!(r.report.reach.get("stop.other_writer.late_from_earlier"), 1);
    apply(&mut r, &[Op::Restart, Op::Restore]);
    assert!(counted(&r) > first);
    apply(&mut r, &[Op::TrustLocal, Op::Restart, COMMIT, Op::Tick]);
    assert_eq!(r.report.reach.get("degraded.PageSizeChanged"), 1);
    assert_eq!(r.w.remote_raw.stored().len(), 1);
}

fn bytes<S: ObjectStore>(store: &S, key: FileKey) -> Vec<u8> {
    crate::world::read_all(store, &key).unwrap()
}

fn put<S: ObjectStore>(store: &S, key: FileKey, bytes: &[u8]) {
    lsr_core::conformance::block_on(async {
        let at = Timestamp::from_unix_millis(1);
        let mut up = store
            .begin_upload(&key, at, lsr_core::WriteMode::Replace)
            .await
            .unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

fn level_zero(id: u64) -> FileKey {
    FileKey::new(
        Level::ZERO,
        lsr_ltx::TxidRange::single(Txid::new(id).unwrap()),
    )
}

fn remote_first() -> FileKey {
    FileKey::new(Level::SNAPSHOT, lsr_ltx::TxidRange::single(Txid::MIN))
}

/// Without any one of the conditions the two sizes fail the run.
#[test]
fn two_page_sizes_fail_the_run_without_each_condition() {
    type Break = fn(&mut Runner, &Runner);
    let breaks: [(&str, Break); 8] = [
        ("no late put from a process before the loss", |r, _| {
            r.late_unseen.clear();
        }),
        (
            "a copy staged by a process that could list the file",
            |r, other| {
                r.pin_late_unseen();
                let copy = bytes(&other.w.staging_raw, level_zero(1));
                put(&r.w.staging, level_zero(1), &copy);
            },
        ),
        ("other bytes on the replica", |r, other| {
            let file = bytes(&other.w.remote_raw, remote_first());
            put(&r.w.remote_raw, remote_first(), &file);
        }),
        ("a file beside it", |r, _| {
            let file = bytes(&r.w.staging_raw, level_zero(1));
            put(&r.w.remote_raw, level_zero(2), &file);
        }),
        ("no staged copy of its key", |r, _| {
            let copy = bytes(&r.w.staging_raw, level_zero(1));
            put(&r.w.staging, level_zero(2), &copy);
            lsr_core::conformance::block_on(r.w.staging_raw.delete(&[level_zero(1)])).unwrap();
        }),
        ("a copy of its key that a backup put back", |r, _| {
            let (copy, old) = (
                bytes(&r.w.staging_raw, level_zero(1)),
                bytes(&r.w.remote_raw, remote_first()),
            );
            put(&r.w.staging, level_zero(2), &copy);
            let damaged: Vec<u8> = old.iter().copied().chain([0]).collect();
            put(&r.w.staging_raw, level_zero(1), &damaged);
        }),
        ("staged files of two sizes", |r, _| {
            let file = bytes(&r.w.remote_raw, remote_first());
            put(&r.w.staging, level_zero(2), &file);
        }),
        ("a file that is not the first", |r, _| {
            let (copy, file) = (
                bytes(&r.w.staging_raw, level_zero(1)),
                bytes(&r.w.remote_raw, remote_first()),
            );
            put(&r.w.staging, level_zero(2), &copy);
            put(&r.w.remote_raw, level_zero(2), &file);
            for late in &mut r.late_unseen {
                late.key = level_zero(2);
            }
            lsr_core::conformance::block_on(async {
                r.w.staging_raw.delete(&[level_zero(1)]).await.unwrap();
                r.w.remote_raw.delete(&[remote_first()]).await.unwrap();
            });
        }),
    ];
    let other = landed(2);
    for (what, broken) in breaks {
        let mut r = landed(1);
        r.judge_page_sizes().unwrap();
        broken(&mut r, &other);
        assert!(r.judge_page_sizes().is_err(), "{what}");
    }
}

/// On a store without create-only writes the old put can replace the new file 1. `Latest` then goes
/// back to the older commit, so the page sizes of that state are not excused here, though every
/// other condition holds.
#[test]
fn a_late_put_over_a_published_file_is_not_excused() {
    let opts = Opts {
        remote_s3: true,
        no_create_only: true,
        ..Opts::default()
    };
    let mut r = Runner::configured(Seed::new(1), &opts);
    // The first put asks for a create-only write and is refused; the one after it is held.
    apply(&mut r, &[Op::Tick, COMMIT, Op::Tick, Op::Tick]);
    apply(
        &mut r,
        &[Op::HttpFault(HttpFault::LandsLate(HttpShape::Put))],
    );
    apply(&mut r, &lose_and_resize());
    apply(&mut r, &[COMMIT, Op::UntilPublished]);
    let published = bytes(&r.w.remote_raw, remote_first());
    apply(&mut r, &[Op::LandLate(0)]);
    assert_ne!(bytes(&r.w.remote_raw, remote_first()), published);
    assert_eq!(r.w.remote_raw.stored().len(), 1);
    assert!(r.w.staged_digest(&level_zero(1)).is_some());
    assert_eq!(r.late_unseen.len(), 1);
    assert!(r.judge_page_sizes().is_err());
    // Nor once a file past it is there: an engine that met the old file alone had to stop, and one
    // that published at another size over it is wrong (docs/decisions/D787.md).
    put(&r.w.remote_raw, level_zero(2), &published);
    assert!(r.judge_page_sizes().is_err());
}

/// Without a boot that reported staging lost after the put was sent, its landing excuses nothing.
#[test]
fn a_landing_with_no_loss_before_it_excuses_nothing() {
    let mut r = in_doubt(1);
    r.staging_lost_at = None;
    apply(&mut r, &[Op::LandLate(0), COMMIT, Op::Tick]);
    assert!(r.judge_page_sizes().is_err());
}

/// A process that ends with nothing staged leaves nothing to excuse: the next one lists the file.
#[test]
fn a_process_that_staged_nothing_leaves_no_excuse() {
    let mut r = landed(1);
    assert_eq!(r.late_unseen.len(), 1);
    apply(&mut r, &[Op::EnvFault(EnvFault::WipeStaging), Op::Restart]);
    assert!(r.late_unseen.is_empty());
}

/// A put that lands between two processes is in the next one's first listing, so it excuses only the
/// copy the last one left, and nothing where that one left none.
#[test]
fn a_landing_between_two_processes_excuses_only_the_copy_left() {
    for staged in [false, true] {
        let mut r = in_doubt(1);
        if staged {
            apply(&mut r, &[COMMIT, Op::Tick]);
        }
        assert_eq!(r.w.staged_digest(&level_zero(1)).is_some(), staged);
        apply(&mut r, &[Op::Crash(CrashKind::Process)]);
        assert!(!r.actor.booted());
        apply(&mut r, &[Op::LandLate(0)]);
        assert_eq!(r.late_unseen.len(), usize::from(staged));
        r.judge_page_sizes().unwrap();
        assert_eq!(counted(&r), u64::from(staged));
    }
}

fn under_newer(r: &Runner) -> u64 {
    r.report.reach.get("check.late_put.under_newer")
}

/// As [`in_doubt`], and process 2 then publishes its own 1 and files past it, and snapshots, until
/// retention deletes that 1.
fn first_name_freed() -> Runner {
    let opts = Opts {
        remote_s3: true,
        ladder: crate::ladder::Ladder::new(vec![2_000], 10_000, 15_000, None, 1_000),
        ..Opts::default()
    };
    let mut r = Runner::configured(Seed::new(1), &opts);
    apply(
        &mut r,
        &[
            Op::Tick,
            Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
            COMMIT,
        ],
    );
    apply(&mut r, &lose_and_resize());
    apply(&mut r, &[COMMIT, Op::UntilPublished]);
    let held = |r: &Runner| {
        let stored = r.w.remote_raw.stored();
        stored.iter().any(|file| file.key == remote_first())
    };
    assert!(held(&r));
    for _ in 0..10 {
        apply(&mut r, &[COMMIT]);
        apply(&mut r, &[const { Op::Tick }; 8]);
        if !held(&r) {
            return r;
        }
    }
    panic!("retention kept the first file");
}

/// The old put takes the name retention freed, under files of the new size: the check counts it, and
/// the restores past it are refused, rightly (docs/decisions/D787.md).
#[test]
fn a_late_first_file_under_newer_files_is_counted_and_refused() {
    let mut r = first_name_freed();
    r.judge_page_sizes().unwrap();
    assert_eq!(under_newer(&r), 0);
    apply(&mut r, &[Op::LandLate(0), Op::Restore]);
    assert!(under_newer(&r) > 0);
    assert!(r.report.reach.get("check.late_put.refused") > 0);
    assert_eq!(counted(&r), 0);
}

/// A third page size, or a second beside the old file's, is no part of that.
#[test]
fn a_late_first_file_excuses_no_other_file_of_its_size() {
    let mut r = first_name_freed();
    apply(&mut r, &[Op::LandLate(0)]);
    r.judge_page_sizes().unwrap();
    let old = bytes(&r.w.remote_raw, remote_first());
    put(&r.w.remote_raw, level_zero(0x100), &old);
    assert!(r.judge_page_sizes().is_err());
}
