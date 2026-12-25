//! An older put of a level-0 file that lands after a later process reused its id, seen by what a
//! restore then says: the file after it does not continue the WAL where the older one ended, so a
//! restore across the two is refused, never a database no commit made (docs/decisions/D718.md).

use lsr_core::{Level, RestoreError, RestoreTarget, StoreOp};

use super::*;
use crate::FaultShape;
use crate::generate::{EnvFault, HttpFault, HttpShape};

fn commit() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn apply(r: &mut Runner, ops: &[Op]) {
    for op in ops {
        r.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

/// The level-0 file of `id` is in the replica.
fn held(r: &Runner, id: u64) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| f.key.level() == Level::ZERO && f.key.range().max().get() == id)
}

/// What a restore gives.
#[derive(Debug, PartialEq, Eq)]
enum Gives {
    /// A state some commit made.
    AState,
    /// A database no commit made, with no error.
    Wrong,
    /// The refusal that names this level-0 file and the one before it.
    Seam { at: u64 },
    /// Another error.
    Refused,
}

fn gives(r: &Runner, target: RestoreTarget) -> Gives {
    match crate::history::restored_digest(&r.w.remote_raw, target).unwrap() {
        Ok((digest, _)) if r.w.history.log().find(&digest).is_empty() => Gives::Wrong,
        Ok(_) => Gives::AState,
        Err(RestoreError::File { key, fault })
            if fault.to_string().starts_with("continues the WAL at byte") =>
        {
            Gives::Seam {
                at: key.range().max().get(),
            }
        }
        Err(_) => Gives::Refused,
    }
}

fn to(id: u64) -> RestoreTarget {
    RestoreTarget::Txid(Txid::new(id).unwrap())
}

/// The put of the next id times out, staging is lost, and the next process makes that id again
/// from other changes.
fn reused() -> [Op; 6] {
    [
        Op::HttpFault(HttpFault::LandsLate(HttpShape::Put)),
        commit(),
        Op::Tick,
        Op::Tick,
        Op::EnvFault(EnvFault::WipeStaging),
        commit(),
    ]
}

fn runner(seed: u64, no_create_only: bool, ladder: Option<crate::ladder::Ladder>) -> Runner {
    let opts = Opts {
        remote_s3: true,
        no_create_only,
        ladder,
        ..Opts::default()
    };
    Runner::configured(Seed::new(seed), &opts)
}

/// A store without create-only writes: the old put replaces the new file, the newest but three.
#[test]
fn without_create_only_writes_latest_is_refused() {
    for seed in [1, 2] {
        let mut r = runner(seed, true, None);
        let mut ops = vec![
            commit(),
            Op::UntilPublished,
            Op::OtherProcessReader { begin: true },
        ];
        ops.extend(reused());
        for _ in 0..3 {
            ops.extend([commit(), Op::UntilPublished]);
        }
        apply(&mut r, &ops);
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
        apply(&mut r, &[Op::LandLate(0)]);
        assert_eq!(
            gives(&r, RestoreTarget::Latest),
            Gives::Seam { at: 3 },
            "seed {seed}"
        );
        assert_eq!(gives(&r, to(3)), Gives::Seam { at: 3 }, "seed {seed}");
        assert_eq!(gives(&r, to(1)), Gives::AState, "seed {seed}");
        apply(&mut r, &[Op::Restore]);
    }
}

/// The put of 2 is on its way, and retention has deleted the new 2 and left 3, under the merged
/// file over both and 4.
fn between_two_deletes(no_create_only: bool) -> Runner {
    let ladder =
        crate::ladder::Ladder::new(vec![2525, 26_090], 277_039, 400_000, Some(16_256), 1000);
    let mut r = runner(11778, no_create_only, ladder);
    let mut ops = vec![Op::UntilPublished, Op::Tick];
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(6000),
        commit(),
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(6000),
        Op::Tick,
        Op::Tick,
        commit(),
        Op::UntilPublished,
        Op::ClockJump(5000),
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ]);
    apply(&mut r, &ops);
    assert!(
        !held(&r, 2) && held(&r, 3),
        "retention stopped between them"
    );
    r
}

/// A store with create-only writes: the old put of 2 takes the name retention freed.
#[test]
fn after_retention_freed_the_name_a_later_id_is_refused_and_latest_is_right() {
    let mut r = between_two_deletes(false);
    apply(&mut r, &[Op::LandLate(0)]);
    assert!(held(&r, 2), "the old put took the freed name");
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
    assert_eq!(gives(&r, to(3)), Gives::Seam { at: 3 });
    assert_eq!(gives(&r, to(1)), Gives::AState);
    apply(&mut r, &[Op::Restore]);
}

/// The same, and an outside hand then deletes the merged file: `Latest` reads the old 2 and the
/// new 3, and is refused.
#[test]
fn with_the_merged_file_deleted_by_hand_latest_is_refused() {
    let mut r = between_two_deletes(false);
    apply(&mut r, &[Op::LandLate(0)]);
    let merged: Vec<FileKey> = crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .map(|f| f.key)
        .filter(|k| k.level() != Level::ZERO && k.range().max().get() >= 2)
        .collect();
    r.w.remote_delete(&merged).unwrap();
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 3 });
    apply(&mut r, &[Op::Restore]);
}

/// A restore polled across the landing can read the old file where its start read the new one. Its
/// refusal is explained by the landing, and by nothing once the landing was before it began and
/// the key is another.
#[test]
fn a_refusal_across_the_landing_is_explained_by_it() {
    let mut r = between_two_deletes(false);
    let began = r.w.remote_recorder.len();
    let seam = [2, 3].map(|id| crate::testkit::fkey(0, id, id));
    // Retention deleted the new 2 in this restore's life, and nothing else happened to it.
    assert!(!r.seam_explained(to(3), 0, seam).unwrap());
    apply(&mut r, &[Op::LandLate(0)]);
    let after = r.w.remote_recorder.len();
    let key = |id: u64| crate::testkit::fkey(0, id, id);
    let explained = |began, seam| r.seam_explained(to(3), began, seam).unwrap();
    assert!(explained(began, [key(2), key(3)]));
    assert!(explained(after, [key(2), key(3)]));
    assert!(!explained(began, [key(3), key(4)]));
    assert!(!explained(after, [key(3), key(4)]));
}

/// A restore that lives across ticks, refused at the two files while the store holds the newest
/// file short: with the newer content put back it stops on the short file, which explains the
/// refusal of these two files and of no others (docs/decisions/D733.md).
#[test]
fn a_refusal_during_ticks_is_explained_where_the_newest_file_is_short() {
    let mut r = runner(1, true, None);
    let mut ops = vec![
        commit(),
        Op::UntilPublished,
        Op::OtherProcessReader { begin: true },
    ];
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        commit(),
        Op::UntilPublished,
        Op::LandLate(0),
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 0,
            shape: FaultShape::SizeMismatch,
        },
        commit(),
        Op::Tick,
        Op::Tick,
    ]);
    apply(&mut r, &ops);
    let key = |id: u64| crate::testkit::fkey(0, id, id);
    assert_eq!(r.w.remote_faults.damaged(), [key(4)]);
    let began = r.w.remote_recorder.len();
    let explained = |seam| r.seam_explained(to(4), began, seam).unwrap();
    assert!(explained([key(2), key(3)]));
    assert!(!explained([key(3), key(4)]));
}

/// The same, with the merged file over the reused id 5 gone too: the store took it at a wrong size,
/// and the engine's one delete of it landed late (docs/decisions/D612.md).
fn no_merged_file_left() -> Runner {
    let ladder = crate::ladder::Ladder::new(
        vec![2525, 15_000],
        50_000_000,
        60_000_000,
        Some(90_000),
        1000,
    );
    let mut r = runner(7, false, ladder);
    let mut ops = vec![commit(), Op::UntilPublished, Op::Tick];
    for _ in 0..3 {
        ops.extend([commit(), Op::UntilPublished, Op::ClockJump(15_000)]);
        ops.extend(vec![Op::Tick; 3]);
    }
    ops.extend(reused());
    ops.extend([
        Op::UntilPublished,
        Op::ClockJump(5000),
        commit(),
        Op::UntilPublished,
        Op::StoreFault {
            target: Target::Remote,
            op: StoreOp::Upload,
            ahead: 1,
            shape: FaultShape::SizeMismatch,
        },
        Op::HttpFault(HttpFault::LandsLate(HttpShape::DeleteObjects)),
        commit(),
        Op::UntilPublished,
    ]);
    apply(&mut r, &ops);
    for round in 1..=150 {
        if !held(&r, 5) {
            break;
        }
        apply(&mut r, &[Op::ClockJump(1200), Op::Tick]);
        if round % 6 == 0 {
            apply(&mut r, &[commit(), Op::UntilPublished]);
        }
    }
    assert!(
        !held(&r, 5) && held(&r, 6),
        "retention stopped between them"
    );
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Refused);
    apply(&mut r, &[Op::LandLate(0), Op::LandLate(0)]);
    assert!(held(&r, 5), "the old put took the freed name");
    r
}

fn maintenance(r: &Runner) -> Option<lsr_core::Degraded> {
    r.actor.degraded(lsr_core::Task::Maintenance)
}

/// The newest transaction level 1 holds.
fn level_one_newest(r: &Runner) -> Option<u64> {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .filter(|f| Some(f.key.level()) == Level::new(1))
        .map(|f| f.key.range().max().get())
        .max()
}

/// A file above level 0 that holds the reused id 5 and is no snapshot.
fn merged_the_old_file(r: &Runner) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| {
            f.key.level() != Level::ZERO
                && !f.key.level().is_snapshot()
                && f.key.range().min().get() <= 5
                && f.key.range().max().get() >= 5
        })
}

/// Until a snapshot passes the two files, the latest state is refused and nothing reports it. Level
/// 1 already has a file past the two, and a merge starts above its level's newest file, so none
/// reads the old file: it is taken in by none, and refused by none (docs/decisions/D781.md). What
/// a merge that does read the two says is held by
/// [`with_no_merged_file_past_the_two_only_deleting_them_lets_merges_go_on`].
#[test]
fn with_the_merged_file_gone_latest_is_refused_and_no_merge_takes_the_old_file() {
    let mut r = no_merged_file_left();
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
    apply(&mut r, &[Op::Restore]);
    let mut level_one = None;
    for round in 0..20 {
        if round == 10 {
            level_one = level_one_newest(&r);
        }
        apply(&mut r, &[commit(), Op::UntilPublished]);
        for _ in 0..6 {
            apply(&mut r, &[Op::ClockJump(500), Op::Tick]);
            assert!(
                r.corrupt_input.is_none_or(|key| key.level() != Level::ZERO),
                "round {round}: a merge refused {:?}",
                r.corrupt_input
            );
            // Not before: the merged file the store took short may have been refused by a merge
            // into level 2 while it stood, and that report lasts until level 2 has run again.
            if round >= 10 {
                assert_eq!(maintenance(&r), None, "round {round}: nothing is reported");
            }
        }
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
        assert!(!merged_the_old_file(&r));
    }
    // Merges went on past the two: ten rounds are 30 s, over ten of level 1's intervals.
    let newest = level_one_newest(&r);
    assert!(
        level_one.is_some() && newest > level_one,
        "level 1 went from {level_one:?} to {newest:?}"
    );
    // The two files explain a report about the second of them, and about no sound file beside it.
    let key = |id: u64| crate::testkit::fkey(0, id, id);
    r.corrupt_input = Some(key(6));
    r.corrupt_previous = Some(key(5));
    r.judge_corrupt_report(lsr_core::Task::Maintenance).unwrap();
    (r.corrupt_input, r.corrupt_previous) = (Some(key(7)), Some(key(6)));
    r.judge_corrupt_report(lsr_core::Task::Maintenance)
        .unwrap_err();
    // Nor one that compares the replaced file with another than the next.
    (r.corrupt_input, r.corrupt_previous) = (Some(key(7)), Some(key(5)));
    r.judge_corrupt_report(lsr_core::Task::Maintenance)
        .unwrap_err();
    // Nor a report about the second file that gives another reason.
    (r.corrupt_input, r.corrupt_previous) = (Some(key(6)), None);
    r.judge_corrupt_report(lsr_core::Task::Maintenance)
        .unwrap_err();
}

fn snapshot_past(r: &Runner, id: u64) -> bool {
    crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .any(|f| f.key.level().is_snapshot() && f.key.range().max().get() >= id)
}

fn a_while(r: &mut Runner) {
    apply(r, &[commit(), Op::UntilPublished, Op::ClockJump(2_000_000)]);
    apply(r, &vec![Op::Tick; 10]);
}

/// The next snapshot makes the latest state right. No merge waits on the two files, so maintenance
/// keeps no restore point made of them, and retention deletes them in the same process once a later
/// snapshot has taken over from that one.
#[test]
fn the_next_snapshot_clears_the_refused_restore_and_retention_deletes_the_two_files() {
    let mut r = no_merged_file_left();
    for _ in 0..40 {
        if snapshot_past(&r, 6) {
            break;
        }
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
        a_while(&mut r);
    }
    assert!(snapshot_past(&r, 6));
    // Past the snapshot interval and the retention period, in one process.
    for _ in 0..70 {
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
        a_while(&mut r);
    }
    let files: Vec<_> = crate::oracle::replica_files(&r.w.remote_raw)
        .iter()
        .map(|f| f.key)
        .collect();
    assert_eq!(maintenance(&r), None, "the replica holds {files:?}");
    assert!(
        !held(&r, 5) && !held(&r, 6),
        "retention left one of the two files: {files:?}"
    );
    assert!(!merged_the_old_file(&r), "{files:?}");
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
}

/// An operator need not wait for the schedule: a stop that ends with a forced snapshot makes the
/// latest state right.
#[test]
fn a_forced_snapshot_clears_the_refused_restore_at_once() {
    let mut r = no_merged_file_left();
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 6 });
    apply(&mut r, &[Op::ShutdownWithSnapshot]);
    assert!(snapshot_past(&r, 6));
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
}

/// A store without create-only writes whose replica has no snapshot yet, with the new 2 and
/// the files after it, and the old put of 2 still on its way.
fn before_the_first_snapshot(new_wal: bool) -> Runner {
    let ladder =
        crate::ladder::Ladder::new(vec![2525, 26_090], 277_039, 400_000, Some(16_256), 1000);
    let mut r = runner(1, true, ladder);
    apply(&mut r, &[commit(), Op::UntilPublished]);
    // Move the initial [1, 1] base to level 0 (pre-v0.5.21 shape) so no level-9 snapshot
    // exists yet when the old put of 2 lands, exercising D205's merge-from-level-0 path.
    let snap = FileKey::new(
        Level::SNAPSHOT,
        lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
    );
    let l0 = FileKey::new(Level::ZERO, lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN));
    let raw = crate::world::read_all(&r.w.remote_raw, &snap).unwrap();
    // Listed with the time in its header: a restore to an instant refuses a file whose two differ.
    let header = lsr_ltx::Header::decode(raw.first_chunk().unwrap()).unwrap();
    let written = header.fields().timestamp;
    lsr_core::conformance::block_on(async {
        use lsr_core::{ObjectStore, Upload};
        r.w.remote_raw.delete(&[snap]).await.unwrap();
        let mut up =
            r.w.remote_raw
                .begin_upload(&l0, written, lsr_core::WriteMode::Replace)
                .await
                .unwrap();
        up.write(&raw).await.unwrap();
        up.commit().await.unwrap();
    });
    let mut ops = vec![Op::OtherProcessReader { begin: true }];
    ops.extend(reused());
    ops.extend([Op::UntilPublished, Op::OtherProcessReader { begin: false }]);
    if new_wal {
        ops.extend([
            Op::ClockJump(120_000),
            Op::Tick,
            Op::Tick,
            Op::OtherProcessCheckpoint(crate::sqlite::OtherProcessMode::Truncate),
        ]);
    }
    ops.extend([commit(), Op::UntilPublished, commit(), Op::UntilPublished]);
    apply(&mut r, &ops);
    r
}

/// The same once the old put replaced the new 2. The first snapshot is merged from the replica's
/// files when staging holds them no longer (docs/decisions/D205.md).
fn replaced_before_the_first_snapshot(new_wal: bool) -> Runner {
    let mut r = before_the_first_snapshot(new_wal);
    apply(&mut r, &[Op::LandLate(0)]);
    r
}

/// The level-9 file the engine published first after its staging directory was lost.
fn first_snapshot(r: &mut Runner) -> FileKey {
    apply(r, &[Op::EnvFault(EnvFault::WipeStaging)]);
    for _ in 0..10 {
        apply(
            r,
            &[
                commit(),
                Op::UntilPublished,
                Op::ClockJump(3000),
                Op::Tick,
                Op::Tick,
            ],
        );
        let files = crate::oracle::replica_files(&r.w.remote_raw);
        if let Some(file) = files
            .iter()
            .find(|f| f.key.level().is_snapshot() && f.key.range().max().get() > 1)
        {
            return file.key;
        }
    }
    panic!("no snapshot in ten rounds");
}

/// The merge meets the two files and publishes nothing, and the snapshot that follows is read
/// from the database: the old content stays out of every later file, and the latest state is
/// right again.
#[test]
fn the_first_snapshot_does_not_take_the_old_file_in() {
    let mut r = replaced_before_the_first_snapshot(false);
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 3 });
    let snapshot = first_snapshot(&mut r);
    let reached = RestoreTarget::Txid(snapshot.range().max());
    assert_eq!(gives(&r, reached), Gives::AState);
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
}

/// Where the file after the old one starts a WAL generation, nothing shows the replacement: the
/// first snapshot takes the old content in, and stays wrong after retention deletes the old file.
/// This is the limit docs/decisions/D718.md records; a change that closes it changes this test.
#[test]
fn where_the_next_file_starts_a_wal_the_first_snapshot_takes_the_old_file_in() {
    let mut r = replaced_before_the_first_snapshot(true);
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Wrong);
    let snapshot = first_snapshot(&mut r);
    let reached = RestoreTarget::Txid(snapshot.range().max());
    assert_eq!(gives(&r, reached), Gives::Wrong);
}

/// The old put lands after a sound snapshot of everything. The latest state and a restore to any
/// later instant start from the snapshot and are right. A restore to the snapshot's own created-at
/// time may not use it and gives a database no commit made, which the judges take for the limit
/// docs/decisions/D782.md records.
#[test]
fn a_snapshot_before_the_landing_leaves_the_instants_up_to_its_own_wrong() {
    let mut r = before_the_first_snapshot(true);
    apply(&mut r, &[Op::ClockJump(1000), Op::ShutdownWithSnapshot]);
    // The engine's own checkpoints commit too, so the snapshot ends where the replica does.
    let files = crate::oracle::replica_files(&r.w.remote_raw);
    let newest = files.iter().map(|f| f.key.range().max()).max();
    let snapshots: Vec<_> = files
        .iter()
        .filter(|f| f.key.level().is_snapshot())
        .collect();
    let [snapshot] = snapshots.as_slice() else {
        panic!(
            "one snapshot, from the stop: {:?}, of {files:?}",
            r.report.final_snapshots
        );
    };
    assert_eq!(Some(snapshot.key.range().max()), newest, "{files:?}");
    let taken = snapshot.created_at().unwrap().at();
    let after = lsr_ltx::Timestamp::from_unix_millis(taken.unix_millis() + 1);
    assert_eq!(gives(&r, RestoreTarget::AsOf(taken)), Gives::AState);
    apply(&mut r, &[Op::LandLate(0)]);
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
    assert_eq!(gives(&r, RestoreTarget::AsOf(after)), Gives::AState);
    assert_eq!(gives(&r, RestoreTarget::AsOf(taken)), Gives::Wrong);
    apply(&mut r, &[Op::Restore]);
}

/// Without create-only writes the old put can land before level 1 has merged the id. Level 1 then
/// has no file past the two, every merge starts at them, and retention keeps what level 1 lacks:
/// snapshots and restarts change nothing. Deleting the two files does. The latest state is right
/// all along.
#[test]
fn with_no_merged_file_past_the_two_only_deleting_them_lets_merges_go_on() {
    let ladder =
        crate::ladder::Ladder::new(vec![2525, 26_090], 277_039, 400_000, Some(16_256), 1000);
    let mut r = runner(1, true, ladder);
    let round = |r: &mut Runner, jump: i64, times: u32| {
        for _ in 0..times {
            apply(r, &[commit(), Op::UntilPublished, Op::ClockJump(jump)]);
            // Enough ticks for the levels, then a snapshot, then retention.
            apply(r, &vec![Op::Tick; 12]);
        }
    };
    apply(&mut r, &[commit(), Op::UntilPublished, Op::Tick]);
    round(&mut r, 6000, 4);
    apply(&mut r, &[Op::OtherProcessReader { begin: true }]);
    apply(&mut r, &reused());
    apply(
        &mut r,
        &[
            Op::UntilPublished,
            commit(),
            Op::UntilPublished,
            Op::Restart,
            Op::LandLate(0),
            Op::OtherProcessReader { begin: false },
        ],
    );
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 7 });
    // Each stretch is past the snapshot interval and the retention period.
    for _ in 0..2 {
        round(&mut r, 100_000, 10);
        assert!(snapshot_past(&r, 7));
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
        assert!(maintenance(&r).is_some() && held(&r, 6) && held(&r, 7));
        apply(&mut r, &[Op::Restart]);
    }
    round(&mut r, 100_000, 10);
    assert!(maintenance(&r).is_some() && held(&r, 6) && held(&r, 7));
    let two = [6, 7].map(|id| crate::testkit::fkey(0, id, id));
    // The same process goes on: no restart is needed once the two are gone.
    r.w.remote_delete(&two).unwrap();
    // The refused merge is tried again one level-1 interval (2525 ms) after its last try, on a
    // whole listing. Two rounds are 12 s and 24 ticks: room for the merge, and far less than the
    // 15 minutes after which a whole listing comes anyway.
    round(&mut r, 6000, 2);
    assert_eq!(maintenance(&r), None, "the report ends without a restart");
    let newest = level_one_newest(&r);
    assert!(newest > Some(7), "level 1 ends at {newest:?}");
    for _ in 0..20 {
        round(&mut r, 100_000, 5);
        if !held(&r, 8) {
            break;
        }
    }
    assert_eq!(maintenance(&r), None);
    assert!(!held(&r, 8), "retention deletes level 0 again");
    assert_eq!(gives(&r, RestoreTarget::Latest), Gives::AState);
    apply(&mut r, &[Op::Restore]);
}

/// A bucket rollback takes the newer file of an id, the old put lands under the name that frees,
/// and the file staged on the newer one goes up: `Latest` is refused, with create-only writes
/// too. The judge still knows the content the rollback took (docs/decisions/D718.md, D724.md).
/// A state another writer's file makes wrong past the two is judged as that writer's.
#[test]
fn after_a_rollback_freed_the_name_latest_is_refused() {
    for foreign in [None, Some(false), Some(true)] {
        let mut r = runner(1, false, None);
        apply(
            &mut r,
            &[
                commit(),
                Op::UntilPublished,
                Op::OtherProcessReader { begin: true },
            ],
        );
        apply(&mut r, &reused());
        apply(
            &mut r,
            &[
                Op::UntilPublished,
                commit(),
                Op::Remote(crate::generate::RemoteOp::RollBack),
                Op::LandLate(0),
                Op::UntilPublished,
            ],
        );
        assert_eq!(gives(&r, RestoreTarget::Latest), Gives::Seam { at: 3 });
        if let Some(known) = foreign {
            let bytes = crate::testkit::ltx(4, 4, 1, 99, None);
            crate::testkit::put(&r.w.remote_raw, 0, 4, 4, &bytes);
            if known {
                r.w.taint
                    .put(lsr_ltx::TxidRange::single(Txid::new(4).unwrap()));
            }
        }
        let judged = r.apply(&Op::Restore);
        assert_eq!(judged.is_ok(), foreign != Some(false), "{judged:?}");
    }
}
