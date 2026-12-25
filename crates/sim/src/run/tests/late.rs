//! What requests that land late excuse, and for how long.

use lsr_core::{ObjectStore, Upload};

use super::*;

fn commit_op() -> Op {
    Op::Commit {
        pages: 1,
        grow: false,
    }
}

fn s3_runner(opts: Opts) -> Runner {
    let opts = Opts {
        remote_s3: true,
        ..opts
    };
    let mut runner = Runner::configured(Seed::new(1), &opts);
    apply_all(&mut runner, &[commit_op(), Op::Settle]);
    runner
}

fn apply_all(runner: &mut Runner, ops: &[Op]) {
    for op in ops {
        runner.apply(op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
}

fn wire(runner: &Runner) -> crate::remote::Wire {
    std::sync::Arc::clone(runner.w.remote_raw.wire().unwrap())
}

/// The bucket joined an upload from another number of parts and published it. On a bucket without
/// create-only writes the retry would replace it, so the engine reads it before any other write
/// of it (docs/decisions/D377.md).
#[test]
fn an_upload_joined_from_another_number_of_parts_is_read_before_it_is_written_again() {
    use lsr_store_s3::{Fault, Shape};
    let mut runner = s3_runner(Opts {
        remote_parts: crate::remote::Parts::new(64, 1),
        no_create_only: true,
        allow_stop: true,
        ..Opts::default()
    });
    // The first create-only refusal is behind it: every upload replaces from here.
    apply_all(&mut runner, &[commit_op(), Op::UntilPublished]);
    let wire = wire(&runner);
    wire.push(Fault::WrongPartCount {
        on: Shape::Complete,
    });
    let from = wire.request_count();
    apply_all(&mut runner, &[commit_op()]);
    for _ in 0..40 {
        apply_all(&mut runner, &[Op::Tick, Op::ClockJump(1_000)]);
    }
    assert_eq!(wire.pending(), 0, "the fault fired");
    let sent = wire.requests_from(from);
    let first = sent
        .iter()
        .position(|r| r.shape == Some(Shape::Complete))
        .unwrap();
    let path = &sent[first].path;
    let next = sent[first + 1..]
        .iter()
        .find(|r| r.path == *path)
        .unwrap_or_else(|| panic!("nothing more was sent for {path}"));
    assert_eq!(next.shape, Some(Shape::Get), "{path}");
}

/// A level-0 object a size mismatch left short is damage until its key is written again, also by
/// a request that lands late. After that a restore it stops is a failure.
#[test]
fn a_short_object_written_again_excuses_no_later_restore() {
    for late in [false, true] {
        let mut runner = s3_runner(Opts::default());
        let short = Op::StoreFault {
            target: crate::Target::Remote,
            op: lsr_core::StoreOp::Upload,
            ahead: 0,
            shape: crate::FaultShape::SizeMismatch,
        };
        apply_all(&mut runner, &[short, commit_op(), Op::Tick, Op::Tick]);
        let [key] = runner.w.remote_faults.damaged()[..] else {
            panic!("the upload was left short");
        };
        apply_all(&mut runner, &[Op::Restore]);
        if late {
            // The bucket refuses the create-only retry; the replace after it lands late.
            wire(&runner).push(lsr_store_s3::Fault::Pass {
                on: lsr_store_s3::Shape::Put,
            });
            let put = crate::generate::HttpShape::Put;
            let lands_late = crate::generate::HttpFault::LandsLate(put);
            apply_all(&mut runner, &[Op::HttpFault(lands_late)]);
            for _ in 0..40 {
                if wire(&runner).late() > 0 {
                    break;
                }
                apply_all(&mut runner, &[Op::Tick, Op::ClockJump(1_000)]);
            }
            assert_eq!(runner.w.remote_faults.damaged(), vec![key], "not landed");
            apply_all(&mut runner, &[Op::LandLate(0)]);
        } else {
            apply_all(&mut runner, &[Op::UntilPublished]);
        }
        assert!(runner.w.remote_faults.damaged().is_empty(), "late {late}");
        assert_eq!(runner.w.remote_faults.dealt(), vec![key]);
        apply_all(&mut runner, &[Op::Restore]);
        cut(&runner, &key);
        runner.apply(&Op::Restore).unwrap_err();
    }
}

/// Damage no fault of the run explains: two bytes off the end, one more than the fault takes.
fn cut(runner: &Runner, key: &lsr_core::FileKey) {
    lsr_core::conformance::block_on(async {
        let len = lsr_core::ReadLen::new(lsr_core::ReadLen::MAX_RAW).unwrap();
        let raw = &runner.w.remote_raw;
        let mut bytes = raw.read(key, 0, len).await.unwrap();
        bytes.truncate(bytes.len().saturating_sub(2));
        let at = Timestamp::from_unix_millis(1);
        let mut up = raw
            .begin_upload(key, at, lsr_core::WriteMode::Replace)
            .await
            .unwrap();
        up.write(&bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

/// A level-0 replace sent straight through the store, as the running process's own.
fn replace_sent_late(runner: &Runner) {
    use lsr_store_s3::{Fault, Shape};
    wire(runner).push(Fault::LandsLate { on: Shape::Put });
    lsr_core::conformance::block_on(async {
        let at = Timestamp::from_unix_millis(1);
        let remote = &runner.w.remote;
        let mut up = remote
            .begin_upload(&staged_key(9), at, lsr_core::WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"a replace").await.unwrap();
        up.commit().await.unwrap_err();
    });
    assert_eq!(wire(runner).late(), 1);
}

/// A process's report excuses its own late replaces only: one the next process sends before it
/// has reported anything fails when it lands, and one the reporting process sent does not.
#[test]
fn a_report_before_a_restart_excuses_no_replace_sent_after_it() {
    let reported = || {
        let mut runner = s3_runner(Opts {
            no_create_only: true,
            allow_stop: true,
            ..Opts::default()
        });
        apply_all(&mut runner, &[commit_op(), Op::Settle]);
        assert!(runner.actor.degraded(Task::Upload).is_some());
        runner
    };
    let mut runner = reported();
    replace_sent_late(&runner);
    apply_all(&mut runner, &[Op::Restart]);
    runner.land_late(0).unwrap();

    let mut runner = reported();
    apply_all(&mut runner, &[Op::Restart]);
    replace_sent_late(&runner);
    runner.judge_unguarded().unwrap();
    let failed = runner.land_late(0).unwrap_err();
    assert!(
        matches!(failed, Violation::UnguardedReplace { .. }),
        "{failed}"
    );
}

/// A part sent before its upload ended may arrive after it. One sent after the end is the
/// client's fault, also when it is kept to land late.
#[test]
fn a_late_part_is_judged_by_when_it_was_sent() {
    use lsr_store_s3::{
        BucketName, Endpoint, Fault, Prefix, RequestBuilder, S3Config, S3Credentials, SecretString,
        Shape, Transport, parse_create,
    };
    let config = S3Config::new(
        Endpoint::new("http://sim.invalid:9000").unwrap(),
        BucketName::new("sim").unwrap(),
        Prefix::new("db").unwrap(),
    );
    let credentials = S3Credentials::new("SIMKEY".to_owned(), SecretString::new("sim".to_owned()));
    let build = RequestBuilder::new(&config, &credentials).unwrap();
    let now = Timestamp::from_unix_millis(1_700_000_000_000);
    for after_the_end in [false, true] {
        let mut runner = s3_runner(Opts {
            remote_parts: crate::remote::Parts::new(64, 1),
            ..Opts::default()
        });
        let (wire, key) = (wire(&runner), staged_key(9));
        let create = build.create_multipart(now, &key, now).unwrap();
        let id =
            parse_create(&lsr_core::conformance::block_on(wire.send(create)).unwrap()).unwrap();
        let one = lsr_core::PartNumber::new(1).unwrap();
        let part = || build.upload_part(now, &key, &id, one, vec![7; 64]).unwrap();
        let etag = lsr_core::conformance::block_on(wire.send(part()))
            .unwrap()
            .header("etag")
            .unwrap()
            .to_owned();
        let late = || {
            let on = Shape::UploadPart;
            wire.push(Fault::LandsLate { on });
            lsr_core::conformance::block_on(wire.send(part())).unwrap_err();
        };
        if !after_the_end {
            late();
        }
        let complete = build.complete_multipart(now, &key, &id, &[etag]).unwrap();
        assert_eq!(
            lsr_core::conformance::block_on(wire.send(complete))
                .unwrap()
                .status(),
            200
        );
        if after_the_end {
            late();
        }
        runner.apply(&Op::LandLate(0)).unwrap();
        let judged = runner.judge_parts();
        if after_the_end {
            assert!(
                matches!(judged, Err(Violation::PartAfterTheEnd { parts: 1 })),
                "{judged:?}"
            );
        } else {
            judged.unwrap();
        }
    }
}

/// Retention's deletes of level-0 files, level-1 files and snapshots arrive a second time, after
/// many more commits, compactions and snapshots. The engine wrote none of those keys again, so
/// they remove nothing.
#[test]
fn a_retention_delete_that_lands_late_removes_nothing() {
    let ladder =
        crate::ladder::Ladder::new(vec![2_000, 10_000], 40_000, 40_000, Some(5_000), 1_000);
    let mut runner = s3_runner(Opts {
        ladder: Some(ladder.unwrap()),
        ..Opts::default()
    });
    let on = lsr_store_s3::Shape::DeleteObjects;
    let taken = |runner: &Runner| -> Vec<Vec<lsr_core::FileKey>> {
        let events = runner.w.remote_recorder.events();
        let deletes = events.into_iter().filter_map(|event| match event {
            crate::store::RecorderEvent::Delete { keys, .. } => Some(keys),
            crate::store::RecorderEvent::Put { .. } => None,
        });
        deletes.collect()
    };
    // Each delete the bucket takes follows one that is still on its way.
    for _ in 0..25 {
        apply_all(&mut runner, &[commit_op()]);
        for _ in 0..30 {
            if wire(&runner).pending() == 0 && taken(&runner).len() >= wire(&runner).late() {
                wire(&runner).push(lsr_store_s3::Fault::LandsLate { on });
            }
            apply_all(&mut runner, &[Op::ClockJump(1_000), Op::Tick]);
        }
    }
    let late = wire(&runner).late();
    assert!(
        late >= taken(&runner).len(),
        "a delete went with no late copy"
    );
    assert!(late > 5, "only {late} deletes to land");
    let held = |runner: &Runner| -> Vec<_> {
        let stored = runner.w.remote_raw.stored();
        stored.iter().map(|info| (info.key, info.size)).collect()
    };
    let before = held(&runner);
    for level in [0, 1, 9] {
        let named = taken(&runner).concat();
        assert!(
            named.iter().any(|key| key.level().get() == level),
            "no delete at level {level}"
        );
    }
    for _ in 0..late {
        assert!(runner.land_late(0).unwrap());
    }
    assert_eq!(before, held(&runner));
    apply_all(&mut runner, &[Op::Restore]);
}

/// A file put straight through the replica store, as the running process's own.
fn put_file(runner: &Runner, key: lsr_core::FileKey) {
    lsr_core::conformance::block_on(async {
        let at = Timestamp::from_unix_millis(1);
        let mode = lsr_core::WriteMode::New;
        let mut up = runner.w.remote.begin_upload(&key, at, mode).await.unwrap();
        up.write(b"a file").await.unwrap();
        up.commit().await.unwrap();
    });
}

fn level_key(level: u8, min: u64, max: u64) -> lsr_core::FileKey {
    let range = lsr_ltx::TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap());
    lsr_core::FileKey::new(lsr_core::Level::new(level).unwrap(), range.unwrap())
}

/// A compaction output kept to land late is judged against the replica its process planned
/// from. Level 8 holds 1-1, 2-2 and 3-3 when 4-5 is sent; retention then removes 2-2 and 3-3,
/// and 4-5 lands beside 1-1 with level 7's 2-2 between them. No plan made that hole, so the run
/// goes on. When 2-2 and 3-3 were never there, the plan made it, and landing late excuses
/// nothing.
#[test]
fn a_late_compaction_output_is_judged_by_the_level_it_was_planned_from() {
    use lsr_store_s3::{Fault, Shape};
    for rebuilt in [true, false] {
        let mut runner = s3_runner(Opts::default());
        let (late, hole_side) = (level_key(8, 4, 5), level_key(8, 1, 1));
        let middle = [level_key(8, 2, 2), level_key(8, 3, 3)];
        put_file(&runner, level_key(7, 2, 2));
        put_file(&runner, hole_side);
        if rebuilt {
            middle.iter().for_each(|key| put_file(&runner, *key));
        }
        runner.judge_puts().unwrap();
        wire(&runner).push(Fault::LandsLate { on: Shape::Put });
        lsr_core::conformance::block_on(async {
            let at = Timestamp::from_unix_millis(1);
            let mode = lsr_core::WriteMode::New;
            let mut up = runner.w.remote.begin_upload(&late, at, mode).await.unwrap();
            up.write(b"a late file").await.unwrap();
            up.commit().await.unwrap_err();
        });
        runner.note_late_sent();
        if rebuilt {
            lsr_core::conformance::block_on(runner.w.remote.delete(&middle)).unwrap();
        }
        assert!(runner.land_late(0).unwrap());
        let now = crate::oracle::judge_level_put(
            &runner.w.remote_recorder.events(),
            &runner.w.remote_raw.stored(),
            runner.w.remote_recorder.events().last().unwrap(),
        );
        assert!(matches!(now, Err(Violation::LevelHole { .. })), "{now:?}");
        let judged = runner.judge_puts();
        if rebuilt {
            judged.unwrap();
        } else {
            assert!(
                matches!(judged, Err(Violation::LevelHole { .. })),
                "{judged:?}"
            );
        }
    }
}

/// Process 1's upload of 0000/1-1 is kept to land late. Staging is wiped and process 1 dies;
/// process 2 boots with nothing staged and stages its own 1-1, then process 1's upload lands.
/// Nothing process 2 can read tells that object from another writer's, so its stop for another
/// writer is expected. A late upload of the running process's own excuses no such stop.
#[test]
fn a_stop_over_an_earlier_process_late_upload_is_expected() {
    use lsr_store_s3::{Fault, Shape};
    for earlier in [true, false] {
        let mut runner = Runner::configured(
            Seed::new(1),
            &Opts {
                remote_s3: true,
                ..Opts::default()
            },
        );
        let wire = wire(&runner);
        let late = || wire.push(Fault::LandsLate { on: Shape::Put });
        apply_all(&mut runner, &[Op::Tick]);
        if earlier {
            late();
            apply_all(&mut runner, &[commit_op(), Op::Tick, Op::Tick]);
        }
        let wipe = [Op::Meta(MetaOp::DeleteAll), Op::Crash(CrashKind::Process)];
        apply_all(&mut runner, &wipe);
        apply_all(&mut runner, &[Op::Tick]);
        assert_eq!(
            runner.staging_lost_at,
            Some(runner.processes),
            "process 2 booted with nothing staged"
        );
        if !earlier {
            late();
            apply_all(&mut runner, &[commit_op(), Op::Tick, Op::Tick]);
        }
        assert_eq!(wire.late(), 1);
        assert!(runner.land_late(0).unwrap());
        if earlier {
            let stop = (0..20).find_map(|_| match runner.step(None).unwrap().0 {
                Step::Stopped(cause) => Some(cause),
                Step::Ran | Step::Degraded(_) | Step::Drained(_) | Step::Crashed => None,
            });
            assert_eq!(stop, Some(StopCause::OtherWriter));
        }
        assert_eq!(runner.stop_expected(StopCause::OtherWriter), earlier);
    }
}

/// As [`a_stop_over_an_earlier_process_late_upload_is_expected`], with one more restart: process
/// 2 boots with nothing staged and stages its own 1-1, then dies before it uploads it. Process 3
/// boots from that staging, so its boot says nothing was lost, yet it holds no copy of process
/// 1's upload either. When that upload lands, process 3's stop for another writer is expected.
#[test]
fn a_stop_over_a_late_upload_older_than_the_staging_the_process_booted_from_is_expected() {
    use lsr_store_s3::{Fault, Shape};
    let mut runner = Runner::configured(
        Seed::new(1),
        &Opts {
            remote_s3: true,
            ..Opts::default()
        },
    );
    let wire = wire(&runner);
    apply_all(&mut runner, &[Op::Tick]);
    wire.push(Fault::LandsLate { on: Shape::Put });
    apply_all(&mut runner, &[commit_op(), Op::Tick, Op::Tick]);
    let wipe = [Op::Meta(MetaOp::DeleteAll), Op::Crash(CrashKind::Process)];
    apply_all(&mut runner, &wipe);
    apply_all(&mut runner, &[Op::Tick]);
    let lost = runner.staging_lost_at;
    assert_eq!(
        lost,
        Some(runner.processes),
        "process 2 booted with nothing staged"
    );
    // Process 2 stages its snapshot, and dies before it uploads it.
    apply_all(&mut runner, &[Op::Tick]);
    assert!(
        runner.w.remote_raw.stored().is_empty(),
        "process 2 uploaded nothing"
    );
    apply_all(&mut runner, &[Op::Crash(CrashKind::Process), Op::Tick]);
    assert_eq!(
        runner.staging_lost_at, lost,
        "process 3 booted from process 2's staging"
    );
    assert!(runner.processes > lost.unwrap());
    assert_eq!(wire.late(), 1);
    assert!(runner.land_late(0).unwrap());
    let stop = (0..20).find_map(|_| match runner.step(None).unwrap().0 {
        Step::Stopped(cause) => Some(cause),
        Step::Ran | Step::Degraded(_) | Step::Drained(_) | Step::Crashed => None,
    });
    assert_eq!(stop, Some(StopCause::OtherWriter));
    assert!(runner.stop_expected(StopCause::OtherWriter));
}

/// A delete that lands late after its key was put again takes the new copy. When the engine
/// distrusted the key (here a commit the store reported failed) before the delete was sent, that is the loss
/// `docs/decisions/D388.md` accepts: the key's transactions no other file covers are lost, so a
/// restore that needs them may refuse. A key distrusted only after the send, or never, is judged
/// in full: nothing is lost.
#[test]
fn a_late_delete_loses_only_a_key_distrusted_before_it_was_sent_and_put_again() {
    use lsr_store_s3::{Fault, Shape};
    for (before, after) in [(true, false), (false, true), (false, false)] {
        let mut runner = s3_runner(Opts::default());
        let key = level_key(1, 900, 901);
        put_file(&runner, key);
        if before {
            runner.w.remote_recorder.note_rejected(key);
        }
        wire(&runner).push(Fault::LandsLate {
            on: Shape::DeleteObjects,
        });
        lsr_core::conformance::block_on(runner.w.remote.delete(&[key])).unwrap_err();
        runner.note_late_sent();
        if after {
            runner.w.remote_recorder.note_rejected(key);
        }
        lsr_core::conformance::block_on(runner.w.remote.delete(&[key])).unwrap();
        put_file(&runner, key);
        assert!(runner.land_late(0).unwrap());
        assert!(runner.w.remote_raw.stored().iter().all(|f| f.key != key));
        let lost: Vec<u64> = runner.w.lost.iter().map(|txid| txid.get()).collect();
        let took = runner.report.reach.get("late_delete.took_a_rewritten_key");
        if before {
            assert_eq!((lost, took), (vec![900, 901], 1));
        } else {
            assert_eq!(
                (lost, took),
                (vec![], 0),
                "distrusted after the send: {after}"
            );
        }
    }
}

/// A delete that lands late takes the copy of a snapshot the engine distrusted before the delete
/// was sent and wrote again, after retention took the level-0 files it covered. The replica then
/// holds nothing for those transactions, and a restore finds no latest state: the judge accepts
/// that as the loss `docs/decisions/D388.md` accepts, because the store's own record shows the key
/// distrusted and put again. A key never distrusted is no loss, and the same restore is a
/// violation (`latest is None but 1 was acknowledged`).
#[test]
fn a_restore_after_a_late_delete_of_a_rewritten_key_is_judged_by_the_loss() {
    use lsr_store_s3::{Fault, Shape};
    for distrusted in [true, false] {
        let mut runner = s3_runner(Opts::default());
        let held = runner.w.remote_raw.stored();
        let key = held
            .iter()
            .find(|f| f.key.level().get() == 9)
            .expect("the replica holds a snapshot")
            .key;
        let covered: Vec<_> = (held.iter().map(|f| f.key))
            .filter(|k| k.level().get() == 0)
            .collect();
        let bytes = crate::world::read_all(&runner.w.remote, &key).unwrap();
        if distrusted {
            runner.w.remote_recorder.note_rejected(key);
        }
        wire(&runner).push(Fault::LandsLate {
            on: Shape::DeleteObjects,
        });
        lsr_core::conformance::block_on(runner.w.remote.delete(&[key])).unwrap_err();
        runner.note_late_sent();
        lsr_core::conformance::block_on(async {
            runner.w.remote.delete(&[key]).await.unwrap();
            let at = Timestamp::from_unix_millis(1_700_000_000_000);
            let mut up = runner
                .w
                .remote
                .begin_upload(&key, at, lsr_core::WriteMode::New)
                .await
                .unwrap();
            up.write(&bytes).await.unwrap();
            up.commit().await.unwrap();
            runner.w.remote.delete(&covered).await.unwrap();
        });
        assert!(runner.land_late(0).unwrap());
        let lost: Vec<u64> = runner.w.lost.iter().map(|txid| txid.get()).collect();
        let restored = runner.apply(&Op::Restore);
        if distrusted {
            assert_eq!(lost, vec![1]);
            restored.unwrap_or_else(|v| panic!("{v}"));
        } else {
            assert!(lost.is_empty());
            let violation = restored.unwrap_err().to_string();
            assert!(violation.contains("was acknowledged"), "{violation}");
        }
    }
}

/// Drains, and leaves a snapshot of the newest transaction, put once. Settling can carry the clock
/// into the next snapshot window, and the engine then took one already: a drain asked for a
/// snapshot would write that key again under a later time, which the judge of keys written once
/// refuses.
fn end_with_snapshot(runner: &mut Runner) {
    let held = runner.w.remote_raw.stored();
    let newest = held.iter().map(|file| file.key.range().max()).max();
    let taken = (held.iter())
        .any(|file| file.key.level().is_snapshot() && Some(file.key.range().max()) == newest);
    let drain = if taken {
        Op::Shutdown
    } else {
        Op::ShutdownWithSnapshot
    };
    apply_all(runner, &[drain]);
    let mut put: Vec<_> = (runner.w.remote_recorder.events().iter())
        .filter_map(|event| match event {
            crate::RecorderEvent::Put { key, .. } => Some(*key),
            crate::RecorderEvent::Delete { .. } => None,
        })
        .filter(|key| key.level().is_snapshot())
        .collect();
    let puts = put.len();
    put.sort_unstable();
    put.dedup();
    assert_eq!(put.len(), puts, "a snapshot was put twice: {put:?}");
}

/// Two snapshots on the replica, the first and one taken after a second commit of `pages` pages:
/// the older and the newer, with the newer's bytes.
fn two_snapshots(pages: u8) -> (Runner, [lsr_core::FileKey; 2], Vec<u8>) {
    let mut runner = s3_runner(Opts::default());
    let second = Op::Commit { pages, grow: true };
    apply_all(&mut runner, &[second, Op::Settle]);
    end_with_snapshot(&mut runner);
    let held: Vec<_> = (runner.w.remote_raw.stored().iter())
        .map(|file| file.key)
        .filter(|key| key.level().is_snapshot())
        .collect();
    let [older, newer] = held[..] else {
        panic!("not two snapshots: {held:?}");
    };
    assert!(older.range().max() < newer.range().max(), "{held:?}");
    let bytes = crate::world::read_all(&runner.w.remote, &newer).unwrap();
    (runner, [older, newer], bytes)
}

fn put_bytes(store: &impl ObjectStore, key: lsr_core::FileKey, bytes: &[u8]) {
    put_bytes_at(
        store,
        key,
        bytes,
        Timestamp::from_unix_millis(1_700_000_000_000),
    );
}

fn put_bytes_at(store: &impl ObjectStore, key: lsr_core::FileKey, bytes: &[u8], at: Timestamp) {
    lsr_core::conformance::block_on(async {
        let mode = lsr_core::WriteMode::New;
        let mut up = store.begin_upload(&key, at, mode).await.unwrap();
        up.write(bytes).await.unwrap();
        up.commit().await.unwrap();
    });
}

/// The running engine's delete of `key`, whose answer is lost: it is held to land late.
fn delete_held(runner: &mut Runner, key: lsr_core::FileKey) {
    request_held(runner, &[key]);
}

/// [`delete_held`] for one request that names several keys.
fn request_held(runner: &mut Runner, keys: &[lsr_core::FileKey]) {
    tick_begins(runner);
    delete_unanswered(runner, keys);
    runner.note_late_sent();
}

/// What the recorder holds from here on is one tick's, until the next request is noted.
fn tick_begins(runner: &mut Runner) {
    runner.unguarded_seen = runner.w.remote_recorder.len();
}

fn delete_unanswered(runner: &Runner, keys: &[lsr_core::FileKey]) {
    wire(runner).push(lsr_store_s3::Fault::LandsLate {
        on: lsr_store_s3::Shape::DeleteObjects,
    });
    lsr_core::conformance::block_on(runner.w.remote.delete(keys)).unwrap_err();
}

/// The newer snapshot is deleted, with the answer lost, and written again; `distrusted`: the
/// store had reported it wrong before.
fn write_newer_again(
    runner: &mut Runner,
    newer: lsr_core::FileKey,
    bytes: &[u8],
    distrusted: bool,
) {
    if distrusted {
        runner.w.remote_recorder.note_rejected(newer);
    }
    delete_held(runner, newer);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[newer])).unwrap();
    put_bytes(&runner.w.remote, newer, bytes);
}

fn refused_with_no_snapshot(runner: &mut Runner) {
    let violation = runner.apply(&Op::Restore).unwrap_err().to_string();
    assert!(
        violation.contains("restoring Latest was refused: NoSnapshot"),
        "{violation}"
    );
}

/// The loss `docs/decisions/D388.md` accepts, with the two late deletes landing the other way
/// round. A rejected snapshot is written again, and retention then deletes the older one; both
/// deletes are held. The old delete of the rewritten snapshot lands first, while the older one
/// still covers its transactions; the older one's lands next, and no snapshot is left.
#[test]
fn a_late_retention_delete_after_a_rewritten_snapshot_was_lost_is_judged_by_the_same_loss() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    write_newer_again(&mut runner, newer, &bytes, true);
    delete_held(&mut runner, older);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    runner
        .apply(&Op::Restore)
        .unwrap_or_else(|violation| panic!("{violation}"));
    let reach = &runner.report.reach;
    assert_eq!(reach.get("late_delete.took_a_rewritten_key"), 1);
    assert_eq!(reach.get("late_delete.took_a_file_under_one"), 1);
    assert_eq!(runner.w.lost.first(), Some(&Txid::MIN));
}

/// Retention's delete was sent before the good copy was written: nothing sound stood above the
/// older snapshot then, so its loss is not the accepted one.
#[test]
fn a_retention_delete_sent_before_the_snapshot_was_rewritten_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    delete_held(&mut runner, older);
    write_newer_again(&mut runner, newer, &bytes, true);
    // The rewritten snapshot's delete lands first.
    assert!(runner.land_late(1).unwrap());
    assert!(runner.land_late(0).unwrap());
    refused_with_no_snapshot(&mut runner);
}

/// The snapshot written again was rejected too. Nothing sound stood above the older snapshot when
/// retention deleted it, as in the wait before the first retry, so its loss is not the accepted one.
#[test]
fn a_retention_delete_under_a_rewritten_snapshot_rejected_again_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    write_newer_again(&mut runner, newer, &bytes, true);
    runner.w.remote_recorder.doubt_newest_put(&newer);
    delete_held(&mut runner, older);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    refused_with_no_snapshot(&mut runner);
}

/// One tick deletes the older snapshot and then writes the newer one again: the delete was sent
/// before the good copy was there, though the tick ended with it.
#[test]
fn a_retention_delete_sent_before_the_rewrite_in_one_tick_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    runner.w.remote_recorder.note_rejected(newer);
    delete_held(&mut runner, newer);
    tick_begins(&mut runner);
    delete_unanswered(&runner, &[older]);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[newer])).unwrap();
    put_bytes(&runner.w.remote, newer, &bytes);
    runner.note_late_sent();
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    refused_with_no_snapshot(&mut runner);
}

/// An engine that writes a key again after retention deleted it, while that delete may still land,
/// loses it by its own mistake: the accepted loss does not cover it.
#[test]
fn a_retention_deleted_snapshot_written_again_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    let older_bytes = crate::world::read_all(&runner.w.remote, &older).unwrap();
    write_newer_again(&mut runner, newer, &bytes, true);
    delete_held(&mut runner, older);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[older])).unwrap();
    put_bytes(&runner.w.remote, older, &older_bytes);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    refused_with_no_snapshot(&mut runner);
}

/// A late delete of a file that ends above the lost copy was never covered by it, so its
/// transactions are judged in full.
#[test]
fn a_late_delete_of_a_file_above_the_lost_snapshot_loses_nothing() {
    let (mut runner, [_, newer], bytes) = two_snapshots(1);
    let above = level_key(1, 900, 901);
    put_file(&runner, above);
    write_newer_again(&mut runner, newer, &bytes, true);
    delete_held(&mut runner, above);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    let reach = &runner.report.reach;
    assert_eq!(reach.get("late_delete.took_a_rewritten_key"), 1);
    assert_eq!(reach.get("late_delete.took_a_file_under_one"), 0);
    assert!(!runner.w.lost.contains(&above.range().min()));
}

/// Once a file covers the lost copy's transactions again, the accepted loss is over: an engine
/// that then deletes that file is not excused by a delete still held from before.
#[test]
fn a_late_retention_delete_after_the_snapshot_came_back_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    write_newer_again(&mut runner, newer, &bytes, true);
    delete_held(&mut runner, older);
    assert!(runner.land_late(0).unwrap());
    put_bytes(&runner.w.remote, newer, &bytes);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[newer])).unwrap();
    assert!(runner.land_late(0).unwrap());
    refused_with_no_snapshot(&mut runner);
}

/// An engine that deletes its last snapshot after the rewritten one was gone chose to: the
/// accepted loss does not excuse it, even when that delete lands late too.
#[test]
fn a_delete_of_the_last_snapshot_sent_after_the_loss_is_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    write_newer_again(&mut runner, newer, &bytes, true);
    assert!(runner.land_late(0).unwrap());
    delete_held(&mut runner, older);
    assert!(runner.land_late(0).unwrap());
    refused_with_no_snapshot(&mut runner);
}

/// The same two late deletes, but the store never reported the rewritten snapshot wrong: the
/// engine had no reason to delete it, so nothing excuses the loss.
#[test]
fn two_late_deletes_of_snapshots_never_distrusted_are_not_excused() {
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    write_newer_again(&mut runner, newer, &bytes, false);
    delete_held(&mut runner, older);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    assert!(runner.w.lost.is_empty(), "{:?}", runner.w.lost);
    let reach = &runner.report.reach;
    assert_eq!(reach.get("late_delete.took_a_rewritten_key"), 0);
    assert_eq!(reach.get("late_delete.took_a_file_under_one"), 0);
    refused_with_no_snapshot(&mut runner);
}

/// A late delete of the only snapshot, never distrusted and never put again, with nothing lost
/// before it: not excused.
#[test]
fn a_late_delete_of_the_only_snapshot_is_not_excused() {
    let (mut runner, [only, newer], _) = two_snapshots(1);
    // Beneath the recorder: no request of the engine's took it.
    lsr_core::conformance::block_on(runner.w.remote_raw.delete(&[newer])).unwrap();
    delete_held(&mut runner, only);
    assert!(runner.land_late(0).unwrap());
    refused_with_no_snapshot(&mut runner);
}

/// The accepted loss excuses a refusal, never a wrong database: after both late deletes, the
/// newer snapshot's key holds another database's snapshot of the same transactions.
#[test]
fn a_wrong_database_after_two_late_deletes_is_not_excused() {
    let (_, [_, other], wrong) = two_snapshots(3);
    let (mut runner, [older, newer], bytes) = two_snapshots(1);
    assert_eq!(other, newer);
    assert_ne!(wrong, bytes);
    write_newer_again(&mut runner, newer, &bytes, true);
    delete_held(&mut runner, older);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    put_bytes(&runner.w.remote_raw, newer, &wrong);
    let violation = runner.apply(&Op::Restore).unwrap_err().to_string();
    assert!(violation.contains("differs from"), "{violation}");
}

/// A replica whose older snapshots are past retention, with a merged file that ends with the newest
/// of them, so one retention request may take them all.
struct Aged {
    runner: Runner,
    /// What retention may delete while `newer` stands: the merged file and the older snapshots.
    aged: Vec<lsr_core::FileKey>,
    merged: lsr_core::FileKey,
    newer: lsr_core::FileKey,
    /// The newer snapshot's.
    bytes: Vec<u8>,
}

fn aged_snapshots() -> Aged {
    snapshots_apart(TWO_DAYS)
}

/// Past the default snapshot retention of a day.
const TWO_DAYS: i64 = 52 * 3_600_000;

/// [`aged_snapshots`] with `millis` between the older snapshots and the newer one.
fn snapshots_apart(millis: i64) -> Aged {
    let mut runner = s3_runner(Opts::default());
    let apart = Op::ClockJump(millis);
    apply_all(&mut runner, &[commit_op(), Op::Settle]);
    end_with_snapshot(&mut runner);
    apply_all(&mut runner, &[commit_op(), Op::Settle, apart]);
    end_with_snapshot(&mut runner);
    let held: Vec<_> = (runner.w.remote_raw.stored().iter())
        .map(|file| file.key)
        .collect();
    let mut aged: Vec<_> = (held.iter().copied())
        .filter(|key| key.level().is_snapshot())
        .collect();
    let newer = aged.pop().unwrap();
    let last = aged.last().unwrap().range().max();
    assert!(aged.len() > 1 && last < newer.range().max(), "{held:?}");
    // Only its name is judged: no restore reads it.
    let merged = level_key(8, last.get(), last.get());
    put_file(&runner, merged);
    let bytes = crate::world::read_all(&runner.w.remote, &newer).unwrap();
    aged.insert(0, merged);
    Aged {
        runner,
        aged,
        merged,
        newer,
        bytes,
    }
}

/// The retention judge refuses the delete of `key` as one a promised restore may read.
fn cuts_restores(runner: &Runner, key: lsr_core::FileKey) {
    let judged = runner.w.check_deletes(windows(&runner.maintenance));
    assert!(
        matches!(judged, Err(Violation::RetentionCutsRestores { key: cut, .. }) if cut == key),
        "{key:?}: {judged:?}"
    );
}

/// The accepted loss again, with the older snapshots past retention and a merged file in the same
/// late request. When the request was sent, the good copy stood above them all, so the merged file
/// was past every promised restore; the retention judge counts the copy as the restore judge does.
#[test]
fn a_late_retention_delete_is_judged_by_the_snapshot_that_stood_when_it_was_sent() {
    let Aged {
        mut runner,
        aged,
        newer,
        bytes,
        ..
    } = aged_snapshots();
    write_newer_again(&mut runner, newer, &bytes, true);
    request_held(&mut runner, &aged);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    // Refused and excused, so this judges no delete: the end of a run does.
    apply_all(&mut runner, &[Op::Restore]);
    let judged = (runner.w.check_deletes(windows(&runner.maintenance)))
        .unwrap_or_else(|violation| panic!("{violation}"));
    assert_eq!(judged.at_send, 1);
}

/// The copy that stood frees only what lies at or below the end of the snapshot before it: a file
/// past that end, inside the copy or beyond it, was wrong to delete when the request was sent.
#[test]
fn a_file_past_the_older_snapshot_in_the_same_late_request_still_cuts_restores() {
    for beyond in [false, true] {
        let Aged {
            mut runner,
            mut aged,
            merged,
            newer,
            bytes,
        } = aged_snapshots();
        let stray = if beyond {
            level_key(8, 900, 901)
        } else {
            let end = newer.range().max().get();
            level_key(8, merged.range().max().get() + 1, end)
        };
        put_file(&runner, stray);
        aged.retain(|key| *key != merged);
        aged.push(stray);
        write_newer_again(&mut runner, newer, &bytes, true);
        request_held(&mut runner, &aged);
        for _ in 0..2 {
            assert!(runner.land_late(0).unwrap());
        }
        // The rule took every file but the one beyond the copy.
        let under = u64::try_from(aged.len()).unwrap() - u64::from(beyond);
        let reach = &runner.report.reach;
        assert_eq!(reach.get("late_delete.took_a_file_under_one"), under);
        cuts_restores(&runner, stray);
    }
}

/// Sent after the good copy was gone, when a listing would have shown it missing.
#[test]
fn a_late_retention_delete_sent_after_the_loss_still_cuts_restores() {
    let Aged {
        mut runner,
        aged,
        merged,
        newer,
        bytes,
    } = aged_snapshots();
    write_newer_again(&mut runner, newer, &bytes, true);
    assert!(runner.land_late(0).unwrap());
    request_held(&mut runner, &aged);
    assert!(runner.land_late(0).unwrap());
    cuts_restores(&runner, merged);
}

/// Sent before the good copy was written, in the same tick.
#[test]
fn a_late_retention_delete_sent_before_the_rewrite_still_cuts_restores() {
    let Aged {
        mut runner,
        aged,
        merged,
        newer,
        bytes,
    } = aged_snapshots();
    runner.w.remote_recorder.note_rejected(newer);
    delete_held(&mut runner, newer);
    tick_begins(&mut runner);
    delete_unanswered(&runner, &aged);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[newer])).unwrap();
    put_bytes(&runner.w.remote, newer, &bytes);
    runner.note_late_sent();
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    cuts_restores(&runner, merged);
}

/// Sent under a copy the store rejected again: nothing sound stood.
#[test]
fn a_late_retention_delete_under_a_copy_rejected_again_still_cuts_restores() {
    let Aged {
        mut runner,
        aged,
        merged,
        newer,
        bytes,
    } = aged_snapshots();
    write_newer_again(&mut runner, newer, &bytes, true);
    runner.w.remote_recorder.doubt_newest_put(&newer);
    request_held(&mut runner, &aged);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    cuts_restores(&runner, merged);
}

/// The older snapshot was inside its window when the request was sent, so its restores were still
/// promised. That the request lands after the window ended does not make the delete right.
#[test]
fn a_late_delete_of_a_file_still_promised_when_it_was_sent_cuts_restores() {
    let Aged {
        mut runner,
        merged,
        newer,
        bytes,
        ..
    } = snapshots_apart(1_000);
    write_newer_again(&mut runner, newer, &bytes, true);
    request_held(&mut runner, &[merged]);
    assert!(runner.land_late(0).unwrap());
    apply_all(&mut runner, &[Op::ClockJump(TWO_DAYS)]);
    assert!(runner.land_late(0).unwrap());
    let reach = &runner.report.reach;
    assert_eq!(reach.get("late_delete.took_a_file_under_one"), 1);
    cuts_restores(&runner, merged);
}

/// Two good copies stood when the request was sent, and both are lost before it lands. The earlier
/// one was the oldest snapshot in its window, so a file it needs from before its end had to stay.
#[test]
fn a_late_delete_sent_under_two_lost_copies_is_judged_by_the_earlier_one() {
    let Aged {
        mut runner,
        merged,
        newer,
        ..
    } = aged_snapshots();
    let end = newer.range().max().get();
    let needed = level_key(8, merged.range().max().get() + 1, end);
    let later = level_key(9, 1, end + 1);
    put_file(&runner, needed);
    put_file(&runner, later);
    let now = runner.now();
    for copy in [newer, later] {
        runner.w.remote_recorder.note_rejected(copy);
        delete_held(&mut runner, copy);
        lsr_core::conformance::block_on(runner.w.remote.delete(&[copy])).unwrap();
        put_bytes_at(&runner.w.remote, copy, b"a file", now);
    }
    request_held(&mut runner, &[needed]);
    for _ in 0..3 {
        assert!(runner.land_late(0).unwrap());
    }
    let reach = &runner.report.reach;
    assert_eq!(reach.get("late_delete.took_a_file_under_one"), 1);
    cuts_restores(&runner, needed);
}

/// Level 0 is judged by age alone, since a restore refuses over the gap a wrong delete leaves. Here
/// the accepted loss would excuse that gap, so the file must have been merged, or past every
/// promised restore, when its delete was sent.
#[test]
fn a_late_delete_of_an_unmerged_level_zero_file_cuts_restores() {
    #[derive(Clone, Copy)]
    enum Merged {
        No,
        ByTheEngine,
        ByAnotherWriter,
    }
    for merged in [Merged::No, Merged::ByTheEngine, Merged::ByAnotherWriter] {
        let Aged { mut runner, .. } = aged_snapshots();
        let file = level_key(0, 900, 900);
        let copy = level_key(9, 1, 900);
        put_file(&runner, file);
        let above = level_key(1, 899, 900);
        match merged {
            Merged::No => {}
            Merged::ByTheEngine => put_file(&runner, above),
            Merged::ByAnotherWriter => {
                let at = Timestamp::from_unix_millis(1);
                runner.w.go_commit(above, b"a file".to_vec(), at).unwrap();
            }
        }
        put_file(&runner, copy);
        runner.w.remote_recorder.note_rejected(copy);
        delete_held(&mut runner, copy);
        lsr_core::conformance::block_on(runner.w.remote.delete(&[copy])).unwrap();
        put_file(&runner, copy);
        request_held(&mut runner, &[file]);
        for _ in 0..2 {
            assert!(runner.land_late(0).unwrap());
        }
        match merged {
            Merged::No => cuts_restores(&runner, file),
            Merged::ByTheEngine | Merged::ByAnotherWriter => {
                (runner.w.check_deletes(windows(&runner.maintenance)))
                    .unwrap_or_else(|violation| panic!("{violation}"));
            }
        }
    }
}

/// A merged file written again after its own delete was sent is the engine's mistake.
#[test]
fn a_merged_file_written_again_after_its_delete_still_cuts_restores() {
    let Aged {
        mut runner,
        aged,
        merged,
        newer,
        bytes,
    } = aged_snapshots();
    let content = crate::world::read_all(&runner.w.remote, &merged).unwrap();
    write_newer_again(&mut runner, newer, &bytes, true);
    request_held(&mut runner, &aged);
    lsr_core::conformance::block_on(runner.w.remote.delete(&[merged])).unwrap();
    put_bytes(&runner.w.remote, merged, &content);
    for _ in 0..2 {
        assert!(runner.land_late(0).unwrap());
    }
    cuts_restores(&runner, merged);
}

/// The meta directory is deleted under a running engine whose put of 2 is still open; its answer
/// is then lost and the request may land late. Nothing left on disk or on the replica says 2 was
/// sent, so the next file is another 2: the limit docs/decisions/D600.md accepts. The staging was lost between the two sends, though the first was answered after it.
#[test]
fn a_wipe_under_an_open_put_excuses_the_id_it_sent() {
    use crate::generate::{AppAt, AppOp, HttpFault, HttpShape};

    let mut ops = vec![
        Op::Tick,
        Op::Tick,
        Op::WalDamage {
            op: WalOp::TruncateAtFrame(0),
            ticks: 7,
        },
    ];
    // The store sends a complete up to eight times: every try is lost, so the put stays open.
    ops.extend((0..8).map(|_| Op::HttpFault(HttpFault::LandsLate(HttpShape::Complete))));
    ops.extend([
        Op::Tick,
        Op::WalDamage {
            op: WalOp::TearHeader,
            ticks: 1,
        },
        Op::Commit {
            pages: 2,
            grow: false,
        },
        Op::Tick,
        Op::AppInTick {
            at: AppAt::Call(0),
            op: AppOp::DeleteWal,
        },
        Op::Tick,
        Op::CommitInTick { pages: 0 },
        Op::Meta(MetaOp::DeleteAll),
        Op::Commit {
            pages: 3,
            grow: false,
        },
        Op::Tick,
    ]);
    let opts = Opts {
        drawn: true,
        remote_s3: true,
        remote_parts: crate::remote::Parts::new(64, 3),
        ..Opts::default()
    };
    let report = run_ops(Seed::new(1), &ops, &opts).unwrap_or_else(|f| panic!("{f}"));
    assert!(
        report.reach.get("judge.sent_again.level_zero_resent") > 0,
        "{:?}",
        report.reach
    );
}

/// The first file's staged copy is damaged on disk before its put is sent. The boot deletes it and
/// stages the file again, and that put stays on its way. The copy that was sent is then lost
/// with no record (no outside edit, no damage), and the late put lands before the next process
/// stages anything: its stop for another writer is not excused, since the only damage the run
/// saw came before the send (docs/decisions/D690.md). The same history with the damage after
/// the send is excused.
#[test]
fn a_copy_damaged_before_the_send_excuses_no_stop_over_the_first_file() {
    use lsr_store_s3::{Fault, Shape};
    for damaged_after_the_send in [false, true] {
        let mut runner = Runner::configured(
            Seed::new(1),
            &Opts {
                remote_s3: true,
                ..Opts::default()
            },
        );
        let wire = wire(&runner);
        let damage = Op::StagingDamage(MetaOp::FlipNewestByte);
        apply_all(&mut runner, &[commit_op(), Op::Tick, Op::Tick]);
        if !damaged_after_the_send {
            apply_all(&mut runner, std::slice::from_ref(&damage));
        }
        wire.push(Fault::LandsLate { on: Shape::Put });
        for _ in 0..20 {
            if wire.late() > 0 {
                break;
            }
            apply_all(&mut runner, &[Op::Tick]);
        }
        assert_eq!(wire.late(), 1, "the put is on its way");
        if damaged_after_the_send {
            apply_all(&mut runner, std::slice::from_ref(&damage));
        } else {
            apply_all(&mut runner, &[Op::Restart]);
            assert!(
                runner.w.delete_newest_staged().unwrap(),
                "a copy was staged"
            );
        }
        // Up to the next process's boot: it reads a damaged copy twice before it deletes it.
        let boot = if damaged_after_the_send { 3 } else { 1 };
        apply_all(&mut runner, &vec![Op::Tick; boot]);
        assert!(runner.w.staged_level_zero().is_empty(), "nothing is staged");
        apply_all(&mut runner, &[Op::LandLate(0)]);
        let ops = [Op::WalDamage {
            op: WalOp::FlipLastFrameBit,
            ticks: 2,
        }];
        let ran = ops.iter().try_for_each(|op| runner.apply(op));
        if damaged_after_the_send {
            ran.unwrap_or_else(|v| panic!("{v}"));
            assert_eq!(runner.report.reach.get("stop.other_writer.own_late"), 1);
        } else {
            let violation = ran.expect_err("the stop was excused").to_string();
            assert!(
                violation.contains("the engine stopped: OtherWriter"),
                "{violation}"
            );
            assert_eq!(runner.report.reach.get("stop.other_writer.own_late"), 0);
        }
    }
}
