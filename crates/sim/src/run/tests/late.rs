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

/// Process 1's first file is the bridge `0000/1-2` and its cap `0000/3-3` (docs/decisions/D431.md);
/// the cap's put, its first single put, is kept to land late. Staging is wiped and process 1
/// dies. Process 2 boots with nothing staged, bridges `3-4` over the id a put may still take,
/// and the late `3-3` lands beside its bridge: nothing stops (it failed so on the old code, whose
/// late put was of the first file `1-1`). With one more restart, process 2
/// stages its bridge and dies before it uploads it, and process 3 boots from that staging: the
/// late put lands beside process 3's bridge, and nothing stops either. Before every first file was
/// a bridge, a process 2 over an empty replica staged `1-1` with other bytes and a late put of
/// process 1's `1-1` stopped it for another writer, a stop the simulator had to excuse
/// (docs/decisions/D399.md, removed).
#[test]
fn a_late_put_of_an_earlier_process_stops_no_later_process() {
    use lsr_store_s3::{Fault, Shape};
    for restarts in [1, 2] {
        let mut runner = Runner::configured(
            Seed::new(1),
            &Opts {
                remote_s3: true,
                ..Opts::default()
            },
        );
        let wire = wire(&runner);
        wire.push(Fault::LandsLate { on: Shape::Put });
        for _ in 0..20 {
            if wire.late() == 1 {
                break;
            }
            apply_all(&mut runner, &[Op::Tick]);
        }
        assert_eq!(
            wire.late(),
            1,
            "{restarts}: {:?}",
            runner.w.remote_raw.stored()
        );
        let wipe = [Op::Meta(MetaOp::DeleteAll), Op::Crash(CrashKind::Process)];
        apply_all(&mut runner, &wipe);
        apply_all(&mut runner, &[Op::Tick]);
        if restarts == 2 {
            apply_all(&mut runner, &[Op::Crash(CrashKind::Process), Op::Tick]);
        }
        assert!(runner.land_late(0).unwrap());
        for _ in 0..20 {
            if let Step::Stopped(cause) = runner.step(None).unwrap().0 {
                panic!("{restarts}: stopped {cause:?}");
            }
        }
        runner
            .finish()
            .unwrap_or_else(|v| panic!("{restarts}: {v}"));
    }
}

/// Process 1 put 0000/1-1 and its put of 0000/2-2 is kept to land late; staging is wiped and
/// process 1 dies. Process 2 boots over the replica's 1-1 with nothing staged, so the id after
/// it may still be taken by process 1's put: it bridges that id (0000/2-3) instead of staging
/// its own 2-2, and the late 2-2 lands beside the bridge, which reaches past it, so nothing
/// stops for another writer and the run passes (docs/decisions/D425.md). Before the bridge,
/// process 2 staged 2-2 with other bytes and the late put stopped it.
#[test]
fn a_late_put_of_a_dead_process_lands_beside_the_next_process_bridge() {
    use lsr_store_s3::{Fault, Shape};
    let starts = [vec![Op::Shutdown], vec![Op::Tick, Op::Tick, Op::Tick]];
    for start in starts {
        for after_boot in 0..4 {
            let mut runner = Runner::configured(
                Seed::new(1),
                &Opts {
                    remote_s3: true,
                    ..Opts::default()
                },
            );
            let wire = wire(&runner);
            apply_all(&mut runner, &start);
            apply_all(&mut runner, &[Op::Tick]);
            wire.push(Fault::LandsLate { on: Shape::Put });
            apply_all(&mut runner, &[commit_op(), Op::Tick, Op::Tick]);
            let wipe = [Op::Meta(MetaOp::DeleteAll), Op::Crash(CrashKind::Process)];
            apply_all(&mut runner, &wipe);
            apply_all(&mut runner, &[Op::Tick]);
            for _ in 0..after_boot {
                apply_all(&mut runner, &[Op::Tick]);
            }
            assert_eq!(wire.late(), 1, "{start:?} {after_boot}");
            assert!(runner.land_late(0).unwrap());
            for _ in 0..20 {
                if let Step::Stopped(cause) = runner.step(None).unwrap().0 {
                    panic!("{start:?} {after_boot}: stopped {cause:?}");
                }
            }
            runner
                .finish()
                .unwrap_or_else(|v| panic!("{start:?} {after_boot}: {v}"));
        }
    }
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
/// violation (`latest is None but 3 was acknowledged`).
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
            assert_eq!(lost, vec![1, 2, 3]);
            restored.unwrap_or_else(|v| panic!("{v}"));
        } else {
            assert!(lost.is_empty());
            let violation = restored.unwrap_err().to_string();
            assert!(violation.contains("was acknowledged"), "{violation}");
        }
    }
}
