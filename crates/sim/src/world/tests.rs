use lsr_core::{ObjectStore, PageLimit, StoreOp};
use lsr_ltx::PageNo;

use super::*;
use crate::store::FaultShape;
use crate::testkit::{PAGE, pgno, ps};
use lsr_core::WriteMode;

fn world() -> World {
    World::new(Seed::new(0x5eed), ps(), 4)
}

fn page(fill: u8) -> Vec<u8> {
    vec![fill; usize::try_from(PAGE).unwrap()]
}

fn commit(w: &mut World, fill: u8) {
    let pages: Vec<(PageNo, Vec<u8>)> = vec![(pgno(1), page(fill)), (pgno(2), page(fill))];
    assert!(w.app_commit(&pages, 4).is_some());
}

#[test]
fn the_model_tracks_what_the_rules_hold() {
    let mut w = world();
    assert!(w.model_matches_sqlite());
    commit(&mut w, 1);
    commit(&mut w, 2);
    assert!(w.model_matches_sqlite());
    assert!(w.app_shrink(2).is_some());
    assert!(w.model_matches_sqlite());
    // Growing again, the app writes every page it adds.
    let grown: Vec<(PageNo, Vec<u8>)> = (1..=4).map(|n| (pgno(n), page(3))).collect();
    assert!(w.app_commit(&grown, 4).is_some());
    assert!(w.model_matches_sqlite());
}

#[test]
fn a_page_that_comes_back_unwritten_is_what_the_rules_hold() {
    let mut w = world();
    commit(&mut w, 1);
    assert!(w.app_shrink(2).is_some());
    // Growing back without writing pages 3 and 4: the model asks the rules.
    let page_one: Vec<(PageNo, Vec<u8>)> = vec![(pgno(1), page(9))];
    assert!(w.app_commit(&page_one, 4).is_some());
    assert!(w.model_matches_sqlite());
}

#[test]
fn the_engines_own_bump_commit_joins_the_model() {
    let mut w = world();
    commit(&mut w, 1);
    let before = w.model.commits().len();
    // What a checkpoint's bump does: a one-page commit by the pool connection.
    let mut ck = w.sqlite.checkpointer();
    lsr_core::Checkpointer::bump_seq(&mut ck).unwrap();
    assert_eq!(w.model.commits().len(), before);
    w.sync_model_at(0);
    assert_eq!(w.model.commits().len(), before + 1);
    w.sync_model_at(0);
    assert_eq!(w.model.commits().len(), before + 1, "once only");
    assert!(w.model_matches_sqlite());
}

/// A tick can make two commits of the engine's own with a WAL restart between them, and a snapshot
/// the engine takes in between ends on the first. The model keeps both ends, not only the one the
/// WAL was left at.
#[test]
fn two_bump_commits_across_a_wal_restart_both_join_the_model() {
    let mut w = world();
    commit(&mut w, 1);
    let mut ck = w.sqlite.checkpointer();
    lsr_core::Checkpointer::bump_seq(&mut ck).unwrap();
    let first = (w.sqlite.salts(), w.sqlite.mx_frame());
    assert!(w.other_process_checkpoint(OtherProcessMode::Restart));
    lsr_core::Checkpointer::bump_seq(&mut ck).unwrap();
    assert_ne!(
        w.sqlite.salts(),
        first.0,
        "the second bump restarted the WAL"
    );
    w.sync_model_at(0);
    let end = WalOffset::from_frame_index(first.1, w.sqlite.page_size()).get();
    assert!(
        w.model.find(first.0, end, 0).is_some(),
        "the first bump is a commit"
    );
    assert!(w.model_matches_sqlite());
}

/// The app's commit inside a tick that follows the engine's own bump: the model learns the bump
/// from the in-tick operation's record of where the WAL stood before it, and must not take it up
/// again from the engine's list, where it would be a second commit at the same end that carries
/// the app's newer pages.
#[test]
fn a_bump_before_the_apps_in_tick_commit_is_one_commit() {
    use crate::sqlite::{InTickAt, InTickOp};
    let mut w = world();
    commit(&mut w, 1);
    let before = w.model.commits().len();
    let pages: Vec<(PageNo, Vec<u8>)> = vec![(pgno(1), page(7)), (pgno(2), page(7))];
    w.arm_app_commit_in_tick(pages, 4);
    w.sqlite
        .arm_app_in_tick(InTickAt::Call(1), InTickOp::Commit);
    let mut ck = w.sqlite.checkpointer();
    let mut wal = w.sqlite.source();
    let end = w.run_tick(
        async {
            lsr_core::Checkpointer::bump_seq(&mut ck).unwrap();
            lsr_core::WalSource::committed(&mut wal).unwrap();
        },
        None,
    );
    assert!(matches!(end, TickEnd::Done(())));
    let made = &w.model.commits()[before..];
    assert_eq!(made.len(), 2, "the bump and the app's commit");
    let ends: std::collections::BTreeSet<u64> = made.iter().map(|rec| rec.end.get()).collect();
    assert_eq!(ends.len(), 2, "no end is recorded twice");
    assert!(w.model_matches_sqlite());
}

#[test]
fn a_vacuum_to_a_new_page_size_restarts_the_model_on_the_new_image() {
    let mut w = world();
    commit(&mut w, 1);
    assert!(w.app_vacuum(ps()).is_none(), "the same size is no vacuum");
    let big = lsr_ltx::PageSize::new(1024).unwrap();
    assert!(w.app_vacuum(big).is_some());
    assert!(w.model_matches_sqlite());
    assert_eq!(w.model.newest_image().page_size(), big);
}

#[test]
fn a_power_loss_leaves_the_model_where_the_rules_are() {
    let mut w = world();
    commit(&mut w, 1);
    assert!(w.other_process_checkpoint(OtherProcessMode::Passive));
    commit(&mut w, 2);
    commit(&mut w, 3);
    w.crash(CrashKind::Power);
    assert!(
        w.model_matches_sqlite(),
        "model and rules agree after the loss"
    );
    assert!(w.model.rewound());
    assert_eq!(w.acked.highest(), None);
}

#[test]
fn a_process_crash_changes_neither_the_model_nor_the_acks() {
    let mut w = world();
    commit(&mut w, 1);
    w.acked.record(crate::testkit::txid(1));
    w.crash(CrashKind::Process);
    assert!(!w.model.rewound());
    assert!(w.model_matches_sqlite());
    assert!(w.acked.highest().is_some());
}

#[test]
fn run_tick_crashes_a_store_call_at_the_planned_pending() {
    let mut w = world();
    let remote = w.remote.clone();
    let key = crate::testkit::fkey(0, 1, 1);
    let bytes = crate::testkit::ltx(1, 1, 1, 1, None);
    let plan = Some(CrashPlan {
        at_poll: Polls::new(2),
        kind: CrashKind::Process,
    });
    let end = w.run_tick(
        async {
            use lsr_core::Upload;
            let mut up = remote
                .begin_upload(
                    &key,
                    lsr_ltx::Timestamp::from_unix_millis(1),
                    WriteMode::Replace,
                )
                .await?;
            up.write(&bytes).await?;
            up.commit().await
        },
        plan,
    );
    assert_eq!(
        end,
        TickEnd::Crashed {
            polls: 2,
            kind: CrashKind::Process,
            lost: Vec::new()
        }
    );
    let listed = block_on(w.remote_raw.list(
        lsr_core::Level::new(0).unwrap(),
        None,
        PageLimit::MAX,
    ))
    .unwrap();
    assert!(listed.files.is_empty());
    // Faults counts a call before the crash point inside it: begin, write, commit.
    assert_eq!(w.remote_faults.calls(StoreOp::Upload), 3);
}

#[test]
fn a_power_loss_tick_drops_unsynced_staged_files() {
    let mut w = world();
    let staging = w.staging.clone();
    w.staging_faults.push_in(
        StoreOp::Upload,
        0,
        FaultShape::ErrorAfterPublish(StoreError::Transient {
            op: StoreOp::Upload,
            kind: std::io::ErrorKind::Other,
        }),
    );
    let key = crate::testkit::fkey(0, 1, 1);
    let bytes = crate::testkit::ltx(1, 1, 1, 1, None);
    let end = w.run_tick(
        async {
            use lsr_core::Upload;
            let mut up = staging
                .begin_upload(
                    &key,
                    lsr_ltx::Timestamp::from_unix_millis(1),
                    WriteMode::Replace,
                )
                .await?;
            up.write(&bytes).await?;
            up.commit().await
        },
        None,
    );
    assert!(matches!(end, TickEnd::Done(Err(_))));
    assert_eq!(w.volatile.volatile(), vec![key]);
    let lost = w.crash(CrashKind::Power);
    assert_eq!(lost.len(), 1);
    assert!(w.volatile.volatile().is_empty());
}

fn put<S: ObjectStore>(store: &S, key: &FileKey, bytes: &[u8]) {
    use lsr_core::Upload;
    let at = lsr_ltx::Timestamp::from_unix_millis(1);
    let mut up = block_on(store.begin_upload(key, at, WriteMode::Replace)).unwrap();
    block_on(up.write(bytes)).unwrap();
    block_on(up.commit()).unwrap();
}

/// The refusal judge's question (`Runner::after_refusal`): a replica file whose staged copy is
/// gone departs from staging, as one whose staged copy holds other bytes does; one staging
/// holds byte for byte does not.
#[test]
fn a_replica_file_staging_does_not_hold_departs_from_staging() {
    let w = world();
    let same = crate::testkit::fkey(0, 1, 1);
    let gone = crate::testkit::fkey(0, 2, 2);
    let other = crate::testkit::fkey(0, 3, 3);
    let bytes = |txid| crate::testkit::ltx(txid, txid, 1, 1, None);
    put(&w.remote_raw, &same, &bytes(1));
    put(&w.staging_raw, &same, &bytes(1));
    put(&w.remote_raw, &gone, &bytes(2));
    put(&w.remote_raw, &other, &bytes(3));
    put(
        &w.staging_raw,
        &other,
        &crate::testkit::ltx(3, 3, 2, 1, None),
    );
    assert!(!w.staging_departs_from_remote(same).unwrap());
    assert!(w.staging_departs_from_remote(gone).unwrap());
    assert!(w.staging_departs_from_remote(other).unwrap());
    assert!(
        !w.staging_departs_from_remote(crate::testkit::fkey(0, 4, 4))
            .unwrap()
    );
}

/// The forcing window's question for a staged file the replica holds no copy of: one that does
/// not verify whole is damage a boot will find; a whole one, or none, is not.
#[test]
fn a_staged_file_that_does_not_verify_is_unverified() {
    let w = world();
    let whole = crate::testkit::fkey(0, 1, 1);
    let flipped = crate::testkit::fkey(0, 2, 2);
    let mut bytes = crate::testkit::ltx(2, 2, 1, 1, None);
    flip_byte_from(&mut bytes, 0);
    put(
        &w.staging_raw,
        &whole,
        &crate::testkit::ltx(1, 1, 1, 1, None),
    );
    put(&w.staging_raw, &flipped, &bytes);
    assert!(!w.staged_unverified(whole).unwrap());
    assert!(w.staged_unverified(flipped).unwrap());
    assert!(!w.staged_unverified(crate::testkit::fkey(0, 3, 3)).unwrap());
}

#[test]
fn wipe_staging_removes_every_file() {
    let w = world();
    crate::testkit::put(
        &w.staging_raw,
        0,
        1,
        1,
        &crate::testkit::ltx(1, 1, 1, 1, None),
    );
    crate::testkit::put(
        &w.staging_raw,
        9,
        1,
        3,
        &crate::testkit::ltx(1, 3, 1, 1, None),
    );
    w.wipe_staging().unwrap();
    for level in lsr_core::Level::ALL {
        let listed = block_on(w.staging_raw.list(level, None, PageLimit::MAX)).unwrap();
        assert!(listed.files.is_empty());
    }
}

#[test]
fn pick_crash_is_seeded_and_in_range() {
    let draw = |seed| {
        let e = SeededEntropy::new(seed);
        (0..200).map(|_| pick_crash(&e, 7)).collect::<Vec<_>>()
    };
    assert_eq!(draw(3), draw(3));
    let plans = draw(3);
    assert!(plans.iter().all(|p| p.at_poll.get() < 7));
    let power = plans.iter().filter(|p| p.kind == CrashKind::Power).count();
    assert!(
        (20..=80).contains(&power),
        "{power} of 200 are power losses"
    );
}

/// A power loss does not touch the replica, so the acknowledgements stand: a `Latest` older
/// than one after the loss is the engine's doing.
#[test]
fn a_power_loss_keeps_the_acknowledgements() {
    let mut w = world();
    commit(&mut w, 1);
    let acked = Txid::new(1).unwrap();
    w.acked.record(acked);
    w.crash(CrashKind::Power);
    assert_eq!(w.acked.highest(), Some(acked));
}

/// One page of zeros broken by two short stretches of other bytes: its LZ4 block copies the
/// later zeros from earlier ones, and such a copy reads the same from many distances.
fn file_of_runs() -> Vec<u8> {
    let plain = crate::testkit::ltx(1, 1, 1, 0, None);
    let runs = |page: &mut Vec<u8>| {
        let eighth = page.len() / 8;
        for (eighths, stretch) in [(5_usize, [1, 2, 3, 4]), (6, [5, 6, 7, 8])] {
            let at = eighth.saturating_mul(eighths);
            page.splice(at..at.saturating_add(4), stretch);
        }
    };
    reencoded(&plain, |_| {}, runs).unwrap()
}

#[test]
fn a_flipped_staged_byte_never_leaves_another_encoding_of_the_same_file() {
    let original = file_of_runs();
    let reads_as = |bytes: &[u8]| reencoded(bytes, |_| {}, |_| {});
    let whole = reads_as(&original);
    assert_eq!(whole.as_ref(), Some(&original));
    let mut unseen = 0;
    for at in 0..original.len() {
        let mut one = original.clone();
        one[at] ^= 0xff;
        if reads_as(&one) == whole {
            unseen += 1;
        }
        let mut flipped = original.clone();
        flip_byte_from(&mut flipped, at);
        assert_ne!(flipped, original, "from byte {at}");
        assert!(
            reads_as(&flipped) != whole,
            "the flip from byte {at} left another encoding of the same file"
        );
    }
    assert!(
        unseen > 0,
        "no byte of this file flips to another encoding of it"
    );
}

/// A long run holds more level-0 files than one listing page answers (1000 keys): the
/// simulator's reads of the replica and of staging see past the first page. Before they
/// followed the cursor, a judge held the replica behind at its thousandth file and reported a
/// drain that had sent everything as one that left files behind.
#[test]
fn reads_of_the_replica_and_staging_see_past_the_first_page() {
    let w = world();
    let past_one_page: u64 = u64::from(PageLimit::MAX_RAW) + 2;
    for n in 1..=past_one_page {
        let bytes = crate::testkit::ltx(n, n, 1, 1, None);
        crate::testkit::put(&w.remote_raw, 0, n, n, &bytes);
        crate::testkit::put(&w.staging_raw, 0, n, n, &bytes);
    }
    let remote = w.remote_level_zero().unwrap();
    assert_eq!(remote.len(), usize::try_from(past_one_page).unwrap());
    assert_eq!(
        remote.last().map(|file| file.key.range().max().get()),
        Some(past_one_page)
    );
    assert_eq!(w.remote_newest(), Some(past_one_page));
    assert_eq!(w.remote_file_count(), past_one_page);
    assert!(w.remote_ends_at(past_one_page));
    assert_eq!(
        w.newest_staged()
            .unwrap()
            .map(|file| file.key.range().max().get()),
        Some(past_one_page)
    );
    assert_eq!(
        w.staged_level_zero().len(),
        usize::try_from(past_one_page).unwrap()
    );
    w.wipe_staging().unwrap();
    assert!(w.staged_files().unwrap().is_empty());
}

/// Every read the simulator makes of a whole level goes through `crate::store::list_whole`: a
/// lone `list(level, None, PageLimit::MAX)` reads only the first page and drops the rest
/// without a word. Unit tests over a handful of files are exempt.
#[test]
fn no_simulator_read_of_a_level_stops_at_its_first_page() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name != "tests") {
                    walk(&path, out);
                }
            } else if path.extension().is_some_and(|ext| ext == "rs")
                && path.file_name().is_some_and(|name| name != "tests.rs")
            {
                out.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    assert!(files.len() > 20, "found {} source files", files.len());
    let one_page: Vec<_> = files
        .iter()
        .filter(|path| {
            let text: String = std::fs::read_to_string(path)
                .unwrap()
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            text.contains(",None,PageLimit::MAX)")
        })
        .collect();
    assert!(
        one_page.is_empty(),
        "first-page-only listings in {one_page:?}"
    );
}

/// The most files a level held during a tick counts what the tick deleted from it: a listing
/// made before the delete paged over them.
#[test]
fn level_peaks_count_files_deleted_since() {
    let w = world();
    for n in 1..=3 {
        crate::testkit::put(
            &w.remote_raw,
            0,
            n,
            n,
            &crate::testkit::ltx(n, n, 1, 1, None),
        );
    }
    let since = w.remote_recorder.len();
    block_on(w.remote.delete(&[crate::testkit::fkey(0, 1, 1)])).unwrap();
    let peaks = w.remote_level_peaks(since).unwrap();
    assert_eq!(peaks.first(), Some(&3));
    assert_eq!(peaks.iter().skip(1).sum::<u64>(), 0);
}

/// A delete by another hand at the replica drops the bytes the recorder kept for the key, so what
/// it keeps stays bounded by the level-0 keys the bucket holds (docs/decisions/D463.md).
#[test]
fn a_remote_delete_drops_the_kept_bytes_of_its_keys() {
    let w = world();
    let bytes = crate::testkit::ltx(1, 1, 1, 7, None);
    let digest = crate::store::content_digest(&bytes);
    crate::testkit::put(&w.remote, 0, 1, 1, &bytes);
    let key = crate::testkit::fkey(0, 1, 1);
    assert!(w.remote_recorder.body(&key, digest).is_some());
    w.remote_delete(&[key]).unwrap();
    assert!(w.remote_recorder.body(&key, digest).is_none());
}
/// How the history of D613's excuse goes in [`torn_reput`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reput {
    /// Two reads of the key come back flipped, then it is put again.
    TornFirst,
    /// It is put again, then two reads of it come back flipped.
    TornAfter,
    /// Reads stay honest, and the store keeps the second put one byte short.
    KeptShort,
    /// One read comes back flipped, a new process starts, and one more comes back flipped.
    TornAcrossLives,
    /// A read comes back flipped, an honest one follows, then another flipped one.
    HonestBetween,
    /// A read comes back flipped, an upload of the key fails as it begins, then one more read
    /// comes back flipped.
    AttemptBetween,
    /// Two reads come back flipped, an upload of the key fails as it begins, then two more
    /// reads come back flipped: an engine that judges again before it retries.
    JudgedAgain,
    /// The second put begins before a restart and is answered after it, when the new process
    /// has read the key torn twice.
    SentBeforeRestart,
}

/// The keys [`World::sent_twice_outside`] excuses after key 3 is put, deleted from staging with
/// its put landed (recorded when `deleted`), and its second content put as `how` says.
fn torn_reput(deleted: bool, how: Reput) -> Vec<FileKey> {
    let mut w = world();
    let key = crate::testkit::fkey(0, 3, 3);
    put(&w.remote, &key, &crate::testkit::ltx(3, 3, 1, 1, None));
    if deleted {
        w.staged_deleted_landed.push(crate::oracle::LandedDelete {
            key,
            at: w.remote_recorder.len(),
            seen: w.remote_faults.seen().len(),
        });
    }
    let read = |w: &World, flipped: bool| {
        if flipped {
            let shape = FaultShape::FlipByteOnRead { at: 8 };
            w.remote_faults.push_in(StoreOp::Read, 0, shape);
        }
        let len = lsr_core::ReadLen::new(1 << 16).unwrap();
        block_on(w.remote.read(&key, 0, len)).unwrap();
    };
    let torn = |w: &World| {
        read(w, true);
        read(w, true);
    };
    let fail_begin = |w: &World| {
        let shape = FaultShape::Error(crate::store::timed_out(StoreOp::Upload));
        w.remote_faults.push_in(StoreOp::Upload, 0, shape);
        let at = lsr_ltx::Timestamp::from_unix_millis(1);
        block_on(w.remote.begin_upload(&key, at, WriteMode::Replace))
            .map(drop)
            .unwrap_err();
    };
    match how {
        Reput::TornFirst => torn(&w),
        Reput::KeptShort => w
            .remote_faults
            .push_in(StoreOp::Upload, 0, FaultShape::SizeMismatch),
        Reput::TornAcrossLives => {
            read(&w, true);
            w.remote_faults.begin_life();
            read(&w, true);
        }
        Reput::HonestBetween => {
            read(&w, true);
            read(&w, false);
            read(&w, true);
        }
        Reput::AttemptBetween => {
            read(&w, true);
            fail_begin(&w);
            read(&w, true);
        }
        Reput::JudgedAgain => {
            torn(&w);
            fail_begin(&w);
            torn(&w);
        }
        Reput::SentBeforeRestart => {
            use lsr_core::Upload;
            let at = lsr_ltx::Timestamp::from_unix_millis(1);
            let mut up = block_on(w.remote.begin_upload(&key, at, WriteMode::Replace)).unwrap();
            block_on(up.write(&crate::testkit::ltx(3, 3, 1, 2, None))).unwrap();
            w.remote_faults.begin_life();
            torn(&w);
            block_on(up.commit()).unwrap();
            return w.sent_twice_outside().iter().map(|sent| sent.key).collect();
        }
        Reput::TornAfter => {}
    }
    put(&w.remote, &key, &crate::testkit::ltx(3, 3, 1, 2, None));
    if how == Reput::KeptShort {
        assert!(
            w.remote_faults.dealt().contains(&key),
            "the store kept it short"
        );
    }
    if how == Reput::TornAfter {
        torn(&w);
    }
    w.sent_twice_outside().iter().map(|sent| sent.key).collect()
}

/// D613's excuse reaches the world's own records: a landed staged file deleted from outside and
/// put again after two reads of it came back flipped is excused; the same history for a key no
/// outside hand deleted is not, so the excuse is not every key whose put was not in doubt.
#[test]
fn only_a_landed_key_deleted_from_staging_is_excused_after_torn_reads() {
    let key = crate::testkit::fkey(0, 3, 3);
    assert_eq!(torn_reput(true, Reput::TornFirst), vec![key]);
    assert!(torn_reput(false, Reput::TornFirst).is_empty());
}

/// A read is placed where it returned, not where its tick began: reads that come back flipped
/// only after the second put excuse nothing.
#[test]
fn torn_reads_after_the_second_put_excuse_nothing() {
    assert!(torn_reput(true, Reput::TornAfter).is_empty());
}

/// Damage the store dealt to an upload is no read of the replica: with honest reads, a second
/// put the store kept short excuses nothing.
#[test]
fn upload_damage_without_a_torn_read_excuses_nothing() {
    assert!(torn_reput(true, Reput::KeptShort).is_empty());
}
/// D604's two torn reads are one engine's: one torn read before a restart and one after it
/// excuse nothing, as a boot that replaced on one read, failed its put and was killed, then did
/// the same again would show.
#[test]
fn one_torn_read_in_each_of_two_processes_excuses_nothing() {
    assert!(torn_reput(true, Reput::TornAcrossLives).is_empty());
}

/// Two torn reads with an honest read of the key between them are no two-read judgment.
#[test]
fn torn_reads_with_an_honest_read_between_excuse_nothing() {
    assert!(torn_reput(true, Reput::HonestBetween).is_empty());
}

/// An upload attempt of the key breaks a run of torn reads: an engine that replaced on one read,
/// failed its put and retried after one more torn read made no two-read judgment.
#[test]
fn torn_reads_with_an_upload_attempt_between_excuse_nothing() {
    assert!(torn_reput(true, Reput::AttemptBetween).is_empty());
}

/// A put is placed at the upload that sent it, not where it landed: one a process began before
/// a restart, answered after the next process read the key torn twice, excuses nothing.
#[test]
fn a_put_sent_before_the_torn_reads_excuses_nothing() {
    assert!(torn_reput(true, Reput::SentBeforeRestart).is_empty());
}

/// An engine that reads the copy torn twice again before it retries a failed put is D604's
/// case, and is excused.
#[test]
fn two_torn_reads_before_each_attempt_are_excused() {
    let key = crate::testkit::fkey(0, 3, 3);
    assert_eq!(torn_reput(true, Reput::JudgedAgain), vec![key]);
}
