use lsr_core::conformance::block_on;
use lsr_core::{MemStore, ObjectStore};
use lsr_ltx::PageNo;

use std::collections::BTreeMap;

use super::*;
use crate::model::{Model, PageImage};
use crate::sqlite::AppCommit;
use crate::store::Recorder;
use crate::testkit::{
    PAGE, SALTS, fkey, ltx, ltx_pages, origin, pgno, ps, put, put_at, txid, wal_end,
};

/// Three one-frame commits of page 1 filled 10, 11, 12, and a replica that
/// holds them faithfully as three level-0 files.
struct Fixture {
    model: Model,
    recorder: crate::store::RecorderLog,
    store: Recorder<MemStore>,
    raw: MemStore,
}

fn page(fill: u8) -> Vec<u8> {
    vec![fill; usize::try_from(PAGE).unwrap()]
}

fn fixture() -> Fixture {
    fixture_of(3)
}

/// [`fixture`] with the first `held` of the files on the replica.
fn fixture_of(held: u32) -> Fixture {
    let raw = MemStore::new();
    let store = Recorder::new(raw.clone());
    let recorder = store.log();
    let mut model = Model::new(PageImage::from_bytes(ps(), &[]));
    for n in 1..=3_u32 {
        let fill = u8::try_from(n.saturating_add(9)).unwrap();
        let pages: Vec<(PageNo, Vec<u8>)> = vec![(pgno(1), page(fill))];
        model.commit(
            &pages,
            1,
            AppCommit {
                salts: SALTS,
                end: wal_end(n),
            },
            recorder.len(),
        );
        let t = u64::from(n);
        if n <= held {
            put(&store, 0, t, t, &ltx(t, t, 1, fill, Some(origin(n, n))));
        }
    }
    Fixture {
        model,
        recorder,
        store,
        raw,
    }
}

fn run(f: &Fixture, acked: &Acked) -> Result<Checked, Violation> {
    check(
        &f.model,
        &f.recorder,
        &crate::remote::Bucket::Mem(f.raw.clone()),
        acked,
    )
}

#[test]
fn oracle_passes_a_faithful_replica() {
    let f = fixture();
    let mut acked = Acked::new();
    acked.record(txid(3));
    let done = run(&f, &acked).unwrap();
    assert_eq!(done.restored, 3);
    assert_eq!(done.inside_file, 0);
    assert_eq!(done.latest, Some(txid(3)));
}

#[test]
fn oracle_catches_planted_mid_tx_file() {
    let f = fixture();
    // A file whose WAL range stops a frame short of any commit's end.
    let cut = origin(3, 3);
    let torn =
        lsr_ltx::WalOrigin::new(cut.offset(), cut.size() / 2, SALTS.salt1, SALTS.salt2).unwrap();
    put(&f.store, 0, 4, 4, &ltx(4, 4, 1, 12, Some(torn)));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(matches!(got, Violation::CoversMidTx { .. }), "{got:?}");
}

#[test]
fn oracle_catches_planted_wrong_page() {
    let f = fixture();
    block_on(f.raw.delete(&[fkey(0, 2, 2)])).unwrap();
    put(&f.raw, 0, 2, 2, &ltx(2, 2, 1, 99, Some(origin(2, 2))));
    let got = run(&f, &Acked::new()).unwrap_err();
    let Violation::RestoreMismatch {
        target, first_diff, ..
    } = got
    else {
        panic!("expected a mismatch, got {got:?}");
    };
    assert_eq!(target, RestoreTarget::Txid(txid(2)));
    assert_eq!(first_diff, 1);
}

#[test]
fn oracle_catches_lost_ack() {
    let f = fixture();
    let mut acked = Acked::new();
    acked.record(txid(4));
    assert_eq!(
        run(&f, &acked),
        Err(Violation::LatestLostAck {
            acked: 4,
            latest: Some(3)
        })
    );
    // Forgetting from 5 keeps the acknowledgement of 4; from 4 voids it.
    let mut above = acked;
    above.forget_from(txid(5));
    assert!(
        run(&f, &above).is_err(),
        "an ack below the loss still binds"
    );
    let mut lost = acked;
    lost.forget_from(txid(4));
    assert_eq!(lost.highest(), Some(txid(3)));
    run(&f, &lost).unwrap();
}

#[test]
fn oracle_accepts_compacted_interior_refusal() {
    let f = fixture();
    put(&f.store, 1, 2, 3, &ltx(2, 3, 1, 12, None));
    block_on(f.raw.delete(&[fkey(0, 2, 2), fkey(0, 3, 3)])).unwrap();
    let done = run(&f, &Acked::new()).unwrap();
    assert_eq!(done.inside_file, 1, "transaction 2 lies inside the file");
    assert_eq!(done.restored, 2);
    assert_eq!(done.latest, Some(txid(3)));
}

#[test]
fn oracle_refuses_a_hole_that_is_not_a_compacted_file() {
    let f = fixture();
    block_on(f.raw.delete(&[fkey(0, 2, 2)])).unwrap();
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(matches!(got, Violation::RestoreRefused { .. }), "{got:?}");
}

#[test]
fn oracle_catches_a_reused_transaction_id() {
    let f = fixture();
    // Transaction 2 again, now claiming the third commit's frames.
    put(&f.store, 0, 2, 2, &ltx(2, 2, 1, 12, Some(origin(3, 3))));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(
        matches!(got, Violation::TxidReused { txid: 2, .. }),
        "{got:?}"
    );
}

/// A power loss that cut no commit a file covers does not license reusing an id: no run-wide
/// exemption follows any power loss.
#[test]
fn a_power_loss_that_cut_nothing_covered_does_not_excuse_a_reused_id() {
    let mut f = fixture();
    // Every commit survives: the WAL kept all three frames.
    f.model.on_power_loss(SALTS, 3, f.recorder.len());
    put(&f.store, 0, 2, 2, &ltx(2, 2, 1, 12, Some(origin(3, 3))));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(
        matches!(got, Violation::TxidReused { txid: 2, .. }),
        "{got:?}"
    );
}

/// An id whose commit a power loss cut may cover the commit the database made in its place:
/// nothing holds what the id first named any more.
#[test]
fn an_id_whose_commit_a_power_loss_cut_may_cover_its_replacement() {
    let mut f = fixture();
    // The loss keeps two frames: the third commit is gone, and the app commits again there.
    f.model.on_power_loss(SALTS, 2, f.recorder.len());
    f.model.commit(
        &[(pgno(1), page(13))],
        1,
        AppCommit {
            salts: SALTS,
            end: wal_end(3),
        },
        f.recorder.len(),
    );
    put(&f.store, 0, 3, 3, &ltx(3, 3, 1, 13, Some(origin(3, 3))));
    let done = run(&f, &Acked::new()).unwrap();
    assert_eq!(done.latest, Some(txid(3)));
}

fn run_with_deleted(f: &Fixture, deleted: &[FileKey]) -> Result<Checked, Violation> {
    let sent_twice = sent_twice_of(&f.model, &f.recorder, deleted);
    check_with(
        &f.model,
        &f.recorder,
        &crate::remote::Bucket::Mem(f.raw.clone()),
        &Acked::new(),
        Ground {
            sent_twice: &sent_twice,
            ..Ground::default()
        },
    )
}

/// After an outside hand deleted a staged file whose put was in doubt, its key may name two
/// commits: the same history without that word, or for another key, is the engine's reuse.
#[test]
fn a_key_sent_twice_after_an_outside_staged_delete_may_name_two_commits() {
    let f = fixture_of(2);
    put(&f.store, 0, 2, 2, &ltx(2, 2, 1, 12, Some(origin(2, 3))));
    for deleted in [vec![], vec![fkey(0, 3, 3)]] {
        let got = run_with_deleted(&f, &deleted).unwrap_err();
        assert!(
            matches!(got, Violation::TxidReused { txid: 2, .. }),
            "{got:?}"
        );
    }
    run_with_deleted(&f, &[fkey(0, 2, 2)]).unwrap();
}

/// The excuse is for the two contents only: a restore that builds a third database fails.
#[test]
fn a_restore_of_a_key_sent_twice_must_build_one_of_its_two_commits() {
    let f = fixture_of(2);
    put(&f.store, 0, 2, 2, &ltx(2, 2, 1, 99, Some(origin(2, 3))));
    let got = run_with_deleted(&f, &[fkey(0, 2, 2)]).unwrap_err();
    assert!(matches!(got, Violation::RestoreMismatch { .. }), "{got:?}");
}

/// A frameless file (a cap) whose put landed late, after its id was staged and put again from a
/// later commit, names the commit its own bytes were staged from, not the newer file's.
#[test]
fn a_frameless_put_that_lands_late_names_the_commit_its_bytes_were_staged_from() {
    let mut f = fixture();
    let third = f.model.find(SALTS, wal_end(3).get(), usize::MAX).unwrap();
    let at_tip = lsr_ltx::WalOrigin::new(wal_end(3).get(), 0, SALTS.salt1, SALTS.salt2).unwrap();
    let cap = ltx(4, 4, 1, 12, Some(at_tip));
    let len = f.recorder.len();
    f.model.note_snapshot(
        txid(4),
        third,
        false,
        crate::store::content_digest(&cap),
        len,
    );
    let fourth = f.model.commit(
        &[(pgno(1), page(13))],
        1,
        AppCommit {
            salts: SALTS,
            end: wal_end(4),
        },
        f.recorder.len(),
    );
    put(&f.store, 0, 4, 4, &ltx(4, 4, 1, 13, Some(origin(4, 4))));
    put(&f.store, 0, 4, 4, &cap);
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 4, 4)]);
    let commits: Vec<Option<CommitId>> = sent
        .iter()
        .flat_map(|s| s.contents.iter().map(|(_, commit)| *commit))
        .collect();
    assert_eq!(commits, vec![Some(fourth), Some(third)]);
}

/// The same for the law that one key holds one byte string: other bytes under a key not named
/// are a rewrite, whatever else the run excused.
#[test]
fn a_key_sent_twice_after_an_outside_staged_delete_may_hold_other_bytes() {
    let f = fixture();
    // The same pages with no WAL origin: other bytes, and the replica still restores alike.
    put(&f.store, 0, 3, 3, &ltx(3, 3, 1, 12, None));
    for deleted in [vec![], vec![fkey(0, 2, 2)], vec![fkey(1, 3, 3)]] {
        let got = run_with_deleted(&f, &deleted).unwrap_err();
        assert!(matches!(got, Violation::KeyRewritten { .. }), "{got:?}");
    }
    let done = run_with_deleted(&f, &[fkey(0, 3, 3)]).unwrap();
    assert_eq!(done.write_once_excused, 1);
}

/// A compacted key put again with other pages: no transaction id changes commit, so only the
/// write-once rule on keys sees it.
#[test]
fn a_key_put_again_with_other_bytes_is_a_rewrite() {
    let f = fixture();
    put(&f.store, 1, 1, 3, &ltx(1, 3, 1, 12, None));
    run(&f, &Acked::new()).unwrap();
    put(&f.store, 1, 1, 3, &ltx(1, 3, 1, 99, None));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(matches!(got, Violation::KeyRewritten { .. }), "{got:?}");
}

/// The same bytes put again (an upload retried after an ambiguous commit) are no rewrite.
#[test]
fn a_key_put_again_with_the_same_bytes_is_not_a_rewrite() {
    let f = fixture();
    put(&f.store, 1, 1, 3, &ltx(1, 3, 1, 12, None));
    put(&f.store, 1, 1, 3, &ltx(1, 3, 1, 12, None));
    run(&f, &Acked::new()).unwrap();
}

/// A snapshot staged for transaction 1 was lost before it reached the replica
/// (a power loss tore it, or the staging directory was wiped), and the engine
/// took transaction 1 again from a later commit with an empty WAL, as after a
/// VACUUM. The replica holds only the second snapshot, so transaction 1 is
/// the later commit, not the first one noted.
#[test]
fn oracle_pairs_a_reissued_snapshot_with_its_newest_note() {
    let raw = MemStore::new();
    let store = Recorder::new(raw.clone());
    let recorder = store.log();
    let mut model = Model::new(PageImage::from_bytes(ps(), &[]));
    let mut commit = |fill: u8, frames: u32| {
        model.commit(
            &[(pgno(1), page(fill))],
            1,
            AppCommit {
                salts: SALTS,
                end: wal_end(frames),
            },
            recorder.len(),
        )
    };
    let lost = commit(10, 1);
    let kept = commit(20, 2);
    model.note_snapshot(txid(1), lost, false, 1, recorder.len());
    model.note_snapshot(txid(1), kept, false, 2, recorder.len());
    put(&store, 0, 1, 1, &ltx(1, 1, 1, 20, None));
    let done = check(
        &model,
        &recorder,
        &crate::remote::Bucket::Mem(raw.clone()),
        &Acked::new(),
    )
    .unwrap();
    assert_eq!(done.restored, 1);
    assert_eq!(done.latest, Some(txid(1)));
}

#[test]
fn within_flags_only_what_is_over() {
    within(Bound::WalLength, 4, 4).unwrap();
    assert_eq!(
        within(Bound::WalLength, 5, 4),
        Err(Violation::ResourceBound {
            what: Bound::WalLength,
            seen: 5,
            limit: 4
        })
    );
}

#[test]
fn acked_reads_a_step_result() {
    let mut acked = Acked::new();
    acked.on_did(&Did::Nothing);
    assert_eq!(acked.highest(), None);
    acked.on_did(&Did::Listed {
        newest: Some(txid(5)),
    });
    acked.on_did(&Did::Listed {
        newest: Some(txid(2)),
    });
    assert_eq!(acked.highest(), Some(txid(5)));
}

/// The judges' listing is the store's own contents, not the engine's listing code: a listing
/// fault queued for the engine neither stops it nor is spent by it, and it finds every file.
#[test]
fn the_judges_list_the_replica_without_the_engines_listing() {
    let f = fixture();
    let fault = lsr_core::StoreError::Transient {
        op: lsr_core::StoreOp::List,
        kind: std::io::ErrorKind::ConnectionReset,
    };
    f.raw.inject_failure(lsr_core::StoreOp::List, fault);
    let files = replica_files(&crate::remote::Bucket::Mem(f.raw.clone()));
    assert_eq!(
        files.iter().map(|file| file.key).collect::<Vec<_>>(),
        vec![fkey(0, 1, 1), fkey(0, 2, 2), fkey(0, 3, 3)]
    );
    assert_eq!(newest_of(&files), Some(txid(3)));
    let listed = block_on(f.raw.list(
        lsr_core::Level::new(0).unwrap(),
        None,
        lsr_core::PageLimit::MAX,
    ));
    assert!(listed.is_err(), "the engine's fault was spent by a judge");
}

/// What the level judge says of the last file the replica took.
fn judged(recorder: &crate::store::RecorderLog, raw: &MemStore) -> Result<LevelPut, Violation> {
    let events = recorder.events();
    let files = replica_files(&crate::remote::Bucket::Mem(raw.clone()));
    judge_level_put(&events, &files, events.last().unwrap())
}

/// A store whose level 1 holds transactions 1 to 2, 3 to 4 and 5 to 6, and level 2 the first.
fn three_level_one_files() -> (Recorder<MemStore>, MemStore) {
    let raw = MemStore::new();
    let store = Recorder::new(raw.clone());
    for (min, max) in [(1, 2), (3, 4), (5, 6)] {
        put(&store, 1, min, max, &ltx(min, max, 1, 7, None));
    }
    put(&store, 2, 1, 2, &ltx(1, 2, 1, 7, None));
    (store, raw)
}

/// The checker can fail: a level-2 file that starts two files past its level's newest
/// jumped over the level-1 file between them.
#[test]
fn a_file_that_jumps_over_a_file_of_the_level_below_is_a_level_hole() {
    let (store, raw) = three_level_one_files();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    assert_eq!(
        judged(&store.log(), &raw),
        Err(Violation::LevelHole {
            key: "2 5-6".to_owned(),
            skipped: "1 3-4".to_owned(),
        })
    );
}

#[test]
fn a_file_that_follows_its_level_is_judged_by_how_many_files_it_took() {
    let (store, raw) = three_level_one_files();
    assert_eq!(
        judged(&store.log(), &raw),
        Ok(LevelPut::Follows),
        "the first"
    );
    put(&store, 2, 3, 6, &ltx(3, 6, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::Joins));
    put(&store, 1, 7, 7, &ltx(7, 7, 1, 7, None));
    put(&store, 2, 7, 7, &ltx(7, 7, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::Follows));
    put(&store, 0, 8, 8, &ltx(8, 8, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::Skipped), "level 0");
    put(&store, 9, 1, 8, &ltx(1, 8, 1, 7, None));
    assert_eq!(
        judged(&store.log(), &raw),
        Ok(LevelPut::Skipped),
        "a snapshot"
    );
}

/// A file that closes a hole from its first transaction follows: it starts right after the
/// files before it, whatever comes after.
#[test]
fn a_file_that_closes_a_hole_from_its_start_follows() {
    let (store, raw) = three_level_one_files();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    put(&store, 2, 3, 4, &ltx(3, 4, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::Follows));
}

/// A range the level below no longer holds whole is not one the compaction jumped over.
#[test]
fn a_gap_with_no_file_of_the_level_below_inside_it_skipped_nothing() {
    let (store, raw) = three_level_one_files();
    block_on(raw.delete(&[fkey(1, 3, 4)])).unwrap();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::NothingSkipped));
}

/// The level's own file over the gap was taken from the store from outside: the engine
/// extended the level from the newest file it knew. The same gap after the engine's own
/// delete is not excused.
#[test]
fn only_a_file_lost_from_outside_excuses_a_gap() {
    let (store, raw) = three_level_one_files();
    put(&store, 2, 3, 4, &ltx(3, 4, 1, 7, None));
    block_on(raw.delete(&[fkey(2, 3, 4)])).unwrap();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::LostOutside));

    let (store, raw) = three_level_one_files();
    put(&store, 2, 3, 4, &ltx(3, 4, 1, 7, None));
    block_on(store.delete(&[fkey(2, 3, 4)])).unwrap();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    assert!(matches!(
        judged(&store.log(), &raw),
        Err(Violation::LevelHole { .. })
    ));
}

/// A hole is excused only where another writer's files or the taint cover its transactions:
/// the same jump elsewhere still fails.
#[test]
fn a_hole_is_excused_only_inside_the_foreign_range() {
    let (store, raw) = three_level_one_files();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    let events = store.log().events();
    let files = replica_files(&crate::remote::Bucket::Mem(raw));
    let last = events.last().unwrap();
    // The hole is transactions 3 to 4.
    assert_eq!(
        judge_level_put_own(&events, &files, last, |first, last| first <= 4 && last >= 3),
        Ok(LevelPut::ForeignStands)
    );
    assert!(matches!(
        judge_level_put_own(&events, &files, last, |first, last| first <= 20
            && last >= 10),
        Err(Violation::LevelHole { .. })
    ));
}

/// A file the replica no longer holds is not judged: a later tick's delete took it.
#[test]
fn a_put_the_replica_no_longer_holds_is_skipped() {
    let (store, raw) = three_level_one_files();
    put(&store, 2, 5, 6, &ltx(5, 6, 1, 7, None));
    block_on(raw.delete(&[fkey(2, 5, 6)])).unwrap();
    assert_eq!(judged(&store.log(), &raw), Ok(LevelPut::Skipped));
}

/// The replica offers two chains to transaction 3: the three level-0 files, or one file of
/// level 1 that holds all of them, which is the one the planner picks. The level-0 file for 3
/// is replaced behind the recorder's back with `bytes`, a file no restore above ever reads.
fn two_chains(bytes: Option<Vec<u8>>) -> Fixture {
    let f = fixture();
    put(&f.store, 1, 1, 3, &ltx(1, 3, 1, 12, None));
    if let Some(bytes) = bytes {
        put(&f.raw, 0, 3, 3, &bytes);
    }
    f
}

#[test]
fn every_chain_of_a_faithful_replica_restores_alike() {
    let f = two_chains(None);
    let done = run(&f, &Acked::new()).unwrap();
    assert_eq!(
        done.chain_choice, 1,
        "the planner had two chains to pick from"
    );
    assert!(done.chains >= 2, "{done:?}");
    assert_eq!(done.chain_files, 4, "every file lies on a chain");
}

/// Canary: a level-0 file the planner passes over, with other pages than its commit, fails
/// the check; every other judge passes the replica.
#[test]
fn a_chain_with_one_file_swapped_fails() {
    let f = two_chains(Some(ltx(3, 3, 1, 99, Some(origin(3, 3)))));
    let got = run(&f, &Acked::new()).unwrap_err();
    let Violation::PathDependent { chain, end, answer } = got else {
        panic!("expected a path-dependent restore, got {got:?}");
    };
    assert_eq!(end, 3);
    assert!(chain.contains("0:3-3"), "{chain}");
    assert_eq!(answer, PathAnswer::DiffersAt { page: 1 });
}

/// A chain whose file the restore cannot read fails with the restore's words.
#[test]
fn a_chain_the_restore_cannot_read_fails() {
    let f = two_chains(Some(b"not an ltx file".to_vec()));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(
        matches!(
            got,
            Violation::PathDependent {
                answer: PathAnswer::Failed { .. },
                ..
            }
        ),
        "{got:?}"
    );
}

/// Judges the chains of a replica whose file 0/3-3 holds `bytes` behind the recorder's back, with
/// `contents` the two contents an outside deletion of staging let be sent under that key.
fn chains_with_contents(
    bytes: &[u8],
    contents: impl Fn(&Fixture, u64) -> Vec<(u64, Option<crate::model::CommitId>)>,
) -> Result<Checked, Violation> {
    let f = two_chains(Some(bytes.to_vec()));
    let (cover, _) = covers_with_reuse(&f.model, &f.recorder, Ground::default())?;
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let files = replica_files(&remote);
    let restores = crate::restores::Restores::default();
    let lost = BTreeSet::new();
    let stale = BTreeSet::new();
    let sent_twice = [SentTwice {
        key: fkey(0, 3, 3),
        contents: contents(&f, crate::store::content_digest(bytes)),
        newer: None,
        snapshots: Vec::new(),
    }];
    let judge = as_of::Judge {
        remote: &remote,
        files: &files,
        model: &f.model,
        cover: &cover,
        stale: &stale,
        staging: None,
        still_lost: &lost,
        damaged: &[],
        sent_twice: &sent_twice,
        taint: None,
        nodes: std::cell::OnceCell::new(),
        past_older: std::cell::Cell::new(0),
        through_older: std::cell::Cell::new(0),
        refused_older: std::cell::Cell::new(0),
        restores: &restores,
    };
    let mut out = Checked::default();
    judge.paths(txid(3), &mut out).map(|()| out)
}

/// A chain through a file of an excused key is left unjudged and counted so, only where the file
/// holds the older of the two contents; the newer, a third content, or a file not among the
/// contents is judged and fails.
#[test]
fn a_chain_is_excused_only_where_its_file_holds_the_older_content() {
    let bad = ltx(3, 3, 1, 99, Some(origin(3, 3)));
    let commit = |f: &Fixture, n: usize| f.model.commits().get(n).map(|rec| rec.id);
    let pair = |held_older: bool| {
        move |f: &Fixture, digest: u64| {
            let (old, new) = (commit(f, 1), commit(f, 2));
            if held_older {
                vec![(digest, old), (digest ^ 1, new)]
            } else {
                vec![(digest, new), (digest ^ 1, old)]
            }
        }
    };
    let done = chains_with_contents(&bad, pair(true)).unwrap();
    assert_eq!((done.chains, done.chains_excused), (1, 1));
    let got = chains_with_contents(&bad, pair(false)).unwrap_err();
    assert!(matches!(got, Violation::PathDependent { .. }), "{got:?}");
    // A file whose bytes are none of the contents is judged.
    let got = chains_with_contents(&bad, |f, digest| {
        vec![(digest ^ 2, commit(f, 1)), (digest ^ 1, commit(f, 2))]
    })
    .unwrap_err();
    assert!(matches!(got, Violation::PathDependent { .. }), "{got:?}");
    // The excuse is for two contents: a third makes the key the engine's.
    let got = chains_with_contents(&bad, |f, digest| {
        vec![
            (digest, commit(f, 1)),
            (digest ^ 1, commit(f, 2)),
            (digest ^ 2, commit(f, 2)),
        ]
    })
    .unwrap_err();
    assert!(matches!(got, Violation::PathDependent { .. }), "{got:?}");
}

/// The pages of four commits over a database of two pages: only commits 1 and 2 write page 2,
/// so a restore past file 2 takes page 2 from it.
const TWO_PAGES: [&[(u32, u8)]; 4] = [
    &[(1, 10), (2, 20)],
    &[(1, 11), (2, 21)],
    &[(1, 12)],
    &[(1, 13)],
];

/// [`fixture`] over [`TWO_PAGES`]: four commits and four faithful level-0 files.
fn two_page_fixture() -> Fixture {
    let raw = MemStore::new();
    let store = Recorder::new(raw.clone());
    let recorder = store.log();
    let mut model = Model::new(PageImage::from_bytes(ps(), &[]));
    for (n, written) in (1..=4_u32).zip(TWO_PAGES) {
        let pages: Vec<(PageNo, Vec<u8>)> = written
            .iter()
            .map(|(p, fill)| (pgno(*p), page(*fill)))
            .collect();
        let app = AppCommit {
            salts: SALTS,
            end: wal_end(n),
        };
        model.commit(&pages, 2, app, recorder.len());
        let t = u64::from(n);
        put(
            &store,
            0,
            t,
            t,
            &ltx_pages(t, t, written, Some(origin(n, n))),
        );
    }
    Fixture {
        model,
        recorder,
        store,
        raw,
    }
}

/// Key 2's older content, the late put: commit 1's pages under id 2.
fn older_two() -> Vec<u8> {
    ltx_pages(2, 2, TWO_PAGES[0], Some(origin(1, 1)))
}

/// The WAL range of the first frame after the WAL was restarted behind [`origin`]'s last.
fn restarted() -> lsr_ltx::WalOrigin {
    let first = origin(1, 1);
    lsr_ltx::WalOrigin::new(first.offset(), first.size(), SALTS.salt1 + 1, SALTS.salt2).unwrap()
}

/// The newer key 2, then 3 and 4 on it, then the late older put over 2, then a snapshot of 1 to
/// 4. A restore to 3 still reads key 2 (the snapshot ends past it), whose older content ends
/// where 3 does not start: it is refused, and the refusal is judged with the newer bytes put
/// back, so the recorder must still hold them after the snapshot (docs/decisions/D463.md).
#[test]
fn a_restore_below_a_later_snapshot_still_has_the_newer_bytes() {
    let f = two_page_fixture();
    put(&f.store, 0, 2, 2, &older_two());
    put(
        &f.store,
        9,
        1,
        4,
        &ltx_pages(1, 4, &[(1, 13), (2, 21)], None),
    );
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
    assert!(
        sent.len() == 1 && sent.iter().all(|s| s.newer.is_some()),
        "{sent:?}"
    );
    let ground = Ground {
        sent_twice: &sent,
        ..Ground::default()
    };
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let done = check_with(&f.model, &f.recorder, &remote, &Acked::new(), ground).unwrap();
    assert!(done.restores_refused_older > 0, "{done:?}");
    assert_eq!(done.restores_through_older, 0, "{done:?}");
}

/// A restore past a key that holds its older content is judged with the newer bytes put back, so
/// a wrong file later on the same path still fails (docs/decisions/D463.md). Key 2 holds the older
/// of its two contents, its newer bytes are kept, and file 3 holds a page 1 no commit had. Only key
/// 2 writes page 2 on the path to 3, so the restore takes page 2 from the key and page 1 from the
/// wrong file: the repaired copy fixes the one and must still fail on the other. File 3 starts a
/// WAL generation, so nothing shows that key 2 was replaced.
#[test]
fn a_wrong_file_past_a_key_holding_its_older_content_still_fails() {
    let got = with_three(&ltx_pages(3, 3, &[(1, 99)], Some(restarted()))).unwrap_err();
    assert!(
        matches!(
            got,
            Violation::RestoreMismatch {
                target: RestoreTarget::Txid(t),
                ..
            } if t == txid(3)
        ),
        "{got:?}"
    );
}

/// The same with a sound file 3: the restore gives a database no commit made and nothing on its
/// path shows it, the limit docs/decisions/D718.md records. It is counted.
#[test]
fn a_restore_past_a_replaced_key_is_counted_where_the_next_file_starts_a_wal() {
    let done = with_three(&ltx_pages(3, 3, TWO_PAGES[2], Some(restarted()))).unwrap();
    assert!(done.restores_through_older > 0, "{done:?}");
    assert_eq!(done.restores_refused_older, 0, "{done:?}");
}

/// The same with a snapshot of 1 to 3 on the replica, written after file 3. A restore to transaction
/// 3 starts from the snapshot and is right. A restore to an instant no later than the snapshot's
/// created-at time cannot use it: it reaches 3 through the older content of key 2, the same limit.
#[test]
fn a_restore_to_an_instant_before_the_snapshot_still_passes_the_replaced_key() {
    let f = two_page_fixture();
    put(&f.store, 0, 2, 2, &older_two());
    let three = ltx_pages(3, 3, TWO_PAGES[2], Some(restarted()));
    put(&f.raw, 0, 3, 3, &three);
    block_on(f.raw.delete(&[fkey(0, 4, 4)])).unwrap();
    let snapshot = ltx_pages(1, 3, &[(1, 12), (2, 21)], None);
    put_at(&f.store, fkey(9, 1, 3), 1_010, &snapshot);
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
    let ground = Ground {
        sent_twice: &sent,
        ..Ground::default()
    };
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let done = check_with(&f.model, &f.recorder, &remote, &Acked::new(), ground).unwrap();
    assert!(done.restores_through_older > 0, "{done:?}");
    assert_eq!(done.restores_refused_older, 0, "{done:?}");
}

/// The replica of `f` with `three` under key 3, nothing after it, and a sound snapshot of 1 to 3
/// created at 1010, after every other file.
fn under_a_snapshot(f: &Fixture, three: &[u8]) -> crate::remote::Bucket {
    put(&f.raw, 0, 3, 3, three);
    block_on(f.raw.delete(&[fkey(0, 4, 4)])).unwrap();
    let snapshot = ltx_pages(1, 3, &[(1, 12), (2, 21)], None);
    put_at(&f.store, fkey(9, 1, 3), 1_010, &snapshot);
    crate::remote::Bucket::Mem(f.raw.clone())
}

fn as_of(millis: i64) -> RestoreTarget {
    RestoreTarget::AsOf(Timestamp::from_unix_millis(millis))
}

/// The limit ends where a restore can use the snapshot: one to any instant after its created-at
/// time, to a transaction or to the latest state that still reads the replaced key is the engine's
/// error (docs/decisions/D782.md).
#[test]
fn a_restore_that_could_use_the_snapshot_is_never_excused() {
    let f = two_page_fixture();
    put(&f.store, 0, 2, 2, &older_two());
    let remote = under_a_snapshot(&f, &ltx_pages(3, 3, TWO_PAGES[2], Some(restarted())));
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
    let older = paths::older_held(&remote, &replica_files(&remote), &sent).unwrap();
    let [held] = older.as_slice() else {
        panic!("{older:?}");
    };
    assert!(held.passes(as_of(1_004), txid(3)));
    assert!(held.passes(as_of(1_010), txid(3)));
    assert!(!held.passes(as_of(1_011), txid(3)));
    assert!(!held.passes(RestoreTarget::Txid(txid(3)), txid(3)));
    assert!(!held.passes(RestoreTarget::Latest, txid(3)));
}

/// A snapshot still listed counts by its listed time, which the engine goes by, where that differs
/// from the one it was put with.
#[test]
fn a_listed_snapshot_ends_the_limit_at_its_listed_time() {
    let f = two_page_fixture();
    put(&f.store, 0, 2, 2, &older_two());
    let remote = under_a_snapshot(&f, &ltx_pages(3, 3, TWO_PAGES[2], Some(restarted())));
    let snapshot = ltx_pages(1, 3, &[(1, 12), (2, 21)], None);
    put_at(&f.raw, fkey(9, 1, 3), 1_020, &snapshot);
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
    let older = paths::older_held(&remote, &replica_files(&remote), &sent).unwrap();
    let [held] = older.as_slice() else {
        panic!("{older:?}");
    };
    assert!(held.passes(as_of(1_015), txid(3)));
    assert!(!held.passes(as_of(1_021), txid(3)));
}

/// Whether anything shows the replacement is read on the path of the restore itself. The restore to
/// transaction 3 starts from the snapshot and meets neither file; the one to an instant before it
/// meets both, and must refuse them where file 3 does not continue the older content.
#[test]
fn a_restore_to_an_instant_is_excused_only_where_its_own_path_hides_the_replacement() {
    for (three, hidden) in [(restarted(), true), (origin(3, 3), false)] {
        let f = two_page_fixture();
        put(&f.store, 0, 2, 2, &older_two());
        let remote = under_a_snapshot(&f, &ltx_pages(3, 3, TWO_PAGES[2], Some(three)));
        let files = replica_files(&remote);
        let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
        let older = paths::older_held(&remote, &files, &sent).unwrap();
        let [held] = older.as_slice() else {
            panic!("{older:?}");
        };
        let built = held.repaired(&remote, &files, as_of(1_004)).unwrap();
        assert_eq!(built.map(|b| b.reached), hidden.then_some(txid(3)));
    }
}

/// A wrong page that only a restore to an instant before the snapshot reads fails the check, both
/// with no late put in the history and with one that does not explain it.
#[test]
fn a_wrong_file_under_a_snapshot_fails_the_restore_to_an_instant() {
    for late in [false, true] {
        let f = two_page_fixture();
        if late {
            put(&f.store, 0, 2, 2, &older_two());
        }
        let remote = under_a_snapshot(&f, &ltx_pages(3, 3, &[(1, 99)], Some(restarted())));
        let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
        assert_eq!(sent.len(), usize::from(late));
        let ground = Ground {
            sent_twice: &sent,
            ..Ground::default()
        };
        let got = check_with(&f.model, &f.recorder, &remote, &Acked::new(), ground).unwrap_err();
        assert!(
            matches!(got, Violation::RestoreMismatch { target, first_diff: 1, .. }
                if target == as_of(1_004)),
            "{got:?}"
        );
    }
}

/// File 3 continues the WAL past the older content's end, so the restore is refused, which is
/// right only if the newer content makes the refused files a state a commit made.
#[test]
fn a_refused_restore_is_right_only_where_the_newer_content_makes_it_sound() {
    let done = with_three(&ltx_pages(3, 3, TWO_PAGES[2], Some(origin(3, 3)))).unwrap();
    assert!(done.restores_refused_older > 0, "{done:?}");
    assert_eq!(done.restores_through_older, 0, "{done:?}");
    let got = with_three(&ltx_pages(3, 3, &[(1, 99)], Some(origin(3, 3)))).unwrap_err();
    assert!(matches!(got, Violation::BugFault { .. }), "{got:?}");
}

/// A refused restore is judged on as the one with the newer content put back: it must still reach
/// what the application was told is on the replica.
#[test]
fn a_rightly_refused_restore_hides_no_acknowledged_transaction_that_is_gone() {
    let mut acked = Acked::new();
    acked.record(txid(4));
    let three = ltx_pages(3, 3, TWO_PAGES[2], Some(origin(3, 3)));
    let got = with_three_acked(&three, &acked).unwrap_err();
    assert!(
        matches!(
            got,
            Violation::LatestLostAck {
                acked: 4,
                latest: Some(3)
            }
        ),
        "{got:?}"
    );
}

/// Files whose headers line up were refused for nothing, whatever an older content explains.
#[test]
fn a_refusal_of_files_that_line_up_is_not_explained() {
    let f = fixture();
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let files = replica_files(&remote);
    let older = [OlderHeld {
        key: fkey(0, 2, 2),
        held: 0,
        newer: Some(std::sync::Arc::new(ltx(2, 2, 1, 11, Some(origin(2, 2))))),
        snapshots: Vec::new(),
    }];
    let seam = [fkey(0, 2, 2), fkey(0, 3, 3)];
    let built = with_newer(&remote, &files, &older, seam, RestoreTarget::Latest, &[]).unwrap();
    assert!(built.is_none());
}

/// Two files that do not line up and hold what the recorder saw: nothing explains a refusal.
#[test]
fn a_refused_restore_over_files_put_once_fails() {
    let f = fixture_of(2);
    put(&f.store, 0, 3, 3, &ltx(3, 3, 1, 12, Some(origin(2, 3))));
    let got = run(&f, &Acked::new()).unwrap_err();
    assert!(matches!(got, Violation::BugFault { .. }), "{got:?}");
}

/// Judges the replica where key 2 holds the older of its two contents, its newer bytes are kept,
/// and key 3 holds `three`.
fn with_three(three: &[u8]) -> Result<Checked, Violation> {
    with_three_acked(three, &Acked::new())
}

fn with_three_acked(three: &[u8], acked: &Acked) -> Result<Checked, Violation> {
    with_three_and_four(three, None, &[], acked)
}

/// The same with `four` under key 4, and `damaged` as the objects the store says it damaged.
fn with_three_and_four(
    three: &[u8],
    four: Option<&[u8]>,
    damaged: &[FileKey],
    acked: &Acked,
) -> Result<Checked, Violation> {
    let f = two_page_fixture();
    let older = older_two();
    let newer = ltx_pages(2, 2, TWO_PAGES[1], Some(origin(2, 2)));
    put(&f.raw, 0, 2, 2, &older);
    put(&f.raw, 0, 3, 3, three);
    match four {
        Some(four) => put(&f.raw, 0, 4, 4, four),
        None => drop(block_on(f.raw.delete(&[fkey(0, 4, 4)]))),
    }
    let commit = |n: usize| f.model.commits().get(n).map(|rec| rec.id);
    let sent_twice = [SentTwice {
        key: fkey(0, 2, 2),
        contents: vec![
            (crate::store::content_digest(&newer), commit(2)),
            (crate::store::content_digest(&older), commit(1)),
        ],
        newer: Some(std::sync::Arc::new(newer)),
        snapshots: Vec::new(),
    }];
    let ground = Ground {
        sent_twice: &sent_twice,
        damaged,
        ..Ground::default()
    };
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    check_with(&f.model, &f.recorder, &remote, acked, ground)
}

/// The store kept the newest file short, past the two refused files. With the newer content put
/// back the restore still stops, on the short file, so the refusal stands
/// (docs/decisions/D733.md). A short file the store did not damage explains nothing, nor does a
/// damaged key whose file reads but does not continue the WAL, nor a short file past a wrong one.
#[test]
fn a_refusal_stands_where_the_repaired_restore_stops_on_a_damaged_file() {
    let three = |pages| ltx_pages(3, 3, pages, Some(origin(3, 3)));
    let sound = three(TWO_PAGES[2]);
    let mut short = ltx_pages(4, 4, &[(1, 13)], Some(origin(4, 4)));
    short.pop();
    let key = fkey(0, 4, 4);
    let judge = |three: &[u8], four: &[u8], damaged: &[FileKey]| {
        with_three_and_four(three, Some(four), damaged, &Acked::new())
    };
    let done = judge(&sound, &short, &[key]).unwrap();
    assert!(
        done.restores_refused_older > 0 && done.damaged > 0,
        "{done:?}"
    );
    let elsewhere = ltx_pages(4, 4, &[(1, 13)], Some(origin(3, 4)));
    for (three, four, damaged) in [
        (&sound, &short, [].as_slice()),
        (&sound, &short, &[fkey(0, 1, 1)]),
        (&sound, &elsewhere, &[key]),
        (&three(&[(1, 99)]), &short, &[key]),
    ] {
        let got = judge(three, four, damaged).unwrap_err();
        assert!(matches!(got, Violation::BugFault { .. }), "{got:?}");
    }
}

/// The window past a key holding its older content ends at the first snapshot the bucket took at
/// or past the key, and stays shut after retention deletes that snapshot (docs/decisions/D463.md).
#[test]
fn a_deleted_snapshot_keeps_the_older_content_window_shut() {
    let f = fixture();
    put(&f.store, 9, 1, 2, &ltx(1, 2, 1, 11, None));
    block_on(f.store.delete(&[fkey(9, 1, 2)])).unwrap();
    put(&f.store, 0, 2, 2, &ltx(2, 2, 1, 10, Some(origin(1, 1))));
    let sent = sent_twice_of(&f.model, &f.recorder, &[fkey(0, 2, 2)]);
    let [one] = sent.as_slice() else {
        panic!("{sent:?}");
    };
    let taken = [Snapshot {
        end: txid(2),
        created: Timestamp::from_unix_millis(1_002),
    }];
    assert_eq!(one.snapshots, taken);
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let files = replica_files(&remote);
    assert!(files.iter().all(|f| !f.key.level().is_snapshot()));
    let older = paths::older_held(&remote, &files, &sent).unwrap();
    let [held] = older.as_slice() else {
        panic!("{older:?}");
    };
    assert_eq!(held.snapshots, taken);
    assert!(!held.passes(RestoreTarget::Latest, txid(3)));
}

/// The recorder keeps a level-0 object's bytes, under each content the key took, until a delete
/// through it removes the key: a later snapshot keeps them, so the kept bytes stay bounded by the
/// level-0 keys the bucket holds (docs/decisions/D463.md).
#[test]
fn kept_level_zero_bytes_end_when_the_key_is_deleted() {
    let f = fixture();
    let newer = crate::store::content_digest(&ltx(2, 2, 1, 11, Some(origin(2, 2))));
    let older = ltx(2, 2, 1, 10, Some(origin(1, 1)));
    put(&f.store, 0, 2, 2, &older);
    put(&f.store, 9, 1, 3, &ltx(1, 3, 1, 12, None));
    let older = crate::store::content_digest(&older);
    assert!(f.recorder.body(&fkey(0, 2, 2), newer).is_some());
    assert!(f.recorder.body(&fkey(0, 2, 2), older).is_some());
    block_on(f.store.delete(&[fkey(0, 2, 2)])).unwrap();
    assert!(f.recorder.body(&fkey(0, 2, 2), newer).is_none());
    assert!(f.recorder.body(&fkey(0, 2, 2), older).is_none());
    assert!(
        f.recorder
            .body(
                &fkey(0, 3, 3),
                crate::store::content_digest(&ltx(3, 3, 1, 12, Some(origin(3, 3))))
            )
            .is_some()
    );
}

/// A key put with three contents is not excused: the write-once law fires.
#[test]
fn a_key_sent_three_contents_is_not_excused() {
    let f = fixture();
    put(&f.store, 0, 3, 3, &ltx(3, 3, 1, 12, None));
    put(&f.store, 0, 3, 3, &ltx(3, 3, 1, 13, None));
    let got = run_with_deleted(&f, &[fkey(0, 3, 3)]).unwrap_err();
    assert!(matches!(got, Violation::KeyRewritten { .. }), "{got:?}");
}

/// A file put before its id was put again for another commit is stale, and only that file.
#[test]
fn only_a_file_put_before_the_reuse_is_stale() {
    let f = two_chains(None);
    let files = replica_files(&crate::remote::Bucket::Mem(f.raw.clone()));
    // The recorder holds the puts of 1-1, 2-2, 3-3 and then 1-3, at positions 0 to 3.
    let at = |took: usize| BTreeMap::from([(txid(3), took)]);
    let stale = |took: usize| paths::stale_files(&f.recorder, &at(took), &files);
    assert!(stale(0).is_empty(), "nothing was put before position 0");
    assert_eq!(
        stale(3),
        BTreeSet::from([fkey(0, 3, 3)]),
        "1-3 was put at 3, 3-3 before it"
    );
    assert_eq!(stale(4), BTreeSet::from([fkey(0, 3, 3), fkey(1, 1, 3)]));
    assert!(
        paths::stale_files(&f.recorder, &BTreeMap::new(), &files).is_empty(),
        "no reuse, nothing is stale"
    );
}

/// The exemption is the file's: with the swapped file marked stale the chains that avoid it
/// are still restored and judged, and the swapped file's chain is not.
#[test]
fn a_stale_file_is_left_out_and_the_chains_beside_it_are_judged() {
    let f = two_chains(Some(ltx(3, 3, 1, 99, Some(origin(3, 3)))));
    let (cover, reused) = covers_with_reuse(&f.model, &f.recorder, Ground::default()).unwrap();
    assert!(reused.is_empty(), "nothing was put twice");
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let files = replica_files(&remote);
    let restores = crate::restores::Restores::default();
    let judge = |stale: &BTreeSet<FileKey>| {
        let lost = BTreeSet::new();
        let judge = as_of::Judge {
            remote: &remote,
            files: &files,
            model: &f.model,
            cover: &cover,
            stale,
            staging: None,
            still_lost: &lost,
            damaged: &[],
            sent_twice: &[],
            taint: None,
            nodes: std::cell::OnceCell::new(),
            past_older: std::cell::Cell::new(0),
            through_older: std::cell::Cell::new(0),
            refused_older: std::cell::Cell::new(0),
            restores: &restores,
        };
        let mut out = Checked::default();
        judge.paths(txid(3), &mut out).map(|()| out)
    };
    assert!(
        judge(&BTreeSet::new()).is_err(),
        "the swapped file is judged"
    );
    let out = judge(&BTreeSet::from([fkey(0, 3, 3)])).unwrap();
    assert_eq!(out.chains, 1, "the level-1 file's chain alone is left");
}

/// A content the replica held, acknowledged, until a bucket rollback took it is none of the two a
/// key may hold (docs/decisions/D724.md): the puts after it are. The same three puts with no
/// rollback are three contents, which no excuse covers.
#[test]
fn a_content_a_rollback_took_for_good_is_not_one_of_the_two() {
    let contents = |rolled_back: bool| {
        let f = two_page_fixture();
        let key = fkey(0, 2, 2);
        if rolled_back {
            f.recorder.rolled_back(&[key], true);
        }
        put(&f.store, 0, 2, 2, &older_two());
        let third = ltx_pages(2, 2, &[(1, 12), (2, 22)], Some(origin(2, 2)));
        put(&f.store, 0, 2, 2, &third);
        let sent = sent_twice_of(&f.model, &f.recorder, &[key]);
        sent.iter().map(|s| s.contents.len()).collect::<Vec<_>>()
    };
    assert_eq!(contents(true), [2]);
    assert_eq!(contents(false), [3]);
}

/// Lands `bytes` under `key` from a request that had failed.
fn land(f: &Fixture, key: FileKey, bytes: &[u8]) {
    let range = key.range();
    put(&f.raw, 0, range.min().get(), range.max().get(), bytes);
    let late = Some((bytes.to_vec(), None, lsr_core::WriteMode::New));
    f.recorder.landed_late(vec![(key, late)]);
}

/// An older content that lands late after a rollback took the newer one is told from it: later
/// files may be built on the one that went. One the engine sends then is its own doing, and a
/// newer content put after a rollback took the older one is the only one the key may hold
/// (docs/decisions/D718.md, D724.md). A snapshot the rollback took covers the key no more.
#[test]
fn an_older_content_landing_after_a_rollback_took_the_newer_is_one_of_two() {
    let key = fkey(0, 2, 2);
    let newer = ltx_pages(2, 2, TWO_PAGES[1], Some(origin(2, 2)));
    let sent = |then: &dyn Fn(&Fixture)| {
        let f = two_page_fixture();
        put(
            &f.store,
            9,
            1,
            2,
            &ltx_pages(1, 2, &[(1, 11), (2, 21)], None),
        );
        f.recorder.rolled_back(&[key, fkey(9, 1, 2)], true);
        then(&f);
        sent_twice_of(&f.model, &f.recorder, &[key])
    };
    let late = sent(&|f| land(f, key, &older_two()));
    let [one] = late.as_slice() else {
        panic!("{late:?}");
    };
    assert_eq!((one.contents.len(), one.snapshots.len()), (2, 0));
    assert!(sent(&|f| put(&f.store, 0, 2, 2, &older_two())).is_empty());
    assert!(sent(&|f| put(&f.store, 0, 2, 2, &newer)).is_empty());
    let both = sent(&|f| {
        land(f, key, &older_two());
        put(&f.store, 0, 2, 2, &older_two());
    });
    assert!(both.is_empty(), "{both:?}");
}

/// The same with the older content at the newest id: it does not continue the file before it, so
/// the restore to that id is refused. The model names the older commit there, which landed last,
/// and the refusal is judged by the newer one's (docs/decisions/D718.md).
#[test]
fn a_refusal_at_the_replaced_key_is_judged_by_the_newer_commit() {
    let f = two_page_fixture();
    let keys = [fkey(0, 3, 3), fkey(0, 4, 4)];
    block_on(f.raw.delete(&keys)).unwrap();
    f.recorder.rolled_back(&keys, true);
    let older = ltx_pages(3, 3, TWO_PAGES[1], Some(origin(2, 2)));
    land(&f, fkey(0, 3, 3), &older);
    let sent = sent_twice_of(&f.model, &f.recorder, &keys);
    let remote = crate::remote::Bucket::Mem(f.raw.clone());
    let lost = BTreeSet::from([txid(3), txid(4)]);
    let judge = |sent_twice: &[SentTwice]| {
        let ground = Ground {
            sent_twice,
            lost: &lost,
            ..Ground::default()
        };
        check_with(&f.model, &f.recorder, &remote, &Acked::new(), ground)
    };
    let done = judge(&sent).unwrap();
    assert!(done.restores_refused_older > 0, "{done:?}");
    let got = judge(&[]).unwrap_err();
    assert!(matches!(got, Violation::BugFault { .. }), "{got:?}");
}
