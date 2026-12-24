//! What explains a restore that read a key after the overwrite docs/decisions/D604.md accepts
//! landed over it (docs/decisions/D670.md): each guard of [`Runner::newer_landing_explains`],
//! removed, fails one of these.

use lsr_core::RestoreTarget;
use lsr_history::Digest;
use lsr_ltx::Timestamp;

use super::*;
use crate::Hold;
use crate::store::RecorderEvent;

/// What a restore gave: its pages and the transaction it reached.
type Gave = (Digest, Txid);

/// A run whose engine put a course's file over the replica's copy of a key staging lost.
struct Overwritten {
    runner: Runner,
    key: FileKey,
    /// The recorder index of the replace.
    at: usize,
    /// The digest of the second content, the replace's.
    second: u64,
    /// What a restore to the key's id gave before the replace, and gives after it.
    start: Gave,
    now: Gave,
}

/// `commits` commits are replicated, an outside hand deletes the newest `deleted` staged files,
/// the next start finds the store down, and then its reads lie. Every file holds both pages of a two-page database, so
/// the course's file is as long as the replica's, which then reads torn on the short read of its
/// last bytes too (docs/decisions/D766.md).
fn overwritten(seed: u64, commits: usize, deleted: usize) -> Overwritten {
    let mut ops = vec![Op::Shrink { pages: 6 }, Op::UntilPublished];
    for _ in 0..commits {
        ops.extend([
            Op::Commit {
                pages: 2,
                grow: false,
            },
            Op::Shutdown,
        ]);
    }
    ops.extend(std::iter::repeat_n(
        Op::StagingDamage(MetaOp::DeleteNewest),
        deleted,
    ));
    ops.push(Op::Hold {
        hold: Hold::StoreDownAll,
        ticks: 40,
    });
    let mut runner = Runner::configured(Seed::new(seed), &Opts::default());
    for op in &ops {
        runner
            .apply_judged(op)
            .unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    // Any verdict on the run is another judge's; these tests ask this one alone.
    drop(runner.apply(&Op::Hold {
        hold: Hold::LyingReads,
        ticks: 60,
    }));
    let [key] = runner.w.torn_replaced.as_slice() else {
        panic!("one key was replaced: {:?}", runner.w.torn_replaced);
    };
    let key = *key;
    let events = runner.w.remote_recorder.events();
    let puts: Vec<(usize, u64)> = (events.iter().enumerate())
        .filter_map(|(at, event)| match event {
            RecorderEvent::Put {
                key: put, digest, ..
            } if *put == key => Some((at, *digest)),
            RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
        })
        .collect();
    let [(_, first), (at, second)] = puts.as_slice() else {
        panic!("the key was put twice: {puts:?}");
    };
    let (first, at, second) = (*first, *at, *second);
    let to = RestoreTarget::Txid(key.range().max());
    let raw = &runner.w.remote_raw;
    let now = crate::history::restored_digest(raw, to).unwrap().unwrap();
    let body = runner.w.remote_recorder.body(&key, first).unwrap();
    let files = crate::oracle::replica_files(raw);
    let built = crate::oracle::restored_with(raw, &files, &[(key, &body)], to)
        .unwrap()
        .expect("the restore before the replace");
    let start = (built.digest, built.reached);
    assert_ne!(now, start);
    Overwritten {
        runner,
        key,
        at,
        second,
        start,
        now,
    }
}

fn history() -> Overwritten {
    overwritten(2, 2, 1)
}

impl Overwritten {
    fn explains(&self, target: RestoreTarget, began: usize, start: Gave, got: Gave) -> bool {
        self.runner
            .newer_landing_explains(target, began, start, got)
            .unwrap()
    }

    /// The restore that began just before the replace and read the key just after it.
    fn explained(&self) -> bool {
        self.explains(RestoreTarget::Latest, self.at, self.start, self.now)
    }
}

#[test]
fn a_latest_or_txid_restore_across_the_replace_is_explained() {
    let h = history();
    assert!(h.explained());
    assert!(h.explains(RestoreTarget::Txid(h.now.1), h.at, h.start, h.now));
}

/// The same difference in an `AsOf` restore is a commit made after the instant.
#[test]
fn an_as_of_restore_across_the_replace_is_not_explained() {
    let h = history();
    let instant = RestoreTarget::AsOf(Timestamp::from_unix_millis(1_700_000_000_001));
    assert!(!h.explains(instant, h.at, h.start, h.now));
}

/// A restore that began after the replace found it there.
#[test]
fn a_restore_begun_after_the_replace_is_not_explained() {
    let h = history();
    let after = h.at.saturating_add(1);
    assert!(!h.explains(RestoreTarget::Latest, after, h.start, h.now));
}

/// Committed pages that are not what the replica gives.
#[test]
fn pages_the_replica_does_not_give_are_not_explained() {
    let h = history();
    assert!(!h.explains(RestoreTarget::Latest, h.at, h.start, h.start));
}

/// Committed pages at the start that the first content does not give back.
#[test]
fn a_start_the_first_content_does_not_give_is_not_explained() {
    let h = history();
    assert!(!h.explains(RestoreTarget::Latest, h.at, h.now, h.now));
}

/// The restores stopped at different transactions, or below the key.
#[test]
fn a_restore_that_reached_another_transaction_is_not_explained() {
    let h = history();
    let below = Txid::new(h.key.range().min().get() - 1).expect("a key above transaction 1");
    let target = RestoreTarget::Latest;
    assert!(!h.explains(target, h.at, (h.start.0, below), h.now));
    assert!(!h.explains(target, h.at, (h.start.0, below), (h.now.0, below)));
}

/// The runner did not excuse the overwrite, so it is the engine's.
#[test]
fn a_replace_the_runner_did_not_excuse_explains_nothing() {
    let mut h = history();
    h.runner.w.torn_replaced.clear();
    assert!(!h.explained());
    // Nor does the other excuse for two contents stand in for it.
    h.runner.w.staged_deleted.push(h.key);
    assert!(!h.explained());
}

/// A later process that had lost its staging sent the key again over an earlier process's late
/// put: the limit docs/decisions/D600.md accepts, held to the same proof.
#[test]
fn a_key_a_later_process_sent_again_is_explained() {
    let mut h = history();
    h.runner.w.torn_replaced.clear();
    h.runner.w.remote_recorder.note_resent_later(h.key);
    assert!(h.explained());
}

/// One file put by hand: every page of the run's commit `of` (1 is its first), named by its WAL
/// range, with page 1 filled with `fill` when given, or with the pages of the commit `pages`.
#[derive(Clone, Copy)]
struct Put {
    of: usize,
    pages: usize,
    fill: Option<u8>,
}

const fn whole(of: usize) -> Put {
    Put {
        of,
        pages: of,
        fill: None,
    }
}

const fn spoiled(of: usize) -> Put {
    Put {
        of,
        pages: of,
        fill: Some(7),
    }
}

/// Two replicated commits, then the next transaction put twice by hand: `first`, then `second`
/// over it. The key is marked as the excused overwrite.
fn put_twice(first: Put, second: Put) -> Overwritten {
    use lsr_core::conformance::block_on;
    use lsr_core::{Level, ObjectStore, Upload, WriteMode};
    use lsr_ltx::{Encoder, Header, HeaderFields, PageNo, TxidRange, WalOrigin};

    let mut runner = Runner::configured(Seed::new(1), &Opts::default());
    let commit = Op::Commit {
        pages: 1,
        grow: false,
    };
    for op in [commit.clone(), Op::Settle, commit, Op::Settle] {
        runner.apply(&op).unwrap_or_else(|v| panic!("{op:?}: {v}"));
    }
    let files = crate::oracle::replica_files(&runner.w.remote_raw);
    let newest = crate::oracle::newest_of(&files).expect("a replicated commit");
    let id = Txid::new(newest.get().saturating_add(1)).unwrap();
    let range = TxidRange::new(id, id).unwrap();
    let key = FileKey::new(Level::ZERO, range);
    let stamp = Timestamp::from_unix_millis(1);
    let put = |put: Put| {
        let commit = &runner.w.model.commits()[put.of];
        let image = &runner.w.model.commits()[put.pages].image;
        let size = image.page_size();
        let (salts, end) = (commit.salts, commit.end.get());
        let wal = WalOrigin::new(32, end.saturating_sub(32), salts.salt1, salts.salt2);
        let header = Header::new(HeaderFields {
            tracked: false,
            page_size: size,
            commit: image.db_size(),
            txids: range,
            timestamp: stamp,
            pre_apply: None,
            wal: Some(wal.unwrap()),
            node_id: 0,
        })
        .unwrap();
        let mut file = Encoder::new(Vec::new(), header).unwrap();
        for pgno in 1..=image.db_size() {
            let page = match put.fill {
                Some(fill) if pgno == 1 => vec![fill; size.bytes()],
                Some(_) | None => image.page(pgno).unwrap().to_vec(),
            };
            file.write_page(PageNo::new(pgno, size).unwrap(), &page)
                .unwrap();
        }
        let bytes = file.finish(None).unwrap().0;
        block_on(async {
            let store = &runner.w.remote;
            let mut up = (store.begin_upload(&key, stamp, WriteMode::Replace).await).unwrap();
            up.write(&bytes).await.unwrap();
            up.commit().await.unwrap();
        });
        let to = RestoreTarget::Txid(id);
        crate::history::restored_digest(&runner.w.remote_raw, to)
            .unwrap()
            .unwrap()
    };
    let start = put(first);
    let at = runner.w.remote_recorder.len();
    let now = put(second);
    let sent =
        crate::oracle::sent_twice_of(&runner.w.model, &runner.w.remote_recorder, &[key]).remove(0);
    let commits: Vec<_> = sent.contents.iter().map(|(_, commit)| *commit).collect();
    let of = |put: Put| Some(runner.w.model.commits()[put.of].id);
    assert_eq!(commits, [of(first), of(second)]);
    runner.w.torn_replaced.push(key);
    Overwritten {
        runner,
        key,
        at,
        second: sent.contents[1].0,
        start,
        now,
    }
}

/// A course stages what came after the first content: a second content of an older commit is a
/// course that staged stale pages.
#[test]
fn a_replace_by_an_older_commit_is_not_explained() {
    assert!(put_twice(whole(1), whole(2)).explained());
    assert!(!put_twice(whole(2), whole(1)).explained());
}

/// Pages no commit left are wrong on either side of the replace, whatever the file names.
#[test]
fn pages_no_commit_left_are_not_explained() {
    assert!(!put_twice(whole(1), spoiled(2)).explained());
    assert!(!put_twice(spoiled(1), whole(2)).explained());
}

/// The second content gives back an earlier commit's pages, not those of the commit it names: what
/// a restore meets when staging lost more than its newest file (docs/decisions/D643.md).
#[test]
fn pages_of_another_commit_than_the_second_content_names_are_not_explained() {
    let stale = Put {
        of: 2,
        pages: 0,
        fill: None,
    };
    assert!(!put_twice(whole(1), stale).explained());
}

/// Puts `bytes` over `h`'s key as the engine does, whatever the commit answers.
fn put_over(h: &Overwritten, bytes: &[u8]) {
    use lsr_core::{ObjectStore, Upload};
    lsr_core::conformance::block_on(async {
        let at = Timestamp::from_unix_millis(1);
        let mode = lsr_core::WriteMode::Replace;
        let mut up = (h.runner.w.remote.begin_upload(&h.key, at, mode).await).unwrap();
        up.write(bytes).await.unwrap();
        drop(up.commit().await);
    });
}

/// A restore that began after the second content first landed is not explained by its landing
/// again.
#[test]
fn a_second_content_put_again_explains_no_later_restore() {
    let h = history();
    let began = h.runner.w.remote_recorder.len();
    let second = h.runner.w.remote_recorder.body(&h.key, h.second).unwrap();
    put_over(&h, &second);
    assert!(h.runner.w.remote_recorder.len() > began);
    assert!(!h.explains(RestoreTarget::Latest, began, h.start, h.now));
}

/// The excuse is for two contents, not three.
#[test]
fn a_key_sent_a_third_content_explains_nothing() {
    let h = history();
    put_over(&h, b"a third content");
    // The second content again, so the replica gives what it gave.
    let second = h.runner.w.remote_recorder.body(&h.key, h.second).unwrap();
    put_over(&h, &second);
    assert!(!h.explained());
}
