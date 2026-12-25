use lsr_core::MemStore;
use lsr_ltx::{PageNo, Timestamp};

use super::*;
use crate::oracle::{OlderHeld, Snapshot};
use crate::sqlite::AppCommit;
use crate::testkit::{PAGE, SALTS, fkey, ltx_pages, origin, pgno, ps, put, put_at, txid, wal_end};

fn page(fill: u8) -> Vec<u8> {
    vec![fill; usize::try_from(PAGE).unwrap()]
}

const NOW: Timestamp = Timestamp::from_unix_millis(1_700_000_000_000);

/// A model with one commit of page 1 filled 10, then the database as damage left it (page 1
/// filled 99) adopted on top, and a replica whose snapshot holds the damaged page.
fn damaged() -> (Model, History, MemStore) {
    let mut model = Model::new(PageImage::from_bytes(ps(), &[]));
    let mut history = History::new(&model, NOW, 1, AheadMode::Count);
    let pages: Vec<(PageNo, Vec<u8>)> = vec![(pgno(1), page(10))];
    let app = |frames| AppCommit {
        salts: SALTS,
        end: wal_end(frames),
    };
    model.commit(&pages, 1, app(1), 0);
    history.log_commits(&model, NOW);
    model.vacuum(PageImage::from_bytes(ps(), &page(99)), app(2), 0);
    history.log_commits(&model, NOW);
    let remote = MemStore::new();
    put(&remote, 0, 1, 1, &crate::testkit::ltx(1, 1, 1, 99, None));
    (model, history, remote)
}

/// The model must follow damage to go on, but a restore that gives the damaged state is no
/// node of the history: the world adopted it, no commit made it.
#[test]
fn a_restore_of_a_state_adopted_from_damage_fails() {
    let (model, mut history, remote) = damaged();
    // Adopted as plain truth, the damaged state passes as a node: the hole.
    history
        .judge(
            &crate::restores::Restores::default(),
            &crate::remote::Bucket::Mem(remote.clone()),
            NOW,
            &[],
            Ask::default(),
            None,
        )
        .unwrap();
    history.adopted_corruption(&model);
    let got = history
        .judge(
            &crate::restores::Restores::default(),
            &crate::remote::Bucket::Mem(remote.clone()),
            NOW,
            &[],
            Ask::default(),
            None,
        )
        .unwrap_err();
    assert!(
        matches!(
            got,
            Violation::CorruptionRestored {
                target: RestoreTarget::Latest
            }
        ),
        "{got:?}"
    );
}

/// Commits of two pages: 1 writes both, 2 writes both again, 3 writes page 1 only, so a restore
/// past id 2 takes page 2 from whatever key 2 holds. The replica holds id 1, the older of key 2's
/// two contents (commit 1's pages, the late put that landed over the newer one), and id 3 as
/// `three` gives it, the first frame of a restarted WAL, so that nothing shows key 2 was replaced
/// (docs/decisions/D718.md). Returns the history, the replica, and key 2 as `older_held` reports it with
/// its newer bytes kept.
fn older_two(three: &[(u32, u8)]) -> (History, crate::remote::Bucket, OlderHeld) {
    let commits: [&[(u32, u8)]; 3] = [&[(1, 10), (2, 20)], &[(1, 11), (2, 21)], &[(1, 12)]];
    let mut model = Model::new(PageImage::from_bytes(ps(), &[]));
    let mut history = History::new(&model, NOW, 1, AheadMode::Count);
    for (n, written) in (1..=3_u32).zip(commits) {
        let pages: Vec<(PageNo, Vec<u8>)> = written
            .iter()
            .map(|(p, fill)| (pgno(*p), page(*fill)))
            .collect();
        let app = AppCommit {
            salts: SALTS,
            end: wal_end(n),
        };
        model.commit(&pages, 2, app, 0);
    }
    history.log_commits(&model, NOW);
    let first = origin(1, 1);
    let restarted =
        lsr_ltx::WalOrigin::new(first.offset(), first.size(), SALTS.salt1 + 1, SALTS.salt2)
            .unwrap();
    let remote = MemStore::new();
    put(
        &remote,
        0,
        1,
        1,
        &ltx_pages(1, 1, commits[0], Some(origin(1, 1))),
    );
    put(
        &remote,
        0,
        2,
        2,
        &ltx_pages(2, 2, commits[0], Some(origin(1, 1))),
    );
    put(&remote, 0, 3, 3, &ltx_pages(3, 3, three, Some(restarted)));
    let newer = ltx_pages(2, 2, commits[1], Some(origin(2, 2)));
    let held = OlderHeld {
        key: fkey(0, 2, 2),
        held: crate::store::content_digest(&ltx_pages(2, 2, commits[0], Some(origin(1, 1)))),
        newer: Some(std::sync::Arc::new(newer)),
        snapshots: Vec::new(),
    };
    (history, crate::remote::Bucket::Mem(remote), held)
}

/// What a restore of `AsOf(instant)` builds from `remote` and the transaction it reaches.
fn as_of(remote: &crate::remote::Bucket, instant: i64) -> (Digest, Txid) {
    let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(instant));
    restored_digest(remote, target).unwrap().unwrap()
}

/// A restore polled across ticks can read a key after the older of its two contents landed over
/// the newer, which the list of such keys taken at the last oracle check does not show (fresh
/// simulator seed 0x40a33b89b34083ac: "restoring AsOf(1700014222320) gave a state no commit
/// made"). Its answer is judged with the newer content put back, from the list as of the
/// judgment (docs/decisions/D463.md); without that list it is a state no commit made.
#[test]
fn a_concurrent_as_of_past_a_key_holding_its_older_content_is_judged_with_the_newer() {
    let instant = NOW.unix_millis().saturating_add(1);
    let (mut history, remote, held) = older_two(&[(1, 12)]);
    let (digest, reached) = as_of(&remote, instant);
    assert_eq!(reached, txid(3));
    assert!(
        history.log().find(&digest).is_empty(),
        "the restore built a commit's state"
    );
    let stale = history
        .judge_as_of(&remote, Vec::new(), instant, digest, reached)
        .unwrap_err();
    assert!(
        matches!(
            stale,
            Violation::History(lsr_history::Anomaly::NotInHistory { .. })
        ),
        "{stale:?}"
    );
    history
        .judge_as_of(&remote, vec![held], instant, digest, reached)
        .unwrap();
    assert_eq!((history.past_older, history.through_older), (1, 1));
}

/// A snapshot of 1 to 3 ends the limit only for a restore that can use it: one to an instant no
/// later than its created-at time still goes through key 2 and is judged with the newer content put
/// back, and the same answer to a later instant is wrong (docs/decisions/D782.md).
#[test]
fn an_as_of_is_judged_with_the_newer_content_only_where_it_cannot_use_the_snapshot() {
    let instant = NOW.unix_millis().saturating_add(1);
    let (mut history, remote, mut held) = older_two(&[(1, 12)]);
    let crate::remote::Bucket::Mem(raw) = &remote else {
        panic!("the replica is a memory store");
    };
    let sound = ltx_pages(1, 3, &[(1, 12), (2, 21)], None);
    put_at(raw, fkey(9, 1, 3), instant, &sound);
    held.snapshots.push(Snapshot {
        end: txid(3),
        created: Timestamp::from_unix_millis(instant),
    });
    let (digest, reached) = as_of(&remote, instant);
    assert_eq!(reached, txid(3));
    history
        .judge_as_of(&remote, vec![held.clone()], instant, digest, reached)
        .unwrap();
    assert_eq!((history.past_older, history.through_older), (1, 1));
    let later = instant.saturating_add(1);
    let got = history
        .judge_as_of(&remote, vec![held], later, digest, reached)
        .unwrap_err();
    assert!(
        matches!(
            got,
            Violation::History(lsr_history::Anomaly::NotInHistory { .. })
        ),
        "{got:?}"
    );
}

/// With the newer content of key 2 put back, a wrong file later on the same path still fails.
#[test]
fn a_concurrent_as_of_past_a_key_holding_its_older_content_still_fails_on_a_wrong_file() {
    let instant = NOW.unix_millis().saturating_add(1);
    let (mut history, remote, held) = older_two(&[(1, 99)]);
    let (digest, reached) = as_of(&remote, instant);
    let got = history
        .judge_as_of(&remote, vec![held], instant, digest, reached)
        .unwrap_err();
    assert!(
        matches!(
            got,
            Violation::History(lsr_history::Anomaly::NotInHistory { .. })
        ),
        "{got:?}"
    );
}
