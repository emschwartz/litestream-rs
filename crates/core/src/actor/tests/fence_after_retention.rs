//! Failover with the old host still alive, judged after level-0 retention ran on the new host's
//! history. Level-0 puts are create-only, so the old host is fenced only by a level-0 key the
//! new host still holds. Retention deletes the level-0 files a compacted level covers but never a
//! level's last file, and its age anchor never passes the replica's newest created-at time, which a
//! quiet writer does not move (`crate::maintain` retain): either rule alone keeps the new host's
//! newest level-0 file here, and that file is the fence. Without it the old host's relist finds
//! the replica's newest transaction at a higher level only, nothing at level 0 to read back
//! against its staged copy (`crate::upload` `list_step`), and its puts into the emptied keys are
//! all accepted.
//!
//! The judge reads only what the hosts committed: every commit fills page 1 with its own byte,
//! the old host's backlog with bytes no state of the new host's holds, so a restore names the
//! history it came from by its content.

use super::*;

/// Page 1 of every commit the old host makes while it is cut off: content the new host's
/// history never holds.
const A_BACKLOG: std::ops::Range<u8> = 50..58;
/// Page 1 of the new host's first commit, made before it starts, then of each one after.
const B_COMMITS: [u8; 4] = [100, 101, 102, 103];
/// Page 1 of each past state of the replica that plans: A's first file, then B's four commits.
const B_STATES: [u8; 5] = [1, 100, 101, 102, 103];
/// The ten minutes past the new host's last commit in which it sits quiet: twice the level-0
/// retention of [`go_like`], and past the level-1 and level-2 compaction windows.
const QUIET: i64 = 600_000;

/// How the old host lost the store.
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// Before it began a put: its next step on the store is a put of the next id.
    BeforePut,
    /// During the commit of a put that never published: its next step is a listing.
    AtCommit,
}

struct Failover {
    a: Rig,
    host_a: Actor,
    b: Rig,
    host_b: Actor,
    now: i64,
}

fn ranges_at(store: &Counting, level: u8) -> Vec<(u64, u64)> {
    Rig::files(store, Level::new(level).unwrap())
        .iter()
        .map(|f| (f.key.range().min().get(), f.key.range().max().get()))
        .collect()
}

/// Page 1 of the replica's level-0 file for transaction `n`, as its bytes hold it.
fn page_one_at(store: &Counting, n: u64) -> u8 {
    let all = ReadLen::new(ReadLen::MAX_RAW).unwrap();
    let bytes = block_on(store.inner.read(&l0(n), 0, all)).unwrap();
    let mut decoder = ReadDecoder::new(&bytes[..]);
    let mut first = None;
    while let Some(event) = decoder.next_event().unwrap() {
        if let lsr_ltx::Event::Page(page) = event
            && page.pgno() == pg(1)
        {
            first = page.data().first().copied();
        }
    }
    first.unwrap()
}

/// Host A replicates through transaction 2, loses the store as `cut` says, and stages eight
/// commits while cut off. Host B restores the replica (its database is A's at 2, with the
/// takeover record `lsr restore` writes), starts with a WAL of its own, writes four commits
/// (ids 3 to 6, the first a snapshot), and goes quiet past level-0 retention.
fn cut_off_past_retention(cut: Cut) -> Failover {
    let mut a = Rig::new();
    let mut host_a = Actor::new(go_like());
    a.settle(&mut host_a, T0);
    a.commit(2);
    a.settle(&mut host_a, T0 + 10);
    assert_eq!(host_a.engine.reach.confirmed().map(Txid::get), Some(2));
    match cut {
        Cut::BeforePut => a.remote.cut_off.store(true, Ordering::SeqCst),
        Cut::AtCommit => a.remote.cuts_at_commit.store(true, Ordering::SeqCst),
    }
    // One clock for both hosts: each tick is at or after every tick before it, on either host.
    let mut now = T0 + 20;
    for n in A_BACKLOG {
        a.commit(n);
        let seen = a.follow(&mut host_a, now, 5);
        no_stop(&seen);
        let woken = seen
            .iter()
            .filter_map(next_of)
            .filter_map(|next| match next {
                Next::At(at) => Some(at.unix_millis()),
                Next::Now | Next::OnWalChange => None,
            });
        now = woken.fold(now, i64::max).saturating_add(1);
    }
    assert!(a.remote.cut_off.load(Ordering::SeqCst), "{cut:?}");
    assert_eq!(
        staged(&a).last(),
        Some(&10),
        "A staged a backlog through 10"
    );
    assert_eq!(host_a.engine.reach.confirmed().map(Txid::get), Some(2));

    let mut b = Rig::new();
    // B's own wrapper over the same bucket: A's cut does not reach it.
    b.remote = Counting {
        inner: a.remote.inner.clone(),
        ..Counting::default()
    };
    b.wal = FakeWal::new(
        PS,
        Salts {
            salt1: 77,
            salt2: 88,
        },
    );
    b.db.link(&b.wal);
    b.ck = FakeCheckpointer::new(b.wal.clone());
    b.db.write_page(pg(1), &vec![2; PS.bytes()]);
    let restored_through = crate::TakeoverRecord::through(Txid::new(2).unwrap());
    b.takeover = Some(restored_through);
    let mut host_b = Actor::new(go_like());
    host_b.remember_takeover(restored_through);
    let mut seen_b = Vec::new();
    // Each commit settles at its own time, more than level-0 retention after the one before, so
    // every file but the newest is old enough for retention to delete.
    for n in B_COMMITS {
        b.commit(n);
        seen_b.extend(b.settle(&mut host_b, now));
        now = now.saturating_add(600_000);
    }
    let quiet_until = now.saturating_add(QUIET);
    while now < quiet_until {
        now = now.saturating_add(60_000);
        seen_b.extend(b.follow(&mut host_b, now, 50));
    }
    no_stop(&seen_b);
    assert_eq!(host_b.engine.reach.confirmed().map(Txid::get), Some(6));
    // Retention ran: B's level-0 files 3 to 5 are gone, covered by level 1. What stays is B's
    // newest file, 6, the fence, and A's first file at 1, which no level-1 file will cover.
    //X
    assert_eq!(ranges_at(&b.remote, 0), vec![(1, 1), (6, 6)]);
    assert_eq!(
        ranges_at(&b.remote, 1),
        vec![(2, 3), (4, 4), (5, 5), (6, 6)]
    );
    assert_eq!(page_one_at(&b.remote, 6), 103, "the fence is B's own file");
    Failover {
        a,
        host_a,
        b,
        host_b,
        now,
    }
}

/// A reaches the store again: it stops for another writer in the ticks it takes.
fn a_returns(fo: &mut Failover) -> usize {
    fo.a.remote.cut_off.store(false, Ordering::SeqCst);
    let from = fo.a.remote.requests_made();
    let seen = fo.a.follow(&mut fo.host_a, fo.now, 100);
    assert_eq!(
        seen.last(),
        Some(&Tick::Stopped(StopCause::OtherWriter)),
        "{seen:?}"
    );
    assert_eq!(fo.host_a.phase(), Phase::Stopped(StopCause::OtherWriter));
    from
}

fn puts_from(store: &Counting, from: usize) -> usize {
    store
        .requests
        .lock()
        .unwrap()
        .iter()
        .skip(from)
        .filter(|(request, _)| *request == Request::Put)
        .count()
}

/// The replica restores B's history and nothing of A's backlog: its newest state is B's
/// database page for page (`newest` on page 1, the pages B restored from A below it), and every
/// past transaction that plans restores a state no commit of A's backlog made. Returns page 1 of
/// each past state that planned, oldest first.
fn the_replica_is_bs(rig: &Rig, newest: u8) -> Vec<u8> {
    let sink = MemSink::new();
    block_on(restore(
        &rig.remote.inner,
        RestoreTarget::Latest,
        sink.clone(),
    ))
    .unwrap();
    let db = sink.published().unwrap();
    assert_eq!(db.page_count(), 3);
    assert_eq!(db.page(1), Some(vec![newest; PS.bytes()]));
    assert_eq!(db.page(2), Some(vec![2; PS.bytes()]));
    assert_eq!(db.page(3), Some(vec![3; PS.bytes()]));
    let tip = block_on(Inventory::load(&rig.remote.inner))
        .unwrap()
        .newest()
        .unwrap()
        .get();
    let mut states = Vec::new();
    for n in 1..=tip {
        let sink = MemSink::new();
        let target = RestoreTarget::Txid(Txid::new(n).unwrap());
        // A point inside B's snapshot does not plan; that is a refusal, never a wrong state.
        if block_on(restore(&rig.remote.inner, target, sink.clone())).is_err() {
            continue;
        }
        let page = sink.published().unwrap().page(1).unwrap();
        assert!(
            !A_BACKLOG.contains(&page[0]),
            "txid {n} restored A's {}",
            page[0]
        );
        states.push(page[0]);
    }
    states
}

/// B goes on: its next commit is uploaded under the next id and accepted, and the replica
/// restores it.
fn b_goes_on(fo: &mut Failover) {
    fo.b.commit(120);
    fo.now = fo.now.saturating_add(1_000);
    let seen = fo.b.follow(&mut fo.host_b, fo.now, 50);
    no_stop(&seen);
    assert!(
        seen.iter().any(|tick| matches!(
            event(tick),
            Some(Event::Uploaded(Did::Put(info))) if info.key == l0(7)
        )),
        "{seen:?}"
    );
    assert_eq!(fo.host_b.engine.reach.confirmed().map(Txid::get), Some(7));
    assert_eq!(the_replica_is_bs(&fo.b, 120).last(), Some(&120));
}

/// Path (a): A's put of 3 failed unpublished at its commit, so A lists before it puts again.
/// Its relist finds B's level-0 file at 6, which retention kept, reads it back against its
/// own staged 6, finds them different, and stops: it puts nothing and confirms nothing past 2.
#[test]
fn a_writer_cut_off_past_retention_that_lists_first_stops() {
    let mut fo = cut_off_past_retention(Cut::AtCommit);
    let from = a_returns(&mut fo);
    assert_eq!(puts_from(&fo.a.remote, from), 0, "A listed before any put");
    assert_eq!(fo.host_a.engine.reach.confirmed().map(Txid::get), Some(2));
    assert_eq!(ranges_at(&fo.b.remote, 0), vec![(1, 1), (6, 6)]);
    assert_eq!(the_replica_is_bs(&fo.b, 103), B_STATES);
    b_goes_on(&mut fo);
}

/// Path (b): A's next step is a put. Its puts of 3 to 5 land in the keys retention emptied,
/// since B's keys there are gone. Its put of 6 is refused by B's file, which retention kept, and
/// A stops. What A left at level 0 holds its own backlog under ids B's level 1 holds; no restore
/// takes it, and B's next pass removes it.
#[test]
fn a_writer_cut_off_past_retention_that_puts_first_stops() {
    let mut fo = cut_off_past_retention(Cut::BeforePut);
    let from = a_returns(&mut fo);
    assert_eq!(
        puts_from(&fo.a.remote, from),
        4,
        "3 to 5 accepted, 6 refused"
    );
    assert_eq!(
        fo.host_a.engine.reach.confirmed().map(Txid::get),
        Some(5),
        "A confirmed its own puts and not B's 6"
    );
    assert_eq!(
        ranges_at(&fo.b.remote, 0),
        vec![(1, 1), (3, 3), (4, 4), (5, 5), (6, 6)]
    );
    let left: Vec<u8> = (3..=5).map(|n| page_one_at(&fo.b.remote, n)).collect();
    assert_eq!(left, vec![50, 51, 52], "A's backlog under B's ids");
    assert_eq!(page_one_at(&fo.b.remote, 6), 103, "B's fence stands");
    assert_eq!(the_replica_is_bs(&fo.b, 103), B_STATES);
    b_goes_on(&mut fo);
    assert_eq!(
        ranges_at(&fo.b.remote, 0),
        vec![(1, 1), (7, 7)],
        "B's retention removed what A left, and 6 once 7 stood after it"
    );
}
