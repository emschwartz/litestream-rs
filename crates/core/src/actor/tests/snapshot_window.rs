//! One snapshot a window on a bucket that lists whole seconds: a snapshot begun in the
//! window's first second is listed at the window's start, and a bucket clock behind the
//! host's lists it before the window opened.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test clocks are small bounded values"
)]

use std::collections::BTreeSet;

use super::*;

const DAY: i64 = 86_400_000;
/// A midnight, where a daily snapshot window opens.
const OPENS: i64 = 19_000 * DAY;

/// The actor on a bucket whose clock is `behind` the host's, and the files it has listed.
struct Host {
    rig: Rig,
    actor: Actor,
    behind: i64,
    seen: BTreeSet<FileKey>,
}

impl Host {
    fn new(behind: i64) -> Self {
        let mut rig = Rig::new();
        rig.remote.inner = MemStore::with_listed_last_modified();
        Self {
            rig,
            actor: Actor::new(cfg()),
            behind,
            seen: BTreeSet::new(),
        }
    }

    /// Runs from `now` as the replicator thread would, a tick and then the actor's own wake,
    /// until the next wake is past `until`. Each new replica file is listed as the bucket
    /// lists it: its clock when the upload began, in whole seconds.
    fn run(&mut self, mut now: i64, until: i64) {
        for _ in 0..1000 {
            let tick = self.rig.tick(&mut self.actor, now);
            for file in self.rig.remote.inner.stored() {
                if self.seen.insert(file.key) {
                    let listed = (now - self.behind).div_euclid(1000) * 1000;
                    self.rig
                        .remote
                        .inner
                        .set_last_modified(&file.key, ts(listed));
                }
            }
            match next_of(&tick) {
                Some(Next::Now) => {}
                Some(Next::At(at)) if at.unix_millis() <= until => now = now.max(at.unix_millis()),
                Some(Next::At(_) | Next::OnWalChange) => return,
                None => panic!("stopped: {tick:?}"),
            }
        }
        panic!("never went quiet by {until}");
    }
}

/// How many level-9 files are uploaded from the window's opening on, by a database that was
/// written the evening before and is written once more after the window's snapshot.
fn snapshots_in_one_window(behind: i64) -> usize {
    let mut host = Host::new(behind);
    let evening = OPENS - 3_600_000;
    host.run(evening, evening + 60_000);
    host.rig.commit(2);
    host.run(evening + 60_000, OPENS - 1);
    let mark = host.rig.remote.requests_made();
    host.run(OPENS, OPENS + 10_000);
    host.rig.commit(3);
    host.run(OPENS + 10_000, OPENS + 600_000);
    let bill = host.rig.remote.requests_from(mark);
    bill.get(&(Request::Put, Level::SNAPSHOT.get()))
        .copied()
        .unwrap_or(0)
}

#[test]
fn a_snapshot_begun_in_its_windows_first_second_is_the_only_one() {
    assert_eq!(snapshots_in_one_window(0), 1);
}

#[test]
fn a_bucket_clock_behind_the_hosts_does_not_repeat_the_snapshot() {
    assert_eq!(snapshots_in_one_window(5000), 1);
}
