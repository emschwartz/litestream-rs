//! How many level-0 files a level-1 merge reads from the replica: each read is a billed request.
//!
//! Go opens each input on its own: the local file when it opens, else one GET for that file
//! (`compactor.go:316-329`). Go's figures below are read from its code, not measured.

use super::local::run;
use super::newest_replica_file::damage_halfway;
use super::*;

/// When the level-1 merge first runs: the window after the commits.
const MERGE: i64 = T0 + 60_000;
/// Half of the ten minutes a merge over a damaged input is followed for.
const HALF: i64 = 300_000;
/// The input whose staged copy is lost.
const LOST: u64 = 5;

/// Transactions 2 to 9 on the replica and in staging, level 1 empty: the next merge's eight inputs.
fn eight_inputs() -> (Rig, Actor) {
    let (mut rig, mut actor) = caught_up();
    for n in 2..=9 {
        commit_and_settle(&mut rig, &mut actor, n, T0 + 1);
    }
    assert_eq!(staged(&rig), [2, 3, 4, 5, 6, 7, 8, 9]);
    assert_eq!(level_one_max(&rig), None);
    (rig, actor)
}

/// The reads of each input from the replica since the `reads`th read.
fn reads_of_inputs(rig: &Rig, reads: usize) -> Vec<usize> {
    (2..=9)
        .map(|n| rig.remote.reads_from(&l0(n), reads).len())
        .collect()
}

/// The GETs of level-0 files since the `requests`th request.
fn level_zero_gets(rig: &Rig, requests: usize) -> usize {
    let bill = rig.remote.requests_from(requests);
    bill.get(&(Request::Get, 0)).copied().unwrap_or_default()
}

/// Every input has its staged copy: the replica is asked for none. Go: 0 GETs.
#[test]
fn a_merge_with_every_staged_copy_reads_no_input_from_the_replica() {
    let (mut rig, mut actor) = eight_inputs();
    let mark = rig.remote.requests_made();
    rig.settle(&mut actor, MERGE);
    assert_eq!(level_one_max(&rig), Some(9));
    assert_eq!(level_zero_gets(&rig, mark), 0);
}

/// One staged copy is gone, deleted from outside: the merge reads all eight inputs from the
/// replica, each once. Go: 1 GET, of the missing file (`compactor.go:316-329`).
#[test]
fn a_merge_with_one_staged_copy_gone_reads_every_input_from_the_replica() {
    let (mut rig, mut actor) = eight_inputs();
    block_on(rig.staging.inner.delete(&[l0(LOST)])).unwrap();
    let (requests, reads) = (rig.remote.requests_made(), rig.remote.reads_made());
    rig.settle(&mut actor, MERGE);
    assert_eq!(level_one_max(&rig), Some(9));
    assert_eq!(reads_of_inputs(&rig, reads), [1; 8]);
    assert_eq!(level_zero_gets(&rig, requests), 8);
}

/// The same, and the replica's copy of that input is damaged: every attempt reads all eight inputs
/// and fails, and the next comes one level-1 interval (30 seconds) later, as often in the second
/// five minutes as in the first. 10 attempts and 80 GETs in each, 160 in ten minutes. The interval
/// is Go's and does not grow (`docs/decisions/D458.md`). Go: 1 GET an attempt, 20 in ten minutes
/// (`compactor.go:316-329`; a failed merge waits for `NextCompactionAt`, `store.go:652-699`).
#[test]
fn a_merge_over_a_damaged_input_reads_every_input_again_each_interval() {
    let (mut rig, mut actor) = eight_inputs();
    block_on(rig.staging.inner.delete(&[l0(LOST)])).unwrap();
    damage_halfway(&rig, &l0(LOST));
    for from in [MERGE, MERGE + HALF] {
        let (requests, reads) = (rig.remote.requests_made(), rig.remote.reads_made());
        let seen = run(&mut rig, &mut actor, from, from.saturating_add(HALF - 1));
        let failed = seen
            .iter()
            .filter(|tick| degraded_by(tick, DegradedCause::RemoteCorrupt))
            .count();
        assert_eq!(failed, 10, "{seen:?}");
        assert_eq!(reads_of_inputs(&rig, reads), [10; 8]);
        assert_eq!(level_zero_gets(&rig, requests), 80);
    }
    assert_eq!(level_one_max(&rig), None);
}
