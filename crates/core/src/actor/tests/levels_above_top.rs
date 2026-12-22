//! The levels above the configured top (4 to 8 by default) hold a file only when an earlier
//! configuration or another process left one there. The boot's listing of every level shows
//! which do; a whole maintenance listing lists only those, with the configured levels and the
//! snapshots, so retention still sees a file an earlier configuration stranded there (Go never
//! lists those levels, `store.go:871-879`).

use super::*;

fn lists_at(rig: &Rig, from: usize, level: u8) -> usize {
    rig.remote
        .requests_from(from)
        .get(&(Request::List, level))
        .copied()
        .unwrap_or_default()
}

/// A first start lists each level once, at boot: the initial `[1, 1]` base goes straight to
/// level 9 (Go v0.5.21 #1514), so maintenance needs no second listing for a first snapshot.
/// After a commit past transaction 1, a whole maintenance pass still skips levels 4 to 8.
#[test]
fn a_first_start_lists_the_levels_above_the_top_once() {
    let mut rig = super::first_start::quiet();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    assert_eq!(Rig::files(&rig.remote, Level::SNAPSHOT).len(), 1);
    for level in 0..=9 {
        assert_eq!(lists_at(&rig, 0, level), 1, "level {level}");
    }
    // The first job is still planned from what this engine put; the passes after it list.
    for day in 1..=2_u8 {
        rig.commit(day + 1);
        rig.settle(&mut actor, T0 + i64::from(day) * 86_400_000);
    }
    assert!(lists_at(&rig, 0, 9) >= 2, "no listing after the boot");
    for level in 4..=8 {
        assert_eq!(lists_at(&rig, 0, level), 1, "level {level}");
    }
}

/// A file an earlier configuration left at level 5 keeps level 5 in every whole listing, so
/// retention and the anchor see it; level 4, empty at boot, is listed by the boot alone.
#[test]
fn a_level_above_the_top_that_holds_a_file_is_listed_by_every_whole_listing() {
    let mut rig = super::first_start::quiet();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0);
    let snap = Rig::files(&rig.remote, Level::SNAPSHOT);
    let [first] = snap.as_slice() else {
        panic!("one level-9 file expected: {snap:?}");
    };
    let bytes = super::second_writer::read_whole(&rig.remote.inner, &first.key);
    let stray = FileKey::new(Level::new(5).unwrap(), first.key.range());
    super::second_writer::put_whole(&rig.remote.inner, &stray, &bytes);
    let mark = rig.remote.requests_made();
    let mut actor = Actor::new(cfg());
    rig.settle(&mut actor, T0 + 1_000);
    let whole = lists_at(&rig, mark, 0);
    assert!(
        whole >= 2,
        "the boot and a maintenance pass list level 0: {whole}"
    );
    assert_eq!(lists_at(&rig, mark, 5), whole);
    assert_eq!(lists_at(&rig, mark, 4), 1);
}
