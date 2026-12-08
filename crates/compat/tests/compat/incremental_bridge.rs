//! The incremental bridge (docs/decisions/D426.md) against pinned Go. A start that cannot show
//! that the process before it sent nothing at the replica's next id `T + 1`, but whose WAL
//! vouches for the replica's newest file `T`, stages the changes since `T` as one file of two
//! ids, `0000/(T+1)-(T+2)`, then a one-page cap at `T + 3`. The dead process's put of `T + 1`,
//! built from a prefix of the same WAL frames, can land beside the bridge.
//!
//! Go's restore takes the file that reaches furthest and never reads the stale file. Go's level
//! compactor (`litestream.Compactor.Compact`, through the dumper's compaction hook) seeks level 0
//! from the id after level 1's newest, so it meets the stale file and then the bridge, which
//! starts at the same id: it refuses that set rather than merge it. These scenarios run Go's
//! restore and compaction over files written here in the shapes the engine writes, and compare
//! restored pages with the Rust engine's restore:
//!
//! - an incremental bridge and its cap: Go compacts them, and restores right from level 1;
//! - the same with a stale `T + 1` beside the bridge: Go's compaction refuses, restores stay
//!   right;
//! - a bridge with nothing new: one page as the database already holds it.
//!
//! Before these, Go's compaction over a two-id level-0 file had never been run.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test code: an overflow panic is a test failure, which is what a test wants"
)]

use std::path::Path;
use std::process::Command;

use lsr_compat::{GoVersion, go_binary, go_dump_binary, hash_pages, restore_replica};
use lsr_core::needs::{Resource, must};
use lsr_core::{RestoreTarget, file_name};
use lsr_ltx::{
    Encoder, Header, HeaderFields, PageNo, PageSize, Timestamp, Txid, TxidRange, WalOrigin,
};

const PAGE: u32 = 4096;

fn page_size() -> PageSize {
    PageSize::new(PAGE).unwrap()
}

/// The pages of a real SQLite database of several tables (a page each), so a restored file
/// opens and there are pages enough for the scenarios to change apart.
pub(crate) fn base_pages(dir: &Path) -> Vec<Vec<u8>> {
    let path = dir.join("model.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA page_size = 4096; CREATE TABLE a (x); CREATE TABLE b (x); CREATE TABLE c (x);
         CREATE TABLE d (x); INSERT INTO a VALUES ('a');",
    )
    .unwrap();
    drop(db);
    let pages: Vec<Vec<u8>> = std::fs::read(&path)
        .unwrap()
        .chunks(usize::try_from(PAGE).unwrap())
        .map(<[u8]>::to_vec)
        .collect();
    assert!(pages.len() >= 5, "{} pages", pages.len());
    pages
}

/// `pages` with page `n`'s last bytes set to `byte`: a change past SQLite's own data, so the
/// database stays valid.
pub(crate) fn touched(pages: &[Vec<u8>], n: u32, byte: u8) -> Vec<Vec<u8>> {
    let mut out = pages.to_vec();
    let page = &mut out[usize::try_from(n - 1).unwrap()];
    let len = page.len();
    page[len - 8..].fill(byte);
    out
}

/// Writes one untracked file of the replica in `dir`: the `changed` pages of `after`, over
/// `min..=max` at `level`, created at `at` seconds into the scenario.
pub(crate) fn put(
    dir: &Path,
    level: u8,
    ids: (u64, u64),
    after: &[Vec<u8>],
    changed: &[u32],
    at: i64,
) {
    put_at(
        dir,
        level,
        ids,
        after,
        changed,
        (at, WalOrigin::new(0, 0, 0, 0)),
    );
}

/// [`put`] whose header names `wal` as the WAL bytes it came from.
pub(crate) fn put_at(
    dir: &Path,
    level: u8,
    (min, max): (u64, u64),
    after: &[Vec<u8>],
    changed: &[u32],
    (at, wal): (i64, Option<WalOrigin>),
) {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    let header = Header::new(HeaderFields {
        tracked: false,
        page_size: page_size(),
        commit: u32::try_from(after.len()).unwrap(),
        txids: range,
        timestamp: Timestamp::from_unix_millis(1_700_000_000_000 + at * 1000),
        pre_apply: None,
        wal,
        node_id: 0,
    })
    .unwrap();
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for n in changed {
        let page = &after[usize::try_from(*n - 1).unwrap()];
        encoder
            .write_page(PageNo::new(*n, page_size()).unwrap(), page)
            .unwrap();
    }
    let path = dir.join("replica").join("ltx").join(level.to_string());
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join(file_name(range)), encoder.finish(None).unwrap().0).unwrap();
}

/// The replica both scenarios start from, at `T = 2`: a snapshot and one change at level 0,
/// and level 1 compacted through `T` (so Go's next compaction seeks level 0 from `T + 1`, as
/// in a running replica). Returns the database at `T`.
fn through_t(dir: &Path) -> Vec<Vec<u8>> {
    let s0 = base_pages(dir);
    let all: Vec<u32> = (1..=u32::try_from(s0.len()).unwrap()).collect();
    put(dir, 0, (1, 1), &s0, &all, 1);
    let s1 = touched(&s0, 2, 0x11);
    put(dir, 0, (2, 2), &s1, &[2], 2);
    put(dir, 1, (1, 2), &s1, &all, 2);
    s1
}

/// How Go's compaction of level 0 into level 1 ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GoCompaction {
    /// It wrote one file over this range, as Go prints the ids.
    Wrote(String, String),
    /// Go's error.
    Refused(String),
}

pub(crate) fn go_compact(dir: &Path) -> GoCompaction {
    let dump = must(Resource::GoBuilds, || {
        go_dump_binary().map_err(|e| e.to_string())
    });
    let output = Command::new(dump)
        .env("LSR_COMPACT", "1")
        .arg(dir.join("replica"))
        .arg("1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let out: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    match out["error"].as_str() {
        Some(error) => GoCompaction::Refused(error.to_owned()),
        None => GoCompaction::Wrote(
            out["min_txid"].as_str().unwrap().to_owned(),
            out["max_txid"].as_str().unwrap().to_owned(),
        ),
    }
}

/// Go's restore of the replica in `dir` to `txid` (or the latest), as pages.
pub(crate) fn go_restore(dir: &Path, txid: Option<u64>) -> Vec<Vec<u8>> {
    let go = must(Resource::GoBuilds, || {
        go_binary(GoVersion::Head).map_err(|e| e.to_string())
    });
    let out = dir.join("go-restored.db");
    let _gone = std::fs::remove_file(&out);
    let mut cmd = Command::new(go);
    cmd.arg("restore").arg("-o").arg(&out);
    if let Some(txid) = txid {
        cmd.arg("-txid").arg(format!("{txid:016x}"));
    }
    let output = cmd
        .arg(format!("file://{}", dir.join("replica").display()))
        .env_clear()
        .env("HOME", dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "Go restore to {txid:?}: {output:?}"
    );
    pages_of(&out)
}

/// The Rust engine's restore of the replica in `dir`, as pages.
pub(crate) fn rust_restore(dir: &Path, target: RestoreTarget) -> Vec<Vec<u8>> {
    let out = dir.join("rs-restored.db");
    let _gone = std::fs::remove_file(&out);
    restore_replica(&dir.join("replica"), target, &out)
        .unwrap()
        .unwrap();
    pages_of(&out)
}

fn pages_of(path: &Path) -> Vec<Vec<u8>> {
    hash_pages(path).unwrap();
    std::fs::read(path)
        .unwrap()
        .chunks(usize::try_from(PAGE).unwrap())
        .map(<[u8]>::to_vec)
        .collect()
}

/// Go and Rust restore `want` at the latest state, at the bridge's last id and at the cap's.
fn restores(dir: &Path, want: &[Vec<u8>]) {
    for txid in [None, Some(4), Some(5)] {
        assert_eq!(go_restore(dir, txid), want, "Go restore to {txid:?}");
        let target = txid.map_or(RestoreTarget::Latest, |n| {
            RestoreTarget::Txid(Txid::new(n).unwrap())
        });
        assert_eq!(rust_restore(dir, target), want, "Rust restore to {txid:?}");
    }
}

/// [`restores`], then Go compacts level 0 from `T + 1` (the bridge and the cap) into one
/// level-1 file, and with level 0 gone both restore `want` from level 1.
fn restores_compacts_and_restores(dir: &Path, want: &[Vec<u8>]) {
    restores(dir, want);
    assert_eq!(
        go_compact(dir),
        GoCompaction::Wrote("0000000000000003".to_owned(), "0000000000000005".to_owned())
    );
    std::fs::remove_dir_all(dir.join("replica").join("ltx").join("0")).unwrap();
    assert_eq!(
        go_restore(dir, None),
        want,
        "Go restore after Go's compaction"
    );
    assert_eq!(
        rust_restore(dir, RestoreTarget::Latest),
        want,
        "Rust restore after Go's compaction"
    );
}

/// The database at `T`, the stale put's (pages 3 and 4 changed) and the bridge's (page 4
/// changed again, and page 5), so the stale file holds a page the bridge holds newer.
fn stale_and_bridged(t: &[Vec<u8>]) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let stale = touched(&touched(t, 3, 0xa3), 4, 0xa4);
    let bridged = touched(&touched(&stale, 4, 0xb4), 5, 0xb5);
    (stale, bridged)
}

/// The bridge holds every page changed since `T` (3, 4 and 5), then the cap: Go compacts both
/// into level 1 from `T + 1` and every restore, Go's and Rust's, gives the bridge's database.
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn go_compacts_an_incremental_bridge_and_its_cap() {
    let dir = tempfile::tempdir().unwrap();
    let t = through_t(dir.path());
    let (_, bridged) = stale_and_bridged(&t);
    put(dir.path(), 0, (3, 4), &bridged, &[3, 4, 5], 3);
    put(dir.path(), 0, (5, 5), &bridged, &[5], 4);
    restores_compacts_and_restores(dir.path(), &bridged);
}

/// The dead process's put of `T + 1` (pages 3 and 4 as they were at its commit) lands beside
/// the bridge. Every restore, Go's and Rust's, takes the bridge and gives its database. Go's
/// level-0 compaction seeks from `T + 1` and meets the stale file, then the bridge starting at
/// the same id: it refuses the set by name (`compactor.go:152-154` at the pinned commit) and
/// writes nothing, so it never merges the stale pages; the restores stay right.
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn go_refuses_to_compact_a_stale_put_beside_an_incremental_bridge() {
    let dir = tempfile::tempdir().unwrap();
    let t = through_t(dir.path());
    let (stale, bridged) = stale_and_bridged(&t);
    put(dir.path(), 0, (3, 4), &bridged, &[3, 4, 5], 3);
    put(dir.path(), 0, (5, 5), &bridged, &[5], 4);
    put(dir.path(), 0, (3, 3), &stale, &[3, 4], 5);
    restores(dir.path(), &bridged);
    let GoCompaction::Refused(refused) = go_compact(dir.path()) else {
        panic!("Go compacted over the stale file");
    };
    assert!(refused.contains("overlapping transaction ids"), "{refused}");
    let level1 = std::fs::read_dir(dir.path().join("replica").join("ltx").join("1")).unwrap();
    assert_eq!(level1.count(), 1, "Go wrote no level-1 file");
    restores(dir.path(), &bridged);
}

/// With nothing committed since `T`, the bridge is one page as the database already holds it,
/// then the cap: Go compacts both and every restore gives the database at `T`.
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn go_compacts_a_one_page_bridge_and_its_cap_into_the_same_database() {
    let dir = tempfile::tempdir().unwrap();
    let t = through_t(dir.path());
    put(dir.path(), 0, (3, 4), &t, &[5], 3);
    put(dir.path(), 0, (5, 5), &t, &[5], 4);
    restores_compacts_and_restores(dir.path(), &t);
}
