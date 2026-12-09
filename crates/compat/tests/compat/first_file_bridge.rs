//! The first file over an empty replica (docs/decisions/D431.md) against pinned Go. Every start
//! over an empty replica stages the whole database as one level-0 file of two ids,
//! `0000/1-2` (the bridge), then a one-page cap at `0000/3-3`, so no first file `1-1` is ever
//! sent twice with other pages: a dead process's put of `1-1` can land beside the bridge and is
//! never read. These scenarios write the replica in the shapes the engine writes, run Go over it
//! and compare restored pages with the Rust engine's restore:
//!
//! - the bridge and its cap: Go restores at the latest state and at each id, compacts level 0 into
//!   level 1, and restores the same pages from level 1;
//! - the same with a stale `1-1` (an older database) beside the bridge: every restore takes the
//!   bridge; Go's level-0 compaction meets the stale file and then the bridge at the same first
//!   id and refuses the set, writing nothing (as over an incremental bridge, D426);
//! - `live`: each block-encoding Go build starts with a new meta directory over such a replica,
//!   takes its position from the cap, replicates commits, and Go and Rust restore every state.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "test code: an overflow panic is a test failure, which is what a test wants"
)]

use std::path::Path;
use std::process::Command;

use lsr_compat::{GoVersion, go_binary, restore_replica};
use lsr_core::needs::{Resource, must};
use lsr_core::{Level, PlanOutcome, RestoreError, RestoreTarget};
use lsr_ltx::Txid;

use crate::incremental_bridge::{
    GoCompaction, base_pages, go_compact, go_restore, put, put_at, rust_restore, touched,
};

/// Writes the bridge `1-2` (every page of `db`) and its cap `3-3` (one page as `db` holds
/// it) at level 0 of the replica in `dir`, and with `stale` an older database's `1-1` that
/// lands after both.
fn bridged(dir: &Path, db: &[Vec<u8>], stale: Option<&[Vec<u8>]>) {
    let all: Vec<u32> = (1..=u32::try_from(db.len()).unwrap()).collect();
    put(dir, 0, (1, 2), db, &all, 1);
    put(dir, 0, (3, 3), db, &[1], 2);
    if let Some(stale) = stale {
        put(dir, 0, (1, 1), stale, &all, 3);
    }
}

/// Go and Rust restore `want` at the latest state, at the bridge's last id and at the cap's.
fn restores(dir: &Path, want: &[Vec<u8>]) {
    for txid in [None, Some(2), Some(3)] {
        assert_eq!(go_restore(dir, txid), want, "Go restore to {txid:?}");
        let target = txid.map_or(RestoreTarget::Latest, |n| {
            RestoreTarget::Txid(Txid::new(n).unwrap())
        });
        assert_eq!(rust_restore(dir, target), want, "Rust restore to {txid:?}");
    }
}

/// An older database than the bridge's, every page present, as a first file `1-1` is.
fn older(db: &[Vec<u8>]) -> Vec<Vec<u8>> {
    touched(&touched(db, 2, 0xa2), 3, 0xa3)
}

/// The bridge and its cap alone: Go compacts both into one level-1 file `1-3`, and with level 0
/// gone Go and Rust restore the bridge's database from level 1.
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn go_restores_and_compacts_a_first_file_bridge_and_its_cap() {
    let dir = tempfile::tempdir().unwrap();
    let db = base_pages(dir.path());
    bridged(dir.path(), &db, None);
    restores(dir.path(), &db);
    assert_eq!(
        go_compact(dir.path()),
        GoCompaction::Wrote("0000000000000001".to_owned(), "0000000000000003".to_owned())
    );
    std::fs::remove_dir_all(dir.path().join("replica").join("ltx").join("0")).unwrap();
    assert_eq!(go_restore(dir.path(), None), db, "Go restore from level 1");
    assert_eq!(
        rust_restore(dir.path(), RestoreTarget::Latest),
        db,
        "Rust restore from level 1"
    );
}

/// A dead process's put of `1-1` with an older database lands beside the bridge. Every restore
/// takes the bridge. Go's level-0 compaction seeks from id 1, meets the stale file and then the
/// bridge at the same first id, and refuses the set by name (`compactor.go:152-154` at the
/// pinned commit): it writes nothing and never merges the stale pages.
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn go_refuses_to_compact_a_stale_first_file_beside_the_bridge() {
    let dir = tempfile::tempdir().unwrap();
    let db = base_pages(dir.path());
    let stale = older(&db);
    assert_ne!(stale, db);
    bridged(dir.path(), &db, Some(&stale));
    restores(dir.path(), &db);
    let GoCompaction::Refused(refused) = go_compact(dir.path()) else {
        panic!("Go compacted over the stale first file");
    };
    assert!(refused.contains("overlapping transaction ids"), "{refused}");
    let level1 = dir.path().join("replica").join("ltx").join("1");
    assert!(
        std::fs::read_dir(&level1).map_or(true, |files| files.count() == 0),
        "Go wrote no level-1 file"
    );
    restores(dir.path(), &db);
}

/// Id 1, inside the bridge, names no state of the database: no commit was ever given it. Go
/// refuses a restore to it as unavailable and Rust as inside the bridge, so a request for it is
/// an error on both sides, never a shorter or a later history (docs/decisions/D480.md).
#[test]
#[ignore = "runs the pinned Go binaries; just compat"]
fn neither_go_nor_rust_restores_an_id_inside_the_first_file_bridge() {
    let dir = tempfile::tempdir().unwrap();
    let db = base_pages(dir.path());
    bridged(dir.path(), &db, None);
    let go = must(Resource::GoBuilds, || {
        go_binary(GoVersion::Head).map_err(|e| e.to_string())
    });
    let output = Command::new(go)
        .arg("restore")
        .arg("-o")
        .arg(dir.path().join("go-1.db"))
        .args(["-txid", "0000000000000001"])
        .arg(format!("file://{}", dir.path().join("replica").display()))
        .env_clear()
        .env("HOME", dir.path())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && said.contains("txid 0000000000000001 unavailable"),
        "Go restore to 1: {output:?}"
    );
    let rust = restore_replica(
        &dir.path().join("replica"),
        RestoreTarget::Txid(Txid::new(1).unwrap()),
        &dir.path().join("rs-1.db"),
    )
    .unwrap();
    let Err(RestoreError::NoPlan(no)) = &rust else {
        panic!("Rust restore to 1: {rust:?}");
    };
    let PlanOutcome::InsideFile { file, .. } = no.outcome() else {
        panic!("Rust restore to 1: {rust:?}");
    };
    assert_eq!(
        (
            file.level(),
            file.range().min().get(),
            file.range().max().get()
        ),
        (Level::ZERO, 1, 2),
        "Rust names the bridge"
    );
    restores(dir.path(), &db);
}

/// Go replicates over a replica whose first file is the bridge, starting with a new meta
/// directory.
mod live {
    use std::time::Duration;

    use lsr_compat::{
        AppFixture, GoBuild, PageEncoding, Replicator, Shape, Target, builds_in, go_restore,
        rust_restore, wait_staged_past, wait_uploaded, write_config,
    };
    use lsr_core::RestoreTarget;
    use lsr_ltx::Txid;

    use lsr_ltx::WalOrigin;

    use super::{older, put_at};

    const UP: Duration = Duration::from_secs(30);

    /// The database as of now (the file and the WAL, checkpointed in a copy), as pages.
    fn pages(fixture: &AppFixture) -> Vec<Vec<u8>> {
        let copy = fixture.dir().join("bridge-copy.db");
        std::fs::copy(&fixture.db, &copy).unwrap();
        let wal = format!("{}-wal", fixture.db.display());
        std::fs::copy(&wal, format!("{}-wal", copy.display())).unwrap();
        let conn = rusqlite::Connection::open(&copy).unwrap();
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
            .unwrap();
        drop(conn);
        std::fs::read(&copy)
            .unwrap()
            .chunks(usize::try_from(fixture.page_size()).unwrap())
            .map(<[u8]>::to_vec)
            .collect()
    }

    /// Writes what an lsr start over an empty replica leaves when it stops at the WAL's end: the
    /// bridge `1-2` (every page of `db`, from the WAL's start) and the cap `3-3`, the page of the
    /// WAL's last frame as `db` holds it, at the WAL's end and covering no WAL bytes, as the
    /// engine stages it (`sync.rs` `stage_cap`).
    fn bridged(fixture: &AppFixture, db: &[Vec<u8>]) {
        let wal = std::fs::read(format!("{}-wal", fixture.db.display())).unwrap();
        let frame = 24 + usize::try_from(fixture.page_size()).unwrap();
        assert!(
            wal.len() > 32 && (wal.len() - 32) % frame == 0,
            "{} WAL bytes",
            wal.len()
        );
        let be32 = |at: usize| u32::from_be_bytes(wal[at..at + 4].try_into().unwrap());
        let (salt1, salt2) = (be32(16), be32(20));
        let last = be32(wal.len() - frame);
        let end = u64::try_from(wal.len()).unwrap();
        let all: Vec<u32> = (1..=u32::try_from(db.len()).unwrap()).collect();
        put_at(
            fixture.dir(),
            0,
            (1, 2),
            db,
            &all,
            (1, WalOrigin::new(32, end - 32, salt1, salt2)),
        );
        put_at(
            fixture.dir(),
            0,
            (3, 3),
            db,
            &[last],
            (2, WalOrigin::new(end, 0, salt1, salt2)),
        );
    }

    /// `build` starts with no meta directory over the bridge `1-2`, its cap `3-3` and, with
    /// `stale`, an older `1-1` beside them. Its first file follows the cap, and Go and Rust
    /// restore the database at the end and the bridge's at id 3.
    fn go_starts_over_a_first_file_bridge(build: &GoBuild, stale: bool) {
        let name = format!("{} stale={stale}", build.name());
        let bin = build.binary().expect("the build under test is present");
        let mut fixture = AppFixture::create(4096, 71).unwrap();
        fixture.prepare_for_processes(40).unwrap();
        fixture.commit(Shape::Insert { bytes: 300 }).unwrap();
        let db = pages(&fixture);
        let at_bridge = fixture.hash_now().unwrap();
        bridged(&fixture, &db);
        if stale {
            let all: Vec<u32> = (1..=u32::try_from(db.len()).unwrap()).collect();
            put_at(
                fixture.dir(),
                0,
                (1, 1),
                &older(&db),
                &all,
                (3, WalOrigin::new(0, 0, 0, 0)),
            );
        }
        assert!(!fixture.meta.exists(), "{name}: a new meta directory");
        let config = fixture.dir().join("go.yml");
        write_config(&config, &fixture.db, &fixture.replica).unwrap();
        let mut go = Replicator::start(&bin, &config, &fixture.dir().join("go.log")).unwrap();
        go.wait_up(UP).unwrap();
        let mut at = Some(Txid::new(3).unwrap());
        for _ in 0..4 {
            fixture.commit(Shape::Insert { bytes: 300 }).unwrap();
            at = Some(wait_staged_past(&mut go, &fixture, at).unwrap());
        }
        wait_uploaded(&mut go, &fixture).unwrap();
        let log = go.log_text();
        go.stop().unwrap();
        let at_end = fixture.hash_now().unwrap();
        assert_eq!(
            go_restore(&bin, &config, &fixture, Target::Latest, "go-latest.db"),
            at_end,
            "{name}: Go at the end\n{log}"
        );
        assert_eq!(
            rust_restore(&fixture, RestoreTarget::Latest, "rs-latest.db"),
            at_end,
            "{name}: Rust at the end"
        );
        assert_eq!(
            go_restore(&bin, &config, &fixture, Target::Txid { txid: 3 }, "go-3.db"),
            at_bridge,
            "{name}: Go at the cap"
        );
        assert_eq!(
            rust_restore(
                &fixture,
                RestoreTarget::Txid(Txid::new(3).unwrap()),
                "rs-3.db"
            ),
            at_bridge,
            "{name}: Rust at the cap"
        );
    }

    #[test]
    #[ignore = "runs the pinned Go binaries; just compat"]
    fn go_starts_with_a_new_meta_directory_over_a_first_file_bridge() {
        for build in builds_in(PageEncoding::Block) {
            go_starts_over_a_first_file_bridge(&build, false);
            go_starts_over_a_first_file_bridge(&build, true);
        }
    }
}
