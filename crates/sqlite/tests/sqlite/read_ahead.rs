//! A copy of the database file reads it in runs, not a page at a time: the VFS sees one `xRead`
//! per run (`docs/decisions/D454.md`), and every page is the one an on-demand read returns.

use lsr_core::{Checkpointer, PageSource};
use lsr_ltx::PageNo;
use lsr_sqlite::testing::{FaultVfs, FileKind, Op};
use lsr_sqlite::{Sqlite, SqliteConfig};
use rusqlite::{Connection, OpenFlags};
use tempfile::TempDir;

const PAGE: usize = 4096;
const ROWS: u32 = 400;

/// A checkpointed database of about `ROWS` pages, opened by a `Sqlite` over the counting VFS.
fn open() -> (TempDir, FaultVfs, Sqlite, u32) {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("app.db");
    let vfs = FaultVfs::register(&format!("lsr-read-ahead-{}", dir.path().display())).unwrap();
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
    let app = Connection::open_with_flags_and_vfs(&db, flags, vfs.name()).unwrap();
    app.query_row("PRAGMA journal_mode = wal", [], |_row| Ok(()))
        .unwrap();
    app.execute_batch("CREATE TABLE t(v BLOB)").unwrap();
    for _ in 0..ROWS {
        app.execute("INSERT INTO t(v) VALUES (randomblob(4000))", [])
            .unwrap();
    }
    app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .unwrap();
    let mut sqlite = Sqlite::open_with(
        &db,
        &SqliteConfig {
            vfs: Some(vfs.name().to_owned()),
            ..SqliteConfig::default()
        },
    )
    .unwrap();
    let pages = sqlite.page_count().unwrap().get();
    assert!(pages >= ROWS, "{pages} pages");
    drop(app);
    (dir, vfs, sqlite, pages)
}

fn page(n: u32) -> PageNo {
    PageNo::new(n, lsr_ltx::PageSize::new(4096).unwrap()).unwrap()
}

fn reads(vfs: &FaultVfs) -> u32 {
    vfs.calls(FileKind::Main, Op::Read)
}

#[test]
fn a_sequential_copy_is_one_read_per_run_and_the_pages_are_the_same() {
    let (_dir, vfs, mut sqlite, pages) = open();
    let mut buf = vec![0_u8; PAGE];
    // Backwards, no page follows the last: one read each, the bytes on demand.
    vfs.reset_calls();
    let mut alone = Vec::new();
    for n in (1..=pages).rev() {
        sqlite.read_page(page(n), &mut buf).unwrap();
        alone.push(buf.clone());
    }
    alone.reverse();
    assert_eq!(reads(&vfs), pages, "out of order: a read per page");

    vfs.reset_calls();
    for (n, want) in (1..=pages).zip(&alone) {
        sqlite.read_page(page(n), &mut buf).unwrap();
        assert!(buf == *want, "page {n} differs");
    }
    let runs = reads(&vfs);
    assert!(
        runs * 32 <= pages,
        "{pages} pages took {runs} reads, more than one per 32 pages"
    );
    // The run is capped at 256 KiB (64 pages of 4 KiB): fewer reads would mean a bigger buffer.
    assert!(
        runs >= pages.div_ceil(64),
        "{pages} pages took {runs} reads, so a run held more than 256 KiB"
    );
}

#[test]
fn a_renewed_read_lock_drops_the_run() {
    let (_dir, vfs, mut sqlite, _pages) = open();
    let mut buf = vec![0_u8; PAGE];
    sqlite.read_page(page(1), &mut buf).unwrap();
    sqlite.read_page(page(2), &mut buf).unwrap();
    vfs.reset_calls();
    sqlite.read_page(page(3), &mut buf).unwrap();
    assert_eq!(reads(&vfs), 0, "page 3 came from the run");
    sqlite.renew_read().unwrap();
    vfs.reset_calls();
    sqlite.read_page(page(4), &mut buf).unwrap();
    assert_eq!(reads(&vfs), 1, "page 4 was read again under the new hold");
}
