//! The last-page match a boot runs on the newest staged level-0 file costs one read of that
//! file, once. Go runs the same match (`lastPageMatch`) on every sync, so after a snapshot the
//! size of the database each sync decodes the whole snapshot again and checkpoints wait on it
//! (benbjohnson/litestream#1508). Here a boot reads the file and keeps the WAL cursor the match
//! yields, and every sync after it resumes from that cursor, reading no staged file it did not
//! write itself.

use super::*;

/// The database's size in pages: a snapshot many times the size of a small commit's file.
const PAGES: u32 = 200;

/// A meta directory whose newest staged level-0 file rewrites every page of a [`PAGES`]-page
/// database, uploaded, with the engine that wrote it gone: the state a restart boots over. The
/// first start's own snapshot is the bridge `1-2`, followed by the one-page cap `3-3`
/// (`docs/decisions/D431.md`), so a commit of every page after them makes the big newest file.
fn after_a_big_snapshot() -> (Rig, FileInfo) {
    let mut rig = Rig::new();
    rig.db.set_page_count(PAGES);
    for n in 4..=PAGES {
        rig.db
            .write_page(pg(n), &vec![u8::try_from(n % 251).unwrap(); PS.bytes()]);
    }
    rig.wal
        .append_tx(&[(pg(PAGES), vec![9; PS.bytes()])], nz(PAGES));
    let mut first = Actor::new(cfg());
    rig.settle(&mut first, T0);
    let every: Vec<_> = (4..=PAGES)
        .map(|n| (pg(n), vec![u8::try_from(n % 241).unwrap(); PS.bytes()]))
        .collect();
    rig.wal.append_tx(&every, nz(PAGES));
    rig.settle(&mut first, T0);
    let staged = Rig::files(&rig.staging, Level::ZERO);
    assert_eq!(staged.len(), 1, "{staged:?}");
    let snapshot = staged[0];
    assert!(
        snapshot.size > u64::from(PAGES) * 16,
        "a snapshot of every page: {snapshot:?}"
    );
    (rig, snapshot)
}

/// The boot reads the newest staged file whole exactly once, beside a header and a trailer
/// probe; the sync ticks after it, each staging and sending a small commit, read nothing of it.
/// Maintenance is off so that no compaction reads it either, and it stays in staging for every
/// tick to read had the sync path wanted it.
#[test]
fn a_boot_reads_the_newest_staged_file_once_and_syncs_after_it_read_none_of_it() {
    let (mut rig, snapshot) = after_a_big_snapshot();
    let mut actor = Actor::new(ActorConfig {
        maintenance: Maintenance::go_default().one_off(),
        ..cfg()
    });
    let mark = rig.staging.reads_made();
    let boot = rig.tick(&mut actor, T0 + 1);
    assert_eq!(event(&boot), Some(&Event::Booted { cause: None }));
    let reads = rig.staging.reads_from(&snapshot.key, mark);
    let whole = reads
        .iter()
        .filter(|read| **read == (0, snapshot.size))
        .count();
    assert_eq!(whole, 1, "one whole read at boot: {reads:?}");
    let probes: u64 = reads
        .iter()
        .filter(|read| **read != (0, snapshot.size))
        .map(|(_, len)| len)
        .sum();
    assert!(
        probes < u64::try_from(PS.bytes()).unwrap(),
        "only header and trailer probes besides it: {reads:?}"
    );

    for n in 0..5_u8 {
        let mark = rig.staging.reads_made();
        rig.wal
            .append_tx(&[(pg(2), vec![n; PS.bytes()])], nz(PAGES));
        let seen = rig.settle(&mut actor, T0 + 2 + i64::from(n));
        assert!(
            seen.iter()
                .any(|tick| matches!(event(tick), Some(Event::Synced { .. }))),
            "{seen:?}"
        );
        assert_eq!(
            rig.staging.reads_from(&snapshot.key, mark),
            [],
            "tick {n} read the boot's newest staged file: {seen:?}"
        );
    }
    assert_eq!(
        Rig::files(&rig.staging, Level::ZERO).first().map(|f| f.key),
        Some(snapshot.key),
        "the big file stayed in staging throughout"
    );
}
