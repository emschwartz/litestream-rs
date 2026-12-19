use super::*;
use lsr_core::WriteMode;
use lsr_core::conformance::{Failure, Harness, block_on};
use lsr_core::file_name;
use lsr_ltx::Txid;
use std::fs::{self, File};
use std::io::Write;
use tempfile::TempDir;

struct FsHarness {
    dir: TempDir,
    store: FsStore,
}

impl FsHarness {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = FsStore::new(dir.path().join("replica"));
        Self { dir, store }
    }
}

impl Harness for FsHarness {
    type Store = FsStore;

    fn store(&self) -> &FsStore {
        &self.store
    }

    fn plant_unrecognized(&self, level: Level, name: &str) -> Result<(), Failure> {
        let dir = self.store.level_dir(level);
        fs::create_dir_all(&dir).map_err(|e| Failure(e.to_string()))?;
        fs::write(dir.join(name), b"stray").map_err(|e| Failure(e.to_string()))
    }
}

lsr_core::conformance_suite!(FsHarness::new);

fn key(level: u8, min: u64, max: u64) -> FileKey {
    let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
    FileKey::new(Level::new(level).unwrap(), range)
}

fn all(store: &FsStore, level: u8) -> Listing {
    let level = Level::new(level).unwrap();
    block_on(store.list(level, None, PageLimit::new(1000).unwrap())).unwrap()
}

#[test]
fn reads_a_directory_laid_out_by_hand_as_go_lays_it_out() {
    let dir = tempfile::tempdir().unwrap();
    let level0 = dir.path().join("ltx").join("0");
    fs::create_dir_all(&level0).unwrap();
    let name = "0000000000000001-0000000000000002.ltx";
    let file = File::create(level0.join(name)).unwrap();
    (&file).write_all(b"LTX-bytes").unwrap();
    file.set_modified(to_system_time(Timestamp::from_unix_millis(1_700_000_000_456)).unwrap())
        .unwrap();
    drop(file);
    fs::create_dir_all(dir.path().join("ltx").join("9")).unwrap();
    fs::write(
        dir.path()
            .join("ltx")
            .join("9")
            .join("0000000000000001-0000000000000001.ltx"),
        b"snap",
    )
    .unwrap();

    let store = FsStore::new(dir.path());
    let listing = all(&store, 0);
    assert_eq!(
        listing.files,
        vec![FileInfo {
            key: key(0, 1, 2),
            size: 9,
            listed: ListedTime::Created(CreatedAt::mtime(Timestamp::from_unix_millis(
                1_700_000_000_456
            ))),
        }]
    );
    let bytes = block_on(store.read(&key(0, 1, 2), 4, ReadLen::new(100).unwrap())).unwrap();
    assert_eq!(bytes, b"bytes");
    assert_eq!(all(&store, 9).files.len(), 1);
    assert_eq!(all(&store, 3), Listing::empty());
}

#[test]
fn commit_lands_where_go_looks_with_the_created_at_as_mtime() {
    let h = FsHarness::new();
    let target = key(9, 1, 7);
    block_on(async {
        let mut up = h
            .store
            .begin_upload(
                &target,
                Timestamp::from_unix_millis(5_000),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        up.write(b"data").await.unwrap();
        up.commit().await.unwrap();
    });
    let path = h
        .dir
        .path()
        .join("replica/ltx/9/0000000000000001-0000000000000007.ltx");
    assert_eq!(fs::read(&path).unwrap(), b"data");
    let mtime = fs::metadata(&path).unwrap().modified().unwrap();
    assert_eq!(
        from_system_time(mtime),
        Some(Timestamp::from_unix_millis(5_000))
    );
    let leftovers: Vec<_> = fs::read_dir(path.parent().unwrap()).unwrap().collect();
    assert_eq!(leftovers.len(), 1, "scratch file removed by the rename");
}

#[test]
fn fs_commit_size_mismatch_is_caught_before_rename() {
    // Nothing is under the key, whether or not the scratch file could be removed: a caller told
    // otherwise would delete the key, and an earlier sound file with it.
    for scratch_goes in [true, false] {
        let h = FsHarness::new();
        let target = key(9, 1, 7);
        let err = block_on(async {
            let mut up = h
                .store
                .begin_upload(
                    &target,
                    Timestamp::from_unix_millis(5_000),
                    WriteMode::Replace,
                )
                .await
                .unwrap();
            up.write(b"data").await.unwrap();
            up.sink.file().unwrap().set_len(2).unwrap();
            if !scratch_goes {
                fs::remove_file(&up.scratch).unwrap();
            }
            up.commit().await.unwrap_err()
        });
        assert!(
            matches!(
                err,
                StoreError::Corrupt {
                    cause: CorruptCause::CommitSizeMismatch {
                        wrote: 4,
                        stored: 2,
                        removed: true
                    },
                    ..
                }
            ),
            "scratch goes: {scratch_goes}: {err:?}"
        );
        let dir = h.dir.path().join("replica/ltx/9");
        assert_eq!(fs::read_dir(dir).unwrap().count(), 0, "nothing published");
    }
}

#[test]
fn a_crash_between_scratch_write_and_rename_is_invisible() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    // The process dies after writing the scratch file: model it by dropping
    // the upload, which leaves the file behind exactly as a crash would.
    block_on(async {
        let mut up = h
            .store
            .begin_upload(&target, Timestamp::from_unix_millis(1), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"partial").await.unwrap();
    });
    let go_style = h
        .store
        .level_dir(Level::ZERO)
        .join(format!("{}.tmp", target.file_name()));
    fs::write(go_style, b"go partial").unwrap();

    let listing = all(&h.store, 0);
    assert!(listing.files.is_empty());
    assert_eq!(
        listing.skipped, 0,
        "scratch files are not unrecognized names"
    );
    assert_eq!(
        block_on(h.store.read(&target, 0, ReadLen::new(8).unwrap())),
        Err(StoreError::NotFound { key: target })
    );
    block_on(async {
        let mut up = h
            .store
            .begin_upload(&target, Timestamp::from_unix_millis(2), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"whole").await.unwrap();
        up.commit().await.unwrap();
    });
    assert_eq!(all(&h.store, 0).files.len(), 1);
}

#[test]
fn a_directory_named_like_a_key_fails_the_listing_and_the_read() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    fs::create_dir_all(h.store.file_path(&target)).unwrap();
    let corrupt = StoreError::Corrupt {
        key: Some(target),
        cause: CorruptCause::NotARegularFile,
    };
    let level = Level::ZERO;
    assert_eq!(
        block_on(h.store.list(level, None, PageLimit::new(10).unwrap())),
        Err(corrupt)
    );
    assert_eq!(
        block_on(h.store.read(&target, 0, ReadLen::new(1).unwrap())),
        Err(StoreError::Corrupt {
            key: Some(target),
            cause: CorruptCause::NotARegularFile
        })
    );
}

#[cfg(unix)]
#[test]
fn a_symlink_to_a_regular_file_is_that_file() {
    let h = FsHarness::new();
    let real = key(0, 1, 1);
    let linked = key(0, 2, 2);
    block_on(async {
        let mut up = h
            .store
            .begin_upload(&real, Timestamp::from_unix_millis(7), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"bytes").await.unwrap();
        up.commit().await.unwrap();
    });
    std::os::unix::fs::symlink(h.store.file_path(&real), h.store.file_path(&linked)).unwrap();
    let listing = all(&h.store, 0);
    let keys: Vec<_> = listing.files.iter().map(|f| f.key).collect();
    assert_eq!(keys, [real, linked]);
    assert_eq!(listing.files[1].size, 5);
    assert_eq!(
        block_on(h.store.read(&linked, 0, ReadLen::new(9).unwrap())),
        Ok(b"bytes".to_vec())
    );
}

#[cfg(unix)]
#[test]
fn a_dangling_symlink_named_like_a_key_fails_the_listing() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    fs::create_dir_all(h.store.level_dir(Level::ZERO)).unwrap();
    std::os::unix::fs::symlink("/nonexistent/lsr", h.store.file_path(&target)).unwrap();
    assert_eq!(
        block_on(h.store.list(Level::ZERO, None, PageLimit::new(10).unwrap())),
        Err(StoreError::Corrupt {
            key: Some(target),
            cause: CorruptCause::NotARegularFile
        })
    );
}

#[cfg(unix)]
#[test]
fn reading_a_fifo_named_like_a_key_is_refused_not_hung() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    fs::create_dir_all(h.store.level_dir(Level::ZERO)).unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(h.store.file_path(&target))
        .status()
        .unwrap();
    assert!(made.success());
    assert_eq!(
        block_on(h.store.read(&target, 0, ReadLen::new(1).unwrap())),
        Err(StoreError::Corrupt {
            key: Some(target),
            cause: CorruptCause::NotARegularFile
        })
    );
}

#[test]
fn an_upload_skips_scratch_names_a_crash_left_and_gives_up_when_all_are_taken() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    let dir = h.store.level_dir(Level::ZERO);
    fs::create_dir_all(&dir).unwrap();
    let name = |serial: u64| {
        dir.join(format!(
            "{}.{}-{serial}.tmp",
            target.file_name(),
            std::process::id()
        ))
    };
    fs::write(name(0), b"left by a crash").unwrap();
    block_on(
        h.store
            .begin_upload(&target, Timestamp::from_unix_millis(1), WriteMode::Replace),
    )
    .unwrap();
    for serial in 0..200 {
        fs::write(name(serial), b"x").unwrap();
    }
    let err = block_on(h.store.begin_upload(
        &target,
        Timestamp::from_unix_millis(1),
        WriteMode::Replace,
    ));
    assert_eq!(
        err.err(),
        Some(StoreError::ScratchExhausted { key: target })
    );
}

#[test]
fn missing_directories_are_synced_into_their_parents_top_down() {
    let dir = tempfile::tempdir().unwrap();
    let leaf = dir.path().join("a").join("b").join("c");
    let mut synced = Vec::new();
    create_dirs_durably(&RealFs, &leaf, &mut |path| {
        synced.push(path.to_path_buf());
        Ok(())
    })
    .unwrap();
    assert!(leaf.is_dir());
    let expected = [
        dir.path().to_path_buf(),
        dir.path().join("a"),
        dir.path().join("a").join("b"),
    ];
    assert_eq!(synced, expected);
    synced.clear();
    create_dirs_durably(&RealFs, &leaf, &mut |path| {
        synced.push(path.to_path_buf());
        Ok(())
    })
    .unwrap();
    assert!(synced.is_empty(), "nothing to make, nothing to sync");
}

#[test]
fn a_failed_directory_sync_fails_the_upload_before_it_can_commit() {
    let dir = tempfile::tempdir().unwrap();
    let err = create_dirs_durably(&RealFs, &dir.path().join("x"), &mut |_| {
        Err(io::Error::other("disk"))
    });
    assert!(err.is_err());
}

#[test]
fn timestamps_before_the_epoch_survive_and_absurd_ones_are_refused() {
    for millis in [-86_400_000, 0, 1_700_000_000_000] {
        let ts = Timestamp::from_unix_millis(millis);
        assert_eq!(from_system_time(to_system_time(ts).unwrap()), Some(ts));
    }
    assert_eq!(signed_millis(false, Duration::MAX), None);
    assert_eq!(signed_millis(true, Duration::MAX), None);
    assert_eq!(signed_millis(true, Duration::from_millis(5)), Some(-5));
    assert_eq!(signed_millis(true, Duration::from_micros(1500)), Some(-2));
}

#[test]
fn begin_upload_with_an_unrepresentable_created_at_is_corrupt_not_a_panic() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    let err = block_on(h.store.begin_upload(
        &target,
        Timestamp::from_unix_millis(i64::MIN),
        WriteMode::Replace,
    ));
    // Representable on some platforms; where it is not, the error is typed.
    if let Err(err) = err {
        assert_eq!(
            err,
            StoreError::Corrupt {
                key: Some(target),
                cause: CorruptCause::TimestampOutOfRange
            }
        );
    }
}

#[test]
fn name_helpers_agree_with_core() {
    let target = key(2, 3, 4);
    assert_eq!(
        h_path_tail(&target),
        format!("ltx/2/{}", file_name(target.range()))
    );
}

fn h_path_tail(key: &FileKey) -> String {
    let store = FsStore::new("/r");
    store
        .file_path(key)
        .strip_prefix("/r")
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

/// A killed upload's scratch file goes, at every level; Go's scratch name, a stranger's
/// `.tmp`, an object and a name that only looks like ours stay.
#[test]
fn remove_scratch_removes_only_this_store_s_own_scratch_files() {
    let h = FsHarness::new();
    let target = key(0, 1, 1);
    let snapshot = key(9, 1, 1);
    block_on(async {
        for k in [target, snapshot] {
            let mut up = h
                .store
                .begin_upload(&k, Timestamp::from_unix_millis(1), WriteMode::Replace)
                .await
                .unwrap();
            up.write(b"partial").await.unwrap();
            // Dropped without commit or abort, as a kill leaves it.
        }
    });
    let level0 = h.store.level_dir(Level::ZERO);
    let name = target.file_name();
    let stay = [
        format!("{name}.tmp"),
        format!("{name}.x-1.tmp"),
        format!("{name}.12-.tmp"),
        "notes.tmp".to_owned(),
        "0000000000000001-000000000000000z.ltx.1-1.tmp".to_owned(),
    ];
    for other in &stay {
        fs::write(level0.join(other), b"not ours").unwrap();
    }
    let scratch = |dir: &Path| -> Vec<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| is_own_scratch(n))
            .collect()
    };
    assert_eq!(scratch(&level0).len(), 1);
    assert_eq!(block_on(h.store.remove_scratch()), Ok(2));
    assert!(scratch(&level0).is_empty());
    assert!(scratch(&h.store.level_dir(Level::SNAPSHOT)).is_empty());
    for other in &stay {
        assert!(level0.join(other).exists(), "{other} was removed");
    }
    assert_eq!(block_on(h.store.remove_scratch()), Ok(0));
    // An upload that commits after its scratch file went fails, and publishes nothing.
    block_on(async {
        let mut up = h
            .store
            .begin_upload(&target, Timestamp::from_unix_millis(1), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"bytes").await.unwrap();
        assert_eq!(h.store.remove_scratch().await, Ok(1));
        up.commit().await.unwrap_err();
    });
    assert_eq!(all(&h.store, 0).files, Vec::new());
}

/// One call removes at most [`MAX_SCRATCH_REMOVED`]; the next call takes the rest.
#[test]
fn remove_scratch_bounds_one_call() {
    let h = FsHarness::new();
    let level0 = h.store.level_dir(Level::ZERO);
    fs::create_dir_all(&level0).unwrap();
    let name = key(0, 1, 1).file_name();
    let extra = 3;
    for n in 0..MAX_SCRATCH_REMOVED + extra {
        fs::write(level0.join(format!("{name}.1-{n}.tmp")), b"").unwrap();
    }
    assert_eq!(block_on(h.store.remove_scratch()), Ok(MAX_SCRATCH_REMOVED));
    assert_eq!(block_on(h.store.remove_scratch()), Ok(extra));
}

mod faults;

#[test]
fn a_regular_file_reads_back_as_itself() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("f"), b"abc").unwrap();
    let entries = RealFs.read_dir(dir.path()).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(!entries[0].is_symlink());
    let meta = RealFs.metadata(&dir.path().join("f")).unwrap();
    assert_eq!((meta.len(), meta.is_empty()), (3, false));
    fs::write(dir.path().join("e"), b"").unwrap();
    assert!(RealFs.metadata(&dir.path().join("e")).unwrap().is_empty());
}

/// Writes a file records, failing the `fail_at`th write.
#[derive(Debug, Clone, Default)]
struct Recording {
    seen: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    writes: usize,
    fail_at: Option<usize>,
}

impl FsFile for Recording {
    fn metadata(&self) -> io::Result<Meta> {
        Ok(Meta::new(true, 0, SystemTime::UNIX_EPOCH))
    }

    fn read_at(&mut self, _offset: u64, _len: u64) -> io::Result<Vec<u8>> {
        Ok(Vec::new())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writes = self.writes.saturating_add(1);
        if self.fail_at == Some(self.writes) {
            return Err(io::Error::other("disk full"));
        }
        self.seen
            .lock()
            .map_err(|_poisoned| io::Error::other("poisoned"))?
            .extend_from_slice(bytes);
        Ok(())
    }

    fn set_modified(&self, _time: SystemTime) -> io::Result<()> {
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Bytes handed over in odd sizes reach the file whole and in order, in blocks of at most
/// [`BLOCK`], and the file comes back at `settle`.
#[test]
fn write_behind_writes_every_byte_in_order_in_whole_blocks() {
    let file = Recording::default();
    let seen = file.seen.clone();
    let mut sink = Sink::Behind(Behind::start(file).unwrap());
    let all: Vec<u8> = (0..(3 * BLOCK + 12_345))
        .map(|n| u8::try_from(n % 251).unwrap())
        .collect();
    for chunk in all.chunks(77_777) {
        sink.write(chunk).unwrap();
    }
    sink.settle().unwrap();
    let Sink::Here(file) = &sink else {
        panic!("the file did not come back");
    };
    assert_eq!(*seen.lock().unwrap(), all);
    assert!(
        file.writes <= 5,
        "{} writes of up to a block each",
        file.writes
    );
}

/// A write that fails is the answer of a later `write` or of `settle`, nothing after it is
/// written, and every byte before it is.
#[test]
fn write_behind_reports_a_failed_write_and_writes_nothing_after_it() {
    let file = Recording {
        fail_at: Some(2),
        ..Recording::default()
    };
    let seen = file.seen.clone();
    let mut sink = Sink::Behind(Behind::start(file).unwrap());
    let block = vec![7u8; BLOCK];
    let mut failed = false;
    for _ in 0..6 {
        failed |= sink.write(&block).is_err();
    }
    let settled = sink.settle();
    assert!(failed || settled.is_err(), "the failure was swallowed");
    assert_eq!(
        seen.lock().unwrap().len(),
        BLOCK,
        "only the block before the failure"
    );
}

/// Through the store: an upload with write-behind commits the bytes it was given, and an
/// abort leaves no scratch file.
#[test]
fn a_write_behind_upload_commits_its_bytes_and_an_abort_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = FsStore::new(dir.path().join("replica")).with_write_behind();
    let target = key(9, 1, 7);
    let data: Vec<u8> = (0..(2 * BLOCK + 99))
        .map(|n| u8::try_from(n % 253).unwrap())
        .collect();
    block_on(async {
        let mut up = store
            .begin_upload(
                &target,
                Timestamp::from_unix_millis(5_000),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        for chunk in data.chunks(100_003) {
            up.write(chunk).await.unwrap();
        }
        let info = up.commit().await.unwrap();
        assert_eq!(info.size, u64::try_from(data.len()).unwrap());
        let other = key(9, 8, 9);
        let mut up = store
            .begin_upload(
                &other,
                Timestamp::from_unix_millis(5_000),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        up.write(&data).await.unwrap();
        up.abort().await.unwrap();
    });
    let level = dir.path().join("replica/ltx/9");
    let names: Vec<_> = fs::read_dir(&level)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
    assert_eq!(fs::read(level.join(&names[0])).unwrap(), data);
}

/// An L0 file whose header carries `wal` and `node_id`, then a body.
fn wal_file(min: u64, max: u64, wal: Option<lsr_ltx::WalOrigin>, node_id: u64) -> Vec<u8> {
    let header = lsr_ltx::Header::new(lsr_ltx::HeaderFields {
        tracked: false,
        page_size: lsr_ltx::PageSize::new(4096).unwrap(),
        commit: 2,
        txids: TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap(),
        timestamp: Timestamp::from_unix_millis(1_700_000_000_000),
        pre_apply: None,
        wal,
        node_id,
    })
    .unwrap();
    let mut bytes = header.encode().to_vec();
    bytes.extend_from_slice(b"pages and trailer");
    bytes
}

fn put(store: &FsStore, key: &FileKey, bytes: &[u8]) {
    let ts = Timestamp::from_unix_millis(1_700_000_000_000);
    let mut upload = block_on(store.begin_upload(key, ts, WriteMode::Replace)).unwrap();
    block_on(upload.write(bytes)).unwrap();
    block_on(upload.commit()).unwrap();
}

#[test]
fn a_staging_store_writes_go_s_wal_checksum_record_after_each_level_zero_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = FsStore::new(dir.path()).with_wal_checksum();
    let origin = lsr_ltx::WalOrigin::new(8272, 4120, 0x0a0b_0c0d, 0x0102_0304);
    put(
        &store,
        &key(0, 5, 7),
        &wal_file(5, 7, origin, 0x1122_3344_5566_7788),
    );
    let record = dir.path().join("ltx").join("wal-checksum");
    // Go's wal_continuity.go: version, txid, WAL offset past the file's frames, salts,
    // checksum, all big-endian.
    assert_eq!(
        fs::read(&record).unwrap(),
        [
            [1].as_slice(),
            &[0, 0, 0, 0, 0, 0, 0, 7],
            &[0, 0, 0, 0, 0, 0, 0x30, 0x68],
            &[0x0a, 0x0b, 0x0c, 0x0d, 0x01, 0x02, 0x03, 0x04],
            &[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
        ]
        .concat()
    );

    let origin = lsr_ltx::WalOrigin::new(12392, 4120, 0x0a0b_0c0d, 0x0102_0304);
    put(&store, &key(0, 8, 8), &wal_file(8, 8, origin, 0x99));
    let next = fs::read(&record).unwrap();
    assert_eq!(next.get(1..9), Some([0, 0, 0, 0, 0, 0, 0, 8].as_slice()));
    assert_eq!(next.get(25..), Some([0, 0, 0, 0, 0, 0, 0, 0x99].as_slice()));
    let mut names: Vec<_> = fs::read_dir(dir.path().join("ltx"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["0", "wal-checksum"], "no temporary file is left");
}

#[test]
fn only_a_staging_store_s_level_zero_files_from_the_wal_write_the_record() {
    let origin = lsr_ltx::WalOrigin::new(32, 4120, 1, 2);
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("ltx").join("wal-checksum");

    put(
        &FsStore::new(dir.path()),
        &key(0, 1, 1),
        &wal_file(1, 1, origin, 3),
    );
    assert!(!record.exists(), "a replica store writes no record");

    let staging = FsStore::new(dir.path()).with_wal_checksum();
    put(&staging, &key(1, 1, 1), &wal_file(1, 1, origin, 3));
    assert!(!record.exists(), "a compacted file is no position");
    put(&staging, &key(0, 2, 2), &wal_file(2, 2, None, 3));
    assert!(
        !record.exists(),
        "a file read from no WAL has no WAL position"
    );
}
