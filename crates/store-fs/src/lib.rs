//! [`ObjectStore`] on a directory, in the layout Litestream's file replica uses.
//!
//! `<root>/ltx/<level>/<min>-<max>.ltx` with the level in decimal (not the
//! four-hex-digit form S3 keys use; Go's file client and S3 client differ, see
//! `file/replica_client.go`). Go's `litestream restore` reads a directory this
//! store wrote and this store reads one Go wrote.
//!
//! A commit writes a scratch file next to the target (`<name>.<pid>-<n>.tmp`,
//! created exclusively, so two uploads to one key never share bytes), sets
//! its mtime to the created-at time as Go does, fsyncs it, renames it into place and fsyncs the directory (a
//! [`WriteMode::New`] upload hard-links it into place instead, which fails on
//! a taken name, then removes the scratch name; on a filesystem without hard
//! links it renames, as any other upload). Go sets the
//! mtime after the rename; setting it first means no reader ever sees the file
//! with the wrong time.
//!
//! Scratch names: the counter restarts with every store and the pid repeats
//! across restarts (it is 1 in a container), so a name can already be taken by
//! a crashed upload's leftover. `begin_upload` then tries the next counter
//! value, a bounded number of times, and gives up with
//! [`StoreError::ScratchExhausted`]. A scratch file (this store's, or Go's
//! `<name>.tmp`) is neither an object nor an unrecognized name: `list` neither
//! returns nor counts it.
//!
//! A process killed mid-upload leaves its scratch file behind, and a crash loop
//! leaves one per boot, each as large as the file it was writing. The engine
//! calls [`ObjectStore::remove_scratch`] when it boots: every scratch file of this
//! store's own form in a level directory goes, at most [`MAX_SCRATCH_REMOVED`] per
//! call. Go's `<name>.tmp` and every other name stay. Only the replicating engine
//! uploads into a replica, and a second engine on one replica is already a stop
//! condition; if one runs anyway and its scratch file goes from under it, its
//! commit's rename finds nothing and fails, and the upload is retried. No age
//! test is needed for safety, and one would keep a crash loop's leftovers for as
//! long as the age.
//!
//! A delete removes its keys and then syncs each level directory it named, once per call, so
//! a deleted file cannot come back after a power loss; a directory sync costs about 0.14 ms
//! per call on ext4, and the engine deletes in batches.
//!
//! Directories are made durable too: a level directory the store creates, and
//! each directory above it that it creates, has its parent fsynced before the
//! upload that needed it can commit. A crash window remains only for a
//! directory an earlier, crashed process made and never synced.
//!
//! Types: a name that parses as a key is the file it names, and a symlink to a
//! regular file is that file, in `list` and `read` alike (Go's reads follow
//! links). A key-named entry that is anything else (a directory, a FIFO, a
//! dangling link) makes the `list` that reaches it fail with
//! [`CorruptCause::NotARegularFile`]: a name that claims to be history and cannot
//! be read is never skipped. A page reaches its own entries and the one after
//! them (`docs/decisions/D758.md`).
//! `read` checks the type before it opens, so a FIFO cannot block it.
//!
//! A read by range is a stat of the path, an open, a stat of the file, the read and a close.
//! A caller that reads one file in many reads, one after another (the engine's send of a
//! staged file, 256 KiB a read), asks [`ObjectStore::open`] for the file held open instead:
//! the same type check once, then one descriptor for every read, so the kernel sees one
//! reader going forward. What it holds is the file, not the name: a file renamed over the
//! key afterwards is not what it reads (`docs/decisions/D234.md`).
//!
//! A commit that returns an error may still have published the object (the
//! rename can land before a directory fsync fails): see the `ObjectStore`
//! contract; list again.
//!
//! Every filesystem call goes through [`Fs`] ([`RealFs`] unless [`FsStore::with_fs`] names
//! another), so the simulator can run this store, not a double of it, on an in-memory
//! filesystem that models what a power loss keeps.
//!
//! Blocking: every future here does its file I/O inside `poll` and is ready at
//! once. That suits tests, the compat harness and a restore into a local
//! directory; a caller on an async executor should run it on a blocking thread.
//! `list` reads a whole level directory into memory, as Go does, so its memory
//! is proportional to the entries in one level, not to the page. It stats only
//! the files of the page and one past it: a stat of every file on every page
//! made a listing of a large level quadratic.

use std::future::{Future, ready};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use journal::{Step, note};

pub use filesystem::{DirEntryInfo, Fs, FsFile, Meta, RealFs};
use lsr_core::WriteMode;

use lsr_core::{
    BoxFuture, CorruptCause, CreatedAt, FileInfo, FileKey, Level, ListedTime, Listing, ObjectStore,
    Opened, PageLimit, ReadLen, StoreError, StoreOp, Upload, build_listing, cmp_range,
    parse_file_name,
};
use lsr_ltx::{HEADER_LEN, Header, Timestamp, TxidRange};
use rustix::io::Errno;

/// A stored file held open for a run of reads ([`ObjectStore::open`]). It follows the file it
/// opened, not the name.
#[derive(Debug)]
struct Held<T> {
    file: T,
    info: FileInfo,
}

impl<T: FsFile> Opened for Held<T> {
    fn info(&self) -> FileInfo {
        self.info
    }

    fn read(&mut self, offset: u64, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        // Past the end is empty at every offset, and no file reaches this one; a seek that
        // far fails.
        let read = match i64::try_from(offset) {
            Ok(_) => self
                .file
                .read_at(offset, len.get())
                .map_err(|err| StoreError::from_io(StoreOp::Read, Some(self.info.key), &err)),
            Err(_) => Ok(Vec::new()),
        };
        Box::pin(ready(read))
    }
}

/// Where Go's file replica keeps LTX files, under the replica path.
const LTX_DIR: &str = "ltx";

/// Go's WAL continuity record (upstream `wal_continuity.go`), under [`LTX_DIR`].
const WAL_CHECKSUM: &str = "wal-checksum";

/// Go's WAL continuity record for a level 0 file whose header is `head`: version 1, the
/// newest txid, the WAL offset past the file's frames, the WAL salts and the cumulative frame
/// checksum, all big-endian. lsr keeps that checksum in the header's `node_id`
/// (`docs/decisions/D449.md`). `None` for a file read from no WAL, or a header that does not
/// decode.
fn wal_checksum_record(head: &[u8]) -> Option<Vec<u8>> {
    let head: &[u8; HEADER_LEN] = head.try_into().ok()?;
    let fields = Header::decode(head).ok()?.fields();
    let wal = fields.wal?;
    // Go reads the offset as an i64.
    let offset = wal
        .offset()
        .checked_add(wal.size())
        .filter(|offset| i64::try_from(*offset).is_ok())?;
    let (salt1, salt2) = wal.salts();
    Some(
        [1].into_iter()
            .chain(fields.txids.max().get().to_be_bytes())
            .chain(offset.to_be_bytes())
            .chain(salt1.to_be_bytes())
            .chain(salt2.to_be_bytes())
            .chain(fields.node_id.to_be_bytes())
            .collect(),
    )
}

/// Replaces the record at `path` through a temporary file beside it, as Go does, with no
/// sync: the record is advisory.
fn put_wal_checksum(fs: &impl Fs, path: &Path, record: &[u8]) -> io::Result<()> {
    let temp = path.with_extension("tmp");
    match fs.remove_file(&temp) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
        _ => {}
    }
    fs.create_new(&temp)?.write_all(record)?;
    rename(fs, &temp, path)
}

/// How many scratch names an upload tries before giving up.
const SCRATCH_TRIES: u32 = 64;

/// The most scratch files one [`ObjectStore::remove_scratch`] call removes, so a boot after a
/// long crash loop does bounded work; the rest go at the next boot.
pub const MAX_SCRATCH_REMOVED: u64 = 1024;

/// Whether `name` is a scratch file of this store's own form, `<key name>.<pid>-<serial>.tmp`.
fn is_own_scratch(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".tmp") else {
        return false;
    };
    let Some((key, unique)) = stem.split_once(".ltx.") else {
        return false;
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let own = unique
        .split_once('-')
        .is_some_and(|(pid, serial)| digits(pid) && digits(serial));
    own && parse_file_name(&format!("{key}.ltx")).is_ok()
}

/// Whether `link` failed because the filesystem cannot make hard links. std's `Unsupported`
/// covers `ENOSYS`, `EOPNOTSUPP` and `ENOTSUP` (what macOS answers); Linux answers `EPERM`
/// where a filesystem has no link operation (exFAT, vfat, many FUSE and network mounts).
/// std calls `EPERM` and `EACCES` both `PermissionDenied`, and `EACCES` (a directory this
/// process may not write) stays an error.
fn cannot_hard_link(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::Unsupported || Errno::from_io_error(err) == Some(Errno::PERM)
}

/// Syncs `file`'s bytes, and notes it in the test journal: one call, so the sync and the
/// note cannot part.
fn sync_file(file: &impl FsFile, path: &Path) -> io::Result<()> {
    file.sync_all()?;
    note(|| Step::SyncFile(path.to_owned()));
    Ok(())
}

fn sync_dir(fs: &impl Fs, dir: &Path) -> io::Result<()> {
    fs.sync_dir(dir)?;
    note(|| Step::SyncDir(dir.to_owned()));
    Ok(())
}

/// A key-named entry that is no regular file: history that cannot be read.
const fn not_a_regular_file(key: FileKey) -> StoreError {
    StoreError::Corrupt {
        key: Some(key),
        cause: CorruptCause::NotARegularFile,
    }
}

fn rename(fs: &impl Fs, from: &Path, to: &Path) -> io::Result<()> {
    fs.rename(from, to)?;
    note(|| Step::Rename {
        from: from.to_owned(),
        to: to.to_owned(),
    });
    Ok(())
}

/// Creates `dir` and any missing ancestors, top down, calling `sync` on the
/// parent of each directory it made so the new entry is durable. A directory
/// that turns out to exist (another creator won the race) gets the same sync.
fn create_dirs_durably(
    fs: &impl Fs,
    dir: &Path,
    sync: &mut impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut at = dir;
    while !fs.try_exists(at)? {
        missing.push(at);
        match at.parent() {
            Some(parent) => at = parent,
            None => break,
        }
    }
    for path in missing.into_iter().rev() {
        match fs.create_dir(path) {
            Ok(()) => note(|| Step::CreateDir(path.to_owned())),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err),
        }
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync(parent)?;
    }
    Ok(())
}

/// A replica kept in a directory, on the host's filesystem unless [`FsStore::with_fs`] names
/// another.
#[derive(Debug)]
pub struct FsStore<F: Fs = RealFs> {
    root: PathBuf,
    fs: F,
    scratch_counter: AtomicU64,
    behind: bool,
    wal_checksum: bool,
}

impl FsStore {
    /// A store rooted at the replica path. Touches no disk until used.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::with_fs(root, RealFs)
    }
}

impl<F: Fs> FsStore<F> {
    /// A store rooted at `root` on the filesystem `fs`. Touches nothing until used.
    #[must_use]
    pub fn with_fs(root: impl Into<PathBuf>, fs: F) -> Self {
        Self {
            root: root.into(),
            fs,
            scratch_counter: AtomicU64::new(0),
            behind: false,
            wal_checksum: false,
        }
    }

    /// Has each upload write on a thread of its own, one block of [`BLOCK`] bytes behind the
    /// caller, so the caller's reading and checking overlap the disk's writing. Off by default.
    /// A write that fails is reported by the next `write` or by `commit`, in block order (see
    /// `docs/decisions/D244.md`).
    #[must_use]
    pub const fn with_write_behind(mut self) -> Self {
        self.behind = true;
        self
    }

    /// Has each level 0 upload, once published, replace Go's WAL continuity record
    /// (`ltx/wal-checksum`) with the position its header names, so a Go that checks the record
    /// at boot continues from this store's files rather than taking a snapshot. Off by default:
    /// only staging, which Go reads as its meta directory, holds the record. See
    /// `docs/decisions/D632.md`.
    #[must_use]
    pub const fn with_wal_checksum(mut self) -> Self {
        self.wal_checksum = true;
        self
    }

    /// The filesystem under the store.
    #[must_use]
    pub const fn fs(&self) -> &F {
        &self.fs
    }

    /// The replica path.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The directory holding one level.
    #[must_use]
    pub fn level_dir(&self, level: Level) -> PathBuf {
        self.root.join(LTX_DIR).join(level.to_string())
    }

    /// The path of one object.
    #[must_use]
    pub fn file_path(&self, key: &FileKey) -> PathBuf {
        self.level_dir(key.level()).join(key.file_name())
    }

    /// What a level's directory holds, which is nothing before it exists.
    fn read_level(&self, level: Level) -> io::Result<Vec<DirEntryInfo>> {
        match self.fs.read_dir(&self.level_dir(level)) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            read => read,
        }
    }

    fn list_now(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        let entries = self
            .read_level(level)
            .map_err(|err| StoreError::from_io(StoreOp::List, None, &err))?;
        let mut named = Vec::new();
        let mut unrecognized = Vec::new();
        for entry in entries {
            let name = entry.name().to_string_lossy().into_owned();
            match parse_file_name(&name) {
                Ok(range) if after.is_none_or(|cursor| cmp_range(range, cursor).is_gt()) => {
                    named.push((FileKey::new(level, range), entry));
                }
                Ok(_) => {}
                Err(_) => unrecognized.push(name),
            }
        }
        named.sort_unstable_by_key(|(key, _)| *key);
        // Stats the page's files and one past it, which tells `build_listing` there is a next
        // page. A file that is gone takes no place on the page, so the listing cannot end early.
        let dir = self.level_dir(level);
        let files = named
            .into_iter()
            .filter_map(|(key, entry)| stat_entry(&self.fs, &dir, &entry, key).transpose())
            .take(limit.get().saturating_add(1))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(build_listing(files, &unrecognized, after, limit))
    }

    fn read_now(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.read_open(key, offset, len).map(|(bytes, _meta)| bytes)
    }

    /// The bytes, and the metadata of the very file they came from.
    fn read_open(
        &self,
        key: &FileKey,
        offset: u64,
        len: ReadLen,
    ) -> Result<(Vec<u8>, Meta), StoreError> {
        let fail = |err: io::Error| StoreError::from_io(StoreOp::Read, Some(*key), &err);
        let (mut file, meta) = self.open_file(key)?;
        if offset >= meta.len() {
            return Ok((Vec::new(), meta));
        }
        let bytes = file.read_at(offset, len.get()).map_err(fail)?;
        Ok((bytes, meta))
    }

    /// The regular file under `key`, open, and its metadata.
    fn open_file(&self, key: &FileKey) -> Result<(F::File, Meta), StoreError> {
        let fail = |err: io::Error| StoreError::from_io(StoreOp::Read, Some(*key), &err);
        let path = self.file_path(key);
        // Before the open: opening a FIFO blocks until a writer appears.
        if !self.fs.metadata(&path).map_err(fail)?.is_file() {
            return Err(not_a_regular_file(*key));
        }
        let file = self.fs.open(&path).map_err(fail)?;
        let meta = file.metadata().map_err(fail)?;
        if !meta.is_file() {
            return Err(not_a_regular_file(*key));
        }
        Ok((file, meta))
    }

    fn created_at_now(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        let key = file.key;
        let meta = self
            .fs
            .metadata(&self.file_path(&key))
            .map_err(|err| StoreError::from_io(StoreOp::Read, Some(key), &err))?;
        if !meta.is_file() {
            return Err(not_a_regular_file(key));
        }
        if meta.len() != file.size {
            return Err(StoreError::Transient {
                op: StoreOp::Read,
                kind: io::ErrorKind::InvalidData,
            });
        }
        mtime_created_at(&meta, key)
    }

    fn read_with_created_at_now(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        let (bytes, meta) = self.read_open(&file.key, 0, len)?;
        Ok((bytes, mtime_created_at(&meta, file.key)?))
    }

    fn begin_now(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
    ) -> Result<FsUpload<F>, StoreError> {
        let fail = |err: io::Error| StoreError::from_io(StoreOp::Upload, None, &err);
        let mtime = to_system_time(created_at).ok_or(StoreError::Corrupt {
            key: Some(*key),
            cause: CorruptCause::TimestampOutOfRange,
        })?;
        let dir = self.level_dir(key.level());
        create_dirs_durably(&self.fs, &dir, &mut |parent| sync_dir(&self.fs, parent))
            .map_err(fail)?;
        let (scratch, file) = self.open_scratch(&dir, key)?;
        let sink = if self.behind {
            Sink::Behind(Behind::start(file).map_err(fail)?)
        } else {
            Sink::Here(file)
        };
        Ok(FsUpload {
            fs: self.fs.clone(),
            key: *key,
            dir,
            target: self.file_path(key),
            scratch,
            sink,
            mtime,
            created_at,
            mode,
            written: 0,
            record: (self.wal_checksum && key.level() == Level::ZERO)
                .then(|| self.root.join(LTX_DIR).join(WAL_CHECKSUM)),
            head: Vec::new(),
        })
    }

    /// Creates the key's scratch file under the first free name.
    fn open_scratch(&self, dir: &Path, key: &FileKey) -> Result<(PathBuf, F::File), StoreError> {
        for _ in 0..SCRATCH_TRIES {
            let serial = self.scratch_counter.fetch_add(1, Ordering::Relaxed);
            let scratch = dir.join(format!(
                "{}.{}-{serial}.tmp",
                key.file_name(),
                std::process::id()
            ));
            match self.fs.create_new(&scratch) {
                Ok(file) => {
                    note(|| Step::Create(scratch.clone()));
                    return Ok((scratch, file));
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(StoreError::from_io(StoreOp::Upload, None, &err)),
            }
        }
        Err(StoreError::ScratchExhausted { key: *key })
    }

    fn remove_scratch_now(&self) -> Result<u64, StoreError> {
        let fail = |err: &io::Error| StoreError::from_io(StoreOp::Delete, None, err);
        let mut removed = 0;
        for level in Level::ALL {
            let dir = self.level_dir(level);
            let entries = self.read_level(level).map_err(|err| fail(&err))?;
            for entry in entries {
                if removed >= MAX_SCRATCH_REMOVED {
                    return Ok(removed);
                }
                if !is_own_scratch(&entry.name().to_string_lossy()) {
                    continue;
                }
                match self.fs.remove_file(&dir.join(entry.name())) {
                    Ok(()) => removed = removed.saturating_add(1),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(fail(&err)),
                }
            }
        }
        Ok(removed)
    }

    /// Removes each key, then syncs the level directory of every key, once per directory per
    /// call: an unlink is durable only when its directory is, so without the sync a deleted
    /// file can come back after a power loss. Keys already gone are synced too, because the
    /// call that removed them may have failed before its sync, and a retry must not report
    /// them deleted on an unsynced directory. A level directory that does not exist holds
    /// nothing to sync. Every key is reported deleted only after the syncs.
    fn delete_now(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        let fail = |err: &io::Error| StoreError::from_io(StoreOp::Delete, None, err);
        let mut dirs: Vec<PathBuf> = Vec::new();
        for key in keys {
            match self.fs.remove_file(&self.file_path(key)) {
                Ok(()) => note(|| Step::Remove(self.file_path(key))),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(fail(&err)),
            }
            let dir = self.level_dir(key.level());
            if !dirs.contains(&dir) {
                dirs.push(dir);
            }
        }
        for dir in &dirs {
            match sync_dir(&self.fs, dir) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(fail(&err)),
            }
        }
        for key in keys {
            note(|| Step::Deleted(self.file_path(key)));
        }
        Ok(())
    }
}

/// The listed file under `key`, or `None` when it was deleted between the directory read and
/// this stat: a concurrent compaction does this, and the file is simply no longer there.
fn stat_entry(
    fs: &impl Fs,
    dir: &Path,
    entry: &DirEntryInfo,
    key: FileKey,
) -> Result<Option<FileInfo>, StoreError> {
    // Follows symlinks, as the open in `read` does.
    let meta = match fs.metadata(&dir.join(entry.name())) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return if entry.is_symlink() {
                Err(not_a_regular_file(key))
            } else {
                Ok(None)
            };
        }
        Err(err) => return Err(StoreError::from_io(StoreOp::List, Some(key), &err)),
    };
    if !meta.is_file() {
        return Err(not_a_regular_file(key));
    }
    file_info(key, &meta).map(Some)
}

/// The file under `key` as a listing shows it.
fn file_info(key: FileKey, meta: &Meta) -> Result<FileInfo, StoreError> {
    Ok(FileInfo {
        key,
        size: meta.len(),
        listed: ListedTime::Created(mtime_created_at(meta, key)?),
    })
}

/// The file's mtime as its created-at time: this store keeps the writer's created-at time there.
fn mtime_created_at(meta: &Meta, key: FileKey) -> Result<CreatedAt, StoreError> {
    from_system_time(meta.modified())
        .map(CreatedAt::mtime)
        .ok_or(StoreError::Corrupt {
            key: Some(key),
            cause: CorruptCause::TimestampOutOfRange,
        })
}

fn to_system_time(ts: Timestamp) -> Option<SystemTime> {
    let millis = ts.unix_millis();
    let offset = Duration::from_millis(millis.unsigned_abs());
    if millis >= 0 {
        UNIX_EPOCH.checked_add(offset)
    } else {
        UNIX_EPOCH.checked_sub(offset)
    }
}

fn from_system_time(time: SystemTime) -> Option<Timestamp> {
    let (negative, offset) = match time.duration_since(UNIX_EPOCH) {
        Ok(after) => (false, after),
        Err(before) => (true, before.duration()),
    };
    signed_millis(negative, offset).map(Timestamp::from_unix_millis)
}

/// Whole milliseconds, floored: a time before the epoch rounds away from zero,
/// as Go's `UnixMilli` does, so `created < t` keeps its answer for every whole
/// millisecond `t`.
fn signed_millis(negative: bool, offset: Duration) -> Option<i64> {
    let millis = i64::try_from(offset.as_millis()).ok()?;
    if !negative {
        return Some(millis);
    }
    let partial = !offset.subsec_nanos().is_multiple_of(1_000_000);
    let rounded_up = if partial {
        millis.checked_add(1)?
    } else {
        millis
    };
    rounded_up.checked_neg()
}

impl<F: Fs> ObjectStore for FsStore<F> {
    type Upload = FsUpload<F>;

    fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> impl Future<Output = Result<Listing, StoreError>> + Send {
        ready(self.list_now(level, after, limit))
    }

    fn read(
        &self,
        key: &FileKey,
        offset: u64,
        len: ReadLen,
    ) -> impl Future<Output = Result<Vec<u8>, StoreError>> + Send {
        ready(self.read_now(key, offset, len))
    }

    fn open(
        &self,
        key: &FileKey,
    ) -> impl Future<Output = Result<Option<Box<dyn Opened>>, StoreError>> + Send {
        let held = self.open_file(key).and_then(|(file, meta)| {
            let info = file_info(*key, &meta)?;
            let held: Box<dyn Opened> = Box::new(Held { file, info });
            Ok(Some(held))
        });
        ready(held)
    }

    fn created_at(
        &self,
        file: &FileInfo,
    ) -> impl Future<Output = Result<CreatedAt, StoreError>> + Send {
        ready(self.created_at_now(file))
    }

    fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> impl Future<Output = Result<(Vec<u8>, CreatedAt), StoreError>> + Send {
        ready(self.read_with_created_at_now(file, len))
    }

    fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        _len: Option<u64>,
    ) -> impl Future<Output = Result<FsUpload<F>, StoreError>> + Send {
        ready(self.begin_now(key, created_at, mode))
    }

    fn delete(&self, keys: &[FileKey]) -> impl Future<Output = Result<(), StoreError>> + Send {
        ready(self.delete_now(keys))
    }

    fn remove_scratch(&self) -> impl Future<Output = Result<u64, StoreError>> + Send {
        ready(self.remove_scratch_now())
    }
}

/// An [`FsStore`] upload: an open scratch file beside the target.
#[derive(Debug)]
pub struct FsUpload<F: Fs = RealFs> {
    fs: F,
    key: FileKey,
    dir: PathBuf,
    target: PathBuf,
    scratch: PathBuf,
    sink: Sink<F::File>,
    mtime: SystemTime,
    created_at: Timestamp,
    mode: WriteMode,
    written: u64,
    /// Where Go's WAL continuity record goes after this upload, if it writes one.
    record: Option<PathBuf>,
    /// The first [`HEADER_LEN`] bytes written, gathered only when `record` is set.
    head: Vec<u8>,
}

impl<F: Fs> FsUpload<F> {
    /// Moves the scratch file to the target; `false` when a [`WriteMode::New`]
    /// upload found the target taken. A hard link fails atomically on a
    /// taken name, which a rename cannot; the scratch name it leaves is
    /// removed by the caller. A filesystem without hard links publishes by
    /// rename, as a `Replace` does. A name already taken is still refused
    /// there, because Linux and macOS answer `EEXIST` before they ask the
    /// filesystem for a link; only a writer that takes the name between the
    /// two calls is overwritten (`docs/decisions/D759.md`).
    fn publish(&self) -> io::Result<bool> {
        if self.mode == WriteMode::New {
            match self.fs.hard_link(&self.scratch, &self.target) {
                Ok(()) => {
                    note(|| Step::Link {
                        from: self.scratch.clone(),
                        to: self.target.clone(),
                    });
                    self.fs.remove_file(&self.scratch)?;
                    note(|| Step::Remove(self.scratch.clone()));
                    return Ok(true);
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
                Err(err) if cannot_hard_link(&err) => {}
                Err(err) => return Err(err),
            }
        }
        rename(&self.fs, &self.scratch, &self.target)?;
        Ok(true)
    }

    fn commit_now(mut self) -> Result<FileInfo, StoreError> {
        let fail = |err: io::Error| StoreError::from_io(StoreOp::Upload, None, &err);
        // Behind a thread, every block is on disk or failed before the size is read.
        let settled = self.sink.settle();
        let result = (|| {
            settled?;
            let file = self.sink.file()?;
            file.set_modified(self.mtime)?;
            sync_file(file, &self.scratch)?;
            let size = file.metadata()?.len();
            if size != self.written {
                return Ok(Err(Some(size)));
            }
            if !self.publish()? {
                return Ok(Err(None));
            }
            // The rename is not durable until its directory entry is.
            sync_dir(&self.fs, &self.dir)?;
            Ok(Ok(size))
        })();
        match result {
            Ok(Err(None)) => {
                // Best effort: a scratch file that survives is invisible anyway.
                let _removed = self.fs.remove_file(&self.scratch);
                Err(StoreError::AlreadyExists { key: self.key })
            }
            // Caught before the rename, so nothing wrong was ever published, whether or not the
            // scratch file goes.
            Ok(Err(Some(stored))) => {
                let _removed = self.fs.remove_file(&self.scratch);
                Err(StoreError::Corrupt {
                    key: Some(self.key),
                    cause: CorruptCause::CommitSizeMismatch {
                        wrote: self.written,
                        stored,
                        removed: true,
                    },
                })
            }
            Ok(Ok(size)) => {
                note(|| Step::Committed(self.target.clone()));
                if let Some(path) = &self.record {
                    // Advisory, as in Go: a missing or stale record only costs Go a snapshot.
                    let _put = wal_checksum_record(&self.head)
                        .map(|record| put_wal_checksum(&self.fs, path, &record));
                }
                Ok(FileInfo {
                    key: self.key,
                    size,
                    listed: ListedTime::Created(CreatedAt::mtime(self.created_at)),
                })
            }
            Err(err) => {
                let _removed = self.fs.remove_file(&self.scratch);
                Err(fail(err))
            }
        }
    }
}

impl<F: Fs> Upload for FsUpload<F> {
    fn write(&mut self, chunk: &[u8]) -> impl Future<Output = Result<(), StoreError>> + Send {
        ready(match self.sink.write(chunk) {
            Ok(()) => {
                note(|| Step::Write(self.scratch.clone()));
                if self.record.is_some() {
                    let wanted = HEADER_LEN.saturating_sub(self.head.len());
                    self.head.extend(chunk.iter().take(wanted));
                }
                self.written = self
                    .written
                    .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                Ok(())
            }
            Err(err) => Err(StoreError::from_io(StoreOp::Upload, None, &err)),
        })
    }

    fn commit(self) -> impl Future<Output = Result<FileInfo, StoreError>> + Send {
        ready(self.commit_now())
    }

    fn abort(self) -> impl Future<Output = Result<(), StoreError>> + Send {
        let FsUpload {
            fs, scratch, sink, ..
        } = self;
        // The thread is done with the scratch file before it is removed.
        drop(sink);
        ready(match fs.remove_file(&scratch) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(StoreError::from_io(StoreOp::Upload, None, &err)),
        })
    }
}

/// How much a write-behind upload gathers before it hands a block to its thread: the upload
/// holds at most one block being written and one being filled.
pub const BLOCK: usize = 1 << 20;

/// Where an upload's bytes go: the caller's thread, or a thread that writes one block behind.
#[derive(Debug)]
enum Sink<T: FsFile> {
    Here(T),
    Behind(Behind<T>),
}

impl<T: FsFile> Sink<T> {
    fn write(&mut self, chunk: &[u8]) -> io::Result<()> {
        match self {
            Self::Here(file) => file.write_all(chunk),
            Self::Behind(behind) => behind.write(chunk),
        }
    }

    /// Has every byte given so far written or failed, and the file back in hand.
    fn settle(&mut self) -> io::Result<()> {
        if let Self::Behind(behind) = self {
            *self = Self::Here(behind.finish()?);
        }
        Ok(())
    }

    /// The file, once [`Self::settle`] returned it.
    fn file(&self) -> io::Result<&T> {
        match self {
            Self::Here(file) => Ok(file),
            Self::Behind(_) => Err(io::Error::other("the upload's thread kept the file")),
        }
    }
}

/// A thread that appends the blocks it is sent, in order, and stops at the first failure.
#[derive(Debug)]
struct Behind<T: FsFile> {
    pending: Vec<u8>,
    tx: Option<SyncSender<Vec<u8>>>,
    thread: Option<JoinHandle<(T, io::Result<()>)>>,
}

impl<T: FsFile> Behind<T> {
    fn start(mut file: T) -> io::Result<Self> {
        // No buffer in the channel: a block is taken only when the last one is written.
        let (tx, rx) = sync_channel::<Vec<u8>>(0);
        let thread = std::thread::Builder::new()
            .name("lsr-write-behind".into())
            .spawn(move || {
                let mut result = Ok(());
                for block in rx.iter() {
                    if let Err(err) = file.write_all(&block) {
                        result = Err(err);
                        break;
                    }
                }
                (file, result)
            })?;
        Ok(Self {
            pending: Vec::with_capacity(BLOCK),
            tx: Some(tx),
            thread: Some(thread),
        })
    }

    fn write(&mut self, chunk: &[u8]) -> io::Result<()> {
        self.pending.extend_from_slice(chunk);
        if self.pending.len() < BLOCK {
            return Ok(());
        }
        let block = std::mem::replace(&mut self.pending, Vec::with_capacity(BLOCK));
        let sent = self.tx.as_ref().is_some_and(|tx| tx.send(block).is_ok());
        if sent {
            return Ok(());
        }
        // The thread stopped: a write failed. Its error is the answer.
        self.finish()
            .and(Err(io::Error::other("the write-behind thread ended")))
    }

    /// Sends what is gathered, waits for the thread and returns its file, or its first error.
    fn finish(&mut self) -> io::Result<T> {
        if let Some(tx) = self.tx.take()
            && !self.pending.is_empty()
        {
            // A thread that stopped has said why in its result.
            let _sent = tx.send(std::mem::take(&mut self.pending));
        }
        match self.thread.take().map(JoinHandle::join) {
            Some(Ok((file, result))) => result.map(|()| file),
            Some(Err(_)) => Err(io::Error::other("the write-behind thread panicked")),
            None => Err(io::Error::other("the write-behind thread is gone")),
        }
    }
}

impl<T: FsFile> Drop for Behind<T> {
    fn drop(&mut self) {
        let _finished = self.finish();
    }
}

mod filesystem;
mod journal;

#[cfg(test)]
mod tests;
