//! Each filesystem call the store tolerates an error from (a file already gone, a directory
//! already made, a hard link the filesystem cannot make), failed with that error and with one
//! it must not tolerate: the first is absorbed, the second reaches the caller. The errors are
//! the errno the kernel answers with, since more than one errno shares an `io::ErrorKind`.

use rustix::io::Errno;

use super::*;

/// The call [`Faulty`] fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    ReadDir,
    Metadata,
    CreateDir,
    SyncDir,
    HardLink,
    RemoveFile,
    CreateNew,
}

/// The real filesystem, with every call of `op` failing with `errno`.
#[derive(Clone, Copy, Debug)]
struct Faulty {
    op: Op,
    errno: Errno,
}

impl Faulty {
    fn check(self, op: Op) -> io::Result<()> {
        if self.op == op {
            return Err(self.errno.into());
        }
        Ok(())
    }
}

impl Fs for Faulty {
    type File = <RealFs as Fs>::File;

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.check(Op::ReadDir)?;
        RealFs.read_dir(dir)
    }

    fn metadata(&self, path: &Path) -> io::Result<Meta> {
        self.check(Op::Metadata)?;
        RealFs.metadata(path)
    }

    fn try_exists(&self, path: &Path) -> io::Result<bool> {
        RealFs.try_exists(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.check(Op::CreateDir)?;
        RealFs.create_dir(path)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.check(Op::SyncDir)?;
        RealFs.sync_dir(dir)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        RealFs.rename(from, to)
    }

    fn hard_link(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.check(Op::HardLink)?;
        RealFs.hard_link(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.check(Op::RemoveFile)?;
        RealFs.remove_file(path)
    }

    fn create_new(&self, path: &Path) -> io::Result<Self::File> {
        self.check(Op::CreateNew)?;
        RealFs.create_new(path)
    }

    fn open(&self, path: &Path) -> io::Result<Self::File> {
        RealFs.open(path)
    }
}

const DENIED: Errno = Errno::ACCESS;

/// Commits `key` through a store on the real filesystem.
fn put(root: &Path, key: FileKey) {
    block_on(async {
        let store = FsStore::new(root);
        let mut up = store
            .begin_upload(&key, Timestamp::from_unix_millis(1), WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"data").await.unwrap();
        up.commit().await.unwrap();
    });
}

/// A store on `root` whose `op` fails with `errno`.
fn faulty(root: &Path, op: Op, errno: Errno) -> FsStore<Faulty> {
    FsStore::with_fs(root, Faulty { op, errno })
}

/// Starts an upload of `key` on `store`, leaving its scratch file.
fn begun(store: &FsStore<Faulty>, key: FileKey) -> Result<FsUpload<Faulty>, StoreError> {
    block_on(store.begin_upload(&key, Timestamp::from_unix_millis(1), WriteMode::New))
}

#[test]
fn a_missing_directory_already_made_is_fine_and_a_refused_one_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a/b");
    let made = Faulty {
        op: Op::CreateDir,
        errno: Errno::EXIST,
    };
    create_dirs_durably(&made, &path, &mut |_| Ok(())).unwrap();
    let denied = Faulty {
        op: Op::CreateDir,
        errno: DENIED,
    };
    create_dirs_durably(&denied, &path, &mut |_| Ok(())).unwrap_err();
}

#[test]
fn a_listing_absorbs_only_a_gone_level_or_a_gone_file() {
    let dir = tempfile::tempdir().unwrap();
    put(dir.path(), key(0, 1, 1));
    let list =
        |op, errno| block_on(faulty(dir.path(), op, errno).list(Level::ZERO, None, PageLimit::MAX));
    assert_eq!(list(Op::ReadDir, Errno::NOENT).unwrap().files, vec![]);
    list(Op::ReadDir, DENIED).unwrap_err();
    // A file deleted between the directory read and its stat is gone, not an error.
    assert_eq!(list(Op::Metadata, Errno::NOENT).unwrap().files, vec![]);
    list(Op::Metadata, DENIED).unwrap_err();
}

#[test]
fn a_taken_scratch_name_is_skipped_and_a_refused_one_ends_the_upload() {
    let dir = tempfile::tempdir().unwrap();
    let taken = begun(
        &faulty(dir.path(), Op::CreateNew, Errno::EXIST),
        key(0, 1, 1),
    );
    assert!(
        matches!(taken, Err(StoreError::ScratchExhausted { .. })),
        "{taken:?}"
    );
    let denied = begun(&faulty(dir.path(), Op::CreateNew, DENIED), key(0, 1, 1));
    assert!(
        matches!(denied, Err(ref err) if !matches!(err, StoreError::ScratchExhausted { .. })),
        "{denied:?}"
    );
}

#[test]
fn removing_scratch_absorbs_only_what_is_already_gone() {
    let dir = tempfile::tempdir().unwrap();
    // The level directory is made and the dropped upload leaves its scratch file behind.
    drop(begun(&faulty(dir.path(), Op::HardLink, DENIED), key(0, 1, 1)).unwrap());
    let remove = |op, errno| block_on(faulty(dir.path(), op, errno).remove_scratch());
    remove(Op::ReadDir, DENIED).unwrap_err();
    assert_eq!(remove(Op::RemoveFile, Errno::NOENT), Ok(0));
    remove(Op::RemoveFile, DENIED).unwrap_err();
}

#[test]
fn a_delete_absorbs_only_a_file_or_directory_already_gone() {
    for (op, errno, ok) in [
        (Op::RemoveFile, Errno::NOENT, true),
        (Op::RemoveFile, DENIED, false),
        (Op::SyncDir, Errno::NOENT, true),
        (Op::SyncDir, DENIED, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        put(dir.path(), key(0, 1, 1));
        let got = block_on(faulty(dir.path(), op, errno).delete(&[key(0, 1, 1)]));
        assert_eq!(got.is_ok(), ok, "{op:?} {errno:?}: {got:?}");
    }
}

/// A create-only commit publishes by rename only where `link` says the filesystem has no hard
/// links, whichever errno says it. A taken name is refused first.
#[test]
fn a_create_only_commit_tells_a_taken_key_from_a_filesystem_without_links() {
    let commit = |errno| {
        let dir = tempfile::tempdir().unwrap();
        let store = faulty(dir.path(), Op::HardLink, errno);
        let result = block_on(async {
            let mut up = begun(&store, key(0, 1, 1)).unwrap();
            up.write(b"data").await.unwrap();
            up.commit().await
        });
        let published = fs::read(store.file_path(&key(0, 1, 1))).ok();
        (result, published)
    };
    let (taken, _) = commit(Errno::EXIST);
    assert!(
        matches!(taken, Err(StoreError::AlreadyExists { .. })),
        "{taken:?}"
    );
    // Linux answers EPERM for a filesystem with no link operation (exFAT, vfat, many FUSE
    // and network mounts), macOS ENOTSUP; some drivers answer the other two.
    for errno in [Errno::PERM, Errno::NOTSUP, Errno::OPNOTSUPP, Errno::NOSYS] {
        let (renamed, published) = commit(errno);
        assert!(renamed.is_ok(), "{errno:?}: {renamed:?}");
        assert_eq!(published.as_deref(), Some(&b"data"[..]), "{errno:?}");
    }
    // A directory this process may not write, and faults that say nothing about links.
    for errno in [DENIED, Errno::IO, Errno::NOSPC] {
        let (failed, published) = commit(errno);
        assert!(
            matches!(failed, Err(ref err) if !matches!(err, StoreError::AlreadyExists { .. })),
            "{errno:?}: {failed:?}"
        );
        assert_eq!(published, None, "{errno:?}");
    }
}

#[test]
fn an_abort_absorbs_only_a_scratch_file_already_gone() {
    let abort = |errno| {
        let dir = tempfile::tempdir().unwrap();
        let store = faulty(dir.path(), Op::RemoveFile, errno);
        block_on(begun(&store, key(0, 1, 1)).unwrap().abort())
    };
    assert_eq!(abort(Errno::NOENT), Ok(()));
    abort(DENIED).unwrap_err();
}
