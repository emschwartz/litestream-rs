//! Publishing under each mode ([Existing]): what each replaces and refuses, that a restore
//! which never publishes leaves the old file, the order of the publish steps, and what each
//! failed step says it left.

use std::cell::RefCell;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use lsr_core::{DatabaseSink, PublishFailure, PublishLeft};
use lsr_ltx::{PageNo, PageRef, PageSize};
use tempfile::TempDir;

use super::{
    CreateError, Existing, FileSink, PublishError, PublishFs, PublishStep, preflight_over,
    publish_steps,
};

fn one_page(target: &Path, existing: Existing) -> Result<FileSink, CreateError> {
    FileSink::create_over(target, existing).map(write_one)
}

fn write_one(mut sink: FileSink) -> FileSink {
    let size = PageSize::new(512).unwrap();
    let page = [7_u8; 512];
    sink.write_page(PageRef::new(PageNo::new(1, size).unwrap(), size, &page).unwrap())
        .unwrap();
    sink
}

#[test]
fn empty_mode_replaces_an_empty_file_and_refuses_anything_else() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"").unwrap();
    one_page(&target, Existing::Empty)
        .unwrap()
        .publish()
        .unwrap();
    assert_eq!(fs::read(&target).unwrap(), vec![7_u8; 512]);
    // Now not empty: refused, and kept.
    assert!(matches!(
        one_page(&target, Existing::Empty),
        Err(CreateError::TargetExists(_))
    ));
    assert_eq!(fs::read(&target).unwrap(), vec![7_u8; 512]);
    // A journal beside an empty file is still refused without -force.
    let other = dir.path().join("other");
    fs::write(&other, b"").unwrap();
    fs::write(dir.path().join("other-wal"), b"stale").unwrap();
    assert!(matches!(
        one_page(&other, Existing::Empty),
        Err(CreateError::JournalFile { .. })
    ));
}

#[test]
fn any_mode_replaces_a_database_and_removes_its_journal_files() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"old database").unwrap();
    for suffix in ["-wal", "-shm", "-journal"] {
        fs::write(dir.path().join(format!("db{suffix}")), b"old").unwrap();
    }
    assert!(preflight_over(&target, Existing::Any).unwrap().is_empty());
    one_page(&target, Existing::Any).unwrap().publish().unwrap();
    assert_eq!(fs::read(&target).unwrap(), vec![7_u8; 512]);
    let left: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(left, vec!["db".to_owned()]);
}

#[test]
fn a_restore_that_never_publishes_leaves_the_old_database() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"old database").unwrap();
    fs::write(dir.path().join("db-wal"), b"old wal").unwrap();
    drop(one_page(&target, Existing::Any).unwrap());
    assert_eq!(fs::read(&target).unwrap(), b"old database");
    assert_eq!(fs::read(dir.path().join("db-wal")).unwrap(), b"old wal");
    assert!(!dir.path().join("db.restore").exists());
}

#[test]
fn a_directory_is_never_replaced() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::create_dir(&target).unwrap();
    for existing in [Existing::Refuse, Existing::Empty, Existing::Any] {
        assert!(matches!(
            one_page(&target, existing),
            Err(CreateError::TargetExists(_))
        ));
    }
}

#[test]
fn a_target_filled_during_the_restore_is_not_replaced_in_empty_mode() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"").unwrap();
    let sink = one_page(&target, Existing::Empty).unwrap();
    fs::write(&target, b"written meanwhile").unwrap();
    let err = sink.publish().unwrap_err();
    assert!(matches!(
        err,
        PublishError::NotVisible {
            step: PublishStep::CheckReplaceable,
            ..
        }
    ));
    assert_eq!(fs::read(&target).unwrap(), b"written meanwhile");
}

/// A failure to look at the target is not an absent target.
#[test]
fn a_target_that_cannot_be_inspected_is_refused() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("file");
    fs::write(&file, b"not a directory").unwrap();
    for existing in [Existing::Refuse, Existing::Empty, Existing::Any] {
        assert!(matches!(
            one_page(&file.join("db"), existing),
            Err(CreateError::Inspect { .. })
        ));
    }
}

#[test]
fn refuse_mode_refuses_an_empty_file_before_and_during_the_restore() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"").unwrap();
    assert!(matches!(
        one_page(&target, Existing::Refuse),
        Err(CreateError::TargetExists(_))
    ));
    fs::remove_file(&target).unwrap();
    let sink = one_page(&target, Existing::Refuse).unwrap();
    fs::write(&target, b"").unwrap();
    let err = sink.publish().unwrap_err();
    assert_eq!(err.left(), PublishLeft::Nothing);
    assert!(matches!(
        &err,
        PublishError::NotVisible {
            step: PublishStep::CheckReplaceable,
            source,
            ..
        } if source.kind() == io::ErrorKind::AlreadyExists
    ));
    assert_eq!(fs::read(&target).unwrap(), b"");
    assert!(!dir.path().join("db.restore").exists());
}

/// The real sink, with another process creating the target right after the last check.
struct RivalAfterCheck(FileSink);

impl PublishFs for RivalAfterCheck {
    fn sync_scratch(&mut self) -> io::Result<()> {
        self.0.sync_scratch()
    }

    fn not_replaceable(&self) -> io::Result<Option<PathBuf>> {
        let blocked = self.0.not_replaceable()?;
        fs::write(&self.0.target, b"someone else's")?;
        Ok(blocked)
    }

    fn remove_journals(&self) -> io::Result<()> {
        self.0.remove_journals()
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.0.sync_dir()
    }

    fn rename(&self) -> io::Result<()> {
        self.0.rename()
    }
}

/// The accepted limit of checking and then renaming (docs/decisions/D770.md), pinned so that
/// nobody takes it for covered: a file created after the last check is overwritten, and
/// nothing says so.
#[test]
fn a_target_created_after_the_last_check_is_overwritten() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    let mut fs = RivalAfterCheck(one_page(&target, Existing::Refuse).unwrap());
    publish_steps(&mut fs, &target).unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), vec![7_u8; 512]);
    assert!(!dir.path().join("db.restore").exists());
}

/// Records each step and fails the one named.
struct Traced {
    fail: Option<PublishStep>,
    ops: RefCell<Vec<&'static str>>,
}

impl Traced {
    fn op(&self, name: &'static str, step: PublishStep) -> io::Result<()> {
        if self.fail == Some(step) {
            return Err(io::Error::other("injected"));
        }
        self.ops.borrow_mut().push(name);
        Ok(())
    }

    fn renamed(&self) -> bool {
        self.ops.borrow().contains(&"rename")
    }
}

impl PublishFs for Traced {
    fn sync_scratch(&mut self) -> io::Result<()> {
        self.op("sync scratch", PublishStep::SyncScratch)
    }

    fn not_replaceable(&self) -> io::Result<Option<PathBuf>> {
        self.op("check", PublishStep::CheckReplaceable)
            .map(|()| None)
    }

    fn remove_journals(&self) -> io::Result<()> {
        self.op("remove journals", PublishStep::RemoveJournals)
    }

    fn sync_dir(&self) -> io::Result<()> {
        let step = if self.renamed() {
            PublishStep::SyncName
        } else {
            PublishStep::SyncJournals
        };
        self.op("sync dir", step)
    }

    fn rename(&self) -> io::Result<()> {
        self.op("rename", PublishStep::Rename)
    }
}

#[test]
fn journal_removals_are_synced_before_the_rename() {
    let mut fs = Traced {
        fail: None,
        ops: RefCell::new(Vec::new()),
    };
    publish_steps(&mut fs, Path::new("/t/db")).unwrap();
    assert_eq!(
        *fs.ops.borrow(),
        [
            "sync scratch",
            "check",
            "remove journals",
            "sync dir",
            "rename",
            "sync dir"
        ]
    );
}

#[test]
fn each_failed_step_says_whether_the_target_is_visible() {
    for step in [
        PublishStep::SyncScratch,
        PublishStep::CheckReplaceable,
        PublishStep::RemoveJournals,
        PublishStep::SyncJournals,
        PublishStep::Rename,
        PublishStep::SyncName,
    ] {
        let mut fs = Traced {
            fail: Some(step),
            ops: RefCell::new(Vec::new()),
        };
        let err = publish_steps(&mut fs, Path::new("/t/db")).unwrap_err();
        let (at, visible) = match &err {
            PublishError::NotVisible { step, .. } => (*step, false),
            PublishError::VisibleNotDurable { step, .. } => (*step, true),
            PublishError::Integrity(_) => panic!("{step:?}: the steps run no check"),
        };
        assert_eq!(at, step);
        assert_eq!(visible, fs.renamed(), "{step:?}: {err}");
        let left = if visible {
            PublishLeft::VisibleNotDurable
        } else {
            PublishLeft::Nothing
        };
        assert_eq!(err.left(), left, "{step:?}");
        assert!(err.to_string().contains("/t/db"), "{err}");
        assert_eq!(step.after_rename(), fs.renamed(), "{step:?}");
    }
}

/// Each step's text goes into the operator's message for a failed publish.
#[test]
fn each_publish_step_names_itself_for_the_operator() {
    let named = [
        (
            PublishStep::Check,
            "running SQLite's check of the restored database",
        ),
        (PublishStep::SyncScratch, "syncing the restored data"),
        (
            PublishStep::CheckReplaceable,
            "checking the target before the rename",
        ),
        (
            PublishStep::RemoveJournals,
            "removing the replaced database's journal files",
        ),
        (
            PublishStep::SyncJournals,
            "syncing the directory before the rename",
        ),
        (
            PublishStep::Rename,
            "renaming the restored file to the target",
        ),
        (
            PublishStep::SyncName,
            "syncing the directory after the rename",
        ),
    ];
    for (step, text) in named {
        assert_eq!(step.to_string(), text);
    }
}
