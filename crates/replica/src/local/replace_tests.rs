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
    CreateError, Existing, FileSink, Journals, PublishError, PublishFs, PublishStep,
    preflight_over, publish_steps, suffixed,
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

const THEIRS: &[u8] = b"someone else's";

/// The real sink, with another process creating files during one step of the publish.
struct Rival {
    sink: FileSink,
    /// `RemoveJournals`: between the two checks. `Rename`: after the second.
    during: PublishStep,
    /// What it creates, by suffix to the target's name.
    creates: &'static [&'static str],
}

impl Rival {
    fn act(&self, step: PublishStep) -> io::Result<()> {
        if step == self.during {
            for suffix in self.creates {
                fs::write(suffixed(&self.sink.target, suffix), THEIRS)?;
            }
        }
        Ok(())
    }
}

impl PublishFs for Rival {
    fn sync_scratch(&mut self) -> io::Result<()> {
        self.sink.sync_scratch()
    }

    fn not_replaceable(&self) -> io::Result<Option<PathBuf>> {
        self.sink.not_replaceable()
    }

    fn remove_journals(&self) -> (Journals, io::Result<()>) {
        let (journals, removal) = self.sink.remove_journals();
        (
            journals,
            removal.and_then(|()| self.act(PublishStep::RemoveJournals)),
        )
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.sink.sync_dir()
    }

    fn rename(&self) -> io::Result<()> {
        self.act(PublishStep::Rename)?;
        self.sink.rename()
    }
}

#[test]
fn files_created_between_the_two_checks_are_refused_and_kept() {
    const CREATED: [&[&str]; 4] = [&[""], &["-wal"], &["-journal"], &["", "-wal"]];
    for existing in [Existing::Refuse, Existing::Empty] {
        for creates in CREATED {
            let dir = TempDir::new().unwrap();
            let target = dir.path().join("db");
            let mut rival = Rival {
                sink: one_page(&target, existing).unwrap(),
                during: PublishStep::RemoveJournals,
                creates,
            };
            let err = publish_steps(&mut rival, &target).unwrap_err();
            assert!(
                matches!(
                    &err,
                    PublishError::NotVisible {
                        step: PublishStep::CheckAgain,
                        source,
                        ..
                    } if source.kind() == io::ErrorKind::AlreadyExists
                ),
                "{existing:?} {creates:?}: {err}"
            );
            for suffix in creates {
                assert_eq!(fs::read(suffixed(&target, suffix)).unwrap(), THEIRS);
            }
            assert_eq!(target.exists(), creates.contains(&""), "{creates:?}");
        }
    }
}

/// The accepted limit of checking and then renaming (docs/decisions/D770.md), pinned so that
/// nobody takes it for covered: of a database created after the second check, the file is
/// overwritten and the WAL stays beside the restored one, and nothing says so.
#[test]
fn a_target_created_after_the_last_check_is_overwritten_and_its_wal_stays() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    let mut rival = Rival {
        sink: one_page(&target, Existing::Refuse).unwrap(),
        during: PublishStep::Rename,
        creates: &["", "-wal"],
    };
    publish_steps(&mut rival, &target).unwrap();
    assert_eq!(fs::read(&target).unwrap(), vec![7_u8; 512]);
    assert_eq!(fs::read(suffixed(&target, "-wal")).unwrap(), THEIRS);
    assert!(!dir.path().join("db.restore").exists());
}

/// Without `-force` a journal file is never the restore's to remove, at the removal step too.
#[test]
fn only_any_mode_removes_journal_files() {
    for (existing, expected) in [
        (Existing::Refuse, Journals::Kept),
        (Existing::Empty, Journals::Kept),
        (Existing::Any, Journals::Removed),
    ] {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("db");
        let sink = one_page(&target, existing).unwrap();
        for suffix in ["-wal", "-shm", "-journal"] {
            fs::write(suffixed(&target, suffix), THEIRS).unwrap();
        }
        let (journals, removal) = sink.remove_journals();
        removal.unwrap();
        assert_eq!(journals, expected, "{existing:?}");
        for suffix in ["-wal", "-shm", "-journal"] {
            assert_eq!(
                suffixed(&target, suffix).exists(),
                expected == Journals::Kept,
                "{existing:?} {suffix}"
            );
        }
    }
}

/// A forced publish that stops part way through the removal says the journal files are gone.
#[test]
fn a_forced_publish_that_fails_after_removing_a_journal_says_so() {
    let dir = TempDir::new().unwrap();
    let target = dir.path().join("db");
    fs::write(&target, b"old database").unwrap();
    fs::write(suffixed(&target, "-wal"), b"old wal").unwrap();
    // A directory cannot be removed as a file, so the removal stops here.
    fs::create_dir(suffixed(&target, "-shm")).unwrap();
    let err = one_page(&target, Existing::Any)
        .unwrap()
        .publish()
        .unwrap_err();
    assert!(
        matches!(
            err,
            PublishError::JournalsRemoved {
                step: PublishStep::RemoveJournals,
                ..
            }
        ),
        "{err}"
    );
    assert_eq!(fs::read(&target).unwrap(), b"old database");
    assert!(!suffixed(&target, "-wal").exists());
}

/// Records each step and fails the one named.
struct Traced {
    fail: Option<PublishStep>,
    /// What the removal step says it did.
    journals: Journals,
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
        let (name, step) = if self.ops.borrow().contains(&"check") {
            ("check again", PublishStep::CheckAgain)
        } else {
            ("check", PublishStep::CheckReplaceable)
        };
        self.op(name, step).map(|()| None)
    }

    fn remove_journals(&self) -> (Journals, io::Result<()>) {
        let done = self.op("remove journals", PublishStep::RemoveJournals);
        (self.journals, done)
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
        journals: Journals::Kept,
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
            "check again",
            "rename",
            "sync dir"
        ]
    );
}

#[test]
fn each_failed_step_says_whether_the_target_is_visible() {
    // Each step, and whether journal files can be gone when it fails.
    for (step, after_removal) in [
        (PublishStep::SyncScratch, false),
        (PublishStep::CheckReplaceable, false),
        (PublishStep::RemoveJournals, true),
        (PublishStep::SyncJournals, true),
        (PublishStep::CheckAgain, true),
        (PublishStep::Rename, true),
        (PublishStep::SyncName, true),
    ] {
        for journals in [Journals::Kept, Journals::Removed] {
            let mut fs = Traced {
                fail: Some(step),
                journals,
                ops: RefCell::new(Vec::new()),
            };
            let err = publish_steps(&mut fs, Path::new("/t/db")).unwrap_err();
            let (at, visible, removed) = match &err {
                PublishError::NotVisible { step, .. } => (*step, false, false),
                PublishError::JournalsRemoved { step, .. } => (*step, false, true),
                PublishError::VisibleNotDurable { step, .. } => (*step, true, false),
                PublishError::Integrity(_) => panic!("{step:?}: the steps run no check"),
            };
            assert_eq!(at, step);
            assert_eq!(visible, fs.renamed(), "{step:?}: {err}");
            // Once the restored database is in place, the old journal files are no loss.
            let lost = after_removal && journals == Journals::Removed && !visible;
            assert_eq!(removed, lost, "{step:?} {journals:?}: {err}");
            let text = err.to_string();
            assert_eq!(text.contains("already removed"), lost, "{text}");
            assert!(text.contains("/t/db"), "{text}");
            let left = if visible {
                PublishLeft::VisibleNotDurable
            } else {
                PublishLeft::Nothing
            };
            assert_eq!(err.left(), left, "{step:?}");
            assert_eq!(step.after_rename(), fs.renamed(), "{step:?}");
        }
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
            "checking the target before publishing",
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
            PublishStep::CheckAgain,
            "checking the target again before the rename",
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
