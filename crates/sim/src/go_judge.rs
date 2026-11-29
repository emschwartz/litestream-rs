//! The independent judge: pinned Go restores a dump of the replica, and its database is compared
//! with the model's (`docs/decisions/D324.md`).
//!
//! The oracle and the history judge decode the replica with the code under test. Go wrote the
//! format and shares nothing with it, so at the end of a run [`judge`] dumps the bucket to a
//! directory in Go's file layout, through [`lsr_store_fs::FsStore`], and hands the directory to
//! the run's [`GoJudge`]: a closure the caller supplies (the Go-spawning test in `lsr-compat`;
//! this crate runs no process). The answer is compared page for page with the model's image of
//! the transaction `Latest` reaches.
//!
//! Only a replica the contract plans is put to Go: a listing that holds a damaged or another
//! writer's file, or one whose `Latest` the contract refuses, is counted unjudged. Go exiting
//! zero where this engine refuses is never a failure (Go is the more tolerant reader); Go
//! refusing, or restoring other pages, where the contract plans is a [`Violation::GoDisagrees`].
//! Only `Latest` is asked: Go's `-timestamp` and `-txid` mean other things
//! (`docs/differences-from-go.md`).

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use lsr_core::conformance::block_on;
use lsr_core::{ObjectStore, ReadLen, Upload, WriteMode};
use lsr_ltx::Txid;
use lsr_store_fs::FsStore;

use crate::contract::{self, Expected};
use crate::model::PageImage;
use crate::oracle::{GoDisagreement, Violation, bug_fault, newest_of, replica_files};
use crate::world::World;

/// What Go said of a dumped replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GoAnswer {
    /// Go exited zero; the database file it wrote.
    Restored(Vec<u8>),
    /// Go exited non-zero; its status and the tail of its output.
    Refused(String),
}

/// What restores the replica a directory holds, with Go.
#[derive(Clone)]
pub struct GoJudge(Arc<dyn Fn(&Path) -> GoAnswer + Send + Sync>);

impl GoJudge {
    /// A judge that asks `restore` with the replica's root directory.
    pub fn new(restore: impl Fn(&Path) -> GoAnswer + Send + Sync + 'static) -> Self {
        Self(Arc::new(restore))
    }

    /// Asks the judge about the replica under `root`.
    #[must_use]
    pub fn ask(&self, root: &Path) -> GoAnswer {
        (self.0)(root)
    }
}

impl fmt::Debug for GoJudge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GoJudge")
    }
}

/// Why a run's replica was not put to Go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unjudged {
    /// The replica holds no file.
    Empty,
    /// Another writer's file stands in it.
    Foreign,
    /// A file the store damaged as it published it stands in it.
    Damaged,
    /// The contract does not plan `Latest`.
    NotPlanned,
}

impl Unjudged {
    /// The reach key counting a run left unjudged for this reason.
    #[must_use]
    pub const fn mark(self) -> &'static str {
        match self {
            Self::Empty => "go.unjudged.empty",
            Self::Foreign => "go.unjudged.foreign",
            Self::Damaged => "go.unjudged.damaged",
            Self::NotPlanned => "go.unjudged.not_planned",
        }
    }
}

/// Reach key counting runs Go restored to the model's pages.
pub const JUDGED_MARK: &str = "go.judged";

/// Dumps the replica into `root` as Go's file replica lays it out, each file with its created-at
/// time as its mtime.
fn dump(w: &World, root: &Path) -> Result<(), Violation> {
    let fail = |what: &dyn fmt::Display| bug_fault(format!("dumping the replica for Go: {what}"));
    let store = FsStore::new(root);
    for file in replica_files(&w.remote_raw) {
        let len = u32::try_from(file.size)
            .ok()
            .and_then(ReadLen::new)
            .ok_or_else(|| fail(&format_args!("{:?} has size {}", file.key, file.size)))?;
        let created = file
            .created_at()
            .ok_or_else(|| fail(&format_args!("{:?} has no created-at time", file.key)))?;
        let bytes = block_on(w.remote_raw.read(&file.key, 0, len)).map_err(|e| fail(&e))?;
        let mut up = block_on(store.begin_sized_upload(
            &file.key,
            created.at(),
            WriteMode::New,
            Some(file.size),
        ))
        .map_err(|e| fail(&e))?;
        block_on(up.write(&bytes)).map_err(|e| fail(&e))?;
        block_on(up.commit()).map_err(|e| fail(&e))?;
    }
    Ok(())
}

/// The first page where `got`, a database file, differs from `image`.
fn first_diff(image: &PageImage, got: &[u8]) -> Option<u32> {
    let size = image.page_size().bytes();
    let want = image.db_size();
    let have = u32::try_from(got.len().checked_div(size).unwrap_or(0)).unwrap_or(u32::MAX);
    if want != have || !got.len().is_multiple_of(size) {
        return Some(want.min(have).saturating_add(1));
    }
    let mut pages = got.chunks_exact(size);
    (1..=want).find(|pgno| {
        let actual = pages.next();
        image.page(*pgno).as_deref().map(Vec::as_slice) != actual
    })
}

/// What the end of a run asked of Go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judged {
    /// Go restored the model's pages for the transaction `Latest` reaches.
    Agreed(Txid),
    /// The replica was not put to Go.
    Unjudged(Unjudged),
}

/// Puts the replica to Go when the contract plans `Latest` over a listing that holds no other
/// writer's file and none the store damaged.
///
/// # Errors
/// [`Violation::GoDisagrees`] where Go refuses or restores other pages; a `BugFault` where the
/// dump or the model's image fails.
pub fn judge(w: &World, go: &GoJudge) -> Result<Judged, Violation> {
    let files = replica_files(&w.remote_raw);
    let Some(newest) = newest_of(&files) else {
        return Ok(Judged::Unjudged(Unjudged::Empty));
    };
    if files
        .iter()
        .any(|file| w.foreign_sizes.iter().any(|(key, _)| *key == file.key))
    {
        return Ok(Judged::Unjudged(Unjudged::Foreign));
    }
    let damaged = w.remote_faults.damaged();
    if files.iter().any(|file| damaged.contains(&file.key)) {
        return Ok(Judged::Unjudged(Unjudged::Damaged));
    }
    let reach = contract::Reach::over(&files, |_| true);
    let Expected::Plan(reached) = contract::txid(&files, &reach, newest) else {
        return Ok(Judged::Unjudged(Unjudged::NotPlanned));
    };
    let image = w.image_of(reached)?;
    let dir = tempfile::tempdir().map_err(|e| bug_fault(format!("a directory for Go: {e}")))?;
    dump(w, dir.path())?;
    let disagree = |answer| Violation::GoDisagrees {
        reached: reached.get(),
        answer,
    };
    match go.ask(dir.path()) {
        GoAnswer::Refused(detail) => Err(disagree(GoDisagreement::Refused { detail })),
        GoAnswer::Restored(bytes) => match first_diff(&image, &bytes) {
            None => Ok(Judged::Agreed(reached)),
            Some(page) => Err(disagree(GoDisagreement::DiffersAt { page })),
        },
    }
}
