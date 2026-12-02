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
//! The model names no commit for a transaction another writer's files taint ([`crate::taint`]),
//! even once those files are gone, since the engine compacted or wrote over them. There Go must
//! restore what this engine's restore does: the same bytes mean the same database to both.
//! Only `Latest` is asked: Go's `-timestamp` and `-txid` mean other things
//! (`docs/differences-from-go.md`).

use std::fmt;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

use lsr_core::conformance::block_on;
use lsr_core::{Database, ObjectStore, ReadLen, RestoreError, RestoreTarget, Upload, WriteMode};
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
    /// `Latest` is tainted and this engine's restore refuses a file inside the range.
    TaintedRefused,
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
            Self::TaintedRefused => "go.unjudged.tainted_refused",
        }
    }
}

/// Reach key counting runs whose newest transaction is tainted and Go restored as this engine does.
pub const TAINTED_MARK: &str = "go.judged.tainted";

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

/// The database Go must restore.
enum Want {
    /// The model's, for the transaction's commit.
    Model(Rc<PageImage>),
    /// What this engine restored.
    Restored(Database),
}

impl Want {
    /// The first page where `got`, a database file, differs from it.
    fn first_diff(&self, got: &[u8]) -> Option<u32> {
        match self {
            Self::Model(image) => first_diff(
                (image.page_size().bytes(), image.db_size()),
                |pgno| image.page(pgno).map(|page| page.to_vec()),
                got,
            ),
            Self::Restored(db) => first_diff(
                (db.page_size().bytes(), db.page_count()),
                |pgno| db.page(pgno),
                got,
            ),
        }
    }
}

/// The first page where `got`, a database file, differs from the `want` pages of `size` bytes
/// that `page` gives.
fn first_diff(
    (size, want): (usize, u32),
    page: impl Fn(u32) -> Option<Vec<u8>>,
    got: &[u8],
) -> Option<u32> {
    let have = u32::try_from(got.len().checked_div(size).unwrap_or(0)).unwrap_or(u32::MAX);
    if want != have || !got.len().is_multiple_of(size) {
        return Some(want.min(have).saturating_add(1));
    }
    let mut pages = got.chunks_exact(size);
    (1..=want).find(|pgno| {
        let actual = pages.next();
        page(*pgno).as_deref() != actual
    })
}

/// What the end of a run asked of Go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Judged {
    /// Go restored the model's pages for the transaction `Latest` reaches.
    Agreed(Txid),
    /// `Latest` reaches a transaction another writer's files taint, for which the model holds no
    /// commit: Go restored, page for page, what this engine's restore does.
    AgreedTainted(Txid),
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
    if files.iter().any(|file| w.go.stands(&file.key, file.size)) {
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
    let span = w.taint.span(&w.remote_recorder);
    let tainted = span.filter(|span| span.holds(reached));
    let want = match tainted {
        None => Want::Model(w.image_of(reached)?),
        Some(span) => match crate::restores::run(&w.remote_raw, RestoreTarget::Latest)? {
            Ok((_, db)) => Want::Restored(db),
            Err(RestoreError::File { key, .. }) if span.touches(key.range()) => {
                return Ok(Judged::Unjudged(Unjudged::TaintedRefused));
            }
            Err(err) => return Err(bug_fault(format!("restoring a tainted replica: {err}"))),
        },
    };
    let dir = tempfile::tempdir().map_err(|e| bug_fault(format!("a directory for Go: {e}")))?;
    dump(w, dir.path())?;
    let disagree = |answer| Violation::GoDisagrees {
        reached: reached.get(),
        answer,
    };
    match go.ask(dir.path()) {
        GoAnswer::Refused(detail) => Err(disagree(GoDisagreement::Refused { detail })),
        GoAnswer::Restored(bytes) => match (want.first_diff(&bytes), want) {
            (Some(page), _) => Err(disagree(GoDisagreement::DiffersAt { page })),
            (None, Want::Model(_)) => Ok(Judged::Agreed(reached)),
            (None, Want::Restored(_)) => Ok(Judged::AgreedTainted(reached)),
        },
    }
}
