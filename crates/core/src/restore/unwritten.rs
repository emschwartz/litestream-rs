//! The pages a chain has grown the database over and not yet written.
//!
//! SQLite writes every page it grows into, so a chain that leaves one of them unwritten is
//! no database SQLite committed: the sink reads the page as zeros. A later file may still
//! write it or cut the database back below it, so the chain is judged where it ends, never
//! file by file: a snapshot Go v0.5.0 to v0.5.18 wrote can hold state past its last
//! transaction (`docs/decisions/D718.md`), and the file after it then looks short although
//! the database the chain ends in is whole.
//!
//! Pages are held as runs, at most [MAX_UNWRITTEN_RUNS] of them. A sound chain ends with
//! none. Past the bound the highest run is forgotten and only where the lowest forgotten
//! one began is kept, so the chain is refused unless a later file cuts the database back
//! below that page.

use lsr_ltx::{DbPages, PageNo, PageSize};

use super::{FileFault, MAX_UNWRITTEN_RUNS, RestoreError};
use crate::compact::first_holdable;
use crate::layout::FileKey;

/// Pages from `first` up to `end` (excluded) that `grew` added to the database and no file
/// has written since. `first` is a page a file can hold, so a run is never only the lock page.
#[derive(Clone, Copy, Debug)]
struct Run {
    first: PageNo,
    end: u32,
    grew: FileKey,
}

impl Run {
    /// The pages of `lo..end`, when a file can hold one of them.
    fn new(lo: u32, end: u32, size: PageSize, grew: FileKey) -> Option<Self> {
        let first = first_holdable(lo, end, size)?;
        Some(Self { first, end, grew })
    }
}

/// What a chain applied so far has grown over and not written. `MAX` is the bound on runs,
/// a parameter so a test can reach past it.
#[derive(Debug, Default)]
pub(super) struct Unwritten<const MAX: usize = MAX_UNWRITTEN_RUNS> {
    /// Ascending and disjoint, none past the database's end.
    runs: Vec<Run>,
    /// The lowest of the runs forgotten past `MAX` and not yet cut off.
    forgotten: Option<Run>,
}

impl<const MAX: usize> Unwritten<MAX> {
    /// `file` takes the database from `before` pages to `after`, before any of its pages.
    pub(super) fn resize(
        &mut self,
        before: DbPages,
        after: DbPages,
        size: PageSize,
        file: FileKey,
    ) {
        let end = after.get().saturating_add(1);
        let kept = self.runs.partition_point(|run| run.first.get() < end);
        self.runs.truncate(kept);
        if let Some(last) = self.runs.last_mut() {
            last.end = last.end.min(end);
        }
        // No forgotten page is below the first of the lowest forgotten run.
        self.forgotten = self.forgotten.filter(|run| run.first.get() < end);
        if let Some(grown) = Run::new(before.get().saturating_add(1), end, size, file) {
            self.insert(self.runs.len(), grown);
        }
    }

    /// `pgno` was written.
    pub(super) fn write(&mut self, pgno: PageNo, size: PageSize) {
        let page = pgno.get();
        let at = self.runs.partition_point(|run| run.end <= page);
        let Some(run) = self.runs.get_mut(at).filter(|run| run.first <= pgno) else {
            return;
        };
        let below = Run::new(run.first.get(), page, size, run.grew);
        let above = Run::new(page.saturating_add(1), run.end, size, run.grew);
        match (below, above) {
            (Some(below), above) => {
                *run = below;
                if let Some(above) = above {
                    self.insert(at.saturating_add(1), above);
                }
            }
            (None, Some(above)) => *run = above,
            (None, None) => {
                self.runs.remove(at);
            }
        }
    }

    /// Holds `run` at `at`; past `MAX` the highest run is forgotten.
    fn insert(&mut self, at: usize, run: Run) {
        self.runs.insert(at, run);
        if self.runs.len() > MAX
            && let Some(highest) = self.runs.pop()
        {
            let forgotten = self.forgotten.into_iter().chain([highest]);
            self.forgotten = forgotten.min_by_key(|run| run.first);
        }
    }

    /// The chain ends here: refused if a page it grew over was never written, or may not
    /// have been.
    pub(super) fn judge(&self) -> Result<(), RestoreError> {
        let (run, fault) = match (self.runs.first(), self.forgotten) {
            (Some(run), _) => (*run, FileFault::PageNotWritten { pgno: run.first }),
            (None, Some(run)) => (run, FileFault::TooManyUnwrittenRuns { pgno: run.first }),
            (None, None) => return Ok(()),
        };
        Err(RestoreError::File {
            key: run.grew,
            fault,
        })
    }
}
