//! The page checksum table: what each database-file page should hold.
//!
//! SQLite writes a page to the WAL and later copies it into the database file;
//! nothing in the file says it was copied right, or that nothing else wrote it
//! since. The engine reads database-file pages for a snapshot (every page the WAL
//! does not hold) and for the pages the database grew by that no scanned WAL frame
//! holds (the "grown pages" below; `plan_pages` in `sync.rs`). [`PageChecksumTable`] is checked
//! before every such page is used, so a page that changed since the engine last
//! knew it is caught instead of shipped silently.
//!
//! What feeds it:
//! - Every WAL page a sync step staged is recorded with the digest the scan
//!   already computed on its checked read ([`lsr_wal::FrameRef::digest`]); the
//!   database file holds that page once SQLite backfills it.
//! - At a boot that continues (`Continue` or `WalRestarted`, no snapshot), every
//!   page of the staged level-0 files, oldest first so the newest wins
//!   ([`Seeding`]), taken from the one read the boot makes of each
//!   (`crate::witness::scan`); no replica call.
//! - A page not recorded yet is recorded by its first read from the database
//!   file: trust on first use, as Go trusts every read (`db.go:1562`).
//!
//! When it is emptied: at every snapshot whose cause is not the checkpoint
//! boundary or an operator's request (after a rewind it holds digests of frames
//! a power loss removed; after an unproven restart, of frames the database may
//! never have got), and when the page size changes. [`PageChecksumTable::truncate`]
//! drops pages above the commit when the database shrinks.
//!
//! What it cannot check:
//! - A database page above the previous commit that no scanned frame holds
//!   (`plan_pages`' grown pages in `sync.rs`). The table holds no page above
//!   the last commit it saw, since a shrink forgets them, so every such read is
//!   a first read and is trusted; a later snapshot checks the page.
//! - Any page at its first read after the table was emptied.
//! - The page count, `PageSource::page_count`: a file cut short or grown is read
//!   as the size it has.
//!
//! So a database-file page reaches an LTX file unchecked only on its first read
//! since the table last forgot it; a page any frame has shown is always checked.
//!
//! A page that does not match is [`Mismatch`], which the step turns into
//! `Fault::DatabasePageMismatch`. The table remembers the bytes it found: under
//! the response that keeps trying, the retry finds those same bytes and ships
//! them (that is the database the application serves), while the page stays reported
//! until a verified WAL frame records it again, the table is emptied, or an
//! operator accepts it ([`PageChecksumTable::accept`]).
//!
//! Memory: one entry per recorded page, a 4-byte page number and an 8-byte
//! digest in a `BTreeMap`, about 13 to 29 bytes a page with the map's nodes:
//! 3.4 to 7.6 MiB for a 1 GiB database of 4 KiB pages (262,144 pages). Entries
//! never exceed the database's page count: every staged step truncates to its
//! commit.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use lsr_ltx::{Header, PageChecksum, PageNo, PageSize};

use crate::fault::SnapshotCause;

/// A database-file page whose bytes are not the ones the table holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// The page.
    pub pgno: PageNo,
    /// The digest the table held.
    pub recorded: PageChecksum,
    /// The digest of the bytes read.
    pub found: PageChecksum,
}

/// Page number to the checksum of the bytes the database file should hold.
///
/// One 8-byte slot per page number, indexed by it, so a database costs 8 bytes a page (32 MB
/// at 16 GiB of 4 KiB pages), where a map of them cost about 20. A checksum always has bit 63
/// set (the LTX flag), so a slot that is zero holds no page. The vector reaches the highest
/// page recorded, which is a page of the database (every caller passes a page at or below the
/// database's size). The slots live in chunks of 4,096, added as pages arrive, so growing the
/// table never copies it (a vector that grew held the old and the new copy at once: 17 bytes a
/// page at the peak, not 8) and the slack is under one chunk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageChecksumTable {
    page_size: Option<PageSize>,
    chunks: Vec<Vec<u64>>,
    held: usize,
    /// One past the highest slot ever filled and not cut: nothing at or above it is held.
    top: usize,
    /// Pages found different from the table, with the digest found: reported,
    /// and accepted as the file's bytes until a frame records the page again.
    mismatched: BTreeMap<PageNo, PageChecksum>,
    /// The table as a level-9 snapshot part-way through the database found it, if one is.
    pin: Option<Pin>,
}

/// What the table held, when a level-9 snapshot began, for the pages the snapshot has not read
/// yet ([`PageChecksumTable::pin`]). The syncs between its slices record pages the database
/// file does not hold yet (no checkpoint runs under the snapshot), so the snapshot checks a
/// page it reads from the file against the table as it was. Only what changed since is kept:
/// one slot a page changed at or past the snapshot's place, and the chunks a shrink cut, which
/// the table held anyway.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Pin {
    /// The next page the snapshot reads; nothing below it is kept.
    next: u32,
    /// The slot of each page at or past `next` that changed since the pin, as it was then.
    was: BTreeMap<u32, u64>,
    /// The chunks a shrink cut since the pin, by index, as they were when first cut.
    cut: BTreeMap<usize, Vec<u64>>,
    /// The pages reported as mismatched when the pin was taken.
    mismatched: BTreeMap<PageNo, PageChecksum>,
}

impl Pin {
    /// The slot `pgno` had at the pin, when it changed since; `None` when it did not.
    fn then(&self, pgno: PageNo) -> Option<u64> {
        let (chunk, place) = slot(pgno);
        self.was
            .get(&pgno.get())
            .or_else(|| self.cut.get(&chunk).and_then(|cut| cut.get(place)))
            .copied()
    }
}

/// Slots in a chunk of the table.
const CHUNK: usize = 4096;

/// The chunk and the place in it of a page's slot.
fn slot(pgno: PageNo) -> (usize, usize) {
    let at = usize::try_from(pgno.get().saturating_sub(1)).unwrap_or(usize::MAX);
    (at / CHUNK, at % CHUNK)
}

impl PageChecksumTable {
    /// An empty table: every page is recorded on its first read.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            page_size: None,
            chunks: Vec::new(),
            held: 0,
            top: 0,
            mismatched: BTreeMap::new(),
            pin: None,
        }
    }

    /// Empties the table when `page_size` is not the size it holds pages of.
    pub fn fit(&mut self, page_size: PageSize) {
        if self.page_size != Some(page_size) {
            self.clear();
            self.page_size = Some(page_size);
        }
    }

    /// Puts `digest` in the slot of `pgno`, making room for it.
    fn put(&mut self, pgno: PageNo, digest: PageChecksum) {
        self.keep(pgno);
        let (chunk, place) = slot(pgno);
        while self.chunks.len() <= chunk {
            self.chunks.push(vec![0; CHUNK]);
        }
        if let Some(held) = self.chunks.get_mut(chunk).and_then(|c| c.get_mut(place)) {
            if *held == 0 {
                self.held = self.held.saturating_add(1);
            }
            *held = digest.get();
            self.top = self.top.max(
                chunk
                    .saturating_mul(CHUNK)
                    .saturating_add(place)
                    .saturating_add(1),
            );
        }
    }

    /// Records a page from a verified WAL frame; a mismatch on it is over.
    pub fn record(&mut self, pgno: PageNo, digest: PageChecksum) {
        self.put(pgno, digest);
        self.mismatched.remove(&pgno);
    }

    /// Checks a page read from the database file, recording it when the table
    /// has none. A page already reported as mismatched passes when it still has
    /// the bytes it was reported with.
    ///
    /// # Errors
    /// [`Mismatch`] when the bytes differ from both.
    pub fn check(&mut self, pgno: PageNo, page: &[u8]) -> Result<(), Mismatch> {
        let found = PageChecksum::of(pgno, page);
        let Some(recorded) = self.get(pgno) else {
            self.put(pgno, found);
            return Ok(());
        };
        if recorded == found || self.mismatched.get(&pgno) == Some(&found) {
            return Ok(());
        }
        self.mismatched.insert(pgno, found);
        Err(Mismatch {
            pgno,
            recorded,
            found,
        })
    }

    /// Forgets every page above `commit`, the database's size in pages.
    pub fn truncate(&mut self, commit: NonZeroU32) {
        let keep = usize::try_from(commit.get()).unwrap_or(usize::MAX);
        // Called after every staged file, usually with nothing above `commit`: no scan then.
        if keep < self.top {
            let (whole, part) = (keep / CHUNK, keep % CHUNK);
            let mut dropped = 0_usize;
            for chunk in self.chunks.iter().skip(whole.saturating_add(1)) {
                dropped = dropped.saturating_add(chunk.iter().filter(|slot| **slot != 0).count());
            }
            let cut = self
                .chunks
                .split_off(whole.saturating_add(1).min(self.chunks.len()));
            if let Some(pin) = self.pin.as_mut() {
                for (at, chunk) in (whole.saturating_add(1)..).zip(cut) {
                    pin.cut.entry(at).or_insert(chunk);
                }
            }
            // The cut chunk's slots above `keep` are zeroed in place: each is kept first.
            let end = self.top.min(whole.saturating_add(1).saturating_mul(CHUNK));
            let size = self.page_size.unwrap_or(PageSize::MIN);
            let tail = (keep.saturating_add(1)..=end).filter_map(|n| u32::try_from(n).ok());
            for pgno in tail.filter_map(|n| PageNo::new(n, size)) {
                self.keep(pgno);
            }
            if let Some(last) = self.chunks.get_mut(whole) {
                for slot in last.iter_mut().skip(part).filter(|slot| **slot != 0) {
                    *slot = 0;
                    dropped = dropped.saturating_add(1);
                }
            }
            self.held = self.held.saturating_sub(dropped);
            self.top = keep;
        }
        self.mismatched.retain(|pgno, _| pgno.get() <= commit.get());
    }

    /// Forgets every page.
    pub fn clear(&mut self) {
        self.pin = None;
        self.chunks = Vec::new();
        self.held = 0;
        self.top = 0;
        self.mismatched.clear();
    }

    /// An operator accepts the database file as it is: every mismatched page's
    /// bytes become the ones the table holds.
    pub fn accept(&mut self) {
        for (pgno, digest) in std::mem::take(&mut self.mismatched) {
            self.put(pgno, digest);
        }
    }

    /// Keeps what the table holds now, for every page a level-9 snapshot has not read yet,
    /// until [`Self::unpin`]; [`Self::clear`] lets it go too.
    pub fn pin(&mut self) {
        self.pin = Some(Pin {
            mismatched: self.mismatched.clone(),
            ..Pin::default()
        });
    }

    /// Lets the pin go: the snapshot ended.
    pub fn unpin(&mut self) {
        self.pin = None;
    }

    /// Whether a pin is held: a [`Self::clear`] since [`Self::pin`] says the table no
    /// longer describes the database the snapshot reads.
    #[must_use]
    pub const fn pinned(&self) -> bool {
        self.pin.is_some()
    }

    /// The pinned snapshot has read every page below `next`: what was kept for them goes.
    pub fn pin_past(&mut self, next: u32) {
        if let Some(pin) = self.pin.as_mut() {
            pin.next = next;
            pin.was = pin.was.split_off(&next);
            let done = usize::try_from(next.saturating_sub(1)).unwrap_or(usize::MAX) / CHUNK;
            pin.cut = pin.cut.split_off(&done);
        }
    }

    /// [`Self::check`] as the table stood at the pin, for a page that changed since: a page it
    /// held none of then passes and is recorded nowhere (the table holds what came since).
    ///
    /// # Errors
    /// [`Mismatch`] when the bytes differ from what the table held then.
    pub fn check_pinned(&mut self, pgno: PageNo, page: &[u8]) -> Result<(), Mismatch> {
        let Some((then, pin)) = self
            .pin
            .as_ref()
            .and_then(|pin| Some((pin.then(pgno)?, pin)))
        else {
            return self.check(pgno, page);
        };
        let found = PageChecksum::of(pgno, page);
        match PageChecksum::from_raw(then) {
            Some(recorded) if recorded != found && pin.mismatched.get(&pgno) != Some(&found) => {
                Err(Mismatch {
                    pgno,
                    recorded,
                    found,
                })
            }
            Some(_) | None => Ok(()),
        }
    }

    /// Keeps the slot of `pgno` as the pin first saw it, before it changes.
    fn keep(&mut self, pgno: PageNo) {
        let now = self.raw(pgno);
        if let Some(pin) = self.pin.as_mut()
            && pgno.get() >= pin.next
            && pin.then(pgno).is_none()
        {
            pin.was.insert(pgno.get(), now);
        }
    }

    /// The raw slot of `pgno`, zero when it holds no page.
    fn raw(&self, pgno: PageNo) -> u64 {
        let (chunk, place) = slot(pgno);
        self.chunks
            .get(chunk)
            .and_then(|chunk| chunk.get(place))
            .copied()
            .unwrap_or(0)
    }

    /// The lowest page still reported as mismatched.
    #[must_use]
    pub fn mismatch(&self) -> Option<PageNo> {
        self.mismatched.keys().next().copied()
    }

    /// The digest the table holds for `pgno`.
    #[must_use]
    pub fn get(&self, pgno: PageNo) -> Option<PageChecksum> {
        PageChecksum::from_raw(self.raw(pgno))
    }

    /// How many pages are recorded.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.held
    }

    /// Whether no page is recorded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.held == 0
    }
}

/// Whether a snapshot for `cause` empties the table first. An operator's
/// request takes a snapshot of a database whose pages the table still
/// describes. Every other cause follows a WAL whose frames the table may hold
/// and the database never got.
#[must_use]
pub(crate) const fn snapshot_clears(cause: &SnapshotCause) -> bool {
    match cause {
        SnapshotCause::OperatorRequested => false,
        SnapshotCause::FirstSync
        | SnapshotCause::BehindRemote { .. }
        | SnapshotCause::NewestStagedFileUnreadable
        | SnapshotCause::WalMissing
        | SnapshotCause::GenerationChanged
        | SnapshotCause::PrevFrameMismatch
        | SnapshotCause::LastPageMismatch
        | SnapshotCause::LocalRewound { .. }
        | SnapshotCause::StagedUnverified { .. }
        | SnapshotCause::AheadOfReplica { .. } => true,
    }
}

/// The table a boot that continues starts from, built as the boot's one pass over the staged
/// files (`crate::witness::scan`) reads them: every page of every staged level-0 file the pass
/// verified, oldest first so the newest wins. The boot truncates it to the newest staged
/// file's size.
#[derive(Debug)]
pub(crate) struct Seeding {
    table: PageChecksumTable,
}

impl Seeding {
    /// Nothing read yet.
    pub(crate) const fn new() -> Self {
        Self {
            table: PageChecksumTable::new(),
        }
    }

    /// Takes in the next staged file, which verified whole on the read that gave its `header`
    /// and `pages`.
    pub(crate) fn add(&mut self, header: &Header, pages: &[(PageNo, PageChecksum)]) {
        self.table.fit(header.page_size());
        for (pgno, digest) in pages {
            self.table.record(*pgno, *digest);
        }
    }

    /// What the files taken in so far give.
    pub(crate) fn finish(self) -> PageChecksumTable {
        self.table
    }
}

#[cfg(test)]
mod tests;
