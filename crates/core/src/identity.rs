//! Whether a new working folder over a replica holds the replica's database: the one fact a
//! boot checks before it builds on replica files nothing else vouches for
//! (`docs/decisions/D609.md`).
//!
//! A deployment that does not keep the working folder boots with no staged file and no
//! takeover record. Once the WAL has restarted it cannot vouch for the replica's newest
//! transaction, and the boot gate (`crate::takeover`) would stop for another writer on every
//! redeploy. What settles it is the replicator's own counter, `_litestream_seq` (the [`counter`]
//! module), which each checkpoint of Go's replicator and of ours raises and nothing lowers: a
//! counter at or above the replica's is this database or one derived from it, and the boot
//! snapshots above the replica's newest transaction with a warning; below it, or no counter
//! at all, is an older copy or another database, and the boot stops (`docs/decisions/D214.md`).
//! A counter the replica's files do not show, or one that cannot be understood, is no evidence
//! and the boot carries on as Go does. A local read that fails is a fault the boot runs again
//! for, never no evidence (`docs/decisions/D686.md`).
//!
//! The replica's counter is the first copy of the counter page found walking back from the
//! replica's newest transaction ([`older_by_counter`]), through the staged files first (local
//! reads, no request), then through at most [`COUNTER_FILES`] files of the replica's restore
//! chain, each at most [`COUNTER_FILE_BYTES`] long and read whole and verified before its page
//! is used. A file too long, a file that does not verify, or a walk that ends without the page is
//! no evidence. The replica's newest file at level 0, or its first snapshot when that is the
//! newest, is the exception: this can be the boot's first whole read of it, so one that does not
//! verify fails the boot, as it does when recovery reads it (`docs/decisions/D766.md`).

pub(crate) mod counter;
#[cfg(test)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "a model of a replica's files over small bounded seconds and transaction numbers"
)]
#[path = "identity/tests/coverage.rs"]
mod coverage;
#[cfg(test)]
#[path = "identity/tests/walk.rs"]
mod walk;

use std::collections::VecDeque;
use std::convert::Infallible;
use std::io::{self, Read, Seek};

use lsr_ltx::{Event, PageNo, PageSize, Txid};
use lsr_wal::WalReader;

use crate::fault::Fault;
use crate::fault::role::Role;
use crate::inventory::Inventory;
use crate::layout::{FileKey, Level};
use crate::ltx_read::{LtxRead, ReadFault};
use crate::plan::{KeyTarget, plan};
use crate::source::{CommittedRead, PageSource, SourceError, WalSource};
use crate::store::{ObjectStore, PageLimit, ReadLen};
use crate::sync::scan_whole;

/// The most replica files the counter walk reads after the staged files: each is one request
/// Go does not make (`docs/decisions/D397.md`).
pub(crate) const COUNTER_FILES: usize = 4;

/// The largest listed size of a replica file the counter walk reads; a longer one ends the walk
/// with no evidence, so the walk reads at most 16 MiB (`docs/decisions/D397.md`).
pub(crate) const COUNTER_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// The most staged files the counter walk reads: local reads, but bounded all the same.
const COUNTER_STAGED_FILES: usize = 64;

/// What the replicator's counter says about the local database against the replica's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ByCounter {
    /// The local counter is below the replica's: an older copy.
    Older,
    /// The local database holds no counter table, or none the replicator ever raised: another
    /// database, or an empty one.
    Missing,
    /// The local counter is the replica's or above it.
    NotOlder,
    /// A counter could not be read on one side: no evidence.
    Unknown,
}

/// The local counter, read under `committed` with `reader` on the live WAL, against the
/// counter in the replica's state at `tip`, found by the walk the module doc describes over
/// `staging` and the replica files `inventory` lists. The boot's own listing is the inventory,
/// so the walk lists nothing, and `held` is the file its recovery read whole.
///
/// # Errors
/// The [`Fault`] a read met, or the WAL moving under the local reads.
pub(crate) async fn older_by_counter<W: WalSource, P: PageSource, L: Role, R: Role>(
    wal: &mut W,
    reader: Option<&mut WalReader<W::Wal>>,
    (committed, page_size): (CommittedRead, PageSize),
    db: &mut P,
    (staging, remote, inventory): (&L, &R, &Inventory),
    tip: Txid,
    held: Option<(FileKey, Vec<u8>)>,
) -> Result<ByCounter, Fault> {
    // With no WAL, nothing names the database's page size before page 1 is read, and a file at
    // another size than the replica's refuses a read at that size: no evidence, as an unreadable
    // counter is (the snapshot then stops for the new size). Any other failed read is a fault
    // the boot runs again for: taken as no evidence, it would carry an older copy, or another
    // database, on above the replica.
    let mine = match reader {
        Some(reader) if reader.header().page_size() != page_size => Mine::Unread,
        reader => match Local::open(reader, committed, db)?.counter(page_size) {
            Ok(mine) => mine,
            Err(Unreadable::OtherSize) => Mine::Unread,
            Err(Unreadable::Fault(fault)) => return Err(fault),
        },
    };
    // The replica's counter is read only when the local one was; either way the wal-index is read
    // again after every read, so a WAL that moved under them is `WalMoved` and the boot runs again.
    let theirs = match mine {
        Mine::Found(root, _) => newest_page((staging, remote, inventory), tip, held, root).await?,
        Mine::NoTable | Mine::Unread => None,
    };
    let after = wal.committed().map_err(Fault::from_source)?;
    if after.epoch() != committed.epoch() || after.end() != committed.end() {
        return Err(Fault::WalMoved);
    }
    Ok(match (mine, theirs.as_deref().and_then(counter::value)) {
        (Mine::NoTable, _) => ByCounter::Missing,
        (Mine::Unread, _) | (Mine::Found(..), None) => ByCounter::Unknown,
        (Mine::Found(_, mine), Some(theirs)) if mine < theirs => ByCounter::Older,
        (Mine::Found(..), Some(_)) => ByCounter::NotOlder,
    })
}

/// What the local database's counter read as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mine {
    /// The counter table's root page and its value: 0 for a table with no row.
    Found(PageNo, u64),
    /// The schema was read to its end and holds no counter table, or the file holds no pages.
    NoTable,
    /// A page was not understood, or is another size's: no evidence.
    Unread,
}

/// Why a local page read gave no page.
enum Unreadable {
    /// The file is not at the page size asked: the source refused a buffer of that size
    /// (lsr-sqlite's `InvalidInput`), or the file ends inside the page.
    OtherSize,
    /// The read failed.
    Fault(Fault),
}

/// What one whole read of a file found of one page.
enum Holds {
    /// The file verified and holds the page: its bytes.
    Page(Vec<u8>),
    /// The file verified and does not hold it.
    Absent,
    /// The file does not verify, or names another range than its key.
    Bad,
}

/// The bytes of page `root` in the replica's state at `tip`, from the newest file that holds
/// it: staged files from `tip` down while they follow each other, then the replica's restore
/// chain to `tip` below what they covered, at most [`COUNTER_FILES`] of its files. `held` is a
/// file the boot already read whole, which is not asked for again. `None`
/// when none read holds it, or the walk meets a file that does not verify or is longer than
/// [`COUNTER_FILE_BYTES`].
///
/// # Errors
/// A store's fault, or [`Fault::RemoteCorrupt`] when the replica's newest file at level 0 (or its
/// first snapshot, when that is the newest) does not verify.
async fn newest_page<L: Role, R: Role>(
    (staging, remote, inventory): (&L, &R, &Inventory),
    tip: Txid,
    mut held: Option<(FileKey, Vec<u8>)>,
    root: PageNo,
) -> Result<Option<Vec<u8>>, Fault> {
    // The lowest transaction the staged files read covered, all of them from `tip` down.
    let mut low = None;
    let mut want = Some(tip);
    for key in staged_through(staging, tip).await? {
        if want != Some(key.range().max()) {
            break;
        }
        let read = LtxRead::new(key, ReadLen::CHUNK);
        match holds(staging, read, root, L::fault).await? {
            Holds::Page(page) => return Ok(Some(page)),
            Holds::Absent => {}
            Holds::Bad => return Ok(None),
        }
        low = Some(key.range().min());
        want = key.range().min().prev();
    }
    let Ok(chain) = plan(inventory, KeyTarget::Txid(tip)).into_chain() else {
        return Ok(None);
    };
    let newest = crate::upload::listed_tail(inventory, tip).map(|info| info.key);
    let unread = chain
        .files()
        .iter()
        .rev()
        .filter(|file| low.is_none_or(|low| file.key.range().min() < low));
    for file in unread.take(COUNTER_FILES) {
        if file.size > COUNTER_FILE_BYTES {
            return Ok(None);
        }
        // One byte past the listed size, so the one read comes back short and ends the file.
        let len = u32::try_from(file.size.saturating_add(1))
            .ok()
            .and_then(ReadLen::new)
            .unwrap_or(ReadLen::CHUNK);
        let read = match held.take_if(|(key, _)| *key == file.key) {
            Some((key, bytes)) => LtxRead::with_first(key, ReadLen::CHUNK, bytes),
            None => LtxRead::new(file.key, len),
        };
        match holds(remote, read, root, R::fault).await? {
            Holds::Page(page) => return Ok(Some(page)),
            Holds::Absent => {}
            Holds::Bad if newest == Some(file.key) => return Err(Fault::RemoteCorrupt),
            Holds::Bad => return Ok(None),
        }
    }
    Ok(None)
}

/// The staged level-0 files that end at or below `tip`, newest first, at most
/// [`COUNTER_STAGED_FILES`] of them.
async fn staged_through<L: Role>(staging: &L, tip: Txid) -> Result<Vec<FileKey>, Fault> {
    let mut keys = VecDeque::with_capacity(COUNTER_STAGED_FILES);
    let mut after = None;
    loop {
        let listing = staging
            .list(Level::ZERO, after, PageLimit::MAX)
            .await
            .map_err(|err| L::fault(&err))?;
        for info in &listing.files {
            if info.key.range().max() > tip {
                return Ok(keys.into_iter().rev().collect());
            }
            if keys.len() == COUNTER_STAGED_FILES {
                keys.pop_front();
            }
            keys.push_back(info.key);
        }
        match listing.next {
            Some(next) => after = Some(next),
            None => return Ok(keys.into_iter().rev().collect()),
        }
    }
}

/// Takes `read` to its file's end and keeps page `root`'s bytes
/// for use only once the whole file verified.
async fn holds<S: ObjectStore>(
    store: &S,
    mut read: LtxRead,
    root: PageNo,
    store_fault: fn(&crate::store::StoreError) -> Fault,
) -> Result<Holds, Fault> {
    let mut page = None;
    let key = read.key();
    let verified = read
        .read_verified(store, |event| {
            if let Event::Page(found) = event
                && found.pgno() == root
            {
                page = Some(found.data().to_vec());
            }
            Ok::<(), Infallible>(())
        })
        .await;
    match verified {
        Ok(summary) if summary.header().txids() == key.range() => {
            Ok(page.map_or(Holds::Absent, Holds::Page))
        }
        Ok(_) | Err(ReadFault::Decode(_)) => Ok(Holds::Bad),
        Err(ReadFault::Store(err)) => Err(store_fault(&err)),
        Err(ReadFault::Rejected(never)) => match never {},
    }
}

/// The local committed state's pages: a WAL frame up to the committed end where one holds the
/// page, the database file otherwise.
struct Local<'a, F, P> {
    reader: Option<(&'a mut WalReader<F>, lsr_wal::PageMap)>,
    db: &'a mut P,
    /// The committed page count: the last commit's, or the file's length with no frame.
    size: u32,
}

impl<'a, F: Read + Seek, P: PageSource> Local<'a, F, P> {
    fn open(
        reader: Option<&'a mut WalReader<F>>,
        committed: CommittedRead,
        db: &'a mut P,
    ) -> Result<Self, Fault> {
        match reader {
            Some(reader) if committed.end().offset().frame_index() > 0 => {
                let covered = scan_whole(reader, committed)?;
                let size = match covered.commit() {
                    Some(size) => size.get(),
                    None => db.page_count().map_err(Fault::from_source)?.get(),
                };
                Ok(Self {
                    reader: Some((reader, covered)),
                    db,
                    size,
                })
            }
            Some(_) | None => {
                let size = db.page_count().map_err(Fault::from_source)?.get();
                Ok(Self {
                    reader: None,
                    db,
                    size,
                })
            }
        }
    }

    /// The replicator's counter table in the local database: its root page and the value
    /// there, as [`Mine`] says.
    fn counter(&mut self, page_size: PageSize) -> Result<Mine, Unreadable> {
        let pages = self.size;
        if pages == 0 {
            return Ok(Mine::NoTable);
        }
        // A database file at another page size than the one asked (a VACUUM to a new size with
        // no WAL to show it) reads as nonsense at this one: no evidence.
        let mut first = vec![0_u8; page_size.bytes()];
        let Some(one) = PageNo::new(1, page_size) else {
            return Ok(Mine::Unread);
        };
        self.read(one, &mut first)?;
        if !counter::page_size_is(&first, page_size) {
            return Ok(Mine::Unread);
        }
        let root = match counter::locate(page_size, pages, &mut |pgno, buf| self.read(pgno, buf))? {
            counter::Located::Root(root) => root,
            counter::Located::Missing => return Ok(Mine::NoTable),
            counter::Located::Unread => return Ok(Mine::Unread),
        };
        let mut buf = vec![0_u8; page_size.bytes()];
        self.read(root, &mut buf)?;
        Ok(counter::value(&buf).map_or(Mine::Unread, |value| Mine::Found(root, value)))
    }

    fn read(&mut self, pgno: PageNo, buf: &mut [u8]) -> Result<(), Unreadable> {
        if let Some((reader, covered)) = self.reader.as_mut()
            && let Some(frame) = covered.get(pgno)
        {
            return reader
                .read_page(frame, buf)
                .map_err(|_err| Unreadable::Fault(Fault::WalMoved));
        }
        self.db.read_page(pgno, buf).map_err(|err| match err {
            SourceError::Short { .. } | SourceError::Io(io::ErrorKind::InvalidInput) => {
                Unreadable::OtherSize
            }
            err @ (SourceError::Io(_)
            | SourceError::DiskFull
            | SourceError::FsyncFailed
            | SourceError::Busy
            | SourceError::ReadersHeld
            | SourceError::WritesHeld
            | SourceError::Unlinked
            | SourceError::ReadTxLost) => Unreadable::Fault(Fault::from_source(err)),
        })
    }
}
