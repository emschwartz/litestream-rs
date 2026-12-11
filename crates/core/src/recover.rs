//! Deciding where to resume: the pure half of a sync step.
//!
//! [`recover`] looks at the newest staged file, at the WAL as one read
//! of the wal-index and the WAL header saw it, and at the replica's newest
//! transaction, and says whether to continue where the newest staged file ended, continue in a
//! restarted WAL, snapshot, or stop. It reads nothing: the reads are done by
//! [`NewestStagedFile::load`] (or, with nothing staged, [`NewestStagedFile::load_remote`], which
//! reads the same newest staged file back from the replica) and [`Probes::read`], so every rule
//! below can be driven from a table of inputs. Go answers the same question in
//! `verifyWithExecutor` (`db.go:1782-1925`) with a heuristic per branch; the rules here replace two
//! of those heuristics with the read-transaction proof of [`Continuity`].
//!
//! Rules, first match wins: 1 no newest staged file, 2 replica ahead, 3 newest staged file unreadable,
//! 4 no WAL header, 5 page size changed, 6 salts changed, 7 same salts but the
//! WAL is shorter than the newest staged file's end, 8 the frame before the end is not a
//! commit frame, 9 the last page differs, 9a the wal-index was reset ahead of
//! the header past a commit the position never covered, 10 continue.
//!
//! Rule 9a is a running position's. SQLite can reset the wal-index to a
//! generation with no frame while the WAL file keeps the old header (see
//! [`CommittedRead::reset_ahead_of`]). The reset needed every frame backfilled,
//! so a commit that chains on from the position is in the database file and in
//! no file this engine staged, and no WAL read will show it again: a snapshot.
//! When none follows, nothing is lost and the position continues; the sync step
//! then has nothing to stage and no proof to give.
//!
//! Rule 6 proves one restart with the read lock and `salt1 + 1`; it
//! does not check `checkpoint_seq`, which real SQLite takes from the restarting
//! connection's own count. At boot, rule 9 compares the whole newest staged file with
//! the WAL range it covers (page bytes and commit size), not only the last page,
//! so a tail dropped by power loss and regrown differently is a rewind.
//!
//! Rule 5 is a stop, not a snapshot: a replica prefix holds one page size. At
//! boot the actor also stops when the newest staged file is not readable but the replica's
//! newest file names another size than the WAL, before `recover` runs.

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Seek};
use std::num::NonZeroU32;

use lsr_ltx::{
    Event, HEADER_LEN, Header, PageChecksum, PageNo, PageSize, Timestamp, Txid, WalOrigin,
};
use lsr_wal::{
    CommittedEnd, FrameCursor, FrameRef, PageMap, ResumeError, Salts, ScanLimit, TxOutcome,
    WalError, WalHeader, WalOffset, WalReader,
};

use crate::fault::role::{Local, Remote, Staging};
use crate::fault::{Fault, SnapshotCause, StopCause};
use crate::layout::{FileInfo, FileKey, Level};
use crate::ltx_read::{LtxRead, ReadFault};
use crate::position::{Continuity, LastPage, Position, ReadLockHold, WalFileLen};
use crate::source::CommittedRead;
use crate::store::{ListAt, ObjectStore, PageLimit, ReadLen, StoreError};
use crate::witness::MAX_WITNESSED;
use crate::witness::read_judged;

/// How much of the newest staged file one store read asks for while it is verified.
const NEWEST_STAGED_READ: ReadLen = ReadLen::CHUNK;

/// A read of exactly one LTX header ([`HEADER_LEN`], pinned by a test).
pub(crate) const HEADER_READ: ReadLen = ReadLen::or_chunk(100);

/// Why a frame could not be had at a resume point.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Miss {
    /// The WAL ends before the frame.
    Truncated,
    /// The frame does not verify, or is not a commit frame.
    NotACommit,
    /// The WAL is not the generation or page size asked for.
    Moved,
}

/// The commit frame before a resume point, or why there is none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameCheck {
    /// The frame, verified.
    Frame(FrameRef),
    /// There is none.
    Miss(Miss),
}

impl FrameCheck {
    /// Sorts a [`WalReader::frame_before`] answer.
    ///
    /// # Errors
    /// [`Fault::LocalIo`] when the read itself failed, which says nothing about the WAL.
    pub fn of(answer: Result<FrameRef, ResumeError>) -> Result<Self, Fault> {
        match answer {
            Ok(frame) => Ok(Self::Frame(frame)),
            Err(ResumeError::Truncated { .. }) => Ok(Self::Miss(Miss::Truncated)),
            Err(ResumeError::PrevFrame { .. } | ResumeError::NotAtCommit { .. }) => {
                Ok(Self::Miss(Miss::NotACommit))
            }
            Err(ResumeError::Restarted { .. } | ResumeError::PageSizeMismatch { .. }) => {
                Ok(Self::Miss(Miss::Moved))
            }
            Err(ResumeError::Io(_)) => Err(Fault::LocalIo),
        }
    }
}

/// Go's `lastPageMatch` for the newest staged file read at boot (`db.go:1963-2007`).
///
/// It runs once per boot, at the cost of one read of that file. Go runs it on every sync, so
/// after a snapshot the size of the database each sync decodes the snapshot again
/// (benbjohnson/litestream#1508); here each sync after the boot resumes from the
/// [`FrameCursor`] the match yields and reads no staged file (pinned by the actor test
/// `a_boot_reads_the_newest_staged_file_once_and_syncs_after_it_read_none_of_it`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LastPageCheck {
    /// The WAL's frame before the end has the page and bytes the newest staged file holds.
    Match {
        /// That page.
        last_page: LastPage,
        /// The cursor the next scan continues from.
        cursor: FrameCursor,
    },
    /// The newest staged file's copy of that page has other bytes.
    Mismatch,
    /// The newest staged file does not hold that page at all.
    NotInNewestStagedFile,
    /// There is no such frame.
    NoFrame(Miss),
    /// The WAL holds a last page like the file's, but what it holds in the file's range is not
    /// what the file staged: another page set, other bytes or another commit size (a rewound
    /// tail regrown with a different transaction).
    Rewritten,
}

/// The newest staged file, as a boot reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewestStagedFile {
    /// A file that decodes and says where in the WAL it came from.
    Readable {
        /// Its transaction id.
        txid: Txid,
        /// The WAL bytes it covers.
        origin: WalOrigin,
        /// The database size in pages after it.
        commit: NonZeroU32,
        /// The database page size.
        page_size: PageSize,
        /// When it was written.
        timestamp: Timestamp,
        /// Whether the WAL still holds the page it ended on.
        last_page: LastPageCheck,
    },
    /// A file that is not usable as a position: it fails verification, has no
    /// WAL origin, or ends off a frame boundary.
    Unreadable {
        /// Its transaction id.
        txid: Txid,
    },
}

impl NewestStagedFile {
    /// The newest staged file's transaction id.
    #[must_use]
    pub const fn txid(&self) -> Txid {
        match self {
            Self::Readable { txid, .. } | Self::Unreadable { txid, .. } => *txid,
        }
    }

    /// Reads the newest level-0 file in `staging` and checks it against `wal`, read no
    /// further than its committed end (the wal-index read the boot took with it).
    ///
    /// The whole file is decoded and verified, as Go's `Decoder.Verify` does
    /// (`db.go:715`), in bounded reads. `None` when the directory holds no file.
    ///
    /// # Errors
    /// A [`Fault`] for a staging store error (`Fault::from_staging`) or a failed WAL read.
    pub async fn load<L: ObjectStore, R: Read + Seek>(
        staging: &L,
        wal: Option<BootWal<'_, R>>,
    ) -> Result<Option<Self>, Fault> {
        Self::load_in(&Staging(staging), wal, &Scanned::new()).await
    }

    /// [`Self::load`] with each store as its role. A file the boot's pass already read
    /// (`scanned`, `crate::witness::scan`) is judged from that read and not read again.
    pub(crate) async fn load_in<L: Local, R: Read + Seek>(
        staging: &L,
        wal: Option<BootWal<'_, R>>,
        scanned: &Scanned,
    ) -> Result<Option<Self>, Fault> {
        let Some(newest) = newest_level_zero(staging).await? else {
            return Ok(None);
        };
        let txid = newest.key.range().max();
        let unreadable = Self::Unreadable { txid };
        // One id, or two for a bridge (`crate::sync::Step::Snapshot`, `crate::sync::Step::Bridge`).
        let span =
            newest.key.range().min() == txid || newest.key.range().min().next() == Some(txid);
        if !span {
            return Ok(Some(unreadable));
        }
        let mut wal = wal;
        // The header and the view come from one read that verified the file whole: a header
        // read on its own is covered by no checksum and decides nothing.
        let (header, view) = match scanned.get(&txid) {
            Some((header, view)) => (*header, Some(*view)),
            None => {
                let older = wal.as_mut().map(BootWal::reborrow);
                match read_judged(staging, newest.key, older, |_| true).await? {
                    Some(read) => read,
                    None => return Ok(Some(unreadable)),
                }
            }
        };
        let Some(origin) = Origin::of(&header) else {
            return Ok(Some(unreadable));
        };
        let Some(Self::Readable {
            last_page: LastPageCheck::Match { .. },
            ..
        }) = view
        else {
            return Ok(Some(view.unwrap_or(unreadable)));
        };
        // The newest file matches, but a power loss can have dropped an earlier file's frames and
        // the application written other pages into them: the same comparison runs over the
        // staged files below it that are still in staging and in the live WAL.
        let below = match wal {
            Some(mut wal) => {
                rewritten_below(
                    staging,
                    &mut wal,
                    newest.key.range().max(),
                    origin.origin.offset(),
                    scanned,
                )
                .await?
            }
            None => Below::Same,
        };
        let rewritten = match below {
            Below::Same => false,
            Below::Rewritten => true,
            // History the comparison could not read proves nothing either way: the newest file
            // is no position until a read verifies it, as when the newest file itself does not
            // read (the boot doubts that once and reads again, then snapshots).
            Below::Unverified => return Ok(Some(unreadable)),
        };
        Ok(Some(match view {
            Some(Self::Readable {
                txid,
                origin,
                commit,
                page_size,
                timestamp,
                ..
            }) if rewritten => Self::Readable {
                txid,
                origin,
                commit,
                page_size,
                timestamp,
                last_page: LastPageCheck::Rewritten,
            },
            other => other.unwrap_or(unreadable),
        }))
    }

    /// Checks the newest staged file whose header names a WAL origin against `wal`: the frame
    /// before its end and the whole range it covers ([`Compare`]). `first`, when
    /// given, is the file's first [`NEWEST_STAGED_READ`] bytes, already read. `None` when
    /// the file does not decode and verify whole.
    ///
    /// `header` (and `at`, taken from it) may come from a read of its own that no checksum
    /// covered. The verdict rests on it, so it must be the header this read verified: one
    /// that differs means one of the two reads returned other bytes than the file holds, and
    /// the step fails as a local read fault and is tried again, never judged.
    async fn checked<S: ObjectStore, R: Read + Seek>(
        store: &S,
        key: FileKey,
        fault: fn(&StoreError) -> Fault,
        first: Option<Vec<u8>>,
        header: &Header,
        at: Origin,
        wal: Option<BootWal<'_, R>>,
    ) -> Result<Option<Self>, Fault> {
        let mut compare = Compare::begin(at, wal)?;
        let mut read = match first {
            Some(bytes) => LtxRead::with_first(key, NEWEST_STAGED_READ, bytes),
            None => LtxRead::new(key, NEWEST_STAGED_READ),
        };
        let verified: Result<_, ReadFault> = read
            .read_verified(store, |event| {
                if let Event::Page(page) = event {
                    compare.page(page.pgno(), page.checksum());
                }
                Ok(())
            })
            .await;
        match verified {
            Ok(_) if read.header() != Some(header) => Err(Fault::LocalIo),
            Ok(_) => compare.end(header).map(Some),
            Err(ReadFault::Store(err)) => Err(fault(&err)),
            Err(ReadFault::Decode(_)) => Ok(None),
            Err(ReadFault::Rejected(never)) => match never {},
        }
    }
}

/// One staged file being compared with the WAL on the read that verifies it: begun once its
/// header is known, fed every page as the decoder yields it, and ended once the file verified
/// whole. The WAL is read before the pages (the frame before the file's end and the range it
/// covers) and once after them (the resume point), so the file itself is read once.
pub(crate) struct Compare<'w, R> {
    at: Origin,
    frame: Option<(BootWal<'w, R>, FrameCheck, Range)>,
    /// The page of the frame before the file's end.
    wanted: Option<PageNo>,
    seen: NewestStagedPages,
    /// Pages of the WAL's range the file holds with the same bytes.
    matching: usize,
    /// The file holds a page of the WAL's range with other bytes.
    differing: bool,
}

impl<'w, R: Read + Seek> Compare<'w, R> {
    /// Reads what the WAL holds where the file's header says it came from.
    ///
    /// # Errors
    /// A failed WAL read, or a WAL that moved under it.
    pub(crate) fn begin(at: Origin, wal: Option<BootWal<'w, R>>) -> Result<Self, Fault> {
        let (salt1, salt2) = at.origin.salts();
        let salts = Salts { salt1, salt2 };
        let frame = match wal {
            Some(mut wal) => {
                // At the WAL's start there is no frame before: `frame_before` answers a miss
                // without reading, and `frame_state` takes any miss there as fresh.
                let check = FrameCheck::of(wal.reader.frame_before(at.end, salts, wal.committed))?;
                let range = wal_range(&mut wal, at.origin.offset(), at.end, salts)?;
                Some((wal, check, range))
            }
            None => None,
        };
        let wanted = match frame {
            Some((_, FrameCheck::Frame(frame), _)) => Some(frame.pgno()),
            Some((_, FrameCheck::Miss(_), _)) | None => None,
        };
        Ok(Self {
            at,
            frame,
            wanted,
            seen: NewestStagedPages {
                wanted: None,
                last: None,
                holds_wal_pages: false,
            },
            matching: 0,
            differing: false,
        })
    }

    /// Takes in the file's next page.
    pub(crate) fn page(&mut self, pgno: PageNo, digest: PageChecksum) {
        self.seen.last = Some(LastPage::new(pgno, digest));
        if self.wanted == Some(pgno) {
            self.seen.wanted = Some(digest);
        }
        let Some((_, _, Range::Pages { pages, .. })) = &self.frame else {
            return;
        };
        match pages.get(&pgno) {
            Some(held) if *held == digest => self.matching = self.matching.saturating_add(1),
            Some(_) => self.differing = true,
            None => {}
        }
    }

    /// The file verified whole: what it is as a position, `header` being its header.
    ///
    /// # Errors
    /// A failed WAL read.
    pub(crate) fn end(mut self, header: &Header) -> Result<NewestStagedFile, Fault> {
        let Origin {
            origin,
            end,
            commit,
        } = self.at;
        let (salt1, salt2) = origin.salts();
        let salts = Salts { salt1, salt2 };
        let last_page = match self.frame {
            None => LastPageCheck::NoFrame(Miss::Truncated),
            Some((mut wal, check, range)) => {
                let expected = match &range {
                    Range::Pages { pages, .. } => pages.len(),
                    Range::Rewritten | Range::NotInThisWal => 0,
                };
                self.seen.holds_wal_pages = !self.differing && self.matching == expected;
                let checked = match_last_page(&mut wal, check, end, salts, &self.seen)?;
                let matched = match checked {
                    LastPageCheck::Match { .. } => true,
                    LastPageCheck::Mismatch
                    | LastPageCheck::NotInNewestStagedFile
                    | LastPageCheck::NoFrame(_)
                    | LastPageCheck::Rewritten => false,
                };
                if (matched && !range.agrees(&self.seen, commit)) || chain_moved(&checked, header) {
                    LastPageCheck::Rewritten
                } else {
                    checked
                }
            }
        };
        let fields = header.fields();
        Ok(NewestStagedFile::Readable {
            txid: header.txids().max(),
            origin,
            commit,
            page_size: fields.page_size,
            timestamp: fields.timestamp,
            last_page,
        })
    }
}

/// The staged files a boot's pass read (`crate::witness::scan`), by transaction: each one's
/// header and what it is as a position. A file that names no usable WAL origin is held as
/// [`NewestStagedFile::Unreadable`].
pub(crate) type Scanned = BTreeMap<Txid, (Header, NewestStagedFile)>;

/// Adds `key` (keys arrive oldest first) and drops the oldest when more than `cap` are held.
fn keep_newest(keys: &mut VecDeque<FileKey>, key: FileKey, cap: usize) {
    keys.push_back(key);
    if keys.len() > cap {
        keys.pop_front();
    }
}

/// What the staged files below the newest one say of the WAL under them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Below {
    /// Every file the chain reaches holds what the WAL holds in its range.
    Same,
    /// One holds other pages than the WAL: an earlier transaction was rewritten.
    Rewritten,
    /// One did not read whole and verified, so nothing is known of its range.
    Unverified,
}

/// Whether a staged file other than `newest`, made in the generation the live WAL holds, differs from
/// what the WAL holds in its range (the newest file's comparison, [`Compare`]).
/// The newest [`MAX_WITNESSED`] files below it are judged: one the boot's pass read (`scanned`) from
/// that read, any other (below the replica's newest transaction) read whole here, one at a time,
/// with its header taken from the same verified read. A file that does not read whole and
/// verified is [`Below::Unverified`], never skipped: one bad read must not pass for a range that
/// matches.
async fn rewritten_below<L: Local, R: Read + Seek>(
    staging: &L,
    wal: &mut BootWal<'_, R>,
    newest: Txid,
    mut starts: u64,
    scanned: &Scanned,
) -> Result<Below, Fault> {
    let live = wal.reader.header().salts();
    let (mut at, mut keys) = (ListAt::first(Level::ZERO), VecDeque::new());
    loop {
        let page = staging
            .list(at.level, at.after, PageLimit::MAX)
            .await
            .map_err(|err| L::fault(&err))?;
        for info in page
            .files
            .iter()
            .filter(|info| info.key.range().max() != newest)
        {
            keep_newest(&mut keys, info.key, MAX_WITNESSED);
        }
        match at
            .following(page.next)
            .map_err(Fault::from_staging_listing)?
        {
            Some(next) => at = next,
            None => break,
        }
    }
    // Newest first, while each file ends where the one above it starts in the live generation: a
    // file the chain does not reach (a snapshot was taken above it) is history the snapshot
    // already answered, and comparing it would raise the same alarm at every boot.
    for key in keys.into_iter().rev() {
        let ends = starts;
        let follows = |at: &Origin| {
            let (salt1, salt2) = at.origin.salts();
            Salts { salt1, salt2 } == live && at.end.get() == ends
        };
        let (header, view) = match scanned.get(&key.range().max()) {
            Some((header, view)) => (*header, Some(*view)),
            None => match read_judged(staging, key, Some(wal.reborrow()), follows).await? {
                Some(read) => read,
                None => return Ok(Below::Unverified),
            },
        };
        let Some(at) = Origin::of(&header).filter(follows) else {
            break;
        };
        starts = at.origin.offset();
        if let Some(NewestStagedFile::Readable { last_page, .. }) = view
            && matches!(
                last_page,
                LastPageCheck::Rewritten | LastPageCheck::Mismatch
            )
        {
            return Ok(Below::Rewritten);
        }
    }
    Ok(Below::Same)
}

/// The WAL a boot reads and the committed end its one wal-index read gave: every range a
/// boot proves ends at or before it. Frames past the committed end may still verify (residue
/// of a history a power loss dropped, the WAL regrown over a prefix of it under the same
/// salts) and prove nothing.
#[derive(Debug)]
pub struct BootWal<'a, R> {
    /// The WAL, opened once for the whole boot.
    pub reader: &'a mut WalReader<R>,
    /// The wal-index's committed end, read with it.
    pub committed: CommittedEnd,
}

impl<R> BootWal<'_, R> {
    /// This WAL lent once more, for another read under the same committed end.
    pub(crate) fn reborrow(&mut self) -> BootWal<'_, R> {
        BootWal {
            reader: &mut *self.reader,
            committed: self.committed,
        }
    }
}

#[cfg(any(test, feature = "testing"))]
impl<'a, R: Read + Seek> BootWal<'a, R> {
    /// `reader` with the committed end SQLite's recovery rebuilds when it opens the
    /// database: the last commit of the chain rooted at the WAL header. Tests only, for a
    /// WAL with no wal-index beside it.
    pub fn recovered(reader: &'a mut WalReader<R>) -> Self {
        let mut cursor = reader.cursor_at_start();
        while let Ok(TxOutcome::Tx(tx)) = reader.next_tx(&cursor, ScanLimit::FirstInvalidFrame) {
            cursor = *tx.end();
        }
        let next = cursor.next();
        let committed = CommittedEnd::new(next.frame_index(), cursor.salts(), next.page_size());
        Self { reader, committed }
    }
}

/// Where in the WAL the newest staged file's header says it came from, when it says so usably.
#[derive(Clone, Copy)]
pub(crate) struct Origin {
    origin: WalOrigin,
    end: WalOffset,
    commit: NonZeroU32,
}

impl Origin {
    /// `None` with no WAL origin, an end off a frame boundary, or a commit of 0.
    pub(crate) fn of(header: &Header) -> Option<Self> {
        let fields = header.fields();
        let origin = fields.wal?;
        let end = WalOffset::new(
            origin.offset().saturating_add(origin.size()),
            fields.page_size,
        )?;
        let commit = NonZeroU32::new(fields.commit)?;
        Some(Self {
            origin,
            end,
            commit,
        })
    }
}

/// What a decode of the newest staged file saw of the pages it was asked about.
struct NewestStagedPages {
    wanted: Option<PageChecksum>,
    last: Option<LastPage>,
    /// Every page the WAL holds in the file's range is in the file with the same bytes. The
    /// file may hold more: pages the database file supplied (grown pages, a snapshot's).
    holds_wal_pages: bool,
}

/// What the WAL holds in a staged file's range of frames.
pub(crate) enum Range {
    /// The newest version of each page, and the commit size of the range's last
    /// transaction (`None` for an empty range).
    Pages {
        pages: BTreeMap<PageNo, PageChecksum>,
        commit: Option<NonZeroU32>,
    },
    /// The range does not start or end on a transaction boundary of this WAL.
    Rewritten,
    /// The range is not in this WAL (the newest staged file from an earlier generation): nothing to
    /// compare, so nothing to veto.
    NotInThisWal,
}

impl Range {
    fn agrees(
        &self,
        newest_staged: &NewestStagedPages,
        newest_staged_file_commit: NonZeroU32,
    ) -> bool {
        match self {
            Self::Pages { commit, .. } => {
                newest_staged.holds_wal_pages
                    && commit.is_none_or(|commit| commit == newest_staged_file_commit)
            }
            Self::Rewritten => false,
            Self::NotInThisWal => true,
        }
    }
}

/// Re-derives a staged file from the WAL frames in `[start, end)`.
///
/// Rule 9's last-page match cannot see an earlier page of the newest staged file that differs: a
/// power loss with `synchronous=NORMAL` drops the tail, and the application commits
/// another transaction over the same frames. Comparing the newest version of every
/// page the range holds, and the commit size, closes that. It reads the range once,
/// at boot, in the bounded memory of one file's page map. The boot witness
/// (`crate::witness`) runs the same compare over every pending file.
pub(crate) fn wal_range<R: Read + Seek>(
    boot: &mut BootWal<'_, R>,
    start: u64,
    end: WalOffset,
    salts: Salts,
) -> Result<Range, Fault> {
    let page_size = end.page_size();
    let Some(start) = WalOffset::new(start, page_size) else {
        return Ok(Range::Rewritten);
    };
    let within = boot.committed;
    if within.salts() == salts && end.frame_index() > within.frame_count() {
        // Past what SQLite committed: residue, or frames not yet committed.
        return Ok(Range::Rewritten);
    }
    let wal = &mut *boot.reader;
    let mut cursor = match wal.resume(start, salts, within) {
        Ok(cursor) => cursor,
        Err(ResumeError::PrevFrame { .. } | ResumeError::NotAtCommit { .. }) => {
            return Ok(Range::Rewritten);
        }
        Err(ResumeError::Io(_)) => return Err(Fault::LocalIo),
        Err(
            ResumeError::Truncated { .. }
            | ResumeError::Restarted { .. }
            | ResumeError::PageSizeMismatch { .. },
        ) => return Ok(Range::NotInThisWal),
    };
    let mut map = PageMap::new(page_size);
    while cursor.next().get() < end.get() {
        match wal.next_tx(&cursor, ScanLimit::Committed(within)) {
            Ok(TxOutcome::Tx(tx)) => {
                map.apply(&tx).map_err(Fault::from_page_map)?;
                cursor = *tx.end();
            }
            Err(WalError::Io(_)) => return Err(Fault::LocalIo),
            // The scan started at the origin and did not reach the end on one verified
            // chain: frames past it may be residue of a dropped tail.
            Ok(TxOutcome::End { .. })
            | Err(
                WalError::PageSizeMismatch { .. }
                | WalError::Restarted { .. }
                | WalError::CursorPastEnd { .. }
                | WalError::CorruptBelowCommitted { .. }
                | WalError::TruncatedBelowCommitted { .. }
                | WalError::EndNotAtCommit { .. }
                | WalError::TooManyFrames,
            ) => return unreached(wal),
        }
    }
    if cursor.next() != end {
        return Ok(Range::Rewritten);
    }
    Ok(Range::Pages {
        pages: map
            .pages()
            .map(|frame| (frame.pgno(), frame.digest()))
            .collect(),
        commit: map.commit(),
    })
}

/// Whether the WAL's chain checksum at the file's end is not the one the file recorded
/// (`crate::chain_tip`): a frame before its range was rewritten, though the range itself matches.
/// A file that records none, or ends at the WAL's start where no frame precedes it, says nothing.
fn chain_moved(checked: &LastPageCheck, header: &Header) -> bool {
    let LastPageCheck::Match { cursor, .. } = checked else {
        return false;
    };
    cursor.next().frame_index() > 0
        && crate::chain_tip::claimed(header.fields().node_id)
            .is_some_and(|recorded| recorded != cursor.checksum())
}

/// The scan from the origin stopped short of the newest staged file's end. If the header still names
/// the scanned generation the range was rewritten; if not, the WAL moved under the
/// read and the caller retries (`generation_unchanged` tells the two apart).
fn unreached<R: Read + Seek>(wal: &mut WalReader<R>) -> Result<Range, Fault> {
    match wal.generation_unchanged() {
        Ok(true) => Ok(Range::Rewritten),
        Ok(false) => Err(Fault::WalMoved),
        Err(_err) => Err(Fault::LocalIo),
    }
}

fn match_last_page<R: Read + Seek>(
    boot: &mut BootWal<'_, R>,
    check: FrameCheck,
    end: WalOffset,
    salts: Salts,
    pages: &NewestStagedPages,
) -> Result<LastPageCheck, Fault> {
    let last_page = match (check, pages.last) {
        (FrameCheck::Frame(frame), _) => match pages.wanted {
            None => return Ok(LastPageCheck::NotInNewestStagedFile),
            Some(digest) if digest != frame.digest() => return Ok(LastPageCheck::Mismatch),
            Some(_) => LastPage::of_frame(&frame),
        },
        // At the WAL's start there is no frame before: the newest staged file's last page
        // stands, and `resume` accepts the start. Elsewhere `resume` fails as `frame_before`
        // did (both read `verified_before`), so the miss is kept.
        (FrameCheck::Miss(Miss::NotACommit), Some(last)) => last,
        (FrameCheck::Miss(miss), _) => return Ok(LastPageCheck::NoFrame(miss)),
    };
    match boot.reader.resume(end, salts, boot.committed) {
        Ok(cursor) => Ok(LastPageCheck::Match { last_page, cursor }),
        Err(err) => Ok(match FrameCheck::of(Err(err))? {
            FrameCheck::Miss(miss) => LastPageCheck::NoFrame(miss),
            FrameCheck::Frame(_) => LastPageCheck::NoFrame(Miss::Moved),
        }),
    }
}

pub(crate) async fn newest_level_zero<L: Local>(staging: &L) -> Result<Option<FileInfo>, Fault> {
    newest_listed(staging, L::fault, Fault::from_staging_listing).await
}

/// The replica's newest level-0 file as listed, whatever its bytes: a tail a
/// listing judged torn is still on the replica.
pub(crate) async fn newest_replica_level_zero<R: Remote>(
    remote: &R,
) -> Result<Option<FileInfo>, Fault> {
    newest_listed(remote, R::fault, |_stalled| Fault::RemoteCorrupt).await
}

async fn newest_listed<S: ObjectStore>(
    store: &S,
    fault: fn(&crate::StoreError) -> Fault,
    stalled: fn(crate::ListingStalled) -> Fault,
) -> Result<Option<FileInfo>, Fault> {
    let (mut at, mut newest) = (ListAt::first(Level::ZERO), None);
    loop {
        let page = store
            .list(at.level, at.after, PageLimit::MAX)
            .await
            .map_err(|err| fault(&err))?;
        newest = page.files.last().copied().or(newest);
        match at.following(page.next).map_err(stalled)? {
            Some(next) => at = next,
            None => return Ok(newest),
        }
    }
}

/// A file's header; `None` when it is short or malformed. `fault` names a
/// store error as staging's or the replica's.
pub(crate) async fn read_header<S: ObjectStore>(
    store: &S,
    key: &FileKey,
    fault: fn(&StoreError) -> Fault,
) -> Result<Option<Header>, Fault> {
    let bytes = store
        .read(key, 0, HEADER_READ)
        .await
        .map_err(|err| fault(&err))?;
    Ok(<[u8; HEADER_LEN]>::try_from(bytes)
        .ok()
        .and_then(|raw| Header::decode(&raw).ok()))
}

/// What a step knows of the WAL before it recovers: one read of the WAL header
/// and one read of the wal-index, taken together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalView {
    /// The WAL header; `None` with no file, under 32 bytes, or with a bad checksum.
    pub header: Option<WalHeader>,
    /// The file's length on disk.
    pub len: Option<WalFileLen>,
    /// The wal-index read; `None` when none was taken.
    pub committed: Option<CommittedRead>,
    /// The read-lock hold the answers above belong to.
    pub epoch: ReadLockHold,
}

/// The two reads of the WAL that only a running position needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Probes {
    /// The commit frame before the position's end.
    pub prev: FrameCheck,
    /// Whether a whole committed transaction of the position's own generation still
    /// chains from its end, asked only when the WAL's header names another generation,
    /// or (through [`Self::read_against`]) when the wal-index was reset ahead of a header
    /// that names the position's. Frames with no commit after them are a rolled-back
    /// spill and do not count.
    pub stale_next: bool,
    /// Whether the frame before the end verifies but carries another running checksum than
    /// the position scanned to it: the chain before the end was written again from another
    /// seed (SQLite writes a generation's header again, same salts, once its wal-index holds
    /// no frame), so the frames the position covers are not the ones it staged.
    pub rechained: bool,
}

impl Probes {
    /// Reads both from a fresh reader.
    ///
    /// # Errors
    /// [`Fault::LocalIo`] when a read fails.
    pub fn read<R: Read + Seek>(wal: &mut WalReader<R>, at: &Position) -> Result<Self, Fault> {
        Self::probe(wal, at, false)
    }

    /// As [`Self::read`], and also asks `stale_next` when `committed` shows the
    /// wal-index reset ahead of the header ([`CommittedRead::reset_ahead_of`]): the
    /// commits it finds were backfilled and are now only in the database file.
    ///
    /// # Errors
    /// [`Fault::LocalIo`] when a read fails.
    pub fn read_against<R: Read + Seek>(
        wal: &mut WalReader<R>,
        at: &Position,
        committed: &CommittedRead,
    ) -> Result<Self, Fault> {
        let reset = committed.reset_ahead_of(wal.header().salts());
        Self::probe(wal, at, reset)
    }

    fn probe<R: Read + Seek>(
        wal: &mut WalReader<R>,
        at: &Position,
        reset: bool,
    ) -> Result<Self, Fault> {
        let cursor = at.cursor();
        // A running position was proven committed under the read lock when it was
        // taken, so its own end bounds the read of the frame before it.
        let proven = CommittedEnd::new(
            cursor.next().frame_index(),
            cursor.salts(),
            cursor.next().page_size(),
        );
        // At the WAL's start there is no frame before: `chained_before` answers a miss without
        // reading, and `frame_state` takes a running position there as fresh.
        let answer = wal.chained_before(cursor.next(), cursor.salts(), proven);
        let rechained = answer
            .as_ref()
            .is_ok_and(|(_, checksum)| *checksum != cursor.checksum());
        let prev = FrameCheck::of(answer.map(|(frame, _checksum)| frame))?;
        let stale_next = (reset || wal.header().salts() != cursor.salts())
            && wal.commit_follows(&cursor).map_err(|_err| Fault::LocalIo)?;
        Ok(Self {
            prev,
            stale_next,
            rechained,
        })
    }
}

/// What the position comes from.
#[derive(Clone, Copy, Debug)]
pub enum PositionSource<'a> {
    /// The newest staged file, read at boot.
    Boot(&'a NewestStagedFile),
    /// The position the last step left, and the reads of the WAL it needs.
    Running(&'a Position, Probes),
}

/// What to do next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovered {
    /// Scan on from the newest staged file's end.
    Continue(Position),
    /// The WAL restarted and nothing was lost: scan the new generation from its start.
    WalRestarted(Position),
    /// Write a full snapshot.
    Snapshot {
        /// The transaction id it follows.
        after: Option<Txid>,
        /// Why.
        cause: SnapshotCause,
    },
    /// Stop.
    Stop(StopCause),
}

/// Something a person should hear about, beside the decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoverEvent {
    /// Frames already replicated are gone from the local WAL: a power loss
    /// under `synchronous=NORMAL`. Loud, because the replica keeps transactions
    /// the database lost.
    LocalRewound {
        /// The newest staged file's end.
        synced: WalOffset,
        /// The WAL's committed end now.
        committed: WalOffset,
    },
    /// The continuity proof failed: frames were appended after the position was
    /// pinned and then abandoned by a restart. A bug in the proof, or a broken lock.
    ReadLockViolated {
        /// The position's end.
        synced: WalOffset,
    },
}

/// A decision and the event that goes with it, if any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// What to do.
    pub recovered: Recovered,
    /// What to tell people.
    pub event: Option<RecoverEvent>,
}

/// Decides, and names the event the decision calls for.
#[must_use]
pub fn recover_traced(
    source: Option<PositionSource<'_>>,
    wal: &WalView,
    remote: Option<Txid>,
) -> Verdict {
    let Some(source) = source else {
        return plain(Recovered::Snapshot {
            after: remote,
            cause: SnapshotCause::FirstSync,
        });
    };
    let txid = source_txid(&source);
    if let Some(ahead) = remote.filter(|remote| *remote > txid) {
        return plain(match source {
            PositionSource::Boot(_) => Recovered::Snapshot {
                after: Some(ahead),
                cause: SnapshotCause::BehindRemote { local: txid },
            },
            PositionSource::Running(..) => Recovered::Stop(StopCause::OtherWriter),
        });
    }
    let after = Some(remote.map_or(txid, |remote| remote.max(txid)));
    let snapshot = |cause| plain(Recovered::Snapshot { after, cause });
    let (Some(header), Some(seen)) = (wal.header, Seen::of(&source)) else {
        return snapshot(match (&source, wal.header) {
            (PositionSource::Boot(NewestStagedFile::Unreadable { .. }), _)
            | (PositionSource::Boot(_), Some(_)) => SnapshotCause::NewestStagedFileUnreadable,
            (PositionSource::Boot(_) | PositionSource::Running(..), _) => SnapshotCause::WalMissing,
        });
    };
    if seen.page_size != header.page_size() {
        return plain(Recovered::Stop(StopCause::PageSizeChanged {
            was: seen.page_size,
            now: header.page_size(),
        }));
    }
    if seen.salts != header.salts() {
        return restarted(&source, &seen, &header, wal, after);
    }
    match same_generation(&source, &seen, &header, wal) {
        Ok(position) => plain(Recovered::Continue(position)),
        Err(Refusal { cause, event }) => Verdict {
            recovered: Recovered::Snapshot { after, cause },
            event,
        },
    }
}

const fn plain(recovered: Recovered) -> Verdict {
    Verdict {
        recovered,
        event: None,
    }
}

const fn source_txid(source: &PositionSource<'_>) -> Txid {
    match source {
        PositionSource::Boot(view) => view.txid(),
        PositionSource::Running(position, _) => position.txid(),
    }
}

/// What both kinds of newest staged file agree on.
struct Seen {
    page_size: PageSize,
    salts: Salts,
    end: WalOffset,
}

impl Seen {
    fn of(source: &PositionSource<'_>) -> Option<Self> {
        match source {
            PositionSource::Boot(NewestStagedFile::Readable {
                origin, page_size, ..
            }) => {
                let (salt1, salt2) = origin.salts();
                Some(Self {
                    page_size: *page_size,
                    salts: Salts { salt1, salt2 },
                    end: WalOffset::new(origin.offset().saturating_add(origin.size()), *page_size)?,
                })
            }
            PositionSource::Boot(NewestStagedFile::Unreadable { .. }) => None,
            PositionSource::Running(position, _) => Some(Self {
                page_size: position.page_size(),
                salts: position.cursor().salts(),
                end: position.synced().offset(),
            }),
        }
    }
}

/// Rule 6: the generation changed.
///
/// A running position pinned in this read-lock hold follows the new
/// generation from its first frame when no commit can have gone with the old
/// one. While the hold lasts SQLite changes generation in two ways only. A
/// restart (`walRestartLog`) needs every frame backfilled: a read mark above 0
/// blocks it, and read mark 0 blocks every backfill (a checkpoint needs that
/// mark exclusively), so under either it happens at most once, from the
/// generation the position was pinned in, and gives `salt1 + 1`. The first
/// frame written to a generation with no frames writes a new header
/// (`sqlite3WalFrames`), with fresh random salts when the checkpoint sequence
/// is 0 (a WAL that never restarted, as after a crash): nothing committed is
/// lost when the pinned generation held no frame, and the new generation is
/// then itself either empty (another such header can follow, losing nothing)
/// or holds frames no backfill can reach (no restart can follow). So a
/// position at the first frame of its generation follows whatever salts the
/// new header names. Anything else (a `salt1` that skips, a hold that
/// lapsed) is a snapshot.
fn restarted(
    source: &PositionSource<'_>,
    seen: &Seen,
    header: &WalHeader,
    wal: &WalView,
    after: Option<Txid>,
) -> Verdict {
    let changed = Recovered::Snapshot {
        after,
        cause: SnapshotCause::GenerationChanged,
    };
    let PositionSource::Running(position, probes) = source else {
        return plain(changed);
    };
    let pinned = match position.continuity() {
        Continuity::Held(epoch) => epoch == wal.epoch,
        Continuity::Broken => false,
    };
    let empty = seen.end == WalOffset::start(seen.page_size);
    let proven = pinned && (empty || header.salts().salt1 == seen.salts.salt1.wrapping_add(1));
    if !proven {
        return plain(changed);
    }
    // No end check: frames the restart wrote at the synced end carry new salts and never chain.
    if probes.stale_next {
        return Verdict {
            recovered: changed,
            event: Some(RecoverEvent::ReadLockViolated { synced: seen.end }),
        };
    }
    plain(Recovered::WalRestarted(Position::new(
        position.txid(),
        FrameCursor::at_start(header),
        position.commit(),
        position.last_page(),
        position.timestamp(),
        position.continuity(),
    )))
}

/// The wal-index's committed end, when it belongs to the generation the header names.
fn committed_offset(header: &WalHeader, wal: &WalView) -> Option<WalOffset> {
    wal.committed
        .map(|read| read.end())
        .filter(|end| end.salts() == header.salts())
        .map(|end| end.offset())
}

/// Why the newest staged file cannot be continued in the generation it was made in.
struct Refusal {
    cause: SnapshotCause,
    event: Option<RecoverEvent>,
}

const fn refuse(cause: SnapshotCause) -> Refusal {
    Refusal { cause, event: None }
}

/// Rules 7 to 10.
fn same_generation(
    source: &PositionSource<'_>,
    seen: &Seen,
    header: &WalHeader,
    wal: &WalView,
) -> Result<Position, Refusal> {
    let committed = committed_offset(header, wal);
    let short_file = wal
        .len
        .is_some_and(|len| !len.covers(crate::SyncedOffset::new(seen.end)));
    let frame = frame_state(source, seen);
    let frame_gone = match frame {
        FrameState::Miss(Miss::Truncated) | FrameState::Rewritten => true,
        FrameState::Fresh
        | FrameState::Mismatch
        | FrameState::Miss(Miss::NotACommit | Miss::Moved) => false,
    };
    if committed.is_some_and(|end| end.get() < seen.end.get()) || short_file || frame_gone {
        let committed = committed.unwrap_or(WalOffset::start(seen.page_size));
        return Err(Refusal {
            cause: SnapshotCause::LocalRewound {
                synced: seen.end,
                committed,
            },
            event: Some(RecoverEvent::LocalRewound {
                synced: seen.end,
                committed,
            }),
        });
    }
    match frame {
        FrameState::Miss(Miss::NotACommit) => Err(refuse(SnapshotCause::PrevFrameMismatch)),
        FrameState::Miss(Miss::Moved) => Err(refuse(SnapshotCause::GenerationChanged)),
        FrameState::Mismatch => Err(refuse(SnapshotCause::LastPageMismatch)),
        FrameState::Miss(Miss::Truncated) | FrameState::Rewritten | FrameState::Fresh => {
            if let Some(refusal) = reset_past(source, seen, header, wal) {
                return Err(refusal);
            }
            let cursor_at_end = committed.is_some_and(|end| end.get() == seen.end.get());
            continued(source, wal, cursor_at_end)
        }
    }
}

/// Rule 9a: the wal-index was reset ahead of the header and a commit follows the
/// position. A position pinned at this epoch cannot have one after it (the reset
/// needed a backfill its read lock blocks), so finding one is what the check for frames
/// abandoned after the read lock was taken exists to catch.
fn reset_past(
    source: &PositionSource<'_>,
    seen: &Seen,
    header: &WalHeader,
    wal: &WalView,
) -> Option<Refusal> {
    let PositionSource::Running(position, probes) = source else {
        return None;
    };
    let reset = wal
        .committed
        .is_some_and(|read| read.reset_ahead_of(header.salts()));
    if !reset || !probes.stale_next {
        return None;
    }
    let pinned = position.continuity() == Continuity::Held(wal.epoch);
    Some(Refusal {
        cause: SnapshotCause::GenerationChanged,
        event: pinned.then_some(RecoverEvent::ReadLockViolated { synced: seen.end }),
    })
}

/// What the frame before the end says, whichever way the newest staged file carries it.
#[derive(Clone, Copy)]
enum FrameState {
    /// The page matches, or there is nothing to match (the end is the start).
    Fresh,
    /// The page differs or the newest staged file lacks it.
    Mismatch,
    /// No frame to compare.
    Miss(Miss),
    /// The last page matches but the range before it is not what the newest staged file staged.
    Rewritten,
}

fn frame_state(source: &PositionSource<'_>, seen: &Seen) -> FrameState {
    let at_start = seen.end.frame_index() == 0;
    match source {
        PositionSource::Boot(NewestStagedFile::Readable { last_page, .. }) => match last_page {
            LastPageCheck::Match { .. } => FrameState::Fresh,
            LastPageCheck::Mismatch | LastPageCheck::NotInNewestStagedFile => FrameState::Mismatch,
            LastPageCheck::NoFrame(_) if at_start => FrameState::Fresh,
            LastPageCheck::NoFrame(miss) => FrameState::Miss(*miss),
            LastPageCheck::Rewritten => FrameState::Rewritten,
        },
        PositionSource::Boot(NewestStagedFile::Unreadable { .. }) => FrameState::Fresh,
        PositionSource::Running(_, _) if at_start => FrameState::Fresh,
        PositionSource::Running(_, probes) if probes.rechained => FrameState::Rewritten,
        PositionSource::Running(position, probes) => match probes.prev {
            FrameCheck::Miss(miss) => FrameState::Miss(miss),
            FrameCheck::Frame(frame)
                if frame.pgno() == position.last_page().pgno()
                    && frame.digest() == position.last_page().digest() =>
            {
                FrameState::Fresh
            }
            FrameCheck::Frame(_) => FrameState::Mismatch,
        },
    }
}

/// Rule 10: the position to scan on from.
fn continued(
    source: &PositionSource<'_>,
    wal: &WalView,
    at_committed_end: bool,
) -> Result<Position, Refusal> {
    let prior = match source {
        PositionSource::Running(position, _) => Some(position.continuity()),
        PositionSource::Boot(_) => None,
    };
    let continuity = match prior {
        Some(Continuity::Held(epoch)) if epoch == wal.epoch => Continuity::Held(epoch),
        Some(_) | None if at_committed_end => Continuity::Held(wal.epoch),
        Some(_) | None => Continuity::Broken,
    };
    match source {
        PositionSource::Running(position, _) => Ok(position.with_continuity(continuity)),
        PositionSource::Boot(NewestStagedFile::Readable {
            txid,
            commit,
            timestamp,
            last_page: LastPageCheck::Match { last_page, cursor },
            ..
        }) => Ok(Position::new(
            *txid, *cursor, *commit, *last_page, *timestamp, continuity,
        )),
        // Rules 3 and 9 already refused every newest staged file read at boot that is not a match.
        PositionSource::Boot(_) => Err(refuse(SnapshotCause::LastPageMismatch)),
    }
}

mod remote;

#[cfg(test)]
mod tests;
