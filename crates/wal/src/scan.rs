//! Scanning a WAL for committed transactions.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroU32;

use crate::checksum::WalChecksum;
use crate::conv::{Fields, usize_from};
use crate::error::{OpenError, ReadPageError, ResumeError, WalError};
use crate::frame::{
    CommittedEnd, FRAME_HEADER_LEN, FrameFault, FrameRef, VerifiedFrame, WalOffset, frame_len,
    verify_frame,
};
use crate::header::{HEADER_LEN, Salts, WalHeader};
use crate::pagebuf::{PageBuffer, TxPages};
use lsr_ltx::{PageChecksum, PageSize};

/// Where the next frame starts and the checksum it continues from.
///
/// A cursor taken from `cursor_at_start` or from a scan's result is verified
/// all the way back to the header. One from [`WalReader::resume`] is verified
/// at the frame before it only, which is enough to continue the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameCursor {
    next: WalOffset,
    checksum: WalChecksum,
    salts: Salts,
}

impl FrameCursor {
    /// The cursor before the first frame of the generation `header` names.
    #[must_use]
    pub const fn at_start(header: &WalHeader) -> Self {
        Self {
            next: WalOffset::start(header.page_size()),
            checksum: header.checksum(),
            salts: header.salts(),
        }
    }

    /// Where the next frame starts.
    #[must_use]
    pub const fn next(&self) -> WalOffset {
        self.next
    }

    /// The running checksum the next frame continues from.
    #[must_use]
    pub const fn checksum(&self) -> WalChecksum {
        self.checksum
    }

    /// The generation this cursor belongs to.
    #[must_use]
    pub const fn salts(&self) -> Salts {
        self.salts
    }
}

/// How far a scan may trust the bytes it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanLimit {
    /// Frames below this end are known committed: a bad or missing one is an
    /// error, and no byte at or past the end is read.
    Committed(CommittedEnd),
    /// No end is known: the first invalid frame ends the scan, as in SQLite's own recovery.
    FirstInvalidFrame,
}

/// Why a scan stopped without a committed transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    /// The WAL ends exactly after the last commit.
    Clean,
    /// The file ends inside a frame.
    PartialFrame,
    /// A frame failed verification.
    InvalidFrame(FrameFault),
    /// Valid frames follow the last commit but no commit frame does: a transaction
    /// still open, or one rolled back.
    Uncommitted {
        /// How many such frames.
        frames: u32,
    },
}

/// A transaction: valid frames up to and including one with a non-zero database size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedTx {
    frames: Vec<FrameRef>,
    commit: NonZeroU32,
    end: FrameCursor,
}

impl CommittedTx {
    /// Every frame of the transaction in WAL order, a page possibly more than once.
    #[must_use]
    pub fn frames(&self) -> &[FrameRef] {
        &self.frames
    }

    /// The database size in pages after the transaction: never zero, since a
    /// commit frame is the one frame that stores a size.
    #[must_use]
    pub const fn commit(&self) -> NonZeroU32 {
        self.commit
    }

    /// The cursor after the commit frame.
    #[must_use]
    pub const fn end(&self) -> &FrameCursor {
        &self.end
    }
}

/// What one step of a scan found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxOutcome {
    /// The next committed transaction.
    Tx(CommittedTx),
    /// No further committed transaction.
    End {
        /// Where the scan stood after its last committed transaction; scanning
        /// again from here sees any frames that arrive later.
        at: FrameCursor,
        /// Why the scan stopped.
        tail: Tail,
    },
}

/// Positional read strategy for a [`WalReader`].
type ReadAtFn<R> = fn(&mut R, u64, &mut [u8]) -> io::Result<usize>;

/// A WAL file opened for reading.
///
/// It holds the header as read at `open`. Open a fresh reader for every scan:
/// a WAL restarted in between is then seen as a new generation.
#[derive(Debug)]
pub struct WalReader<R> {
    reader: R,
    header: WalHeader,
    read_at: ReadAtFn<R>,
}

/// The most bytes one read fetches ahead when scanning or reading pages: 64 KiB,
/// fifteen frames of a 4 KiB-page WAL. It is as large as a kernel's usual readahead,
/// so a read that takes it costs about what a smaller one does, while a run of
/// contiguous frames pays one seek and one read per window instead of per frame. A
/// larger one saves little more and a read that does not need it copies it for
/// nothing. At least one frame whatever the page size, so a 64 KiB page reads as it did.
const WINDOW_BYTES: u64 = 64 * 1024;

/// The frames a window of [`WINDOW_BYTES`] holds, at least one.
fn window_frames(page_size: PageSize) -> usize {
    let frames = WINDOW_BYTES.checked_div(frame_len(page_size)).unwrap_or(1);
    usize_from(u32::try_from(frames).unwrap_or(u32::MAX)).max(1)
}

/// Whole frames a scan has read in one read and not yet used. A plain `next_tx` call
/// makes one of its own and drops it, so the reader carries nothing between calls; a
/// [`TxRun`] keeps one for its calls. A call from a position other than where the last
/// one stopped drops what it holds.
#[derive(Debug)]
struct Ahead {
    buf: Vec<u8>,
    /// Where `buf` starts in the file.
    start: u64,
    frame: usize,
    used: usize,
    whole: usize,
    /// Bytes of the frame after the whole ones when the file ended inside it.
    partial: usize,
    ended: bool,
}

impl Ahead {
    fn new(frame: usize) -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            frame,
            used: 0,
            whole: 0,
            partial: 0,
            ended: false,
        }
    }

    /// Whether the next frame needs a read.
    const fn drained(&self) -> bool {
        self.used >= self.whole && !self.ended
    }

    /// Where the next unused whole frame starts; the start of the window when none was read.
    fn position(&self) -> u64 {
        let used = u64::try_from(self.used).unwrap_or(u64::MAX);
        let frame = u64::try_from(self.frame).unwrap_or(u64::MAX);
        self.start.saturating_add(used.saturating_mul(frame))
    }

    /// Reads up to `frames` frames from `at`; a short read means the file ended.
    fn fill<R>(
        &mut self,
        reader: &mut R,
        read_at: ReadAtFn<R>,
        at: u64,
        frames: usize,
    ) -> io::Result<()> {
        self.buf.resize(self.frame.saturating_mul(frames), 0);
        let found = read_at(reader, at, &mut self.buf)?;
        self.start = at;
        self.used = 0;
        self.whole = found.checked_div(self.frame).unwrap_or(0);
        self.partial = found.checked_rem(self.frame).unwrap_or(0);
        self.ended = found < self.buf.len();
        Ok(())
    }

    /// The next whole frame, or, once the whole ones are used up after the file ended,
    /// the bytes found of a frame it cut short (zero when it ended on a boundary).
    fn take(&mut self) -> Result<&[u8], usize> {
        let at = self.used;
        self.used = self.used.saturating_add(1);
        self.buf
            .chunks_exact(self.frame)
            .take(self.whole)
            .nth(at)
            .ok_or(self.partial)
    }
}

/// The bytes the last read of a [`PageRun`] fetched, kept for the next calls of that run,
/// whose frames are usually the ones that follow. It lives as long as the run does and
/// any error drops it.
#[derive(Debug, Default)]
struct PageWindow {
    start: u64,
    buf: Vec<u8>,
    filled: usize,
    /// Where the frame after the last one asked for starts.
    following: u64,
    /// Frames the next read fetches: one, doubling while frames arrive in order, so a
    /// run of pages scattered across the WAL never pays for bytes it does not use.
    run: usize,
}

impl PageWindow {
    fn copy_to(&self, at: u64, out: &mut [u8]) -> bool {
        let served = at
            .checked_sub(self.start)
            .and_then(|rel| usize::try_from(rel).ok())
            .and_then(|rel| {
                let held = self.buf.get(..self.filled)?;
                held.get(rel..rel.checked_add(out.len())?)
            });
        served.is_some_and(|bytes| {
            out.copy_from_slice(bytes);
            true
        })
    }
}

/// Bytes in one frame, as a length.
fn frame_bytes(page_size: PageSize) -> usize {
    usize_from(u32::try_from(frame_len(page_size)).unwrap_or(0))
}

fn frame_buf(page_size: PageSize) -> Vec<u8> {
    vec![0; frame_bytes(page_size)]
}

/// Fills `buf` from `at`; `false` when the file ends first, so the caller reports a
/// truncation rather than read the zeros left in the rest of `buf`.
fn read_full<R>(reader: &mut R, read_at: ReadAtFn<R>, at: u64, buf: &mut [u8]) -> io::Result<bool> {
    Ok(read_at(reader, at, buf)? == buf.len())
}

/// Reads up to `buf.len()` bytes at `at` via seek plus read, fewer only at the end of the file.
fn read_at_seek<R: Read + Seek>(reader: &mut R, at: u64, buf: &mut [u8]) -> io::Result<usize> {
    reader.seek(SeekFrom::Start(at))?;
    let mut filled = 0;
    while let Some(rest) = buf.get_mut(filled..).filter(|rest| !rest.is_empty()) {
        match reader.read(rest) {
            Ok(0) => break,
            Ok(n) => filled = filled.saturating_add(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled.min(buf.len()))
}

/// Reads up to `buf.len()` bytes at `at` via `pread` on Unix (one syscall, leaving the file
/// offset untouched), falling back to seek plus read on other platforms.
#[cfg(unix)]
fn read_at_file(file: &mut File, at: u64, buf: &mut [u8]) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;

    let mut filled = 0;
    while let Some(rest) = buf.get_mut(filled..).filter(|rest| !rest.is_empty()) {
        let offset = at.saturating_add(u64::try_from(filled).unwrap_or(u64::MAX));
        match file.read_at(rest, offset) {
            Ok(0) => break,
            Ok(n) => filled = filled.saturating_add(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled.min(buf.len()))
}

#[cfg(not(unix))]
fn read_at_file(file: &mut File, at: u64, buf: &mut [u8]) -> io::Result<usize> {
    read_at_seek(file, at, buf)
}

impl WalReader<File> {
    /// Reads and verifies the header of an OS WAL file, using `pread` (`FileExt::read_at` on
    /// Unix) for all positional reads instead of `seek` plus `read`.
    ///
    /// # Errors
    /// [`OpenError`]: an I/O failure, a file shorter than a header, or an invalid header.
    pub fn open_file(file: File) -> Result<Self, OpenError> {
        Self::open_with(file, read_at_file)
    }
}

impl<R: Read + Seek> WalReader<R> {
    /// Reads and verifies the header.
    ///
    /// # Errors
    /// [`OpenError`]: an I/O failure, a file shorter than a header, or an invalid header.
    pub fn open(reader: R) -> Result<Self, OpenError> {
        Self::open_with(reader, read_at_seek)
    }

    fn open_with(mut reader: R, read_at: ReadAtFn<R>) -> Result<Self, OpenError> {
        let mut bytes = [0; HEADER_LEN];
        let found = read_at(&mut reader, 0, &mut bytes)?;
        if found < HEADER_LEN {
            return Err(OpenError::Truncated { found });
        }
        Ok(Self {
            reader,
            header: WalHeader::decode(&bytes)?,
            read_at,
        })
    }

    /// The verified header.
    #[must_use]
    pub const fn header(&self) -> &WalHeader {
        &self.header
    }

    /// Whether the file's header, read again now, is still the one this reader was
    /// opened on.
    ///
    /// A short file, an unreadable header or any other header answers `false`: the WAL
    /// was truncated or restarted since `open`, or its header was written again with the
    /// same salts and another seed (SQLite does that once the wal-index holds no frame of
    /// the generation). SQLite writes a header before any frame chained from it, so after
    /// a failed read below the committed end a header that still matches means the bytes
    /// are wrong inside one generation.
    ///
    /// # Errors
    /// An I/O failure reading the header.
    pub fn generation_unchanged(&mut self) -> io::Result<bool> {
        let mut bytes = [0; HEADER_LEN];
        if !read_full(&mut self.reader, self.read_at, 0, &mut bytes)? {
            return Ok(false);
        }
        Ok(WalHeader::decode(&bytes).is_ok_and(|now| now == self.header))
    }

    /// The cursor before the first frame.
    #[must_use]
    pub const fn cursor_at_start(&self) -> FrameCursor {
        FrameCursor::at_start(&self.header)
    }

    /// A cursor at `at`, the position and generation (`expected`) a caller
    /// remembered from an earlier sync, at or below `within`.
    ///
    /// `within` is the committed end the caller read from the wal-index (SQLite's
    /// own `mxFrame`, rebuilt from the chain rooted at the WAL header whenever the
    /// index was not trusted). Frames past it may be residue of a dropped history
    /// that still chains to itself: after a power loss under `synchronous=NORMAL`
    /// the WAL regrows over a prefix of the old frames under the same salts, and
    /// the old frames beyond verify as before. Checking only the frame before `at`
    /// cannot tell them apart, so a resume past `within` is refused as
    /// [`ResumeError::Truncated`], and one in another generation than `within`'s as
    /// [`ResumeError::Restarted`].
    ///
    /// The WAL header's salts must be `expected`, also when `at` is the start:
    /// a restarted WAL may have regrown past `at`, and only the remembered
    /// generation can tell. Unless `at` is the start, the frame before it is
    /// read whole and verified (salts, checksum chained from the frame before
    /// that, and a non-zero commit field), so `at` is a transaction boundary
    /// of this generation and not a byte position that merely looks like one.
    /// The cost is two frame-header reads and one page read per call.
    /// `cursor_at_start` is for a caller with no position (first sync, snapshot).
    ///
    /// # Errors
    /// [`ResumeError`]: a wrong page size, a WAL too short, a restarted WAL,
    /// a frame before `at` that does not verify, or an `at` inside a transaction.
    pub fn resume(
        &mut self,
        at: WalOffset,
        expected: Salts,
        within: CommittedEnd,
    ) -> Result<FrameCursor, ResumeError> {
        Ok(match self.verified_before(at, expected, within)? {
            None => self.cursor_at_start(),
            Some((_, frame)) => FrameCursor {
                next: at,
                checksum: frame.checksum,
                salts: expected,
            },
        })
    }

    /// Whether a whole committed transaction chains on from `cursor`: frames that
    /// verify with the cursor's salts and checksum, whatever generation this WAL's
    /// header names, up to a commit frame.
    ///
    /// A restarted WAL overwrites its old frames in place, so frames of the old
    /// generation can outlive the restart past the new one's end. A caller that
    /// remembers a cursor asks this to learn whether a commit did. Frames with no
    /// commit after them are a rolled-back spill, never part of the database. A
    /// file that ends first, or a frame that does not verify, answers `false`.
    ///
    /// # Errors
    /// An I/O failure reading a frame.
    pub fn commit_follows(&mut self, cursor: &FrameCursor) -> io::Result<bool> {
        let page_size = cursor.next().page_size();
        let mut buf = frame_buf(page_size);
        let (mut at, mut checksum) = (cursor.next(), cursor.checksum());
        loop {
            if !read_full(&mut self.reader, self.read_at, at.get(), &mut buf)? {
                return Ok(false);
            }
            let Ok(frame) = verify_frame(
                &buf,
                self.header.byte_order(),
                page_size,
                cursor.salts(),
                checksum,
            ) else {
                return Ok(false);
            };
            if frame.commit != 0 {
                return Ok(true);
            }
            let Some(next) = at.next_frame() else {
                return Ok(false);
            };
            (at, checksum) = (next, frame.checksum);
        }
    }

    /// The commit frame right before `at`, verified and bounded by `within` exactly as
    /// [`Self::resume`] does.
    ///
    /// It carries the page number and digest the frame was scanned with, for a
    /// caller that remembers the last page it covered. `at` at the start has no
    /// frame before it and answers [`ResumeError::NotAtCommit`].
    ///
    /// # Errors
    /// [`ResumeError`], as for `resume`.
    pub fn frame_before(
        &mut self,
        at: WalOffset,
        expected: Salts,
        within: CommittedEnd,
    ) -> Result<FrameRef, ResumeError> {
        self.chained_before(at, expected, within)
            .map(|(frame, _checksum)| frame)
    }

    /// [`Self::frame_before`], with the running checksum that frame carries. A caller that
    /// remembers the checksum it scanned to `at` tells by it whether the chain before `at` is
    /// still the one it scanned: SQLite writes a generation's header again, same salts and
    /// another seed, once its wal-index holds no frame, and frames regrown from that header
    /// verify on their own while carrying other checksums.
    ///
    /// # Errors
    /// As [`Self::frame_before`].
    pub fn chained_before(
        &mut self,
        at: WalOffset,
        expected: Salts,
        within: CommittedEnd,
    ) -> Result<(FrameRef, WalChecksum), ResumeError> {
        match self.verified_before(at, expected, within)? {
            Some((offset, frame)) => Ok((
                FrameRef {
                    pgno: frame.pgno,
                    offset,
                    digest: frame.digest,
                },
                frame.checksum,
            )),
            None => Err(ResumeError::NotAtCommit { at }),
        }
    }

    /// The verified commit frame before `at` and where it starts; `None` at the start.
    fn verified_before(
        &mut self,
        at: WalOffset,
        expected: Salts,
        within: CommittedEnd,
    ) -> Result<Option<(WalOffset, VerifiedFrame)>, ResumeError> {
        // A wal-index reset ahead of the header counts no frame in any
        // generation, so the header's first frame is within it: that resume
        // claims no frame. Any other position needs the index's generation.
        let reset_ahead = within.frame_count() == 0 && at.frame_index() == 0;
        if within.salts() != expected && !reset_ahead {
            return Err(ResumeError::Restarted {
                expected,
                found: within.salts(),
            });
        }
        if at.frame_index() > within.frame_count() {
            return Err(ResumeError::Truncated { at });
        }
        let page_size = self.header.page_size();
        if at.page_size() != page_size {
            return Err(ResumeError::PageSizeMismatch {
                expected: page_size,
                found: at.page_size(),
            });
        }
        let found = self.header.salts();
        if found != expected {
            return Err(ResumeError::Restarted { expected, found });
        }
        let Some(prev) = at.prev_frame() else {
            return Ok(None);
        };
        let running = self.checksum_before(prev, at)?;
        let mut buf = frame_buf(page_size);
        if !read_full(&mut self.reader, self.read_at, prev.get(), &mut buf)? {
            return Err(ResumeError::Truncated { at });
        }
        let frame = verify_frame(&buf, self.header.byte_order(), page_size, expected, running)
            .map_err(|fault| ResumeError::PrevFrame { at, fault })?;
        if frame.commit == 0 {
            return Err(ResumeError::NotAtCommit { at });
        }
        Ok(Some((prev, frame)))
    }

    /// The stored checksum of the frame before `frame`, or the header's for frame 0.
    /// It is not trusted on its own: the frame after it must chain from it.
    fn checksum_before(
        &mut self,
        frame: WalOffset,
        at: WalOffset,
    ) -> Result<WalChecksum, ResumeError> {
        let Some(before) = frame.prev_frame() else {
            return Ok(self.header.checksum());
        };
        let mut bytes = [0; FRAME_HEADER_LEN];
        if !read_full(&mut self.reader, self.read_at, before.get(), &mut bytes)? {
            return Err(ResumeError::Truncated { at });
        }
        let mut fields = Fields::new(&bytes);
        let (_pgno, _commit, _salt1, _salt2) =
            (fields.u32(), fields.u32(), fields.u32(), fields.u32());
        Ok(WalChecksum::new(fields.u32(), fields.u32()))
    }

    /// Scans forward from `cursor` to the end of the next committed transaction.
    ///
    /// # Errors
    /// [`WalError`]: an I/O failure, a cursor or limit that does not belong to this WAL,
    /// or, under [`ScanLimit::Committed`], damage below the committed end.
    pub fn next_tx(
        &mut self,
        cursor: &FrameCursor,
        limit: ScanLimit,
    ) -> Result<TxOutcome, WalError> {
        let mut ahead = Ahead::new(frame_bytes(self.header.page_size()));
        self.next_tx_via(&mut ahead, 1, cursor, limit, None)
    }

    /// A run of `next_tx` calls that read the frames after each one in a single read.
    ///
    /// Open one for a loop that calls `next_tx` back to back and does nothing in between
    /// that depends on the file being read again. A run answers from the file as it was
    /// when it read each window of up to [`WINDOW_BYTES`] ahead, and carries the file's
    /// end: a change to bytes it already read, or frames that arrive after its last
    /// read, are not seen by its later calls, which a plain `next_tx` would see. Only a
    /// caller that has something holding those frames in place (the read lock on a
    /// wal-index mark above zero, for the frames below the committed end it counts)
    /// may open one; a caller without such a hold uses `next_tx`.
    #[must_use]
    pub fn tx_run(&mut self) -> TxRun<'_, R> {
        TxRun {
            ahead: Ahead::new(frame_bytes(self.header.page_size())),
            wal: self,
        }
    }

    fn next_tx_via(
        &mut self,
        ahead: &mut Ahead,
        most: usize,
        cursor: &FrameCursor,
        limit: ScanLimit,
        buffer: Option<&mut PageBuffer>,
    ) -> Result<TxOutcome, WalError> {
        self.check_cursor(cursor, limit)?;
        let page_size = self.header.page_size();
        if ahead.position() != cursor.next.get() {
            *ahead = Ahead::new(frame_bytes(page_size));
        }
        let mut at = *cursor;
        let mut frames = Vec::new();
        let mut tx_pages = buffer
            .as_deref()
            .is_some_and(|buf| !buf.overflowed())
            .then(|| TxPages::new(page_size));
        loop {
            if let ScanLimit::Committed(end) = limit
                && at.next.frame_index() == end.frame_count()
            {
                return if frames.is_empty() {
                    Ok(stop(cursor, Tail::Clean))
                } else {
                    Err(WalError::EndNotAtCommit { end: end.offset() })
                };
            }
            if ahead.drained() {
                // Under a committed end, never past it.
                let left = match limit {
                    ScanLimit::Committed(end) => {
                        end.frame_count().saturating_sub(at.next.frame_index())
                    }
                    ScanLimit::FirstInvalidFrame => u32::MAX,
                };
                let frames = most.min(usize_from(left)).max(1);
                ahead.fill(&mut self.reader, self.read_at, at.next.get(), frames)?;
            }
            let buf = match ahead.take() {
                Ok(buf) => buf,
                Err(found) => {
                    let pending = frames.len();
                    let tail = match (limit, found, pending) {
                        (ScanLimit::Committed(_), _, _) => {
                            return Err(WalError::TruncatedBelowCommitted { offset: at.next });
                        }
                        (ScanLimit::FirstInvalidFrame, 0, 0) => Tail::Clean,
                        (ScanLimit::FirstInvalidFrame, 0, pending) => Tail::Uncommitted {
                            frames: u32::try_from(pending).unwrap_or(u32::MAX),
                        },
                        (ScanLimit::FirstInvalidFrame, _, _) => Tail::PartialFrame,
                    };
                    return Ok(stop(cursor, tail));
                }
            };
            let frame = match verify_frame(
                buf,
                self.header.byte_order(),
                page_size,
                at.salts,
                at.checksum,
            ) {
                Ok(frame) => frame,
                Err(fault) => {
                    return match limit {
                        ScanLimit::Committed(_) => Err(WalError::CorruptBelowCommitted {
                            offset: at.next,
                            fault,
                        }),
                        ScanLimit::FirstInvalidFrame => Ok(stop(cursor, Tail::InvalidFrame(fault))),
                    };
                }
            };
            let frame_ref = FrameRef {
                pgno: frame.pgno,
                offset: at.next,
                digest: frame.digest,
            };
            if let (Some(buf_out), Some(pending)) = (buffer.as_deref(), tx_pages.as_mut())
                && let Some(page) = buf.get(FRAME_HEADER_LEN..)
            {
                pending.record(buf_out, frame_ref, page);
            }
            frames.push(frame_ref);
            at = FrameCursor {
                next: at.next.next_frame().ok_or(WalError::TooManyFrames)?,
                checksum: frame.checksum,
                salts: at.salts,
            };
            if let Some(commit) = NonZeroU32::new(frame.commit) {
                if let (Some(buf_out), Some(pending)) = (buffer, tx_pages) {
                    buf_out.commit_tx(pending, commit);
                }
                return Ok(TxOutcome::Tx(CommittedTx {
                    frames,
                    commit,
                    end: at,
                }));
            }
        }
    }

    fn check_cursor(&self, cursor: &FrameCursor, limit: ScanLimit) -> Result<(), WalError> {
        let expected = self.header.page_size();
        let mut offsets = vec![cursor.next];
        if let ScanLimit::Committed(end) = limit {
            offsets.push(end.offset());
        }
        if let Some(wrong) = offsets.iter().find(|o| o.page_size() != expected) {
            return Err(WalError::PageSizeMismatch {
                expected,
                found: wrong.page_size(),
            });
        }
        if cursor.salts != self.header.salts() {
            return Err(WalError::Restarted {
                cursor: cursor.salts,
                header: self.header.salts(),
            });
        }
        if let ScanLimit::Committed(end) = limit
            && end.salts() != self.header.salts()
        {
            return Err(WalError::Restarted {
                cursor: end.salts(),
                header: self.header.salts(),
            });
        }
        match limit {
            ScanLimit::Committed(end) if cursor.next.frame_index() > end.frame_count() => {
                Err(WalError::CursorPastEnd {
                    cursor: cursor.next,
                    end: end.offset(),
                })
            }
            ScanLimit::Committed(_) | ScanLimit::FirstInvalidFrame => Ok(()),
        }
    }

    /// Reads a frame's page again into `buf` and checks it against the digest
    /// the scan computed, so no page reaches an LTX file unverified.
    ///
    /// On any error `buf` is zeroed.
    ///
    /// # Errors
    /// [`ReadPageError`]; [`ReadPageError::ChangedSinceScan`] when the bytes differ from the scan's.
    pub fn read_page(&mut self, frame: &FrameRef, buf: &mut [u8]) -> Result<(), ReadPageError> {
        self.read_page_via(None, frame, buf)
    }

    /// A run of page reads that fetch the frames after each one in a single read.
    ///
    /// Each page it returns is read from the file no earlier than the run's last miss
    /// and is checked against the scan's digest, so what it hands out is what the scan
    /// saw. It reads at most [`WINDOW_BYTES`] ahead, and only while pages arrive in
    /// file order. Keep one for as long as a caller reads pages without anything else
    /// in between (a step's encode call), not for a whole step, so a byte served is
    /// never much older than the call that asks for it.
    #[must_use]
    pub fn page_run(&mut self) -> PageRun<'_, R> {
        PageRun {
            wal: self,
            window: PageWindow::default(),
        }
    }

    fn read_page_via(
        &mut self,
        window: Option<&mut PageWindow>,
        frame: &FrameRef,
        buf: &mut [u8],
    ) -> Result<(), ReadPageError> {
        let mut window = window;
        let result = self.read_page_inner(window.as_deref_mut(), frame, buf);
        if result.is_err() {
            buf.fill(0);
            if let Some(win) = window {
                win.filled = 0;
            }
        }
        result
    }

    /// Fills `out` with the page at `at`, from `window` when it holds the page and
    /// otherwise by a read, which fetches a new window when there is one; `false` when
    /// the file ends before the page does.
    fn page_bytes(
        &mut self,
        window: Option<&mut PageWindow>,
        frame: &FrameRef,
        at: u64,
        out: &mut [u8],
    ) -> io::Result<bool> {
        let Some(win) = window else {
            return read_full(&mut self.reader, self.read_at, at, out);
        };
        let in_order = frame.offset.get() == win.following;
        win.following = frame.offset.next_frame().map_or(0, WalOffset::get);
        if win.copy_to(at, out) {
            return Ok(true);
        }
        win.run = if in_order {
            win.run
                .saturating_mul(2)
                .min(window_frames(self.header.page_size()))
        } else {
            1
        };
        let span = frame_bytes(self.header.page_size())
            .saturating_mul(win.run.saturating_sub(1))
            .saturating_add(out.len());
        win.buf.resize(span, 0);
        win.start = at;
        win.filled = 0;
        win.filled = (self.read_at)(&mut self.reader, at, &mut win.buf)?;
        Ok(win.copy_to(at, out))
    }

    fn read_page_inner(
        &mut self,
        window: Option<&mut PageWindow>,
        frame: &FrameRef,
        buf: &mut [u8],
    ) -> Result<(), ReadPageError> {
        let page_size = self.header.page_size();
        if frame.offset.page_size() != page_size {
            return Err(ReadPageError::PageSizeMismatch {
                expected: page_size,
                found: frame.offset.page_size(),
            });
        }
        if buf.len() != page_size.bytes() {
            return Err(ReadPageError::BufferSize {
                expected: page_size.bytes(),
                found: buf.len(),
            });
        }
        let at = frame
            .offset
            .get()
            .saturating_add(u64::try_from(FRAME_HEADER_LEN).unwrap_or(0));
        let (pgno, offset) = (frame.pgno, frame.offset);
        if !self.page_bytes(window, frame, at, buf)? {
            return Err(ReadPageError::Truncated { pgno, offset });
        }
        if PageChecksum::of(pgno, buf) != frame.digest {
            return Err(ReadPageError::ChangedSinceScan { pgno, offset });
        }
        Ok(())
    }
}

/// `next_tx` calls over one [`WalReader`] that share a window of frames read ahead; see
/// [`WalReader::tx_run`].
#[derive(Debug)]
pub struct TxRun<'a, R> {
    wal: &'a mut WalReader<R>,
    ahead: Ahead,
}

impl<R: Read + Seek> TxRun<'_, R> {
    /// [`WalReader::next_tx`], answered from the window the run holds where it holds the
    /// frames; a call from another position than the last one stopped at starts afresh.
    ///
    /// # Errors
    /// As [`WalReader::next_tx`].
    pub fn next_tx(
        &mut self,
        cursor: &FrameCursor,
        limit: ScanLimit,
    ) -> Result<TxOutcome, WalError> {
        let most = window_frames(self.wal.header.page_size());
        self.wal
            .next_tx_via(&mut self.ahead, most, cursor, limit, None)
    }

    /// [`Self::next_tx`], also capturing each committed frame's verified page bytes into `buffer`
    /// while the scan stays within its cap.
    ///
    /// # Errors
    /// As [`WalReader::next_tx`].
    pub fn next_tx_buffered(
        &mut self,
        cursor: &FrameCursor,
        limit: ScanLimit,
        buffer: &mut PageBuffer,
    ) -> Result<TxOutcome, WalError> {
        let most = window_frames(self.wal.header.page_size());
        self.wal
            .next_tx_via(&mut self.ahead, most, cursor, limit, Some(buffer))
    }

    /// The reader this run reads through, for what is not a `next_tx` call.
    pub fn wal(&mut self) -> &mut WalReader<R> {
        self.wal
    }
}

/// Page reads over one [`WalReader`] that share a window of frames read ahead; see
/// [`WalReader::page_run`].
#[derive(Debug)]
pub struct PageRun<'a, R> {
    wal: &'a mut WalReader<R>,
    window: PageWindow,
}

impl<R: Read + Seek> PageRun<'_, R> {
    /// [`WalReader::read_page`], served from the window when it holds the page.
    ///
    /// # Errors
    /// As [`WalReader::read_page`].
    pub fn read_page(&mut self, frame: &FrameRef, buf: &mut [u8]) -> Result<(), ReadPageError> {
        self.wal.read_page_via(Some(&mut self.window), frame, buf)
    }

    /// The reader this run reads through, for what is not a page read.
    pub fn wal(&mut self) -> &mut WalReader<R> {
        self.wal
    }
}

fn stop(cursor: &FrameCursor, tail: Tail) -> TxOutcome {
    TxOutcome::End { at: *cursor, tail }
}
