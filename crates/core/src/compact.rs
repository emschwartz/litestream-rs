//! The compactor: a contiguous run of LTX files becomes one file.
//!
//! [compact] reads up to [MAX_INPUTS] files from a source store and writes one
//! file to a destination store. Source and destination differ because level 0
//! is read from the local copy and every other level from the replica.
//!
//! Each input is read through one stream (one GET on S3, as Go's compactor opens each
//! input once), in bounded chunks, through its own decoder (the shared `LtxRead`, which ends
//! a file at its first short chunk); the pages of all inputs are merged in ascending page
//! order and the newest input holding a page wins. A page above the output's commit is
//! dropped, and the lock page never appears because [PageNo] cannot hold it. Memory is one
//! read window ([`Role::COMPACT_WINDOW`]: at most 128 KiB from staging and 1 MiB from the
//! replica, the role's [`Role::COMPACT_BUDGET`] shared out) and one page per input plus the
//! encoder's output buffer, whatever the database size: the output page index (at most 30
//! bytes a page) is the only thing that grows with it. Go's fan-in is unbounded (upstream
//! #1467); a level with more files than [MAX_INPUTS] is compacted into several files by the
//! caller.
//!
//! The output header follows ltx v0.5.3 `compactor.go`: page size, commit, max
//! TXID and timestamp come from the last input, min TXID and pre-apply checksum
//! from the first; the node id and WAL origin are dropped. The output is tracked
//! only when every input is, and then carries the last input's post-apply
//! checksum; otherwise it is untracked with no checksums, which is what Go's
//! level compactor writes (Go's compactor rejects tracked checksums, so they stay off
//! until rollback to Go is no longer needed).
//!
//! Nothing is published unless every input's decoder finished with
//! [lsr_ltx::Verified] and every checksum link held. Headers are all read and
//! checked before the upload begins. On any error the upload is aborted; a
//! failed abort never replaces the original error. A commit that fails after
//! the object became visible is reported as [CompactError::Dest]: the caller
//! lists before it trusts the destination. Exception: the output's commit is
//! checked against the bytes written (`crate::publish`), so a `Dest` error
//! holding `Corrupt { cause: CommitSizeMismatch { .. } }` means the store
//! acknowledged a short object. It is left under its key (`removed: false`):
//! the caller must not trust a listing of the output key, and removes it under
//! a reason of its own.
//!
//! A page whose newest copy sits in an input that a later input shrank below
//! was not written by SQLite, which writes every page it grows into. Go's
//! merge and an in-order apply disagree on such a chain, so it is refused
//! ([InputFault::PageSurvivesShrink]) and the inputs are left alone. The same
//! goes for a regrow that skips a page above an earlier shrink and is held by
//! no later input ([InputFault::PageNotRewritten]): a merge would show the
//! base's copy where an in-order apply shows zeros.
//!
//! The output level must be above every input's level
//! ([InputsError::LevelNotAbove]), checked before any store call.
//!
//! [`Compacting`] is the same merge kept between the engine's ticks: each slice reads a tick's
//! bytes of its inputs, at most one window past them, the opening counted, and hands the destination at most a tick's bytes of output
//! (`docs/decisions/D259.md`). A store that can hold a read open without borrowing itself
//! ([`ObjectStore::hold_stream`]) keeps each input's one stream across slices; any other has a
//! stream opened for each slice, at the offset the last one reached.

use std::convert::Infallible;
use std::num::NonZeroU64;

use lsr_ltx::{
    DbChecksum, DbPages, DecodeError, EncodeError, Encoder, Event, Header, HeaderFields, PageNo,
    PageSize, Trailer, TxidRange, Verified,
};
use thiserror::Error;

use crate::fault::role::{Replica, Role, SMALLEST_WINDOW, Staging};
use crate::fault::{BugSite, Fault};
use crate::layout::{FileInfo, FileKey, Level};
use crate::ltx_read::{BrokenLink, LinkEnd, LtxRead, Next, ReadFault, check_link};
use crate::publish::{Handoff, NotPublished, Open, Parts, Target, ToLocal, ToReplica, Writer};
use crate::store::{ObjectStore, ReadLen, ReadStream, Rest, StoreError, Upload, WriteMode};
use crate::sync::Outbound;
use crate::witness_record::log::Witness;
use crate::witness_record::{self, Version};

#[cfg(test)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "test fixtures do index and size arithmetic on small bounded values"
)]
mod tests;

/// Most input files one compaction takes: the staging directory's 4 MiB budget, the smaller
/// role's, in windows of the smallest size a read takes (32 KiB), so a merge of any allowed
/// fan-in reads within its role's budget. A 60 second level-1 window of one file a second
/// merges as one file, as Go merges every file the level below holds; Go's fan-in has no
/// bound at all (upstream #1467), this one is the memory (`docs/decisions/D295.md`).
pub const MAX_INPUTS: usize = 128;

/// The most bytes asked of a replica per read of an input ([`Role::COMPACT_WINDOW`] says what
/// a staged one gets; [`Role::COMPACT_BUDGET`] shares the total out).
const CHUNK_BYTES: u32 = 1024 * 1024;

/// The size at which buffered output is handed to the upload. The buffer is kept for the
/// whole file (emptied, never replaced), so a small one is all the output ever holds.
const FLUSH_BYTES: usize = 256 * 1024;

// `ReadLen::or_chunk` falls back to 1 MiB for a size it refuses, which would
// silently change the memory per file this constant states.
const _: () = assert!(CHUNK_BYTES >= 1 && CHUNK_BYTES <= ReadLen::MAX_RAW);

/// Why a set of files is not a valid compaction input.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum InputsError {
    /// No files.
    #[error("no input files")]
    Empty,
    /// More files than [MAX_INPUTS].
    #[error("{found} input files, at most {MAX_INPUTS}")]
    TooMany {
        /// How many were given.
        found: usize,
    },
    /// A file does not start at the transaction after the previous one ends.
    #[error("{next} does not start right after {after}")]
    NotContiguous {
        /// The earlier file.
        after: FileKey,
        /// The file that does not follow it.
        next: FileKey,
    },
    /// The output level is not above an input's level, so the output could
    /// take the input's own key and "delete the inputs" would delete it. The
    /// rule is about levels, not about whether source and destination differ.
    #[error("output level {output} is not above the level of {input}")]
    LevelNotAbove {
        /// The requested output level.
        output: Level,
        /// An input at or above it.
        input: FileKey,
    },
}

/// Files to compact: 1 to [MAX_INPUTS], ascending, each starting at the
/// transaction right after the previous one ends. Stricter than Go's
/// `IsContiguous`, which lets inputs overlap.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct CompactionInputs {
    files: Vec<FileInfo>,
    first: FileInfo,
    range: TxidRange,
}

impl CompactionInputs {
    /// Checks the set.
    ///
    /// # Errors
    /// [InputsError] naming the first violation.
    pub fn new(files: Vec<FileInfo>) -> Result<Self, InputsError> {
        let (Some(first), Some(last)) = (files.first(), files.last()) else {
            return Err(InputsError::Empty);
        };
        if files.len() > MAX_INPUTS {
            return Err(InputsError::TooMany { found: files.len() });
        }
        for pair in files.windows(2) {
            if let [before, after] = pair
                && before.key.range().max().next() != Some(after.key.range().min())
            {
                return Err(InputsError::NotContiguous {
                    after: before.key,
                    next: after.key,
                });
            }
        }
        let (first, last) = (*first, *last);
        let range = TxidRange::new(first.key.range().min(), last.key.range().max()).ok_or(
            InputsError::NotContiguous {
                after: first.key,
                next: last.key,
            },
        )?;
        Ok(Self {
            first,
            files,
            range,
        })
    }

    /// The transactions the output will cover.
    #[must_use]
    pub const fn range(&self) -> TxidRange {
        self.range
    }

    /// An input whose level is not below `output`, if any.
    fn level_not_below(&self, output: Level) -> Option<FileKey> {
        self.files
            .iter()
            .map(|info| info.key)
            .find(|key| key.level() >= output)
    }

    /// The inputs, oldest first.
    #[must_use]
    pub fn files(&self) -> &[FileInfo] {
        &self.files
    }
}

/// Why an input file cannot be merged.
#[derive(Debug, Error)]
pub enum InputFault {
    /// The bytes are not a valid LTX file: truncated, corrupt, or followed by
    /// more bytes.
    #[error("decode: {0}")]
    Decode(#[from] DecodeError),
    /// The header's transaction range is not the one in the file's name.
    #[error("header covers {header}, not the range in its name")]
    RangeMismatch {
        /// What the header says.
        header: TxidRange,
    },
    /// A later input has a different page size from the first.
    #[error("page size {found:?} where the inputs began with {expected:?}")]
    PageSizeChanged {
        /// The first input's page size.
        expected: PageSize,
        /// This input's.
        found: PageSize,
    },
    /// A tracked input does not start from the database state the previous
    /// tracked input ended in.
    #[error("pre-apply checksum {found} but the previous input ended at {expected}")]
    ChecksumChain {
        /// The previous input's post-apply checksum.
        expected: DbChecksum,
        /// This input's pre-apply checksum.
        found: DbChecksum,
    },
    /// The page's newest copy is in this input but a later input shrank the
    /// database below it and never rewrote it, which SQLite cannot produce.
    #[error("page {} survives a shrink below it", pgno.get())]
    PageSurvivesShrink {
        /// The page.
        pgno: PageNo,
    },
    /// This input shrank the database below the page, a later input grew it
    /// back over the page, and no input after the shrink holds the page. An
    /// in-order apply leaves it zero while a merge would leave whatever the
    /// base held, and a zero page is never invented here.
    #[error("page {} is regrown over without being rewritten", pgno.get())]
    PageNotRewritten {
        /// The first such page.
        pgno: PageNo,
    },
}

/// Why a compaction failed. The destination holds no new file unless the
/// commit itself failed after publishing, which is a [Self::Dest] error to be
/// settled by listing.
#[derive(Debug, Error)]
pub enum CompactError {
    /// An input vanished (retention or a rival compactor got there first): the
    /// caller plans again. Never retried here.
    #[error("input {key} vanished")]
    InputVanished {
        /// The missing input.
        key: FileKey,
    },
    /// A level-0 input this process put is listed at another length than its put was
    /// acknowledged at: another writer put over it, and its bytes are not this engine's to
    /// compact (`docs/decisions/D321.md`).
    #[error("input {key} was replaced by another writer: put at {put} bytes, listed at {listed}")]
    InputReplaced {
        /// The replaced input.
        key: FileKey,
        /// The length this process's put was acknowledged at.
        put: u64,
        /// The length the listing shows.
        listed: u64,
    },
    /// Reading an input failed in some other way.
    #[error("reading an input: {0}")]
    Source(#[source] StoreError),
    /// Reading an input's local staged copy failed (level 1 reads level 0 from staging when
    /// its copies are the replica's). A staging error, never the replica's: a refused local
    /// read is the directory's permissions, a full local disk is a full disk.
    #[error("reading an input's local copy: {0}")]
    Local(#[source] StoreError),
    /// The inputs and the output level do not go together.
    #[error("{0}")]
    Inputs(#[from] InputsError),
    /// Writing the output failed.
    #[error("writing the output: {0}")]
    Dest(#[source] StoreError),
    /// An input is unusable.
    #[error("{key}: {fault}")]
    Input {
        /// The input.
        key: FileKey,
        /// What is wrong with it.
        fault: InputFault,
    },
    /// The merge produced something the strict encoder refuses, such as a
    /// snapshot with a missing page.
    #[error("encoding the output: {0}")]
    Encode(#[source] EncodeError),
    /// Level 9 holds snapshots, and the first input does not start at
    /// transaction 1.
    #[error("{first} is not a snapshot, so it cannot be compacted into the snapshot level")]
    SnapshotLevel {
        /// The first input.
        first: FileKey,
    },
    /// No witness of the output could be made durable in the witness record, so nothing was
    /// sent.
    #[error("the output's witness was not written: {0:?}")]
    Unwitnessed(Fault),
    /// A condition the compactor rules out was met: the fault [`BugSite::hit`] made.
    #[error("a compactor invariant failed: {0:?}")]
    Bug(Fault),
}

/// A published compaction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Compacted {
    info: FileInfo,
    header: Header,
    trailer: Trailer,
    pages: u32,
    bytes_read: u64,
    peak_buffered: usize,
}

impl Compacted {
    const fn of(
        (header, pages, merge): (Header, u32, &Merge),
        info: FileInfo,
        trailer: Trailer,
    ) -> Self {
        Self {
            info,
            header,
            trailer,
            pages,
            bytes_read: merge.bytes_read,
            peak_buffered: merge.peak,
        }
    }

    /// The file the store now holds.
    #[must_use]
    pub const fn info(&self) -> FileInfo {
        self.info
    }

    /// The output's header.
    #[must_use]
    pub const fn header(&self) -> &Header {
        &self.header
    }

    /// The output's trailer.
    #[must_use]
    pub const fn trailer(&self) -> &Trailer {
        &self.trailer
    }

    /// Pages in the output.
    #[must_use]
    pub const fn pages(&self) -> u32 {
        self.pages
    }

    /// Bytes read from the source.
    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// The most bytes held at once: read chunks, pages and buffered output.
    #[must_use]
    pub const fn peak_buffered(&self) -> usize {
        self.peak_buffered
    }
}

/// The two sizes that bound memory; the engine takes the read size from the source's
/// role and the flush size from [CHUNK_BYTES], a test shrinks them to show the bound
/// scales with them.
#[derive(Clone, Copy, Debug)]
struct Budget {
    chunk: ReadLen,
    flush: usize,
}

impl Budget {
    /// The window the `source`'s role reads each of `inputs` inputs in, and the standard
    /// flush: the role's budget shared out, within the role's bounds.
    fn reading<S: Role>(inputs: usize) -> Self {
        let most = S::COMPACT_WINDOW.get();
        let share = S::COMPACT_BUDGET
            .checked_div(u64::try_from(inputs).unwrap_or(u64::MAX))
            .unwrap_or(most);
        let window = share.clamp(SMALLEST_WINDOW.get().min(most), most);
        Self {
            chunk: u32::try_from(window)
                .ok()
                .and_then(ReadLen::new)
                .unwrap_or(S::COMPACT_WINDOW),
            flush: FLUSH_BYTES,
        }
    }
}

/// The stream one call opened for an input whose store holds none ([`Reader`]): dropped when
/// the call ends, so a store that cannot hold one is read through one stream a slice.
type Slot<'s> = Option<Box<dyn ReadStream + 's>>;

/// One [`Slot`] per input, in input order.
type Slots<'s> = Vec<Slot<'s>>;

/// What one decoder step found.
enum Step {
    Header(Header),
    Page(PageNo),
    End(Verified),
    /// The slice has read its bytes and the input needs more.
    Spent,
}

/// What a merge's inputs hold next.
enum Merged {
    /// The lowest page, and the newest input holding it.
    Page(PageNo, usize),
    /// Every input ended, verified.
    End,
    /// The slice has read its bytes before every input had its next page.
    Spent,
}

/// One input's bytes: one stream from the source (a single GET on a store that bills by
/// request, as Go's compactor opens each input once), its pieces pushed through one decoder.
/// The stream borrows nothing ([`ObjectStore::hold_stream`]), so the read goes on in the
/// compaction's next slice; a store with none to hold is read where the read stands at each step.
struct Reader {
    read: LtxRead,
    held: Option<Box<dyn ReadStream>>,
    /// The source role's error for a failed read.
    store_fault: fn(StoreError) -> CompactError,
}

impl Reader {
    /// Nothing is read yet: a store with a file to hold has it open, and one that bills by
    /// request makes its request at the first step.
    async fn new<S: Role>(source: &S, key: FileKey, chunk: ReadLen) -> Result<Self, CompactError> {
        let held = source.hold_stream(key, 0).await;
        let store_fault = S::compact_input;
        Ok(Self {
            read: LtxRead::new(key, chunk),
            held: held.map_err(|err| read_fault(err, store_fault))?,
            store_fault,
        })
    }

    const fn key(&self) -> FileKey {
        self.read.key()
    }

    fn fault(&self, fault: InputFault) -> CompactError {
        CompactError::Input {
            key: self.key(),
            fault,
        }
    }

    /// Advances to the next header, page or verified end, copying a page's
    /// bytes into `page`. Bytes read are added to `bytes_read` as they arrive; no read begins
    /// once it holds `read_until`.
    async fn step<'s, S: ObjectStore>(
        &mut self,
        (source, slot): (&'s S, &mut Slot<'s>),
        (bytes_read, read_until): (&mut u64, u64),
        page: &mut Vec<u8>,
    ) -> Result<Step, CompactError> {
        let before = self.read.bytes_read();
        let stream: &mut (dyn ReadStream + '_) = match self.held.as_mut() {
            Some(held) => &mut **held,
            None => &mut **slot.get_or_insert_with(|| source.read_stream(self.read.key(), before)),
        };
        let until = before.saturating_add(read_until.saturating_sub(*bytes_read));
        let next = self
            .read
            .next(stream, until, |event| {
                Ok::<_, Infallible>(match event {
                    Event::Header(header) => Step::Header(header),
                    Event::Page(found) => {
                        page.clear();
                        page.extend_from_slice(found.data());
                        Step::Page(found.pgno())
                    }
                })
            })
            .await;
        let read = self.read.bytes_read().saturating_sub(before);
        *bytes_read = bytes_read.saturating_add(read);
        match next {
            Ok(Next::Event(step)) => Ok(step),
            Ok(Next::End(verified)) => Ok(Step::End(verified)),
            Ok(Next::Stopped) => Ok(Step::Spent),
            Err(ReadFault::Store(err)) => Err(read_fault(err, self.store_fault)),
            Err(ReadFault::Decode(err)) => Err(self.fault(InputFault::Decode(err))),
            Err(ReadFault::Rejected(never)) => match never {},
        }
    }

    fn held(&self) -> usize {
        self.read.held()
    }

    /// Chunks asked of the store so far, whether or not bytes came back.
    const fn asks(&self) -> u64 {
        self.read.asks()
    }
}

/// One input with its header read and its next page, if any, waiting.
struct Input {
    reader: Reader,
    header: Header,
    page: Vec<u8>,
    head: Option<PageNo>,
    verified: Option<Verified>,
}

impl Input {
    fn key(&self) -> FileKey {
        self.reader.key()
    }

    /// Reads the header, whole: it is shorter than any window. A decoder that yields anything else first has
    /// skipped it, which no valid decoder does; it is reported as poisoned.
    async fn open<'s, S: ObjectStore>(
        (source, slot): (&'s S, &mut Slot<'s>),
        mut reader: Reader,
        bytes_read: &mut u64,
    ) -> Result<Self, CompactError> {
        let mut page = Vec::new();
        let read = (bytes_read, u64::MAX);
        match reader.step((source, slot), read, &mut page).await? {
            Step::Header(header) => Ok(Self {
                reader,
                header,
                page,
                head: None,
                verified: None,
            }),
            Step::Page(_) | Step::End(_) | Step::Spent => {
                Err(reader.fault(InputFault::Decode(DecodeError::Poisoned)))
            }
        }
    }

    /// Whether the input has its next page or its end: not once the slice's bytes are read.
    async fn fill<'s, S: ObjectStore>(
        &mut self,
        read: (&'s S, &mut Slot<'s>),
        bytes: (&mut u64, u64),
    ) -> Result<bool, CompactError> {
        if self.head.is_some() || self.verified.is_some() {
            return Ok(true);
        }
        match self.reader.step(read, bytes, &mut self.page).await? {
            Step::Spent => return Ok(false),
            Step::Page(pgno) => self.head = Some(pgno),
            Step::End(verified) => self.verified = Some(verified),
            Step::Header(_) => {
                return Err(self.reader.fault(InputFault::Decode(DecodeError::Poisoned)));
            }
        }
        Ok(true)
    }

    fn held(&self) -> usize {
        self.reader.held().saturating_add(self.page.len())
    }
}

/// A merge whose inputs are still being opened: their headers are read in order, over as many
/// slices as their first windows take.
struct Opening {
    level: Level,
    range: TxidRange,
    budget: Budget,
    waiting: std::vec::IntoIter<Reader>,
    opened: Vec<Input>,
    bytes_read: u64,
    peak: usize,
}

impl Opening {
    /// Opens inputs until `read_until` bytes were read in all, checking each header. Whether
    /// every one is open.
    async fn read<'s, S: ObjectStore>(
        &mut self,
        (source, slots): (&'s S, &mut Slots<'s>),
        read_until: u64,
    ) -> Result<bool, CompactError> {
        for slot in slots.iter_mut().skip(self.opened.len()) {
            if self.bytes_read >= read_until {
                break;
            }
            let Some(reader) = self.waiting.next() else {
                break;
            };
            let input = Input::open((source, slot), reader, &mut self.bytes_read).await?;
            check_range(&input)?;
            if let Some(first) = self.opened.first() {
                let (expected, found) = (first.header.page_size(), input.header.page_size());
                if expected != found {
                    return Err(input
                        .reader
                        .fault(InputFault::PageSizeChanged { expected, found }));
                }
            }
            self.opened.push(input);
            let held = self.opened.iter().map(Input::held);
            self.peak = self.peak.max(held.fold(0, usize::saturating_add));
        }
        Ok(self.waiting.len() == 0)
    }

    /// Begins the output in `dest` as `mode` says, every input being open. The inputs go to the
    /// answer.
    async fn write_to<T: Target, D: Role<Target = T>>(
        &mut self,
        dest: &D,
        mode: WriteMode,
    ) -> Result<Writing<T>, CompactError> {
        let mut opened = std::mem::take(&mut self.opened).into_iter();
        let merge = Merge {
            budget: self.budget,
            first: opened.next().ok_or(InputsError::Empty)?,
            rest: opened.collect(),
            bytes_read: self.bytes_read,
            peak: self.peak,
        };
        let header = merge.output_header(self.level, self.range)?;
        // Room for the flush size and the page that crosses it, so the buffer never grows.
        let out = Vec::with_capacity(
            self.budget
                .flush
                .saturating_add(header.page_size().bytes().saturating_mul(2)),
        );
        let encoder = Encoder::new(out, header).map_err(CompactError::Encode)?;
        let key = FileKey::new(self.level, self.range);
        let created_at = header.fields().timestamp;
        let upload = Writer::begin(dest, &key, created_at, mode, None)
            .await
            .map_err(CompactError::Dest)?
            .boxed();
        Ok(Writing {
            merge,
            header,
            buf: Outbound::new(encoder),
            trailer: None,
            upload,
            pages: 0,
            unchecked_from: 1,
            paged: false,
        })
    }
}

/// All inputs, merged lazily. The first input is held apart so "the first" and
/// "the last" exist by construction.
struct Merge {
    budget: Budget,
    first: Input,
    rest: Vec<Input>,
    bytes_read: u64,
    peak: usize,
}

impl Merge {
    fn all(&self) -> impl Iterator<Item = &Input> {
        std::iter::once(&self.first).chain(self.rest.iter())
    }

    /// Chunks asked of the store for the inputs so far.
    fn asks(&self) -> u64 {
        self.all()
            .fold(0, |sum, input| sum.saturating_add(input.reader.asks()))
    }

    fn all_mut(&mut self) -> impl Iterator<Item = &mut Input> {
        std::iter::once(&mut self.first).chain(self.rest.iter_mut())
    }

    fn last(&self) -> &Input {
        self.rest.last().unwrap_or(&self.first)
    }

    fn observe(&mut self, buffered_output: usize) {
        let held = self.all().fold(buffered_output, |sum, input| {
            sum.saturating_add(input.held())
        });
        self.peak = self.peak.max(held);
    }

    fn output_header(&self, level: Level, range: TxidRange) -> Result<Header, CompactError> {
        let (first, last) = (&self.first, self.last());
        if level.is_snapshot() && !first.header.is_snapshot() {
            return Err(CompactError::SnapshotLevel { first: first.key() });
        }
        let tracked = self.all().all(|input| input.header.tracked());
        Header::new(HeaderFields {
            tracked,
            page_size: first.header.page_size(),
            commit: last.header.commit(),
            txids: range,
            timestamp: last.header.fields().timestamp,
            pre_apply: first.header.fields().pre_apply.filter(|_| tracked),
            wal: None,
            node_id: 0,
        })
        .map_err(|err| {
            last.reader
                .fault(InputFault::Decode(DecodeError::Header(err)))
        })
    }

    /// The next page to write: the lowest page number any input holds, and the
    /// newest input holding it. Every copy of it is consumed; the winner's
    /// bytes stay in place until the next call. No read begins once `read_until` bytes were
    /// read in all; an input that has its page keeps it for the next slice.
    async fn next_page<'s, S: ObjectStore>(
        &mut self,
        (source, slots): (&'s S, &mut Slots<'s>),
        buffered_output: usize,
        read_until: u64,
    ) -> Result<Merged, CompactError> {
        let mut filled = true;
        let inputs = std::iter::once(&mut self.first).chain(self.rest.iter_mut());
        for (input, slot) in inputs.zip(slots.iter_mut()) {
            let bytes = (&mut self.bytes_read, read_until);
            filled &= input.fill((source, slot), bytes).await?;
        }
        self.observe(buffered_output);
        if !filled {
            return Ok(Merged::Spent);
        }
        let Some(pgno) = self.all().filter_map(|input| input.head).min() else {
            return Ok(Merged::End);
        };
        let mut winner = 0;
        for (at, input) in self.all_mut().enumerate() {
            if input.head == Some(pgno) {
                winner = at;
                input.head = None;
            }
        }
        Ok(Merged::Page(pgno, winner))
    }

    fn page(&self, at: usize) -> &[u8] {
        self.all().nth(at).map_or(&[], |input| &input.page)
    }

    /// SQLite writes every page it grows into, so a copy older than a later
    /// shrink below it is not a chain SQLite wrote.
    fn check_survives_shrink(&self, pgno: PageNo, winner: usize) -> Result<(), CompactError> {
        let shrunk = self
            .all()
            .skip(winner.saturating_add(1))
            .any(|later| !later.header.pages().contains(pgno));
        match self.all().nth(winner) {
            Some(input) if shrunk => {
                Err(input.reader.fault(InputFault::PageSurvivesShrink { pgno }))
            }
            Some(_) | None => Ok(()),
        }
    }

    /// Pages `lo..hi` (hi excluded, at most the output commit) were held by no
    /// input. If some input's commit is below one of them, the database
    /// shrank past it and grew back without rewriting it.
    fn check_unheld(&self, lo: u32, hi: u32) -> Result<(), CompactError> {
        let Some(shortest) = self.all().min_by_key(|input| input.header.commit()) else {
            return Ok(());
        };
        let size = self.first.header.page_size();
        match first_unrewritten(lo, hi, shortest.header.pages(), size) {
            Some(pgno) => Err(shortest.reader.fault(InputFault::PageNotRewritten { pgno })),
            None => Ok(()),
        }
    }

    /// Each input as the version its read verified to the last byte: its key, the bytes read
    /// and the file checksum its trailer held.
    fn versions(&self) -> impl Iterator<Item = Version> + '_ {
        self.all().filter_map(|input| {
            let verified = input.verified.as_ref()?;
            let len = input.reader.read.bytes_read();
            Some(Version::new(
                input.key(),
                len,
                verified.trailer().file_checksum(),
            ))
        })
    }

    /// Checks that every neighbouring pair of tracked inputs chains, once all are verified;
    /// returns the last input's verified summary.
    fn verified_chain(&self) -> Result<Verified, CompactError> {
        let mut before = &self.first;
        for after in &self.rest {
            if let Some(done) = before.verified
                && let Err(BrokenLink { expected, found }) =
                    check_link(LinkEnd::of(&done), &after.header)
            {
                return Err(after
                    .reader
                    .fault(InputFault::ChecksumChain { expected, found }));
            }
            before = after;
        }
        before.verified.ok_or_else(|| {
            before
                .reader
                .fault(InputFault::Decode(DecodeError::Poisoned))
        })
    }
}

/// The first page in `lo..hi` past the end of `shortest` (the smallest
/// database among the inputs) that a file can hold: never the lock page.
fn first_unrewritten(lo: u32, hi: u32, shortest: DbPages, size: PageSize) -> Option<PageNo> {
    let past = shortest.get().saturating_add(1);
    let pgno = PageNo::new(lo.max(past), size)
        .or_else(|| PageNo::new(lo.max(past).saturating_add(1), size))?;
    (pgno.get() < hi).then_some(pgno)
}

/// The header's range must be the one in the file's name.
fn check_range(input: &Input) -> Result<(), CompactError> {
    if input.header.txids() == input.key().range() {
        return Ok(());
    }
    Err(input.reader.fault(InputFault::RangeMismatch {
        header: input.header.txids(),
    }))
}

/// A compaction part-way to its destination: what it holds between two slices, in memory
/// only. Each input is read through its one held stream, so the output is one merge of the
/// objects held when it began, whatever the replica took meanwhile. Nothing of it is visible
/// until [`Self::commit`], and that only after every input verified: a failure, a stop or a
/// crash starts it again from its first page, and the next start clears the upload's scratch.
pub(crate) struct Compacting<T> {
    stage: Stage<T>,
    pub(crate) handoff: Handoff,
}

enum Stage<T> {
    Opening(Opening),
    Writing(Box<Writing<T>>),
}

/// A compaction with every input open and its output begun.
struct Writing<T> {
    merge: Merge,
    header: Header,
    buf: Outbound,
    trailer: Option<Trailer>,
    upload: Open<T>,
    pages: u32,
    /// The first page the regrow check has not looked at.
    unchecked_from: u32,
    paged: bool,
}

impl<T> std::fmt::Debug for Compacting<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let header = match &self.stage {
            Stage::Opening(_) => None,
            Stage::Writing(writing) => Some(&writing.header),
        };
        f.debug_struct("Compacting")
            .field("header", &header)
            .field("sent", &self.handoff.sent)
            .finish_non_exhaustive()
    }
}

impl<T: Target> Compacting<T> {
    /// Holds every input of `inputs`, in `source` as its role, for an output at `level`. Nothing
    /// is read and nothing begun: the slices do both.
    ///
    /// # Errors
    /// [`CompactError`]; nothing was written.
    pub(crate) async fn begin<S: Role>(
        source: &S,
        inputs: &CompactionInputs,
        level: Level,
    ) -> Result<Self, CompactError> {
        let budget = Budget::reading::<S>(inputs.files.len());
        Self::begin_with(source, inputs, level, budget).await
    }

    async fn begin_with<S: Role>(
        source: &S,
        inputs: &CompactionInputs,
        level: Level,
        budget: Budget,
    ) -> Result<Self, CompactError> {
        if let Some(input) = inputs.level_not_below(level) {
            return Err(InputsError::LevelNotAbove {
                output: level,
                input,
            }
            .into());
        }
        let mut waiting = Vec::with_capacity(inputs.files.len());
        for info in &inputs.files {
            waiting.push(Reader::new(source, info.key, budget.chunk).await?);
        }
        Ok(Self {
            stage: Stage::Opening(Opening {
                level,
                range: inputs.range(),
                budget,
                opened: Vec::with_capacity(waiting.len()),
                waiting: waiting.into_iter(),
                bytes_read: 0,
                peak: 0,
            }),
            handoff: Handoff::default(),
        })
    }

    /// Where its output's parts stand; an output not begun has none.
    ///
    /// # Errors
    /// [`CompactError::Dest`]: a part failed, as a slice would have found; the caller aborts.
    pub(crate) async fn parts(&mut self) -> Result<Parts, CompactError> {
        match &mut self.stage {
            Stage::Opening(_) => Ok(Parts::Settled),
            Stage::Writing(writing) => writing.upload.parts().await.map_err(CompactError::Dest),
        }
    }

    /// The mode its output was begun under; `None` while its inputs are still opening.
    pub(crate) fn begun_as(&self) -> Option<WriteMode> {
        match &self.stage {
            Stage::Opening(_) => None,
            Stage::Writing(writing) => Some(writing.upload.mode()),
        }
    }

    /// Reads the inputs on until `budget` bytes of them were read, opening them first and then
    /// beginning the output in `dest` (one window may pass it), and hands `dest` at most the
    /// next `budget` bytes of the output. The output's trailer once every byte is handed
    /// over and the upload's parts are answered: [`Self::commit`] goes next. `None`: it goes
    /// on in a later slice. `patient` waits for the upload's parts inside the call, as a
    /// whole-file write does; otherwise a slice that finds them in the way stops, and
    /// `waits` says so.
    ///
    /// The output is begun as `mode` says, the engine's guard of this slice: the inputs open
    /// over several slices, in which a store can answer that it cannot make create-only writes,
    /// and it would refuse an output that began create-only once every byte of it was sent
    /// (`docs/decisions.md` D79). An output already begun keeps the mode it began under.
    ///
    /// # Errors
    /// [`CompactError`]; the caller aborts ([`Self::abort`]).
    pub(crate) async fn slice<S: ObjectStore, D: Role<Target = T>>(
        &mut self,
        source: &S,
        dest: &D,
        budget: u64,
        patient: bool,
        mode: WriteMode,
    ) -> Result<Option<Trailer>, CompactError> {
        // A store that holds no stream is read through one for each input here.
        let mut slots = Slots::new();
        slots.resize_with(self.inputs(), || None);
        let read_until = match &mut self.stage {
            Stage::Opening(opening) => {
                let read_until = opening.bytes_read.saturating_add(budget);
                self.handoff.work();
                if !opening.read((source, &mut slots), read_until).await? {
                    return Ok(None);
                }
                self.stage = Stage::Writing(Box::new(opening.write_to(dest, mode).await?));
                read_until
            }
            Stage::Writing(writing) => writing.merge.bytes_read.saturating_add(budget),
        };
        match &mut self.stage {
            Stage::Opening(_) => Err(CompactError::Bug(BugSite::Encode.hit())),
            Stage::Writing(writing) => {
                let read = (source, &mut slots);
                let handoff = &mut self.handoff;
                writing
                    .slice(read, handoff, (budget, read_until), patient)
                    .await
            }
        }
    }

    fn inputs(&self) -> usize {
        match &self.stage {
            Stage::Opening(opening) => opening.opened.len().saturating_add(opening.waiting.len()),
            Stage::Writing(writing) => writing.merge.rest.len().saturating_add(1),
        }
    }

    /// Aborts the upload, so nothing stays as scratch.
    pub(crate) async fn abort(self) {
        match self.stage {
            Stage::Opening(_) => {}
            Stage::Writing(writing) => abort_quietly(writing.upload).await,
        }
    }
}

impl Compacting<ToLocal> {
    /// Commits the output of a tool's compaction, run outside any engine, `trailer` being
    /// what [`Self::slice`] answered.
    ///
    /// # Errors
    /// [`CompactError::Dest`].
    async fn commit(self, trailer: Trailer) -> Result<Compacted, CompactError> {
        let Stage::Writing(writing) = self.stage else {
            return Err(CompactError::Bug(BugSite::Encode.hit()));
        };
        let Writing {
            upload,
            header,
            pages,
            merge,
            ..
        } = *writing;
        let published = upload.commit().await;
        let info = published
            .map_err(|err| CompactError::Dest(err.into_error()))?
            .info();
        Ok(Compacted::of((header, pages, &merge), info, trailer))
    }
}

impl Compacting<ToReplica> {
    /// Publishes the output to the replica once a witness of it is durable, `trailer` being
    /// what [`Self::slice`] answered. Inputs read from the replica (`from_replica`) were read
    /// whole and verified, which proves each one the record holds before the output's witness
    /// is appended; once the store acknowledges the output, every pending level-0 input is
    /// proven through it.
    ///
    /// # Errors
    /// [`CompactError::Dest`]: settled by listing, as for a whole compaction;
    /// [`CompactError::Unwitnessed`]: no witness could be made durable, and nothing was sent.
    pub(crate) async fn publish(
        self,
        trailer: Trailer,
        witness: &mut Witness<'_>,
        from_replica: bool,
    ) -> Result<Compacted, CompactError> {
        let Stage::Writing(writing) = self.stage else {
            return Err(CompactError::Bug(BugSite::Encode.hit()));
        };
        let Writing {
            upload,
            header,
            pages,
            merge,
            ..
        } = *writing;
        if from_replica {
            for version in merge.versions() {
                witness.prove(witness_record::Verified::decoded(version));
            }
        }
        let info = match upload.publish(witness).await {
            Ok(published) => published.info(),
            Err(NotPublished::Store(err)) => return Err(CompactError::Dest(err.into_error())),
            Err(NotPublished::Unwritten(why)) => {
                return Err(CompactError::Unwitnessed(why.fault()));
            }
        };
        witness.merged(merge.versions());
        Ok(Compacted::of((header, pages, &merge), info, trailer))
    }
}

impl<T: Target> Writing<T> {
    async fn slice<'s, S: ObjectStore>(
        &mut self,
        (source, slots): (&'s S, &mut Slots<'s>),
        handoff: &mut Handoff,
        (budget, read_until): (u64, u64),
        patient: bool,
    ) -> Result<Option<Trailer>, CompactError> {
        // Zero once the budget is spent, as a snapshot's slice counts it (`crate::snapshot`).
        let mut left = NonZeroU64::new(budget);
        while let Some(room) = left {
            // A read that returns no bytes (at the end of an input) is a request too, so the
            // reads are counted, not the bytes they brought.
            let asked = self.merge.asks();
            self.fill((source, &mut *slots), read_until).await?;
            if self.merge.asks() != asked {
                handoff.work();
            }
            let len = self.buf.out().len();
            // Short of a flush, the slice read its share of the inputs: the trailer is written
            // once the encoder is gone.
            if self.trailer.is_none() && len < self.merge.budget.flush {
                break;
            }
            // Every pass hands over a byte, so the count down cannot stand still (checked below).
            if len == 0 {
                break;
            }
            let clear = handoff.clear(&mut self.upload, Rest::More, patient);
            if !clear.await.map_err(CompactError::Dest)? {
                return Ok(None);
            }
            let out = self.buf.out();
            let sent = handoff.send(&mut self.upload, out, room);
            left = sent.await.map_err(CompactError::Dest)?;
            // A pass hands over all that waits while room is left, else the loop spins.
            if left.is_some() && !self.buf.out().is_empty() {
                return Err(CompactError::Bug(BugSite::Encode.hit()));
            }
        }
        let Some(trailer) = self.trailer.filter(|_| self.buf.whole()) else {
            return Ok(None);
        };
        let clear = handoff.clear(&mut self.upload, Rest::None, patient);
        if !clear.await.map_err(CompactError::Dest)? {
            return Ok(None);
        }
        Ok(Some(trailer))
    }

    /// Merges and encodes until a flush's worth waits to be handed over, the tail is written,
    /// or an input needs more bytes than the `read_until` this slice reads to.
    async fn fill<'s, S: ObjectStore>(
        &mut self,
        (source, slots): (&'s S, &mut Slots<'s>),
        read_until: u64,
    ) -> Result<(), CompactError> {
        let flush = self.merge.budget.flush;
        while let Some(encoder) = self.buf.encoder()
            && encoder.writer_mut().len() < flush
        {
            if !self.paged {
                let buffered = encoder.writer_mut().len();
                let read = (source, &mut *slots);
                let (pgno, winner) = match self.merge.next_page(read, buffered, read_until).await? {
                    Merged::Page(pgno, winner) => (pgno, winner),
                    Merged::Spent => break,
                    Merged::End => {
                        self.merge.check_unheld(
                            self.unchecked_from,
                            self.header.commit().saturating_add(1),
                        )?;
                        self.paged = true;
                        continue;
                    }
                };
                if !self.header.pages().contains(pgno) {
                    continue;
                }
                self.merge.check_unheld(self.unchecked_from, pgno.get())?;
                self.unchecked_from = pgno.get().saturating_add(1);
                self.merge.check_survives_shrink(pgno, winner)?;
                encoder
                    .write_page(pgno, self.merge.page(winner))
                    .map_err(CompactError::Encode)?;
                self.pages = self.pages.saturating_add(1);
                self.merge.observe(encoder.writer_mut().len());
                continue;
            }
            // The index leaves in pieces, as the pages did, so it is never copied whole into the buffer.
            if encoder.write_index_chunk().map_err(CompactError::Encode)? {
                continue;
            }
            let last = self.merge.verified_chain()?;
            let post_apply = last
                .trailer()
                .post_apply()
                .filter(|_| self.header.tracked());
            self.trailer = self.buf.finish(post_apply).map_err(CompactError::Encode)?;
        }
        Ok(())
    }
}

/// Merges `inputs` read from `source` into one file at `level` in `dest`.
///
/// # Errors
/// [CompactError]; the destination holds no new file unless a commit failed
/// after publishing (a [CompactError::Dest]), which the caller settles by
/// listing. No retry happens here.
pub async fn compact<S: ObjectStore, D: ObjectStore>(
    source: &S,
    dest: &D,
    inputs: &CompactionInputs,
    level: Level,
) -> Result<Compacted, CompactError> {
    compact_in(
        &Replica(source),
        &Staging(dest),
        inputs,
        level,
        WriteMode::Replace,
    )
    .await
}

/// [`compact`] reading its inputs as the staged copies the engine's level-1 compaction
/// reads (the staging window), for the memory gate that runs it against a directory.
///
/// # Errors
/// As [`compact`], with a failed input read reported as [`CompactError::Local`].
#[cfg(feature = "testing")]
#[doc(hidden)]
pub async fn compact_staged<S: ObjectStore, D: ObjectStore>(
    source: &S,
    dest: &D,
    inputs: &CompactionInputs,
    level: Level,
) -> Result<Compacted, CompactError> {
    compact_in(
        &Staging(source),
        &Staging(dest),
        inputs,
        level,
        WriteMode::Replace,
    )
    .await
}

/// [`compact`] reading its inputs from `source` as its role: an input read
/// that fails is that store's error ([`Role::compact_input`]). The output is
/// written under `mode`: create-only, a key that is taken fails the commit with
/// [`StoreError::AlreadyExists`] and what it holds stands.
async fn compact_in<S: Role, D: Role<Target = ToLocal>>(
    source: &S,
    dest: &D,
    inputs: &CompactionInputs,
    level: Level,
    mode: WriteMode,
) -> Result<Compacted, CompactError> {
    let budget = Budget::reading::<S>(inputs.files.len());
    compact_with(source, dest, inputs, level, mode, budget).await
}

async fn compact_with<S: Role, D: Role<Target = ToLocal>>(
    source: &S,
    dest: &D,
    inputs: &CompactionInputs,
    level: Level,
    mode: WriteMode,
    budget: Budget,
) -> Result<Compacted, CompactError> {
    let mut job = Compacting::begin_with(source, inputs, level, budget).await?;
    // A patient slice with no limit on its bytes hands over the whole output, so one is all
    // it takes; one that stops short is a bug, never a loop that waits on it.
    let ended = job.slice(source, dest, u64::MAX, true, mode).await;
    match ended {
        Ok(Some(trailer)) => job.commit(trailer).await,
        Ok(None) => {
            job.abort().await;
            Err(CompactError::Bug(BugSite::Encode.hit()))
        }
        Err(err) => {
            job.abort().await;
            Err(err)
        }
    }
}

/// A failed read of an input: gone, or the source role's error.
fn read_fault(err: StoreError, store_fault: fn(StoreError) -> CompactError) -> CompactError {
    match err {
        StoreError::NotFound { key } => CompactError::InputVanished { key },
        err @ (StoreError::Transient { .. }
        | StoreError::Throttled { .. }
        | StoreError::Denied { .. }
        | StoreError::AlreadyExists { .. }
        | StoreError::ScratchExhausted { .. }
        | StoreError::Corrupt { .. }
        | StoreError::CreateOnlyUnsupported { .. }
        | StoreError::ObjectTooLarge { .. }
        | StoreError::RootRefused { .. }
        | StoreError::Refused { .. }) => store_fault(err),
    }
}

/// An abort that fails leaves scratch the store cleans up; the error that made
/// us abort is the one worth reporting.
async fn abort_quietly<U: Upload, T: Target>(upload: Writer<U, T>) {
    match upload.abort().await {
        Ok(()) | Err(_) => {}
    }
}
