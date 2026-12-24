//! The object-store contract: what a replica backend must do, and how it may fail.
//!
//! Every backend (directory, S3, the in-memory model) implements
//! [`ObjectStore`]; the restore and sync code sees only this trait. The shared
//! suite in `conformance` pins the behaviour all of them must have.
//!
//! The rules a caller can lean on:
//! - A listing is ascending by key and paged. A page that cannot be produced
//!   is an error, never a shorter listing.
//! - A read returns at most the bytes asked for and is short only at the end of
//!   the object.
//! - An upload is invisible until `commit` is called and whole afterwards.
//!   Dropping an [`Upload`] does no I/O and publishes nothing; the store may be
//!   left holding scratch data that no listing or read can see.
//! - An upload begun with [`WriteMode::New`] publishes only into a free key:
//!   a commit that finds an object there fails with
//!   [`StoreError::AlreadyExists`] and leaves that object as it was. The
//!   bucket, not a listing, then says the key is taken, so a stale listing
//!   cannot hide it. A store that cannot make the check (an S3 provider
//!   without conditional writes) fails the commit with
//!   [`StoreError::CreateOnlyUnsupported`] and publishes nothing; it never
//!   replaces in its place (`docs/decisions.md` D79).
//! - When `commit` returns an error the object may or may not be visible: a
//!   response can be lost after the write landed, on S3 as on a disk whose
//!   directory sync failed after the rename. The caller's only safe move is to
//!   list again and trust the listing.
//! - Retrying is the caller's decision, made from the [`StoreError`] variant.
//! - Every method returns within a deadline the implementation enforces, failing as
//!   `Transient`; core holds no timer.
//! - The batch methods (`list_many`, `created_at_many`) answer
//!   each item exactly as the single method would, one result per item in
//!   order. Their defaults call the single method item by item, so a store
//!   that is not concurrent (the simulator's, a directory) needs nothing.
//!   [`ObjectStore::batch_width`] says how many items of a [`BatchKind`] a
//!   store runs at once (a store may allow more HEADs than listings);
//!   callers size their batches by it, so at width one nothing is fetched
//!   ahead of need and the call sequence is the one sequential code makes.

use std::fmt;
use std::future::Future;
use std::io;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::time::Duration;

use lsr_ltx::{Timestamp, TxidRange};
use thiserror::Error;

use crate::layout::{CreatedAt, FileInfo, FileKey, Level, cmp_range, file_name, is_scratch_name};

/// How many entries one listing page may hold: 1 to 1000, S3's own cap, so
/// every backend can return exactly the page asked for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PageLimit(NonZeroU16);

impl PageLimit {
    /// The largest page.
    pub const MAX_RAW: u16 = 1000;
    /// The largest page as a limit; equals [`Self::MAX_RAW`].
    pub const MAX: Self = Self(NonZeroU16::MIN.saturating_add(999));

    /// A page of one entry.
    pub const ONE: Self = Self(NonZeroU16::MIN);

    /// Returns `None` for zero or above [`Self::MAX_RAW`].
    #[must_use]
    pub const fn new(raw: u16) -> Option<Self> {
        match NonZeroU16::new(raw) {
            Some(n) if n.get() <= Self::MAX_RAW => Some(Self(n)),
            Some(_) | None => None,
        }
    }

    /// The limit as a count.
    #[must_use]
    pub fn get(self) -> usize {
        usize::from(self.0.get())
    }
}

/// How many bytes one read may ask for: 1 to 16 MiB. The bound is what keeps
/// a read's memory independent of the object's size.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReadLen(NonZeroU32);

impl ReadLen {
    /// The largest read.
    pub const MAX_RAW: u32 = 16_777_216;

    /// One mebibyte: the chunk a file is read in when nothing calls for
    /// another size.
    pub const CHUNK: Self = Self(NonZeroU32::MIN.saturating_add(1_048_575));

    /// Returns `None` for zero or above [`Self::MAX_RAW`].
    #[must_use]
    pub const fn new(raw: u32) -> Option<Self> {
        match NonZeroU32::new(raw) {
            Some(n) if n.get() <= Self::MAX_RAW => Some(Self(n)),
            Some(_) | None => None,
        }
    }

    /// `raw` as a length, or [`Self::CHUNK`] when it is not one. For a
    /// module's own constant, so that no call site has a failure to handle.
    #[must_use]
    pub const fn or_chunk(raw: u32) -> Self {
        match Self::new(raw) {
            Some(len) => len,
            None => Self::CHUNK,
        }
    }

    /// The length as a byte count.
    #[must_use]
    pub fn get(self) -> u64 {
        u64::from(self.0.get())
    }
}

/// One page of a listing.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Listing {
    /// The page's files, ascending by key, at most the limit.
    pub files: Vec<FileInfo>,
    /// The cursor for the next page: `Some` exactly when at least one more key
    /// follows, so a caller never fetches an empty trailing page.
    pub next: Option<TxidRange>,
    /// Names in the level that are not LTX keys and sort within this page's
    /// span (after the cursor, up to the page's last name; to the end on the
    /// final page). Summed over a full paging, every unrecognized name counts once.
    pub skipped: usize,
}

impl Listing {
    /// A listing of an empty or absent level.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            files: Vec::new(),
            next: None,
            skipped: 0,
        }
    }
}

/// Cuts one page out of everything a level holds.
///
/// Stores that can enumerate a whole level (a directory, a map) call this so
/// the paging and unrecognized-name rules live in one place. Unrecognized names are
/// ordered against key names byte-wise, which is key order because the
/// transaction ids are fixed-width. A scratch name ([`is_scratch_name`]) in
/// `unrecognized` is dropped: it is not unrecognized.
#[must_use]
pub fn build_listing(
    mut files: Vec<FileInfo>,
    unrecognized: &[String],
    after: Option<TxidRange>,
    limit: PageLimit,
) -> Listing {
    files.sort_by_key(|info| info.key);
    if let Some(cursor) = after {
        files.retain(|info| cmp_range(info.key.range(), cursor).is_gt());
    }
    let more = files.len() > limit.get();
    files.truncate(limit.get());
    let next = more
        .then(|| files.last().map(|info| info.key.range()))
        .flatten();
    let lower = after.map(file_name);
    let upper = next.map(file_name);
    let skipped = unrecognized
        .iter()
        .filter(|name| !is_scratch_name(name))
        .filter(|name| on_page(name, lower.as_deref(), upper.as_deref()))
        .count();
    Listing {
        files,
        next,
        skipped,
    }
}

/// Whether an unrecognized name falls on the page after the cursor `lower` up to
/// and including its last key `upper`. Such a name never equals a key name, so
/// the bound at `lower` could as well be inclusive.
fn on_page(name: &str, lower: Option<&str>, upper: Option<&str>) -> bool {
    lower.is_none_or(|low| name > low) && upper.is_none_or(|high| name <= high)
}

/// Whether an upload may replace an object already under its key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WriteMode {
    /// The key must be free when the commit lands; otherwise the commit fails
    /// with [`StoreError::AlreadyExists`] and changes nothing (S3's
    /// `If-None-Match: *`).
    New,
    /// The commit replaces whatever the key holds, as Go's writes do.
    Replace,
}

/// The operation a [`StoreError`] interrupted.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StoreOp {
    /// Listing a level.
    List,
    /// Reading a range of an object.
    Read,
    /// Beginning, writing, committing or aborting an upload.
    Upload,
    /// Deleting objects.
    Delete,
}

impl fmt::Display for StoreOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::List => "list",
            Self::Read => "read",
            Self::Upload => "upload",
            Self::Delete => "delete",
        })
    }
}

/// Why an object cannot be used as stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum CorruptCause {
    /// The name exists but is not a regular file.
    #[error("not a regular file")]
    NotARegularFile,
    /// The object's timestamp is outside what a header can hold.
    #[error("timestamp out of range")]
    TimestampOutOfRange,
    /// The store acknowledged a commit of a different size than was written.
    #[error("committed {stored} bytes after {wrote} were written ({})", if *removed { "object removed" } else { "object NOT removed" })]
    CommitSizeMismatch {
        /// Bytes the caller wrote.
        wrote: u64,
        /// Bytes the store reports holding.
        stored: u64,
        /// Whether nothing was left under the key, as when a directory store refuses
        /// its scratch file before the rename. An engine commit (`publish.rs`) deletes
        /// nothing, so its answer is `false`. The caller must not trust a listing of
        /// this key on `false`.
        removed: bool,
    },
    /// The store acknowledged bytes whose digest is not the one sent. `None`
    /// is a single PUT.
    #[error("{} stored with a different checksum than was sent", match part { Some(n) => format!("part {}", n.get()), None => "object".to_owned() })]
    ChecksumMismatch {
        /// The part, for a multipart upload.
        part: Option<PartNumber>,
    },
    /// The store published the object and answered that it joined another number of parts
    /// than were sent. Unlike [`Self::ChecksumMismatch`], the key holds this commit's object.
    #[error("object published as another number of parts than the {sent} sent")]
    PartCountMismatch {
        /// How many parts were sent.
        sent: usize,
    },
    /// The `litestream-timestamp` metadata is present but does not parse.
    #[error("unparseable timestamp metadata")]
    BadCreatedAt,
}

/// Where an S3 bucket used whole may keep its replica (`docs/decisions/D383.md`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RootLayout {
    /// `/0000/`: Go before v0.5.19, for a bucket named with a slash after it.
    Slash,
    /// `0000/`: Go v0.5.19 and later, and earlier Go on MinIO, which drops the slash.
    Clean,
    /// `./0000/`: Go before v0.5.19, for `s3://bucket` with no slash. No object path under it can be
    /// requested, so a replica here is never read or written.
    Dot,
}

impl RootLayout {
    /// What every level folder's name follows.
    #[must_use]
    pub const fn dir(self) -> &'static str {
        match self {
            Self::Slash => "/",
            Self::Clean => "",
            Self::Dot => "./",
        }
    }
}

impl fmt::Display for RootLayout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}0000/", self.dir())
    }
}

/// Why an S3 bucket used whole cannot be read or written. No object is corrupt: the replica is
/// somewhere the store cannot use, or it cannot tell which one to use. Nothing is read or
/// written until a person acts. Only the refused combinations have a variant.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RootRefusal {
    /// A replica under `./0000/` alone.
    Dot,
    /// Replicas under `/0000/` and `0000/`.
    SlashAndClean,
    /// Replicas under `/0000/` and `./0000/`.
    SlashAndDot,
    /// Replicas under `0000/` and `./0000/`.
    CleanAndDot,
    /// Replicas under all three.
    All,
    /// More unrelated objects in a level folder of this layout than a look reads, so whether a
    /// replica is there is unknown. A guess could start a second replica.
    Undecided(RootLayout),
    /// No replica, and a server that takes no name with a `.` in it, as MinIO: it would store
    /// `/0000/<file>` as `0000/<file>` (`docs/decisions/D384.md`).
    DropsSlash,
}

impl RootRefusal {
    /// The layouts a replica was found under; none when undecided or when there is none.
    #[must_use]
    pub const fn found(self) -> &'static [RootLayout] {
        use RootLayout::{Clean, Dot, Slash};
        match self {
            Self::Dot => &[Dot],
            Self::SlashAndClean => &[Slash, Clean],
            Self::SlashAndDot => &[Slash, Dot],
            Self::CleanAndDot => &[Clean, Dot],
            Self::All => &[Slash, Clean, Dot],
            Self::Undecided(_) | Self::DropsSlash => &[],
        }
    }
}

impl fmt::Display for RootRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dot => f.write_str(
                "the bucket holds a replica in ./0000/, which litestream-rs cannot read or write. Keep using Go Litestream for it, or stop Go and move its objects to a named path (./0000/ to path/0000/, and every other level folder the same way) and use s3://bucket/path. If you do not need that replica, delete the `.` folder. To start a new replica and leave this one alone, use a named path",
            ),
            Self::SlashAndClean | Self::SlashAndDot | Self::CleanAndDot | Self::All => {
                f.write_str("the bucket holds more than one replica, in ")?;
                for (n, layout) in self.found().iter().enumerate() {
                    let left = self.found().len().saturating_sub(n);
                    let next = match left {
                        1 => "",
                        2 => " and ",
                        _ => ", ",
                    };
                    write!(f, "{layout}{next}")?;
                }
                f.write_str(
                    ", and litestream-rs cannot tell which one to use. Keep using Go Litestream before v0.5.19 (v0.5.19 and later refuse this bucket too), or stop it and move the objects of the replica you need to a named path (its 0000/ folder to path/0000/, and every other level folder the same way) and use s3://bucket/path, or delete the folders of the stale replica. To start a new replica and leave these alone, use a named path",
                )
            }
            Self::DropsSlash => f.write_str(
                "the bucket holds no replica, and its server works like MinIO: it would store files meant for /0000/ under 0000/, where Go Litestream cannot restore them. Nothing was written. Set a path for the replica, such as s3://bucket/path",
            ),
            Self::Undecided(layout) => write!(
                f,
                "a level folder such as {layout} holds too many unrelated objects to tell whether a replica is there. Move the unrelated objects away, or use a named path (s3://bucket/path)"
            ),
        }
    }
}

/// A multipart part number: 1 to 10000, S3's part cap.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PartNumber(NonZeroU16);

impl PartNumber {
    /// The largest part number.
    pub const MAX_RAW: u16 = 10_000;

    /// Returns `None` for zero or above [`Self::MAX_RAW`].
    #[must_use]
    pub fn new(raw: u16) -> Option<Self> {
        NonZeroU16::new(raw)
            .filter(|n| n.get() <= Self::MAX_RAW)
            .map(Self)
    }

    /// The part number as sent on the wire.
    #[must_use]
    pub fn get(self) -> u16 {
        self.0.get()
    }
}

// S3's own caps, which every backend must be able to honour: a page of at most
// 1000 keys, a read of at most 16 MiB (what keeps a read's memory flat), at most
// 10000 parts. Raising one past the provider's cap fails at build time.
const _: () = assert!(PageLimit::MAX_RAW <= 1000);
const _: () = assert!(ReadLen::MAX_RAW <= 16 * 1024 * 1024);
const _: () = assert!(PartNumber::MAX_RAW <= 10_000);

/// Everything a store can do wrong, in the classes that need different
/// handling. The store never retries; the caller picks the policy.
#[derive(Clone, PartialEq, Eq, Debug, Error)]
pub enum StoreError {
    /// Might work if tried again: a dropped connection, a busy disk, a 5xx.
    #[error("{op} failed, may succeed on retry ({kind})")]
    Transient {
        /// What was being done.
        op: StoreOp,
        /// The underlying I/O class.
        kind: io::ErrorKind,
    },
    /// The backend asked us to slow down.
    #[error("{op} throttled")]
    Throttled {
        /// What was being done.
        op: StoreOp,
        /// How long the backend asked us to wait, when it said.
        retry_after: Option<Duration>,
    },
    /// The store refuses access to the replica, or could not be reached
    /// securely: waiting alone does not fix it, a person does, and `why` says
    /// which person and what to fix.
    #[error("{op} refused: {denial}")]
    Denied {
        /// What was being done.
        op: StoreOp,
        /// What the store said, for the person who has to fix it.
        denial: Denial,
    },
    /// The object does not exist.
    #[error("object {key} not found")]
    NotFound {
        /// The key that was asked for.
        key: FileKey,
    },
    /// A [`WriteMode::New`] commit found an object under its key, so it
    /// published nothing. Only the bucket's answer; whose object it is, and
    /// whether it holds the bytes this upload sent, is the caller's to read.
    #[error("object {key} already exists")]
    AlreadyExists {
        /// The key that was taken.
        key: FileKey,
    },
    /// Every scratch name for this key is taken, so an upload cannot start.
    /// Leftovers of crashed uploads fill them; nothing removes them
    /// automatically, so an operator clears the key's scratch files.
    #[error("no free scratch name for object {key}")]
    ScratchExhausted {
        /// The key being uploaded.
        key: FileKey,
    },
    /// The object exists but its stored form is unusable.
    #[error("object is corrupt: {cause}")]
    Corrupt {
        /// The key, when the fault belongs to one object.
        key: Option<FileKey>,
        /// What is wrong.
        cause: CorruptCause,
    },
    /// An S3 bucket used whole keeps its replica where the store cannot use it, or keeps more
    /// than one. Nothing was read or written; a person must act.
    #[error("{why}")]
    RootRefused {
        /// What was found, and where.
        why: RootRefusal,
    },
    /// A [`WriteMode::New`] commit the store cannot make create-only (an S3
    /// provider that answers the condition with `NotImplemented`): nothing was
    /// published, and the key was not checked. The caller decides whether to
    /// write it as a replace (D79).
    #[error("{op} of {key}: the store cannot make a create-only write")]
    CreateOnlyUnsupported {
        /// What was being done.
        op: StoreOp,
        /// The key being written.
        key: FileKey,
    },
    /// An upload of `len` bytes that no request shape the store may use can
    /// carry (`max` is the most it can hold), refused before a byte was sent.
    /// Retrying the same file cannot help: the object is bigger than the store
    /// allows, and a person has to change what is being replicated.
    #[error("object {key} of {len} bytes is over the store's limit of {max} bytes")]
    ObjectTooLarge {
        /// The key being uploaded.
        key: FileKey,
        /// The object's size in bytes.
        len: u64,
        /// The largest object the store can hold.
        max: u64,
    },
    /// The backend refused a request that retrying cannot fix and that is not
    /// an authorization failure: a 4xx outside the mapped codes, 501, or an
    /// object too large for the store's mode.
    #[error("{op} refused by the backend (status {status})")]
    Refused {
        /// What was being done.
        op: StoreOp,
        /// The HTTP status, or the nearest equivalent for a non-HTTP store.
        status: u16,
    },
}

/// What a store said when it refused access: the provider's error code and message, bounded so
/// a hostile or chatty endpoint cannot grow a log line or a health report. One kind of refusal
/// reaches the engine whatever the code was (`docs/decisions/D611.md`); the words are the
/// operator's to read.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Denial {
    code: Option<Box<str>>,
    message: Box<str>,
}

impl Denial {
    /// The longest code kept, in characters.
    pub const MAX_CODE: usize = 64;
    /// The longest message kept, in characters.
    pub const MAX_MESSAGE: usize = 256;

    /// A refusal with the provider's `code` (when it sent one) and `message`, cut to the bounds.
    /// A code that is not a plain token (ASCII letters, digits, `_`, `.`, `-`) is dropped: it
    /// becomes a metric label, and an endpoint must not mint label values from arbitrary text.
    /// Every S3 error code is such a token.
    #[must_use]
    pub fn new(code: Option<&str>, message: &str) -> Self {
        let cut = |text: &str, max: usize| -> Box<str> { text.chars().take(max).collect() };
        let token = |code: &&str| {
            !code.is_empty()
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        };
        Self {
            code: code.filter(token).map(|code| cut(code, Self::MAX_CODE)),
            message: cut(message, Self::MAX_MESSAGE),
        }
    }

    /// A refusal that has no provider words to say: a local permission error, a failed
    /// handshake the transport named.
    #[must_use]
    pub fn said(message: &str) -> Self {
        Self::new(None, message)
    }

    /// The provider's error code (`AccessDenied`, `NoSuchBucket`), when it sent one.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// The provider's message, or what this side knows of the refusal.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for Denial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.code(), self.message()) {
            (Some(code), "") => write!(f, "{code}"),
            (Some(code), message) => write!(f, "{code}: {message}"),
            (None, "") => write!(f, "no reason given"),
            (None, message) => write!(f, "{message}"),
        }
    }
}

impl StoreError {
    /// Classifies a local I/O error. A missing file is `NotFound` only when
    /// the caller names the key it was reading.
    #[must_use]
    pub fn from_io(op: StoreOp, key: Option<FileKey>, err: &io::Error) -> Self {
        match (err.kind(), key) {
            (io::ErrorKind::NotFound, Some(key)) => Self::NotFound { key },
            (io::ErrorKind::PermissionDenied, _) => Self::Denied {
                op,
                denial: Denial::said("permission denied"),
            },
            (kind, _) => Self::Transient { op, kind },
        }
    }
}

/// One listing of a batch: the page of `level` strictly after `after`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ListAt {
    /// The level.
    pub level: Level,
    /// The cursor, as for [`ObjectStore::list`].
    pub after: Option<TxidRange>,
}

/// A listing returned a cursor at or before the one it was asked from, so
/// following it would page forever. A store that does this is broken, not busy.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
#[error("listing of level {level} returned cursor {cursor:?} that does not advance")]
pub struct ListingStalled {
    /// The level being listed.
    pub level: Level,
    /// The cursor that did not advance.
    pub cursor: TxidRange,
}

impl ListAt {
    /// The first page of `level`.
    #[must_use]
    pub const fn first(level: Level) -> Self {
        Self { level, after: None }
    }

    /// Where to ask next, given the `next` cursor of the page this item
    /// returned: `None` when the listing is complete. Every paged loop steps
    /// through this, so none can follow a cursor that fails to move forward.
    ///
    /// # Errors
    /// [`ListingStalled`] when `next` is not strictly after `self.after`.
    pub fn following(self, next: Option<TxidRange>) -> Result<Option<Self>, ListingStalled> {
        let Some(cursor) = next else { return Ok(None) };
        if self
            .after
            .is_some_and(|prev| cmp_range(cursor, prev).is_le())
        {
            return Err(ListingStalled {
                level: self.level,
                cursor,
            });
        }
        Ok(Some(Self {
            level: self.level,
            after: Some(cursor),
        }))
    }
}

/// Which batch method a width is asked for. A store limits each kind apart
/// because a backend's limits differ per kind of request.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BatchKind {
    /// [`ObjectStore::list_many`].
    Lists,
    /// [`ObjectStore::created_at_many`].
    ResolvedCreatedAt,
    /// Spans of one object read at once, each its own [`ObjectStore::read_span`]: a restore's
    /// window over a large file (`crate::restore`). One, the default, reads it as one stream.
    Spans,
}

/// The `end` of an [`ObjectStore::read_span`] that reads to the object's end.
pub const SPAN_TO_END: u64 = u64::MAX;

/// A backend holding a replica's LTX objects, keyed by [`FileKey`].
///
/// Futures are `Send` and name no runtime; a backend may complete them
/// without ever yielding.
pub trait ObjectStore: Send + Sync {
    /// The in-progress write this store hands out. It borrows nothing, so the engine can keep
    /// one between ticks ([`DynUpload`]).
    type Upload: Upload + 'static;

    /// One page of a level, ascending, strictly after `after` when given.
    fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> impl Future<Output = Result<Listing, StoreError>> + Send;

    /// Up to `len` bytes from `offset`: fewer only when the object ends first,
    /// none when `offset` is at or past the end.
    fn read(
        &self,
        key: &FileKey,
        offset: u64,
        len: ReadLen,
    ) -> impl Future<Output = Result<Vec<u8>, StoreError>> + Send;

    /// The object `key` from `offset` to its end, as one read the store keeps open and the
    /// caller takes a piece at a time ([`ReadStream`]): on S3 one GET whose body is read as it
    /// is used, so an object of any size costs one request and the memory of one piece. Nothing
    /// is asked of the store before the first [`ReadStream::next`].
    ///
    /// The default reads each piece with [`Self::read`], one request a piece: what a store
    /// whose reads cost nothing needs (memory, a directory). A store that bills by request
    /// overrides it, and a wrapper forwards it, or its reads go back to one request a piece.
    fn read_stream(&self, key: FileKey, offset: u64) -> Box<dyn ReadStream + '_> {
        Box::new(Ranged {
            store: self,
            key,
            offset,
            end: None,
        })
    }

    /// Bytes `start` to `end` (exclusive) of `key` as one stream ([`ReadStream`]), for a reader
    /// that reads up to [`BatchKind::Spans`] spans of one object side by side. Its pieces end at
    /// `end` as a [`Self::read_stream`]'s end at the object's end. A store whose
    /// [`BatchKind::Spans`] width is above one makes it one request and reads it ahead of the
    /// caller, a bounded number of pieces, so the spans download at once while the caller takes
    /// them in turn; the request may go out before the first piece is asked for. The default reads
    /// each piece with [`Self::read`]. A wrapper forwards it.
    ///
    /// An `end` of [`SPAN_TO_END`] is the rest of the object, as [`Self::read_stream`] reads it,
    /// opened ahead the same way but with one piece of read-ahead: a restore opens its next small
    /// files this way, so their round trips overlap instead of following one another (Go does
    /// the same, `restoreOpenConcurrency` in `replica.go`).
    fn read_span(&self, key: FileKey, start: u64, end: u64) -> Box<dyn ReadStream + '_> {
        Box::new(Ranged {
            store: self,
            key,
            offset: start,
            end: Some(end),
        })
    }

    /// [`Self::read_stream`] borrowing nothing, for a reader that keeps it between ticks (a
    /// compaction part-way): one read of the object however many ticks it spans. `None`: the
    /// store has nothing to hold, and the caller opens a [`Self::read_stream`] where it stands
    /// at each step, which costs what this store's reads cost. The default holds the object
    /// open ([`Self::open`]) and reads on from where the last piece ended. A store that bills
    /// by request overrides it with its one GET, and a wrapper forwards it.
    ///
    /// # Errors
    /// As [`Self::open`].
    fn hold_stream(
        &self,
        key: FileKey,
        offset: u64,
    ) -> impl Future<Output = Result<Option<Box<dyn ReadStream>>, StoreError>> + Send {
        async move {
            let held = self.open(&key).await?;
            Ok(held.map(|opened| -> Box<dyn ReadStream> { Box::new(HeldOpen { opened, offset }) }))
        }
    }

    /// Opens `key` for a caller that reads it in many reads, one after another (a send of a
    /// staged file), when this store would otherwise open the object again for each:
    /// [`Opened`]. `None`, the default, is a store with nothing to keep open, and the
    /// caller reads by range. A wrapper forwards this, or its store is read by range.
    ///
    /// # Errors
    /// As [`Self::read`] of the same key.
    fn open(
        &self,
        key: &FileKey,
    ) -> impl Future<Output = Result<Option<Box<dyn Opened>>, StoreError>> + Send {
        let _ = key;
        async { Ok(None) }
    }

    /// The stored created-at time of a listed file. `NotFound` when it is gone;
    /// `Transient { InvalidData }` when its size is no longer `file.size`
    /// (another writer replaced it). With no stored created-at time the answer is
    /// [`CreatedAt::fallback`] of the listed last-modified time.
    fn created_at(
        &self,
        file: &FileInfo,
    ) -> impl Future<Output = Result<CreatedAt, StoreError>> + Send;

    /// `read(key, 0, len)` plus the stored created-at time, in one request where the
    /// backend allows. Both come from the same object version.
    fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> impl Future<Output = Result<(Vec<u8>, CreatedAt), StoreError>> + Send;

    /// Starts writing `key` with `created_at` as its created-at time; `mode`
    /// says whether the commit may replace an object already there. Nothing is
    /// visible yet. `len` is the number of bytes the upload will write, or an
    /// upper bound on it, when the caller knows one before the first byte (a
    /// staged file being copied, or a streamed snapshot or compaction), so a
    /// store can plan its request shape and refuse an object it cannot hold
    /// before sending anything; `None` when the caller has no bound. A store
    /// treats it as a plan, never as a promise: the bytes written are what
    /// count.
    fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> impl Future<Output = Result<Self::Upload, StoreError>> + Send;

    /// [`Self::begin_sized_upload`] for an object of unknown length, which only tests have.
    #[cfg(any(test, feature = "testing"))]
    fn begin_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
    ) -> impl Future<Output = Result<Self::Upload, StoreError>> + Send {
        self.begin_sized_upload(key, created_at, mode, None)
    }

    /// Removes the keys. A key that is already gone is not an error, so a
    /// retried delete converges.
    fn delete(&self, keys: &[FileKey]) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Removes the scratch files of uploads a killed process left in this store, and says
    /// how many it removed. The engine calls it when it boots, before it reads anything:
    /// a crash loop otherwise leaves one per boot, each as large as the file it was writing.
    /// A store removes only names of its own scratch form and bounds the work of one call; one
    /// that leaves nothing behind (memory) answers 0. A wrapper forwards it. There is no
    /// default, so a new store or wrapper cannot drop it by saying nothing.
    fn remove_scratch(&self) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// How many items of a batch of `kind` this store runs at once. A caller
    /// asks for at most this many at a time, so its memory is this many
    /// responses. One, the default, means the batch methods are sequential.
    fn batch_width(&self, kind: BatchKind) -> NonZeroUsize {
        let _ = kind;
        NonZeroUsize::MIN
    }

    /// [`Self::created_at`] for each file, one result per file, in order.
    fn created_at_many(
        &self,
        files: &[FileInfo],
    ) -> impl Future<Output = Vec<Result<CreatedAt, StoreError>>> + Send {
        async move {
            let mut out = Vec::with_capacity(files.len());
            for file in files {
                out.push(self.created_at(file).await);
            }
            out
        }
    }

    /// [`Self::list`] for each item with the same `limit`, one result per
    /// item, in order.
    fn list_many(
        &self,
        pages: &[ListAt],
        limit: PageLimit,
    ) -> impl Future<Output = Vec<Result<Listing, StoreError>>> + Send {
        async move {
            let mut out = Vec::with_capacity(pages.len());
            for at in pages {
                out.push(self.list(at.level, at.after, limit).await);
            }
            out
        }
    }
}

/// One object held open for a run of reads ([`ObjectStore::open`]). It borrows nothing, so
/// a caller can keep it between ticks.
///
/// It reads the object that was opened. A file store's follows the file, not the name: a
/// file renamed over the key afterwards is not what it reads, and bytes changed in the file
/// where it lies are. Every caller verifies what it reads on the read that produced it, so
/// either is safe; which of the two files a reader ends up holding is the only difference
/// (`docs/decisions/D234.md`).
pub trait Opened: Send + fmt::Debug {
    /// The object as a listing would have shown it when it was opened.
    fn info(&self) -> FileInfo;

    /// [`ObjectStore::read`] of the opened object.
    ///
    /// # Errors
    /// As [`ObjectStore::read`].
    fn read(&mut self, offset: u64, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>>;
}

/// How many bytes a store was handed and their CRC-64: what it keeps of bytes it lets go
/// of, and what a second read of them must equal before a byte of it is used
/// ([`Again::read`]); a witness token keeps one of the staged file it vouches for
/// ([`crate::Witnessed`]). The CRC is the LTX format's polynomial on carry-less multiply
/// (`docs/decisions/D223.md`), so taking it costs the engine's first read next to nothing,
/// and two different runs of bytes of one length share it once in 2^64 by accident and
/// never when they differ in a burst of 64 bits or fewer (`docs/decisions/D233.md`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Seen {
    len: u64,
    crc: u64,
}

impl Seen {
    /// Of `bytes`.
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        let mut seeing = Seeing::new();
        seeing.add(bytes);
        seeing.seen()
    }

    /// How many bytes it is of.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether it is of no bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Verifies `bytes` against this tally, returning them as [`SeenBytes`] when they match.
    #[must_use]
    pub fn verify(&self, bytes: Vec<u8>) -> Option<SeenBytes> {
        SeenBytes::check(bytes, self)
    }
}

/// Bytes verified against a [`Seen`] on the read that produced them ([`Again::read`]).
///
/// The fields are private and [`Self::check`] is the only constructor, so a value proves its
/// bytes match [`Self::seen`] without hashing them again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeenBytes {
    bytes: Vec<u8>,
    seen: Seen,
}

impl SeenBytes {
    /// Checks that `bytes` match `was`, returning them paired with that [`Seen`].
    #[must_use]
    pub fn check(bytes: Vec<u8>, was: &Seen) -> Option<Self> {
        (Seen::of(&bytes) == *was).then_some(Self { bytes, seen: *was })
    }

    /// The [`Seen`] these bytes were verified against.
    #[must_use]
    pub const fn seen(&self) -> Seen {
        self.seen
    }

    /// The verified bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    /// The verified bytes, owned.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

/// A [`Seen`] being taken over bytes as they pass.
#[derive(Clone, Copy, Debug)]
pub struct Seeing {
    len: u64,
    crc: crc_fast::Digest,
}

impl Default for Seeing {
    fn default() -> Self {
        Self::new()
    }
}

impl Seeing {
    /// No bytes yet.
    #[must_use]
    pub fn new() -> Self {
        Self {
            len: 0,
            crc: crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64GoIso),
        }
    }

    /// Takes in the next bytes.
    pub fn add(&mut self, bytes: &[u8]) {
        self.len = self
            .len
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        self.crc.update(bytes);
    }

    /// How many bytes were taken in.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether no byte was taken in.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// What was taken in so far.
    #[must_use]
    pub fn seen(&self) -> Seen {
        Seen {
            len: self.len,
            crc: self.crc.finalize(),
        }
    }
}

/// The object an upload is being handed, to read again: what lets a store with parts keep
/// a [`Seen`] of the bytes it was given instead of the bytes, and read each part back on
/// the thread that sends it (`docs/decisions/D222.md`, `docs/decisions/D233.md`).
///
/// The source is borrowed for one call; what it opens is owned, so a part started in one
/// tick can be read in the ticks after it.
pub trait Reread: Send + Sync {
    /// A reader of the object that outlives this call: a store asks for one when a part's
    /// first byte arrives and moves it to the thread that sends the part.
    ///
    /// # Errors
    /// The source's own error when it has no reader to give. The upload it was for cannot
    /// go on: its caller fails it.
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Again>, StoreError>>;
}

/// One reader of an object being uploaded ([`Reread::open`]). It borrows nothing.
///
/// A read answers with bytes only when they are the bytes `was` was taken over, so nothing
/// read a second time is hashed or sent unverified. Offsets are offsets in the object. The
/// future completes on any executor, as a store's do.
pub trait Again: Send {
    /// The bytes of the object from `offset` that `was` was taken over when they were first
    /// handed over: as many as it counted, at most one read's worth ([`ReadLen::MAX_RAW`]).
    ///
    /// # Errors
    /// The read's own error when it fails, and an error when the bytes read are fewer or
    /// other than `was` holds. The upload they were for cannot go on: its caller fails it.
    fn read<'a>(
        &'a mut self,
        offset: u64,
        was: &'a Seen,
    ) -> BoxFuture<'a, Result<SeenBytes, StoreError>>;
}

/// Where the parts an upload has started are ([`Upload::flight`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Flight {
    /// No part is in flight and none waits to start.
    Idle,
    /// Parts are in flight, and a write of at most [`ReadLen::CHUNK`] bytes will not wait for
    /// one.
    Room,
    /// A whole part waits for a part in flight to end: a write now would wait with it.
    Full,
}

/// Whether an upload will be handed more bytes ([`Upload::flight`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Rest {
    /// More may follow.
    More,
    /// Every byte was handed over, and the caller has verified the object whole: the
    /// upload may start its last part.
    None,
}

/// One object being written. See the module docs for visibility.
pub trait Upload: Send {
    /// Appends a chunk.
    fn write(&mut self, chunk: &[u8]) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// [`Self::write`] for a caller that can produce the object's bytes again: `again` opens
    /// readers of them. A store that cuts an object into parts may then keep a [`Seen`] of
    /// what it was given in place of the bytes and read them back through a reader of its
    /// own when it sends them. The default keeps the bytes, as [`Self::write`] does, and a
    /// store with no parts needs no other.
    ///
    /// An upload is written through this method or through [`Self::write`], never both.
    fn write_from(
        &mut self,
        chunk: &[u8],
        again: &dyn Reread,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        let _ = again;
        self.write(chunk)
    }

    /// Publishes the object: under [`WriteMode::Replace`] over any object
    /// under the key, under [`WriteMode::New`] only into a free key. The object
    /// is whole and durable once this returns `Ok`. After an `Err` the object may
    /// or may not be visible (see the module docs): list again.
    fn commit(self) -> impl Future<Output = Result<FileInfo, StoreError>> + Send;

    /// Where the parts this upload has started are, for a caller that must not wait for
    /// one: it collects those that ended, starts one that waited, and returns at once. With
    /// [`Rest::None`] the caller says no byte follows, so a store with parts starts the
    /// last one and [`Self::commit`] has only to complete the object once this answers
    /// [`Flight::Idle`]. The task that asks is woken when a part ends. The default is a
    /// store that sends nothing beside its caller: always idle.
    ///
    /// # Errors
    /// The failure of a part that ended: the same error the next write would return. The
    /// upload cannot go on.
    fn flight(&mut self, rest: Rest) -> impl Future<Output = Result<Flight, StoreError>> + Send {
        let _ = rest;
        async { Ok(Flight::Idle) }
    }

    /// Discards the written bytes; a prior object under the key is untouched.
    fn abort(self) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// A boxed future that may move between threads.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One object read in order from an offset to its end ([`ObjectStore::read_stream`]).
///
/// The pieces follow each other: each starts where the one before ended. A piece is exactly
/// the length asked for unless the object ends inside it, so a short piece is the end, as for
/// [`ObjectStore::read`], and no read follows to learn it. A body cut off before the length
/// the store declared for it is an error (`Transient`), never a short piece: only the end of
/// the object is one.
pub trait ReadStream: Send {
    /// The next `len` bytes: fewer only at the end of the object, none past it.
    ///
    /// # Errors
    /// The store's error. After one the stream is spent: a caller that goes on opens another
    /// at the offset it reached.
    fn next(&mut self, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>>;
}

/// [`ObjectStore::read_stream`]'s and [`ObjectStore::read_span`]'s default: one
/// [`ObjectStore::read`] a piece, none past `end`.
pub(crate) struct Ranged<'a, S: ?Sized> {
    pub(crate) store: &'a S,
    pub(crate) key: FileKey,
    pub(crate) offset: u64,
    pub(crate) end: Option<u64>,
}

impl<S: ObjectStore + ?Sized> ReadStream for Ranged<'_, S> {
    fn next(&mut self, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            let len = match self.end {
                None => len,
                Some(end) => {
                    let left = end.saturating_sub(self.offset).min(len.get());
                    match u32::try_from(left).ok().and_then(ReadLen::new) {
                        Some(len) => len,
                        None => return Ok(Vec::new()),
                    }
                }
            };
            let bytes = self.store.read(&self.key, self.offset, len).await?;
            let read = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            self.offset = self.offset.saturating_add(read);
            Ok(bytes)
        })
    }
}

/// [`ObjectStore::hold_stream`]'s default: the object held open, read on by range.
struct HeldOpen {
    opened: Box<dyn Opened>,
    offset: u64,
}

impl ReadStream for HeldOpen {
    fn next(&mut self, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            let bytes = self.opened.read(self.offset, len).await?;
            let read = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            self.offset = self.offset.saturating_add(read);
            Ok(bytes)
        })
    }
}

/// [`Upload`] with boxed futures, so an upload of any store can be held as one type: the
/// engine keeps a file part-way sent between ticks without naming its store. Every `Upload`
/// is one, and `Box<dyn DynUpload>` is an `Upload` again.
pub trait DynUpload: Send {
    /// [`Upload::write`].
    fn write_boxed<'a>(&'a mut self, chunk: &'a [u8]) -> BoxFuture<'a, Result<(), StoreError>>;
    /// [`Upload::write_from`].
    fn write_from_boxed<'a>(
        &'a mut self,
        chunk: &'a [u8],
        again: &'a dyn Reread,
    ) -> BoxFuture<'a, Result<(), StoreError>>;
    /// [`Upload::commit`].
    fn commit_boxed(self: Box<Self>) -> BoxFuture<'static, Result<FileInfo, StoreError>>;
    /// [`Upload::flight`].
    fn flight_boxed(&mut self, rest: Rest) -> BoxFuture<'_, Result<Flight, StoreError>>;
    /// [`Upload::abort`].
    fn abort_boxed(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>>;
}

impl<U: Upload + 'static> DynUpload for U {
    fn write_boxed<'a>(&'a mut self, chunk: &'a [u8]) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.write(chunk))
    }

    fn write_from_boxed<'a>(
        &'a mut self,
        chunk: &'a [u8],
        again: &'a dyn Reread,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.write_from(chunk, again))
    }

    fn commit_boxed(self: Box<Self>) -> BoxFuture<'static, Result<FileInfo, StoreError>> {
        Box::pin((*self).commit())
    }

    fn flight_boxed(&mut self, rest: Rest) -> BoxFuture<'_, Result<Flight, StoreError>> {
        Box::pin(self.flight(rest))
    }

    fn abort_boxed(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        Box::pin((*self).abort())
    }
}

/// A type-erased upload as an [`Upload`] again. Each call names the trait object's method:
/// `Box<dyn DynUpload>` is itself a `DynUpload` through the blanket impl, and a method call
/// on the box would find that one and recurse.
impl Upload for Box<dyn DynUpload> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        let upload: &mut dyn DynUpload = &mut **self;
        upload.write_boxed(chunk).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        let upload: &mut dyn DynUpload = &mut **self;
        upload.write_from_boxed(chunk, again).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let upload: Box<dyn DynUpload> = self;
        DynUpload::commit_boxed(upload).await
    }

    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        let upload: &mut dyn DynUpload = &mut **self;
        upload.flight_boxed(rest).await
    }

    async fn abort(self) -> Result<(), StoreError> {
        let upload: Box<dyn DynUpload> = self;
        DynUpload::abort_boxed(upload).await
    }
}

/// Whether the store holds an object under `key`, by a one-byte read, for a key named
/// without a listing.
///
/// # Errors
/// The store's error for a read that fails other than as not found.
pub(crate) async fn exists<S: ObjectStore>(store: &S, key: &FileKey) -> Result<bool, StoreError> {
    match store.read(key, 0, ReadLen::or_chunk(1)).await {
        Ok(_) => Ok(true),
        Err(StoreError::NotFound { .. }) => Ok(false),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::ListedTime;
    use lsr_ltx::Txid;
    use proptest::prelude::*;

    #[test]
    fn a_denial_keeps_only_a_plain_token_as_its_code() {
        assert_eq!(
            Denial::new(Some("AccessDenied"), "no").code(),
            Some("AccessDenied")
        );
        assert_eq!(Denial::new(Some("x.y_z-1"), "no").code(), Some("x.y_z-1"));
        for odd in ["", "a b", "a\"b", "a\nb", "é", "a{b}"] {
            let denial = Denial::new(Some(odd), "the words");
            assert_eq!(denial.code(), None, "{odd:?}");
            assert_eq!(denial.message(), "the words");
        }
        let long = "A".repeat(Denial::MAX_CODE + 10);
        assert_eq!(
            Denial::new(Some(&long), "").code().map(str::len),
            Some(Denial::MAX_CODE)
        );
    }

    #[test]
    fn page_limit_max_matches_its_raw_form() {
        assert_eq!(PageLimit::new(PageLimit::MAX_RAW), Some(PageLimit::MAX));
    }

    fn range(min: u64, max: u64) -> TxidRange {
        TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap()
    }

    fn info(min: u64, max: u64) -> FileInfo {
        FileInfo {
            key: FileKey::new(Level::ZERO, range(min, max)),
            size: 1,
            listed: ListedTime::Created(CreatedAt::mtime(Timestamp::from_unix_millis(0))),
        }
    }

    /// What a store keeps of bytes it let go of counts them as they pass, says when there are
    /// none, and is the same however the bytes were cut.
    #[test]
    fn a_seen_counts_its_bytes_and_does_not_depend_on_how_they_were_cut() {
        let mut seeing = Seeing::new();
        assert_eq!((seeing.len(), seeing.is_empty()), (0, true));
        assert!(Seen::of(&[]).is_empty());
        seeing.add(b"abc");
        assert_eq!((seeing.len(), seeing.is_empty()), (3, false));
        seeing.add(b"defg");
        assert_eq!(seeing.len(), 7);
        let whole = Seen::of(b"abcdefg");
        assert_eq!(seeing.seen(), whole);
        assert_eq!((whole.len(), whole.is_empty()), (7, false));
        assert_ne!(whole, Seen::of(b"abcdefh"));
    }

    #[test]
    fn part_number_bounds() {
        assert_eq!(PartNumber::new(0), None);
        assert_eq!(PartNumber::new(10_001), None);
        assert_eq!(PartNumber::new(1).map(PartNumber::get), Some(1));
        assert_eq!(PartNumber::new(10_000).map(PartNumber::get), Some(10_000));
    }

    const DROPS_SLASH_TEXT: &str = "the bucket holds no replica, and its server works like MinIO: it would store files meant for /0000/ under 0000/, where Go Litestream cannot restore them. Nothing was written. Set a path for the replica, such as s3://bucket/path";

    /// A refused root names the folders found and the ways out, and calls no object corrupt.
    #[test]
    fn a_refused_root_names_its_folders_and_the_ways_out() {
        use RootLayout::{Clean, Dot, Slash};
        let shown = |why| StoreError::RootRefused { why }.to_string();
        for (why, folders) in [
            (RootRefusal::Dot, "in ./0000/,"),
            (RootRefusal::SlashAndClean, "in /0000/ and 0000/,"),
            (RootRefusal::SlashAndDot, "in /0000/ and ./0000/,"),
            (RootRefusal::CleanAndDot, "in 0000/ and ./0000/,"),
            (RootRefusal::All, "in /0000/, 0000/ and ./0000/,"),
        ] {
            let text = shown(why);
            for part in [
                folders,
                "Keep using Go",
                "objects",
                "elete the",
                "named path",
            ] {
                assert!(text.contains(part), "{part:?}: {text}");
            }
            assert!(!text.contains("corrupt"), "{text}");
        }
        assert_eq!(RootRefusal::All.found(), [Slash, Clean, Dot]);
        assert!(RootRefusal::DropsSlash.found().is_empty());
        assert_eq!(shown(RootRefusal::DropsSlash), DROPS_SLASH_TEXT);
        assert!(RootRefusal::Undecided(Dot).found().is_empty());
        assert!(shown(RootRefusal::Undecided(Dot)).contains("such as ./0000/ holds too many"));
    }

    #[test]
    fn new_error_displays_carry_no_header_values() {
        let part = PartNumber::new(7);
        assert_eq!(
            CorruptCause::ChecksumMismatch { part }.to_string(),
            "part 7 stored with a different checksum than was sent"
        );
        assert_eq!(
            CorruptCause::ChecksumMismatch { part: None }.to_string(),
            "object stored with a different checksum than was sent"
        );
        assert_eq!(
            CorruptCause::PartCountMismatch { sent: 2 }.to_string(),
            "object published as another number of parts than the 2 sent"
        );
        assert_eq!(
            CorruptCause::BadCreatedAt.to_string(),
            "unparseable timestamp metadata"
        );
        let refused = StoreError::Refused {
            op: StoreOp::Upload,
            status: 501,
        };
        assert_eq!(
            refused.to_string(),
            "upload refused by the backend (status 501)"
        );
    }

    #[test]
    fn bounded_types_reject_zero_and_overflow() {
        assert_eq!(PageLimit::new(0), None);
        assert_eq!(PageLimit::new(1001), None);
        assert_eq!(PageLimit::new(1000).map(PageLimit::get), Some(1000));
        assert_eq!(ReadLen::CHUNK.get(), 1 << 20);
        assert_eq!(ReadLen::or_chunk(7).get(), 7);
        assert_eq!(ReadLen::or_chunk(0), ReadLen::CHUNK);
        assert_eq!(ReadLen::or_chunk(u32::MAX), ReadLen::CHUNK);
        assert_eq!(PageLimit::ONE.get(), 1);
        assert_eq!(ReadLen::new(0), None);
        assert_eq!(ReadLen::new(16_777_217), None);
        assert_eq!(ReadLen::new(16_777_216).map(ReadLen::get), Some(16_777_216));
    }

    #[test]
    fn io_errors_classify_without_inventing_not_found() {
        let key = FileKey::new(Level::ZERO, range(1, 1));
        let missing = io::Error::from(io::ErrorKind::NotFound);
        assert_eq!(
            StoreError::from_io(StoreOp::Read, Some(key), &missing),
            StoreError::NotFound { key }
        );
        assert_eq!(
            StoreError::from_io(StoreOp::Delete, None, &missing),
            StoreError::Transient {
                op: StoreOp::Delete,
                kind: io::ErrorKind::NotFound
            }
        );
        assert_eq!(
            StoreError::from_io(
                StoreOp::List,
                None,
                &io::Error::from(io::ErrorKind::PermissionDenied)
            ),
            StoreError::Denied {
                op: StoreOp::List,
                denial: Denial::said("permission denied")
            }
        );
        assert_eq!(
            StoreError::from_io(
                StoreOp::Upload,
                None,
                &io::Error::from(io::ErrorKind::StorageFull)
            ),
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: io::ErrorKind::StorageFull
            }
        );
    }

    #[test]
    fn scratch_names_are_not_counted_as_unrecognized() {
        let unrecognized: Vec<String> = [
            "0000000000000003-0000000000000003.ltx.tmp",
            "0000000000000003-0000000000000003.ltx.1-0.tmp",
        ]
        .map(str::to_owned)
        .to_vec();
        let listing = build_listing(vec![info(1, 1)], &unrecognized, None, PageLimit::MAX);
        assert_eq!(listing.skipped, 0);
    }

    #[test]
    fn unrecognized_names_are_counted_in_the_span_they_sort_into() {
        let unrecognized: Vec<String> = ["0", "0000000000000003-0000000000000003.ltx.bak", "zz"]
            .map(str::to_owned)
            .to_vec();
        let files = vec![info(1, 1), info(5, 5)];
        let limit = PageLimit::new(1).unwrap();
        let first = build_listing(files.clone(), &unrecognized, None, limit);
        assert_eq!((first.files.len(), first.skipped), (1, 1));
        let second = build_listing(files, &unrecognized, first.next, limit);
        assert_eq!(
            (second.files.len(), second.skipped, second.next),
            (1, 2, None)
        );
    }

    proptest! {
        #[test]
        fn paging_visits_every_file_once_in_order(
            pairs in proptest::collection::btree_set((1u64..40, 0u64..5), 0..30),
            limit in 1u16..8,
        ) {
            let files: Vec<FileInfo> =
                pairs.iter().map(|&(min, len)| info(min, min.saturating_add(len))).collect();
            let limit = PageLimit::new(limit).unwrap();
            let mut seen = Vec::new();
            let mut after = None;
            for _ in 0..40 {
                let page = build_listing(files.clone(), &[], after, limit);
                prop_assert!(page.files.len() <= limit.get());
                seen.extend(page.files.iter().map(|f| f.key));
                prop_assert_eq!(page.next.is_some(), page.files.len() == limit.get() && seen.len() < files.len());
                match page.next { Some(next) => after = Some(next), None => break }
            }
            let mut want: Vec<FileKey> = files.iter().map(|f| f.key).collect();
            want.sort();
            prop_assert_eq!(seen, want);
        }
    }
}
