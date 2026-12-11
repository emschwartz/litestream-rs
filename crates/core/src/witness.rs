//! Witnessed staged files: a staged file reaches the replica only with a
//! witness bound to its bytes.
//!
//! A staging directory can be put back from a backup, or a file in it
//! replaced, and a self-consistent LTX file carries nothing that shows it is
//! old: its name, header and checksum are all as valid as they were the day it
//! was written. So the uploader trusts no name. It takes a [`Witnessed`]
//! token, held in memory and never persisted, that carries the file's key,
//! its length and its trailer's file checksum, and it compares the token with
//! the bytes it reads for the upload, on that same read (`crate::upload`). A
//! file replaced after it was witnessed, at boot or while running, is refused
//! before anything becomes visible.
//!
//! A token is minted in exactly two places, both in this crate:
//! - **Made here.** [`crate::sync`] staged the file: this process wrote those
//!   bytes, and the token comes from the encoder's own trailer.
//! - **Read at boot.** [`scan`] reads every pending staged file
//!   (above the replica's newest transaction) whole, verifies it, and mints
//!   its token from that read, as Go uploads the files it finds in its local
//!   directory (`docs/decisions/D175.md`). A file keeps the header time it was
//!   staged with, so the age of the oldest commit not yet on the replica
//!   survives a restart.
//!
//! The boot pass checks more than Go does: each file must start in the WAL
//! where the one before it ended (same salts, next offset; for the first
//! pending file, the replica's newest file), or at the first frame (a new WAL
//! generation or a snapshot). The first file that fails is
//! refused with every file after it, once the next boot's pass finds the same
//! file again: one read never condemns a file.
//!
//! That pass is the only read a boot makes of a pending file
//! (`docs/decisions/D219.md`). As the decoder yields each page, the same read
//! compares it with what the live WAL holds in the file's range (recovery then
//! judges the newest staged file from that, `crate::recover`) and records it
//! for the page checksum table (`crate::pages`). Nothing is taken from a file
//! that did not verify whole on that read. The live WAL is not the proof that
//! a file's bytes are the commits' bytes: the token is.
//!
//! A token outlives its upload in [`Sent`]: once the replica has acknowledged this
//! process's put of a file, the token says what the replica holds under that key, and the
//! level-1 compaction that reads the staged copy compares it with the token instead of
//! reading the replica's copy back (`crate::maintain`, `docs/decisions/D236.md`).

use std::collections::BTreeMap;
use std::io::{Read, Seek};

use lsr_ltx::{
    Decoder, Event, FileChecksum, Header, PageChecksum, PageNo, Timestamp, Txid, TxidRange,
};
use lsr_wal::{Salts, WalOffset};

use crate::fault::role::{Local, Role};
use crate::fault::{BugSite, Fault};
use crate::layout::{FileKey, Level};
use crate::pages::Seeding;
use crate::recover::{BootWal, Compare, NewestStagedFile, Origin, Scanned};
use crate::store::{ObjectStore, ReadLen, Seeing, Seen, StoreError};
use crate::upload::StagedPages;

/// The most tokens held for pending staged files; at about 40 bytes a token
/// the cap bounds the memory. A file staged without a token would be refused
/// at upload and replaced by a snapshot, so nothing is staged past it: the
/// engine holds its position while [`Witnesses::has_room`] says no (the WAL
/// keeps the frames), and the boot pass witnesses no more than this many.
pub(crate) const MAX_WITNESSED: usize = 4096;

const READ: ReadLen = ReadLen::CHUNK;

/// Proof that a staged file's bytes were made by this process or matched the
/// live WAL at boot: its key, its bytes (a [`Seen`]: length and CRC-64) and its
/// trailer's file checksum.
///
/// The fields are private and the constructor is this crate's, so a value
/// exists only where a witness was taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Witnessed {
    key: FileKey,
    bytes: Seen,
    checksum: FileChecksum,
    /// The file's header timestamp: when it was staged, the clock fail-stop counts the oldest
    /// pending commit from (`crate::failstop`).
    stamp: Timestamp,
}

impl Witnessed {
    /// A token for a file this process just wrote: `bytes` tallied as it
    /// wrote them, `checksum` the encoder's trailer checksum.
    pub(crate) fn made_here(
        key: FileKey,
        bytes: Seeing,
        checksum: FileChecksum,
        stamp: Timestamp,
    ) -> Self {
        Self {
            key,
            bytes: bytes.seen(),
            checksum,
            stamp,
        }
    }

    /// The file's header timestamp.
    #[must_use]
    pub const fn stamp(&self) -> Timestamp {
        self.stamp
    }

    /// The staged file's length in bytes, as it was when witnessed.
    #[must_use]
    pub(crate) const fn len(&self) -> u64 {
        self.bytes.len()
    }

    /// The staged file it vouches for.
    #[must_use]
    pub const fn key(&self) -> FileKey {
        self.key
    }

    /// Whether a file `size` bytes long whose last bytes are `trailer` ends as the file this
    /// token was minted for does: the same length, and the same file checksum, which a
    /// trailer holds in its last eight bytes and which covers the file's whole content.
    pub(crate) fn ends_as(&self, size: u64, trailer: &[u8]) -> bool {
        self.len() == size
            && trailer
                .last_chunk::<8>()
                .is_some_and(|raw| u64::from_be_bytes(*raw) == self.checksum.get())
    }

    /// Whether a read of the file that verified whole, tallied as `bytes` and
    /// ending in `checksum`, read the bytes this token was minted for.
    pub(crate) fn matches(&self, bytes: Seeing, checksum: FileChecksum) -> bool {
        self.matches_seen(bytes.seen(), checksum)
    }

    /// [`Self::matches`] for bytes already taken in whole.
    fn matches_seen(&self, bytes: Seen, checksum: FileChecksum) -> bool {
        self.bytes == bytes && self.checksum == checksum
    }

    /// A token for a staged file the boot read whole and verified.
    fn of_read(key: FileKey, file: &Decoded) -> Self {
        Self {
            key,
            bytes: file.bytes.seen(),
            checksum: file.checksum,
            stamp: file.header.fields().timestamp,
        }
    }

    /// A token for the staged file `bytes`, decoded here. Tests only: it
    /// takes no witness.
    #[cfg(test)]
    pub(crate) fn of_bytes(key: FileKey, bytes: &[u8]) -> Option<Self> {
        let mut decoder = lsr_ltx::Decoder::new();
        let mut rest = bytes;
        while !rest.is_empty() {
            let (used, _) = decoder.feed(rest).ok()?;
            rest = rest.get(used..)?;
        }
        let verified = decoder.finish().ok()?;
        Some(Self {
            key,
            bytes: Seen::of(bytes),
            checksum: verified.trailer().file_checksum(),
            stamp: verified.header().fields().timestamp,
        })
    }
}

/// The tokens of the pending staged files, by transaction. At most
/// [`MAX_WITNESSED`]; tokens at or below the replica's confirmed transaction
/// are let go, since nothing uploads those files again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Witnesses {
    by_txid: BTreeMap<Txid, Witnessed>,
}

impl Witnesses {
    /// No tokens.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            by_txid: BTreeMap::new(),
        }
    }

    /// Keeps `token`, replacing one for the same file. Every token is kept:
    /// the stagers ask [`Self::has_room`] first, so the count stays within
    /// [`MAX_WITNESSED`].
    pub fn insert(&mut self, token: Witnessed) {
        self.by_txid.insert(token.key.range().max(), token);
        debug_assert!(
            self.by_txid.len() <= MAX_WITNESSED,
            "a file was staged with no room for its token"
        );
    }

    /// Whether `files` more staged files can each get a token.
    #[must_use]
    pub fn has_room(&self, files: usize) -> bool {
        self.by_txid.len().saturating_add(files) <= MAX_WITNESSED
    }

    pub(crate) fn get(&self, key: &FileKey) -> Option<&Witnessed> {
        self.by_txid
            .get(&key.range().max())
            .filter(|token| token.key == *key)
    }

    /// The key of the pending file that starts at `txid`: one id, or two for a bridge.
    pub(crate) fn starting_at(&self, txid: Txid) -> Option<FileKey> {
        self.by_txid
            .range(txid..)
            .next()
            .map(|(_, token)| token.key)
            .filter(|key| key.range().min() == txid)
    }

    /// The key of the pending file that ends at `txid`.
    pub(crate) fn ending_at(&self, txid: Txid) -> Option<FileKey> {
        self.by_txid.get(&txid).map(|token| token.key)
    }

    /// Lets go of every token through `confirmed`.
    pub(crate) fn confirmed(&mut self, confirmed: Option<Txid>) {
        if let Some(confirmed) = confirmed {
            self.by_txid.retain(|txid, _| *txid > confirmed);
        }
    }

    /// Lets go of every token from `from` on: those files were deleted.
    pub(crate) fn drop_from(&mut self, from: Txid) {
        self.by_txid.retain(|txid, _| *txid < from);
    }

    /// The stamp of the oldest pending staged file whose last id `but` does not pick, if any
    /// is held.
    #[must_use]
    pub fn oldest_stamp_but(&self, but: impl Fn(Txid) -> bool) -> Option<Timestamp> {
        self.by_txid
            .iter()
            .find(|(txid, _)| !but(**txid))
            .map(|(_, token)| token.stamp())
    }

    /// How many tokens are held.
    #[must_use]
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.by_txid.len()
    }

    /// Whether none is.
    #[must_use]
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.by_txid.is_empty()
    }

    /// Tokens for every staged level-0 file in `staging`, decoded here.
    /// Tests only: it takes no witness.
    #[cfg(test)]
    pub(crate) fn trust_all<S: ObjectStore>(staging: &S) -> Self {
        let mut all = Self::new();
        let files = crate::conformance::block_on(crate::upload::staged_from(
            &crate::fault::role::Staging(staging),
            None,
            usize::MAX,
        ))
        .unwrap_or_default();
        for info in files {
            let bytes = crate::conformance::block_on(staging.read(
                &info.key,
                0,
                ReadLen::new(ReadLen::MAX_RAW).unwrap_or(ReadLen::CHUNK),
            ))
            .unwrap_or_default();
            if let Some(token) = Witnessed::of_bytes(info.key, &bytes) {
                all.insert(token);
            }
        }
        all
    }
}

/// The most tokens [`Sent`] holds, at about 40 bytes each. Staged files are pruned once
/// level 1 covers them, so a healthy engine holds a compaction window's worth; past the cap
/// (level 1 has not compacted for that many files) the oldest token goes, and its file is
/// compared with the replica's object by a read instead.
pub(crate) const MAX_SENT: usize = MAX_WITNESSED;

/// The tokens of the staged files this process put on the replica itself and still holds in
/// staging, by transaction. The store acknowledged each put with the size sent, and the send
/// was of bytes that matched the token on the read that produced them (`crate::upload`), so
/// a token here says what the replica holds under its key: a compaction that reads the staged
/// copy compares it with the token and asks the replica nothing (`crate::maintain`). In
/// memory only: a new engine holds none, and compares by reading the replica.
///
/// A token whose staged file was deleted and staged again (a divergence drops the staged
/// files from an id on) is left to the next put under its id or the next prune: it does not
/// match the new file unless that file is the old one, and a file that does not match is
/// compared by a read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sent {
    by_txid: BTreeMap<Txid, Witnessed>,
}

impl Sent {
    /// Keeps the token of a file the replica just took, replacing one for the same
    /// transaction; past [`MAX_SENT`] the oldest goes.
    pub(crate) fn put(&mut self, token: Witnessed) {
        self.by_txid.insert(token.key.range().max(), token);
        while self.by_txid.len() > MAX_SENT {
            self.by_txid.pop_first();
        }
    }

    /// The token of the file put under `key`, if this process put it and still holds it.
    pub(crate) fn get(&self, key: &FileKey) -> Option<&Witnessed> {
        self.by_txid
            .get(&key.range().max())
            .filter(|token| token.key == *key)
    }

    /// Lets go of every token through `through`: those staged files were pruned.
    pub(crate) fn pruned_through(&mut self, through: Txid) {
        self.by_txid.retain(|txid, _| *txid > through);
    }

    /// How many tokens are held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_txid.len()
    }
}

impl FromIterator<Witnessed> for Witnesses {
    fn from_iter<I: IntoIterator<Item = Witnessed>>(tokens: I) -> Self {
        let mut all = Self::new();
        for token in tokens {
            all.insert(token);
        }
        all
    }
}

/// Why a staged file cannot stay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Bad {
    /// It did not verify whole on the pass's read.
    Unreadable,
    /// It does not follow the file before it: a gap in the transactions, a WAL range that
    /// does not chain, or a file past the cap, which is not read.
    Unchained,
}

/// What a boot's one pass over the staged files found.
#[derive(Debug)]
pub(crate) struct Scan {
    /// Tokens for the pending files that read whole and chain, oldest first: a run
    /// from the first pending transaction with no gap.
    pub(crate) tokens: Vec<Witnessed>,
    /// The first file that cannot stay, and why: it and every one after it must go.
    /// Nothing past it was read.
    pub(crate) bad: Option<(FileKey, Bad)>,
    /// Every file read, as recovery sees it against the WAL.
    pub(crate) scanned: Scanned,
    /// The page checksum table and the quiet files those reads give.
    pub(crate) seeding: Seeding,
}

/// One staged file, verified on the read that produced everything here.
struct StagedRead {
    file: Decoded,
    pages: Vec<(PageNo, PageChecksum)>,
    view: NewestStagedFile,
}

/// A whole file, verified on this read: its header, its bytes and its trailer
/// checksum.
struct Decoded {
    header: Header,
    bytes: Seeing,
    checksum: FileChecksum,
}

/// Where the boot's pass starts, which says which staged files are pending.
#[derive(Debug)]
pub(crate) enum Base<'a, S> {
    /// The replica, and its newest transaction (`None`: it holds nothing): the staged files
    /// above that are pending, and the first of them must follow the replica's newest file.
    Replica(&'a S, Option<Txid>),
    /// The oldest staged file, with no replica to ask (`docs/decisions/D220.md`): it stands
    /// where the replica's newest file would, and every file after it is pending.
    Oldest,
}

/// The boot's one pass over the staged level-0 files the replica may still need: from the
/// replica's newest transaction on (every one when the replica is empty, or was not asked),
/// oldest first. Each file is read whole once, and that read verifies it, mints the token of
/// a pending file (one above `confirmed`), compares its pages with what `wal` holds in its
/// range, and feeds the page checksum table (see the module docs). The first pending file must
/// follow the replica's newest file, read from staging when it is still there, else from the
/// replica; when that file does not decode, only a file at the first frame can start the run.
/// The pass ends at the first file that cannot stay.
///
/// # Errors
/// A store read or a WAL read that failed; that says nothing about the bytes.
pub(crate) async fn scan<L: Local, S: Role, R: Read + Seek>(
    staging: &L,
    base: Base<'_, S>,
    mut wal: Option<BootWal<'_, R>>,
) -> Result<Scan, Fault> {
    let (remote, mut confirmed) = match base {
        Base::Replica(remote, newest) => (Some(remote), newest),
        Base::Oldest => (None, None),
    };
    let mut scan = Scan {
        tokens: Vec::new(),
        bad: None,
        scanned: Scanned::new(),
        seeding: Seeding::from(confirmed),
    };
    let mut expect = confirmed.map_or(Some(Txid::MIN), Txid::next);
    // Where the file before sits in its WAL. The replica's newest file is asked of the
    // replica only when staging no longer holds it and a pending file needs it.
    let mut prev = None;
    let mut linked = confirmed.is_none();
    let mut listing = StagedPages::from(confirmed);
    while let Some(page) = listing.next(staging).await? {
        for info in page {
            if remote.is_none() && confirmed.is_none() {
                // With no replica asked, the oldest staged file is the base.
                confirmed = Some(info.key.range().max());
                expect = info.key.range().max().next();
            }
            let pending = confirmed.is_none_or(|tip| info.key.range().max() > tip);
            // Past the cap a file could get no token: it goes as a file that leaves a gap
            // does, unread, and the WAL stages it again once uploads make room. A file follows
            // when it starts at the id expected: one id, or two for a bridge.
            let follows = expect.is_some_and(|expect| {
                info.key.range().min() == expect
                    && expect
                        .next()
                        .is_some_and(|next| info.key.range().max() <= next)
            });
            if pending && (scan.tokens.len() >= MAX_WITNESSED || !follows) {
                scan.bad = Some((info.key, Bad::Unchained));
                return Ok(scan);
            }
            if let (true, false, Some(tip), Some(remote)) = (pending, linked, confirmed, remote) {
                prev = replica_tip(remote, tip)
                    .await?
                    .and_then(|file| link_of(&file.header));
                linked = true;
            }
            let borrowed = wal.as_mut().map(BootWal::reborrow);
            let Some(read) = read_staged(staging, info.key, borrowed).await? else {
                scan.bad = Some((info.key, Bad::Unreadable));
                return Ok(scan);
            };
            let header = read.file.header;
            let link = link_of(&header);
            if pending {
                let first_frame = WalOffset::start(header.page_size()).get();
                // A file starts where the one before it ended, or starts a new
                // generation or a snapshot at the first frame.
                let chained = link.is_some_and(|link| {
                    link.start == first_frame
                        || prev.is_some_and(|prev: Link| {
                            prev.salts == link.salts && prev.end == link.start
                        })
                });
                if !chained {
                    scan.bad = Some((info.key, Bad::Unchained));
                    return Ok(scan);
                }
                scan.tokens.push(Witnessed::of_read(info.key, &read.file));
                expect = info.key.range().max().next();
            }
            linked |= Some(info.key.range().max()) == confirmed;
            prev = link;
            scan.seeding.add(&info.key, &header, &read.pages);
            scan.scanned
                .insert(info.key.range().max(), (header, read.view));
        }
    }
    Ok(scan)
}

/// The replica's file at its newest transaction `tip`, read whole: the single-id key, or a
/// bridge's (`crate::sync::Step::Snapshot`, `crate::sync::Step::Bridge`) when the replica holds
/// no single-id file there.
async fn replica_tip<S: Role>(remote: &S, tip: Txid) -> Result<Option<Decoded>, Fault> {
    if let Some(file) = walk(remote, FileKey::staged(tip), S::fault, |_| Ok(())).await? {
        return Ok(Some(file));
    }
    let Some(bridge) = tip.prev().and_then(|min| TxidRange::new(min, tip)) else {
        return Ok(None);
    };
    walk(remote, FileKey::new(Level::ZERO, bridge), S::fault, |_| {
        Ok(())
    })
    .await
}

/// Reads the staged file `key` whole, once: verified, with its pages and what it is as a
/// position against `wal`. `None` when it does not verify and name exactly `key`.
async fn read_staged<L: Local, R: Read + Seek>(
    staging: &L,
    key: FileKey,
    wal: Option<BootWal<'_, R>>,
) -> Result<Option<StagedRead>, Fault> {
    let mut pages = Vec::new();
    let judged = judge_read(
        staging,
        key,
        wal,
        |_| true,
        |pgno, checksum| {
            pages.push((pgno, checksum));
        },
    )
    .await?;
    let Some((file, view)) = judged else {
        return Ok(None);
    };
    let view = view.unwrap_or(NewestStagedFile::Unreadable {
        txid: key.range().max(),
    });
    Ok(Some(StagedRead { file, pages, view }))
}

/// Reads the staged file `key` whole, once, verified, one bounded chunk at a time, and judges
/// it against `wal` as a position when the origin its own header names is one `follows`
/// accepts: its header and that view, `None` for the view when it names no origin or one
/// `follows` refuses. `None` when the file does not verify and name exactly `key`. Every
/// verdict rests on bytes this one read verified (`crate::recover::rewritten_below`).
pub(crate) async fn read_judged<L: Local, R: Read + Seek>(
    staging: &L,
    key: FileKey,
    wal: Option<BootWal<'_, R>>,
    follows: impl Fn(&Origin) -> bool,
) -> Result<Option<(Header, Option<NewestStagedFile>)>, Fault> {
    let judged = judge_read(staging, key, wal, follows, |_, _| {}).await?;
    Ok(judged.map(|(file, view)| (file.header, view)))
}

async fn judge_read<L: Local, R: Read + Seek>(
    staging: &L,
    key: FileKey,
    mut wal: Option<BootWal<'_, R>>,
    follows: impl Fn(&Origin) -> bool,
    mut on_page: impl FnMut(PageNo, PageChecksum),
) -> Result<Option<(Decoded, Option<NewestStagedFile>)>, Fault> {
    let mut compare = None;
    let file = walk(staging, key, L::fault, |event| {
        match event {
            Event::Header(header) => {
                if let Some(at) = Origin::of(&header).filter(|at| follows(at)) {
                    compare = Some(Compare::begin(at, wal.take())?);
                }
            }
            Event::Page(page) => {
                on_page(page.pgno(), page.checksum());
                if let Some(compare) = &mut compare {
                    compare.page(page.pgno(), page.checksum());
                }
            }
        }
        Ok(())
    })
    .await?;
    let Some(file) = file else {
        return Ok(None);
    };
    let view = match compare {
        Some(compare) => Some(compare.end(&file.header)?),
        None => None,
    };
    Ok(Some((file, view)))
}

/// Where a file sits in its WAL: its generation and the offsets it spans.
#[derive(Clone, Copy)]
struct Link {
    salts: Salts,
    start: u64,
    end: u64,
}

/// The file's generation and WAL range, when its header names a range that
/// ends on a frame boundary.
fn link_of(header: &Header) -> Option<Link> {
    let fields = header.fields();
    let origin = fields.wal?;
    let (salt1, salt2) = origin.salts();
    let end = WalOffset::new(
        origin.offset().checked_add(origin.size())?,
        fields.page_size,
    )?;
    Some(Link {
        salts: Salts { salt1, salt2 },
        start: origin.offset(),
        end: end.get(),
    })
}

/// Whether the staging store still holds, under the token's key, exactly the
/// bytes the token was minted for: read whole, verified, same length, digest
/// and trailer checksum.
///
/// # Errors
/// The staging store's fault when a read fails.
pub(crate) async fn still_holds<L: Local>(staging: &L, token: &Witnessed) -> Result<bool, Fault> {
    let decoded = walk(staging, token.key(), L::fault, |_| Ok(())).await?;
    Ok(decoded.is_some_and(|file| token.matches(file.bytes, file.checksum)))
}

/// Reads `key` whole through the decoder, tallying its raw bytes and handing every header
/// and page to `on_event` as it is decoded; `None` when it is missing or does not verify and
/// name exactly `key`, whatever `on_event` was handed before that.
async fn walk<S: ObjectStore>(
    store: &S,
    key: FileKey,
    fault: fn(&StoreError) -> Fault,
    mut on_event: impl FnMut(Event<'_>) -> Result<(), Fault>,
) -> Result<Option<Decoded>, Fault> {
    let mut decoder = Decoder::new();
    let mut bytes = Seeing::new();
    let mut offset = 0_u64;
    loop {
        let chunk = match store.read(&key, offset, READ).await {
            Ok(chunk) => chunk,
            Err(StoreError::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(fault(&err)),
        };
        bytes.add(&chunk);
        let mut rest = chunk.as_slice();
        while !rest.is_empty() {
            let Ok((used, event)) = decoder.feed(rest) else {
                return Ok(None);
            };
            if let Some(event) = event {
                on_event(event)?;
            }
            crate::invariant!(used != 0, BugSite::DecoderStalled);
            rest = rest.get(used..).unwrap_or_default();
        }
        let read = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        offset = offset.saturating_add(read);
        if read < READ.get() {
            break;
        }
    }
    match decoder.finish() {
        Ok(verified) if verified.header().txids() == key.range() => Ok(Some(Decoded {
            header: *verified.header(),
            bytes,
            checksum: verified.trailer().file_checksum(),
        })),
        Ok(_) | Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests;
