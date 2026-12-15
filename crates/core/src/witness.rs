//! The boot's one pass over the staged files.
//!
//! A staging directory can be put back from a backup, or a file in it replaced, and a
//! self-consistent LTX file carries nothing that shows it is old. Go uploads whatever
//! it finds in its local directory, and so does this engine (`docs/decisions/D175.md`,
//! `docs/decisions/D602.md`): the upload verifies each file's own LTX checksum on the read
//! that sends it (`crate::upload`), and no memory of what was staged is kept.
//!
//! [`scan`] reads every pending staged file (above the replica's newest transaction) whole
//! and verifies it. The boot pass checks more than Go does: each file must start in the WAL
//! where the one before it ended (same salts, next offset; for the first pending file, the
//! replica's newest file), or at the first frame (a new WAL generation or a snapshot). The
//! first file that fails is refused with every file after it, once the next boot's pass finds
//! the same file again: one read never condemns a file.
//!
//! That pass is the only read a boot makes of a pending file (`docs/decisions/D219.md`). As
//! the decoder yields each page, the same read checks the file's last page against the live
//! WAL (recovery then judges the newest staged file from that, `crate::recover`). Nothing is
//! taken from a file that did not verify whole on that read.

use std::io::{Read, Seek};

use lsr_ltx::{Decoder, Event, Header, Txid, TxidRange};
use lsr_wal::{Salts, WalOffset};

use crate::fault::role::Role;
use crate::fault::{BugSite, Fault};
use crate::layout::{FileKey, Level};
use crate::recover::{BootWal, Compare, NewestStagedFile, Origin, Scanned};
use crate::store::{ObjectStore, ReadLen, StoreError};
use crate::upload::StagedPages;

const READ: ReadLen = ReadLen::CHUNK;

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
    /// The newest pending file that read whole and chains: the run of pending files from the
    /// first pending transaction with no gap ends there. `None` when none is.
    pub(crate) through: Option<Txid>,
    /// The first file that cannot stay, and why: it and every one after it must go.
    /// Nothing past it was read.
    pub(crate) bad: Option<(FileKey, Bad)>,
    /// The newest file read, as recovery sees it against the WAL.
    pub(crate) scanned: Scanned,
}

/// One staged file, verified on the read that produced everything here.
pub(crate) struct StagedRead {
    header: Header,
    pub(crate) view: NewestStagedFile,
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
/// range. The first pending file must
/// follow the replica's newest file, read from staging when it is still there, else from the
/// replica; when that file does not decode, only a file at the first frame can start the run.
/// The pass ends at the first file that cannot stay.
///
/// # Errors
/// A store read or a WAL read that failed; that says nothing about the bytes.
pub(crate) async fn scan<L: Role, S: Role, R: Read + Seek>(
    staging: &L,
    base: Base<'_, S>,
    mut wal: Option<BootWal<'_, R>>,
) -> Result<Scan, Fault> {
    let (remote, mut confirmed) = match base {
        Base::Replica(remote, newest) => (Some(remote), newest),
        Base::Oldest => (None, None),
    };
    let mut scan = Scan {
        through: None,
        bad: None,
        scanned: Scanned::new(),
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
            if pending && !follows {
                scan.bad = Some((info.key, Bad::Unchained));
                return Ok(scan);
            }
            if let (true, false, Some(tip), Some(remote)) = (pending, linked, confirmed, remote) {
                prev = replica_tip(remote, tip)
                    .await?
                    .and_then(|header| link_of(&header));
                linked = true;
            }
            let borrowed = wal.as_mut().map(BootWal::reborrow);
            let Some(read) = read_staged(staging, info.key, borrowed).await? else {
                scan.bad = Some((info.key, Bad::Unreadable));
                return Ok(scan);
            };
            let header = read.header;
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
                scan.through = Some(info.key.range().max());
                expect = info.key.range().max().next();
            }
            linked |= Some(info.key.range().max()) == confirmed;
            prev = link;
            scan.scanned.keep(info.key.range().max(), read.view);
        }
    }
    Ok(scan)
}

/// The replica's file at its newest transaction `tip`, read whole: the single-id key, or a
/// bridge's (`crate::sync::Step::Snapshot`, `crate::sync::Step::Bridge`) when the replica holds
/// no single-id file there.
async fn replica_tip<S: Role>(remote: &S, tip: Txid) -> Result<Option<Header>, Fault> {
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

/// Reads the staged file `key` whole, once: verified, with what it is as a
/// position against `wal`. `None` when it does not verify and name exactly `key`.
pub(crate) async fn read_staged<L: Role, R: Read + Seek>(
    staging: &L,
    key: FileKey,
    wal: Option<BootWal<'_, R>>,
) -> Result<Option<StagedRead>, Fault> {
    let judged = judge_read(staging, key, wal).await?;
    let Some((header, view)) = judged else {
        return Ok(None);
    };
    let view = view.unwrap_or(NewestStagedFile::Unreadable {
        txid: key.range().max(),
    });
    Ok(Some(StagedRead { header, view }))
}

/// Reads the staged file `key` whole, once, verified, one bounded chunk at a time, and judges
/// it against `wal` as a position when its own header names a WAL origin: its header and that
/// view, `None` for the view when it names no origin. `None` when the file does not verify and
/// name exactly `key`. Every verdict rests on bytes this one read verified.
async fn judge_read<L: Role, R: Read + Seek>(
    staging: &L,
    key: FileKey,
    mut wal: Option<BootWal<'_, R>>,
) -> Result<Option<(Header, Option<NewestStagedFile>)>, Fault> {
    let mut compare = None;
    let file = walk(staging, key, L::fault, |event| {
        match event {
            Event::Header(header) => {
                if let Some(at) = Origin::of(&header) {
                    compare = Some(Compare::begin(at, wal.take())?);
                }
            }
            Event::Page(page) => {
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
        Some(compare) => Some(compare.end(&file)?),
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

/// Reads `key` whole through the decoder, handing every header
/// and page to `on_event` as it is decoded; `None` when it is missing or does not verify and
/// name exactly `key`, whatever `on_event` was handed before that.
async fn walk<S: ObjectStore>(
    store: &S,
    key: FileKey,
    fault: fn(&StoreError) -> Fault,
    mut on_event: impl FnMut(Event<'_>) -> Result<(), Fault>,
) -> Result<Option<Header>, Fault> {
    let mut decoder = Decoder::new();
    let mut offset = 0_u64;
    loop {
        let chunk = match store.read(&key, offset, READ).await {
            Ok(chunk) => chunk,
            Err(StoreError::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(fault(&err)),
        };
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
        Ok(verified) if verified.header().txids() == key.range() => Ok(Some(*verified.header())),
        Ok(_) | Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests;
