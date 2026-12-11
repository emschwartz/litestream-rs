//! Reading one LTX object from a store, in bounded chunks, through one decoder.
//!
//! Every reader of whole files goes through [`LtxRead`]: restore, compaction,
//! verify, the newest staged file's recovery check and the page table's seeding.
//! It owns three rules:
//! - The listed size is advisory: only the decoder knows where a file ends.
//! - A chunk shorter than asked is the end of the object (the read contract
//!   of [`ObjectStore::read`]), so no empty read follows to learn it.
//! - Nothing counts until the decoder finished: the [`Verified`] summary
//!   exists only in [`Next::End`], returned after the last byte was fed and
//!   [`lsr_ltx::Decoder::finish`] passed. A caller that stages pages commits
//!   them on `End` and never before; [`LtxRead::read_verified`] returns the
//!   summary only then, so "every page was staged and the file verified" is
//!   one value.
//!
//! Memory is one chunk: the old chunk is dropped before the next read. Every
//! read takes its chunks from one stream: [`ObjectStore::read_stream`], so on S3
//! the whole file is one request, or a restore's window of ranged reads handing
//! out the file in order (`crate::restore`). With one stream: a read to the end
//! ([`LtxRead::read_verified`]) and a read stepped event by event ([`LtxRead::next`], a compaction's inputs,
//! each holding its connection between steps as Go's compactor does) alike.

use std::convert::Infallible;
use std::mem;

use lsr_ltx::{DbChecksum, DecodeError, Decoder, Event, Header, Txid, Verified};

use crate::fault::Fault;
use crate::layout::FileKey;
use crate::store::{ObjectStore, ReadLen, ReadStream, StoreError};

/// Where a verified file ends, for the file applied after it to be checked
/// against: its last transaction and, when it tracks one, the database
/// checksum after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LinkEnd {
    through: Txid,
    post_apply: Option<DbChecksum>,
}

impl LinkEnd {
    pub(crate) fn of(verified: &Verified) -> Self {
        Self {
            through: verified.header().txids().max(),
            post_apply: verified.trailer().post_apply(),
        }
    }

    /// Whether `header`'s file starts at the transaction right after.
    pub(crate) fn followed_by(&self, header: &Header) -> bool {
        self.through.next() == Some(header.txids().min())
    }
}

/// Two neighbouring files that do not chain: the first ends at a database
/// checksum that is not the one the second says it starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BrokenLink {
    pub(crate) expected: DbChecksum,
    pub(crate) found: DbChecksum,
}

/// The checksum-chain rule, stated once for restore, verify and compaction.
///
/// A file's pre-apply checksum is the database before its own first
/// transaction, so it can be compared with the file before only when it
/// starts right after that file ends: an overlapping file's predecessor has
/// already moved past that state. Files that track no checksum (every file Go
/// and this port write today) have nothing to compare and pass.
pub(crate) fn check_link(before: LinkEnd, header: &Header) -> Result<(), BrokenLink> {
    match (before.post_apply, header.fields().pre_apply) {
        (Some(expected), Some(found)) if before.followed_by(header) && expected != found => {
            Err(BrokenLink { expected, found })
        }
        (Some(_) | None, Some(_) | None) => Ok(()),
    }
}

#[cfg(test)]
mod tests;

/// Reads `key` through the decoder, `len` bytes at a time, and hands back what verified:
/// the summary of a file that decoded whole and names exactly `key`, or `None`.
/// `store_fault` names a store error, which is never a verdict on the bytes.
///
/// # Errors
/// The store's fault when a read fails.
pub(crate) async fn verified<S: ObjectStore>(
    store: &S,
    key: &FileKey,
    len: ReadLen,
    store_fault: fn(&StoreError) -> Fault,
) -> Result<Option<Verified>, Fault> {
    match LtxRead::new(*key, len)
        .read_verified(store, |_| Ok::<(), Infallible>(()))
        .await
    {
        Ok(summary) => Ok((summary.header().txids() == key.range()).then_some(summary)),
        Err(ReadFault::Store(err)) => Err(store_fault(&err)),
        Err(ReadFault::Decode(_undecodable)) => Ok(None),
        Err(ReadFault::Rejected(never)) => match never {},
    }
}

/// Why an object could not be read to a verified end.
#[derive(Debug)]
pub(crate) enum ReadFault<E = Infallible> {
    /// The store failed a read.
    Store(StoreError),
    /// The bytes are not a valid LTX file.
    Decode(DecodeError),
    /// The caller's handler refused an event.
    Rejected(E),
}

/// What one step of a read found.
#[derive(Debug)]
pub(crate) enum Next<R> {
    /// The handler's answer to the next header or page.
    Event(R),
    /// Every byte of the object was fed and the file verified.
    End(Verified),
    /// The read stands at the offset it was to stop at and needs more bytes to go on.
    Stopped,
}

/// One object being read and decoded.
#[derive(Debug)]
pub(crate) struct LtxRead {
    key: FileKey,
    len: ReadLen,
    decoder: Decoder,
    chunk: Vec<u8>,
    pos: usize,
    /// Bytes read from the store so far.
    offset: u64,
    /// The store returned a short chunk: no more reads.
    ended: bool,
    header: Option<Header>,
    /// Chunks asked of the stream so far, whatever came back: a read at the end of the object
    /// returns no bytes and is still a request.
    asks: u64,
}

impl LtxRead {
    /// A read of `key` from its first byte, `len` bytes at a time.
    pub(crate) const fn new(key: FileKey, len: ReadLen) -> Self {
        Self {
            key,
            len,
            decoder: Decoder::new(),
            chunk: Vec::new(),
            pos: 0,
            offset: 0,
            ended: false,
            header: None,
            asks: 0,
        }
    }

    /// A read whose first chunk, from offset 0 and asked as `len` bytes, the
    /// caller already holds (a read that also returned the object's created-at time, or
    /// a header probe).
    pub(crate) fn with_first(key: FileKey, len: ReadLen, first: Vec<u8>) -> Self {
        let mut read = Self::new(key, len);
        read.take(first);
        read
    }

    /// The object read.
    pub(crate) const fn key(&self) -> FileKey {
        self.key
    }

    /// Bytes read from the store so far, counted whether or not they decoded.
    pub(crate) const fn bytes_read(&self) -> u64 {
        self.offset
    }

    /// Chunks asked of the stream so far, answered or not.
    pub(crate) const fn asks(&self) -> u64 {
        self.asks
    }

    /// The header, once decoded. `None` again after the bytes failed to
    /// decode, as the decoder itself forgets it; a file that only ended early
    /// keeps it.
    pub(crate) const fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }

    /// Bytes held: the current chunk.
    pub(crate) fn held(&self) -> usize {
        self.chunk.len()
    }

    /// Feeds bytes, its chunks taken from `stream`, until the next event, which `on_event`
    /// turns into the step's answer, until the object ends and the file verifies, or until it
    /// needs a chunk and `until` bytes of the object were read. One chunk may pass `until`.
    ///
    /// # Errors
    /// [`ReadFault`]; after one, the read is spent.
    pub(crate) async fn next<R, E>(
        &mut self,
        stream: &mut (dyn ReadStream + '_),
        until: u64,
        on_event: impl FnOnce(Event<'_>) -> Result<R, E>,
    ) -> Result<Next<R>, ReadFault<E>> {
        loop {
            if self.pos >= self.chunk.len() {
                if self.ended {
                    self.chunk = Vec::new();
                    let decoder = mem::take(&mut self.decoder);
                    return decoder.finish().map(Next::End).map_err(ReadFault::Decode);
                }
                // The old chunk goes first so a read never holds two.
                self.chunk = Vec::new();
                if self.offset >= until {
                    return Ok(Next::Stopped);
                }
                self.asks = self.asks.saturating_add(1);
                let chunk = stream.next(self.len).await;
                self.take(chunk.map_err(ReadFault::Store)?);
                continue;
            }
            let rest = self.chunk.get(self.pos..).unwrap_or_default();
            let (used, event) = match self.decoder.feed(rest) {
                Ok(fed) => fed,
                Err(err) => {
                    self.header = None;
                    return Err(ReadFault::Decode(err));
                }
            };
            self.pos = self.pos.saturating_add(used);
            if let Some(event) = event {
                if let Event::Header(header) = event {
                    self.header = Some(header);
                }
                return on_event(event)
                    .map(Next::Event)
                    .map_err(ReadFault::Rejected);
            }
        }
    }

    /// Reads to the end through one [`ObjectStore::read_stream`] from where the read stands,
    /// handing every event to `on_event` in file order. The summary is returned only once
    /// the whole file verified.
    ///
    /// # Errors
    /// [`ReadFault`], the first one met.
    pub(crate) async fn read_verified<S: ObjectStore, E>(
        &mut self,
        store: &S,
        on_event: impl FnMut(Event<'_>) -> Result<(), E>,
    ) -> Result<Verified, ReadFault<E>> {
        let mut stream = store.read_stream(self.key, self.offset);
        self.read_verified_from(&mut *stream, on_event).await
    }

    /// [`Self::read_verified`] from a stream the caller opened at where the read stands: a
    /// restore's window of spans (`crate::restore`).
    ///
    /// # Errors
    /// [`ReadFault`], the first one met.
    pub(crate) async fn read_verified_from<E>(
        &mut self,
        stream: &mut (dyn ReadStream + '_),
        mut on_event: impl FnMut(Event<'_>) -> Result<(), E>,
    ) -> Result<Verified, ReadFault<E>> {
        loop {
            match self.next(stream, u64::MAX, &mut on_event).await? {
                Next::Event(()) | Next::Stopped => {}
                Next::End(verified) => return Ok(verified),
            }
        }
    }

    fn take(&mut self, chunk: Vec<u8>) {
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        self.offset = self.offset.saturating_add(len);
        self.ended = len < self.len.get();
        self.chunk = chunk;
        self.pos = 0;
    }
}
