//! Parts an upload was handed and let go of, and how their bytes are read back.
//!
//! An upload written with [`Upload::write_from`](lsr_core::Upload::write_from) keeps no
//! part buffer. Of each part it keeps a [`Run`]: where the part lies in the object, a reader
//! of the caller's source that the part owns ([`Again`], asked for when the part's first byte
//! arrives), and for every [`CELL`] bytes what was seen of them ([`Seen`]: the length and a
//! CRC-64, 16 bytes for 256 KiB).
//!
//! The SHA-256 the request signs (`x-amz-content-sha256`) is taken over the bytes as they
//! are first handed over, in [`Run::add`], so no pass reads a part for it. A part is sent by a
//! task of its own (`upload.rs`), and the task that sends it makes the body:
//! - a part of at most one [`CELL`] keeps the bytes it was handed, which is all it holds
//!   while it waits and is sent, and its body is those bytes: its source is never read again;
//! - a larger part reads every cell again as the request's body ([`Body`]).
//!
//! A cell read again is used only when it is what was seen on the first read, checked here
//! whatever the source checked. So the body is made of bytes that match the first read cell
//! by cell, and the store checks what it received against the hash of the first read. A cell
//! that does not match, or that the source does not give, ends the body short of its
//! `Content-Length`, which no server takes as a whole part; the part's result is then the
//! source's own error (`docs/decisions/D222.md`, `docs/decisions/D233.md`,
//! `docs/decisions/D270.md`).
//!
//! The pass stops between cells once the upload is over (failed, aborted or dropped).

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use lsr_core::{Again, BoxFuture, Seeing, Seen, StoreError, StoreOp};
use sha2::{Digest as _, Sha256};

use crate::classify::invalid_data;
use crate::payload::PayloadHash;
use crate::transport::{Chunks, TransportError};

/// Bytes one [`Seen`] covers, and so one second read asks for, unless the configuration says
/// otherwise (`S3Config::with_cell`, for tests): 256 KiB, the size the engine first read them
/// in. A part holds at most one cell's bytes at a time.
pub(crate) const CELL: u64 = 256 * 1024;

/// The cells of the largest part S3 takes (5 GiB): the most room a part's cells are given
/// up front, whatever part size the upload was asked for.
const MOST_CELLS: usize = 20_480;

/// A part being handed over: its place, the SHA-256 of what was handed over, what was seen of
/// its cells and its reader.
pub(crate) struct Run {
    offset: u64,
    /// Bytes a cell covers.
    size: u64,
    len: u64,
    hash: Sha256,
    /// The bytes handed over while the part is at most one cell, else empty.
    kept: Vec<u8>,
    cells: Vec<Seen>,
    cell: Seeing,
    reader: Box<dyn Again>,
}

/// A whole part, or an object's last one, let go of: what its request and its body need.
/// Nothing more can be added to it.
pub(crate) struct Sealed(Run);

/// What a pass ends with when the upload is over: nobody reads it.
fn stopped() -> StoreError {
    StoreError::Transient {
        op: StoreOp::Upload,
        kind: io::ErrorKind::Interrupted,
    }
}

/// One cell read again, given only when it is what was seen the first time.
async fn cell(
    reader: &mut dyn Again,
    offset: u64,
    was: &Seen,
    stop: &AtomicBool,
) -> Result<Vec<u8>, StoreError> {
    if stop.load(Ordering::Relaxed) {
        return Err(stopped());
    }
    let bytes = reader.read(offset, was).await?;
    // The source answers with bytes verified against `was` or with an error. One that
    // verified other bytes broke that, and they must not leave for the store.
    if bytes.seen() != *was {
        return Err(invalid_data(StoreOp::Upload));
    }
    Ok(bytes.into_bytes())
}

impl Run {
    /// A part that starts at `offset` in the object and holds at most `part` bytes, read
    /// again through `reader` in cells of `size` bytes: room for every cell is taken here,
    /// once.
    pub(crate) fn at(offset: u64, part: u64, size: u64, reader: Box<dyn Again>) -> Self {
        let cells =
            usize::try_from(part.div_ceil(size)).map_or(MOST_CELLS, |cells| cells.min(MOST_CELLS));
        Self {
            offset,
            size,
            len: 0,
            hash: Sha256::new(),
            kept: Vec::new(),
            cells: Vec::with_capacity(cells),
            cell: Seeing::new(),
            reader,
        }
    }

    /// How many bytes were taken in.
    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    /// The memory the cells and the kept bytes hold.
    pub(crate) fn held(&self) -> usize {
        self.cells
            .capacity()
            .saturating_mul(std::mem::size_of::<Seen>())
            .saturating_add(self.kept.capacity())
    }

    /// Takes in the next bytes of the part.
    pub(crate) fn add(&mut self, mut bytes: &[u8]) {
        self.len = self
            .len
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        self.hash.update(bytes);
        if self.len <= self.size {
            self.kept.extend_from_slice(bytes);
        } else {
            self.kept = Vec::new();
        }
        while !bytes.is_empty() {
            let room = usize::try_from(self.size.saturating_sub(self.cell.len())).unwrap_or(0);
            let (head, rest) = bytes.split_at(room.min(bytes.len()));
            self.cell.add(head);
            if self.cell.len() >= self.size {
                self.cells.push(std::mem::take(&mut self.cell).seen());
            }
            bytes = rest;
        }
    }

    /// The part, whole.
    pub(crate) fn seal(mut self) -> Sealed {
        if !self.cell.is_empty() {
            self.cells.push(std::mem::take(&mut self.cell).seen());
        }
        Sealed(self)
    }
}

impl Sealed {
    /// The part's length.
    pub(crate) const fn len(&self) -> u64 {
        self.0.len
    }

    /// The memory the cells and the kept bytes hold.
    pub(crate) fn held(&self) -> usize {
        self.0.held()
    }

    /// The SHA-256 of the part as first handed over.
    pub(crate) fn sha256(&self) -> PayloadHash {
        PayloadHash::from_hasher(self.0.hash.clone())
    }

    /// The part's bytes as they are sent: the ones kept, or each cell read again.
    pub(crate) fn body<'a>(&'a mut self, stop: &'a AtomicBool) -> Body<'a> {
        let run = &mut self.0;
        let kept = run.len <= run.size;
        Body {
            reader: &mut *run.reader,
            cells: if kept { [].iter() } else { run.cells.iter() },
            offset: run.offset,
            stop,
            kept: Some(run.kept.as_slice()).filter(|bytes| kept && !bytes.is_empty()),
            failed: None,
        }
    }
}

/// One part's request body: the bytes kept, or each cell read again when the one before it
/// has left.
pub(crate) struct Body<'a> {
    reader: &'a mut dyn Again,
    cells: std::slice::Iter<'a, Seen>,
    /// Where the next cell starts in the object.
    offset: u64,
    stop: &'a AtomicBool,
    /// The bytes kept, until they are given.
    kept: Option<&'a [u8]>,
    failed: Option<StoreError>,
}

impl Body<'_> {
    /// Why a cell gave no bytes, when one did not: the part's result, whatever the request
    /// then came to.
    pub(crate) fn failed(self) -> Option<StoreError> {
        self.failed
    }
}

impl Chunks for Body<'_> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(async move {
            if self.failed.is_some() {
                return Err(TransportError::Io(io::ErrorKind::UnexpectedEof));
            }
            if let Some(kept) = self.kept.take() {
                return Ok(Some(kept.to_vec()));
            }
            let Some(was) = self.cells.next() else {
                return Ok(None);
            };
            match cell(self.reader, self.offset, was, self.stop).await {
                Ok(bytes) => {
                    self.offset = self.offset.saturating_add(was.len());
                    Ok(Some(bytes))
                }
                Err(err) => {
                    self.failed = Some(err);
                    // Never a clean end: the body stops short of the length it declared.
                    Err(TransportError::Io(io::ErrorKind::UnexpectedEof))
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use lsr_core::SeenBytes;
    use lsr_core::conformance::block_on;

    use super::*;

    /// Every piece of `body` until it ends or fails: the bytes and the failure, if any.
    fn drain(body: &mut Body<'_>) -> (Vec<u8>, Option<TransportError>) {
        let mut sent = Vec::new();
        loop {
            match block_on(body.next()) {
                Ok(Some(piece)) => sent.extend_from_slice(&piece),
                Ok(None) => return (sent, None),
                Err(err) => return (sent, Some(err)),
            }
        }
    }

    /// A reader over bytes a test holds, checking nothing: what it gives is its own affair.
    /// Every read it is asked for is counted.
    struct Gives(Vec<u8>, Arc<AtomicUsize>);

    impl Again for Gives {
        fn read<'a>(
            &'a mut self,
            offset: u64,
            was: &'a Seen,
        ) -> BoxFuture<'a, Result<SeenBytes, StoreError>> {
            self.1.fetch_add(1, Ordering::Relaxed);
            let from = usize::try_from(offset).unwrap();
            let to = from.saturating_add(usize::try_from(was.len()).unwrap());
            let bytes = self.0[from..to].to_vec();
            let actual = Seen::of(&bytes);
            let checked = actual.verify(bytes).unwrap();
            Box::pin(std::future::ready(Ok(checked)))
        }
    }

    fn none() -> Box<dyn Again> {
        Box::new(Gives(Vec::new(), Arc::default()))
    }

    /// A part of `bytes` taken in whole, to be read back from `now`.
    fn sealed(bytes: &[u8], now: Vec<u8>) -> Sealed {
        counted(bytes, now).0
    }

    /// The same, and the count of reads its reader is asked for.
    fn counted(bytes: &[u8], now: Vec<u8>) -> (Sealed, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let reader = Box::new(Gives(now, Arc::clone(&reads)));
        let mut run = Run::at(0, u64::try_from(bytes.len()).unwrap(), CELL, reader);
        for piece in bytes.chunks(100_000) {
            run.add(piece);
        }
        (run.seal(), reads)
    }

    fn sent(part: &mut Sealed) -> Vec<u8> {
        let go = AtomicBool::new(false);
        let mut body = part.body(&go);
        let (sent, ended) = drain(&mut body);
        assert!(ended.is_none());
        assert!(body.failed().is_none());
        sent
    }

    fn bytes() -> Vec<u8> {
        (0..700_000_u32)
            .map(|n| n.to_le_bytes()[0] ^ 0x5a)
            .collect()
    }

    #[test]
    fn a_part_takes_room_for_its_cells_once_and_never_past_the_largest_part() {
        let held = |cells: usize| cells.saturating_mul(std::mem::size_of::<Seen>());
        assert_eq!(std::mem::size_of::<Seen>(), 16);
        assert_eq!(Run::at(0, 16 * 1024 * 1024, CELL, none()).held(), held(64));
        assert_eq!(
            Run::at(0, CELL.saturating_add(1), CELL, none()).held(),
            held(2)
        );
        assert_eq!(Run::at(0, u64::MAX, CELL, none()).held(), held(MOST_CELLS));
    }

    #[test]
    fn the_hash_and_the_body_are_the_bytes_first_handed_over() {
        let bytes = bytes();
        let (mut part, reads) = counted(&bytes, bytes.clone());
        assert_eq!(part.len(), 700_000);
        assert_eq!(part.sha256(), PayloadHash::of(&bytes));
        assert_eq!(sent(&mut part), bytes);
        assert_eq!(
            reads.load(Ordering::Relaxed),
            3,
            "one read a cell, none for the hash"
        );
    }

    /// A part of at most one cell is sent from the bytes it kept: its source is never asked.
    #[test]
    fn a_part_of_one_cell_or_less_reads_nothing_again() {
        let bytes = bytes();
        for len in [0, 1, 100_000, 262_144] {
            let (mut part, reads) = counted(&bytes[..len], Vec::new());
            assert_eq!(part.sha256(), PayloadHash::of(&bytes[..len]), "{len} bytes");
            assert_eq!(sent(&mut part), bytes[..len], "{len} bytes");
            assert_eq!(reads.load(Ordering::Relaxed), 0, "{len} bytes");
        }
        let (mut part, reads) = counted(&bytes[..262_145], bytes.clone());
        assert_eq!(sent(&mut part), bytes[..262_145]);
        assert_eq!(
            reads.load(Ordering::Relaxed),
            2,
            "one cell more is read again"
        );
    }

    /// The source gives other bytes of the same length without saying so. The body does not
    /// use them: it ends short of them.
    #[test]
    fn a_cell_that_is_not_what_was_seen_is_not_sent() {
        let bytes = bytes();
        let go = AtomicBool::new(false);
        let mut changed = bytes.clone();
        // In the second cell.
        changed[300_000] ^= 1;
        let mut part = sealed(&bytes, changed);
        let unseen = StoreError::Transient {
            op: StoreOp::Upload,
            kind: io::ErrorKind::InvalidData,
        };
        let mut body = part.body(&go);
        let (sent, ended) = drain(&mut body);
        assert_eq!(
            ended,
            Some(TransportError::Io(io::ErrorKind::UnexpectedEof))
        );
        assert_eq!(body.failed(), Some(unseen));
        assert_eq!(sent, bytes[..262_144], "the cell before it and no more");
    }

    #[test]
    fn a_pass_stops_between_cells_once_the_upload_is_over() {
        let bytes = bytes();
        let over = AtomicBool::new(true);
        let mut part = sealed(&bytes, bytes.clone());
        let mut body = part.body(&over);
        let (sent, ended) = drain(&mut body);
        assert!(ended.is_some());
        assert_eq!(body.failed(), Some(stopped()));
        assert!(sent.is_empty());
    }
}
