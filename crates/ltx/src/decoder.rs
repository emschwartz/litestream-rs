//! The push decoder: bytes in, header and pages out, the whole file verified.
//!
//! [`Decoder::feed`] takes any slice of the input and returns how much it
//! consumed and at most one event, so the caller decides how to read: one byte
//! at a time and the whole file at once produce the same events. Internally the
//! file is a sequence of units (the header, each part of each page frame, the
//! index size, the trailer); a unit's bytes are collected in a buffer whose
//! length was bounded before the first byte arrived, see
//! [`crate::FrameError::FrameTooLong`]. The index is the exception: its
//! varints are parsed straight from the fed slice and hashed with one CRC
//! update per slice, so it needs no buffer. Memory is one page plus one frame.
//!
//! Nothing is trusted until [`Decoder::finish`] returns [`Verified`]. The file
//! checksum is a CRC-64 over: the header; per page its page header, its 4-byte
//! block length when it has one, and its decompressed bytes (never the LZ4
//! bytes); the end-of-pages marker; the index varints, terminator and size
//! field; and the trailer's post-apply checksum. Besides that checksum the
//! decoder checks every header and trailer rule, the page order
//! ([`crate::OrderError`]), that the index lists exactly the frames read (a
//! CRC over each frame's page number, offset and length, compared at the
//! terminator), and for a tracked snapshot that its pages' checksum is the
//! post-apply checksum. Go's decoder checks the last one too.

use std::io::{self, Read};
use std::mem;

use crate::PageChecksum;
use crate::checksum::Crc64;
use crate::conv::{Cursor, u64_from};
use crate::frame::{FrameParser, Progress};
use crate::index::Varint;
use crate::order::PageSequence;
use crate::{
    DbChecksum, DecodeError, HEADER_LEN, Header, IndexError, PageNo, PageRef, Section, TRAILER_LEN,
    Trailer,
};

/// One thing the decoder found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// The header, always first.
    Header(Header),
    /// One page, decompressed, exactly one page of the header's page size.
    /// Not yet verified: a caller stages it and commits only once
    /// [`Decoder::finish`] returns [`Verified`].
    Page(PageRef<'a>),
}

/// A whole file that passed every check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verified {
    header: Header,
    trailer: Trailer,
    page_count: u64,
}

impl Verified {
    /// The file's header.
    #[must_use]
    pub const fn header(&self) -> &Header {
        &self.header
    }

    /// The file's trailer.
    #[must_use]
    pub const fn trailer(&self) -> &Trailer {
        &self.trailer
    }

    /// How many pages the file held.
    #[must_use]
    pub const fn page_count(&self) -> u64 {
        self.page_count
    }
}

/// An event before it borrows the decoder.
#[derive(Clone, Copy, Debug)]
enum Pending {
    Header(Header),
    Page(PageNo),
}

#[derive(Debug)]
enum Inner {
    Header,
    Body(Box<Body>),
    Done(Verified),
    Failed,
}

/// A push decoder for one LTX file.
#[derive(Debug)]
pub struct Decoder {
    inner: Inner,
    unit: Vec<u8>,
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder {
    /// A decoder expecting the first byte of a file.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            inner: Inner::Header,
            unit: Vec::new(),
        }
    }

    /// The header, once decoded.
    #[must_use]
    pub fn header(&self) -> Option<&Header> {
        match &self.inner {
            Inner::Body(body) => Some(&body.header),
            Inner::Done(verified) => Some(&verified.header),
            Inner::Header | Inner::Failed => None,
        }
    }

    /// Consumes a prefix of `input` and returns its length and the event it
    /// completed, if any. Without an event, all of `input` was consumed.
    ///
    /// # Errors
    ///
    /// The first fault found; after one, every call returns
    /// [`DecodeError::Poisoned`]. Bytes after the trailer are
    /// [`DecodeError::TrailingBytes`].
    pub fn feed(&mut self, input: &[u8]) -> Result<(usize, Option<Event<'_>>), DecodeError> {
        let (consumed, pending) = self.feed_raw(input)?;
        Ok((consumed, pending.and_then(|pending| self.event(pending))))
    }

    /// Ends the input.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Truncated`] unless the whole file, trailer included, was fed.
    pub fn finish(self) -> Result<Verified, DecodeError> {
        match self.inner {
            Inner::Done(verified) => Ok(verified),
            Inner::Header => Err(DecodeError::Truncated {
                section: Section::Header,
            }),
            Inner::Body(body) => Err(DecodeError::Truncated {
                section: body.section(),
            }),
            Inner::Failed => Err(DecodeError::Poisoned),
        }
    }

    fn event(&self, pending: Pending) -> Option<Event<'_>> {
        match (pending, &self.inner) {
            (Pending::Header(header), _) => Some(Event::Header(header)),
            // `frame_unit` checked this page fits before it reported it.
            (Pending::Page(pgno), Inner::Body(body)) => {
                PageRef::new(pgno, body.header.page_size(), body.frame.page()).map(Event::Page)
            }
            (Pending::Page(_), Inner::Header | Inner::Done(_) | Inner::Failed) => None,
        }
    }

    fn feed_raw(&mut self, input: &[u8]) -> Result<(usize, Option<Pending>), DecodeError> {
        let mut consumed = 0_usize;
        loop {
            let rest = input.get(consumed..).unwrap_or_default();
            match self.inner {
                Inner::Failed => return Err(DecodeError::Poisoned),
                Inner::Done(_) if !rest.is_empty() => {
                    self.inner = Inner::Failed;
                    return Err(DecodeError::TrailingBytes);
                }
                Inner::Header | Inner::Body(_) | Inner::Done(_) => {}
            }
            if rest.is_empty() {
                return Ok((consumed, None));
            }
            if let Inner::Body(body) = &mut self.inner
                && body.stage == Stage::Index
            {
                match body.index_slice(rest) {
                    Ok(used) => consumed = consumed.saturating_add(used),
                    Err(err) => {
                        self.inner = Inner::Failed;
                        return Err(err);
                    }
                }
                continue;
            }
            let need = self.need();
            let take = need.saturating_sub(self.unit.len()).min(rest.len());
            self.unit
                .extend_from_slice(rest.get(..take).unwrap_or_default());
            consumed = consumed.saturating_add(take);
            if self.unit.len() < need {
                return Ok((consumed, None));
            }
            let mut unit = mem::take(&mut self.unit);
            let step = self.process(&unit);
            unit.clear();
            self.unit = unit;
            match step {
                Err(err) => {
                    self.inner = Inner::Failed;
                    return Err(err);
                }
                Ok(Some(pending)) => return Ok((consumed, Some(pending))),
                Ok(None) => {}
            }
        }
    }

    fn need(&self) -> usize {
        match &self.inner {
            Inner::Header => HEADER_LEN,
            Inner::Body(body) => body.need(),
            Inner::Done(_) | Inner::Failed => 0,
        }
    }

    fn process(&mut self, unit: &[u8]) -> Result<Option<Pending>, DecodeError> {
        match &mut self.inner {
            Inner::Header => {
                let bytes = unit
                    .first_chunk::<HEADER_LEN>()
                    .ok_or(DecodeError::Truncated {
                        section: Section::Header,
                    })?;
                let header = Header::decode(bytes)?;
                self.inner = Inner::Body(Box::new(Body::new(header, bytes)));
                Ok(Some(Pending::Header(header)))
            }
            Inner::Body(body) => match body.step(unit)? {
                Step::Continue => Ok(None),
                Step::Page(pgno) => Ok(Some(Pending::Page(pgno))),
                Step::Done(verified) => {
                    self.inner = Inner::Done(verified);
                    Ok(None)
                }
            },
            Inner::Done(_) | Inner::Failed => Err(DecodeError::Poisoned),
        }
    }
}

enum Step {
    Continue,
    Page(PageNo),
    Done(Verified),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Frames,
    Index,
    IndexSize,
    Trailer,
}

#[derive(Debug)]
struct Body {
    header: Header,
    stage: Stage,
    frame: FrameParser,
    seq: PageSequence,
    file: Crc64,
    /// Bytes of the file consumed.
    offset: u64,
    frame_start: u64,
    /// The database checksum so far, for tracked snapshots only.
    db: Option<DbChecksum>,
    frames: Crc64,
    frame_count: u64,
    listed: Crc64,
    listed_count: u64,
    varint: Varint,
    entry: [u64; 3],
    field: usize,
    index_bytes: u64,
}

impl Body {
    fn new(header: Header, bytes: &[u8]) -> Self {
        let mut file = Crc64::new();
        file.update(bytes);
        Self {
            header,
            stage: Stage::Frames,
            frame: FrameParser::new(header.page_size()),
            seq: PageSequence::new(&header),
            file,
            offset: u64_from(HEADER_LEN),
            frame_start: 0,
            db: header.snapshot_db_checksum(),
            frames: Crc64::new(),
            frame_count: 0,
            listed: Crc64::new(),
            listed_count: 0,
            varint: Varint::default(),
            entry: [0; 3],
            field: 0,
            index_bytes: 0,
        }
    }

    const fn need(&self) -> usize {
        match self.stage {
            Stage::Frames => self.frame.need(),
            // Index bytes are taken as slices by `index_slice`, never as units.
            Stage::Index => 0,
            Stage::IndexSize => 8,
            Stage::Trailer => TRAILER_LEN,
        }
    }

    const fn section(&self) -> Section {
        match self.stage {
            Stage::Frames => Section::Page,
            Stage::Index | Stage::IndexSize => Section::Index,
            Stage::Trailer => Section::Trailer,
        }
    }

    fn step(&mut self, unit: &[u8]) -> Result<Step, DecodeError> {
        let start = self.offset;
        self.offset = self.offset.saturating_add(u64_from(unit.len()));
        match self.stage {
            Stage::Frames => self.frame_unit(unit, start),
            Stage::Index => Err(DecodeError::Poisoned),
            Stage::IndexSize => {
                self.file.update(unit);
                let found = Cursor::new(unit).u64();
                if found != self.index_bytes {
                    return Err(IndexError::SizeField {
                        found,
                        expected: self.index_bytes,
                    }
                    .into());
                }
                self.stage = Stage::Trailer;
                Ok(Step::Continue)
            }
            Stage::Trailer => self.trailer(unit).map(Step::Done),
        }
    }

    fn frame_unit(&mut self, unit: &[u8], start: u64) -> Result<Step, DecodeError> {
        if self.frame.hashes_unit() {
            self.file.update(unit);
        }
        match self.frame.consume(unit)? {
            Progress::More => Ok(Step::Continue),
            Progress::PageStart(pgno) => {
                self.frame_start = start;
                self.seq.push(pgno)?;
                Ok(Step::Continue)
            }
            Progress::Page(pgno) => {
                // `PageStart` put this number through `seq.push`, which checked the lock page.
                let pgno = PageNo::checked(pgno);
                let data = self.frame.page();
                self.file.update(data);
                self.db = self.db.map(|db| db.toggle(PageChecksum::of(pgno, data)));
                hash_entry(
                    &mut self.frames,
                    [
                        u64::from(pgno.get()),
                        self.frame_start,
                        u64_from(self.frame.frame_len()),
                    ],
                );
                self.frame_count = self.frame_count.saturating_add(1);
                Ok(Step::Page(pgno))
            }
            Progress::EndMarker => {
                self.seq.finish()?;
                self.stage = Stage::Index;
                Ok(Step::Continue)
            }
        }
    }

    /// Takes index bytes from `input` up to the terminator or its end, hashing
    /// them with one CRC update, and returns how many it took. A fault ends the
    /// decode, so the bytes after it need no hash.
    fn index_slice(&mut self, input: &[u8]) -> Result<usize, DecodeError> {
        let mut used = 0_usize;
        for &byte in input {
            used = used.saturating_add(1);
            self.index_byte(byte)?;
            if self.stage != Stage::Index {
                break;
            }
        }
        self.file.update(input.get(..used).unwrap_or_default());
        self.offset = self.offset.saturating_add(u64_from(used));
        self.index_bytes = self.index_bytes.saturating_add(u64_from(used));
        Ok(used)
    }

    fn index_byte(&mut self, byte: u8) -> Result<(), DecodeError> {
        let Some(value) = self.varint.push(byte)? else {
            return Ok(());
        };
        if self.field == 0 && value == 0 {
            let frames = mem::replace(&mut self.frames, Crc64::new()).finish();
            let listed = mem::replace(&mut self.listed, Crc64::new()).finish();
            if self.listed_count != self.frame_count || frames != listed {
                return Err(DecodeError::IndexMismatch);
            }
            self.stage = Stage::IndexSize;
            return Ok(());
        }
        if self.field == 0 && u32::try_from(value).is_err() {
            return Err(IndexError::PageNumber { value }.into());
        }
        if let Some(slot) = self.entry.get_mut(self.field) {
            *slot = value;
        }
        self.field = self.field.saturating_add(1);
        if self.field == self.entry.len() {
            self.field = 0;
            hash_entry(&mut self.listed, self.entry);
            self.listed_count = self.listed_count.saturating_add(1);
            if self.listed_count > self.frame_count {
                return Err(DecodeError::IndexMismatch);
            }
        }
        Ok(())
    }

    fn trailer(&mut self, unit: &[u8]) -> Result<Verified, DecodeError> {
        let bytes = unit
            .first_chunk::<TRAILER_LEN>()
            .ok_or(DecodeError::Truncated {
                section: Section::Trailer,
            })?;
        self.file.update(bytes.get(..8).unwrap_or_default());
        let computed = mem::replace(&mut self.file, Crc64::new()).finish_file();
        let trailer = Trailer::decode(bytes, &self.header)?;
        if trailer.file_checksum() != computed {
            return Err(DecodeError::FileChecksum {
                computed,
                stored: trailer.file_checksum(),
            });
        }
        if let Some(computed) = self.db
            && trailer.post_apply() != Some(computed)
        {
            return Err(DecodeError::PostApplyMismatch {
                computed,
                stored: trailer.post_apply(),
            });
        }
        Ok(Verified {
            header: self.header,
            trailer,
            page_count: self.frame_count,
        })
    }
}

fn hash_entry(crc: &mut Crc64, entry: [u64; 3]) {
    let mut bytes = [0_u8; 24];
    for (out, value) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(entry) {
        *out = value.to_be_bytes();
    }
    crc.update(&bytes);
}

/// A [`Decoder`] pulling from a reader.
#[derive(Debug)]
pub struct ReadDecoder<R> {
    reader: R,
    decoder: Decoder,
    buf: Box<[u8]>,
    pos: usize,
    len: usize,
}

impl<R: Read> ReadDecoder<R> {
    /// Decodes the file `reader` yields; it need not be buffered.
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            decoder: Decoder::new(),
            buf: vec![0; 64 * 1024].into_boxed_slice(),
            pos: 0,
            len: 0,
        }
    }

    /// The next event, or `None` at the end of the input: then call
    /// [`ReadDecoder::finish`].
    ///
    /// # Errors
    ///
    /// As [`Decoder::feed`], plus [`DecodeError::Io`] from the reader.
    pub fn next_event(&mut self) -> Result<Option<Event<'_>>, DecodeError> {
        loop {
            if self.pos == self.len {
                self.len = read_retrying(&mut self.reader, &mut self.buf)?;
                self.pos = 0;
                if self.len == 0 {
                    return Ok(None);
                }
            }
            let (consumed, pending) = self
                .decoder
                .feed_raw(self.buf.get(self.pos..self.len).unwrap_or_default())?;
            self.pos = self.pos.saturating_add(consumed);
            if let Some(pending) = pending {
                return Ok(self.decoder.event(pending));
            }
        }
    }

    /// Ends the input; see [`Decoder::finish`].
    ///
    /// # Errors
    ///
    /// As [`Decoder::finish`].
    pub fn finish(self) -> Result<Verified, DecodeError> {
        self.decoder.finish()
    }
}

fn read_retrying(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        match reader.read(buf) {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            other => return other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checksum::UPDATES;
    use crate::{Encoder, HeaderFields, PageSize, Timestamp, Txid, TxidRange};

    /// A file of `pages` zero pages of 512 bytes, so a large index stays small.
    fn file(pages: u32) -> Vec<u8> {
        let page_size = PageSize::new(512).unwrap();
        let header = Header::new(HeaderFields {
            tracked: false,
            page_size,
            commit: pages,
            txids: TxidRange::single(Txid::MIN),
            timestamp: Timestamp::from_unix_millis(7),
            pre_apply: None,
            wal: None,
            node_id: 0,
        })
        .unwrap();
        let mut encoder = Encoder::new(Vec::new(), header).unwrap();
        for pgno in 1..=pages {
            let pgno = PageNo::new(pgno, page_size).unwrap();
            encoder.write_page(pgno, &[0; 512]).unwrap();
        }
        encoder.finish(None).unwrap().0
    }

    /// CRC updates one whole-file decode of `bytes` makes.
    fn updates(bytes: &[u8]) -> u64 {
        let mut decoder = Decoder::new();
        let before = UPDATES.with(std::cell::Cell::get);
        let mut rest = bytes;
        while !rest.is_empty() {
            let (used, _) = decoder.feed(rest).unwrap();
            rest = &rest[used..];
        }
        decoder.finish().unwrap();
        UPDATES.with(std::cell::Cell::get).saturating_sub(before)
    }

    /// The index is hashed once per slice the decoder is handed, not once per
    /// byte: what a page costs does not grow with the size of its index entry.
    #[test]
    fn the_index_costs_no_crc_update_per_byte() {
        let (small, large) = (file(1_000), file(2_000));
        let per_page = (updates(&large) - updates(&small)) / 1_000;
        // Before the index was taken in slices this was 15 here (one update per
        // index byte, and three per entry hash).
        assert!(per_page <= 5, "{per_page} CRC updates per page");
    }
}
