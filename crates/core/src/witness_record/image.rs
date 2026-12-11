//! The record's bytes: one half of the record file, of a size fixed by the record's capacity.
//!
//! A half is, in order, all integers big-endian:
//!
//! | bytes | field |
//! |---|---|
//! | 8 | magic `lsr-wit1` |
//! | 8 | sequence: the newer of the file's two valid halves holds the record |
//! | 4, 4, 4 | slots, chain and outstanding: the capacity the half is sized for |
//! | 4 | pending entries |
//! | 1, 1 | whether an output and a tip follow (0 or 1) |
//! | 4 | pinned covers |
//! | 4 | outstanding outputs |
//! | 33 each | entries: pending, then the output, the tip, the covers and the outstanding outputs |
//! | zeros | up to the half's size less 8 |
//! | 8 | CRC-64 (Go's ISO table, as LTX's) of every byte before it |
//!
//! An entry is a level (1 byte), the range's first and last ids, the object's length and its
//! LTX file checksum (8 bytes each). A half decodes only whole: a torn or stale half fails its
//! checksum, and every count is held to the capacity, so nothing past the half is read.
//!
//! When an outstanding output was heard of is not kept: the clock that aged it belongs to the
//! process that heard it, so a load stamps every one anew ([`Record::booted`]), and a restart
//! only lengthens its wait.

use std::num::NonZeroUsize;

use lsr_ltx::{FileChecksum, Timestamp, Txid, TxidRange};

use super::{Outstanding, Pending, Record, Version};
use crate::layout::{FileKey, Level};

const MAGIC: &[u8; 8] = b"lsr-wit1";
const HEAD: usize = 8 + 8 + 4 + 4 + 4 + 4 + 1 + 1 + 4 + 4;
const ENTRY: usize = 1 + 8 + 8 + 8 + 8;
const CRC: usize = 8;

/// Why a half does not decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ImageError {
    /// Fewer bytes than the half's head and checksum.
    #[error("record half is {0} bytes, shorter than its head")]
    Short(usize),
    /// The half does not begin with the record's magic.
    #[error("record half has no magic")]
    Magic,
    /// The checksum over the half is not the one stored: torn, stale or damaged.
    #[error("record half fails its checksum")]
    Checksum,
    /// The capacity is zero, or the half's length is not the one its capacity sizes.
    #[error("record half's capacity does not size it")]
    Capacity,
    /// More entries than the capacity holds.
    #[error("record half holds more entries than its capacity")]
    Count,
    /// An entry names no level, no range or no LTX file checksum.
    #[error("record half holds an entry that names no file")]
    Entry,
}

/// The capacity a record is sized for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Capacity {
    pub(crate) slots: NonZeroUsize,
    pub(crate) chain: NonZeroUsize,
    pub(crate) unsettled: NonZeroUsize,
}

/// The bytes of one half for a record of `capacity`; `None` when they overflow.
pub(crate) fn half_len(capacity: Capacity) -> Option<usize> {
    let entries = capacity
        .slots
        .get()
        .checked_add(1)?
        .checked_add(capacity.chain.get())?
        .checked_add(capacity.unsettled.get())?;
    entries
        .checked_mul(ENTRY)?
        .checked_add(HEAD)?
        .checked_add(CRC)
}

fn count(n: usize) -> [u8; 4] {
    u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes()
}

fn put_entry(out: &mut Vec<u8>, version: &Version) {
    out.push(version.key.level().get());
    out.extend_from_slice(&version.key.range().min().get().to_be_bytes());
    out.extend_from_slice(&version.key.range().max().get().to_be_bytes());
    out.extend_from_slice(&version.len.to_be_bytes());
    out.extend_from_slice(&version.checksum.get().to_be_bytes());
}

fn crc(bytes: &[u8]) -> u64 {
    let mut digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64GoIso);
    digest.update(bytes);
    digest.finalize()
}

/// Encodes `record` as the half of sequence `seq`; `None` when its capacity overflows.
pub(crate) fn encode(record: &Record, seq: u64) -> Option<Vec<u8>> {
    let len = half_len(record.capacity())?;
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&count(record.slots.get()));
    out.extend_from_slice(&count(record.chain.get()));
    out.extend_from_slice(&count(record.unsettled.get()));
    out.extend_from_slice(&count(record.pending.len()));
    out.push(u8::from(record.output.is_some()));
    out.push(u8::from(record.tip.is_some()));
    out.extend_from_slice(&count(record.covers.len()));
    out.extend_from_slice(&count(record.outstanding.len()));
    for version in record
        .pending
        .iter()
        .map(|held| &held.version)
        .chain(record.output.iter())
        .chain(record.tip.iter())
        .chain(record.covers.iter())
        .chain(record.outstanding.iter().map(|held| &held.version))
    {
        put_entry(&mut out, version);
    }
    out.resize(len.checked_sub(CRC)?, 0);
    let sum = crc(&out);
    out.extend_from_slice(&sum.to_be_bytes());
    Some(out)
}

/// Reads big-endian integers off the front of a slice the caller sized.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], ImageError> {
        let (head, rest) = self.0.split_first_chunk::<N>().ok_or(ImageError::Count)?;
        self.0 = rest;
        Ok(*head)
    }

    fn u64(&mut self) -> Result<u64, ImageError> {
        self.take::<8>().map(u64::from_be_bytes)
    }

    fn usize(&mut self) -> Result<usize, ImageError> {
        let raw = self.take::<4>().map(u32::from_be_bytes)?;
        usize::try_from(raw).map_err(|_wide| ImageError::Capacity)
    }

    fn flag(&mut self) -> Result<bool, ImageError> {
        match self.take::<1>()? {
            [0] => Ok(false),
            [1] => Ok(true),
            [_] => Err(ImageError::Count),
        }
    }

    fn entry(&mut self) -> Result<Version, ImageError> {
        let [level] = self.take::<1>()?;
        let (min, max) = (self.u64()?, self.u64()?);
        let (len, checksum) = (self.u64()?, self.u64()?);
        let level = Level::new(level).ok_or(ImageError::Entry)?;
        let range = Txid::new(min)
            .zip(Txid::new(max))
            .and_then(|(min, max)| TxidRange::new(min, max))
            .ok_or(ImageError::Entry)?;
        let checksum = FileChecksum::from_raw(checksum).ok_or(ImageError::Entry)?;
        Ok(Version::new(FileKey::new(level, range), len, checksum))
    }
}

/// Decodes one half: the record it holds and its sequence.
///
/// # Errors
/// [`ImageError`]: the half is not one whole, current record.
pub(crate) fn decode(half: &[u8]) -> Result<(Record, u64), ImageError> {
    let body_len = half
        .len()
        .checked_sub(CRC)
        .filter(|body| *body >= HEAD)
        .ok_or(ImageError::Short(half.len()))?;
    let (body, sum) = half.split_at(body_len);
    if !body.starts_with(MAGIC) {
        return Err(ImageError::Magic);
    }
    let stored = <[u8; CRC]>::try_from(sum).map_err(|_wide| ImageError::Short(half.len()))?;
    if crc(body) != u64::from_be_bytes(stored) {
        return Err(ImageError::Checksum);
    }
    let mut read = Reader(body.get(MAGIC.len()..).ok_or(ImageError::Magic)?);
    let seq = read.u64()?;
    let slots = NonZeroUsize::new(read.usize()?).ok_or(ImageError::Capacity)?;
    let chain = NonZeroUsize::new(read.usize()?).ok_or(ImageError::Capacity)?;
    let unsettled = NonZeroUsize::new(read.usize()?).ok_or(ImageError::Capacity)?;
    let capacity = Capacity {
        slots,
        chain,
        unsettled,
    };
    if half_len(capacity) != Some(half.len()) {
        return Err(ImageError::Capacity);
    }
    let pending = read.usize()?;
    let (output, tip) = (read.flag()?, read.flag()?);
    let covers = read.usize()?;
    let outstanding = read.usize()?;
    if pending >= slots.get() || covers > chain.get() || outstanding > unsettled.get() {
        return Err(ImageError::Count);
    }
    let mut record = Record::with(capacity).ok_or(ImageError::Capacity)?;
    for _ in 0..pending {
        let version = read.entry()?;
        // Stamped when the record is loaded.
        let unanswered = None;
        record.pending.push(Pending {
            version,
            unanswered,
        });
    }
    record.output = output.then(|| read.entry()).transpose()?;
    record.tip = tip.then(|| read.entry()).transpose()?;
    for _ in 0..covers {
        record.covers.push(read.entry()?);
    }
    for _ in 0..outstanding {
        // Stamped anew when the record is loaded.
        let since = Timestamp::from_unix_millis(0);
        let version = read.entry()?;
        record.outstanding.push(Outstanding { version, since });
    }
    Ok((record, seq))
}

#[cfg(test)]
mod tests;
