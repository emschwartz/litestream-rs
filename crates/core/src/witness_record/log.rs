//! The record file: where the record is kept durably, and the one sync a publish waits on.
//!
//! The file is two halves of one size ([\`super::image\`]). The record is the valid half with the
//! newer sequence; each write goes to the other half, in place, and is synced before it counts, so
//! a write torn by a power loss or cut short by a full disk leaves the half before it whole.
//!
//! Write order, and what a crash at each point leaves:
//!
//! | write | step | a crash or failure here leaves |
//! |---|---|---|
//! | create (first boot, a capacity change, a record no half of which decodes) | new ancestors of the meta directory, each synced in its parent | no record: the next boot creates it again |
//! | | the scratch file written and synced | no record, a scratch file the next create replaces |
//! | | renamed over the record, and the directory synced | the old record or the new one, whole |
//! | append before a publish | the other half written in place, then its data synced (one \`fdatasync\`, no size change) | the half before it, whole: the version is not durable, and no publish of it was sent |
//!
//! A version is [\`Durable\`] only once its write returned: a failed write or sync is a fault the
//! caller retries, and the record in memory keeps the version, so the retry writes it again
//! (a sync that failed once proves nothing about the pages it covered, so the whole half is
//! written again, never only synced again). Proofs (an answered put, a verified read, a merge
//! into a cover) change the record in memory only; the next write carries them. A crash loses
//! those since the last write, which leaves an entry pending that a proof had freed: a later proof
//! frees it again, and nothing is published unwitnessed.

use std::io;
use std::num::NonZeroUsize;

use super::image::{self, ImageError};
use super::{Durable, Full, Own, Record, Unproven, Verified, Version};
use crate::fault::Fault;

/// The record's file in the meta directory, outside staging. Implemented over the host's
/// filesystem by the replicator, and in memory by the simulator and tests.
pub trait RecordFile: Send {
    /// The whole file, or \`None\` when there is none.
    ///
    /// # Errors
    /// [\`RecordIoError::Read\`] when the file exists and cannot be read.
    fn read(&mut self) -> Result<Option<Vec<u8>>, RecordIoError>;

    /// Replaces the file with \`bytes\`: new ancestors of the meta directory created and synced
    /// in their parents, a scratch file written and synced, renamed over the file, and the
    /// directory synced.
    ///
    /// # Errors
    /// The first step that failed.
    fn create(&mut self, bytes: &[u8]) -> Result<(), RecordIoError>;

    /// Writes \`bytes\` at \`offset\` inside the file, which this never grows, and syncs its data.
    ///
    /// # Errors
    /// The write's or the sync's failure.
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), RecordIoError>;
}

/// A record file operation that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RecordIoError {
    /// Reading the file failed.
    #[error("reading the witness record failed: {0}")]
    Read(io::ErrorKind),
    /// Writing the file, or creating it, failed.
    #[error("writing the witness record failed: {0}")]
    Write(io::ErrorKind),
    /// Syncing the file or its directory failed: what it wrote may not be on the disk.
    #[error("syncing the witness record failed: {0}")]
    Sync(io::ErrorKind),
}

impl RecordIoError {
    /// The fault the engine routes it as.
    pub(crate) fn fault(self) -> Fault {
        match self {
            Self::Write(io::ErrorKind::StorageFull) => Fault::LocalDiskFull,
            Self::Sync(_) => Fault::LocalFsyncFailed,
            Self::Read(_) | Self::Write(_) => Fault::LocalIo,
        }
    }
}

/// What opening the record found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Opened {
    /// A record, of the configured capacity.
    Loaded,
    /// No file: a first boot, or a meta directory an earlier version left with no record.
    Created,
    /// A record of another capacity, written again at the configured one.
    Resized,
    /// A record of another capacity whose entries do not fit the configured one: kept as it is.
    Kept,
    /// A file no half of which decodes: a new, empty record replaced it.
    Reset(ImageError),
}

/// Why a version could not be made durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unwritten {
    /// The record has no room for it: the publish waits for a proof to free one.
    Full,
    /// The record file failed.
    Fault(Fault),
}

/// Which half of the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Half {
    First,
    Second,
}

impl Half {
    const fn other(self) -> Self {
        match self {
            Self::First => Self::Second,
            Self::Second => Self::First,
        }
    }
}

/// The record, kept in step with its file.
#[derive(Debug)]
pub(crate) struct RecordLog {
    record: Record,
    /// The sequence of the newest half written.
    seq: u64,
    /// The half holding it.
    newest: Half,
    /// The half's length.
    half: usize,
    /// Whether the newest half written holds every version the record holds; false after a
    /// failed write, until one succeeds.
    synced: bool,
    /// Syncs of the file since the record was opened.
    syncs: u64,
}

fn empty(slots: NonZeroUsize, chain: NonZeroUsize) -> Option<Record> {
    Record::new(slots.get(), chain.get())
}

impl RecordLog {
    /// Opens the record in \`file\`, creating it when there is none or none of it decodes.
    ///
    /// # Errors
    /// The record file's fault, or [\`Fault::Bug\`] when the capacity cannot size a file.
    pub(crate) fn open(
        file: &mut dyn RecordFile,
        slots: NonZeroUsize,
        chain: NonZeroUsize,
    ) -> Result<(Self, Opened), Fault> {
        let bug = || crate::fault::BugSite::WitnessRecordCapacity.hit();
        let fresh = empty(slots, chain).ok_or_else(bug)?;
        let bytes = file.read().map_err(RecordIoError::fault)?;
        let (record, seq, newest, opened) = match bytes.as_deref().map(newest_half) {
            None => (fresh, 0, Half::First, Opened::Created),
            Some(Err(err)) => (fresh, 0, Half::First, Opened::Reset(err)),
            Some(Ok((record, seq, newest, half))) => {
                if (record.slots, record.chain) == (slots, chain) {
                    let log = Self {
                        record,
                        seq,
                        newest,
                        half,
                        synced: true,
                        syncs: 0,
                    };
                    return Ok((log, Opened::Loaded));
                }
                match record.resized(slots, chain) {
                    Some(resized) => (resized, seq, Half::First, Opened::Resized),
                    None => {
                        let log = Self {
                            record,
                            seq,
                            newest,
                            half,
                            synced: true,
                            syncs: 0,
                        };
                        return Ok((log, Opened::Kept));
                    }
                }
            }
        };
        let half = image::half_len(slots, chain).ok_or_else(bug)?;
        let seq = seq.saturating_add(1);
        let mut bytes = image::encode(&record, seq).ok_or_else(bug)?;
        bytes.resize(half.saturating_mul(2), 0);
        file.create(&bytes).map_err(RecordIoError::fault)?;
        let log = Self {
            record,
            seq,
            newest,
            half,
            synced: true,
            syncs: 1,
        };
        Ok((log, opened))
    }

    /// Makes \`version\` durable before its publish: appended to the record and, unless the
    /// newest half written already holds it, written to the other half and synced.
    ///
    /// # Errors
    /// [\`Unwritten::Full\`] when the record has no room for it; the file's fault when the write
    /// failed, after which nothing is durable and the next call writes again.
    pub(crate) fn durable(
        &mut self,
        file: &mut dyn RecordFile,
        version: Version,
    ) -> Result<Durable, Unwritten> {
        let held = self.record.holds(version);
        let appended = self
            .record
            .append(version)
            .map_err(|Full| Unwritten::Full)?;
        if held && self.synced {
            return Ok(Durable(appended.0));
        }
        let seq = self.seq.saturating_add(1);
        let bug = || Unwritten::Fault(crate::fault::BugSite::WitnessRecordCapacity.hit());
        let bytes = image::encode(&self.record, seq).ok_or_else(bug)?;
        let target = self.newest.other();
        let offset = match target {
            Half::First => 0,
            Half::Second => u64::try_from(self.half).map_err(|_wide| bug())?,
        };
        self.synced = false;
        let wrote = file.write_at(offset, &bytes);
        self.syncs = self.syncs.saturating_add(1);
        wrote.map_err(|err| Unwritten::Fault(err.fault()))?;
        (self.seq, self.newest, self.synced) = (seq, target, true);
        Ok(Durable(appended.0))
    }

    /// The store answered the put of \`durable\`: it is the engine's own, and its slot is free.
    pub(crate) fn acknowledged(&mut self, durable: Durable) -> Own {
        self.record.acknowledged(durable)
    }

    /// Judges a verified read of a replica object against the record.
    pub(crate) fn prove(&mut self, seen: Verified) -> Result<Own, Unproven> {
        self.record.prove(seen)
    }

    /// A cover the store answered holds \`inputs\`: the pending level-0 versions among them are
    /// proven through it.
    pub(crate) fn merged(&mut self, inputs: impl IntoIterator<Item = Version>) {
        for input in inputs {
            self.record.merged_into_cover(input);
        }
    }

    /// Whether a level-0 version not yet held would find no slot.
    pub(crate) fn full(&self) -> bool {
        self.record.level_zero_full()
    }

    /// Syncs of the record file since it was opened, its create included.
    pub(crate) const fn syncs(&self) -> u64 {
        self.syncs
    }
}

/// The valid half with the newer sequence: its record, sequence, which half, and the half's
/// length.
fn newest_half(bytes: &[u8]) -> Result<(Record, u64, Half, usize), ImageError> {
    let half = bytes.len().checked_div(2).unwrap_or(0);
    let (first, second) = bytes.split_at(half);
    let first = image::decode(first);
    let second = image::decode(second.get(..half).unwrap_or(second));
    match (first, second) {
        (Ok((_, sa)), Ok((b, sb))) if sb > sa => Ok((b, sb, Half::Second, half)),
        (Ok((a, sa)), _) => Ok((a, sa, Half::First, half)),
        (Err(_), Ok((b, sb))) => Ok((b, sb, Half::Second, half)),
        (Err(err), Err(_)) => Err(err),
    }
}

#[cfg(test)]
mod tests;
