//! The witness record's rules, with no I/O: which versions of replica objects this engine may
//! have published, and the only ways a replica object becomes its own.
//!
//! A version is a key, a length and the LTX file checksum. Before any put of a version can be
//! sent, the record appends it durably ([`Record::append`] makes the [`Durable`] a publish needs);
//! a version the record never held cannot be on the replica as this engine's. An object is the
//! engine's own only as an [`Own`], which only a compare makes: the store's answer to the put of a
//! durable version ([`Record::acknowledged`]), or a read verified to its last byte that matches a
//! version the record holds ([`Record::prove`]). No id range is consulted.
//!
//! What the record keeps:
//! - **pending:** level-0 versions appended and not yet proven, at most one fewer than the
//!   record's slots; the last slot is the merge output's, so a full record never waits on itself;
//! - **tip:** the newest proven level-0 version, so a boot after the staging directory is lost
//!   still proves the replica's newest file;
//! - **covers:** the newest proven output of each level above 0, pinned by version, which
//!   retention cites before it deletes a level-0 file and a boot proves when no level-0 file is
//!   left above it.
//!
//! A proven version leaves pending at once: while the engine runs it holds the proof, and the
//! staged copy (synced before its put) is the evidence a merge reads until a cover takes it in.

use std::num::NonZeroUsize;

use lsr_ltx::FileChecksum;

use crate::layout::{FileKey, Level};

/// One version of a replica object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Version {
    key: FileKey,
    len: u64,
    checksum: FileChecksum,
}

impl Version {
    /// The version a staged file, an encoder or a verified read names.
    pub(crate) const fn new(key: FileKey, len: u64, checksum: FileChecksum) -> Self {
        Self { key, len, checksum }
    }

    /// The object's key.
    pub(crate) const fn key(&self) -> FileKey {
        self.key
    }
}

/// A version a read of the replica decoded and verified to its last byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Verified(Version);

impl Verified {
    /// What a decoder that verified the whole object read.
    pub(crate) const fn decoded(version: Version) -> Self {
        Self(version)
    }
}

/// A version the record holds durably: the one thing a publish of it may be given.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Durable(Version);

/// Proof that a replica object is this engine's own: only a compare with a witness makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Own(Version);

impl Own {
    /// The version proven.
    pub(crate) const fn version(&self) -> Version {
        self.0
    }
}

/// The record has no slot for another level-0 version: the put waits until a listing proves one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Full;

/// Why a verified read is not the engine's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unproven {
    /// The record holds another version under the key: another writer put this one.
    Other,
    /// The record holds nothing under the key: a file it never witnessed (written before the
    /// record existed, or by another writer).
    Unwitnessed,
}

/// The record of versions this engine may have published.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Record {
    slots: NonZeroUsize,
    pending: Vec<Version>,
    tip: Option<Version>,
    covers: Vec<Version>,
}

impl Record {
    /// An empty record of `slots` versions; `None` below two, which leaves no level-0 slot beside
    /// the merge output's.
    pub(crate) fn new(slots: usize) -> Option<Self> {
        let slots = NonZeroUsize::new(slots).filter(|slots| slots.get() >= 2)?;
        Some(Self {
            slots,
            pending: Vec::new(),
            tip: None,
            covers: Vec::new(),
        })
    }

    /// Appends `version` before its put. A level-0 version takes a pending slot, and fails with
    /// [`Full`] when none is left; an output above level 0 always has the last slot, since only one
    /// merge or snapshot is published at a time.
    pub(crate) fn append(&mut self, version: Version) -> Result<Durable, Full> {
        if self.pending.contains(&version) || version.key.level() != Level::ZERO {
            return Ok(Durable(version));
        }
        if self.pending.len().saturating_add(1) >= self.slots.get() {
            return Err(Full);
        }
        self.pending.push(version);
        Ok(Durable(version))
    }

    /// The store answered the put of `durable`: it is the engine's own.
    pub(crate) fn acknowledged(&mut self, durable: Durable) -> Own {
        self.proven(durable.0)
    }

    /// Judges a verified read of a replica object against every version the record holds.
    pub(crate) fn prove(&mut self, seen: Verified) -> Result<Own, Unproven> {
        let version = seen.0;
        let held = self
            .pending
            .iter()
            .chain(self.tip.iter())
            .chain(self.covers.iter());
        let mut same_key = false;
        for witness in held {
            if *witness == version {
                return Ok(self.proven(version));
            }
            same_key |= witness.key == version.key;
        }
        Err(if same_key {
            Unproven::Other
        } else {
            Unproven::Unwitnessed
        })
    }

    /// A merge or snapshot published `cover`: it is pinned for its level, replacing the one before.
    pub(crate) fn pinned(&mut self, cover: Own) {
        let level = cover.0.key.level();
        self.covers.retain(|held| held.key.level() != level);
        self.covers.push(cover.0);
    }

    /// The pinned cover retention cites before it deletes `key`: one above its level whose range
    /// holds key's.
    pub(crate) fn cover_for(&self, key: FileKey) -> Option<Own> {
        self.covers
            .iter()
            .find(|cover| {
                cover.key.level() > key.level()
                    && cover.key.range().min() <= key.range().min()
                    && cover.key.range().max() >= key.range().max()
            })
            .copied()
            .map(Own)
    }

    fn proven(&mut self, version: Version) -> Own {
        self.pending.retain(|held| *held != version);
        if version.key.level() == Level::ZERO
            && self
                .tip
                .is_none_or(|tip| tip.key.range().max() <= version.key.range().max())
        {
            self.tip = Some(version);
        }
        Own(version)
    }
}

#[cfg(test)]
mod tests;
