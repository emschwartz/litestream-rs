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
//!   record's slots;
//! - **output:** the last slot, the one output above level 0 a merge or snapshot is publishing,
//!   kept until it is proven, so a full record of level-0 versions never waits on itself;
//! - **tip:** the newest proven level-0 version, so a boot after the staging directory is lost
//!   still proves the replica's newest file;
//! - **covers:** the proven outputs above level 0, pinned by version, a bounded chain: a cover stays
//!   pinned until one at its level or above holds its range, so a later disjoint cover never
//!   unpins it. Retention cites them before it deletes a file, and a boot proves them.
//!
//! A proven version leaves pending at once: while the engine runs it holds the proof, and the
//! staged copy (synced before its put) is the evidence a merge reads until a cover takes it in.

use std::num::NonZeroUsize;

use lsr_ltx::FileChecksum;

use crate::layout::{FileKey, Level};

/// Whether pinning `cover` unpins `held`: a cover at its level or above that holds its range.
fn replaces(cover: FileKey, held: FileKey) -> bool {
    cover.level() >= held.level()
        && cover.range().min() <= held.range().min()
        && cover.range().max() >= held.range().max()
}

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

/// A version the record holds in memory, not yet synced: what [`Record::append`] gives, which
/// only the record file's sync ([`log::RecordLog::durable`]) turns into a [`Durable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Appended(Version);

/// A version the record file holds durably: the one thing a publish of it may be given. Only a
/// synced write of the record makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Durable(Version);

impl Durable {
    /// The version the record holds.
    pub(crate) const fn version(&self) -> Version {
        self.0
    }
}

#[cfg(test)]
impl Durable {
    /// The durable value of `version`, for the model to find the one a put was given.
    pub(crate) const fn of(version: Version) -> Self {
        Self(version)
    }

    /// An append taken as synced, for the model, which has no file.
    pub(crate) const fn assumed(appended: Appended) -> Self {
        Self(appended.0)
    }
}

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
    /// Pinned covers at most.
    chain: NonZeroUsize,
    pending: Vec<Version>,
    /// The output above level 0 a merge or snapshot is publishing, until it is proven.
    output: Option<Version>,
    tip: Option<Version>,
    covers: Vec<Version>,
}

impl Record {
    /// An empty record of `slots` versions and at most `chain` pinned covers; `None` below two
    /// slots, which leaves no level-0 slot beside the merge output's, or with no room for a cover.
    /// The chain must hold every level's covers between two compactions of the level above
    /// (with Go's intervals, 10 level-1, 12 level-2 and 24 level-3 covers and the snapshot), or
    /// merges wait for the level above.
    pub(crate) fn new(slots: usize, chain: usize) -> Option<Self> {
        let slots = NonZeroUsize::new(slots).filter(|slots| slots.get() >= 2)?;
        let chain = NonZeroUsize::new(chain)?;
        Some(Self {
            slots,
            chain,
            pending: Vec::new(),
            output: None,
            tip: None,
            covers: Vec::new(),
        })
    }

    /// Appends `version` before its put. A level-0 version takes a pending slot, and fails with
    /// [`Full`] when none is left. An output above level 0 takes the last slot, and fails while
    /// another output there is unproven: its put may still land, so its witness must stay.
    pub(crate) fn append(&mut self, version: Version) -> Result<Appended, Full> {
        if self.pending.contains(&version) || self.output == Some(version) {
            return Ok(Appended(version));
        }
        if version.key.level() != Level::ZERO {
            let replaces_one = self
                .covers
                .iter()
                .any(|held| replaces(version.key, held.key));
            if self.output.is_some() || (self.covers.len() >= self.chain.get() && !replaces_one) {
                return Err(Full);
            }
            self.output = Some(version);
            return Ok(Appended(version));
        }
        if self.pending.len().saturating_add(1) >= self.slots.get() {
            return Err(Full);
        }
        self.pending.push(version);
        Ok(Appended(version))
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
            .chain(self.output.iter())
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

    /// A proven output above level 0 is pinned beside the covers whose ranges it does not hold:
    /// retention cites it, a boot proves it, and an earlier put of a file under it that lands late
    /// is still under a pinned cover.
    fn pin(&mut self, cover: Version) {
        self.covers.retain(|held| !replaces(cover.key, held.key));
        self.covers.push(cover);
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

    /// Whether the record pins exactly `cover`, for the model.
    #[cfg(test)]
    pub(crate) fn pins(&self, cover: Version) -> bool {
        self.covers.contains(&cover)
    }

    /// Whether the record holds `version` in any of its places.
    pub(crate) fn holds(&self, version: Version) -> bool {
        self.pending
            .iter()
            .chain(self.output.iter())
            .chain(self.tip.iter())
            .chain(self.covers.iter())
            .any(|held| *held == version)
    }

    /// A cover holding `input` was proven: a pending level-0 version equal to it is proven
    /// through the cover, and its slot is free.
    pub(crate) fn merged_into_cover(&mut self, input: Version) {
        if self.pending.contains(&input) {
            self.proven(input);
        }
    }

    /// Whether a level-0 version not yet held would find no slot.
    pub(crate) fn level_zero_full(&self) -> bool {
        self.pending.len().saturating_add(1) >= self.slots.get()
    }

    /// This record at another capacity, when its entries fit it.
    pub(crate) fn resized(&self, slots: NonZeroUsize, chain: NonZeroUsize) -> Option<Self> {
        let mut resized = Self::new(slots.get(), chain.get())?;
        if self.pending.len() >= slots.get() || self.covers.len() > chain.get() {
            return None;
        }
        resized.pending.clone_from(&self.pending);
        resized.output = self.output;
        resized.tip = self.tip;
        resized.covers.clone_from(&self.covers);
        Some(resized)
    }

    fn proven(&mut self, version: Version) -> Own {
        self.pending.retain(|held| *held != version);
        if self.output == Some(version) {
            self.output = None;
            self.pin(version);
        }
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

mod image;
pub(crate) mod log;

#[cfg(test)]
mod tests;
