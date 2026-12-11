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
//!   kept until its put is settled, so a full record of level-0 versions never waits on itself;
//! - **outstanding:** outputs whose put got no answer that settles it (a timeout, a lost
//!   connection, a 5xx, a crash): each may still land, so its witness stays, but it frees the
//!   output slot for the next output. A bounded set; a new output waits while it is full. A
//!   level-0 version with no answer settles the same ways, in its pending slot;
//! - **tip:** the newest proven level-0 version, so a boot after the staging directory is lost
//!   still proves the replica's newest file;
//! - **covers:** the proven outputs above level 0, pinned by version, a bounded chain: a cover stays
//!   pinned until one at its level or above holds its range, so a later disjoint cover never
//!   unpins it. Retention cites them before it deletes a file, and a boot proves them.
//!
//! A proven version leaves pending at once: while the engine runs it holds the proof, and the
//! staged copy (synced before its put) is the evidence a merge reads until a cover takes it in.
//!
//! How an output's put settles:
//! - **acknowledged:** proven and pinned. The record file is written at once, so a crash right
//!   after cannot bring back an output slot that waits on a put already answered.
//! - **refused or rejected** (a create-only refusal, or a rejection that left nothing under the
//!   key): the witness of that attempt goes, and whatever holds the key stays unclaimed.
//! - **no settling answer:** the witness moves to the outstanding set, and leaves it only on
//!   proof that it landed (a whole verified read the engine makes anyway), on proof that it
//!   cannot land (its multipart upload's abort was answered, or another proven version of the
//!   engine's holds its create-only key), or once the engine's clock passes the age bound. The
//!   bound is a guess: a put that lands after it is unwitnessed, so it is judged another
//!   writer's and the engine stops. A wrong bound costs a stop, never wrong data.
//!
//! A process that dies with an output in its slot never heard that put's answer: loading the
//! record moves it to the outstanding set ([`Record::booted`]).

use std::num::NonZeroUsize;

use lsr_ltx::FileChecksum;

use std::time::Duration;

use lsr_ltx::Timestamp;

use crate::layout::{FileKey, Level};
use image::Capacity;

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

/// A level-0 version appended and not yet proven, and when the record heard its put go
/// unanswered, if it did since the version was last appended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Pending {
    version: Version,
    unanswered: Option<Timestamp>,
}

/// An output whose put got no settling answer, and when the record heard so.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Outstanding {
    version: Version,
    since: Timestamp,
}

/// The record of versions this engine may have published.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Record {
    slots: NonZeroUsize,
    /// Pinned covers at most.
    chain: NonZeroUsize,
    /// Outstanding outputs at most.
    unsettled: NonZeroUsize,
    pending: Vec<Pending>,
    /// The output above level 0 a merge or snapshot is publishing, until its put settles.
    output: Option<Version>,
    outstanding: Vec<Outstanding>,
    tip: Option<Version>,
    covers: Vec<Version>,
}

impl Record {
    /// An empty record of `slots` versions, at most `chain` pinned covers and at most `unsettled`
    /// outstanding outputs; `None` below two slots, which leaves no level-0 slot beside the merge
    /// output's, or with no room for a cover or an outstanding output.
    /// The chain must hold every level's covers between two compactions of the level above
    /// (with Go's intervals, 10 level-1, 12 level-2 and 24 level-3 covers and the snapshot), or
    /// merges wait for the level above.
    pub(crate) fn new(slots: usize, chain: usize, unsettled: usize) -> Option<Self> {
        Self::with(Capacity {
            slots: NonZeroUsize::new(slots)?,
            chain: NonZeroUsize::new(chain)?,
            unsettled: NonZeroUsize::new(unsettled)?,
        })
    }

    /// An empty record of `capacity`; `None` below two slots.
    pub(crate) fn with(capacity: Capacity) -> Option<Self> {
        let Capacity {
            slots,
            chain,
            unsettled,
        } = capacity;
        if slots.get() < 2 {
            return None;
        }
        Some(Self {
            slots,
            chain,
            unsettled,
            pending: Vec::new(),
            output: None,
            outstanding: Vec::new(),
            tip: None,
            covers: Vec::new(),
        })
    }

    /// Appends `version` before its put. A level-0 version takes a pending slot, and fails with
    /// [`Full`] when none is left. An output above level 0 takes the last slot, and fails while
    /// another output's put there is unsettled, or while the outstanding set has no room for this
    /// one should its put go unanswered: a witness of a put that may still land must stay.
    pub(crate) fn append(&mut self, version: Version) -> Result<Appended, Full> {
        if self.output == Some(version) {
            return Ok(Appended(version));
        }
        // A retry of a version held: its put is in flight again, so its age starts over.
        if let Some(held) = self.pending.iter_mut().find(|held| held.version == version) {
            held.unanswered = None;
            return Ok(Appended(version));
        }
        if self.outstanding.iter().any(|held| held.version == version) {
            if self.output.is_some() {
                return Err(Full);
            }
            self.outstanding.retain(|held| held.version != version);
            self.output = Some(version);
            return Ok(Appended(version));
        }
        if version.key.level() != Level::ZERO {
            let replaces_one = self
                .covers
                .iter()
                .any(|held| replaces(version.key, held.key));
            if self.output.is_some()
                || self.outstanding.len() >= self.unsettled.get()
                || (self.covers.len() >= self.chain.get() && !replaces_one)
            {
                return Err(Full);
            }
            self.output = Some(version);
            return Ok(Appended(version));
        }
        if self.pending.len().saturating_add(1) >= self.slots.get() {
            return Err(Full);
        }
        self.pending.push(Pending {
            version,
            unanswered: None,
        });
        Ok(Appended(version))
    }

    /// The store answered the put of `durable`: it is the engine's own.
    pub(crate) fn acknowledged(&mut self, durable: Durable) -> Own {
        self.proven(durable.0)
    }

    /// The store answered that the put of `durable` did not land: a create-only refusal, or a
    /// rejection that left nothing under the key. That attempt's witness goes; an earlier attempt
    /// still outstanding keeps its own.
    pub(crate) fn not_landed(&mut self, durable: Durable) {
        if self.output == Some(durable.0) {
            self.output = None;
        }
    }

    /// The put of `durable` got no answer that settles it, heard at `now`: an output's witness
    /// moves to the outstanding set, and the output slot is free. A level-0 version stays in its
    /// pending slot, and ages there.
    pub(crate) fn unanswered(&mut self, durable: Durable, now: Timestamp) {
        if self.output == Some(durable.0) {
            self.output = None;
            self.outstand(durable.0, now);
        }
        for held in &mut self.pending {
            if held.version == durable.0 && held.unanswered.is_none() {
                held.unanswered = Some(now);
            }
        }
    }

    /// The store answered the abort of the multipart upload of `version`: it never lands.
    pub(crate) fn aborted(&mut self, version: Version) {
        self.outstanding.retain(|held| held.version != version);
        if self.output == Some(version) {
            self.output = None;
        }
    }

    /// The keys under an unsettled witness (an output or level-0 version whose put got no answer
    /// that settles it): a listing settles each, by its absence or by a whole verified read.
    pub(crate) fn unsettled_keys(&self) -> Vec<FileKey> {
        let pending = self
            .pending
            .iter()
            .filter(|held| held.unanswered.is_some())
            .map(|held| held.version.key);
        let mut keys: Vec<FileKey> = Vec::new();
        for key in self
            .outstanding
            .iter()
            .map(|held| held.version.key)
            .chain(pending)
        {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        keys
    }

    /// A listing that began at `listed_at` shows `key` absent: every unsettled witness there heard
    /// of `bound` or longer before it is cleared. The one guess the record makes: such a put
    /// never lands. If it does, it is unwitnessed, judged another writer's, and the engine stops.
    pub(crate) fn absent(&mut self, key: FileKey, listed_at: Timestamp, bound: Duration) {
        self.clear_due(key, None, listed_at, bound);
    }

    /// A listing that began at `listed_at` shows `seen`'s key present under an unsettled
    /// witness, and a whole verified read of it found `seen`: proven as any read is. A snapshot's
    /// key holding another own version also clears the attempts there heard of `bound` or longer
    /// before the listing, as an absent key does.
    ///
    /// # Errors
    /// [`Unproven`]: the object is not a version the record holds.
    pub(crate) fn read_back(
        &mut self,
        seen: Verified,
        listed_at: Timestamp,
        bound: Duration,
    ) -> Result<Own, Unproven> {
        let own = self.prove(seen)?;
        self.clear_due(seen.0.key, Some(seen.0), listed_at, bound);
        Ok(own)
    }

    fn clear_due(&mut self, key: FileKey, but: Option<Version>, at: Timestamp, bound: Duration) {
        let due = |version: Version, since: Timestamp| {
            version.key == key && Some(version) != but && since.saturating_add(bound) <= at
        };
        self.outstanding
            .retain(|held| !due(held.version, held.since));
        self.pending.retain(|held| {
            held.unanswered
                .is_none_or(|since| !due(held.version, since))
        });
    }

    /// Whether some unsettled witness has not yet waited `bound` at `now`, for the model.
    #[cfg(test)]
    pub(crate) fn waiting(&self, now: Timestamp, bound: Duration) -> bool {
        let young = |since: Timestamp| since.saturating_add(bound) > now;
        self.outstanding.iter().any(|held| young(held.since))
            || self
                .pending
                .iter()
                .any(|held| held.unanswered.is_some_and(young))
    }

    /// A process loaded the record at `now`: whatever it holds unproven was sent, if at all, by a
    /// process that never heard the answer. Each ages from now on this process's clock.
    pub(crate) fn booted(&mut self, now: Timestamp) {
        for held in &mut self.outstanding {
            held.since = now;
        }
        for held in &mut self.pending {
            held.unanswered = Some(now);
        }
        if let Some(version) = self.output.take() {
            self.outstand(version, now);
        }
    }

    fn outstand(&mut self, version: Version, since: Timestamp) {
        // The bound holds by construction: an output is appended only while the set has room.
        if !self.outstanding.iter().any(|held| held.version == version) {
            self.outstanding.push(Outstanding { version, since });
        }
    }

    /// Every version the record holds.
    fn held(&self) -> impl Iterator<Item = &Version> {
        self.pending
            .iter()
            .map(|held| &held.version)
            .chain(self.output.iter())
            .chain(self.outstanding.iter().map(|held| &held.version))
            .chain(self.tip.iter())
            .chain(self.covers.iter())
    }

    /// Judges a verified read of a replica object against every version the record holds.
    pub(crate) fn prove(&mut self, seen: Verified) -> Result<Own, Unproven> {
        let version = seen.0;
        if self.holds(version) {
            return Ok(self.proven(version));
        }
        let same_key = self.held().any(|witness| witness.key == version.key);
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
        self.held().any(|held| *held == version)
    }

    /// A cover holding `input` was proven: a pending level-0 version equal to it is proven
    /// through the cover, and its slot is free.
    pub(crate) fn merged_into_cover(&mut self, input: Version) {
        if self.pending.iter().any(|held| held.version == input) {
            self.proven(input);
        }
    }

    /// Whether a level-0 version not yet held would find no slot.
    pub(crate) fn level_zero_full(&self) -> bool {
        self.pending.len().saturating_add(1) >= self.slots.get()
    }

    /// The capacity the record is sized for.
    pub(crate) const fn capacity(&self) -> Capacity {
        Capacity {
            slots: self.slots,
            chain: self.chain,
            unsettled: self.unsettled,
        }
    }

    /// This record at another capacity, when its entries fit it.
    pub(crate) fn resized(&self, capacity: Capacity) -> Option<Self> {
        let mut resized = Self::with(capacity)?;
        if self.pending.len() >= capacity.slots.get()
            || self.covers.len() > capacity.chain.get()
            || self.outstanding.len() > capacity.unsettled.get()
        {
            return None;
        }
        resized.pending.clone_from(&self.pending);
        resized.output = self.output;
        resized.outstanding.clone_from(&self.outstanding);
        resized.tip = self.tip;
        resized.covers.clone_from(&self.covers);
        Some(resized)
    }

    fn proven(&mut self, version: Version) -> Own {
        self.pending.retain(|held| held.version != version);
        let outstood = self.outstanding.len();
        self.outstanding.retain(|held| held.version != version);
        if self.output == Some(version) || self.outstanding.len() < outstood {
            if self.output == Some(version) {
                self.output = None;
            }
            self.pin(version);
        }
        // Puts are create-only but for snapshots: another attempt at this key that may still land
        // will be refused, so it never lands.
        if !version.key.level().is_snapshot() {
            self.outstanding
                .retain(|held| held.version.key != version.key);
            self.pending.retain(|held| held.version.key != version.key);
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
