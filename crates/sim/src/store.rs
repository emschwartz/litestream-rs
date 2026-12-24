//! Store wrappers: faults, crash points, ground truth and power loss.
//!
//! Each wrapper is an [`ObjectStore`] over another. The simulator stacks them
//! as `Faults<YieldEachCall<Recorder<Volatile<MemStore>>>>` for the staging directory and
//! `Faults<YieldEachCall<Recorder<MemStore>>>` for the replica, and keeps a plain `MemStore`
//! handle to the same state: the oracle's restores read through that handle, so
//! no fault or yield ever touches a check.
//!
//! - [`Faults`] fails calls on a schedule. Faults live here so the raw store
//!   stays clean. It also says how wide a batch may be, so callers take
//!   their batched paths, and runs each batch one item at a time, last item
//!   first, results in order: out of order as a concurrent store would be,
//!   and the same order every run.
//! - [`YieldEachCall`] returns `Pending` once before every call, which is what makes
//!   each store call a crash point for the executor.
//! - [`Recorder`] records what the store really did, below the faults, so a commit
//!   that a fault turned into an error still shows as published. The code under
//!   test never reads it.
//! - [`Volatile`] tracks which staged files are not yet durable, for a power loss.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use lsr_core::WriteMode;
use lsr_core::{
    Again, BatchKind, BoxFuture, CorruptCause, Entropy, FileInfo, FileKey, Flight, Level, ListAt,
    Listing, ObjectStore, Opened, PageLimit, ReadLen, Reread, Rest, SeededEntropy, Seen,
    StoreError, StoreOp, Upload,
};
use lsr_core::{Clock, CreatedAt, FakeClock};
use lsr_ltx::{HEADER_LEN, Header, INDEX_TAIL_LEN, Timestamp, Txid, TxidRange, WalOrigin};

/// Whether `key` is a single-transaction file uploaded from staging: any level-0 file, or the
/// initial `[1, 1]` base uploaded straight to level 9 (Go v0.5.21 #1514).
pub(crate) fn is_uploaded_tx(key: FileKey) -> bool {
    key.level() == Level::ZERO || key == FileKey::new(Level::SNAPSHOT, TxidRange::single(Txid::MIN))
}

/// The key in the staging store corresponding to an uploaded transaction `key`.
pub(crate) fn staged_key_of(key: FileKey) -> FileKey {
    if key == FileKey::new(Level::SNAPSHOT, TxidRange::single(Txid::MIN)) {
        FileKey::new(Level::ZERO, TxidRange::single(Txid::MIN))
    } else {
        key
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // No guarded section panics, so poison carries no half-written state.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn bump(count: &mut u64) {
    *count = count.saturating_add(1);
}

/// What a scheduled fault does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultShape {
    /// The call fails before it has any effect: a commit that fails this way
    /// publishes nothing.
    Error(StoreError),
    /// The commit publishes the object and then fails: the response was lost,
    /// or the directory sync failed after the rename. Counted over commits, and
    /// meaningful for `StoreOp::Upload` only.
    ErrorAfterPublish(StoreError),
    /// The commit publishes the object one byte short, its last byte lost,
    /// and acknowledges it with the size it holds: a short write the store
    /// took as whole. Without [`Faults::corrupting_through`] the object stays
    /// whole and only the reported size is short. Counted over commits,
    /// `StoreOp::Upload` only.
    SizeMismatch,
    /// The commit publishes the object and then reports that the store holds
    /// other bytes than were sent (an ETag that does not match). The object
    /// stays as it is. Counted over commits, `StoreOp::Upload` only.
    ChecksumMismatch,
    /// As [`FaultShape::ChecksumMismatch`], and the published object has one
    /// byte changed, so its size is right and its content is wrong: a
    /// single-request upload a store acknowledged and damaged. Needs
    /// [`Faults::corrupting_through`]. Counted over commits, `StoreOp::Upload`
    /// only.
    CorruptPublish,
    /// The read returns its bytes with the lowest bit of the byte at object
    /// offset `at` flipped, or of its first byte when it starts past `at` (a
    /// boot compares a file by its last bytes alone); one that ends before
    /// `at` is honest. The stored bytes are untouched. `StoreOp::Read` only.
    FlipByteOnRead {
        /// The object offset of the byte.
        at: u64,
    },
    /// Every `remove_scratch` (the boot's sweep of leftover uploads) fails with the error,
    /// until healed. Draws nothing from the seed and counts as no call, so no schedule that
    /// does not use it moves; the scheduled operation is ignored.
    Scratch(StoreError),
    /// The call hangs until the client gives up, then fails as the S3 client fails a request
    /// that timed out ([`timed_out`]), and publishes nothing: the tick's later clock reads are
    /// the client's timeout later ([`Faults::hanging_through`]). Counted over calls of the
    /// operation, as [`FaultShape::Error`] is.
    Hang,
    /// As [`FaultShape::Hang`], after the commit published the object: the answer never came.
    /// Counted over commits, `StoreOp::Upload` only.
    HangAfterPublish,
    /// From the scheduled call on, every call of the operation hangs as [`FaultShape::Hang`]
    /// does, until released or healed: an endpoint that stopped answering.
    HangEvery,
    /// From the scheduled call on, every call of the operation fails with
    /// `err` with probability `per_mille` in a thousand, drawn from the seed.
    Rate {
        /// The chance per call, out of 1000.
        per_mille: u16,
        /// The error.
        err: StoreError,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Call {
    List,
    Read,
    Begin,
    Write,
    Commit,
    Delete,
}

impl Call {
    const fn op(self) -> StoreOp {
        match self {
            Self::List => StoreOp::List,
            Self::Read => StoreOp::Read,
            Self::Begin | Self::Write | Self::Commit => StoreOp::Upload,
            Self::Delete => StoreOp::Delete,
        }
    }
}

enum Verdict {
    Pass,
    Fail(StoreError),
    AfterPublish(StoreError),
    SizeMismatch,
    Checksum,
    Corrupt,
    Flip(u64),
}

#[derive(Debug)]
struct Entry {
    op: StoreOp,
    nth: u32,
    shape: FaultShape,
    fired: bool,
    /// Calls it failed or changed: once for a one-shot fault, any number for
    /// a rate.
    hits: u32,
}

#[derive(Debug)]
struct FaultState {
    // Each call a scheduled fault failed or changed, by its operation and the key it was for:
    // what tells which task's request failed.
    failed: Vec<(StoreOp, Option<FileKey>)>,
    lists: u32,
    reads: u32,
    uploads: u32,
    deletes: u32,
    commits: u32,
    schedule: Vec<Entry>,
    rng: SeededEntropy,
    damaged: Vec<FileKey>,
    // Objects a corrupt publish changed and level-0 objects a size mismatch left short, with the
    // digest of what the store then held: damage only while it holds those bytes.
    spoiled: Vec<(FileKey, Option<u64>)>,
    rejected: Vec<FileKey>,
    // Objects a size mismatch left one byte short, while they are.
    short: Vec<FileKey>,
    // Short objects whose delete has begun and not returned: a crash that drops the call
    // leaves them in the store, as a failed delete would.
    deleting: Vec<FileKey>,
    // Short objects a crash left in the store by cutting their delete off, that a later delete
    // removed: damage the store held between the two, which `dealt` keeps counting.
    kept_then_removed: Vec<FileKey>,
    // Objects a flipped byte reached on a read, once per such read.
    flipped: Vec<FileKey>,
    // With `positions` set: every flipped read, every honest read of a key a read came back
    // flipped for before, and every upload begun and landed, in order.
    seen: Vec<KeyCall>,
    // Which process's engine is reading ([`FaultHandle::begin_life`]).
    life: u32,
    // The recorder whose length places each flipped read ([`Faults::positioned_by`]).
    positions: Option<RecorderLog>,
    // Reads, listings and created-at times one batch may hold.
    widths: [NonZeroUsize; 3],
    // Batch calls that held more than one item.
    batched: u32,
    // Where a hung call's wait goes, and how long the client waits before it gives up.
    hang: Option<(crate::clock::Stall, u64)>,
    // Calls that hung.
    hung: u32,
}

/// The error the S3 client returns for a request that got no answer before its timeout: the
/// store's own mapping of a transport timeout, so a hang fails exactly as the client fails it.
#[must_use]
pub fn timed_out(op: StoreOp) -> StoreError {
    lsr_store_s3::classify_transport(op, &lsr_store_s3::TransportError::Timeout)
}

impl FaultState {
    /// Notes a read of `key` that returned, `flipped` when a flipped byte reached it.
    fn note_read(&mut self, key: FileKey, what: Saw) {
        let flipped = what == Saw::TornRead;
        if flipped {
            self.flipped.push(key);
        }
        let Some(log) = &self.positions else {
            return;
        };
        if flipped || self.flipped.contains(&key) {
            self.seen.push(KeyCall {
                at: log.len(),
                key,
                life: self.life,
                what,
            });
        }
    }

    /// Notes an upload of `key` begun, whether or not a fault fails it; where in `seen` it went.
    fn note_begin(&mut self, key: FileKey) -> Option<usize> {
        let at = self.positions.as_ref()?.len();
        self.seen.push(KeyCall {
            at,
            key,
            life: self.life,
            what: Saw::Begin,
        });
        Some(self.seen.len().saturating_sub(1))
    }

    /// Notes that the upload begun at `begun` in `seen` committed and was answered.
    fn note_landed(&mut self, key: FileKey, begun: usize) {
        let Some(log) = &self.positions else {
            return;
        };
        self.seen.push(KeyCall {
            at: log.len(),
            key,
            life: self.life,
            what: Saw::Landed { begun },
        });
    }

    /// Notes that the put of `key` the recorder just took is reported failed or wrong.
    fn note_doubted(&self, key: &FileKey) {
        if let Some(log) = &self.positions {
            log.doubt_newest_put(key);
        }
    }

    fn count(&mut self, op: StoreOp) -> &mut u32 {
        match op {
            StoreOp::List => &mut self.lists,
            StoreOp::Read => &mut self.reads,
            StoreOp::Upload => &mut self.uploads,
            StoreOp::Delete => &mut self.deletes,
        }
    }

    /// Counts the call and returns the first scheduled fault it triggers.
    fn decide(&mut self, call: Call, key: Option<FileKey>) -> Verdict {
        let op = call.op();
        let verdict = self.decide_op(call);
        if !matches!(verdict, Verdict::Pass) {
            self.failed.push((op, key));
        }
        verdict
    }

    fn decide_op(&mut self, call: Call) -> Verdict {
        let op = call.op();
        let seen = {
            let slot = self.count(op);
            let seen = *slot;
            *slot = seen.saturating_add(1);
            seen
        };
        let commit_seen = (call == Call::Commit).then(|| {
            let seen = self.commits;
            self.commits = seen.saturating_add(1);
            seen
        });
        let Self {
            schedule,
            rng,
            hang,
            hung,
            ..
        } = self;
        for entry in schedule.iter_mut().filter(|e| !e.fired && e.op == op) {
            let hit = match &entry.shape {
                FaultShape::Error(err) => (seen == entry.nth).then(|| Verdict::Fail(err.clone())),
                FaultShape::ErrorAfterPublish(err) => {
                    (commit_seen == Some(entry.nth)).then(|| Verdict::AfterPublish(err.clone()))
                }
                FaultShape::SizeMismatch => {
                    (commit_seen == Some(entry.nth)).then_some(Verdict::SizeMismatch)
                }
                FaultShape::ChecksumMismatch => {
                    (commit_seen == Some(entry.nth)).then_some(Verdict::Checksum)
                }
                FaultShape::CorruptPublish => {
                    (commit_seen == Some(entry.nth)).then_some(Verdict::Corrupt)
                }
                FaultShape::FlipByteOnRead { at } => {
                    (call == Call::Read && seen == entry.nth).then_some(Verdict::Flip(*at))
                }
                FaultShape::Hang => (seen == entry.nth).then(|| Verdict::Fail(timed_out(op))),
                FaultShape::HangAfterPublish => {
                    (commit_seen == Some(entry.nth)).then(|| Verdict::AfterPublish(timed_out(op)))
                }
                FaultShape::HangEvery => (seen >= entry.nth).then(|| Verdict::Fail(timed_out(op))),
                FaultShape::Scratch(_) => None,
                FaultShape::Rate { per_mille, err } => (seen >= entry.nth
                    && rng.below(1000) < u64::from(*per_mille))
                .then(|| Verdict::Fail(err.clone())),
            };
            if let Some(verdict) = hit {
                let hangs = matches!(
                    entry.shape,
                    FaultShape::Hang | FaultShape::HangAfterPublish | FaultShape::HangEvery
                );
                entry.fired =
                    !matches!(entry.shape, FaultShape::Rate { .. } | FaultShape::HangEvery);
                entry.hits = entry.hits.saturating_add(1);
                if hangs {
                    *hung = hung.saturating_add(1);
                    if let Some((stall, millis)) = hang.as_ref() {
                        stall.add(*millis);
                    }
                }
                return verdict;
            }
        }
        Verdict::Pass
    }
}

/// A call on one replica object, as [`FaultHandle::seen`] keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyCall {
    /// The recorder's length when the call was made or returned: it came after that many events.
    pub at: usize,
    /// The object.
    pub key: FileKey,
    /// The process whose engine made the call ([`FaultHandle::begin_life`]).
    pub life: u32,
    /// What the call was.
    pub what: Saw,
}

/// What a [`KeyCall`] call was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Saw {
    /// A read that returned the object's bytes.
    HonestRead,
    /// A read that returned with a flipped byte.
    TornRead,
    /// A read that failed, here or in the store below.
    FailedRead,
    /// An upload begun, placed before it was sent.
    Begin,
    /// The upload begun at index `begun` committed and was answered: its put is the recorder's
    /// event just before [`KeyCall::at`].
    Landed {
        /// The upload's [`Saw::Begin`], as an index into [`FaultHandle::seen`].
        begun: usize,
    },
}

/// Schedules faults after the wrapper is built, and reads its call counts.
#[derive(Clone, Debug)]
pub struct FaultHandle {
    state: Arc<Mutex<FaultState>>,
    raw: Option<crate::remote::Bucket>,
}

impl FaultHandle {
    /// Schedules `shape` for the `nth` call of `op` (counted from the start,
    /// zero-based; see [`FaultShape`] for what `nth` counts per shape).
    pub fn push(&self, op: StoreOp, nth: u32, shape: FaultShape) {
        lock(&self.state).schedule.push(Entry {
            op,
            nth,
            shape,
            fired: false,
            hits: 0,
        });
    }

    /// Schedules `shape` `ahead` calls from now (0: the next call).
    pub fn push_in(&self, op: StoreOp, ahead: u32, shape: FaultShape) {
        let mut state = lock(&self.state);
        let base = match shape {
            FaultShape::ErrorAfterPublish(_)
            | FaultShape::SizeMismatch
            | FaultShape::ChecksumMismatch
            | FaultShape::CorruptPublish
            | FaultShape::HangAfterPublish => state.commits,
            FaultShape::Error(_)
            | FaultShape::FlipByteOnRead { .. }
            | FaultShape::Rate { .. }
            | FaultShape::Hang
            | FaultShape::HangEvery
            | FaultShape::Scratch(_) => *state.count(op),
        };
        state.schedule.push(Entry {
            op,
            nth: base.saturating_add(ahead),
            shape,
            fired: false,
            hits: 0,
        });
    }

    /// How many calls of `op` have been made.
    #[must_use]
    pub fn calls(&self, op: StoreOp) -> u32 {
        *lock(&self.state).count(op)
    }

    /// The objects a [`FaultShape::CorruptPublish`] changed, and those a
    /// [`FaultShape::SizeMismatch`] left short that the engine keeps: after a
    /// level-0 write, which it must not delete, or after any other write whose
    /// delete failed or was cut off by a crash before it returned. In order: where the damage really landed, whatever the
    /// scenario meant to hit.
    ///
    /// A changed object, or a short level-0 one, counts while the bucket holds those bytes, whatever
    /// wrote the key again: a retry, one whose answer was lost, or a request that landed late.
    #[must_use]
    pub fn damaged(&self) -> Vec<FileKey> {
        let short = lock(&self.state).spoiled.clone();
        let landed = self.raw.as_ref().map(crate::remote::Bucket::landed);
        let mut damaged: Vec<FileKey> = short
            .into_iter()
            .filter(|(key, short)| {
                landed
                    .as_ref()
                    .is_some_and(|at| short.is_some() && at(key) == *short)
            })
            .map(|(key, _)| key)
            .collect();
        let state = lock(&self.state);
        damaged.extend(state.damaged.iter().chain(&state.deleting));
        damaged
    }

    /// Every object the store damaged so far, [`Self::damaged`] and those written again or
    /// deleted since, each once, in the order it was first damaged: the list only grows, so a
    /// caller may compare lengths to tell whether new damage came.
    #[must_use]
    pub fn dealt(&self) -> Vec<FileKey> {
        let state = lock(&self.state);
        let short = state.spoiled.iter().map(|(key, _)| key);
        let mut dealt: Vec<FileKey> = Vec::new();
        for key in short
            .chain(&state.damaged)
            .chain(&state.deleting)
            .chain(&state.kept_then_removed)
        {
            if !dealt.contains(key) {
                dealt.push(*key);
            }
        }
        dealt
    }

    /// Calls the fault [`Self::hold`] or [`Self::held`] placed as `held` failed or changed so far.
    #[must_use]
    pub fn hits_of(&self, held: HeldFault) -> u32 {
        lock(&self.state)
            .schedule
            .get(held.0)
            .map_or(0, |entry| entry.hits)
    }

    /// Each call a scheduled fault failed or changed, oldest first: its operation and the key it
    /// was for (none for a listing).
    #[must_use]
    pub fn failed(&self) -> Vec<(StoreOp, Option<FileKey>)> {
        lock(&self.state).failed.clone()
    }

    /// Every scheduled fault that failed or changed at least one call, with
    /// how many it did.
    #[must_use]
    pub fn hits(&self) -> Vec<(StoreOp, FaultShape, u32)> {
        lock(&self.state)
            .schedule
            .iter()
            .filter(|e| e.hits > 0)
            .map(|e| (e.op, e.shape.clone(), e.hits))
            .collect()
    }

    /// The objects a commit published and then reported as failed or wrong,
    /// in order: the engine may distrust and delete each.
    #[must_use]
    pub fn rejected(&self) -> Vec<FileKey> {
        lock(&self.state).rejected.clone()
    }

    /// The objects a [`FaultShape::FlipByteOnRead`] reached, once per read it
    /// changed: a read that returned other bytes than the store holds.
    #[must_use]
    pub fn flipped(&self) -> Vec<FileKey> {
        lock(&self.state).flipped.clone()
    }

    /// The reads [`Self::flipped`] lists, every honest read of a key one of them reached before
    /// it, and every upload begun and every one answered as landed, in order, once
    /// [`Faults::positioned_by`] named a recorder.
    #[must_use]
    pub fn seen(&self) -> Vec<KeyCall> {
        lock(&self.state).seen.clone()
    }

    /// Notes that a new process's engine calls from here on: [`KeyCall::life`] tells calls of one
    /// engine from another's.
    pub fn begin_life(&self) {
        let mut state = lock(&self.state);
        state.life = state.life.saturating_add(1);
    }

    /// The process whose engine calls now ([`KeyCall::life`]).
    pub fn life(&self) -> u32 {
        lock(&self.state).life
    }

    /// Lets a batch of `kind` hold `width` items. Callers then take their
    /// batched paths; the batch still runs one item at a time, last item
    /// first (see [`Faults`]), so the run stays deterministic.
    pub fn set_batch_width(&self, kind: BatchKind, width: NonZeroUsize) {
        if let Some(slot) = lock(&self.state).widths.get_mut(width_slot(kind)) {
            *slot = width;
        }
    }

    /// Batch calls that held more than one item.
    #[must_use]
    pub fn batched(&self) -> u32 {
        lock(&self.state).batched
    }

    /// Makes every call of `op` from the next one on fail with `err`, until
    /// [`Self::release`] is given the returned id: a fault that lasts.
    pub fn hold(&self, op: StoreOp, err: StoreError) -> HeldFault {
        self.held(
            op,
            0,
            FaultShape::Rate {
                per_mille: 1000,
                err,
            },
        )
    }

    /// Schedules `shape` `ahead` calls of `op` from now, as [`Self::push_in`] does, and returns
    /// an id [`Self::release`] takes it back with if it has not fired by then.
    pub fn held(&self, op: StoreOp, ahead: u32, shape: FaultShape) -> HeldFault {
        self.push_in(op, ahead, shape);
        HeldFault(lock(&self.state).schedule.len().saturating_sub(1))
    }

    /// Ends a fault [`Self::hold`] began.
    pub fn release(&self, held: HeldFault) {
        if let Some(entry) = lock(&self.state).schedule.get_mut(held.0) {
            entry.fired = true;
        }
    }

    /// Stops every fault that fails at a rate, and every failing sweep.
    pub fn heal(&self) {
        for entry in &mut lock(&self.state).schedule {
            if matches!(
                entry.shape,
                FaultShape::Rate { .. } | FaultShape::Scratch(_) | FaultShape::HangEvery
            ) {
                entry.fired = true;
            }
        }
    }

    /// Drops every fault that has not fired: the one-shot ones the history left unmet, and any
    /// that fail at a rate, so the world holds only what is placed afterwards.
    pub fn cancel_pending(&self) {
        for entry in &mut lock(&self.state).schedule {
            entry.fired = true;
        }
    }

    /// Calls that hung ([`FaultShape::Hang`] and its kin).
    #[must_use]
    pub fn hung(&self) -> u32 {
        lock(&self.state).hung
    }

    /// One-shot faults that have not fired yet.
    #[must_use]
    pub fn pending(&self) -> usize {
        lock(&self.state)
            .schedule
            .iter()
            .filter(|e| {
                !e.fired
                    && !matches!(
                        e.shape,
                        FaultShape::Rate { .. } | FaultShape::Scratch(_) | FaultShape::HangEvery
                    )
            })
            .count()
    }
}

/// A fault [`FaultHandle::hold`] began, for [`FaultHandle::release`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldFault(usize);

/// A store that fails on a seeded schedule.
#[derive(Clone, Debug)]
pub struct Faults<S> {
    inner: S,
    state: Arc<Mutex<FaultState>>,
    volatile: Option<VolatileHandle>,
    raw: Option<crate::remote::Bucket>,
}

impl<S> Faults<S> {
    /// Wraps `inner` with `schedule`; `seed` drives [`FaultShape::Rate`].
    #[must_use]
    pub fn new(inner: S, schedule: Vec<(StoreOp, u32, FaultShape)>, seed: u64) -> Self {
        let schedule = schedule
            .into_iter()
            .map(|(op, nth, shape)| Entry {
                op,
                nth,
                shape,
                fired: false,
                hits: 0,
            })
            .collect();
        let state = FaultState {
            failed: Vec::new(),
            lists: 0,
            reads: 0,
            uploads: 0,
            deletes: 0,
            commits: 0,
            schedule,
            rng: SeededEntropy::new(seed),
            damaged: Vec::new(),
            spoiled: Vec::new(),
            short: Vec::new(),
            deleting: Vec::new(),
            kept_then_removed: Vec::new(),
            flipped: Vec::new(),
            seen: Vec::new(),
            life: 0,
            positions: None,
            rejected: Vec::new(),
            widths: [NonZeroUsize::MIN; 3],
            batched: 0,
            hang: None,
            hung: 0,
        };
        Self {
            inner,
            state: Arc::new(Mutex::new(state)),
            volatile: None,
            raw: None,
        }
    }

    /// Places each call [`FaultHandle::seen`] keeps by the length of `log` when it was made.
    #[must_use]
    pub fn positioned_by(self, log: RecorderLog) -> Self {
        lock(&self.state).positions = Some(log);
        self
    }

    /// Lets [`FaultShape::CorruptPublish`] change the bytes of an object it
    /// published, through a handle to the store under the wrappers.
    #[must_use]
    pub fn corrupting_through(mut self, raw: crate::remote::Bucket) -> Self {
        self.raw = Some(raw);
        self
    }

    /// Lets a hung call ([`FaultShape::Hang`]) spend `timeout` of the tick's time in `stall`,
    /// as a client that waits that long for an answer before it gives up.
    #[must_use]
    pub fn hanging_through(self, stall: crate::clock::Stall, timeout: std::time::Duration) -> Self {
        let millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        lock(&self.state).hang = Some((stall, millis));
        self
    }

    /// Marks a key volatile in `volatile` whenever a commit publishes and then
    /// fails: the staging store's "rename done, sync failed".
    #[must_use]
    pub fn volatile_on_late_error(mut self, volatile: VolatileHandle) -> Self {
        self.volatile = Some(volatile);
        self
    }

    /// The handle for scheduling more faults.
    #[must_use]
    pub fn handle(&self) -> FaultHandle {
        FaultHandle {
            state: Arc::clone(&self.state),
            raw: self.raw.clone(),
        }
    }

    fn note_batch(&self, items: usize) {
        if items > 1 {
            let mut state = lock(&self.state);
            state.batched = state.batched.saturating_add(1);
        }
    }

    fn verdict(&self, call: Call, key: Option<FileKey>) -> Verdict {
        lock(&self.state).decide(call, key)
    }

    /// The error a scheduled [`FaultShape::Scratch`] gives the sweep, if one stands.
    fn scratch_error(&self) -> Option<StoreError> {
        let mut state = lock(&self.state);
        let entry = state
            .schedule
            .iter_mut()
            .find(|e| !e.fired && matches!(e.shape, FaultShape::Scratch(_)))?;
        entry.hits = entry.hits.saturating_add(1);
        match &entry.shape {
            FaultShape::Scratch(err) => Some(err.clone()),
            FaultShape::Error(_)
            | FaultShape::ErrorAfterPublish(_)
            | FaultShape::SizeMismatch
            | FaultShape::ChecksumMismatch
            | FaultShape::CorruptPublish
            | FaultShape::FlipByteOnRead { .. }
            | FaultShape::Hang
            | FaultShape::HangAfterPublish
            | FaultShape::HangEvery
            | FaultShape::Rate { .. } => None,
        }
    }
}

const fn width_slot(kind: BatchKind) -> usize {
    match kind {
        BatchKind::Lists => 0,
        BatchKind::ResolvedCreatedAt => 1,
        BatchKind::Spans => 2,
    }
}

/// An object held open behind [`Faults`]: each read is judged as a read by range is.
#[derive(Debug)]
struct FaultsOpened {
    inner: Box<dyn Opened>,
    state: Arc<Mutex<FaultState>>,
    key: FileKey,
}

impl Opened for FaultsOpened {
    fn info(&self) -> FileInfo {
        self.inner.info()
    }

    fn read(&mut self, offset: u64, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            let verdict = lock(&self.state).decide(Call::Read, Some(self.key));
            if let Verdict::Fail(err) = &verdict {
                failed_read(&self.state, self.key);
                return Err(err.clone());
            }
            let mut bytes = (self.inner.read(offset, len).await)
                .inspect_err(|_| failed_read(&self.state, self.key))?;
            let flipped = matches!(verdict, Verdict::Flip(at) if flip(&mut bytes, offset, at));
            lock(&self.state).note_read(self.key, read_saw(flipped));
            Ok(bytes)
        })
    }
}

/// What a read that returned bytes was.
const fn read_saw(flipped: bool) -> Saw {
    if flipped {
        Saw::TornRead
    } else {
        Saw::HonestRead
    }
}

/// Notes a read of `key` that failed: it breaks a run of torn reads (`docs/decisions/D623.md`).
fn failed_read(state: &Mutex<FaultState>, key: FileKey) {
    lock(state).note_read(key, Saw::FailedRead);
}

/// Flips the byte at object offset `at` of `bytes`, read from `offset`, or the first of them when
/// the read starts past `at`; whether it did, which a read that ends before `at` says no to.
fn flip(bytes: &mut [u8], offset: u64, at: u64) -> bool {
    let index = usize::try_from(at.saturating_sub(offset)).ok();
    match index.and_then(|i| bytes.get_mut(i)) {
        Some(byte) => {
            *byte ^= 1;
            true
        }
        None => false,
    }
}

impl<S: ObjectStore> ObjectStore for Faults<S> {
    type Upload = FaultsUpload<S::Upload>;

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        if let Verdict::Fail(err) = self.verdict(Call::List, None) {
            return Err(err);
        }
        let listing = self.inner.list(level, after, limit).await?;
        Ok(listing)
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        let verdict = self.verdict(Call::Read, Some(*key));
        if let Verdict::Fail(err) = &verdict {
            failed_read(&self.state, *key);
            return Err(err.clone());
        }
        let mut bytes = self
            .inner
            .read(key, offset, len)
            .await
            .inspect_err(|_| failed_read(&self.state, *key))?;
        let flipped = matches!(verdict, Verdict::Flip(at) if flip(&mut bytes, offset, at));
        lock(&self.state).note_read(*key, read_saw(flipped));
        Ok(bytes)
    }

    /// The open itself is no call of the schedule's: each read through what it gives is one,
    /// so a fault lands on the same read whether the store holds the file open or not.
    async fn open(&self, key: &FileKey) -> Result<Option<Box<dyn Opened>>, StoreError> {
        let held = self.inner.open(key).await?.map(|inner| {
            let held: Box<dyn Opened> = Box::new(FaultsOpened {
                inner,
                state: Arc::clone(&self.state),
                key: *key,
            });
            held
        });
        Ok(held)
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        if let Verdict::Fail(err) = self.verdict(Call::Read, Some(file.key)) {
            return Err(err);
        }
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        let verdict = self.verdict(Call::Read, Some(file.key));
        if let Verdict::Fail(err) = &verdict {
            failed_read(&self.state, file.key);
            return Err(err.clone());
        }
        let (mut bytes, created_at) = self
            .inner
            .read_with_created_at(file, len)
            .await
            .inspect_err(|_| failed_read(&self.state, file.key))?;
        let flipped = matches!(verdict, Verdict::Flip(at) if flip(&mut bytes, 0, at));
        lock(&self.state).note_read(file.key, read_saw(flipped));
        Ok((bytes, created_at))
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        // An attempt the engine made counts whether or not it fails here (`docs/decisions/D623.md`).
        let begun = lock(&self.state).note_begin(*key);
        if let Verdict::Fail(err) = self.verdict(Call::Begin, Some(*key)) {
            return Err(err);
        }
        let inner = self
            .inner
            .begin_sized_upload(key, created_at, mode, len)
            .await?;
        Ok(FaultsUpload {
            inner,
            key: *key,
            begun,
            wrote: 0,
            state: Arc::clone(&self.state),
            volatile: self.volatile.clone(),
            raw: self.raw.clone(),
        })
    }

    /// A failed delete of an object a size mismatch left short makes it
    /// damage the store keeps: the engine tried to remove it and could not,
    /// whether this layer failed the delete or the store under it did.
    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        if let Verdict::Fail(err) = self.verdict(Call::Delete, keys.first().copied()) {
            let mut state = lock(&self.state);
            let kept: Vec<FileKey> = keys
                .iter()
                .filter(|key| state.short.contains(key))
                .copied()
                .collect();
            state.damaged.extend(kept);
            return Err(err);
        }
        // Calls are awaited one at a time, so a key still marked deleting when a delete of it
        // begins is one an earlier call left when a crash cut it off.
        let left_by_crash: Vec<FileKey> = {
            let mut state = lock(&self.state);
            let begun: Vec<FileKey> = keys
                .iter()
                .filter(|key| state.short.contains(key))
                .copied()
                .collect();
            let left = begun
                .iter()
                .filter(|key| state.deleting.contains(key))
                .copied()
                .collect();
            state.deleting.extend(begun);
            left
        };
        let deleted = self.inner.delete(keys).await;
        lock(&self.state).deleting.retain(|key| !keys.contains(key));
        if let Err(err) = deleted {
            // The store under the fault layer failed it (an S3 store's request met a provider
            // fault): a short object it was asked to remove is damage it may keep.
            let mut state = lock(&self.state);
            let kept: Vec<FileKey> = keys
                .iter()
                .filter(|key| state.short.contains(key))
                .copied()
                .collect();
            state.damaged.extend(kept);
            return Err(err);
        }
        let mut state = lock(&self.state);
        state.short.retain(|key| !keys.contains(key));
        for key in left_by_crash {
            if !state.kept_then_removed.contains(&key) {
                state.kept_then_removed.push(key);
            }
        }
        Ok(())
    }

    /// Forwarded without a verdict or a yield: the simulator's stores leave no scratch, and a
    /// draw here would move every frozen schedule. Only a scheduled [`FaultShape::Scratch`]
    /// fails it.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        match self.scratch_error() {
            Some(err) => Err(err),
            None => self.inner.remove_scratch().await,
        }
    }

    fn batch_width(&self, kind: BatchKind) -> NonZeroUsize {
        lock(&self.state)
            .widths
            .get(width_slot(kind))
            .copied()
            .unwrap_or(NonZeroUsize::MIN)
    }

    // The batch methods run last item first and return results in order: a
    // real store sends a batch side by side and it finishes in some other
    // order; this one is fixed, so a run replays.

    async fn created_at_many(&self, files: &[FileInfo]) -> Vec<Result<CreatedAt, StoreError>> {
        self.note_batch(files.len());
        let mut out = Vec::with_capacity(files.len());
        for file in files.iter().rev() {
            out.push(self.created_at(file).await);
        }
        out.reverse();
        out
    }

    async fn list_many(
        &self,
        pages: &[ListAt],
        limit: PageLimit,
    ) -> Vec<Result<Listing, StoreError>> {
        self.note_batch(pages.len());
        let mut out = Vec::with_capacity(pages.len());
        for at in pages.iter().rev() {
            out.push(self.list(at.level, at.after, limit).await);
        }
        out.reverse();
        out
    }
}

/// An upload through [`Faults`].
#[derive(Debug)]
pub struct FaultsUpload<U> {
    inner: U,
    key: FileKey,
    // Where `FaultHandle::seen` placed this upload's begin.
    begun: Option<usize>,
    wrote: u64,
    state: Arc<Mutex<FaultState>>,
    volatile: Option<VolatileHandle>,
    raw: Option<crate::remote::Bucket>,
}

fn checksum_mismatch(key: FileKey) -> StoreError {
    StoreError::Corrupt {
        key: Some(key),
        cause: CorruptCause::ChecksumMismatch { part: None },
    }
}

/// Changes one byte in the middle of the published object, keeping its size
/// and its created-at time.
async fn damage(raw: &crate::remote::Bucket, info: &FileInfo) -> Result<(), StoreError> {
    rewrite(raw, info, |bytes| {
        let middle = bytes.len() / 2;
        if let Some(byte) = bytes.get_mut(middle) {
            *byte ^= 0xff;
        }
    })
    .await
}

/// Drops the published object's last byte, keeping its created-at time.
async fn truncate(raw: &crate::remote::Bucket, info: &FileInfo) -> Result<(), StoreError> {
    rewrite(raw, info, |bytes| {
        bytes.pop();
    })
    .await
}

/// Puts the published object back through `edit`, keeping its created-at
/// time.
async fn rewrite(
    raw: &crate::remote::Bucket,
    info: &FileInfo,
    edit: impl FnOnce(&mut Vec<u8>),
) -> Result<(), StoreError> {
    let mut bytes = read_all(raw, &info.key).await?;
    edit(&mut bytes);
    let at = info
        .created_at()
        .map_or(Timestamp::from_unix_millis(0), |created_at| created_at.at());
    let mut up = raw.begin_upload(&info.key, at, WriteMode::Replace).await?;
    up.write(&bytes).await?;
    up.commit().await?;
    Ok(())
}

impl<U: Upload> Upload for FaultsUpload<U> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.write_inner(chunk, None).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        self.write_inner(chunk, Some(again)).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        self.commit_inner().await
    }

    /// Not a call to fault: it sends nothing of its own, and a part's failure comes through
    /// it as the store reports it.
    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.inner.flight(rest).await
    }

    async fn abort(self) -> Result<(), StoreError> {
        self.inner.abort().await
    }
}

async fn write_of<U: Upload>(
    inner: &mut U,
    chunk: &[u8],
    again: Option<&dyn Reread>,
) -> Result<(), StoreError> {
    match again {
        Some(again) => inner.write_from(chunk, again).await,
        None => inner.write(chunk).await,
    }
}

impl<U: Upload> FaultsUpload<U> {
    async fn write_inner(
        &mut self,
        chunk: &[u8],
        again: Option<&dyn Reread>,
    ) -> Result<(), StoreError> {
        if let Verdict::Fail(err) = lock(&self.state).decide(Call::Write, Some(self.key)) {
            return Err(err);
        }
        write_of(&mut self.inner, chunk, again).await?;
        self.wrote = self
            .wrote
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        Ok(())
    }

    async fn commit_inner(self) -> Result<FileInfo, StoreError> {
        let verdict = lock(&self.state).decide(Call::Commit, Some(self.key));
        if matches!(
            verdict,
            Verdict::AfterPublish(_) | Verdict::SizeMismatch | Verdict::Checksum | Verdict::Corrupt
        ) {
            lock(&self.state).rejected.push(self.key);
        }
        match verdict {
            Verdict::Fail(err) => {
                drop(self.inner);
                Err(err)
            }
            Verdict::AfterPublish(err) => {
                self.inner.commit().await?;
                lock(&self.state).note_doubted(&self.key);
                if let Some(volatile) = &self.volatile {
                    volatile.mark_volatile(self.key);
                }
                Err(err)
            }
            Verdict::SizeMismatch => {
                let mut info = self.inner.commit().await?;
                lock(&self.state).note_doubted(&self.key);
                // Not damage the store hid: it said the size, so the engine is
                // told. A level-0 write must not delete it (a delete whose answer
                // is lost may land after the key was written again), so the short
                // object is damage a restore may stop on until the uploader writes
                // the key again. A compaction output or a snapshot must be removed
                // (under the engine's own reason, its inputs or the chain below
                // still covering it), so a restore that meets it stays judged
                // unless that delete failed or a crash cut it off.
                if let Some(raw) = &self.raw {
                    truncate(raw, &info).await?;
                    let held = raw.landed()(&info.key);
                    let mut state = lock(&self.state);
                    let kept = is_uploaded_tx(self.key);
                    if kept {
                        state.spoiled.push((info.key, held));
                    } else {
                        state.short.push(info.key);
                    }
                }
                info.size = info.size.saturating_sub(1);
                Ok(info)
            }
            Verdict::Checksum => {
                self.inner.commit().await?;
                lock(&self.state).note_doubted(&self.key);
                Err(checksum_mismatch(self.key))
            }
            Verdict::Corrupt => {
                let info = self.inner.commit().await?;
                lock(&self.state).note_doubted(&self.key);
                if let Some(raw) = &self.raw {
                    damage(raw, &info).await?;
                    let held = raw.landed()(&info.key);
                    lock(&self.state).spoiled.push((info.key, held));
                }
                Err(checksum_mismatch(self.key))
            }
            Verdict::Pass | Verdict::Flip(_) => {
                let info = self.inner.commit().await?;
                if let Some(begun) = self.begun {
                    lock(&self.state).note_landed(self.key, begun);
                }
                Ok(info)
            }
        }
    }
}

struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// A store whose every call is one await point.
#[derive(Clone, Debug)]
pub struct YieldEachCall<S> {
    inner: S,
}

impl<S> YieldEachCall<S> {
    /// Wraps `inner`.
    #[must_use]
    pub const fn new(inner: S) -> Self {
        Self { inner }
    }
}

/// An object held open behind [`YieldEachCall`].
#[derive(Debug)]
struct YieldOpened(Box<dyn Opened>);

impl Opened for YieldOpened {
    fn info(&self) -> FileInfo {
        self.0.info()
    }

    fn read(&mut self, offset: u64, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            YieldNow(false).await;
            self.0.read(offset, len).await
        })
    }
}

impl<S: ObjectStore> ObjectStore for YieldEachCall<S> {
    type Upload = YieldUpload<S::Upload>;

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        YieldNow(false).await;
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        YieldNow(false).await;
        self.inner.read(key, offset, len).await
    }

    /// No yield for the open: each read through what it gives yields, as a read by range does.
    async fn open(&self, key: &FileKey) -> Result<Option<Box<dyn Opened>>, StoreError> {
        let held = self.inner.open(key).await?.map(|inner| {
            let held: Box<dyn Opened> = Box::new(YieldOpened(inner));
            held
        });
        Ok(held)
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        YieldNow(false).await;
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        YieldNow(false).await;
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        YieldNow(false).await;
        let inner = self
            .inner
            .begin_sized_upload(key, created_at, mode, len)
            .await?;
        Ok(YieldUpload { inner })
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        YieldNow(false).await;
        self.inner.delete(keys).await
    }

    /// Forwarded without a yield, so the await points a schedule counts are unchanged.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }
}

/// An upload through [`YieldEachCall`].
#[derive(Debug)]
pub struct YieldUpload<U> {
    inner: U,
}

impl<U: Upload> Upload for YieldUpload<U> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        YieldNow(false).await;
        self.inner.write(chunk).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        YieldNow(false).await;
        self.inner.write_from(chunk, again).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        YieldNow(false).await;
        self.inner.commit().await
    }

    /// No crash point of its own: the question sends nothing.
    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.inner.flight(rest).await
    }

    async fn abort(self) -> Result<(), StoreError> {
        YieldNow(false).await;
        self.inner.abort().await
    }
}

/// One thing the store really did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecorderEvent {
    /// A commit.
    Put {
        /// The object.
        key: FileKey,
        /// Whether the code under test asked for a create-only write or a replace.
        mode: WriteMode,
        /// Its header, `None` when the first bytes written are not a valid one.
        header: Option<Header>,
        /// The WAL range its pages came from, from the header.
        origin: Option<WalOrigin>,
        /// The created-at time the code under test gave the upload.
        created_at: Timestamp,
        /// The bytes written.
        size: u64,
        /// [`content_digest`] of the bytes written: what tells a file the
        /// engine staged from one put in its place with the same name.
        digest: u64,
        /// The simulator's clock when the upload began: a snapshot is stamped then and sent
        /// over many ticks, so its created-at time may be older than the put.
        begun: Timestamp,
        /// The simulator's clock when the store took it, read below the code
        /// under test: what the oracle judges created-at times against.
        at: Timestamp,
        /// The latest time the code under test had been told by then: an
        /// engine that clamps its clock against an earlier reading never
        /// stamps past it.
        high: Timestamp,
    },
    /// A delete the store accepted.
    Delete {
        /// The keys it was asked to remove.
        keys: Vec<FileKey>,
        /// The simulator's clock when the store took it.
        at: Timestamp,
        /// The latest time the code under test had been told by then.
        high: Timestamp,
    },
}

/// Call counts a [`Recorder`] keeps for the resource properties.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecorderCounts {
    /// Listing calls.
    pub lists: u64,
    /// Read calls.
    pub reads: u64,
    /// Uploads begun.
    pub begins: u64,
    /// Chunks written.
    pub writes: u64,
    /// Commits attempted.
    pub commits: u64,
    /// Delete calls.
    pub deletes: u64,
    /// The most bytes one upload held before it ended.
    pub max_upload_bytes: u64,
    /// The largest single chunk handed to `write`: what a streaming writer
    /// holds at once, whatever the object's size.
    pub max_write_bytes: u64,
    /// Every byte handed to `write`.
    pub written_bytes: u64,
    /// Every byte a read answered with.
    pub read_bytes: u64,
    /// The bytes of uploads whose commit the store took: `written_bytes` less these is what
    /// went to uploads aborted, failed or still open.
    pub committed_bytes: u64,
    /// The bytes of uploads the store refused as `AlreadyExists` for a key the recorder already
    /// holds a landed commit of: the object went up before, the engine could not know (a
    /// commit that landed and answered with an error), and sending it again is how it finds out.
    pub refused_held_bytes: u64,
    /// Commits the store refused as `CreateOnlyUnsupported`: a store without conditional writes
    /// answers each process's first create-only upload so (`docs/decisions.md` D79). Each one
    /// is a [`CreateOnlyRefusal`] too, at this count's value before it.
    pub create_only_refused: u64,
    /// Second reads (a store reading back, through the source the engine gave it, bytes it
    /// was handed and let go of) that gave the bytes the engine first handed over.
    pub rereads_given: u64,
    /// Second reads that gave other bytes than the engine first handed over, or another
    /// count than was asked for: bytes no first read verified, on their way to the store.
    pub rereads_differing: u64,
    /// Second reads the source refused.
    pub rereads_refused: u64,
}

/// The latest wall-clock time the code under test has been told, shared between its clock
/// (`crate::clock::SimClock`), which notes every reading, and the recorders.
#[derive(Clone, Debug, Default)]
pub struct HighWater(Arc<Mutex<Option<Timestamp>>>);

impl HighWater {
    /// Notes that the code under test was told that the wall clock reads `at`.
    pub fn note(&self, at: Timestamp) {
        let mut high = lock(&self.0);
        *high = Some(high.map_or(at, |high| high.max(at)));
    }

    /// The latest time noted, at least `now`.
    #[must_use]
    pub fn at_least(&self, now: Timestamp) -> Timestamp {
        lock(&self.0).map_or(now, |high| high.max(now))
    }
}

/// What the bucket under a store holds at a key now: the [`content_digest`] of the object,
/// `None` when there is none. Read beneath the store, never through it.
pub type Landed = Arc<dyn Fn(&FileKey) -> Option<u64> + Send + Sync>;

/// The objects a merge into a key reads, as the bucket under a store holds them now: each file of
/// the level it merges from (level 0 for a snapshot, else the level below) inside the key's
/// range, with its bytes. Read beneath the store, never through it.
pub type Inputs = Arc<dyn Fn(&FileKey) -> BTreeMap<FileKey, Vec<u8>> + Send + Sync>;

/// One send of a key at level 1 or above: where it came in the recorder's events, and the
/// inputs the bucket held for it then ([`Inputs`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputsAt {
    /// The recorder's length when the send committed, before its own event.
    pub at: usize,
    /// The inputs then, by [`content_digest`].
    pub inputs: BTreeMap<FileKey, u64>,
    /// The pages a merge of those inputs holds, digested as a send's pages are
    /// ([`merge_digest`]); `None` when an input does not decode whole or there is none.
    pub merged: Option<u64>,
    /// The pages of each merge of a chain of those inputs that covers the key's range, each
    /// file starting where the one before it ended, digested the same way. The engine merges
    /// such a chain only (`lsr_core::CompactionInputs`): where another writer's files overlap
    /// the engine's, the merge of every input is not what it sends (`docs/decisions/D448.md`).
    pub chains: Vec<u64>,
}

impl InputsAt {
    pub(crate) fn of(at: usize, key: &FileKey, inputs: &BTreeMap<FileKey, Vec<u8>>) -> Self {
        Self {
            at,
            inputs: inputs
                .iter()
                .map(|(key, bytes)| (*key, content_digest(bytes)))
                .collect(),
            merged: merge_digest(inputs),
            chains: chain_digests(key.range(), inputs),
        }
    }

    /// Whether `pages` are a merge of these inputs: of all of them, or of a chain of them that
    /// covers the key's range.
    #[must_use]
    pub fn merges_to(&self, pages: u64) -> bool {
        self.merged == Some(pages) || self.chains.contains(&pages)
    }
}

/// The most chains [`chain_digests`] merges: a bound on the work, far past what the
/// simulator's overlapping files make.
const MAX_CHAINS: usize = 64;

/// The pages of each chain of `inputs` that covers `range`, each file starting at the
/// transaction after the one before it ends, merged as [`merge_digest`] merges. At most
/// [`MAX_CHAINS`] chains.
fn chain_digests(range: TxidRange, inputs: &BTreeMap<FileKey, Vec<u8>>) -> Vec<u64> {
    let mut out = Vec::new();
    let mut stack: Vec<Vec<&FileKey>> = vec![Vec::new()];
    while let Some(chain) = stack.pop() {
        if out.len() >= MAX_CHAINS {
            break;
        }
        let next = match chain.last() {
            None => Some(range.min()),
            Some(last) if last.range().max() == range.max() => {
                let files = chain.iter().filter_map(|key| inputs.get(*key));
                out.extend(merge_of(files));
                continue;
            }
            Some(last) => last.range().max().next(),
        };
        for key in inputs.keys() {
            if Some(key.range().min()) == next && key.range().max() <= range.max() {
                let mut longer = chain.clone();
                longer.push(key);
                stack.push(longer);
            }
        }
    }
    out
}

/// A key at level 1 or above sent again with other pages after a put of it was answered with a
/// failure that may still land, with the inputs the bucket held at each of the two sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentAgain {
    /// The key.
    pub key: FileKey,
    /// The send in doubt.
    pub first: InputsAt,
    /// The send with other pages.
    pub again: InputsAt,
    /// The pages the send with other pages held, digested as [`InputsAt::merged`] is.
    pub pages: u64,
    /// The pages the send in doubt held, digested the same way.
    pub first_pages: u64,
}

/// How many requests the bucket under a store holds to land late now. Read beneath the store.
pub type Late = Arc<dyn Fn() -> usize + Send + Sync>;

/// What the bucket under a store says of a put it answered with a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beneath {
    /// It holds the put's bytes at the key.
    Holds,
    /// It holds the request, to land late.
    HeldLate,
    /// Neither: the request never reached it, or reached it and was refused.
    Neither,
}

/// Whether a put answered with `err` may have published its bytes, or may still: never after a
/// refusal the store makes before publishing (a create-only condition met, or not supported:
/// `lsr_core::StoreError`'s contract); with a bucket to ask, only while it holds the bytes or
/// the request; without one, always. A put that cannot land is no content of its key, so a
/// later put of other pages there races nothing.
fn may_land(err: &StoreError, beneath: Option<Beneath>) -> bool {
    if matches!(
        err,
        StoreError::AlreadyExists { .. } | StoreError::CreateOnlyUnsupported { .. }
    ) {
        return false;
    }
    match beneath {
        Some(Beneath::Holds | Beneath::HeldLate) | None => true,
        Some(Beneath::Neither) => false,
    }
}

/// What the code under test was shown by listings, whichever levels it asked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Listed {
    /// The files listed, each with its size.
    pub shown: Vec<(FileKey, u64)>,
    /// Whether a listing failed, so what the others showed may be part of an unfinished whole.
    pub failed: bool,
}

#[derive(Default)]
struct TapState {
    events: Vec<RecorderEvent>,
    // The bytes of each level-0 object the bucket took, by key and content digest: what a key
    // held before a late put landed over it (`RecorderLog::body`).
    // Kept while the bucket holds the key, since any restore that reads the key may need them
    // (docs/decisions/D463.md), and dropped when a delete through the recorder removes it, so
    // what is kept is bounded by the level-0 keys the bucket holds, each under every content it took.
    bodies: BTreeMap<(FileKey, u64), Arc<Vec<u8>>>,
    counts: RecorderCounts,
    /// Every create-only commit the store refused as `CreateOnlyUnsupported`, in order.
    create_only_refusals: Vec<CreateOnlyRefusal>,
    /// The key of each upload that has begun and neither committed, aborted nor been dropped, and
    /// the bytes written to it, by the id its [`Open`] holds.
    open: BTreeMap<u64, (FileKey, u64)>,
    /// The id the next upload's [`Open`] takes.
    next_open: u64,
    /// The ids of the uploads the code under test aborted.
    aborted: BTreeSet<u64>,
    /// The ids of the open uploads begun create-only.
    create_only_open: BTreeSet<u64>,
    /// The ids of the open uploads of a snapshot that were handed the whole file.
    whole_snapshots: BTreeSet<u64>,
    /// The ids of the uploads whose whole size went into `committed_bytes` or
    /// `refused_held_bytes` when they ended.
    counted_whole: BTreeSet<u64>,
    clock: Option<(Arc<FakeClock>, HighWater)>,
    landed: Option<Landed>,
    late: Option<Late>,
    // Objects a commit reported failed that the bucket took all the same.
    rejected: Vec<FileKey>,
    // Where in `events` each put stands whose sender was told it failed or was wrong.
    doubted_puts: BTreeSet<usize>,
    // The places of the puts that landed after their request had failed.
    late_puts: BTreeSet<usize>,
    // What listings answered since [`RecorderLog::take_listed`] last took it.
    listed: Listed,
    // By key, since [`RecorderLog::take_whole_reads`] last took them: the bytes read in one run
    // from offset 0, and whether that run reached the object's end.
    whole_reads: BTreeMap<FileKey, (u64, bool)>,
    // The keys read from offset 0 since `RecorderLog::take_whole_reads` last took them.
    opened: BTreeSet<FileKey>,
    // The keys read or opened since [`RecorderLog::take_read_keys`] last took them: a merge's
    // inputs among them.
    read_keys: BTreeSet<FileKey>,
    // When each upload began whose commit failed and whose request the bucket holds to land late,
    // by key and digest: a request that lands late is stamped by when its upload began, not by
    // when it lands. Each request held has its own time: the same bytes sent again while the
    // first is held add one, and the request that lands takes the earliest, since which of them
    // landed is not known and the bucket may date it from its start (a multipart object is
    // dated from the request that began it). An entry leaves when its last request lands, or
    // when the bucket holds none.
    unlanded: BTreeMap<(FileKey, u64), Vec<Timestamp>>,
    // The newest transaction of each level-0 upload begun, in order, noted before the store
    // answers: a put whose answer is lost may still hold its id on the replica.
    begun_level_zero: Vec<Txid>,
    // How many events there were when each key was last committed (`RecorderLog::last_committed`).
    last_committed: BTreeMap<FileKey, usize>,
    // The pages of each key's first put answered with a failure that may still have landed
    // (`pages_digest`), and the keys sent again with others after one, in order.
    doubted_pages: BTreeMap<FileKey, u64>,
    sent_other_pages: Vec<FileKey>,
    // The process that sent each doubted key's first doubted put ([`RecorderLog::process_began`]),
    // the process sending now, and the level-0 keys a later process sent again with other pages.
    doubted_process: BTreeMap<FileKey, u64>,
    process: u64,
    resent_later: Vec<FileKey>,
    // The processes in which staging lost files ([`RecorderLog::staging_lost`]); the pages each level-0 key was first sent with by the
    // process that sent it last; and the keys one process sent with two contents.
    staging_lost_in: BTreeSet<u64>,
    first_sent: BTreeMap<FileKey, (u64, u64, u64)>,
    // The staging losses noted so far, so a key sent again by the process that first sent it can
    // tell a loss between the two sends from its own change.
    losses: u64,
    changed_within: BTreeSet<FileKey>,
    // What the bucket holds of each merge's inputs, asked at a send of a key above level 0 that
    // is put in doubt or sent again; the inputs at each doubted key's first doubted send; and
    // each such key sent again with other pages, with both sends' inputs, in order.
    inputs: Option<Inputs>,
    doubted_inputs: BTreeMap<FileKey, InputsAt>,
    sent_again: Vec<SentAgain>,
    // Counts begun uploads and boot sweeps, so each knows which came first.
    seq: u64,
    // The keys a bucket rollback took, each with how many events came before the last one
    // ([`RecorderLog::rolled_back`]).
    taken_at: BTreeMap<FileKey, usize>,
    // The level-0 keys with a put in doubt that a bucket rollback left standing over a hole, each
    // with the last process that had booted then: the hole counts for the ones after it, once that
    // process ended before filling it.
    stranded: BTreeMap<FileKey, u64>,
}

impl std::fmt::Debug for TapState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TapState")
            .field("events", &self.events.len())
            .field("counts", &self.counts)
            .field("landed", &self.landed.is_some())
            .finish_non_exhaustive()
    }
}

impl TapState {
    /// Whether staging lost files in the process whose put of `key` was in doubt or in one since,
    /// up to the running one, or a bucket rollback took the file just below the key since, so a
    /// later start drops the staged file itself (`docs/decisions/D729.md`). Counted by process,
    /// so a loss in the doubting process before its doubted put counts too.
    fn lost_since_doubted(&self, key: FileKey) -> bool {
        let hole = self
            .stranded
            .get(&key)
            .is_some_and(|by| *by != self.process);
        hole || self.doubted_process.get(&key).is_some_and(|by| {
            self.staging_lost_in
                .range(*by..=self.process)
                .next()
                .is_some()
        })
    }

    /// Notes that the running process sends level-0 `key` with `pages`: a second content from
    /// the process that sent the first is the engine's own change, unless staging lost files
    /// between the two sends: the engine then numbers from what is left and cannot tell the id
    /// was sent (a wipe under a running engine, `docs/decisions/D600.md`).
    ///
    /// Each send counts from when its upload began (`losses`: the staging losses noted by then):
    /// its bytes were staged before that, and its answer may take until long after a loss.
    /// The same pages sent again show that staging still held them, so the count moves on to that
    /// send.
    fn note_level_zero_send(&mut self, key: FileKey, pages: u64, losses: u64) {
        match self.first_sent.get_mut(&key) {
            Some((by, first, before)) if *by == self.process => {
                if *first == pages {
                    *before = losses;
                } else if *before == losses {
                    self.changed_within.insert(key);
                }
            }
            Some(_) | None => {
                self.first_sent.insert(key, (self.process, pages, losses));
            }
        }
    }

    /// Notes an object the bucket took: a level-0 object's bytes are kept until the key is deleted.
    /// A file that holds the transaction just below a key a rollback stranded landed while the
    /// process of that rollback runs: no later start finds the hole
    /// (`docs/decisions/D729.md`).
    fn filled(&mut self, by: &FileKey) {
        let (end, process) = (by.range().max().next(), self.process);
        self.stranded
            .retain(|key, then| *then != process || end < Some(key.range().min()));
    }

    fn landed_body(
        &mut self,
        key: FileKey,
        digest: u64,
        bytes: impl FnOnce() -> Option<Arc<Vec<u8>>>,
    ) {
        if is_uploaded_tx(key)
            && let Some(bytes) = bytes()
        {
            self.bodies.insert((key, digest), bytes);
        }
    }

    /// The earliest begun time of a held request for `key` with `digest`, which has landed.
    fn landed_unlanded(&mut self, key: FileKey, digest: u64) -> Option<Timestamp> {
        let times = self.unlanded.get_mut(&(key, digest))?;
        let earliest = times.iter().copied().min();
        if let Some(position) = times.iter().position(|time| Some(*time) == earliest) {
            times.swap_remove(position);
        }
        if times.is_empty() {
            self.unlanded.remove(&(key, digest));
        }
        earliest
    }

    /// Drops the bytes kept for `keys`, the bucket having deleted them, except for a key with a
    /// put still in doubt: when that put lands late over the key, a restore through it is judged
    /// with the bytes the key held before (docs/decisions/D463.md).
    fn forget(&mut self, keys: &[FileKey]) {
        let unlanded = &self.unlanded;
        self.bodies.retain(|(kept, _), _| {
            !keys.contains(kept) || unlanded.keys().any(|(doubted, _)| doubted == kept)
        });
    }

    /// Records that the bucket deleted `keys`, dropping the bytes kept for them.
    fn deleted(&mut self, keys: Vec<FileKey>) {
        self.forget(&keys);
        let (at, high) = self.times();
        self.events.push(RecorderEvent::Delete { keys, at, high });
    }

    /// The clock now and the latest the code under test has been told, both
    /// at 0 without a clock.
    fn times(&self) -> (Timestamp, Timestamp) {
        self.clock.as_ref().map_or(
            (
                Timestamp::from_unix_millis(0),
                Timestamp::from_unix_millis(0),
            ),
            |(clock, high)| {
                let now = clock.now();
                (now, high.at_least(now))
            },
        )
    }
}

/// Replica keys as reads touched them ([`RecorderLog::take_whole_reads`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reads {
    /// Read whole: every byte, from offset 0 on.
    pub whole: BTreeSet<FileKey>,
    /// Read from offset 0, whole or not.
    pub opened: BTreeSet<FileKey>,
}

impl Reads {
    /// Adds `more`.
    pub fn extend(&mut self, more: Self) {
        self.whole.extend(more.whole);
        self.opened.extend(more.opened);
    }
}

/// The reading side of a [`Recorder`].
#[derive(Clone, Debug, Default)]
pub struct RecorderLog {
    state: Arc<Mutex<TapState>>,
}

impl RecorderLog {
    /// With a bucket to ask ([`Recorder::landed_through`]), the objects whose commit the store
    /// reported failed, in order: published or not, the engine may distrust and delete each.
    #[must_use]
    pub fn rejected(&self) -> Vec<FileKey> {
        lock(&self.state).rejected.clone()
    }

    /// The bytes of the level-0 object `key` whose content digest is `digest`, if the bucket
    /// ever took one.
    #[must_use]
    pub fn body(&self, key: &FileKey, digest: u64) -> Option<Arc<Vec<u8>>> {
        lock(&self.state).bodies.get(&(*key, digest)).cloned()
    }

    /// Drops the bytes kept for `keys`, which another hand deleted from the bucket past the
    /// recorder, so what it keeps stays bounded by the level-0 keys the bucket holds or has a put
    /// in doubt for.
    pub fn forget(&self, keys: &[FileKey]) {
        lock(&self.state).forget(keys);
    }

    /// A bucket rollback took `keys` from the replica: what each held is gone for good, and a put
    /// the bucket holds to land later is noted when it lands. Where it holds none, a put that was in
    /// doubt is settled with the key: it had landed, or never will. `booted` is whether the running
    /// process had booted: if not, it finds the hole itself. A level-0 key past them all whose put was in doubt now has a hole
    /// below it.
    pub fn rolled_back(&self, keys: &[FileKey], booted: bool) {
        let newest = keys.iter().map(|key| key.range().max()).max();
        self.with(|s| {
            let past = |key: &&FileKey| {
                is_uploaded_tx(**key) && newest.is_some_and(|end| end < key.range().min())
            };
            let stranded: Vec<FileKey> = s.doubted_pages.keys().filter(past).copied().collect();
            let before = if booted {
                s.process
            } else {
                s.process.saturating_sub(1)
            };
            for key in stranded {
                s.stranded.entry(key).or_insert(before);
            }
            let at = s.events.len();
            for key in keys {
                s.taken_at.insert(*key, at);
                let in_doubt = if s.landed.is_some() {
                    s.unlanded.keys().any(|(held, _)| held == key)
                } else {
                    s.doubted_pages.contains_key(key)
                };
                if !in_doubt {
                    s.doubted_pages.remove(key);
                    s.doubted_process.remove(key);
                    s.doubted_inputs.remove(key);
                    s.first_sent.remove(key);
                    s.stranded.remove(key);
                }
            }
        });
    }

    /// Whether the put at `place` landed after its request had failed ([`Self::landed_late`]).
    #[must_use]
    pub fn put_landed_late(&self, place: usize) -> bool {
        lock(&self.state).late_puts.contains(&place)
    }

    /// Where the events that can still say what `key` holds begin: past the last rollback that
    /// took it ([`Self::rolled_back`]), or at the first.
    #[must_use]
    pub fn held_since(&self, key: &FileKey) -> usize {
        lock(&self.state).taken_at.get(key).copied().unwrap_or(0)
    }

    /// The keys sent again with other pages after a put of them was answered with a failure
    /// that may still have landed, in order. At level 0 that is the accepted limit of
    /// `docs/decisions/D600.md`.
    #[must_use]
    pub fn sent_other_pages(&self) -> Vec<FileKey> {
        lock(&self.state).sent_other_pages.clone()
    }

    /// The keys above level 0 among [`Self::sent_other_pages`], each with the inputs the bucket
    /// held at its doubted send and at the send with other pages, in order. Empty without
    /// [`Recorder::with_inputs`].
    #[must_use]
    pub fn sent_again(&self) -> Vec<SentAgain> {
        lock(&self.state).sent_again.clone()
    }

    /// A new engine process starts sending: a level-0 key it sends with other pages than an
    /// earlier process's doubted put is noted in [`Self::resent_later`].
    pub fn process_began(&self) {
        self.with(|s| s.process = s.process.saturating_add(1));
    }

    /// Staging lost files while the running process was the newest: it booted without staged
    /// copies of what earlier processes put, or an outside edit, wipe or power loss took staged
    /// files. A later process's resend of a doubted id is the accepted limit of
    /// `docs/decisions/D600.md` only past such a loss.
    pub fn staging_lost(&self) {
        self.with(|s| {
            let process = s.process;
            s.staging_lost_in.insert(process);
            s.losses = s.losses.saturating_add(1);
        });
    }

    /// The level-0 keys among [`Self::sent_other_pages`] that a later process sent than the one
    /// whose put of them was in doubt, with staging lost since that process began, in order: the
    /// accepted limit of `docs/decisions/D600.md`. A key one process sent with two contents is
    /// never among them: no lost staging explains that.
    #[must_use]
    pub fn resent_later(&self) -> Vec<FileKey> {
        let s = lock(&self.state);
        let mut keys = s.resent_later.clone();
        keys.retain(|key| !s.changed_within.contains(key));
        keys
    }

    /// The keys a put of which was answered with a failure that may still land: a later put of
    /// the key with other pages is noted in [`Self::sent_other_pages`].
    #[must_use]
    pub fn doubted(&self) -> Vec<FileKey> {
        lock(&self.state).doubted_pages.keys().copied().collect()
    }

    /// The next place among begun uploads and boot sweeps.
    fn next_seq(&self) -> u64 {
        let mut s = lock(&self.state);
        s.seq = s.seq.saturating_add(1);
        s.seq
    }

    /// Notes `key` as one a later process sent again ([`Self::resent_later`]), as a test's stand-in
    /// for it.
    #[cfg(test)]
    pub(crate) fn note_resent_later(&self, key: FileKey) {
        lock(&self.state).resent_later.push(key);
    }

    /// Where among the events each put stands whose sender was told it failed or was wrong: the
    /// engine may delete what that one put left.
    #[must_use]
    pub fn doubted_puts(&self) -> BTreeSet<usize> {
        lock(&self.state).doubted_puts.clone()
    }

    /// Marks the newest put of `key` as one whose sender is told it failed or was wrong.
    pub fn doubt_newest_put(&self, key: &FileKey) {
        self.with(|s| {
            let newest = s.events.iter().rposition(
                |event| matches!(event, RecorderEvent::Put { key: put, .. } if put == key),
            );
            s.doubted_puts.extend(newest);
        });
    }

    /// Notes `key` as one whose commit the store reported failed, as a test's stand-in for it.
    #[cfg(test)]
    pub(crate) fn note_rejected(&self, key: FileKey) {
        lock(&self.state).rejected.push(key);
    }

    /// Every event so far, oldest first.
    #[must_use]
    pub fn events(&self) -> Vec<RecorderEvent> {
        lock(&self.state).events.clone()
    }

    /// The keys read or opened since this was last called.
    #[must_use]
    pub fn take_read_keys(&self) -> BTreeSet<FileKey> {
        std::mem::take(&mut lock(&self.state).read_keys)
    }

    /// What listings answered since this was last called.
    #[must_use]
    pub fn take_listed(&self) -> Listed {
        std::mem::take(&mut lock(&self.state).listed)
    }

    /// The keys read whole since this was last called: every byte, in reads that start at offset
    /// 0 and each begin where the one before ended, the last answered with fewer bytes than it
    /// asked for. A header read, a tail read and an end probe (ranges inside the object, or a
    /// read that does not start where the run stands) never make one.
    /// A run not yet at its end stays, and goes on across calls: a merge sliced across ticks
    /// reads an input in more than one. With them, the keys read from offset 0 at all.
    #[must_use]
    pub fn take_whole_reads(&self) -> Reads {
        let mut state = lock(&self.state);
        let whole = state
            .whole_reads
            .iter()
            .filter(|(_, (_, ended))| *ended)
            .map(|(key, _)| *key)
            .collect();
        state.whole_reads.retain(|_, (_, ended)| !*ended);
        Reads {
            whole,
            opened: std::mem::take(&mut state.opened),
        }
    }

    /// Extends `key`'s run of reads from offset 0 by a read of `len` at `offset` that answered
    /// `answered` bytes. A read at offset 0 starts an unfinished run again.
    fn note_read(&self, key: FileKey, offset: u64, len: ReadLen, answered: Option<usize>) {
        let Some(got) = answered.map(|got| u64::try_from(got).unwrap_or(u64::MAX)) else {
            return;
        };
        self.with(|s| {
            if offset == 0 {
                s.opened.insert(key);
            }
            let run = s.whole_reads.entry(key).or_insert((0, false));
            // A whole read stays one; a new run from 0 replaces only an unfinished one.
            if offset == 0 && !run.1 {
                *run = (0, false);
            }
            if offset == run.0 && !run.1 {
                *run = (run.0.saturating_add(got), got < len.get());
            }
        });
    }

    /// How many events there are: the created-at time the model records per commit.
    #[must_use]
    pub fn len(&self) -> usize {
        lock(&self.state).events.len()
    }

    /// Whether nothing has happened yet.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The call counts.
    #[must_use]
    pub fn counts(&self) -> RecorderCounts {
        lock(&self.state).counts
    }

    /// How many level-0 uploads have begun: a reading for [`Self::newest_level_zero_begun`].
    #[must_use]
    pub fn level_zero_begun(&self) -> usize {
        lock(&self.state).begun_level_zero.len()
    }

    /// The newest transaction of a level-0 upload begun after `from` (a
    /// [`Self::level_zero_begun`] reading), whether or not the store took it.
    #[must_use]
    pub fn newest_level_zero_begun(&self, from: usize) -> Option<Txid> {
        lock(&self.state)
            .begun_level_zero
            .get(from..)
            .and_then(|begun| begun.iter().max().copied())
    }

    /// How many events there were when an upload of `key` was last committed, whatever the answer
    /// but that an output's key is taken: the engine then knows the put is not what the key holds.
    #[must_use]
    pub fn last_committed(&self, key: &FileKey) -> Option<usize> {
        lock(&self.state).last_committed.get(key).copied()
    }

    /// The id the next upload to begin takes: every upload begun after this reading has one at
    /// or above it.
    #[must_use]
    pub fn next_open(&self) -> u64 {
        lock(&self.state).next_open
    }

    /// The newest upload begun at or after `from` (a [`Self::next_open`] reading) that is still
    /// open: begun, and neither committed, aborted nor dropped.
    #[must_use]
    pub fn open_from(&self, from: u64) -> Option<u64> {
        lock(&self.state)
            .open
            .range(from..)
            .next_back()
            .map(|(id, _)| *id)
    }

    /// Whether the upload `id` is still open.
    #[must_use]
    pub fn is_open(&self, id: u64) -> bool {
        lock(&self.state).open.contains_key(&id)
    }

    /// Whether the upload `id` ended with its whole size counted as committed or as refused for
    /// a key the recorder holds: bytes written before a count was taken are in it too.
    #[must_use]
    pub fn counted_whole(&self, id: u64) -> bool {
        lock(&self.state).counted_whole.contains(&id)
    }

    /// Whether the code under test aborted the upload `id`.
    #[must_use]
    pub fn aborted(&self, id: u64) -> bool {
        lock(&self.state).aborted.contains(&id)
    }

    /// The bytes written so far to each upload still open, by its id.
    #[must_use]
    pub fn open_written(&self) -> BTreeMap<u64, u64> {
        lock(&self.state)
            .open
            .iter()
            .map(|(id, (_, bytes))| (*id, *bytes))
            .collect()
    }

    /// Every create-only commit the store refused as `CreateOnlyUnsupported`, oldest first.
    #[must_use]
    pub fn create_only_refusals(&self) -> Vec<CreateOnlyRefusal> {
        lock(&self.state).create_only_refusals.clone()
    }

    /// Whether an upload of a snapshot (level 9) is open that was not handed the whole file yet:
    /// its writer still has pages to read. One that was may wait for its commit, and reads
    /// nothing.
    #[must_use]
    pub fn snapshot_part_way(&self) -> bool {
        let state = lock(&self.state);
        state
            .open
            .iter()
            .any(|(id, (key, _))| key.level().is_snapshot() && !state.whole_snapshots.contains(id))
    }

    /// Records what a request that reached the bucket late changed there.
    pub fn landed_late(&self, changes: Vec<crate::remote::LateChange>) {
        self.with(|s| {
            let (at, high) = s.times();
            for (key, now) in changes {
                // The sender of a request that landed late was told nothing, or that it failed.
                let place = s.events.len();
                let event = match now {
                    None => {
                        s.deleted(vec![key]);
                        continue;
                    }
                    Some((bytes, created_at, mode)) => {
                        let header = bytes.get(..HEADER_LEN).and_then(parse_header);
                        let digest = content_digest(&bytes);
                        let begun = s.landed_unlanded(key, digest).unwrap_or(at);
                        s.landed_body(key, digest, || Some(Arc::new(bytes.clone())));
                        RecorderEvent::Put {
                            key,
                            mode,
                            header,
                            origin: header.and_then(|h| h.fields().wal),
                            created_at: created_at.unwrap_or(at),
                            size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                            digest,
                            begun,
                            at,
                            high,
                        }
                    }
                };
                s.filled(&key);
                s.events.push(event);
                s.doubted_puts.insert(place);
                s.late_puts.insert(place);
            }
            // A held request that landed and changed nothing names no key: once the bucket holds
            // none, no put in doubt is left.
            if s.late.as_ref().is_some_and(|late| late() == 0) {
                s.unlanded.clear();
            }
        });
    }

    fn with(&self, f: impl FnOnce(&mut TapState)) {
        f(&mut lock(&self.state));
    }

    fn read_answered(&self, out: Result<&Vec<u8>, &StoreError>) {
        if let Ok(bytes) = out {
            let n = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            self.with(|s| s.counts.read_bytes = s.counts.read_bytes.saturating_add(n));
        }
    }
}

/// A store that records what it did.
#[derive(Clone, Debug)]
pub struct Recorder<S> {
    inner: S,
    log: RecorderLog,
}

impl<S> Recorder<S> {
    /// Wraps `inner` with an empty log.
    #[must_use]
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            log: RecorderLog::default(),
        }
    }

    /// Reads `clock` and `high` at every commit, for the times a
    /// [`RecorderEvent::Put`] carries.
    #[must_use]
    pub fn with_clock(self, clock: Arc<FakeClock>, high: HighWater) -> Self {
        self.log.with(|s| s.clock = Some((clock, high)));
        self
    }

    /// Asks `landed` about a commit or a delete that failed: a store whose failure can come
    /// after the bucket took the request (an S3 store losing the reply) may have published the
    /// object or removed the keys all the same, and what landed is recorded as if it had
    /// succeeded, as a fault above the recorder that fails a commit after publishing is. Asks
    /// `late` whether a failed commit's request is held to land later.
    #[must_use]
    pub fn landed_through(self, landed: Landed, late: Late) -> Self {
        self.log.with(|s| {
            s.landed = Some(landed);
            s.late = Some(late);
        });
        self
    }

    /// Asks `inputs` what the bucket holds of a merge's inputs at each send of a key above level
    /// 0 that is put in doubt or sent again ([`RecorderLog::sent_again`]).
    #[must_use]
    pub fn with_inputs(self, inputs: Inputs) -> Self {
        self.log.with(|s| s.inputs = Some(inputs));
        self
    }

    /// The log; clones share it.
    #[must_use]
    pub fn log(&self) -> RecorderLog {
        self.log.clone()
    }
}

/// An object held open behind [`Recorder`]: each read counts as a read by range does.
#[derive(Debug)]
struct RecorderOpened {
    inner: Box<dyn Opened>,
    log: RecorderLog,
    key: FileKey,
}

impl Opened for RecorderOpened {
    fn info(&self) -> FileInfo {
        self.inner.info()
    }

    fn read(&mut self, offset: u64, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        let key = self.key;
        self.log.with(|s| bump(&mut s.counts.reads));
        let log = self.log.clone();
        Box::pin(async move {
            let out = self.inner.read(offset, len).await;
            log.read_answered(out.as_ref());
            log.note_read(key, offset, len, out.as_ref().ok().map(Vec::len));
            out
        })
    }
}

impl<S: ObjectStore + 'static> ObjectStore for Recorder<S> {
    type Upload = TapUpload<S>;

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.log.with(|s| bump(&mut s.counts.lists));
        let listing = self.inner.list(level, after, limit).await;
        self.log.with(|s| match &listing {
            Ok(page) => {
                let shown = page.files.iter().map(|info| (info.key, info.size));
                s.listed.shown.extend(shown);
            }
            Err(_) => s.listed.failed = true,
        });
        listing
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.log.with(|s| {
            bump(&mut s.counts.reads);
            s.read_keys.insert(*key);
        });
        let out = self.inner.read(key, offset, len).await;
        self.log.read_answered(out.as_ref());
        self.log
            .note_read(*key, offset, len, out.as_ref().ok().map(Vec::len));
        out
    }

    async fn open(&self, key: &FileKey) -> Result<Option<Box<dyn Opened>>, StoreError> {
        self.log.with(|s| {
            s.read_keys.insert(*key);
        });
        let held = self.inner.open(key).await?.map(|inner| {
            let held: Box<dyn Opened> = Box::new(RecorderOpened {
                inner,
                log: self.log.clone(),
                key: *key,
            });
            held
        });
        Ok(held)
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.log.with(|s| {
            bump(&mut s.counts.reads);
            s.read_keys.insert(file.key);
        });
        let out = self.inner.read_with_created_at(file, len).await;
        self.log.read_answered(out.as_ref().map(|(bytes, _)| bytes));
        let answered = out.as_ref().ok().map(|(bytes, _)| bytes.len());
        self.log.note_read(file.key, 0, len, answered);
        out
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        let mut begun = Timestamp::from_unix_millis(0);
        let mut begun_inputs = None;
        self.log.with(|s| {
            // A merge reads its inputs after it begins, over as many ticks as it slices: the
            // send in doubt is judged against the inputs as they stood then (`docs/decisions/D448.md`).
            if !is_uploaded_tx(*key) {
                begun_inputs = s
                    .inputs
                    .as_ref()
                    .map(|inputs| (s.events.len(), inputs(key)));
            }
            bump(&mut s.counts.begins);
            begun = s.times().0;
            if is_uploaded_tx(*key) {
                s.begun_level_zero.push(key.range().max());
            }
        });

        let inner = self
            .inner
            .begin_sized_upload(key, created_at, mode, len)
            .await?;
        let begun_losses = lock(&self.log.state).losses;
        Ok(TapUpload {
            inner,
            key: *key,
            mode,
            created_at,
            begun,
            head: Vec::new(),
            body: Vec::new(),
            begun_seq: self.log.next_seq(),
            begun_losses,
            begun_inputs,
            wrote: 0,
            digest: DIGEST_SEED,
            first: Arc::default(),
            open: Open::new(&self.log, *key, mode),
            log: self.log.clone(),
        })
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.log.with(|s| bump(&mut s.counts.deletes));

        let outcome = self.inner.delete(keys).await;
        self.log.with(|s| {
            // A failed delete removed the keys the bucket no longer holds, when it says so.
            let gone: Vec<FileKey> = match (&outcome, &s.landed) {
                (Ok(()), _) => keys.to_vec(),
                (Err(_), Some(probe)) => keys
                    .iter()
                    .filter(|key| probe(key).is_none())
                    .copied()
                    .collect(),
                (Err(_), None) => Vec::new(),
            };
            if !gone.is_empty() {
                s.deleted(gone);
            }
        });
        outcome
    }

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        let swept = self.inner.remove_scratch().await;
        if swept.is_ok() {
            self.log.next_seq();
        }
        swept
    }
}

/// A create-only commit the store refused as `CreateOnlyUnsupported` (`docs/decisions.md` D79).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateOnlyRefusal {
    /// The file the refused commit named.
    pub key: FileKey,
    /// The id the upload held among open ones ([`Recorder::open_written`]).
    pub open: u64,
    /// Where the upload began among begun uploads and boot sweeps.
    pub begun_seq: u64,
    /// The newest such place when the store answered: an upload whose `begun_seq` is at most
    /// this began before the answer, so no engine could know of it then.
    pub answered_seq: u64,
    /// The bytes sent to the upload, all of them before the store answered.
    pub bytes: u64,
    /// The bytes sent by then to each other upload still open and begun create-only, by its
    /// id: what an engine sent to them before it could know of this refusal.
    pub open_then: BTreeMap<u64, u64>,
}

/// An upload through [`Recorder`].
#[derive(Debug)]
pub struct TapUpload<S: ObjectStore> {
    inner: S::Upload,
    key: FileKey,
    mode: WriteMode,
    created_at: Timestamp,
    /// The simulator's clock when the upload began.
    begun: Timestamp,
    head: Vec<u8>,
    /// Every byte written, which the commit decodes for the pages it sends.
    body: Vec<u8>,
    /// Where the upload began among begun uploads and boot sweeps (`TapState::seq`).
    begun_seq: u64,
    /// The staging losses noted when the upload began (`TapState::losses`).
    begun_losses: u64,
    /// For a key above level 0, the recorder's length and the merge's inputs when it began.
    begun_inputs: Option<(usize, BTreeMap<FileKey, Vec<u8>>)>,
    wrote: u64,
    digest: u64,
    /// The bytes handed over with a source to read them back from: the first read, which
    /// every later read is compared with. Shared with the readers the store was given, which
    /// a part in flight may read after the write that handed its bytes over.
    first: Arc<Mutex<Vec<u8>>>,
    log: RecorderLog,
    /// Keeps the upload among the open ones until it ends, however it ends.
    open: Open,
}

/// An upload's place among the recorder's open uploads ([`Recorder::open_written`]), left
/// when it is dropped: by its commit or abort, or with the upload when the engine lets it go.
#[derive(Debug)]
struct Open {
    id: u64,
    log: RecorderLog,
}

impl Open {
    fn new(log: &RecorderLog, key: FileKey, mode: WriteMode) -> Self {
        let mut id = 0;
        log.with(|s| {
            id = s.next_open;
            s.next_open = s.next_open.saturating_add(1);
            s.open.insert(id, (key, 0));
            if mode == WriteMode::New {
                s.create_only_open.insert(id);
            }
        });
        Self {
            id,
            log: log.clone(),
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        let id = self.id;
        self.log.with(|s| {
            s.open.remove(&id);
            s.create_only_open.remove(&id);
            s.whole_snapshots.remove(&id);
        });
    }
}

/// The source an engine gave with its bytes, watched: each later read through a reader it
/// opened is counted as what it was against the first read the recorder kept
/// ([`RecorderCounts::rereads_given`] and the two beside it). It changes no answer.
struct Watched<'u> {
    inner: &'u dyn Reread,
    first: &'u Arc<Mutex<Vec<u8>>>,
    log: &'u RecorderLog,
}

impl Reread for Watched<'_> {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Again>, StoreError>> {
        Box::pin(async move {
            let reader: Box<dyn Again> = Box::new(WatchedReader {
                inner: self.inner.open().await?,
                first: Arc::clone(self.first),
                log: self.log.clone(),
            });
            Ok(reader)
        })
    }
}

/// A reader [`Watched`] opened.
struct WatchedReader {
    inner: Box<dyn Again>,
    first: Arc<Mutex<Vec<u8>>>,
    log: RecorderLog,
}

impl Again for WatchedReader {
    fn read<'a>(
        &'a mut self,
        offset: u64,
        was: &'a Seen,
    ) -> BoxFuture<'a, Result<lsr_core::SeenBytes, StoreError>> {
        Box::pin(async move {
            let out = self.inner.read(offset, was).await;
            let same = out.as_ref().ok().map(|bytes| {
                let first = lock(&self.first);
                let slice = bytes.as_slice();
                let held = usize::try_from(offset)
                    .ok()
                    .and_then(|start| first.get(start..))
                    .and_then(|rest| rest.get(..slice.len()));
                let whole = u64::try_from(slice.len()).is_ok_and(|len| len == was.len());
                whole && held == Some(slice)
            });
            self.log.with(|s| match same {
                Some(true) => bump(&mut s.counts.rereads_given),
                Some(false) => bump(&mut s.counts.rereads_differing),
                None => bump(&mut s.counts.rereads_refused),
            });
            out
        })
    }
}

const DIGEST_SEED: u64 = 0xcbf2_9ce4_8422_2325;

fn digest_more(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(hash, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// FNV-1a over the pages an LTX file holds and the size it commits, in order; `None` for bytes
/// that do not decode whole. Two files of one key with equal digests restore alike.
fn pages_digest(bytes: &[u8]) -> Option<u64> {
    let mut decoder = lsr_ltx::Decoder::new();
    let mut hash = DIGEST_SEED;
    let mut rest = bytes;
    while !rest.is_empty() {
        let (used, event) = decoder.feed(rest).ok()?;
        match event {
            Some(lsr_ltx::Event::Header(header)) => {
                hash = digest_more(hash, &header.fields().commit.to_le_bytes());
            }
            Some(lsr_ltx::Event::Page(page)) => {
                hash = digest_more(hash, &page.pgno().get().to_le_bytes());
                hash = digest_more(hash, page.data());
            }
            None => {}
        }
        rest = rest.get(used..)?;
    }
    decoder.finish().ok()?;
    Some(hash)
}

/// Whether `bytes` are a whole LTX file. The field before the trailer must name an index that
/// fits, which costs nothing to ask at every write; only bytes that pass are decoded.
fn is_whole_file(bytes: &[u8]) -> bool {
    let Some((rest, tail)) = bytes.split_last_chunk::<INDEX_TAIL_LEN>() else {
        return false;
    };
    let index = tail.first_chunk::<8>().map(|len| u64::from_be_bytes(*len));
    let room = u64::try_from(rest.len().saturating_sub(HEADER_LEN)).unwrap_or(u64::MAX);
    index.is_some_and(|index| index > 0 && index <= room) && pages_digest(bytes).is_some()
}

/// The [`pages_digest`] a merge of `inputs` would have: each page as the newest input that
/// holds it (inputs in key order, oldest first), the newest input's commit as the size, and no
/// page past it. `None` with no input or one that does not decode whole.
fn merge_digest(inputs: &BTreeMap<FileKey, Vec<u8>>) -> Option<u64> {
    merge_of(inputs.values())
}

/// [`merge_digest`] of `files`, oldest first: each page from the last file holding it.
fn merge_of<'a>(files: impl IntoIterator<Item = &'a Vec<u8>>) -> Option<u64> {
    let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut commit = None;
    for bytes in files {
        let mut decoder = lsr_ltx::Decoder::new();
        let mut rest = bytes.as_slice();
        while !rest.is_empty() {
            let (used, event) = decoder.feed(rest).ok()?;
            match event {
                Some(lsr_ltx::Event::Header(header)) => commit = Some(header.fields().commit),
                Some(lsr_ltx::Event::Page(page)) => {
                    pages.insert(page.pgno().get(), page.data().to_vec());
                }
                None => {}
            }
            rest = rest.get(used..)?;
        }
        decoder.finish().ok()?;
    }
    let commit = commit?;
    let mut hash = digest_more(DIGEST_SEED, &commit.to_le_bytes());
    for (pgno, data) in pages.range(..=commit) {
        hash = digest_more(hash, &pgno.to_le_bytes());
        hash = digest_more(hash, data);
    }
    Some(hash)
}

/// FNV-1a over an object's bytes, as [`RecorderEvent::Put`] records it.
#[must_use]
pub fn content_digest(bytes: &[u8]) -> u64 {
    digest_more(DIGEST_SEED, bytes)
}

/// The WAL generation and end offset an LTX file's header names, when it
/// names a range with frames: what the oracle maps a file to a commit by.
pub(crate) fn wal_end(bytes: &[u8]) -> Option<crate::model::WalEnd> {
    let origin = parse_header(bytes.get(..HEADER_LEN)?)?.fields().wal?;
    if origin.size() == 0 {
        return None;
    }
    let (salt1, salt2) = origin.salts();
    Some((
        lsr_wal::Salts { salt1, salt2 },
        origin.offset().saturating_add(origin.size()),
    ))
}

fn parse_header(head: &[u8]) -> Option<Header> {
    let bytes: &[u8; HEADER_LEN] = head.try_into().ok()?;
    Header::decode(bytes).ok()
}

impl<S: ObjectStore> Upload for TapUpload<S> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.write_inner(chunk, None).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        self.write_inner(chunk, Some(again)).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        self.commit_inner().await
    }

    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.inner.flight(rest).await
    }

    async fn abort(self) -> Result<(), StoreError> {
        let id = self.open.id;
        self.log.with(|s| {
            s.aborted.insert(id);
        });
        self.inner.abort().await
    }
}

impl<S: ObjectStore> TapUpload<S> {
    async fn write_inner(
        &mut self,
        chunk: &[u8],
        again: Option<&dyn Reread>,
    ) -> Result<(), StoreError> {
        match again {
            Some(again) => {
                // The store may read back inside this write, so the first read is kept first.
                lock(&self.first).extend_from_slice(chunk);
                let watched = Watched {
                    inner: again,
                    first: &self.first,
                    log: &self.log,
                };
                self.inner.write_from(chunk, &watched).await?;
            }
            None => self.inner.write(chunk).await?,
        }
        self.digest = digest_more(self.digest, chunk);
        self.body.extend_from_slice(chunk);
        let room = HEADER_LEN.saturating_sub(self.head.len());
        self.head
            .extend_from_slice(chunk.get(..room.min(chunk.len())).unwrap_or_default());
        self.wrote = self
            .wrote
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        let (wrote, open, key) = (self.wrote, self.open.id, self.key);
        let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        let whole = key.level().is_snapshot() && is_whole_file(&self.body);
        self.log.with(|s| {
            if whole {
                s.whole_snapshots.insert(open);
            }
            bump(&mut s.counts.writes);
            s.counts.max_upload_bytes = s.counts.max_upload_bytes.max(wrote);
            s.counts.max_write_bytes = s.counts.max_write_bytes.max(chunk_len);
            s.counts.written_bytes = s.counts.written_bytes.saturating_add(chunk_len);
            s.open.insert(open, (key, wrote));
        });
        Ok(())
    }

    async fn commit_inner(self) -> Result<FileInfo, StoreError> {
        let Self {
            inner,
            key,
            mode,
            created_at,
            begun,
            head,
            body,
            begun_seq,
            begun_losses,
            begun_inputs,
            wrote,
            digest,
            first,
            log,
            open,
        } = self;
        let header = parse_header(&head);
        let pages = pages_digest(&body);
        let kept = is_uploaded_tx(key).then(|| Arc::new(body));
        let open_id = open.id;
        drop((first, open));
        let late_before = lock(&log.state).late.as_ref().map(|late| late());
        let outcome = inner.commit().await;
        log.with(|s| {
            bump(&mut s.counts.commits);
            let taken = matches!(outcome, Err(StoreError::AlreadyExists { .. }));
            if is_uploaded_tx(key) || !taken {
                s.last_committed.insert(key, s.events.len());
            }
            // A put answered with a failure may still land, any time, unless the store's own word
            // rules it out (`may_land`): a later put of the key with other pages races it, and
            // either may be what the key holds. The engine's belief never excuses one.
            // A merge's output is the same pages only while its inputs are: the bucket's inputs
            // at each send say whether another hand changed them between.
            let inputs_now = |s: &TapState| {
                let inputs = s.inputs.as_ref().map(|inputs| inputs(&key));
                InputsAt::of(s.events.len(), &key, &inputs.unwrap_or_default())
            };
            let merged = !is_uploaded_tx(key);
            // What the bucket says of a failed put, when there is one to ask.
            let held_late = outcome.is_err() && s.late.as_ref().map(|late| late()) > late_before;
            let beneath = match (&outcome, &s.landed) {
                (Err(_), Some(probe)) => Some(if probe(&key) == Some(digest) {
                    Beneath::Holds
                } else if held_late {
                    Beneath::HeldLate
                } else {
                    Beneath::Neither
                }),
                (Ok(_) | Err(_), _) => None,
            };
            if let Some(pages) = pages {
                if !merged {
                    s.note_level_zero_send(key, pages, begun_losses);
                }
                if s.doubted_pages
                    .get(&key)
                    .is_some_and(|first| *first != pages)
                {
                    s.sent_other_pages.push(key);
                    if !merged && s.lost_since_doubted(key) {
                        s.resent_later.push(key);
                    }
                    if merged && let Some(first) = s.doubted_inputs.get(&key).cloned() {
                        let again = inputs_now(s);
                        let first_pages = s.doubted_pages.get(&key).copied().unwrap_or_default();
                        s.sent_again.push(SentAgain {
                            key,
                            first,
                            again,
                            pages,
                            first_pages,
                        });
                    }
                }
                if let Err(err) = &outcome
                    && may_land(err, beneath)
                {
                    if merged && !s.doubted_pages.contains_key(&key) {
                        let first = begun_inputs.as_ref().map_or_else(
                            || inputs_now(s),
                            |(at, inputs)| InputsAt::of(*at, &key, inputs),
                        );
                        s.doubted_inputs.insert(key, first);
                    }
                    s.doubted_pages.entry(key).or_insert(pages);
                    s.doubted_process.entry(key).or_insert(s.process);
                }
            }
            // An object the store accepted is recorded. The recorder sits below `Faults`, so a
            // commit it sees fail published only if the store failed after the bucket took it,
            // which the bucket itself says (`Recorder::landed_through`).
            // With a bucket to ask, a failed commit may have published and been removed again
            // (an S3 store deletes an object whose ETag came back wrong before it reports the
            // error): the engine may delete the key either way, so it is listed as rejected.
            let landed = match (&outcome, beneath) {
                (Ok(_), _) => true,
                (Err(_), Some(beneath)) => {
                    s.rejected.push(key);
                    beneath == Beneath::Holds
                }
                (Err(_), None) => false,
            };
            // Only a request the bucket holds to land late can still land: a put the bucket
            // neither took nor holds, or that no bucket can land late, is resolved, and keeping
            // it would keep its key's bytes past every delete (`TapState::forget`).
            // It can hold the request and the same bytes at once: a replace of what the key holds.
            if held_late && outcome.as_ref().is_err_and(|err| may_land(err, beneath)) {
                s.unlanded.entry((key, digest)).or_default().push(begun);
            }
            let held = |s: &TapState| {
                s.events
                    .iter()
                    .any(|event| matches!(event, RecorderEvent::Put { key: at, .. } if *at == key))
            };
            if matches!(outcome, Err(StoreError::AlreadyExists { .. })) && held(s) {
                s.counts.refused_held_bytes = s.counts.refused_held_bytes.saturating_add(wrote);
                s.counted_whole.insert(open_id);
            }
            if matches!(outcome, Err(StoreError::CreateOnlyUnsupported { .. })) {
                s.counts.create_only_refused = s.counts.create_only_refused.saturating_add(1);
                let answered_seq = s.seq;
                let open_then = s
                    .open
                    .iter()
                    .filter(|(id, _)| s.create_only_open.contains(id))
                    .map(|(id, (_, sent))| (*id, *sent))
                    .collect();
                s.create_only_refusals.push(CreateOnlyRefusal {
                    key,
                    open: open_id,
                    begun_seq,
                    answered_seq,
                    bytes: wrote,
                    open_then,
                });
            }
            if landed {
                s.landed_body(key, digest, || kept);
                s.counts.committed_bytes = s.counts.committed_bytes.saturating_add(wrote);
                s.counted_whole.insert(open_id);
                let (at, high) = s.times();
                if outcome.is_err() {
                    let place = s.events.len();
                    s.doubted_puts.insert(place);
                }
                s.filled(&key);
                s.events.push(RecorderEvent::Put {
                    key,
                    mode,
                    header,
                    origin: header.and_then(|h| h.fields().wal),
                    created_at,
                    size: wrote,
                    digest,
                    begun,
                    at,
                    high,
                });
            }
        });
        outcome
    }
}

#[derive(Debug, Default)]
struct StageState {
    volatile: BTreeSet<FileKey>,
    resolved: BTreeMap<FileKey, Timestamp>,
    // Unlinks since the directory's last sync, with what each entry durably held then.
    unlinked: BTreeMap<FileKey, Durable>,
    // Whether a power loss may put an unsynced entry back: the block law's directory rule.
    entries_revert: bool,
}

/// What a directory entry durably held: a file's bytes and created-at time, or no file.
type Durable = Option<(Vec<u8>, Timestamp)>;

/// What a power loss did to one volatile staged file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The file is gone.
    Dropped,
    /// The file is cut to its first `kept` bytes.
    Torn {
        /// The bytes that survive, fewer than the file had.
        kept: u64,
    },
    /// The file was unlinked and the directory never synced after: the unlink is undone and
    /// the file is back as it durably was.
    Restored,
}

/// The side of a [`Volatile`] the simulator keeps: which keys are volatile, and the
/// power loss itself.
#[derive(Clone, Debug, Default)]
pub struct VolatileHandle {
    state: Arc<Mutex<StageState>>,
}

/// How much a power loss reads of a file at once.
const LOSS_READ: u32 = 1 << 20;

impl VolatileHandle {
    /// A key that is visible but not yet durable.
    pub fn mark_volatile(&self, key: FileKey) {
        lock(&self.state).volatile.insert(key);
    }

    /// A directory sync: every earlier rename and unlink is now durable.
    pub fn fsync_all(&self) {
        let mut state = lock(&self.state);
        state.volatile.clear();
        state.unlinked.clear();
    }

    /// From now on a power loss undoes each unlink the directory has not synced since, or
    /// keeps it, on a coin: the directory-entry rule of [`crate::crash_law::CrashLaw::Blocks`],
    /// as the real-SQLite fault VFS applies it. Without this, unlinks stay done, as under
    /// [`crate::crash_law::CrashLaw::AllOrNothing`].
    pub fn revert_unsynced_entries(&self) {
        lock(&self.state).entries_revert = true;
    }

    /// Unlinks since the directory's last sync.
    #[must_use]
    pub fn unsynced_unlinks(&self) -> Vec<FileKey> {
        lock(&self.state).unlinked.keys().copied().collect()
    }

    /// The keys a power loss would hit now.
    #[must_use]
    pub fn volatile(&self) -> Vec<FileKey> {
        lock(&self.state).volatile.iter().copied().collect()
    }

    /// Drops each volatile key or cuts it to a seeded prefix of its bytes, in
    /// `raw` (a handle to the store under the wrappers), then forgets the volatile
    /// set. A key that is already gone is skipped.
    ///
    /// # Errors
    /// The store's error when it cannot read, delete or rewrite a file.
    pub async fn power_loss<S: ObjectStore>(
        &self,
        raw: &S,
        entropy: &dyn Entropy,
    ) -> Result<Vec<(FileKey, Lost)>, StoreError> {
        let keys = self.volatile();
        let mut lost = Vec::new();
        for key in keys {
            let bytes = match read_all(raw, &key).await {
                Ok(bytes) => bytes,
                Err(StoreError::NotFound { .. }) => continue,
                Err(other) => return Err(other),
            };
            let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let torn = entropy.below(2) == 1;
            if torn {
                let kept = entropy.below(len);
                let prefix = bytes
                    .get(..usize::try_from(kept).unwrap_or(0))
                    .unwrap_or_default();
                let created_at = lock(&self.state).resolved.get(&key).copied();
                let mut up = raw
                    .begin_upload(
                        &key,
                        created_at.unwrap_or(Timestamp::from_unix_millis(0)),
                        WriteMode::Replace,
                    )
                    .await?;
                up.write(prefix).await?;
                up.commit().await?;
                lost.push((key, Lost::Torn { kept }));
            } else {
                raw.delete(&[key]).await?;
                lost.push((key, Lost::Dropped));
            }
        }
        lost.extend(self.undo_unlinks(raw, entropy).await?);
        self.fsync_all();
        Ok(lost)
    }

    /// Under the block law, each unsynced unlink is undone or kept on a coin; drawn after
    /// every volatile key, so a run without unlinks draws as before.
    async fn undo_unlinks<S: ObjectStore>(
        &self,
        raw: &S,
        entropy: &dyn Entropy,
    ) -> Result<Vec<(FileKey, Lost)>, StoreError> {
        let (revert, unlinked) = {
            let mut state = lock(&self.state);
            (state.entries_revert, std::mem::take(&mut state.unlinked))
        };
        let mut lost = Vec::new();
        for (key, durable) in unlinked.into_iter().filter(|_| revert) {
            if entropy.below(2) == 0 {
                continue;
            }
            let Some((bytes, created_at)) = durable else {
                continue;
            };
            let mut up = raw
                .begin_upload(&key, created_at, WriteMode::Replace)
                .await?;
            up.write(&bytes).await?;
            up.commit().await?;
            lost.push((key, Lost::Restored));
        }
        Ok(lost)
    }
}

/// Every file `store` holds at `level`, ascending by key: the listing followed page by page
/// to its end. The simulator reads a store's whole level through this, never one
/// [`ObjectStore::list`] call, which answers at most [`PageLimit::MAX`] keys: a long run holds
/// more level-0 files than that, and a judge that saw only the first page would hold the
/// replica behind at its thousandth file (`docs/decisions/D358.md`).
///
/// # Errors
/// The store's error when a page cannot be listed; a listing whose cursor does not move forward
/// fails as a transient list error, as no store the simulator builds pages that way.
pub async fn list_whole<S: ObjectStore>(store: &S, level: Level) -> Result<Listing, StoreError> {
    let mut whole = Listing::empty();
    let mut at = Some(ListAt::first(level));
    while let Some(here) = at {
        let page = store.list(here.level, here.after, PageLimit::MAX).await?;
        whole.files.extend(page.files);
        whole.skipped = whole.skipped.saturating_add(page.skipped);
        at = here
            .following(page.next)
            .map_err(|_stalled: lsr_core::ListingStalled| StoreError::Transient {
                op: StoreOp::List,
                kind: std::io::ErrorKind::InvalidData,
            })?;
    }
    Ok(whole)
}

/// What `key`'s directory entry holds in `store` now, read before an unlink: its bytes and
/// created-at time, or nothing when there is no such file.
async fn entry_of<S: ObjectStore>(store: &S, key: &FileKey) -> Result<Durable, StoreError> {
    let listing = list_whole(store, key.level()).await?;
    let Some(info) = listing.files.iter().find(|f| f.key == *key) else {
        return Ok(None);
    };
    let created_at = store.created_at(info).await?.at();
    Ok(Some((read_all(store, key).await?, created_at)))
}

async fn read_all<S: ObjectStore>(store: &S, key: &FileKey) -> Result<Vec<u8>, StoreError> {
    let Some(chunk) = ReadLen::new(LOSS_READ) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    loop {
        let offset = u64::try_from(out.len()).unwrap_or(u64::MAX);
        let part = store.read(key, offset, chunk).await?;
        let done = u64::try_from(part.len()).unwrap_or(0) < chunk.get();
        out.extend_from_slice(&part);
        if done {
            return Ok(out);
        }
    }
}

/// Power-loss bookkeeping for the staging store.
///
/// A commit that returns an error after publishing models "rename done, sync
/// failed": the key is visible and volatile. [`Faults`] reports such a commit
/// through [`Faults::volatile_on_late_error`], because the wrapper that fails a
/// commit sits above this one and this one saw it succeed. A later successful
/// commit is a directory sync and makes every earlier rename durable. So is a
/// successful delete, as the directory store syncs each directory it deleted
/// from; [`Volatile::unsynced_deletes`] models a store that does not, whose
/// unlinks a power loss may undo.
#[derive(Clone, Debug)]
pub struct Volatile<S> {
    inner: S,
    handle: VolatileHandle,
    sync_after_delete: bool,
}

impl<S> Volatile<S> {
    /// Wraps `inner` with nothing volatile.
    #[must_use]
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            handle: VolatileHandle::default(),
            sync_after_delete: true,
        }
    }

    /// The same store, deleting without syncing the directory after: an unlink
    /// stays undoable until a later commit syncs it.
    #[must_use]
    pub const fn unsynced_deletes(mut self) -> Self {
        self.sync_after_delete = false;
        self
    }

    /// The handle; clones share state.
    #[must_use]
    pub fn handle(&self) -> VolatileHandle {
        self.handle.clone()
    }
}

impl<S: ObjectStore> ObjectStore for Volatile<S> {
    type Upload = StageUpload<S::Upload>;

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.inner.read(key, offset, len).await
    }

    async fn open(&self, key: &FileKey) -> Result<Option<Box<dyn Opened>>, StoreError> {
        self.inner.open(key).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        let inner = self
            .inner
            .begin_sized_upload(key, created_at, mode, len)
            .await?;
        lock(&self.handle.state).resolved.insert(*key, created_at);
        Ok(StageUpload {
            inner,
            handle: self.handle.clone(),
        })
    }

    /// An unlink, then a directory sync, as the directory store does; with
    /// [`Volatile::unsynced_deletes`], no sync: until the next commit syncs the directory, a
    /// power loss may undo the unlink ([`VolatileHandle::revert_unsynced_entries`]). A key
    /// whose own rename was never synced durably held nothing.
    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        let mut before = Vec::new();
        for key in keys.iter().filter(|_| !self.sync_after_delete) {
            let (seen, volatile) = {
                let state = lock(&self.handle.state);
                (
                    state.unlinked.contains_key(key),
                    state.volatile.contains(key),
                )
            };
            if !seen {
                let durable = if volatile {
                    None
                } else {
                    entry_of(&self.inner, key).await?
                };
                before.push((*key, durable));
            }
        }
        self.inner.delete(keys).await?;
        {
            let mut state = lock(&self.handle.state);
            state.unlinked.extend(before);
            for key in keys {
                state.volatile.remove(key);
                state.resolved.remove(key);
            }
        }
        if self.sync_after_delete {
            self.handle.fsync_all();
        }
        Ok(())
    }

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }
}

/// An upload through [`Volatile`].
#[derive(Debug)]
pub struct StageUpload<U> {
    inner: U,
    handle: VolatileHandle,
}

impl<U: Upload> Upload for StageUpload<U> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.inner.write(chunk).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        self.inner.write_from(chunk, again).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let info = self.inner.commit().await?;
        self.handle.fsync_all();
        Ok(info)
    }

    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.inner.flight(rest).await
    }

    async fn abort(self) -> Result<(), StoreError> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests;
