//! Upload sequencing: staged L0 files go to the replica one at a time, in
//! ascending transaction order, each one verified on the way out.
//!
//! The state is what this engine knows about the replica's newest transaction.
//! [`UploadState::Unknown`] (boot) and [`UploadState::ListFirst`] (after a commit
//! error) both plan a listing before anything is written, because a commit that
//! failed may still have published the object. Steady state makes no LIST call:
//! the next upload is always the confirmed transaction plus one.
//!
//! A file is confirmed in exactly two ways: its commit returned the key with
//! the size that was written, or a listing found the key and the listed object,
//! read back, is the staged file byte for byte. A size alone confirms nothing:
//! a store that acknowledged wrong bytes of the right size would pass it. A
//! listed object that is not a whole LTX file naming its key (a short object,
//! a torn write) confirms nothing and the key is uploaded again over the same
//! name, which replaces it. A listed object that verifies but differs from the
//! staged file (a run before a power loss uploaded another commit under the
//! id, or a staging backup was put back) is never written over: it may
//! already be compacted into higher levels, so it stands, and the listing
//! reports [`Did::Diverged`] for the actor to drop the staged files from it on
//! and snapshot above it. A key with no staged counterpart (staging is dropped once a
//! file is confirmed) must decode and verify as LTX naming that key, else the
//! replica is corrupt; a boot leaves it to its own later steps, which read what they need of
//! it, once ([`Uncopied`]). The read-back runs at boot and after an ambiguous commit
//! only. A listing is also
//! never trusted to move the position backwards or past the local position: either
//! is a persistent fault for the actor's configured response, not a guess.
//!
//! The replica's store is required to list its own writes (docs/decisions/D173.md), so a
//! listing is taken as it stands: a file it shows past the local position is another
//! writer's (`Fault::RemoteAheadOfLocal`), and an end below what was confirmed is a
//! regression (`Fault::RemoteRegressed`). A write whose answer was lost is the one case a
//! listing is not needed for: the next put is create-only and the bucket refuses it.
//!
//! Each staged file is streamed through the LTX decoder while it is copied. The
//! bytes are written to an upload that no listing can see, and the upload is
//! committed only after the decoder verified the whole file (its own trailer checksum) and its
//! header names exactly the key. Otherwise the upload is aborted and the staged file is
//! reported lost (`Fault::StagedLost`): a file that does not verify never becomes visible. A
//! file that verifies is sent as it is, as Go sends what it finds in its local directory
//! (`docs/decisions/D602.md`). One failed read is evidence about the read, not the
//! file, so the actor retries; when a read on a later tick fails too, it
//! deletes the file and everything staged after it ([`drop_staged_from`]) and
//! snapshots in its place. At boot, the one pass over the staged files
//! (`crate::witness::scan`) applies the same rule before anything is uploaded.
//!
//! Every upload here is of a key the engine takes to be free (the confirmed
//! transaction plus one), so it is a [`WriteMode::New`] write: the bucket, not
//! a listing, refuses a key that is taken, which a stale listing or another
//! writer cannot hide. A refused commit reads the object back:
//! - an object that ends where the staged file does, in the same bytes, is
//!   this engine's own earlier commit whose answer was lost: confirmed, as
//!   [`Did::AlreadyPut`];
//! - a staged copy that does not verify on a read of its own is
//!   `Fault::StagedLost`, and nothing is judged from it;
//! - an object that is not a whole LTX file naming the key is replaced, as a
//!   listing's read-back replaces one;
//! - a verifying object with the same whole-file checksum is confirmed as
//!   [`Did::AlreadyPut`]; one with a different checksum is another writer's or
//!   an earlier run's, so the replica is listed at once and judged by the
//!   listing's rules above ([`Did::Diverged`], or `Fault::RemoteAheadOfLocal`
//!   when the replica is ahead). A listing that still ends below the refused
//!   key hides a file the bucket holds: `Fault::RemoteRegressed`, never a
//!   second put of the key in the same step. One that shows the key, whose
//!   object now reads torn after it verified, is `Fault::StoreTransient`.
//!
//! A failure before the commit leaves the state alone (nothing could have been
//! published). A failure of the commit itself gives [`UploadState::ListFirst`],
//! except a checksum refusal: the state stays and the same key is written again, with
//! nothing deleted. The refusal says nothing about the key (S3 refuses a body before it looks
//! at the create-only condition), which may hold an earlier attempt's object; a retry that
//! finds the key taken reads it back as any refusal does (`docs/decisions/D280.md`). A part
//! count that differs comes after the store published, so it lists first: a retry that
//! replaces would otherwise write over the object unread (`docs/decisions/D377.md`).
//!
//! **A slice per step.** A step hands the replica at most its budget of file bytes
//! ([`SLICE`] a tick), so a file as long as the database does not hold the engine for its
//! length (`docs/decisions/D217.md`). What is left of a file is a [`Sending`]: the decoder
//! part-way through it, the bytes tallied so far and the upload begun for it, kept by the
//! caller between steps in an [`InFlight`]. A send is in one of three phases ([`Phase`]): its
//! header not whole yet (nothing is begun, so it holds no write mode and begins under the guard
//! of the step that finds the header whole), begun (the upload's writer holds the mode the
//! store fixed), or read to its last byte and waiting for its parts (`docs/decisions/D587.md`). The next step reads on from where the last
//! stopped, so every byte sent is still verified on the read that produced it, and the
//! upload is committed only when the whole file verified. Nothing of a
//! send is on disk: a fault, a restart or a rebuild starts the file again from its first
//! byte, and the upload it had begun is aborted, or left as scratch the next boot clears.
//! Whatever deletes staged files asks the [`InFlight`] first ([`Unsent`]), so a file is
//! never deleted under a send of it. Tests run the same steps until a file is
//! whole (`upload_next`). Core runs no timer: the actor steps [`upload_step`] up to its per-tick limits.
//!
//! **One open file a send.** A staging store that has a file to hold open
//! ([`ObjectStore::open`]: the directory store, which otherwise opens the file again for
//! every chunk) is asked for it at the send's first byte, and every chunk of every slice is
//! read through what it gave, kept in the [`Sending`] and dropped with it. What is held is
//! the file that was opened. A file renamed over the staged one under a send is therefore
//! not read: the file the send began with goes up, verified chunk by chunk and whole, where
//! a store read by range reads the new file and refuses the send (`docs/decisions/D234.md`). The second read a store with parts asks for ([`Staged`]) is
//! a read by name either way, so it still refuses a file that is no longer the one first
//! read.

use std::io;
use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::{Arc, Mutex, PoisonError};

use lsr_ltx::{Decoder, Timestamp, Txid, TxidRange, Verified};

use crate::fault::role::Role;
use crate::fault::{BugSite, Fault};
use crate::inventory::{EmptyLevels, Inventory, InventoryError};
use crate::layout::{FileInfo, FileKey, Level, ListedTime};
use crate::ltx_read::{LtxRead, Next as ReadNext, ReadFault, verified};
use crate::publish::{self, Open, Parts, Unpublished, Writer};
use crate::reach::{Remember, ReplicaReach};
use crate::store::{
    Again, BoxFuture, Flight, ListAt, ObjectStore, Opened, PageLimit, ReadLen, Reread, Rest, Seen,
    SeenBytes, StoreError, StoreOp, WriteMode,
};

/// How much of a staged file is read at once.
const CHUNK: ReadLen = ReadLen::or_chunk(256 * 1024);

/// The most bytes of staged files one tick hands the replica unless the configuration says
/// otherwise: 8 MiB, 32 reads of [`CHUNK`]. A tick with a slice makes at most that many
/// reads and writes, each within its store's own deadline (`docs/decisions/D217.md`).
const SLICE: NonZeroU64 = NonZeroU64::MIN.saturating_add(8 * 1024 * 1024 - 1);

/// What this engine knows about the replica's newest transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UploadState {
    /// Nothing yet (boot): list before writing.
    Unknown,
    /// The replica holds everything through this transaction (`None`: it is empty).
    At(Option<Txid>),
    /// A commit failed after the object may have become visible: list before
    /// writing. `confirmed` is what was known before that upload.
    ListFirst {
        /// The newest transaction confirmed before the failed commit.
        confirmed: Option<Txid>,
    },
}

impl UploadState {
    /// The newest confirmed transaction, if any is known.
    #[must_use]
    pub const fn confirmed(self) -> Option<Txid> {
        match self {
            Self::Unknown => None,
            Self::At(confirmed) | Self::ListFirst { confirmed } => confirmed,
        }
    }
}

/// What the next step does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadPlan {
    /// Everything staged is on the replica.
    Idle,
    /// List the replica to learn its newest transaction.
    List,
    /// Upload this staged file.
    Upload(FileKey),
}

/// Upload limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadConfig {
    /// Files uploaded per tick before yielding (Go `MaxSyncLTXFiles`,
    /// `replica.go:208-218`). `None`: all that are staged.
    pub files_per_tick: Option<NonZeroU32>,
    /// Bytes of staged files one tick reads and hands the replica before yielding: 8 MiB
    /// unless a test or the simulator says otherwise. A file they run out in stays in flight,
    /// and the next upload step sends on from there (`docs/decisions/D217.md`).
    pub bytes_per_tick: NonZeroU64,
}

impl Default for UploadConfig {
    fn default() -> Self {
        Self {
            files_per_tick: None,
            bytes_per_tick: SLICE,
        }
    }
}

/// What one step did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Did {
    /// There was nothing to do.
    Nothing,
    /// The replica was listed; `newest` is what is now confirmed.
    Listed {
        /// The confirmed newest transaction.
        newest: Option<Txid>,
    },
    /// One file was committed.
    Put(FileInfo),
    /// The bucket refused the upload of this key because it already held the
    /// same bytes, read back: this engine's earlier commit, whose answer was
    /// lost or whose listing was stale, is confirmed.
    AlreadyPut(FileKey),
    /// The replica was listed and the staged files from `confirmed` on cannot
    /// continue it, so they must go and new content takes a transaction above
    /// it: the replica's newest level-0 object verifies and differs from the
    /// staged file under the same key (`confirmed` is that key's
    /// transaction). It stands and is confirmed, since it may already be
    /// compacted into higher levels and writing over it would give one
    /// transaction two contents. Whether the staged files after it continue
    /// the replica is not a listing's to judge: the boot's pass over them is
    /// (`crate::witness`).
    Diverged {
        /// The newest transaction the replica holds, now confirmed: also the first staged
        /// transaction that cannot follow it.
        confirmed: Txid,
    },
}

/// A step that went through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Uploaded {
    /// The state to plan from next.
    pub state: UploadState,
    /// What the step did.
    pub did: Did,
}

/// A step that failed. `state` is the state to plan from next, and what the
/// fault's policy then decides is the actor's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadFailed {
    /// The state to plan from next.
    pub state: UploadState,
    /// What went wrong.
    pub fault: Fault,
}

/// Where a staged file lands on the replica: the initial `[1, 1]` base goes directly to
/// level 9 (Go v0.5.21 #1514), avoiding a duplicate full-database upload at level 0 and level 9;
/// every later staged file goes to level 0.
#[must_use]
pub(crate) fn remote_key(staged: FileKey) -> FileKey {
    if staged == FileKey::staged(Txid::MIN) {
        FileKey::snapshot(Txid::MIN)
    } else {
        staged
    }
}

/// The next step from a state, given the newest staged transaction. The file named is the
/// single-id key at the next id; the step opens the staged file under it ([`open_staged`]). Pure.
#[must_use]
pub(crate) fn plan_upload(state: &UploadState, newest_staged: Option<Txid>) -> UploadPlan {
    match state {
        UploadState::Unknown | UploadState::ListFirst { .. } => UploadPlan::List,
        UploadState::At(confirmed) => {
            let next = confirmed.map_or(Some(Txid::MIN), Txid::next);
            match (next, newest_staged) {
                (Some(next), Some(position)) if next <= position => {
                    UploadPlan::Upload(FileKey::staged(next))
                }
                _ => UploadPlan::Idle,
            }
        }
    }
}

/// Runs one step of [`plan_upload`]: a listing, one upload, or nothing. For tests: the engine
/// steps `upload_step` itself.
///
/// `staging` holds the staged L0 files; `remote` is the replica. A file is
/// uploaded as it is, once its own bytes verify on the read that sends it.
///
/// # Errors
/// [`UploadFailed`] with the state to continue from and the fault. A listing
/// that shows the replica ahead of `newest_staged` or behind what was confirmed, a
/// staged file that is missing or fails verification: persistent faults
/// (another writer, a replica that went backwards) and `StagedLost`.
#[cfg(any(test, feature = "testing"))]
pub async fn upload_next<L: ObjectStore, S: ObjectStore>(
    state: UploadState,
    staging: &L,
    remote: &S,
    newest_staged: Option<Txid>,
) -> Result<Uploaded, UploadFailed> {
    let staging = &crate::fault::role::Staging(staging);
    let remote = &crate::fault::role::Replica(remote);
    let with = WriteMode::New;
    let mut in_flight = InFlight::default();
    let mut reach = ReplicaReach::at(state);
    loop {
        let mut budget = SLICE.get();
        let step = upload_step(
            &mut reach,
            (staging, remote),
            newest_staged,
            with,
            (&mut in_flight, &mut budget),
        );
        if let Some(uploaded) = step.await? {
            return Ok(uploaded);
        }
    }
}

/// One step of [`plan_upload`]: a listing, nothing, or the planned file sent until it is
/// whole or `budget`, bytes of staged files this step may still read, runs out. `None` is
/// the budget running out part-way through a file, which `in_flight` then keeps for the
/// next step. A send in flight that is not of the planned file is ended first.
///
/// # Errors
/// A listing that shows the replica ahead of `newest_staged` or behind what was confirmed, a
/// staged file that is missing or fails verification: persistent faults (another writer, a
/// replica that went backwards) and `StagedLost`. A failed step leaves nothing in flight.
pub(crate) async fn upload_step<L: Role, S: Role>(
    reach: &mut ReplicaReach,
    (staging, remote): (&L, &S),
    newest_staged: Option<Txid>,
    mode: WriteMode,
    (in_flight, budget): (&mut InFlight, &mut u64),
) -> Result<Option<Uploaded>, UploadFailed> {
    let state = reach.state();
    let plan = plan_upload(&state, newest_staged);
    let file = match plan {
        // A send in flight reads on from the file it holds, which may be gone from staging by
        // now (`Opened` follows the file, not the name), so only one not begun is opened.
        UploadPlan::Upload(key) => match in_flight.holding(&key) {
            Some(file) => Some((file, None)),
            None => open_staged(staging, key)
                .await
                .map_err(|fault| fail(state, fault))?,
        },
        UploadPlan::Idle | UploadPlan::List => None,
    };
    if let Some((file, _)) = &file {
        in_flight.oldest = Some(file.staged_at());
    }
    let sending = in_flight.take_for(file).await;
    match (plan, sending) {
        (UploadPlan::Idle, _) => Ok(Some(Uploaded {
            state,
            did: Did::Nothing,
        })),
        (UploadPlan::List, _) => {
            let ids = (reach.vouched(), own_bound(reach));
            let (listed, _, inventory) =
                list_step(state, staging, remote, newest_staged, ids, Uncopied::Verify).await?;
            reach.listed(listed.state, inventory.newest());
            Ok(Some(listed))
        }
        (UploadPlan::Upload(key), Some(sending)) => {
            let sending = match in_flight.under::<L, S>(sending, mode).await {
                Ok(Some(sending)) => sending,
                Ok(None) => return Ok(None),
                Err(err) => return settle_put(state, key, Err(err)).map(Some),
            };
            let stores = (staging, remote);
            let flight = (in_flight, budget);
            put_step(reach, stores, sending, newest_staged, flight, mode).await
        }
        // No staged file starts at the next id: refused as a lost one is.
        (UploadPlan::Upload(_), None) => Err(fail(state, Fault::StagedLost)),
    }
}

/// The staged file under `key`, held open; `None` when staging holds none. It is opened by its
/// name, as Go opens it, and its length and time come from the open file: a listing reads the
/// whole directory, so one a file made a backlog of n files cost n squared
/// (`docs/decisions/D755.md`). Only a store with nothing to hold open is listed.
async fn open_staged<L: Role>(
    staging: &L,
    key: FileKey,
) -> Result<Option<(Pending, Option<Box<dyn Opened>>)>, Fault> {
    match staging.open(&key).await {
        Ok(Some(held)) => Ok(Some((Pending::of(&held.info()), Some(held)))),
        Ok(None) => {
            let listed = staged_at(staging, key.range().min()).await?;
            Ok(listed.map(|file| (file, None)))
        }
        Err(StoreError::NotFound { .. }) => Ok(None),
        Err(err) => Err(L::fault(&err)),
    }
}

/// The staged level-0 file that starts at `next`, with its length;
/// `None` when staging holds none. One listing page of two entries, past the id before it.
async fn staged_at<L: Role>(staging: &L, next: Txid) -> Result<Option<Pending>, Fault> {
    let after = next.prev().map(TxidRange::single);
    let limit = PageLimit::new(2).unwrap_or(PageLimit::ONE);
    let page = staging
        .list(Level::ZERO, after, limit)
        .await
        .map_err(|err| L::fault(&err))?;
    Ok(page
        .files
        .iter()
        .find(|info| info.key.range().min() == next)
        .map(Pending::of))
}

/// A staged file about to be sent: its key and the length it had when found, which the upload
/// takes as the plan of its request shape and never as a promise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Pending {
    key: FileKey,
    size: u64,
    /// What staging says of when the file was staged.
    listed: ListedTime,
}

impl Pending {
    const fn of(info: &FileInfo) -> Self {
        Self {
            key: info.key,
            size: info.size,
            listed: info.listed,
        }
    }

    /// When the file was staged, as staging says.
    fn staged_at(&self) -> Timestamp {
        self.listed.shown()
    }
}

fn fail(state: UploadState, fault: Fault) -> UploadFailed {
    UploadFailed { state, fault }
}

/// The newest id the replica may hold this engine's own put of with no listing confirming it:
/// what it confirmed or sent, and what its drops vouched for. Unbounded while nothing is known of
/// the replica (an uploader run outside an engine): what earlier processes put is the boot's to
/// judge.
fn own_bound(reach: &ReplicaReach) -> Option<Txid> {
    if matches!(reach.state(), UploadState::Unknown) {
        return Some(Txid::MAX);
    }
    reach.own_reach().max(reach.vouched())
}

/// A listing failure as the fault the uploader and the actor route.
pub(crate) fn inventory_fault<R: Role>(err: &InventoryError) -> Fault {
    match err {
        InventoryError::Store(err) => R::fault(err),
        InventoryError::ConflictingDuplicate { .. } | InventoryError::ListingStalled(_) => {
            Fault::RemoteCorrupt
        }
    }
}

/// What a listing makes of the replica's newest file when staging holds no copy of it that
/// verifies, so there is nothing to compare it with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Uncopied {
    /// It is read whole and must verify, else the replica is corrupt.
    Verify,
    /// It is confirmed unread. A boot's later steps read what they decide from: read here as
    /// well, a file that can be the whole database was downloaded twice
    /// (`docs/decisions/D766.md`).
    Leave,
}

impl Uncopied {
    async fn judge<S: Role>(self, remote: &S, key: &FileKey) -> Result<TailVerdict, Fault> {
        match self {
            Self::Verify => remote_decodes(remote, key).await?,
            Self::Leave => {}
        }
        Ok(TailVerdict::Sound)
    }
}

/// The uploader's listing of every level, what it showed of which levels 1 to 8 are
/// empty (the boot keeps that for maintenance, `EmptyLevels`), and the listing itself (the
/// boot judges its staged copies against it, [`staged_replaced`]).
pub(crate) async fn list_step<L: Role, S: Role>(
    state: UploadState,
    staging: &L,
    remote: &S,
    newest_staged: Option<Txid>,
    (vouched, own): (Option<Txid>, Option<Txid>),
    uncopied: Uncopied,
) -> Result<(Uploaded, EmptyLevels, Inventory), UploadFailed> {
    let starts = Level::ALL.map(ListAt::first);
    let inventory = Inventory::load_from(remote, &starts)
        .await
        .map_err(|err| fail(state, inventory_fault::<S>(&err)))?;
    let mut empty = EmptyLevels::default();
    empty.learn(&inventory, &starts);
    let confirmed = state.confirmed();
    let newest = inventory.newest();
    if newest > newest_staged {
        return Err(fail(state, Fault::RemoteAheadOfLocal));
    }
    if newest < confirmed {
        return Err(fail(state, Fault::RemoteRegressed));
    }
    let known = match newest {
        Some(tail) if newest > confirmed => {
            let listed = listed_tail(&inventory, tail);
            let verdict = match listed {
                Some(info) => judge_tail((staging, remote), (info.key, info.size), own, uncopied)
                    .await
                    .map_err(|fault| fail(state, fault))?,
                // The newest transaction is in a higher level only: nothing
                // at level 0 to read back.
                None => TailVerdict::Sound,
            };
            match verdict {
                TailVerdict::Sound => newest,
                // Replacing the tail would end the replica below a file the listing shows that
                // already holds it: an end the boot cannot prove, so it stops.
                TailVerdict::Replace if held_above(&inventory, tail) => {
                    return Err(fail(state, Fault::RemoteCorrupt));
                }
                // An id one of this engine's own drops vouched for holds its own earlier upload,
                // whose bytes no staged file holds any more (the drop deleted them, and the
                // file staged at the id since has others). Two reads that failed say the read
                // lied or the object rotted, never that the staged file is what it was cut
                // from, so the object stands and the staged files go, as for a divergence
                // (`docs/decisions/D351.md`).
                TailVerdict::Replace if Some(tail) <= vouched => {
                    return Ok((diverged(tail), empty, inventory));
                }
                // The replica stands confirmed below the file that goes over the tail.
                TailVerdict::Replace => tail.prev().max(confirmed),
                // A staged copy that differs says another writer put the object, or that the
                // staged file changed under the engine (a backup put back), and only the second
                // lets the object be this engine's own: at an id it may have put unconfirmed. Past
                // every such id (`own_bound`) the object is another writer's, whatever staging
                // holds (docs/decisions/D575.md).
                TailVerdict::Diverged if Some(tail) > own => {
                    return Err(fail(state, Fault::RemoteAheadOfLocal));
                }
                TailVerdict::Diverged => {
                    return Ok((diverged(tail), empty, inventory));
                }
            }
        }
        _ => newest,
    };
    Ok((
        Uploaded {
            state: UploadState::At(known),
            did: Did::Listed { newest: known },
        },
        empty,
        inventory,
    ))
}

/// Whether a level 1 to 9 file in `inventory` (other than the initial `[1, 1]` level-9 base
/// itself) holds `txid`: it covers it, so the transaction's file cannot be written again
/// without giving it a second content.
fn held_above(inventory: &Inventory, txid: Txid) -> bool {
    let initial = FileKey::snapshot(Txid::MIN);
    inventory.files().iter().any(|info| {
        info.key.level() != Level::ZERO && info.key != initial && info.key.range().contains(txid)
    })
}

/// The first level-0 key other than `judged` that `inventory` lists at another length than the
/// staged copy under the same key: another writer put over a file this engine uploaded (Go's
/// uploads replace without a condition). The boot treats it as it treats a newest key that
/// diverged: refused unless a takeover record covers the replica, else the staged files from
/// it on go and a snapshot follows above the replica, so a stop for another writer survives
/// a restart while the staged copy stands (`docs/decisions/D321.md`). The lengths come from
/// one listing of staging, and the replica is asked nothing more. Only a staged copy whose
/// length differs is read, to see that it verifies whole: a torn one is local damage, not
/// another writer's put (`docs/decisions/D329.md`). The newest key is [`judge_tail`]'s, which
/// reads it. Only a staging that holds the replica's
/// newest level-0 key is judged: one that ends below it is behind the replica (a backup put
/// back, another database's staging), whose lengths say nothing about another writer, and
/// the boot's page size and identity checks judge it.
pub(crate) async fn staged_replaced<L: Role>(
    staging: &L,
    inventory: &Inventory,
) -> Result<Option<Txid>, Fault> {
    let Some(judged) = inventory
        .newest()
        .filter(|newest| listed_tail(inventory, *newest).is_some())
    else {
        return Ok(None);
    };
    let listed = inventory.level(Level::ZERO);
    let initial = inventory
        .level(Level::SNAPSHOT)
        .iter()
        .find(|info| info.key == FileKey::snapshot(Txid::MIN));
    let staged = Inventory::load_from(staging, &[ListAt::first(Level::ZERO)])
        .await
        .map_err(|err| inventory_fault::<L>(&err))?;
    let staged = staged.level(Level::ZERO);
    if !staged.iter().any(|file| file.key.range().max() == judged) {
        return Ok(None);
    }
    let differs = staged.iter().filter(|staged| {
        if staged.key.range().max() == judged {
            return false;
        }
        let remote_size = listed
            .iter()
            .find(|info| info.key == staged.key)
            .or_else(|| initial.filter(|_| staged.key == FileKey::staged(Txid::MIN)))
            .map(|info| info.size);
        remote_size.is_some_and(|size| size != staged.size)
    });
    for staged in differs {
        // A staged copy that does not verify was torn on the local disk: like a torn newest
        // copy (`judge_tail`), it says nothing about the replica's object. Only a whole copy
        // at another length shows another writer's put.
        if staged_verified(staging, &staged.key).await?.is_some() {
            return Ok(Some(staged.key.range().min()));
        }
    }
    Ok(None)
}

/// The file a listing shows for `txid` as the newest uploaded transaction: the level-0 file
/// for `txid`, or for transaction 1 the initial level-9 `[1, 1]` base (Go v0.5.21 #1514).
pub(crate) fn listed_tail(inventory: &Inventory, txid: Txid) -> Option<FileInfo> {
    let key = FileKey::staged(txid);
    inventory
        .level(Level::ZERO)
        .iter()
        .find(|info| info.key == key)
        .or_else(|| {
            (txid == Txid::MIN)
                .then(|| {
                    let snap = FileKey::snapshot(Txid::MIN);
                    inventory
                        .level(Level::SNAPSHOT)
                        .iter()
                        .find(|info| info.key == snap)
                })
                .flatten()
        })
        .copied()
}

fn diverged(confirmed: Txid) -> Uploaded {
    Uploaded {
        state: UploadState::At(Some(confirmed)),
        did: Did::Diverged { confirmed },
    }
}

/// What a listing's read-back found at the replica's newest level-0 key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TailVerdict {
    /// Equal to the staged file, or with no usable staged file, what [`Uncopied`] takes:
    /// confirmed.
    Sound,
    /// Not a whole LTX file naming the key, beside a staged file that is: the
    /// staged file is uploaded over it (nothing could have compacted it).
    Replace,
    /// Both copies verify and differ: the replica's object stands.
    Diverged,
}

/// Judges the replica's newest uploaded file (`key`) against the staged level-0 file for the
/// same transaction; `size` is the replica object's listed size. Only the newest key is read
/// back: an older one was confirmed by its own commit, and reading every key at boot would
/// be a whole replica scan.
async fn judge_tail<L: Role, S: Role>(
    (staging, remote): (&L, &S),
    (key, size): (FileKey, u64),
    own: Option<Txid>,
    uncopied: Uncopied,
) -> Result<TailVerdict, Fault> {
    let tail = key.range().max();
    let staged_key = FileKey::staged(tail);
    let after = staged_key.range().min().prev().map(TxidRange::single);
    let limit = PageLimit::ONE;
    let page = staging
        .list(Level::ZERO, after, limit)
        .await
        .map_err(|err| L::fault(&err))?;
    let Some(staged) = page.files.first().filter(|staged| staged.key == staged_key) else {
        return uncopied.judge(remote, &key).await;
    };
    // Equal ends at the listed size are the same file (D405): the body is not read, so a
    // snapshot at the tip costs a restart one request of a few bytes, not the database.
    if size == staged.size && same_ends(staging, remote, (&staged_key, &key), size).await? {
        return Ok(TailVerdict::Sound);
    }
    let Some(ours) = staged_verified(staging, &staged_key).await? else {
        // Torn staged copy: it says nothing about the replica's object. Past every id this
        // engine may have put unconfirmed (`own_bound`), though, the object is not its own: the
        // staged copy was never sent, so another writer put it (docs/decisions/D575.md).
        if Some(tail) > own {
            return Err(Fault::RemoteAheadOfLocal);
        }
        return uncopied.judge(remote, &key).await;
    };
    let Some(theirs) = verified(remote, &key, CHUNK, S::fault).await? else {
        return Ok(TailVerdict::Replace);
    };
    if ours.trailer().file_checksum() == theirs.trailer().file_checksum() {
        return Ok(TailVerdict::Sound);
    }
    // A level-9 snapshot rewritten at txid 1 (for example `replicate -once -force-snapshot`)
    // carries no WAL origin and a newer timestamp, so its file checksum differs from the
    // staged `[1, 1]` file even when every page matches. Matching pages confirm the same state.
    if key == FileKey::snapshot(Txid::MIN)
        && theirs.header().fields().wal.is_none()
        && ours.header().commit() == theirs.header().commit()
        && ours.header().page_size() == theirs.header().page_size()
        && same_pages(staging, &staged_key, remote, &key).await?
    {
        return Ok(TailVerdict::Sound);
    }
    Ok(TailVerdict::Diverged)
}

/// Whether `staged_key` in `staging` and `remote_key` in `remote` decode to the exact same
/// sequence of `(pgno, checksum)` pages, streamed in bounded memory.
async fn same_pages<L: Role, S: Role>(
    staging: &L,
    staged_key: &FileKey,
    remote: &S,
    remote_key: &FileKey,
) -> Result<bool, Fault> {
    let mut left_stream = staging.read_stream(*staged_key, 0);
    let mut right_stream = remote.read_stream(*remote_key, 0);
    let mut left = LtxRead::new(*staged_key, CHUNK);
    let mut right = LtxRead::new(*remote_key, CHUNK);
    let extract = |event: lsr_ltx::Event<'_>| -> Result<
        Option<(lsr_ltx::PageNo, lsr_ltx::PageChecksum)>,
        std::convert::Infallible,
    > {
        Ok(match event {
            lsr_ltx::Event::Header(_) => None,
            lsr_ltx::Event::Page(page) => Some((page.pgno(), page.checksum())),
        })
    };
    loop {
        let a = next_page(&mut left, &mut *left_stream, extract, L::fault).await?;
        let b = next_page(&mut right, &mut *right_stream, extract, S::fault).await?;
        match (a, b) {
            (Some(pa), Some(pb)) if pa == pb => {}
            (None, None) => return Ok(true),
            _ => return Ok(false),
        }
    }
}

async fn next_page(
    reader: &mut LtxRead,
    stream: &mut (dyn crate::store::ReadStream + '_),
    extract: impl Fn(
        lsr_ltx::Event<'_>,
    ) -> Result<
        Option<(lsr_ltx::PageNo, lsr_ltx::PageChecksum)>,
        std::convert::Infallible,
    >,
    fault: fn(&StoreError) -> Fault,
) -> Result<Option<(lsr_ltx::PageNo, lsr_ltx::PageChecksum)>, Fault> {
    loop {
        match reader.next(stream, u64::MAX, &extract).await {
            Ok(ReadNext::Event(Some(page))) => return Ok(Some(page)),
            Ok(ReadNext::Event(None)) => {}
            Ok(ReadNext::End(_)) => return Ok(None),
            Ok(ReadNext::Stopped) => return Err(BugSite::Encode.hit()),
            Err(ReadFault::Store(err)) => return Err(fault(&err)),
            Err(ReadFault::Decode(_)) => return Err(Fault::StoreTransient),
            Err(ReadFault::Rejected(never)) => match never {},
        }
    }
}

/// Whether the staged file `staged_key` and the replica's object `remote_key` are the same file,
/// judged by their ends (`docs/decisions/D405.md`): the staged copy, `size` bytes long, has sound
/// ones ([`crate::maintain::sound_ends`]), and the replica's object ends at `size` in the same
/// bytes, the checksum of the whole file, header included, among them. One request answers both
/// (`docs/decisions/D766.md`). An object damaged only before those bytes passes (D272).
///
/// # Errors
/// Either store's fault when a read fails.
async fn same_ends<L: Role, S: Role>(
    staging: &L,
    remote: &S,
    (staged_key, remote_key): (&FileKey, &FileKey),
    size: u64,
) -> Result<bool, Fault> {
    let Some((at, ours)) = crate::maintain::sound_ends(staging, staged_key, size).await? else {
        return Ok(false);
    };
    let theirs = remote
        .read(remote_key, at, END_PROBE)
        .await
        .map_err(|err| S::fault(&err))?;
    Ok(theirs == ours)
}

/// The read of [`same_ends`]: a file's last 25 bytes and one past them, which comes back only
/// when the object goes on.
const END_PROBE: ReadLen = ReadLen::or_chunk(26);

/// Reads the replica's object through the LTX decoder. It must verify whole and
/// name exactly `key`; anything else is a corrupt replica.
async fn remote_decodes<S: Role>(remote: &S, key: &FileKey) -> Result<(), Fault> {
    if remote_verifies(remote, key).await? {
        Ok(())
    } else {
        Err(Fault::RemoteCorrupt)
    }
}

/// Whether the replica's object `key` verifies whole and names exactly `key`.
///
/// # Errors
/// The replica's fault when a read fails: that says nothing about the bytes.
pub(crate) async fn remote_verifies<S: Role>(remote: &S, key: &FileKey) -> Result<bool, Fault> {
    verified(remote, key, CHUNK, S::fault)
        .await
        .map(|summary| summary.is_some())
}

/// What verified of the staged file `key`: its summary when it verifies whole and names
/// exactly `key`. A missing or unusable one does not; any other store error is the fault.
async fn staged_verified<L: Role>(staging: &L, key: &FileKey) -> Result<Option<Verified>, Fault> {
    match verified(staging, key, CHUNK, L::fault).await {
        Err(Fault::StagedLost) => Ok(None),
        other => other,
    }
}

/// The staged level-0 files whose last transaction is at least `from` (every one when
/// `None`), oldest first and a listing page at a time. A staging directory can hold any
/// number of files (Go's has no cap, and a long outage grows it), so no pass holds more of
/// it than one page.
pub(crate) struct StagedPages {
    at: Option<ListAt>,
    from: Option<Txid>,
}

impl StagedPages {
    /// From the first page.
    pub(crate) const fn from(from: Option<Txid>) -> Self {
        Self {
            at: Some(ListAt::first(Level::ZERO)),
            from,
        }
    }

    /// The next page's files at or after `from` (possibly none), or `None` past the last page.
    ///
    /// # Errors
    /// The staging store's fault when it cannot list, or lists with a cursor that stalls.
    pub(crate) async fn next<L: Role>(
        &mut self,
        staging: &L,
    ) -> Result<Option<Vec<FileInfo>>, Fault> {
        let Some(at) = self.at else {
            return Ok(None);
        };
        let page = staging
            .list(at.level, at.after, PageLimit::MAX)
            .await
            .map_err(|err| L::fault(&err))?;
        self.at = at
            .following(page.next)
            .map_err(Fault::from_staging_listing)?;
        let from = self.from;
        Ok(Some(
            page.files
                .into_iter()
                .filter(|info| from.is_none_or(|from| info.key.range().max() >= from))
                .collect(),
        ))
    }
}

/// How many staged files end past `confirmed`, the newest transaction the replica is confirmed
/// to hold, or `None` when a listing fails. `seen` is shown every file listed, counted or not.
///
/// Every page is read: a long outage stages more files than one page lists, and the first page
/// alone would count low.
#[doc(hidden)]
pub async fn staged_past<S: ObjectStore>(
    staging: &S,
    confirmed: Option<Txid>,
    mut seen: impl FnMut(&FileInfo),
) -> Option<u32> {
    let mut count = Some(0_u32);
    let mut at = Some(ListAt::first(Level::ZERO));
    while let Some(here) = at {
        let Ok(page) = staging.list(here.level, here.after, PageLimit::MAX).await else {
            return None;
        };
        for info in &page.files {
            seen(info);
            if Some(info.key.range().max()) > confirmed {
                count = count.map(|count| count.saturating_add(1));
            }
        }
        at = here.following(page.next).ok()?;
    }
    count
}

/// Deletes every staged level-0 file whose last transaction is at least
/// `from`, newest first and one at a time, so a crash part way leaves the
/// oldest of them in place and the next boot finds it again. It holds one
/// listing page at a time: each round lists to the last page and deletes it
/// from its end, so a directory of n files costs about n squared over the
/// page size in listing calls, and never n keys in memory.
///
/// # Errors
/// The staging store's fault when it cannot list or delete.
pub(crate) async fn drop_staged_from<L: Role>(
    staging: &L,
    from: Txid,
    unsent: &Unsent<'_>,
    remember: Remember<'_>,
) -> Result<(), Fault> {
    let deleted = delete_staged_from(staging, from, unsent).await;
    remember.ended(deleted.is_ok());
    deleted
}

async fn delete_staged_from<L: Role>(
    staging: &L,
    from: Txid,
    unsent: &Unsent<'_>,
) -> Result<(), Fault> {
    loop {
        let mut last = Vec::new();
        let mut pages = StagedPages::from(Some(from));
        while let Some(page) = pages.next(staging).await? {
            if !page.is_empty() {
                last = page;
            }
        }
        if last.is_empty() {
            return Ok(());
        }
        for info in last.iter().rev() {
            publish::remove_staged(staging, &[info.key], unsent)
                .await
                .map_err(|err| L::fault(&err))?;
        }
    }
}

/// Why a copy did not commit, and so what the state becomes.
enum PutError {
    /// The bucket refused a [`WriteMode::New`] commit: the key holds an
    /// object.
    Taken,
    /// Nothing can have been published.
    Before(Fault),
    /// The commit failed or its answer cannot be believed.
    Commit(Fault),
    /// The store says the bytes are not the bytes sent: the key is written again without
    /// asking, and nothing is deleted.
    Rejected(Fault),
}

/// How a send's upload is begun.
#[derive(Clone, Copy, Debug)]
enum Begin {
    /// Under the guard of the step that finds the header whole: the store fixes the write
    /// mode there, so a send that has not begun yet follows the guard however long it waited.
    Guarded,
    /// As a replace whatever the guard says: the key holds a torn object, and only a replace
    /// writes over it.
    Replacing,
}

/// Why the step that left a begun send in flight ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stopped {
    /// Its budget ran out.
    Budget,
    /// The upload has a whole part waiting for one in flight to end: nothing to do on this
    /// send until one of them ends.
    Parts,
}

/// How far a send got, and what it holds only there.
#[derive(Debug)]
enum Phase {
    /// The header is not whole: what was read waits for it, since the upload is begun from it.
    Header { held: Vec<u8>, begin: Begin },
    /// The upload is begun, in the mode its writer holds ([`Open::mode`]), and the file is
    /// read on.
    Body { open: Open, stopped: Stopped },
    /// The file's last byte was read and the whole verified: only the upload's parts and its
    /// commit are left, so a send left in this phase waits for its parts.
    Whole { open: Open },
}

impl Default for Phase {
    /// A send's first phase, to take a phase out of a send that moves to the next.
    fn default() -> Self {
        Self::Header {
            held: Vec::new(),
            begin: Begin::Guarded,
        }
    }
}

impl Phase {
    /// The begun upload, if the send has one.
    fn open_mut(&mut self) -> Option<&mut Open> {
        match self {
            Self::Header { .. } => None,
            Self::Body { open, .. } | Self::Whole { open } => Some(open),
        }
    }

    /// Whether the send stopped for parts its upload has started.
    const fn waits(&self) -> bool {
        match self {
            Self::Header { .. } => false,
            Self::Body { stopped, .. } => matches!(stopped, Stopped::Parts),
            Self::Whole { .. } => true,
        }
    }
}

/// One staged file part-way to the replica: what the verified copy of it holds between two
/// slices. It is in memory only.
#[derive(Debug)]
pub(crate) struct Sending {
    /// The file being sent.
    file: Pending,
    phase: Phase,
    /// Fed every byte read so far, in order.
    decoder: Decoder,
    /// How many bytes were read: where the next read starts.
    offset: u64,
    /// The staged file held open since before its first read, by a store that has something to hold
    /// (a file store, which would otherwise open the file again for every chunk).
    source: Option<Box<dyn Opened>>,
    /// Second reads that gave nothing, noted by the readers the upload's parts hold.
    notes: Notes,
}

/// The upload task's file part-way sent, if any: at most one, kept between steps.
#[derive(Debug, Default)]
pub(crate) struct InFlight {
    sending: Option<Box<Sending>>,
    oldest: Option<Timestamp>,
}

/// The upload task's word that no send in flight is reading the staged files a caller is
/// about to delete. Only an [`InFlight`] gives it, and no send starts while it is held.
#[derive(Debug)]
pub(crate) struct Unsent<'a>(PhantomData<&'a mut InFlight>);

impl InFlight {
    /// How many bytes of the file in flight were read and handed to the replica.
    pub(crate) fn sent(&self) -> Option<u64> {
        self.sending.as_ref().map(|sending| sending.offset)
    }

    /// Whether the send in flight stopped for parts its upload has started: a tick has
    /// nothing to do on it until one ends (the upload wakes the task that asked).
    pub(crate) fn waits(&self) -> bool {
        self.sending
            .as_ref()
            .is_some_and(|sending| sending.phase.waits())
    }

    /// Ends the send in flight and aborts the upload it had begun, so that any staged file
    /// may be deleted.
    pub(crate) async fn stop(&mut self) -> Unsent<'_> {
        if let Some(sending) = self.sending.take() {
            sending.abort().await;
        }
        Unsent(PhantomData)
    }

    /// For a delete of staged files through `through` and no later: `None` while the file in
    /// flight is one of them.
    pub(crate) fn unsent_through(&mut self, through: Txid) -> Option<Unsent<'_>> {
        self.sending
            .as_ref()
            .is_none_or(|sending| sending.file.key.range().min() > through)
            .then_some(Unsent(PhantomData))
    }

    /// The file the send in flight is of, when that is the one under `key`.
    fn holding(&self, key: &FileKey) -> Option<Pending> {
        self.sending
            .as_ref()
            .map(|sending| sending.file)
            .filter(|file| file.key.range().min() == key.range().min())
    }

    /// The send in flight when it is of `file`; any other is ended, and a new send of `file`,
    /// when there is one, starts at its first byte, reading what is held open of it.
    async fn take_for(
        &mut self,
        file: Option<(Pending, Option<Box<dyn Opened>>)>,
    ) -> Option<Box<Sending>> {
        match (self.sending.take(), file) {
            (Some(sending), Some((file, _))) if sending.file == file => Some(sending),
            (stale, file) => {
                if let Some(stale) = stale {
                    stale.abort().await;
                }
                file.map(|(file, source)| {
                    let mut sending = Sending::start(file, Begin::Guarded);
                    sending.source = source;
                    sending
                })
            }
        }
    }

    /// When the oldest staged file the replica lacks was staged, as the last upload step saw it
    /// (the unreplicated-since gauge): `None` before a step, and once nothing is pending.
    pub(crate) const fn oldest(&self) -> Option<Timestamp> {
        self.oldest
    }

    /// Notes that nothing staged is left to send.
    pub(crate) const fn drained(&mut self) {
        self.oldest = None;
    }

    /// `sending` as the guard `guard` allows: `None` when it waits, kept in flight. A send
    /// begun create-only while `guard` now replaces is one the store said, meanwhile, it
    /// cannot make (a merge's output refused): it would refuse this one too once whole. Once
    /// its parts are answered it starts again from its first byte as a replace
    /// (`docs/decisions/D479.md`); until then it reads nothing more and waits for them (asking
    /// may start the one part already waiting, on S3). The restart costs one abort and the
    /// staged bytes read again, local reads; it saves the rest of the file, its parts, and the
    /// commit the store would refuse. A send not begun yet has no mode to turn: it begins under
    /// the guard of the step that finds its header whole.
    ///
    /// # Errors
    /// A part that failed, as the send's own poll reports it; its upload is aborted.
    async fn under<L: Role, S: Role>(
        &mut self,
        mut sending: Box<Sending>,
        guard: WriteMode,
    ) -> Result<Option<Box<Sending>>, PutError> {
        let parts = match &mut sending.phase {
            Phase::Body { open, .. } | Phase::Whole { open }
                if open.mode() == WriteMode::New && guard == WriteMode::Replace =>
            {
                open.parts().await
            }
            Phase::Header { .. } | Phase::Body { .. } | Phase::Whole { .. } => {
                return Ok(Some(sending));
            }
        };
        match parts {
            Ok(Parts::Settled) => {
                let file = sending.file;
                sending.abort().await;
                Ok(Some(Sending::start(file, Begin::Guarded)))
            }
            Ok(Parts::Busy) => {
                if let Phase::Body { stopped, .. } = &mut sending.phase {
                    *stopped = Stopped::Parts;
                }
                self.sending = Some(sending);
                Ok(None)
            }
            Err(err) => {
                let fault = sending.notes.fault::<L, S>(&err);
                sending.abort().await;
                Err(PutError::Before(fault))
            }
        }
    }
}

/// Sends `sending` until its file is whole or the budget runs out, and settles the outcome.
async fn put_step<L: Role, S: Role>(
    reach: &mut ReplicaReach,
    (staging, remote): (&L, &S),
    mut sending: Box<Sending>,
    newest_staged: Option<Txid>,
    (in_flight, budget): (&mut InFlight, &mut u64),
    guard: WriteMode,
) -> Result<Option<Uploaded>, UploadFailed> {
    let state = reach.state();
    let file = sending.file;
    let outcome = match sending.advance(staging, remote, (budget, guard)).await {
        Ok(Reached::Kept) => {
            in_flight.sending = Some(sending);
            return Ok(None);
        }
        Ok(Reached::End) => sending.commit::<L, S>(reach).await,
        Err(err) => {
            sending.abort().await;
            Err(err)
        }
    };
    match outcome {
        Err(PutError::Taken) => {
            let stores = (staging, remote);
            taken(reach, stores, (&file, newest_staged), in_flight).await
        }
        outcome => settle_put(state, file.key, outcome).map(Some),
    }
}

/// The state and step a put's outcome gives (a refusal is [`taken`]'s).
fn settle_put(
    state: UploadState,
    key: FileKey,
    outcome: Result<FileInfo, PutError>,
) -> Result<Uploaded, UploadFailed> {
    match outcome {
        Ok(info) => Ok(put_done(key, info)),
        // A rejected write deletes nothing: the refusal says nothing about what the key holds
        // (module doc), and the retry writes it again either way.
        Err(PutError::Before(fault) | PutError::Rejected(fault)) => Err(fail(state, fault)),
        Err(PutError::Commit(fault)) => Err(fail(list_first(state), fault)),
        // Only a `New` write is refused; a refused `Replace` is a store that
        // broke its contract, and a listing finds out what it holds.
        Err(PutError::Taken) => Err(fail(list_first(state), Fault::UploadAmbiguous)),
    }
}

fn put_done(key: FileKey, info: FileInfo) -> Uploaded {
    Uploaded {
        state: UploadState::At(Some(key.range().max())),
        did: Did::Put(info),
    }
}

fn list_first(state: UploadState) -> UploadState {
    UploadState::ListFirst {
        confirmed: state.confirmed(),
    }
}

/// The bucket refused the upload of `key`: an object is already there. See
/// the module docs for what each read-back finds.
async fn taken<L: Role, S: Role>(
    reach: &mut ReplicaReach,
    (staging, remote): (&L, &S),
    (file, newest_staged): (&Pending, Option<Txid>),
    in_flight: &mut InFlight,
) -> Result<Option<Uploaded>, UploadFailed> {
    let state = reach.state();
    let staged_key = file.key;
    let dest = remote_key(staged_key);
    let relist = |fault| fail(list_first(state), fault);
    let already = Uploaded {
        state: UploadState::At(Some(staged_key.range().max())),
        did: Did::AlreadyPut(dest),
    };
    // Most often this process's own put, whose answer was lost: equal ends say so without
    // reading a body that may be the whole database (D405).
    if same_ends(staging, remote, (&staged_key, &dest), file.size)
        .await
        .map_err(relist)?
    {
        return Ok(Some(already));
    }
    // The staged copy must verify on a read of its own before the replica's object is judged
    // against it.
    let Some(ours) = staged_verified(staging, &staged_key)
        .await
        .map_err(relist)?
    else {
        return Err(fail(state, Fault::StagedLost));
    };
    let Some(theirs) = verified(remote, &dest, CHUNK, S::fault)
        .await
        .map_err(relist)?
    else {
        // The staged file replaces it, sent a slice a step from its first byte as any file is.
        in_flight.sending = Some(Sending::start(*file, Begin::Replacing));
        return Ok(None);
    };
    if ours.trailer().file_checksum() == theirs.trailer().file_checksum() {
        return Ok(Some(already));
    }
    // The relist judges the refused key from a fresh listing and a byte compare, against what
    // the ledger takes as this engine's own, as the uploader's own listing is
    // (docs/decisions/D495.md).
    let bound = reach.own_through(newest_staged);
    let (listed, _, inventory) = list_step(
        list_first(state),
        staging,
        remote,
        bound,
        (reach.vouched(), own_bound(reach)),
        Uncopied::Verify,
    )
    .await?;
    reach.listed(listed.state, inventory.newest());
    // Ending below the key the bucket just refused as taken would plan the same key again, and
    // the refusal, the read-back and the relist would repeat with no wait inside one tick (issue
    // #540), so the step fails and waits. What it reports depends on why.
    if listed.state.confirmed() < Some(staged_key.range().max())
        && !matches!(listed.did, Did::Diverged { .. })
    {
        let fault = if inventory.newest() < Some(staged_key.range().max()) {
            // The listing ends below a file the replica holds: a regression's signal.
            Fault::RemoteRegressed
        } else {
            // The listing shows the key, whose object verified above and then read torn twice:
            // the reads contradict one another, and nothing went back
            // (docs/decisions/D721.md).
            Fault::StoreTransient
        };
        return Err(fail(list_first(state), fault));
    }
    Ok(Some(listed))
}

/// Why a second read of a staged file gave an upload no bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Unread {
    /// The read failed.
    Failed(StoreError),
    /// The bytes read are fewer or other than the ones first handed over.
    Changed,
}

impl Unread {
    /// The error the store that asked is answered with, and fails its upload with.
    fn error(&self) -> StoreError {
        match self {
            Self::Failed(err) => err.clone(),
            // What a store answers with when a response cannot be believed.
            Self::Changed => StoreError::Transient {
                op: StoreOp::Read,
                kind: io::ErrorKind::InvalidData,
            },
        }
    }
}

/// The most second reads that gave nothing one send remembers: a store fails its upload at
/// the first it collects, and only the parts it has in flight read at once, so more than
/// this is a store that went on asking.
const UNREAD_KEPT: usize = 64;

/// The second reads of the file being sent that gave nothing, kept for the whole send. A
/// part is read again on the thread that sends it, ticks after the slice that handed it
/// over, so when the store fails the upload with one of these errors, whichever call
/// reports it, the step says a staged file that changed, or a staging read that failed, and
/// not the replica's fault.
#[derive(Clone, Debug, Default)]
struct Notes(Arc<Mutex<Vec<Unread>>>);

impl Notes {
    /// Remembers `unread`; the error the store that asked is answered with.
    fn note(&self, unread: Unread) -> StoreError {
        let err = unread.error();
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.len() < UNREAD_KEPT {
            kept.push(unread);
        }
        err
    }

    /// The fault of a write, a part or a commit that failed with `err`: the staged file's
    /// when `err` is what a second read of it answered the store with, else the replica's.
    fn fault<L: Role, S: Role>(&self, err: &StoreError) -> Fault {
        let unread = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match unread.iter().find(|unread| unread.error() == *err) {
            Some(Unread::Changed) => Fault::StagedLost,
            Some(Unread::Failed(read)) => L::fault(read),
            None => S::fault(err),
        }
    }

    /// Whether `err` is what a second read answered the store with.
    fn gave(&self, err: &StoreError) -> bool {
        let unread = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        unread.iter().any(|unread| unread.error() == *err)
    }
}

/// The staged file being sent, for the replica's store to open readers of ([`Reread`]). It
/// is made for one step; what it opens is the staging store's own held-open file
/// ([`ObjectStore::open`]), which borrows nothing and goes with the part it is for.
struct Staged<'a, L> {
    staging: &'a L,
    key: FileKey,
    notes: &'a Notes,
}

impl<L: Role> Reread for Staged<'_, L> {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Again>, StoreError>> {
        Box::pin(async move {
            let unread = match self.staging.open(&self.key).await {
                Ok(Some(source)) => {
                    let reader: Box<dyn Again> = Box::new(Checked {
                        source,
                        notes: self.notes.clone(),
                    });
                    return Ok(reader);
                }
                // The send is written from a source only when the store held the file open
                // for its first read: a store with nothing to hold now is not that store.
                Ok(None) => Unread::Failed(StoreError::Refused {
                    op: StoreOp::Read,
                    status: 0,
                }),
                Err(err) => Unread::Failed(err),
            };
            Err(self.notes.note(unread))
        })
    }
}

/// One reader of the staged file being sent: the held-open file, answered only when the
/// bytes are the ones the send first read and verified ([`Seen`]).
struct Checked {
    source: Box<dyn Opened>,
    notes: Notes,
}

impl Again for Checked {
    fn read<'a>(
        &'a mut self,
        offset: u64,
        was: &'a Seen,
    ) -> BoxFuture<'a, Result<SeenBytes, StoreError>> {
        Box::pin(async move {
            // More than one read's bytes (or none) is not what this source can check in a
            // bounded read: the store asked for what the contract does not give.
            let unread = match u32::try_from(was.len()).ok().and_then(ReadLen::new) {
                None => Unread::Failed(StoreError::Refused {
                    op: StoreOp::Read,
                    status: 0,
                }),
                Some(len) => match self.source.read(offset, len).await {
                    Ok(bytes) => match was.verify(bytes) {
                        Some(verified) => return Ok(verified),
                        None => Unread::Changed,
                    },
                    Err(err) => Unread::Failed(err),
                },
            };
            Err(self.notes.note(unread))
        })
    }
}

/// Feeds a chunk to the decoder; `false` when it refuses the bytes.
fn feed_all(decoder: &mut Decoder, chunk: &[u8]) -> Result<bool, Fault> {
    let mut rest = chunk;
    while !rest.is_empty() {
        let Ok((used, _)) = decoder.feed(rest) else {
            return Ok(false);
        };
        crate::invariant!(used != 0, BugSite::DecoderStalled);
        rest = rest.get(used..).unwrap_or_default();
    }
    Ok(true)
}

/// Where a step on a send stopped.
enum Reached {
    /// The send goes on next step: its budget ran out, or the upload has a whole part waiting
    /// for one in flight to end, and reading on would wait with it.
    Kept,
    /// The staged file ended, verified whole, and every part of its upload was answered.
    End,
}

impl Sending {
    /// A send of `file` from its first byte.
    fn start(file: Pending, begin: Begin) -> Box<Self> {
        Box::new(Self {
            file,
            phase: Phase::Header {
                held: Vec::new(),
                begin,
            },
            decoder: Decoder::new(),
            offset: 0,
            source: None,
            notes: Notes::default(),
        })
    }

    /// Ends the send and aborts the upload it had begun. Abort only releases scratch; a
    /// failure leaves nothing visible either way.
    async fn abort(self) {
        match self.phase {
            Phase::Header { .. } => {}
            Phase::Body { open, .. } | Phase::Whole { open } => drop(open.abort().await),
        }
    }

    /// Reads the staged file on from where the last slice stopped, in chunks, decodes each
    /// and forwards it to an upload begun as soon as the header is known (under `guard`, unless
    /// the send must replace), until the file ends, `budget` bytes were read, or the upload's parts
    /// are in the way ([`Flight::Full`]: the step never waits for one). The upload counts the
    /// bytes it writes; its commit checks the store holds them ([`Writer`]).
    ///
    /// The file's end is verified here, on the read that reached it: the decoder's verdict
    /// on the whole file, which covers its trailer checksum. A file that does not verify
    /// is refused then and its upload aborted. One replaced between two slices is read by a
    /// store that reads by range as the new file, and refused if the two do not join into
    /// one that verifies; a file held open is still the file that was opened.
    async fn advance<L: Role, S: Role>(
        &mut self,
        staging: &L,
        remote: &S,
        (budget, guard): (&mut u64, WriteMode),
    ) -> Result<Reached, PutError> {
        let key = &self.file.key;
        let again = Staged {
            staging,
            key: *key,
            notes: &self.notes,
        };
        loop {
            // The file ended: tell the upload no byte follows, so it starts its last part,
            // and say whether every part it started has been answered. The commit waits for
            // that across ticks, never inside one.
            if let Phase::Whole { open } = &mut self.phase {
                let flight = open
                    .flight(Rest::None)
                    .await
                    .map_err(|err| PutError::Before(self.notes.fault::<L, S>(&err)))?;
                return Ok(if flight == Flight::Idle {
                    Reached::End
                } else {
                    Reached::Kept
                });
            }
            if *budget == 0 {
                break;
            }
            if let Phase::Body { open, stopped } = &mut self.phase {
                let flight = open
                    .flight(Rest::More)
                    .await
                    .map_err(|err| PutError::Before(self.notes.fault::<L, S>(&err)))?;
                if flight == Flight::Full {
                    *stopped = Stopped::Parts;
                    return Ok(Reached::Kept);
                }
            }
            // Never past the budget: a tick hands the replica no more than it may.
            let len = u32::try_from((*budget).min(CHUNK.get()))
                .ok()
                .and_then(ReadLen::new)
                .unwrap_or(CHUNK);
            // A send that begins again is a new send, and opens the file anew. A store with nothing
            // to hold open answers `None` each time, for nothing.
            if self.source.is_none() {
                self.source = staging
                    .open(key)
                    .await
                    .map_err(|err| PutError::Before(L::fault(&err)))?;
            }
            let read = match self.source.as_mut() {
                Some(held) => held.read(self.offset, len).await,
                None => staging.read(key, self.offset, len).await,
            };
            let chunk = read.map_err(|err| PutError::Before(L::fault(&err)))?;
            if !feed_all(&mut self.decoder, &chunk).map_err(PutError::Before)? {
                return Err(PutError::Before(Fault::StagedLost));
            }
            let read = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            self.offset = self.offset.saturating_add(read);
            *budget = budget.saturating_sub(read);
            let header = self.decoder.header().copied();
            // A store that held the file open can open it again for each part; any other
            // is handed the bytes to keep.
            let again = self.source.is_some().then_some(&again);
            let handed = match &mut self.phase {
                Phase::Header { held, begin } => {
                    held.extend_from_slice(&chunk);
                    match header {
                        None => None,
                        Some(header) => {
                            if header.txids() != key.range() {
                                return Err(PutError::Before(Fault::StagedLost));
                            }
                            let mode = match begin {
                                Begin::Guarded => guard,
                                Begin::Replacing => WriteMode::Replace,
                            };
                            let len = Some(self.file.size);
                            let dest = remote_key(*key);
                            let begun =
                                Writer::begin(remote, &dest, header.fields().timestamp, mode, len)
                                    .await
                                    .map_err(|err| PutError::Before(S::fault(&err)))?;
                            let held = std::mem::take(held);
                            // Stored before the first write so a failed write still aborts it.
                            self.phase = Phase::Body {
                                open: begun.boxed(),
                                stopped: Stopped::Budget,
                            };
                            Some(held)
                        }
                    }
                }
                Phase::Body { .. } | Phase::Whole { .. } => Some(chunk),
            };
            if let (Some(bytes), Some(open)) = (handed, self.phase.open_mut()) {
                write_chunk::<L, S>(open, &bytes, again, &self.notes).await?;
            }
            if read < len.get() {
                let decoder = std::mem::replace(&mut self.decoder, Decoder::new());
                let sound = decoder
                    .finish()
                    .is_ok_and(|verified| verified.header().txids() == key.range());
                if !sound {
                    return Err(PutError::Before(Fault::StagedLost));
                }
                self.phase = match std::mem::take(&mut self.phase) {
                    Phase::Body { open, .. } | Phase::Whole { open } => Phase::Whole { open },
                    Phase::Header { .. } => {
                        return Err(PutError::Before(BugSite::UploadNeverOpened.hit()));
                    }
                };
            }
        }
        if let Phase::Body { stopped, .. } = &mut self.phase {
            *stopped = Stopped::Budget;
        }
        Ok(Reached::Kept)
    }

    /// Commits the upload of a file that ended, verified, with every part answered, and tells
    /// `reach` of it unless the commit failed before it published anything.
    ///
    /// A second read that gave nothing fails the commit before anything is published, so
    /// the state stands and nothing is deleted, whatever the store's error would mean
    /// coming from the replica, and a drop's record must not vouch for the id. Any other
    /// answer may stand beside a published object (a rejection can come after the object went
    /// up).
    async fn commit<L: Role, S: Role>(
        self: Box<Self>,
        reach: &mut ReplicaReach,
    ) -> Result<FileInfo, PutError> {
        let Self {
            file, phase, notes, ..
        } = *self;
        let key = file.key;
        let dest = remote_key(key);
        let Phase::Whole { open } = phase else {
            return Err(PutError::Before(BugSite::UploadNeverOpened.hit()));
        };
        let answer = open.commit().await;
        if let Err(unpublished) = &answer
            && notes.gave(unpublished.error())
        {
            return Err(PutError::Before(notes.fault::<L, S>(unpublished.error())));
        }
        reach.asked(MayHaveLanded(dest));
        match answer {
            Ok(published) if published.key() == dest => Ok(published.info()),
            Ok(_) => Err(PutError::Commit(Fault::UploadAmbiguous)),
            Err(Unpublished::Taken(_)) => Err(PutError::Taken),
            Err(Unpublished::Rejected(err)) => Err(PutError::Rejected(S::fault(&err))),
            Err(Unpublished::Failed(err)) => Err(PutError::Commit(S::fault(&err))),
        }
    }
}

/// A key this engine asked the store to commit, whatever the answer: the replica may now hold
/// it. Only a commit the store answered with something other than a second read that gave
/// nothing makes one, so a refusal before anything was published never reaches the ledger
/// ([`ReplicaReach::asked`]). It is neither `Clone` nor `Copy`: the commit makes one and
/// `asked` consumes it, so a commit is told to the ledger once.
#[derive(Debug)]
pub(crate) struct MayHaveLanded(FileKey);

impl MayHaveLanded {
    /// A commit's key as a model of the ledger has it, with no store to ask.
    #[cfg(test)]
    pub(crate) const fn of(key: FileKey) -> Self {
        Self(key)
    }

    /// The key.
    pub(crate) const fn key(&self) -> FileKey {
        self.0
    }
}

/// Hands the upload a chunk: one it may let go of and read back from the staged file when
/// `again` is given, else one it keeps.
async fn write_chunk<L: Role, S: Role>(
    upload: &mut Open,
    chunk: &[u8],
    again: Option<&Staged<'_, L>>,
    notes: &Notes,
) -> Result<(), PutError> {
    let wrote = match again {
        Some(again) => upload.write_from(chunk, again).await,
        None => upload.write(chunk).await,
    };
    wrote.map_err(|err| PutError::Before(notes.fault::<L, S>(&err)))
}

#[cfg(test)]
mod tests;
