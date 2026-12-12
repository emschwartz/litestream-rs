//! The one place the engine writes to and deletes from a store.
//!
//! **Writes.** A store's commit answers with the [`FileInfo`] it says it now
//! holds. A store that took a short write as whole answers with fewer bytes
//! than were sent, and the object under the key does not decode. [`Writer`]
//! counts what was written and compares the answer with it, and never takes a
//! short object as published: it reports [`CorruptCause::CommitSizeMismatch`].
//! It deletes nothing, in either mode (`removed: false`). A delete whose answer is lost may
//! land after the caller wrote the key again, and take the good object with no error. The
//! short object makes a restore that needs it stop with a typed error until the caller writes
//! it again, having read it twice, or removes it under a [`Removal`] reason. `removed: false`
//! tells the caller not to trust a listing of that key. A commit that holds is a [`Published`], which says whether
//! the write created the object or replaced one; [`ours`] makes the third kind, a key a read
//! showed already holds our bytes.
//!
//! **No delete after a rejected write.** A store that says the bytes are not the bytes sent
//! ([`CorruptCause::ChecksumMismatch`]) is never answered with a delete of the key, in either
//! mode, as Go deletes nothing after a failed write. S3 refuses a body against its signed hash
//! before it looks at a create-only condition, so the refusal says nothing about the key: it may
//! hold an earlier attempt's object that an ambiguous commit published, and a delete would take
//! that transaction off the replica. The caller writes the key again; a create-only retry that
//! finds it taken reads it back (`docs/decisions/D280.md`).
//!
//! **Every other delete** names its reason ([`Removal`]): retention, a rotten
//! object a later file covers, a rejected snapshot or compaction output.
//! Staged files go through [`remove_staged`].
//!
//! No other module of the engine calls a store's `begin_upload`, `commit` or
//! `delete` (`publish::guard`, run by `just check`, counts them); store
//! implementations and the wrappers that pass calls through are the
//! exceptions it lists. [`crate::Retrying`] settles its own commits with the
//! same [`settle`].

use std::marker::PhantomData;
use std::num::NonZeroU64;

use lsr_ltx::{FileChecksum, Timestamp};

use crate::fault::BugSite;
use crate::fault::role::Role;
use crate::layout::{FileInfo, FileKey};
use crate::store::{
    CorruptCause, DynUpload, Flight, ObjectStore, Reread, Rest, StoreError, Upload, WriteMode,
};
use crate::upload::Unsent;
use crate::witness_record::Version;
use crate::witness_record::log::{Unwritten, Witness};

/// Where an upload publishes, which fixes how it may be committed: an upload to the replica
/// only through [`Writer::publish`], with a durable witness of exactly what it wrote.
pub(crate) trait Target {}

/// The staging directory, or a store a tool writes outside any engine: [`Writer::commit`].
#[derive(Debug)]
pub(crate) struct ToLocal;

/// The replica: [`Writer::publish`].
#[derive(Debug)]
pub(crate) struct ToReplica;

impl Target for ToLocal {}
impl Target for ToReplica {}

/// An upload whose commit is checked against the bytes written. It borrows no store, so one
/// can be kept between ticks.
pub(crate) struct Writer<U, T> {
    key: FileKey,
    upload: U,
    written: u64,
    /// The last eight bytes written: an LTX file's own checksum once the file is whole.
    tail: [u8; 8],
    mode: WriteMode,
    target: PhantomData<fn() -> T>,
}

/// An upload begun and not committed, of any store: what the engine keeps of a file part-way
/// sent. Dropping one does no I/O and leaves scratch the store's `remove_scratch` clears at
/// the next boot, as a crash does.
pub(crate) type Open<T> = Writer<Box<dyn DynUpload>, T>;

/// Where an upload's parts stand ([`Writer::parts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Parts {
    /// None is in flight and none failed: aborting the upload loses no answer.
    Settled,
    /// A part is in flight: the task is woken when it ends.
    Busy,
}

/// The send half of a sliced upload, shared by the snapshot's and the compaction's slice
/// loops: what was handed over, and whether the last slice stopped for the upload's parts
/// (`docs/decisions/D233.md`).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Handoff {
    /// How many bytes were handed to the replica.
    pub(crate) sent: u64,
    /// The last slice stopped for the upload's parts.
    pub(crate) waits: bool,
    /// The last slice asked the store for more than where its upload's parts stand: it read
    /// inputs, began or began again an upload, or handed bytes over. Only a slice that did none
    /// of this is idle ([`Self::idle`]), so a step that asks the store sets it before it asks.
    /// A question about the parts does not count, though the last one may start a part: the
    /// part is owed, no other request is made for it, and the tick goes on to the engine's other
    /// work (`docs/decisions/D457.md` has the refusals it meets there).
    worked: bool,
}

impl Handoff {
    /// A slice begins: it has stopped for nothing and asked for nothing yet.
    pub(crate) const fn begin_slice(&mut self) {
        self.waits = false;
        self.worked = false;
    }

    /// The slice is about to ask the store for something other than where the parts stand.
    pub(crate) const fn work(&mut self) {
        self.worked = true;
    }

    /// Whether the last slice only found the parts in the way: its tick asked the store
    /// nothing and is no unit of work, whatever the count of bytes handed over says.
    pub(crate) const fn idle(&self) -> bool {
        self.waits && !self.worked
    }

    /// Whether a slice may go on handing over bytes (`rest`: [`Upload::flight`]). `patient`
    /// waits for the parts inside the write instead, so it never asks. When the parts are in
    /// the way, `waits` says the slice stopped for them.
    ///
    /// # Errors
    /// What the store's answer was.
    pub(crate) async fn clear(
        &mut self,
        open: &mut Open<impl Sized>,
        rest: Rest,
        patient: bool,
    ) -> Result<bool, StoreError> {
        if patient {
            return Ok(true);
        }
        let flight = open.flight(rest).await?;
        let clear = match rest {
            Rest::More => flight != Flight::Full,
            Rest::None => flight == Flight::Idle,
        };
        self.waits = !clear;
        Ok(clear)
    }

    /// Hands over the first `room` bytes of `out` at most, and drains what went. The room
    /// left, or `None` once it is spent.
    ///
    /// # Errors
    /// What the store's write returned.
    pub(crate) async fn send(
        &mut self,
        open: &mut Open<impl Sized>,
        out: &mut Vec<u8>,
        room: NonZeroU64,
    ) -> Result<Option<NonZeroU64>, StoreError> {
        self.worked = true;
        let n = out
            .len()
            .min(usize::try_from(room.get()).unwrap_or(usize::MAX));
        open.write(out.get(..n).unwrap_or_default()).await?;
        out.drain(..n);
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        self.sent = self.sent.saturating_add(n);
        Ok(NonZeroU64::new(room.get().saturating_sub(n)))
    }
}

impl<U, T> Writer<U, T> {
    /// The mode the store fixed when the upload began.
    pub(crate) const fn mode(&self) -> WriteMode {
        self.mode
    }
}

impl<U, T> std::fmt::Debug for Writer<U, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writer")
            .field("key", &self.key)
            .field("written", &self.written)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

/// How a key came to hold the engine's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HowPublished {
    /// A create-only write the store accepted: the key was free.
    Created,
    /// A write that may have replaced an object under the key.
    Replaced,
}

/// A key that holds the engine's bytes, as a commit checked against the bytes
/// written showed. Only this module makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Published {
    info: FileInfo,
    how: HowPublished,
}

impl Published {
    /// What the store says it holds.
    pub(crate) const fn info(&self) -> FileInfo {
        self.info
    }

    /// The key.
    pub(crate) const fn key(&self) -> FileKey {
        self.info.key
    }
}

/// Why a commit did not publish.
#[derive(Debug)]
pub(crate) enum Unpublished {
    /// A create-only write found the key taken; nothing was written.
    Taken(StoreError),
    /// The store says the bytes are not the bytes sent. It may have published nothing (S3
    /// refuses the body), so the key holds whatever it held before, and nothing is deleted.
    Rejected(StoreError),
    /// Any other failure. The object may be under the key, whole, short or joined from another
    /// number of parts; nothing was deleted.
    Failed(StoreError),
}

impl Unpublished {
    /// The store's error.
    pub(crate) const fn error(&self) -> &StoreError {
        match self {
            Self::Taken(err) | Self::Rejected(err) | Self::Failed(err) => err,
        }
    }

    /// The store's error, by value.
    pub(crate) fn into_error(self) -> StoreError {
        match self {
            Self::Taken(err) | Self::Rejected(err) | Self::Failed(err) => err,
        }
    }
}

impl<U: Upload, T> Writer<U, T> {
    /// Opens an upload of `key` in `store`, which `mode` says may or may not
    /// replace an object already under the key. The store's role fixes how it may be committed.
    ///
    /// # Errors
    /// What the store's `begin_upload` returned.
    pub(crate) async fn begin<S: Role<Upload = U, Target = T>>(
        store: &S,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self, StoreError> {
        let upload = store.begin_sized_upload(key, created_at, mode, len).await?;
        Ok(Self {
            key: *key,
            upload,
            written: 0,
            tail: [0; 8],
            mode,
            target: PhantomData,
        })
    }

    /// The same upload with its store's type erased.
    pub(crate) fn boxed(self) -> Open<T>
    where
        U: 'static,
    {
        let upload: Box<dyn DynUpload> = Box::new(self.upload);
        Writer {
            key: self.key,
            upload,
            written: self.written,
            tail: self.tail,
            mode: self.mode,
            target: PhantomData,
        }
    }

    /// Appends a chunk.
    ///
    /// # Errors
    /// What the store's write returned.
    pub(crate) async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.upload.write(chunk).await?;
        self.wrote(chunk);
        Ok(())
    }

    /// Appends a chunk the store may let go of and read back through `again`
    /// ([`Upload::write_from`]).
    ///
    /// # Errors
    /// What the store's write returned.
    pub(crate) async fn write_from(
        &mut self,
        chunk: &[u8],
        again: &dyn Reread,
    ) -> Result<(), StoreError> {
        self.upload.write_from(chunk, again).await?;
        self.wrote(chunk);
        Ok(())
    }

    /// Where the upload's parts are ([`Upload::flight`]).
    ///
    /// # Errors
    /// What the store's answer was.
    pub(crate) async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        self.upload.flight(rest).await
    }

    fn wrote(&mut self, chunk: &[u8]) {
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        self.written = self.written.saturating_add(len);
        // At most the last eight bytes move, whatever the chunk's size.
        for byte in chunk.iter().rev().take(8).rev() {
            self.tail.rotate_left(1);
            if let Some(end) = self.tail.last_mut() {
                *end = *byte;
            }
        }
    }

    /// The version this upload holds once whole: its key, the bytes written and the LTX file
    /// checksum they end with. `None` when they end with no flagged checksum.
    fn version(&self) -> Option<Version> {
        let checksum = FileChecksum::from_raw(u64::from_be_bytes(self.tail))?;
        Some(Version::new(self.key, self.written, checksum))
    }

    /// Whether the upload's parts are all answered, without starting its last part.
    ///
    /// # Errors
    /// The failure of a part that ended ([`Upload::flight`]): the caller reports it as the
    /// upload's own.
    pub(crate) async fn parts(&mut self) -> Result<Parts, StoreError> {
        Ok(match self.upload.flight(Rest::More).await? {
            Flight::Idle => Parts::Settled,
            Flight::Room | Flight::Full => Parts::Busy,
        })
    }

    /// Discards the written bytes.
    ///
    /// # Errors
    /// What the store's abort returned.
    pub(crate) async fn abort(self) -> Result<(), StoreError> {
        self.upload.abort().await
    }

    async fn commit_unchecked(self) -> Result<Published, Unpublished> {
        let Self {
            key,
            upload,
            written,
            mode,
            ..
        } = self;
        let info = match upload.commit().await {
            Ok(info) => info,
            Err(err) => return Err(unpublished(err, key, mode)),
        };
        let info = settle(info, key, written).map_err(Unpublished::Failed)?;
        let how = match mode {
            WriteMode::New => HowPublished::Created,
            WriteMode::Replace => HowPublished::Replaced,
        };
        Ok(Published { info, how })
    }
}

impl<U: Upload> Writer<U, ToLocal> {
    /// Publishes the object into the staging directory, or a tool's store, checked against the
    /// bytes written.
    ///
    /// # Errors
    /// [`Unpublished`], saying what the store left under the key.
    pub(crate) async fn commit(self) -> Result<Published, Unpublished> {
        self.commit_unchecked().await
    }
}

/// Why a publish to the replica did not publish.
#[derive(Debug)]
pub(crate) enum NotPublished {
    /// No witness of the version could be made durable: nothing was sent.
    Unwritten(Unwritten),
    /// The commit failed.
    Store(Unpublished),
}

impl<U: Upload> Writer<U, ToReplica> {
    /// Publishes the object into the replica: a witness of exactly the bytes written (key,
    /// length, LTX file checksum) is made durable first, the commit is sent only then, and the
    /// store's answer proves the version this engine's own. The one way to commit an upload to
    /// the replica.
    ///
    /// # Errors
    /// [`NotPublished::Unwritten`] before anything is sent; [`NotPublished::Store`] as
    /// [`Writer::commit`] says.
    pub(crate) async fn publish(
        self,
        witness: &mut Witness<'_>,
    ) -> Result<Published, NotPublished> {
        let version = self.version().ok_or_else(|| {
            NotPublished::Unwritten(Unwritten::Fault(BugSite::PublishedNoChecksum.hit()))
        })?;
        let durable = witness.durable(version).map_err(NotPublished::Unwritten)?;
        match self.commit_unchecked().await {
            Ok(published) => {
                // A failed write of the answered output leaves the proof in memory for the next
                // write; a crash before it leaves the put unsettled, for a listing to prove.
                let _unwritten = witness.acknowledged(durable);
                Ok(published)
            }
            Err(unpublished @ (Unpublished::Taken(_) | Unpublished::Rejected(_))) => {
                // The store's answer says this attempt left nothing of its own under the key.
                witness
                    .not_landed(durable)
                    .map_err(|fault| NotPublished::Unwritten(Unwritten::Fault(fault)))?;
                Err(NotPublished::Store(unpublished))
            }
            Err(unpublished) => {
                // No answer that settles it: the put may still land.
                witness.unanswered(durable);
                Err(NotPublished::Store(unpublished))
            }
        }
    }
}

/// What a failed commit of `key`, written under `mode`, left.
fn unpublished(err: StoreError, key: FileKey, mode: WriteMode) -> Unpublished {
    let rejected = matches!(
        err,
        StoreError::Corrupt {
            cause: CorruptCause::ChecksumMismatch { .. },
            ..
        }
    );
    match (&err, mode) {
        (StoreError::AlreadyExists { key: taken }, WriteMode::New) if *taken == key => {
            Unpublished::Taken(err)
        }
        _ if rejected => Unpublished::Rejected(err),
        _ => Unpublished::Failed(err),
    }
}

/// Why replica objects are deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Why {
    /// Retention: later files cover them and their window has passed.
    Retention,
    /// A read-back found the object rotten, twice, and a later file covers it.
    RottenCovered,
    /// A snapshot the store took at a size, or with a number of parts, other than the one sent.
    RejectedSnapshot,
    /// A compaction output the store took at a size, or with a number of parts, other than the
    /// one sent.
    RejectedOutput,
}

/// Replica objects to delete, with the reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Removal<'k> {
    keys: &'k [FileKey],
    why: Why,
}

impl<'k> Removal<'k> {
    /// `keys` deleted for `why`.
    pub(crate) const fn new(keys: &'k [FileKey], why: Why) -> Self {
        Self { keys, why }
    }
}

/// Deletes the replica objects `removal` names.
///
/// # Errors
/// What the store's delete returned.
pub(crate) async fn remove<S: ObjectStore>(
    store: &S,
    removal: &Removal<'_>,
) -> Result<(), StoreError> {
    store.delete(removal.keys).await
}

/// Deletes the one replica object `key`, for `why`.
///
/// # Errors
/// What the store's delete returned.
pub(crate) async fn remove_one<S: ObjectStore>(
    store: &S,
    key: FileKey,
    why: Why,
) -> Result<(), StoreError> {
    remove(store, &Removal::new(&[key], why)).await
}

/// Deletes staged files: the staging directory's own, which nothing else
/// writes. `_unsent` is the upload task's word that it is not part-way through sending one
/// of them ([`Unsent`]).
///
/// # Errors
/// What the store's delete returned.
pub(crate) async fn remove_staged<L: ObjectStore>(
    staging: &L,
    keys: &[FileKey],
    _unsent: &Unsent<'_>,
) -> Result<(), StoreError> {
    staging.delete(keys).await
}

/// `info` when the store holds the `written` bytes it was sent under `key`;
/// otherwise the mismatch is reported and the object is left (see the module doc).
///
/// # Errors
/// [`StoreError::Corrupt`] with [`CorruptCause::CommitSizeMismatch`].
pub(crate) const fn settle(
    info: FileInfo,
    key: FileKey,
    written: u64,
) -> Result<FileInfo, StoreError> {
    if info.size == written {
        return Ok(info);
    }
    Err(StoreError::Corrupt {
        key: Some(key),
        cause: CorruptCause::CommitSizeMismatch {
            wrote: written,
            stored: info.size,
            removed: false,
        },
    })
}

#[cfg(test)]
mod guard;
#[cfg(test)]
mod tests;
