//! `S3Upload`: one object being written, as a single PUT or a multipart upload.
//!
//! Writes fill one part at a time. An object that ends below the part size is sent as one
//! PUT, as Go does (rc.go:814). The write that fills the first part starts a multipart upload
//! (the created-at time rides on CreateMultipartUpload).
//!
//! **Parts in flight.** A part is sent the moment it is whole: the upload hands it to its
//! transport as a task of its own ([`Transport::spawn`](crate::Transport::spawn)) and goes on
//! filling the next one, as Go's uploader feeds its workers. The upload and the parts it
//! started share one small state under one lock: each part started leaves exactly one answer
//! there, whether its request was answered, failed, was never sent or its task was dropped, and
//! a part that ends wakes the task whose waker [`Upload::flight`] or a wait for a part left.
//! Answers are judged by the upload itself when it collects them, and each ETag is put by its
//! part number, so the order parts end in is no part of the result.
//!
//! Two bounds hold, whatever the transport does with the tasks:
//! - **Count.** At most `concurrency` parts of one upload are started and not yet collected.
//! - **One part waits.** A whole part that finds every lane taken waits in the upload, one at
//!   most. A write that would make a second waits for a part to end, running one itself when
//!   the transport leaves its tasks to be run ([`Transport::help`](crate::Transport::help)). A
//!   buffered write that fills a part with every lane taken waits too, since the rest of it would go into a new buffer, so
//!   [`Upload::flight`] answers [`Flight::Full`] once the part being filled has less room
//!   than a write of [`ReadLen::CHUNK`]: a caller that asks first never waits.
//!
//! **Parts that hold their bytes.** A part written with [`Upload::write`] is a buffer, so
//! the upload holds `concurrency` parts in flight and one more, filling or waiting: no byte goes
//! into a new buffer while a whole part still waits, so `part size x (concurrency + 1)` is the
//! most it holds, as in Go (`docs/decisions/D309.md`).
//!
//! **Parts written from a source.** An upload whose first write is [`Upload::write_from`]
//! keeps no part buffer: of each part it keeps what was seen of every 256 KiB and a reader of
//! the caller's source (`again.rs`), and the SHA-256 of what it was handed. The task that sends
//! the part reads it again as the body, using a cell's bytes only when they are what was first
//! seen; a part of one cell or less keeps its bytes and reads nothing again
//! (`docs/decisions/D270.md`). So a part in flight holds one read of 256 KiB, the HTTP client's buffers (768 KiB a
//! request by the gate in `tests/store-s3/memory.rs`) and one open file, whatever the part
//! size. The engine's staged send asks [`Upload::flight`] before each read and stops when the
//! answer is [`Flight::Full`], so its tick never waits for a part
//! (`docs/decisions/D233.md`). Such an upload is written through the source only: a plain
//! `write` of it is refused, since the store no longer holds what it would send.
//!
//! **Failure.** A part whose request fails in a way worth repeating (a 5xx, a throttle, a dropped
//! connection) is sent again by the task that sent it, from the same verified bytes (the
//! buffer it still holds, or its source's cells), a bounded number of times and with a capped
//! wait between tries, as
//! Go's uploader retries a part (`multipart.rs`, `docs/decisions/D313.md`); the parts already
//! uploaded stay. A source that gave nothing is never retried here. The first part that fails
//! for good is the upload's failure, returned by the call that collects it. Parts not yet on
//! the wire are then not sent, and the caller restarts the upload. A failed upload sends no AbortMultipartUpload itself: its id
//! goes on the orphan list (`orphans.rs`).
//!
//! **Leaving.** `commit` and `abort` return only when every part started has ended, so
//! neither CompleteMultipartUpload nor AbortMultipartUpload is ever sent beside a part of the
//! same upload. Dropping an upload does no I/O and waits for nothing: parts not yet on the
//! wire are not sent, and the id goes on the orphan list when the last part started lets go
//! of the shared state, so an id is never aborted from that list with a part of it still on
//! the wire. The boot sweep waits for the same thing store-wide (`orphans.rs`).
//!
//! A single PUT is judged by its status. Its body's SHA-256 is signed, so the store refuses a
//! body that differs from it and publishes nothing; what the `ETag` says is not compared, as
//! in Go. A completed multipart object whose ETag names another part count is visible and
//! wrong, so it is deleted (best effort) before the error returns, as the file store does for
//! a size mismatch; the uploader writes the same key again without listing.
//!
//! A create-only upload ([`WriteMode::New`]) sends `If-None-Match: *` on its
//! PUT, or on its complete (`multipart.rs`). A 412 is
//! [`StoreError::AlreadyExists`]. A provider that answers the condition with
//! `NotImplemented` has no conditional writes: the write fails with
//! [`StoreError::CreateOnlyUnsupported`] and publishes nothing, and the caller
//! decides whether to write the key as a replace. The store never drops the
//! condition itself (`docs/decisions/D079.md`). A provider that ignores the
//! header silently cannot be told apart here.

use futures_util::FutureExt as _;
use std::future::poll_fn;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

use lsr_core::{
    CorruptCause, CreatedAt, FileInfo, FileKey, Flight, Level, ListedTime, PartNumber, ReadLen,
    Reread, Rest, StoreError, StoreOp, Upload, WriteMode,
};
use lsr_ltx::Timestamp;

use crate::again::{Run, Sealed};
use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_types::body::SdkBody;

use crate::classify::{invalid_data, transient_other};
use crate::multipart::{PAYLOAD_TOO_LARGE, Sent, completed_etag_fits, judge_part, part_retry_wait};
use crate::part_plan::{MAX_OBJECT, plan_part_size};
use crate::payload::PayloadHash;
use crate::request::{CREATED_AT_KEY, Precondition, UploadId};
use crate::sdk::{Failure, Signed, failure, judge};
use crate::store::Inner;
use crate::transport::{Chunks, Transport, TransportError};

/// Why a send gave no answer: the request failed, or the source gave nothing to send. Only
/// the first is a failure of the wire, so only it is tried again (`Report::run`).
pub(crate) enum Unsent {
    Request(StoreError),
    Source(StoreError),
}

impl From<StoreError> for Unsent {
    fn from(err: StoreError) -> Self {
        Self::Request(err)
    }
}

impl From<Unsent> for StoreError {
    fn from(unsent: Unsent) -> Self {
        match unsent {
            Unsent::Request(err) | Unsent::Source(err) => err,
        }
    }
}

/// A part's bytes: a buffer, or what is needed to read them again.
pub(crate) enum Bytes {
    Held(Vec<u8>),
    Again(Box<Sealed>),
}

impl Bytes {
    /// The memory the part holds while it waits or is sent.
    fn held(&self) -> usize {
        match self {
            Self::Held(buf) => buf.capacity(),
            Self::Again(part) => part.held(),
        }
    }

    /// Sends these bytes as the body of `target` and returns the answer (the ETag the store
    /// named, or why there is none) and the length the request declared. Each request signs
    /// the SHA-256 the upload already holds: taken over a buffer as the request is built, after
    /// the clock and the credentials are read, or for a part written from a source over what
    /// it was first handed. A buffer is lent to its request, never copied, and given back, so a
    /// part that fails is still held for its next try. A part written from a source streams its
    /// body from the bytes it kept or from a second read (`again.rs`); a read that gave nothing
    /// is the result, whatever the request came to. Nothing is sent once `stop` is set.
    async fn send_with<T: Transport>(
        &mut self,
        inner: &Inner<T>,
        stop: &AtomicBool,
        target: Target<'_>,
    ) -> Result<(Result<Option<String>, Failure>, u64), Unsent> {
        let op = StoreOp::Upload;
        if stop.load(Ordering::Relaxed) {
            return Err(Unsent::Request(StoreError::Transient {
                op,
                kind: io::ErrorKind::Interrupted,
            }));
        }
        inner.ready(op).await?;
        match self {
            Self::Held(buf) => {
                let body = bytes::Bytes::from(std::mem::take(buf));
                let len = u64::try_from(body.len()).unwrap_or(u64::MAX);
                let hash = PayloadHash::of(&body);
                let sent = target
                    .send(inner, ByteStream::from(body.clone()), (len, hash))
                    .await;
                // The request has let go of its body by now; a copy only if one lingers.
                *buf = body
                    .try_into_mut()
                    .map_or_else(|shared| shared.to_vec(), Vec::from);
                Ok((sent, len))
            }
            Self::Again(part) => {
                let sized = (part.len(), part.sha256());
                let mut body = part.body(stop);
                let (pieces, fed) = tokio::sync::mpsc::channel(1);
                let stream = ByteStream::new(SdkBody::from_body_1_x(Fed::new(fed, sized.0)));
                let (sent, ()) = futures_util::future::join(
                    target.send(inner, stream, sized),
                    feed(&mut body, pieces),
                )
                .await;
                if let Some(unread) = body.failed() {
                    return Err(Unsent::Source(unread));
                }
                Ok((sent, sized.0))
            }
        }
    }
}

/// Where a body goes: a single PUT, or one part of a multipart upload.
pub(crate) enum Target<'a> {
    Put {
        key: &'a FileKey,
        created_at: Timestamp,
        precondition: Precondition,
    },
    Part {
        key: &'a FileKey,
        id: &'a UploadId,
        number: PartNumber,
    },
}

impl Target<'_> {
    /// One request with `body`, `len` bytes whose SHA-256 is `hash` (signed, never
    /// recomputed: `sdk::Signed`), and the ETag the store answered with.
    async fn send<T: Transport>(
        &self,
        inner: &Inner<T>,
        body: ByteStream,
        (len, hash): (u64, PayloadHash),
    ) -> Result<Option<String>, Failure> {
        let op = StoreOp::Upload;
        let declared = i64::try_from(len).map_err(|_wide| Failure::Store(invalid_data(op)))?;
        match *self {
            Self::Put {
                key,
                created_at,
                precondition,
            } => inner
                .s3()
                .put_object()
                .bucket(inner.bucket())
                .key(inner.object(key))
                .content_length(declared)
                .metadata(CREATED_AT_KEY, created_at.to_string())
                .set_if_none_match(precondition.if_none_match().map(str::to_owned))
                .body(body)
                .customize()
                .interceptor(Signed(hash))
                .send()
                .boxed()
                .await
                .map(|out| out.e_tag().map(str::to_owned))
                .map_err(|err| failure(op, err)),
            Self::Part { key, id, number } => inner
                .s3()
                .upload_part()
                .bucket(inner.bucket())
                .key(inner.object(key))
                .upload_id(id.as_str())
                .part_number(i32::from(number.get()))
                .content_length(declared)
                .body(body)
                .customize()
                .interceptor(Signed(hash))
                .send()
                .boxed()
                .await
                .map(|out| out.e_tag().map(str::to_owned))
                .map_err(|err| failure(op, err)),
        }
    }
}

/// Hands a part's body to its request a piece at a time, one piece ahead at most, until the
/// body ends or the request lets go of it. A piece is read only once the request has room
/// for it, so no piece waits in hand beside the one queued.
async fn feed(
    body: &mut dyn Chunks,
    pieces: tokio::sync::mpsc::Sender<Result<Vec<u8>, TransportError>>,
) {
    loop {
        let Ok(room) = pieces.reserve().await else {
            return;
        };
        let piece = match body.next().await {
            Ok(Some(piece)) => Ok(piece),
            Ok(None) => return,
            Err(err) => Err(err),
        };
        let last = piece.is_err();
        room.send(piece);
        if last {
            return;
        }
    }
}

/// A streamed body as the SDK reads it: the pieces [`feed`] hands over.
struct Fed {
    pieces: tokio::sync::mpsc::Receiver<Result<Vec<u8>, TransportError>>,
    len: u64,
}

impl Fed {
    const fn new(
        pieces: tokio::sync::mpsc::Receiver<Result<Vec<u8>, TransportError>>,
        len: u64,
    ) -> Self {
        Self { pieces, len }
    }
}

impl http_body::Body for Fed {
    type Data = bytes::Bytes;
    type Error = TransportError;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<bytes::Bytes>, TransportError>>> {
        self.pieces
            .poll_recv(cx)
            .map(|piece| piece.map(|piece| piece.map(|bytes| http_body::Frame::data(bytes.into()))))
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.len)
    }
}

/// The part being filled.
#[expect(
    clippy::large_enum_variant,
    reason = "one per upload, moved only when a part is sealed; the size is the checksum state \
              of the cell being filled"
)]
enum Filling {
    Held(Vec<u8>),
    /// `None` until the part's first byte arrives: its reader is asked for then.
    Again(Option<Run>),
}

impl Filling {
    fn len(&self) -> u64 {
        match self {
            Self::Held(buf) => u64::try_from(buf.len()).unwrap_or(u64::MAX),
            Self::Again(run) => run.as_ref().map_or(0, Run::len),
        }
    }

    const fn sourced(&self) -> bool {
        matches!(self, Self::Again(_))
    }

    /// The part as it stands, taken out: the filling is left empty and of the same kind, so an
    /// upload written from a source stays one. `None` for a source not yet read from.
    fn seal(&mut self) -> Option<Bytes> {
        match self {
            Self::Held(buf) => Some(Bytes::Held(std::mem::take(buf))),
            Self::Again(run) => run.take().map(|run| Bytes::Again(Box::new(run.seal()))),
        }
    }

    #[cfg(feature = "testing")]
    fn held(&self) -> usize {
        match self {
            Self::Held(buf) => buf.capacity(),
            Self::Again(run) => run.as_ref().map_or(0, Run::held),
        }
    }
}

/// How one part started ended: its answer, or why there is none.
pub(crate) struct Done {
    number: PartNumber,
    /// The memory the part held, let go of before this was left.
    held: usize,
    /// The part's ETag, judged (`multipart::judge_part`), or why there is none.
    sent: Result<String, StoreError>,
}

/// The answers not yet collected, and whom a part that ends wakes.
#[derive(Default)]
struct Ends {
    done: Vec<Done>,
    wake: Option<Waker>,
}

/// What a multipart upload and the parts it started share.
pub(crate) struct Shared<T> {
    pub(crate) inner: Arc<Inner<T>>,
    pub(crate) key: FileKey,
    pub(crate) id: UploadId,
    ends: Mutex<Ends>,
    /// The upload failed, was aborted or was dropped: a part not yet on the wire is not sent.
    pub(crate) stop: AtomicBool,
    /// CompleteMultipartUpload or AbortMultipartUpload succeeded: the id is spent.
    spent: AtomicBool,
}

impl<T> Shared<T> {
    fn ends(&self) -> MutexGuard<'_, Ends> {
        self.ends.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The last holder lets go, the upload or the last part it started: an id neither completed
/// nor aborted goes on the orphan list now, when no part of it can still be on the wire.
impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        if !*self.spent.get_mut() {
            self.inner.orphans.push(self.key, self.id.clone());
        }
    }
}

/// One part started: leaves exactly one [`Done`] when it is dropped, however that comes
/// about (the part was sent, was not, its task panicked, or it was never run).
struct Report<T> {
    shared: Arc<Shared<T>>,
    number: PartNumber,
    held: usize,
    bytes: Option<Bytes>,
    sent: Option<Result<String, StoreError>>,
    /// Declared after `shared`, and fields drop in order: when this part holds the upload's
    /// last reference, its id is on the orphan list before the store hears the part ended,
    /// so what waits for the parts to end (the boot sweep, `orphans.rs`) finds it there.
    _started: Started<T>,
}

/// One part counted started on its store, until this is dropped.
struct Started<T>(Arc<Inner<T>>);

impl<T> Started<T> {
    fn new(inner: Arc<Inner<T>>) -> Self {
        inner.part_started();
        Self(inner)
    }
}

impl<T> Drop for Started<T> {
    fn drop(&mut self) {
        self.0.part_ended();
    }
}

impl<T> Drop for Report<T> {
    fn drop(&mut self) {
        // The part's buffer, or its open file, goes before anyone hears the part ended.
        drop(self.bytes.take());
        let sent = self
            .sent
            .take()
            .unwrap_or(Err(transient_other(StoreOp::Upload)));
        let wake = {
            let mut ends = self.shared.ends();
            ends.done.push(Done {
                number: self.number,
                held: self.held,
                sent,
            });
            ends.wake.clone()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

impl<T: Transport> Report<T> {
    /// The part's work; what it came to is left when this is dropped.
    async fn run(mut self) {
        if let Some(mut bytes) = self.bytes.take() {
            let (key, id) = (&self.shared.key, &self.shared.id);
            let number = self.number;
            let (inner, stop) = (&self.shared.inner, &self.shared.stop);
            let mut failures = 0_u32;
            self.sent = Some(loop {
                let target = Target::Part { key, id, number };
                let sent = bytes.send_with(inner, stop, target).await;
                failures = failures.saturating_add(1);
                let answer = match sent {
                    Ok((sent, _)) => judge_part(key, number, sent),
                    // A source that gave nothing is the source's failure, not the wire's.
                    Err(Unsent::Source(err)) => break Err(err),
                    Err(Unsent::Request(err)) => Err(err),
                };
                let failed = answer.as_ref().err();
                let wait = failed
                    .as_ref()
                    .filter(|_| !stop.load(Ordering::Relaxed))
                    .and_then(|err| part_retry_wait(failures, err));
                let Some(wait) = wait else {
                    break answer;
                };
                inner.pause(wait).await;
            });
        }
    }
}

/// A multipart upload under way.
struct Multi<T> {
    shared: Arc<Shared<T>>,
    /// The ETag of part n is the (n - 1)th entry, once its answer was collected.
    etags: Vec<Option<String>>,
    /// A whole part waiting for a lane.
    ready: Option<Bytes>,
    /// Parts started whose answers are not collected, and the memory they hold.
    flying: usize,
    flying_held: usize,
    /// The object's last part was sealed: nothing more may be written.
    tail: bool,
}

/// One object being written. Dropping it does no I/O.
pub struct S3Upload<T> {
    inner: Arc<Inner<T>>,
    key: FileKey,
    created_at: Timestamp,
    mode: WriteMode,
    /// The part size this upload cuts its object into, planned from the object's
    /// length when it was known at the start ([`plan_part_size`]).
    part: usize,
    written: u64,
    /// Where the part being filled starts in the object.
    sealed: u64,
    filling: Filling,
    /// The multipart upload, once the first part was whole.
    multi: Option<Multi<T>>,
    /// After a commit, an abort or a failure.
    over: bool,
}

impl<T> std::fmt::Debug for S3Upload<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Upload")
            .field("key", &self.key)
            .field("multipart", &self.multi.is_some())
            .field("filling", &self.filling.len())
            .finish_non_exhaustive()
    }
}

impl<T> S3Upload<T> {
    /// An upload of `key`; `len` is its exact length when the caller knows it.
    ///
    /// # Errors
    /// [`StoreError::ObjectTooLarge`] when no part size can carry `len` bytes,
    /// before any request is sent.
    pub(crate) fn new(
        inner: Arc<Inner<T>>,
        key: FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self, StoreError> {
        let planned = match len {
            None => inner.part_size,
            Some(len) => {
                plan_part_size(inner.part_size, len).ok_or(StoreError::ObjectTooLarge {
                    key,
                    len,
                    max: MAX_OBJECT,
                })?
            }
        };
        Ok(Self {
            inner,
            key,
            created_at,
            mode,
            part: usize::try_from(planned.get()).unwrap_or(usize::MAX),
            written: 0,
            sealed: 0,
            filling: Filling::Held(Vec::new()),
            multi: None,
            over: false,
        })
    }

    /// The memory every part of this upload holds: the one filling, the one waiting and the
    /// ones in flight, so a test can prove the bound.
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn buffer_capacity(&self) -> usize {
        let multi = self.multi.as_ref().map_or(0, |multi| {
            multi
                .ready
                .as_ref()
                .map_or(0, Bytes::held)
                .saturating_add(multi.flying_held)
        });
        self.filling.held().saturating_add(multi)
    }

    /// How many parts are started and not yet collected.
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.multi.as_ref().map_or(0, |multi| multi.flying)
    }

    /// The part size as an object offset.
    fn part_len(&self) -> u64 {
        u64::try_from(self.part).unwrap_or(u64::MAX)
    }

    /// Ends the upload on a failure of its own making; parts not yet on the wire are not sent.
    fn fail(&mut self, err: StoreError) -> StoreError {
        self.over = true;
        if let Some(multi) = &self.multi {
            multi.shared.stop.store(true, Ordering::Relaxed);
        }
        err
    }
}

/// Parts not yet on the wire are not sent. The id is orphaned when the last of them lets go.
impl<T> Drop for S3Upload<T> {
    fn drop(&mut self) {
        if let Some(multi) = &self.multi {
            multi.shared.stop.store(true, Ordering::Relaxed);
        }
    }
}

/// An upload used after it failed or finished: no HTTP exchange happened.
fn ended() -> StoreError {
    StoreError::Refused {
        op: StoreOp::Upload,
        status: 0,
    }
}

/// Buffer size past which an upload reserves a whole part.
const GROW_TO_PART: usize = 256 * 1024;

/// Appends `bytes` (which fit under `part`) growing the buffer geometrically
/// but never past one part, so a part-sized buffer is the most memory held.
fn append_bounded(buf: &mut Vec<u8>, bytes: &[u8], part: usize) {
    let need = buf.len().saturating_add(bytes.len());
    if need > buf.capacity() {
        let grown = need.max(buf.capacity().saturating_mul(2)).max(4096);
        // Past 256 KiB the object is on its way to being a part: take the whole part at once
        // rather than reallocating (and copying) a part-sized buffer a dozen times.
        let target = if grown > GROW_TO_PART { part } else { grown }.min(part);
        buf.reserve_exact(target.saturating_sub(buf.len()));
    }
    buf.extend_from_slice(bytes);
}

impl<T: Transport> Inner<T> {
    /// One PUT of `bytes` under `key`; see the module docs for the `ETag` rule. A part read
    /// again lives until the answer is judged, so its reader outlasts the delete of a wrong
    /// object.
    async fn put(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mut bytes: Bytes,
        mode: WriteMode,
    ) -> Result<FileInfo, StoreError> {
        let precondition = self.precondition(mode);
        // A commit is never stopped: it is the caller's own call.
        let go = AtomicBool::new(false);
        let target = Target::Put {
            key,
            created_at,
            precondition,
        };
        let (sent, wrote) = bytes.send_with(self, &go, target).await?;
        if let Err(failed) = sent {
            if let Failure::Answer(answer) = &failed {
                self.refuse_unsupported_or_tally(precondition, key, answer)?;
            }
            return Err(judge(StoreOp::Upload, Some(key), None, failed));
        }
        Ok(FileInfo {
            key: *key,
            size: wrote,
            listed: ListedTime::Created(CreatedAt::metadata(created_at)),
        })
    }
}

impl<T: Transport> S3Upload<T> {
    /// Takes the answers of the parts that ended, judging each as a part is judged
    /// (`multipart.rs`) and putting its ETag by its number. The first failure, lowest part
    /// number first among those collected together, ends the upload and is returned.
    fn collect(&mut self) -> Result<(), StoreError> {
        let Some(multi) = &mut self.multi else {
            return Ok(());
        };
        let mut done = std::mem::take(&mut multi.shared.ends().done);
        done.sort_by_key(|part| part.number.get());
        let mut failed = None;
        for part in done {
            multi.flying = multi.flying.saturating_sub(1);
            multi.flying_held = multi.flying_held.saturating_sub(part.held);
            let judged = part.sent;
            let slot = usize::from(part.number.get()).checked_sub(1);
            match (judged, slot.and_then(|at| multi.etags.get_mut(at))) {
                (Ok(etag), Some(slot)) => *slot = Some(etag),
                (Ok(_), None) => failed = failed.or_else(|| Some(ended())),
                (Err(err), _) => failed = failed.or(Some(err)),
            }
        }
        match failed {
            Some(err) => Err(self.fail(err)),
            None => Ok(()),
        }
    }

    /// Starts the part that waits when a lane is free; whether it did.
    fn start_ready(&mut self) -> Result<bool, StoreError> {
        let width = self.inner.concurrency.get();
        let Some(multi) = &mut self.multi else {
            return Ok(false);
        };
        if multi.flying >= width {
            return Ok(false);
        }
        let Some(bytes) = multi.ready.take() else {
            return Ok(false);
        };
        let next = u16::try_from(multi.etags.len().saturating_add(1)).unwrap_or(0);
        let Some(number) = PartNumber::new(next) else {
            // Past the part cap: nothing is sent for it.
            return Err(self.fail(StoreError::Refused {
                op: StoreOp::Upload,
                status: PAYLOAD_TOO_LARGE,
            }));
        };
        multi.etags.push(None);
        multi.flying = multi.flying.saturating_add(1);
        multi.flying_held = multi.flying_held.saturating_add(bytes.held());
        // The part's answer is left with `shared`.
        let report = Report {
            _started: Started::new(Arc::clone(&multi.shared.inner)),
            shared: Arc::clone(&multi.shared),
            number,
            held: bytes.held(),
            bytes: Some(bytes),
            sent: None,
        };
        self.inner.spawn(Box::pin(report.run()));
        Ok(true)
    }

    /// Collects what ended and starts what fits, without waiting.
    fn pump(&mut self) -> Result<(), StoreError> {
        loop {
            self.collect()?;
            if !self.start_ready()? {
                return Ok(());
            }
        }
    }

    /// Waits until a part of this upload has an answer to collect. A transport that leaves
    /// its tasks to be run runs one on this caller; otherwise the task waits until a part ends.
    async fn wait_one(&mut self) {
        let Some(multi) = &self.multi else {
            return;
        };
        if multi.flying == 0 {
            return;
        }
        let (shared, inner) = (&multi.shared, &self.inner);
        poll_fn(|cx| {
            loop {
                let mut ends = shared.ends();
                if !ends.done.is_empty() {
                    return Poll::Ready(());
                }
                ends.wake = Some(cx.waker().clone());
                drop(ends);
                if !inner.help() {
                    return Poll::Pending;
                }
            }
        })
        .await;
    }

    /// Waits until no whole part waits for a lane.
    async fn until_none_waits(&mut self) -> Result<(), StoreError> {
        loop {
            self.pump()?;
            if self
                .multi
                .as_ref()
                .is_none_or(|multi| multi.ready.is_none())
            {
                return Ok(());
            }
            self.wait_one().await;
        }
    }

    /// Moves the part being filled to the place of the one that waits, which must be free.
    fn seal_now(&mut self) {
        let Some(multi) = &mut self.multi else {
            return;
        };
        let len = self.filling.len();
        let Some(bytes) = self.filling.seal() else {
            return;
        };
        self.sealed = self.sealed.saturating_add(len);
        multi.ready = Some(bytes);
    }

    /// The part being filled is whole: it waits for a lane, or starts at once. The first one
    /// turns the upload into a multipart one.
    async fn seal(&mut self) -> Result<(), StoreError> {
        if self.multi.is_none() {
            let id = match self.inner.create_upload(&self.key, self.created_at).await {
                Ok(id) => id,
                Err(err) => return Err(self.fail(err)),
            };
            self.multi = Some(Multi {
                shared: Arc::new(Shared {
                    inner: Arc::clone(&self.inner),
                    key: self.key,
                    id,
                    ends: Mutex::new(Ends::default()),
                    stop: AtomicBool::new(false),
                    spent: AtomicBool::new(false),
                }),
                etags: Vec::new(),
                ready: None,
                flying: 0,
                flying_held: 0,
                tail: false,
            });
        }
        self.until_none_waits().await?;
        self.seal_now();
        self.pump()
    }

    /// Takes `chunk` into the part being filled, sealing each part as it fills. Written from
    /// a source (`again`), a part keeps what was seen of the bytes and none of them.
    async fn take(
        &mut self,
        mut chunk: &[u8],
        again: Option<&dyn Reread>,
    ) -> Result<(), StoreError> {
        // Over, or its last part sealed, or written from a source and now without one: the
        // store does not hold what the write would send.
        if self.over
            || self.multi.as_ref().is_some_and(|multi| multi.tail)
            || (again.is_none() && self.filling.sourced())
        {
            return Err(self.fail(ended()));
        }
        let part = self.part_len();
        self.written = self
            .written
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        while !chunk.is_empty() {
            // No byte goes into a new buffer while a whole one still waits (the module docs).
            if !self.filling.sourced() && self.filling.len() == 0 {
                self.until_none_waits().await?;
            }
            let room = usize::try_from(part.saturating_sub(self.filling.len()));
            let (head, rest) = chunk.split_at(room.unwrap_or(usize::MAX).min(chunk.len()));
            match (&mut self.filling, again) {
                (Filling::Held(buf), _) => append_bounded(buf, head, self.part),
                (Filling::Again(Some(run)), _) => run.add(head),
                (Filling::Again(run @ None), Some(again)) => match again.open().await {
                    Ok(reader) => run
                        .insert(Run::at(self.sealed, part, self.inner.cell, reader))
                        .add(head),
                    Err(err) => return Err(self.fail(err)),
                },
                (Filling::Again(None), None) => return Err(self.fail(ended())),
            }
            chunk = rest;
            if self.filling.len() >= part {
                self.seal().await?;
            }
        }
        Ok(())
    }

    /// The last part (when anything is left), every part's answer, then
    /// CompleteMultipartUpload and the ETag check on the finished object.
    async fn finish(&mut self) -> Result<FileInfo, StoreError> {
        let start = self.inner.now();
        if self.filling.len() > 0 {
            self.until_none_waits().await?;
            self.seal_now();
        }
        loop {
            self.pump()?;
            let Some(multi) = &self.multi else {
                return Err(ended());
            };
            if multi.flying == 0 && multi.ready.is_none() {
                break;
            }
            self.wait_one().await;
        }
        self.complete(start).await
    }

    /// CompleteMultipartUpload for the parts sent, and the ETag check on the finished
    /// object.
    async fn complete(&mut self, start: Timestamp) -> Result<FileInfo, StoreError> {
        let Some(multi) = &self.multi else {
            return Err(ended());
        };
        let Some(etags) = multi.etags.iter().cloned().collect::<Option<Vec<String>>>() else {
            return Err(ended());
        };
        let parts = etags.len();
        let sent = Sent {
            written: self.written,
            created_at: self.created_at,
            parts,
        };
        // Held apart from the upload, whose parts are not `Sync`, across the request.
        let shared = Arc::clone(&multi.shared);
        self.inner.within_budget(StoreOp::Upload, start)?;
        let etag = self
            .inner
            .complete_upload(&self.key, &shared.id, &etags, self.mode, sent)
            .await?;
        // Completed: the id is spent, so nothing is left to orphan.
        shared.spent.store(true, Ordering::Relaxed);
        if !completed_etag_fits(&etag, parts) {
            // The object is left: a delete whose answer is lost may land after the key was
            // written again (`lsr_core`'s `publish`).
            return Err(StoreError::Corrupt {
                key: Some(self.key),
                cause: CorruptCause::PartCountMismatch { sent: parts },
            });
        }
        Ok(FileInfo {
            key: self.key,
            size: self.written,
            listed: ListedTime::Created(CreatedAt::metadata(self.created_at)),
        })
    }

    /// Stops what is not yet on the wire and waits until every part started has ended. Their
    /// answers are dropped: the upload is over.
    async fn settle(&mut self) {
        loop {
            let Some(multi) = &mut self.multi else {
                return;
            };
            multi.shared.stop.store(true, Ordering::Relaxed);
            multi.ready = None;
            let ended = std::mem::take(&mut multi.shared.ends().done).len();
            multi.flying = multi.flying.saturating_sub(ended);
            if multi.flying == 0 {
                multi.flying_held = 0;
                return;
            }
            self.wait_one().await;
        }
    }
}

impl<T: Transport> Upload for S3Upload<T> {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.take(chunk, None).await
    }

    async fn write_from(&mut self, chunk: &[u8], again: &dyn Reread) -> Result<(), StoreError> {
        // The first write decides: an upload that already holds bytes goes on holding them.
        if self.written == 0 && !self.over {
            self.filling = Filling::Again(None);
        }
        self.take(chunk, Some(again)).await
    }

    /// Never waits for a part (the module docs). The task that asks is woken when a part of
    /// this upload ends.
    async fn flight(&mut self, rest: Rest) -> Result<Flight, StoreError> {
        if self.over {
            return Err(ended());
        }
        let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
        let Some(multi) = &self.multi else {
            // Below one part: the commit sends it.
            return Ok(Flight::Idle);
        };
        multi.shared.ends().wake = Some(waker);
        self.pump()?;
        if rest == Rest::None
            && self.filling.len() > 0
            && let Some(multi) = &mut self.multi
            && multi.ready.is_none()
        {
            // The object's last part, short or whole.
            multi.tail = true;
            self.seal_now();
            self.pump()?;
        }
        // A buffered part that fills with every lane taken waits, and the rest of the write it
        // filled waits with it (`take`): with less room than one write left, that write could.
        let short = self.part_len().saturating_sub(self.filling.len()) < ReadLen::CHUNK.get();
        let (width, buffered) = (self.inner.concurrency.get(), !self.filling.sourced());
        Ok(match &self.multi {
            Some(multi) if multi.ready.is_some() => Flight::Full,
            Some(multi) if buffered && short && multi.flying >= width => Flight::Full,
            Some(multi) if multi.flying > 0 => Flight::Room,
            Some(_) | None => Flight::Idle,
        })
    }

    async fn commit(mut self) -> Result<FileInfo, StoreError> {
        if self.over {
            return Err(ended());
        }
        self.over = true;
        let bridge = self.key.level() == Level::ZERO
            && self.key.range().min() != self.key.range().max()
            && self.filling.len() > 0;
        if self.multi.is_none() && !bridge {
            // Nothing written from a source yet is an empty object.
            let whole = self.filling.seal().unwrap_or(Bytes::Held(Vec::new()));
            return self
                .inner
                .put(&self.key, self.created_at, whole, self.mode)
                .await;
        }
        // A bridge (a level-0 file of two ids) goes as a multipart upload whatever its size:
        // one still in flight when its process ends is aborted by the next boot's sweep of
        // open uploads, where nothing revokes a single PUT already sent
        // (`docs/decisions/D425.md`).
        if self.multi.is_none()
            && let Err(err) = self.seal().await
        {
            self.settle().await;
            return Err(err);
        }
        let finished = self.finish().await;
        if finished.is_err() {
            // No part of a failed upload is on the wire when the caller hears of it.
            self.settle().await;
        }
        finished
    }

    async fn abort(mut self) -> Result<(), StoreError> {
        let failed = std::mem::replace(&mut self.over, true);
        self.settle().await;
        let Some(shared) = self.multi.as_ref().map(|multi| Arc::clone(&multi.shared)) else {
            return Ok(());
        };
        if failed {
            // As a failed upload always was: its id waits on the orphan list.
            return Ok(());
        }
        let aborted = self.inner.abort_upload(&self.key, &shared.id).await;
        if aborted.is_ok() {
            shared.spent.store(true, Ordering::Relaxed);
        }
        aborted
    }
}

#[cfg(test)]
#[cfg(feature = "testing")]
mod part_cap_tests {
    use lsr_core::conformance::block_on;
    use lsr_core::{FakeClock, Level};

    use super::*;
    use crate::config::{BucketName, Endpoint, Prefix, S3Config};
    use crate::credentials::{S3Credentials, SecretString};
    use crate::fake::FakeS3;
    use crate::store::S3Store;

    fn store() -> S3Store<FakeS3> {
        let config = S3Config::new(
            Endpoint::new("http://localhost:9000").unwrap(),
            BucketName::new("bucket").unwrap(),
            Prefix::new("db").unwrap(),
        );
        let credentials = S3Credentials::new(
            "AKIAIOSFODNN7EXAMPLE".to_owned(),
            SecretString::new("secret".to_owned()),
        );
        let at = Timestamp::from_unix_millis(1_369_353_600_000);
        let fake = FakeS3::new(&config, FakeClock::new(at));
        S3Store::with_transport(config, credentials, fake, FakeClock::new(at)).unwrap()
    }

    /// A part number past 10000 is refused before any request is sent for it; 10000 is
    /// sent.
    #[test]
    fn part_numbers_stop_at_the_cap() {
        let key = FileKey::new(
            Level::ZERO,
            lsr_ltx::TxidRange::new(
                lsr_ltx::Txid::new(1).unwrap(),
                lsr_ltx::Txid::new(1).unwrap(),
            )
            .unwrap(),
        );
        let at = Timestamp::from_unix_millis(1_369_353_600_000);
        let store = store();
        let mut upload =
            S3Upload::new(Arc::clone(&store.inner), key, at, WriteMode::New, None).unwrap();
        // Part 1, and then as if 9998 more had been sent.
        block_on(upload.seal()).unwrap();
        let multi = upload.multi.as_mut().unwrap();
        assert_eq!(multi.etags.len(), 1);
        multi.etags.resize(9_999, Some("\"etag\"".to_owned()));
        multi.ready = Some(Bytes::Held(Vec::new()));
        upload.pump().unwrap();
        let multi = upload.multi.as_mut().unwrap();
        assert_eq!(multi.etags.len(), 10_000, "part 10000 is sent");
        assert!(multi.etags.last().unwrap().is_some());

        multi.ready = Some(Bytes::Held(Vec::new()));
        assert_eq!(
            upload.pump(),
            Err(StoreError::Refused {
                op: StoreOp::Upload,
                status: PAYLOAD_TOO_LARGE,
            }),
            "part 10001 is refused"
        );
        let multi = upload.multi.as_ref().unwrap();
        assert_eq!((multi.etags.len(), multi.flying), (10_000, 0));
        assert!(upload.over);
    }

    /// The last part of a dropped upload puts its id on the orphan list before the store
    /// counts the part ended, so what waits for the parts to end (the boot sweep) finds the
    /// id there. The count is held still while the part lets go on another thread: the id
    /// must reach the list first. In the other order the part waits on the count, the id
    /// never arrives, and nextest ends the test.
    #[test]
    fn a_last_part_orphans_its_id_before_the_store_counts_it_ended() {
        let store = store();
        let shared = Arc::new(Shared {
            inner: Arc::clone(&store.inner),
            key: FileKey::new(
                Level::ZERO,
                lsr_ltx::TxidRange::new(
                    lsr_ltx::Txid::new(1).unwrap(),
                    lsr_ltx::Txid::new(1).unwrap(),
                )
                .unwrap(),
            ),
            id: UploadId::new("dropped".to_owned()),
            ends: Mutex::new(Ends::default()),
            stop: AtomicBool::new(true),
            spent: AtomicBool::new(false),
        });
        let report = Report {
            _started: Started::new(Arc::clone(&store.inner)),
            shared,
            number: PartNumber::new(1).unwrap(),
            held: 0,
            bytes: None,
            sent: None,
        };
        let count = store.inner.parts();
        assert_eq!(count.count, 1);
        std::thread::scope(|scope| {
            drop(scope.spawn(move || drop(report)));
            while store.inner.orphans.len() == 0 {
                std::thread::yield_now();
            }
            drop(count);
        });
        assert_eq!(store.inner.parts().count, 0);
        assert_eq!(store.pending_orphans(), 1);
    }
}
