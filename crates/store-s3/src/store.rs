//! `S3Store`: the `ObjectStore` over any `Transport`.
//!
//! Every method awaits its transport's futures: over the in-memory bucket they are ready at
//! once, over the socket client they run on the runtime polling the store. A request is built,
//! signed and parsed by the AWS SDK (`sdk.rs`), sent by the transport, and a failure is judged
//! by `classify`, so what a status or code means is decided in one place. The store never retries a request, except that the thread
//! sending a part of a multipart upload sends it again on a failure worth repeating
//! (`upload.rs`).
//!
//! Batches: a call that needs several independent requests (the levels of a listing, a
//! set of created-at times) builds them all, sends them with at most the limit of their kind in
//! flight, in order, and judges each response alone, exactly as a single request. HEADs are
//! limited by `CREATION_TIME_CONCURRENCY`, listing pages by `READ_CONCURRENCY`. The parts of
//! an upload are not a batch: each is a task of its own ([`Transport::spawn`]), as many at once
//! as the `concurrency` setting says (provider defaults in [`S3Config::concurrency`]). The same
//! setting is how many spans of one object a restore reads at once ([`BatchKind::Spans`]): each
//! span is one GET read ahead by a task of its own (`store/stream.rs`).
//!
//! Deadlines: the transport bounds one request. A call that sends several (a
//! listing, a large delete) also checks the `Clock` between them against four
//! times the configured deadline and fails as `Transient` `TimedOut` past it.

use futures_util::FutureExt as _;
use std::future::poll_fn;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;

use lsr_core::{
    BatchKind, Clock, CreatedAt, CreatedAtSource, FileInfo, FileKey, Level, ListAt, ListedTime,
    Listing, ObjectStore, PageLimit, ReadLen, ReadStream, StoreError, StoreOp, WriteMode,
};
use lsr_ltx::{Timestamp, TxidRange};

use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use lsr_core::{CorruptCause, Denial};

use crate::classify::{S3Code, classify_delete_failures, invalid_data, is_range_past_end};
use crate::config::{CREATION_TIME_CONCURRENCY, ConfigError, PartSize, READ_CONCURRENCY, S3Config};
use crate::credentials::S3Credentials;
use crate::orphans::Orphans;
use crate::request::{CREATED_AT_KEY, MAX_DELETE_KEYS, Precondition, object_key, range_header};
use crate::reqwest_transport::ReqwestTransport;
use crate::sdk::{Failure, Md5OnDelete, Sdk, body_failure, failure, judge};
use crate::signer::Signer;
use crate::source::{CredentialSource, Expiring};
use crate::transport::Transport;
use crate::upload::S3Upload;

mod root;
mod stream;

use root::Root;
use stream::S3Stream;

/// What the created-at times read so far found, for the event layer (this crate emits no
/// events). A listing reads none; each [`ObjectStore::created_at`] and
/// [`ObjectStore::read_with_created_at`] that settles adds one.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct ListStats {
    /// Created-at times that came from the object's metadata.
    pub from_metadata: u64,
    /// Objects with no created-at time metadata, which take their `LastModified` as the created-at time.
    pub fell_back: u64,
    /// Files listed and gone by the time their created-at time or content was read.
    pub vanished: u64,
}

/// What the store's create-only writes ([`WriteMode::New`]) met, for the
/// event layer (this crate emits no events).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct WriteStats {
    /// Writes the bucket refused because the key was taken (412).
    pub refused_taken: u64,
}

/// A replica on an S3-compatible bucket.
pub struct S3Store<T: Transport = ReqwestTransport> {
    pub(crate) inner: Arc<Inner<T>>,
}

impl<T: Transport> std::fmt::Debug for S3Store<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Store").finish_non_exhaustive()
    }
}

/// What a store and its uploads share.
pub(crate) struct Inner<T> {
    signer: Signer,
    sdk: Sdk,
    transport: Arc<T>,
    clock: Arc<dyn Clock>,
    pub(crate) part_size: PartSize,
    pub(crate) concurrency: NonZeroUsize,
    /// Bytes of a part one tally covers and one second read asks for (`again.rs`).
    pub(crate) cell: u64,
    /// Where keys start; a bare bucket's layout is settled by the first request (`root.rs`).
    root: Mutex<Root>,
    /// Held by the one request that looks for a bare bucket's layout, so others wait for its
    /// answer instead of looking again.
    settling: tokio::sync::Mutex<()>,
    deadline: Duration,
    stats: Mutex<ListStats>,
    writes: Mutex<WriteStats>,
    pub(crate) orphans: Orphans,
    /// Parts started by any upload of this store that have not ended, and who waits for
    /// none to be left (the boot sweep, `orphans.rs`).
    pub(crate) parts: Mutex<Parts>,
}

/// Parts started and not ended, store-wide, and the tasks waiting for none to be left.
#[derive(Default)]
pub(crate) struct Parts {
    pub(crate) count: usize,
    waiting: Vec<Waker>,
}

/// The wall clock, for a store that talks to a real bucket (signatures expire
/// against the server's clock). [`S3Store::new`] and [`S3Store::over`] use it;
/// [`S3Store::with_transport`] takes it, or a fake, explicitly.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    #[expect(
        clippy::disallowed_methods,
        reason = "this is the real clock every other component takes as a `Clock`"
    )]
    fn now(&self) -> Timestamp {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
            });
        Timestamp::from_unix_millis(millis)
    }
}

impl S3Store<ReqwestTransport> {
    /// A store that talks to the configured endpoint over HTTP(S), signing
    /// with the wall clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket or the HTTP client
    /// cannot be built.
    pub fn new(config: S3Config, credentials: S3Credentials) -> Result<Self, ConfigError> {
        let transport = ReqwestTransport::for_config(&config)?;
        Self::over(config, credentials, transport)
    }

    /// A store over HTTP(S) that signs with what a credential chain resolved, fetching
    /// them again before they expire.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn resolved(config: S3Config, resolved: &crate::Resolved) -> Result<Self, ConfigError> {
        let transport = ReqwestTransport::for_config(&config)?;
        Self::refreshing(
            config,
            resolved.expiring(),
            resolved.refresh(),
            transport,
            SystemClock,
        )
    }
}

impl S3Store<ReqwestTransport> {
    /// A store over HTTP(S) whose credentials are not in hand yet: the chain is resolved on the
    /// first request, and again by each request until it answers, as Go's SDK fetches
    /// credentials lazily per request. A request made while the chain fails fails as any
    /// failed fetch does, `Transient` when waiting may fix it and `Denied`
    /// otherwise, so the replica's health reports it and the engine retries. Once the chain
    /// answers, the store signs with what it gave and fetches again before it expires.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn deferred(config: S3Config, chain: crate::CredentialChain) -> Result<Self, ConfigError> {
        let transport = ReqwestTransport::for_config(&config)?;
        let source: Arc<dyn CredentialSource> = Arc::new(crate::chain::Deferred(chain));
        Self::deferred_over(config, source, transport, SystemClock)
    }
}

impl<T: Transport> S3Store<T> {
    /// [`S3Store::deferred`] over any source, transport and clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn deferred_over(
        config: S3Config,
        source: Arc<dyn CredentialSource>,
        transport: T,
        clock: impl Clock + 'static,
    ) -> Result<Self, ConfigError> {
        // Never signed with: it expired at the epoch, so the first request fetches.
        let placeholder = Expiring::until(
            S3Credentials::new(String::new(), crate::SecretString::new(String::new())),
            Timestamp::from_unix_millis(0),
        );
        Self::refreshing(config, placeholder, Some(source), transport, clock)
    }

    /// A store over `transport` (for example a [`ReqwestTransport`] over the application's own
    /// client), signing with the wall clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn over(
        config: S3Config,
        credentials: S3Credentials,
        transport: T,
    ) -> Result<Self, ConfigError> {
        Self::with_transport(config, credentials, transport, SystemClock)
    }

    /// A store over any transport and clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn with_transport(
        config: S3Config,
        credentials: S3Credentials,
        transport: T,
        clock: impl Clock + 'static,
    ) -> Result<Self, ConfigError> {
        Self::refreshing(
            config,
            Expiring::forever(credentials),
            None,
            transport,
            clock,
        )
    }

    /// A store that signs with `current` and, when they expire, with what `source`
    /// fetches: the credentials a [`CredentialChain`](crate::CredentialChain) resolved
    /// ([`Resolved::expiring`](crate::Resolved::expiring) and
    /// [`Resolved::refresh`](crate::Resolved::refresh)).
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn refreshing(
        config: S3Config,
        current: Expiring,
        source: Option<Arc<dyn CredentialSource>>,
        transport: T,
        clock: impl Clock + 'static,
    ) -> Result<Self, ConfigError> {
        let signer = Signer::new(current, source);
        let clock: Arc<dyn Clock> = Arc::new(clock);
        let transport = Arc::new(transport);
        let sdk = Sdk::new(
            &config,
            Arc::clone(&transport),
            Arc::clone(&clock),
            signer.keys(),
        );
        Ok(Self {
            inner: Arc::new(Inner {
                signer,
                sdk,
                transport,
                parts: Mutex::new(Parts::default()),
                clock,
                part_size: config.part_size(),
                concurrency: config.concurrency(),
                cell: config.cell(),
                root: Mutex::new(Root::new(config.prefix().clone())),
                settling: tokio::sync::Mutex::new(()),
                deadline: config.deadline(),
                stats: Mutex::new(ListStats::default()),
                writes: Mutex::new(WriteStats::default()),
                orphans: Orphans::default(),
            }),
        })
    }

    /// Aborts the multipart uploads that were dropped or failed, oldest first, and
    /// returns how many are settled. The first failure stops the pass and keeps the rest
    /// listed, and that upload with them when a later try may succeed.
    ///
    /// # Errors
    /// The error of the first abort that failed.
    pub async fn abort_orphans(&self) -> Result<usize, StoreError> {
        self.inner.abort_orphans().await
    }

    /// How many abandoned multipart uploads await an abort (at most 64).
    #[must_use]
    pub fn pending_orphans(&self) -> usize {
        self.inner.orphans.len()
    }

    /// Waits until every part this store started has ended, as the boot sweep does first. A
    /// dropped upload's id reaches the orphan list only when its last part lets go, and over a
    /// transport that spawns its parts that can be after the drop returns.
    #[cfg(any(test, feature = "testing"))]
    pub async fn wait_for_parts(&self) {
        self.inner.parts_ended().await;
    }

    /// Forgets the abandoned uploads that await an abort, as a process that died has: the
    /// next boot's sweep then has only the bucket's listing to find them by. How many.
    #[cfg(any(test, feature = "testing"))]
    pub fn forget_orphans(&self) -> usize {
        self.inner.orphans.take().len()
    }

    /// What create-only writes met since the store was made.
    #[must_use]
    pub fn write_stats(&self) -> WriteStats {
        *self
            .inner
            .writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The created-at time counts since the store was made (a listing reads none).
    #[must_use]
    pub fn created_at_stats(&self) -> ListStats {
        *self
            .inner
            .stats
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Transport> ObjectStore for S3Store<T> {
    type Upload = S3Upload<T>;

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

    /// One GET for the span, sent at once and read ahead of the caller by a task of its own,
    /// so the spans of one file download side by side.
    fn read_span(&self, key: FileKey, start: u64, end: u64) -> Box<dyn ReadStream + '_> {
        stream::span(Arc::clone(&self.inner), key, start, end)
    }

    /// One GET for the rest of the object, its body read as the pieces are asked for.
    fn read_stream(&self, key: FileKey, offset: u64) -> Box<dyn ReadStream + '_> {
        Box::new(S3Stream::new(Arc::clone(&self.inner), key, offset))
    }

    /// The same one GET: it borrows nothing.
    async fn hold_stream(
        &self,
        key: FileKey,
        offset: u64,
    ) -> Result<Option<Box<dyn ReadStream>>, StoreError> {
        Ok(Some(Box::new(S3Stream::new(
            Arc::clone(&self.inner),
            key,
            offset,
        ))))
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
    ) -> Result<S3Upload<T>, StoreError> {
        // Planned first: an object no part size carries is refused with nothing sent.
        let upload = S3Upload::new(Arc::clone(&self.inner), *key, created_at, mode, len)?;
        // Best effort: which failed aborts are tried again is `orphans.rs`'s rule.
        match self.inner.abort_orphans().await {
            Ok(_) | Err(_) => {}
        }
        Ok(upload)
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys).await
    }

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }

    fn batch_width(&self, kind: BatchKind) -> NonZeroUsize {
        self.inner.width(kind)
    }

    async fn list_many(
        &self,
        pages: &[ListAt],
        limit: PageLimit,
    ) -> Vec<Result<Listing, StoreError>> {
        self.inner.list_many(pages, limit).await
    }

    async fn created_at_many(&self, files: &[FileInfo]) -> Vec<Result<CreatedAt, StoreError>> {
        self.inner.created_at_many(files).await
    }
}

/// What a HEAD tells.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct Head {
    /// `Content-Length`.
    pub(crate) size: u64,
    /// The stored created-at time, `None` when the object has no created-at time metadata.
    pub(crate) created_at: Option<Timestamp>,
    /// The object's ETag, when the answer named one.
    pub(crate) etag: Option<String>,
}

/// The stored created-at time in an object's metadata (a HEAD's or a GET's), `None` when it
/// has none.
///
/// # Errors
/// [`CorruptCause::BadCreatedAt`] when the time is there and does not parse.
pub(crate) fn created_at_of(
    metadata: Option<&std::collections::HashMap<String, String>>,
) -> Result<Option<Timestamp>, CorruptCause> {
    match metadata.and_then(|meta| meta.get(CREATED_AT_KEY)) {
        None => Ok(None),
        Some(text) => Timestamp::parse_rfc3339(text)
            .map(Some)
            .map_err(|_bad| CorruptCause::BadCreatedAt),
    }
}

/// The created-at time a HEAD settles: the object's metadata when it has one, else the
/// listed `LastModified` marked as the fallback. The size must be the one the
/// caller saw, or the object was overwritten since and a retry reads the new one.
fn created_at_from_head(
    op: StoreOp,
    head: &Head,
    size: u64,
    last_modified: Timestamp,
) -> Result<CreatedAt, StoreError> {
    if head.size != size {
        return Err(invalid_data(op));
    }
    Ok(match head.created_at {
        Some(created_at) => CreatedAt::metadata(created_at),
        None => CreatedAt::fallback(last_modified),
    })
}

/// The value of a 206's `Content-Range` start: `bytes 5-9/10` gives 5.
fn content_range_start(value: &str) -> Option<u64> {
    value
        .strip_prefix("bytes ")?
        .split('-')
        .next()?
        .trim()
        .parse()
        .ok()
}

impl<T> Inner<T> {
    pub(crate) fn parts(&self) -> MutexGuard<'_, Parts> {
        self.parts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a part handed to the transport.
    pub(crate) fn part_started(&self) {
        let mut parts = self.parts();
        parts.count = parts.count.saturating_add(1);
    }

    /// Counts a part that ended, however it did, and wakes who waits for none to be left.
    pub(crate) fn part_ended(&self) {
        let waiting = {
            let mut parts = self.parts();
            parts.count = parts.count.saturating_sub(1);
            if parts.count == 0 {
                std::mem::take(&mut parts.waiting)
            } else {
                Vec::new()
            }
        };
        waiting.into_iter().for_each(Waker::wake);
    }
}

impl<T: Transport> Inner<T> {
    pub(crate) fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn writes(&self, change: impl FnOnce(&mut WriteStats)) {
        change(&mut self.writes.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// The condition a write in `mode` carries: `If-None-Match: *` for a
    /// create-only write, always. A provider without conditional writes fails
    /// it with [`StoreError::CreateOnlyUnsupported`] (D79).
    pub(crate) const fn precondition(&self, mode: WriteMode) -> Precondition {
        match mode {
            WriteMode::Replace => Precondition::None,
            WriteMode::New => Precondition::KeyIsFree,
        }
    }

    /// Counts a write the bucket refused because the key was taken.
    pub(crate) fn tally_taken(&self) {
        self.writes(|stats| stats.refused_taken = stats.refused_taken.saturating_add(1));
    }

    /// What every request needs first: the bare bucket's layout settled and the credentials
    /// it signs with current, read at the time it is sent.
    pub(crate) async fn ready(&self, op: StoreOp) -> Result<(), StoreError> {
        self.settle(op).await?;
        self.signer.ready(op, self.now())
    }

    /// The SDK client the requests go through.
    pub(crate) fn s3(&self) -> &aws_sdk_s3::Client {
        &self.sdk.client
    }

    /// The bucket every request names.
    pub(crate) fn bucket(&self) -> &str {
        &self.sdk.bucket
    }

    /// The provider the store talks to, for its quirks.
    pub(crate) const fn provider(&self) -> crate::config::Provider {
        self.sdk.provider
    }

    /// The full key of `key` under the settled layout.
    pub(crate) fn object(&self, key: &FileKey) -> String {
        object_key(&self.prefix(), key)
    }

    /// Waits `wait` before a request of an upload is sent again (`Transport::pause`).
    pub(crate) async fn pause(&self, wait: Duration) {
        self.transport.pause(wait).await;
    }

    /// Runs a part's work beside the caller (`Transport::spawn`).
    pub(crate) fn spawn(&self, task: crate::transport::Task) {
        self.transport.spawn(task);
    }

    /// Runs one started part on the caller when the transport has nothing else that will.
    pub(crate) fn help(&self) -> bool {
        self.transport.help()
    }

    /// How many requests of `kind` go out at once: the one answer both the planner
    /// ([`ObjectStore::batch_width`]) and the batches themselves use.
    pub(crate) const fn width(&self, kind: BatchKind) -> NonZeroUsize {
        match kind {
            BatchKind::Lists => READ_CONCURRENCY,
            BatchKind::ResolvedCreatedAt => CREATION_TIME_CONCURRENCY,
            BatchKind::Spans => self.concurrency,
        }
    }

    /// Waits until no part of any upload of this store is started and not ended: after it,
    /// with no upload alive, nothing of this store's is on the wire. A transport whose parts
    /// wait to be run runs them on this caller.
    pub(crate) async fn parts_ended(&self) {
        poll_fn(|cx| {
            loop {
                if self.parts().count == 0 {
                    return Poll::Ready(());
                }
                if !self.help() {
                    break;
                }
            }
            let mut parts = self.parts();
            if parts.count == 0 {
                return Poll::Ready(());
            }
            if !parts
                .waiting
                .iter()
                .any(|waiting| waiting.will_wake(cx.waker()))
            {
                parts.waiting.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }

    /// Fails as a timeout once more than four deadlines have passed since `start`.
    pub(crate) fn within_budget(&self, op: StoreOp, start: Timestamp) -> Result<(), StoreError> {
        let spent = self.now().saturating_duration_since(start);
        if spent > self.deadline.saturating_mul(4) {
            return Err(StoreError::Transient {
                op,
                kind: io::ErrorKind::TimedOut,
            });
        }
        Ok(())
    }

    fn tally(&self, add: impl FnOnce(&mut ListStats)) {
        add(&mut self.stats.lock().unwrap_or_else(PoisonError::into_inner));
    }

    fn tally_created_at(&self, result: &Result<CreatedAt, StoreError>) {
        self.tally(|stats| match result {
            Ok(created_at) => match created_at.origin() {
                CreatedAtSource::Fallback => stats.fell_back = stats.fell_back.saturating_add(1),
                CreatedAtSource::Metadata | CreatedAtSource::Mtime => {
                    stats.from_metadata = stats.from_metadata.saturating_add(1);
                }
            },
            Err(StoreError::NotFound { .. }) => {
                stats.vanished = stats.vanished.saturating_add(1);
            }
            Err(_) => {}
        });
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        let op = StoreOp::Read;
        self.ready(op).await?;
        let got = self
            .s3()
            .get_object()
            .bucket(self.bucket())
            .key(self.object(key))
            .range(range_header(offset, len))
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err));
        let Some((partial, out)) = Self::range_head(key, offset, got)? else {
            return Ok(Vec::new());
        };
        Self::range_body(offset, len, partial, out).await
    }

    /// One HEAD: the created-at time the object carries, else the `LastModified` the
    /// listing gave for it, checked against the size the caller saw. An
    /// unparseable created-at time is `Corrupt { BadCreatedAt }` here, not at listing time (a listing cannot see metadata).
    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        let result = self.head_created_at(file).await;
        self.tally_created_at(&result);
        result
    }

    /// The size and stored created-at time of `key`, from one HEAD.
    pub(crate) async fn head(&self, op: StoreOp, key: &FileKey) -> Result<Head, Failure> {
        self.ready(op).await.map_err(Failure::Store)?;
        let out = self
            .s3()
            .head_object()
            .bucket(self.bucket())
            .key(self.object(key))
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err))?;
        let size = out
            .content_length()
            .and_then(|len| u64::try_from(len).ok())
            .ok_or(Failure::Store(invalid_data(op)))?;
        let created_at = created_at_of(out.metadata()).map_err(|err| {
            Failure::Store(StoreError::Corrupt {
                key: Some(*key),
                cause: err,
            })
        })?;
        Ok(Head {
            size,
            created_at,
            etag: out.e_tag().map(str::to_owned),
        })
    }

    async fn head_created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        let op = StoreOp::Read;
        let key = file.key;
        let head = self
            .head(op, &key)
            .await
            .map_err(|failed| judge(op, Some(&key), None, failed))?;
        let listed = match file.listed {
            ListedTime::Created(created_at) => created_at.at(),
            ListedTime::LastModified(at) => at,
        };
        created_at_from_head(op, &head, file.size, listed)
    }

    async fn created_at_many(&self, files: &[FileInfo]) -> Vec<Result<CreatedAt, StoreError>> {
        let results: Vec<Result<CreatedAt, StoreError>> =
            futures_util::stream::iter(files.iter().copied())
                .map(|file| async move { self.head_created_at(&file).await })
                .buffered(self.width(BatchKind::ResolvedCreatedAt).get())
                .collect()
                .await;
        for result in &results {
            self.tally_created_at(result);
        }
        results
    }

    /// The first bytes and the created-at time from one ranged GET, which carries the
    /// object's metadata; a response without it costs one HEAD more.
    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        let op = StoreOp::Read;
        let key = file.key;
        self.ready(op).await?;
        let got = self
            .s3()
            .get_object()
            .bucket(self.bucket())
            .key(self.object(&key))
            .range(range_header(0, len))
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err));
        let head = Self::range_head(&key, 0, got).inspect_err(|err| {
            if let StoreError::NotFound { .. } = err {
                self.tally_created_at(&Err(err.clone()));
            }
        })?;
        let Some((partial, out)) = head else {
            return Ok((Vec::new(), self.created_at(file).await?));
        };
        // The metadata is read before the body is taken out of the answer, and judged after
        // the body's own errors.
        let carried = created_at_of(out.metadata());
        let bytes = Self::range_body(0, len, partial, out).await?;
        let carried = carried.map_err(|cause| StoreError::Corrupt {
            key: Some(key),
            cause,
        })?;
        match carried {
            Some(at) => {
                let created_at = CreatedAt::metadata(at);
                self.tally_created_at(&Ok(created_at));
                Ok((bytes, created_at))
            }
            None => Ok((bytes, self.created_at(file).await?)),
        }
    }

    /// A ranged GET's answer judged by its head: `None` past the end of the object, else
    /// whether it is the range asked for (it names its `Content-Range`) rather than the
    /// whole object, and the answer.
    pub(crate) fn range_head(
        key: &FileKey,
        offset: u64,
        got: Result<GetObjectOutput, Failure>,
    ) -> Result<Option<(bool, GetObjectOutput)>, StoreError> {
        let op = StoreOp::Read;
        let out = match got {
            Ok(out) => out,
            Err(Failure::Answer(answer)) if is_range_past_end(&answer) => return Ok(None),
            Err(failed) => return Err(judge(op, Some(key), None, failed)),
        };
        let partial = out.content_range().is_some();
        // A partial answer for another range would hand back the wrong bytes under the right key.
        if partial && out.content_range().and_then(content_range_start) != Some(offset) {
            return Err(invalid_data(op));
        }
        Ok(Some((partial, out)))
    }

    /// The bytes a ranged GET answered, read into one buffer sized to the length it declared
    /// (at most the length asked for), never copied again.
    async fn range_body(
        offset: u64,
        len: ReadLen,
        partial: bool,
        out: GetObjectOutput,
    ) -> Result<Vec<u8>, StoreError> {
        let op = StoreOp::Read;
        let want = usize::try_from(len.get()).unwrap_or(usize::MAX);
        let declared = out
            .content_length()
            .and_then(|len| usize::try_from(len).ok())
            .unwrap_or(0);
        // A server that ignored the Range header sends the whole object: the bytes before
        // `offset` are skipped as they come.
        let mut skip = if partial {
            0
        } else {
            usize::try_from(offset).unwrap_or(usize::MAX)
        };
        let mut body = Vec::with_capacity(declared.saturating_sub(skip).min(want));
        let mut stream = out.body;
        while body.len() < want {
            let Some(piece) = stream.next().await else {
                break;
            };
            let piece = piece.map_err(|err| body_failure(op, &err))?;
            let fresh = piece.get(skip.min(piece.len())..).unwrap_or_default();
            skip = skip.saturating_sub(piece.len());
            let room = want.saturating_sub(body.len());
            body.extend_from_slice(fresh.get(..room.min(fresh.len())).unwrap_or_default());
        }
        Ok(body)
    }

    /// Deletes in batches of `MAX_DELETE_KEYS`, in key order, naming each key once.
    pub(crate) async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        let op = StoreOp::Delete;
        let mut sorted = keys.to_vec();
        sorted.sort();
        sorted.dedup();
        let start = self.now();
        for batch in sorted.chunks(MAX_DELETE_KEYS) {
            self.within_budget(op, start)?;
            self.ready(op).await?;
            let refused = || StoreError::Refused { op, status: 0 };
            let objects = batch
                .iter()
                .map(|key| ObjectIdentifier::builder().key(self.object(key)).build())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_unbuilt| refused())?;
            let delete = Delete::builder()
                .set_objects(Some(objects))
                .quiet(true)
                .build()
                .map_err(|_unbuilt| refused())?;
            let out = self
                .s3()
                .delete_objects()
                .bucket(self.bucket())
                .delete(delete)
                .customize()
                .interceptor(Md5OnDelete)
                .send()
                .boxed()
                .await
                .map_err(|err| judge(op, None, None, failure(op, err)))?;
            // A key that is already gone is not a failure; anything else is.
            // An entry with no code is not the result S3 sends.
            let failed: Vec<(S3Code, Denial)> = out
                .errors()
                .iter()
                .map(|entry| {
                    let code = entry.code().ok_or_else(|| invalid_data(op))?;
                    let denial = Denial::new(Some(code), entry.message().unwrap_or_default());
                    Ok((S3Code::from_name(code), denial))
                })
                .filter(|entry| {
                    entry
                        .as_ref()
                        .map_or(true, |(code, _)| *code != S3Code::NoSuchKey)
                })
                .collect::<Result<_, StoreError>>()?;
            classify_delete_failures(op, &failed)?;
        }
        Ok(())
    }
}
