//! `S3Store`: the `ObjectStore` over any `Transport`.
//!
//! Every method is an `async` block around blocking sends and never yields, as
//! `FsStore` does; the trait allows it. A request is built sans-IO by the
//! `RequestBuilder`, sent, then judged by `classify`, so what a status or code
//! means is decided in one place. The store never retries a request, except that the thread
//! sending a part of a multipart upload sends it again on a failure worth repeating
//! (`upload.rs`).
//!
//! Batches: a call that needs several independent requests (the levels of a listing, a
//! set of created-at times) builds them all, hands them to [`Transport::send_many`] with the
//! limit of their kind, and judges each response alone, exactly as a single request. HEADs are
//! limited by `CREATION_TIME_CONCURRENCY`, listing pages by `READ_CONCURRENCY`. The parts of
//! an upload are not a batch: they go through the lanes (`lanes.rs`), as many at once as the
//! `concurrency` setting says (provider defaults in [`S3Config::concurrency`]). The same setting
//! is how many spans of one object a restore reads at once ([`BatchKind::Spans`]): each span is
//! one GET read ahead on a thread of its own (`store/stream.rs`).
//!
//! Deadlines: the transport bounds one request. A call that sends several (a
//! listing, a large delete) also checks the `Clock` between them against four
//! times the configured deadline and fails as `Transient` `TimedOut` past it.

use std::io;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lsr_core::{
    BatchKind, Clock, CreatedAt, CreatedAtSource, FileInfo, FileKey, Level, ListAt, ListedTime,
    Listing, ObjectStore, PageLimit, ReadLen, ReadStream, StoreError, StoreOp, WriteMode,
};
use lsr_ltx::{Timestamp, TxidRange};

use crate::classify::{
    classify, classify_delete_failures, classify_transport, invalid_data, is_range_past_end,
    transient_other,
};
use crate::config::{CREATION_TIME_CONCURRENCY, ConfigError, PartSize, READ_CONCURRENCY, S3Config};
use crate::credentials::S3Credentials;
use crate::lanes::{self, Lanes};
use crate::orphans::Orphans;
use crate::request::{HttpRequest, MAX_DELETE_KEYS, Precondition, RequestBuilder, RequestError};
use crate::response::{Head, parse_created_at_header, parse_delete_failure_codes, parse_head};
use crate::signer::Signer;
use crate::source::{CredentialSource, Expiring};
use crate::transport::{HttpResponse, StreamedRequest, Transport};
use crate::upload::S3Upload;
#[cfg(feature = "ureq")]
use crate::ureq_transport::UreqTransport;

mod root;
mod stream;

use root::Root;
use stream::{Ahead, S3Stream};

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
#[cfg(feature = "ureq")]
pub struct S3Store<T: Transport = UreqTransport> {
    pub(crate) inner: Arc<Inner<T>>,
}

/// A replica on an S3-compatible bucket.
#[cfg(not(feature = "ureq"))]
pub struct S3Store<T: Transport> {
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
    transport: T,
    clock: Arc<dyn Clock>,
    pub(crate) part_size: PartSize,
    pub(crate) concurrency: NonZeroUsize,
    /// Bytes of a part one tally covers and one second read asks for (`again.rs`).
    pub(crate) cell: u64,
    /// Where keys start; a bare bucket's layout is settled by the first request (`root.rs`).
    root: Mutex<Root>,
    deadline: Duration,
    stats: Mutex<ListStats>,
    writes: Mutex<WriteStats>,
    pub(crate) orphans: Orphans,
    /// Where uploads send their parts (`lanes.rs`).
    pub(crate) lanes: Arc<dyn Lanes>,
    /// Parts started by any upload of this store that have not ended, and what wakes the
    /// boot sweep when one does (`orphans.rs`).
    pub(crate) parts: lanes::Mutex<usize>,
    part_ended: lanes::Condvar,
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

#[cfg(feature = "ureq")]
impl S3Store<UreqTransport> {
    /// A store that talks to the configured endpoint over HTTP(S), signing
    /// with the wall clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn new(config: S3Config, credentials: S3Credentials) -> Result<Self, ConfigError> {
        let transport = UreqTransport::new(config.deadline())?;
        Self::over(config, credentials, transport)
    }

    /// A store over HTTP(S) that signs with what a credential chain resolved, fetching
    /// them again before they expire.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn resolved(config: S3Config, resolved: &crate::Resolved) -> Result<Self, ConfigError> {
        let transport = UreqTransport::new(config.deadline())?;
        Self::refreshing(
            config,
            resolved.expiring(),
            resolved.refresh(),
            transport,
            SystemClock,
        )
    }
}

#[cfg(feature = "ureq")]
impl S3Store<UreqTransport> {
    /// A store over HTTP(S) whose credentials are not in hand yet: the chain is resolved on the
    /// first request, and again by each request until it answers, as Go's SDK fetches
    /// credentials lazily per request. A request made while the chain fails fails as any
    /// failed fetch does, `Transient` when waiting may fix it and `Denied(Credentials)`
    /// otherwise, so the replica's health reports it and the engine retries. Once the chain
    /// answers, the store signs with what it gave and fetches again before it expires.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn deferred(config: S3Config, chain: crate::CredentialChain) -> Result<Self, ConfigError> {
        let transport = UreqTransport::new(config.deadline())?;
        Self::deferred_over(config, chain, transport, SystemClock)
    }
}

impl<T: Transport> S3Store<T> {
    /// [`S3Store::deferred`] over any transport and clock.
    ///
    /// # Errors
    /// [`ConfigError`] when the endpoint cannot address the bucket.
    pub fn deferred_over(
        config: S3Config,
        chain: crate::CredentialChain,
        transport: T,
        clock: impl Clock + 'static,
    ) -> Result<Self, ConfigError> {
        // Never signed with: it expired at the epoch, so the first request fetches.
        let placeholder = Expiring::until(
            S3Credentials::new(String::new(), crate::SecretString::new(String::new())),
            Timestamp::from_unix_millis(0),
        );
        Self::refreshing(
            config,
            placeholder,
            Some(Arc::new(crate::chain::Deferred(chain))),
            transport,
            clock,
        )
    }

    /// A store over `transport` (for example a
    /// [`ReqwestTransport`](crate::ReqwestTransport) under the `reqwest`
    /// feature), signing with the wall clock.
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
        let signer = Signer::new(&config, current, source)?;
        let lanes = transport.lanes(config.concurrency());
        Ok(Self {
            inner: Arc::new(Inner {
                signer,
                transport,
                lanes,
                parts: lanes::Mutex::new(0),
                part_ended: lanes::Condvar::new(),
                clock: Arc::new(clock),
                part_size: config.part_size(),
                concurrency: config.concurrency(),
                cell: config.cell(),
                root: Mutex::new(Root::new(config.prefix().clone())),
                deadline: config.deadline(),
                stats: Mutex::new(ListStats::default()),
                writes: Mutex::new(WriteStats::default()),
                orphans: Orphans::default(),
            }),
        })
    }

    /// Aborts the multipart uploads that were dropped or failed, oldest first, and
    /// returns how many are settled. The first failure stops
    /// the pass and keeps that upload and the rest listed.
    ///
    /// # Errors
    /// The error of the first abort that failed.
    pub fn abort_orphans(&self) -> Result<usize, StoreError> {
        self.inner.abort_orphans()
    }

    /// How many abandoned multipart uploads await an abort (at most 64).
    #[must_use]
    pub fn pending_orphans(&self) -> usize {
        self.inner.orphans.len()
    }

    /// Waits until every part this store started has ended, as the boot sweep does first. A
    /// dropped upload's id reaches the orphan list only when its last part lets go, and over a
    /// transport with threads that can be after the drop returns.
    #[cfg(any(test, feature = "testing"))]
    pub fn wait_for_parts(&self) {
        self.inner.parts_ended();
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
        self.inner.list(level, after, limit)
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.inner.read(key, offset, len)
    }

    /// One GET for the span, sent at once and read ahead of the caller on a thread of its own,
    /// so the spans of one file download side by side.
    fn read_span(&self, key: FileKey, start: u64, end: u64) -> Box<dyn ReadStream + '_> {
        Box::new(Ahead::spawn(Arc::clone(&self.inner), key, start, end))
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
        self.inner.created_at(file)
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len)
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
        // Best effort: a failed abort keeps its id listed for the next try.
        match self.inner.abort_orphans() {
            Ok(_) | Err(_) => {}
        }
        Ok(upload)
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys)
    }

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch()
    }

    fn batch_width(&self, kind: BatchKind) -> NonZeroUsize {
        self.inner.width(kind)
    }

    async fn list_many(
        &self,
        pages: &[ListAt],
        limit: PageLimit,
    ) -> Vec<Result<Listing, StoreError>> {
        self.inner.list_many(pages, limit)
    }

    async fn created_at_many(&self, files: &[FileInfo]) -> Vec<Result<CreatedAt, StoreError>> {
        self.inner.created_at_many(files)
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

/// A request that cannot be built is the caller's fault and cannot succeed on
/// retry, so it is a refusal; status 0 says no HTTP exchange happened.
fn request_error(op: StoreOp, err: RequestError) -> StoreError {
    match err {
        RequestError::ClockOutOfRange | RequestError::BadBatch { .. } => {
            StoreError::Refused { op, status: 0 }
        }
    }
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
    /// Counts a part handed to the lanes.
    pub(crate) fn part_started(&self) {
        let mut parts = lanes::lock(&self.parts);
        *parts = parts.saturating_add(1);
    }

    /// Counts a part that ended, however it did.
    pub(crate) fn part_ended(&self) {
        {
            let mut parts = lanes::lock(&self.parts);
            *parts = parts.saturating_sub(1);
        }
        self.part_ended.notify_all();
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

    /// Builds a request signed with the current time.
    pub(crate) fn request<R>(
        &self,
        op: StoreOp,
        build: impl FnOnce(&RequestBuilder, Timestamp) -> Result<R, RequestError>,
    ) -> Result<R, StoreError> {
        self.settle(op)?;
        let now = self.now();
        let builder = self.signer.builder(op, now)?;
        build(&builder, now).map_err(|err| request_error(op, err))
    }

    /// Builds a request signed with the current time and sends it, whatever the status.
    /// The clock is read in `request`, just before the send.
    pub(crate) fn call(
        &self,
        op: StoreOp,
        build: impl FnOnce(&RequestBuilder, Timestamp) -> Result<HttpRequest, RequestError>,
    ) -> Result<HttpResponse, StoreError> {
        let request = self.request(op, build)?;
        self.send(op, request)
    }

    /// Sends and returns whatever came back, whatever the status.
    pub(crate) fn send(
        &self,
        op: StoreOp,
        request: HttpRequest,
    ) -> Result<HttpResponse, StoreError> {
        self.transport
            .send(request)
            .map_err(|err| classify_transport(op, &err))
    }

    /// Waits `wait` before a part is sent again (`Transport::pause`).
    pub(crate) fn pause(&self, wait: Duration) {
        self.transport.pause(wait);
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

    /// Sends a batch with at most `limit` requests in flight; one result per
    /// request, in order, whatever each status.
    pub(crate) fn send_many(
        &self,
        op: StoreOp,
        limit: NonZeroUsize,
        requests: Vec<HttpRequest>,
    ) -> Vec<Result<HttpResponse, StoreError>> {
        self.transport
            .send_many(requests, limit)
            .into_iter()
            .map(|sent| sent.map_err(|err| classify_transport(op, &err)))
            .collect()
    }

    /// [`Self::send`] for a request whose body is read while it is sent.
    pub(crate) fn send_streamed(
        &self,
        op: StoreOp,
        request: StreamedRequest<'_>,
    ) -> Result<HttpResponse, StoreError> {
        self.transport
            .send_streamed(request)
            .map_err(|err| classify_transport(op, &err))
    }

    /// Waits until no part of any upload of this store is started and not ended: after it,
    /// with no upload alive, nothing of this store's is on the wire. Lanes with no thread
    /// run the parts on this one.
    pub(crate) fn parts_ended(&self) {
        loop {
            if *lanes::lock(&self.parts) == 0 {
                return;
            }
            if self.lanes.help() {
                continue;
            }
            let parts = lanes::lock(&self.parts);
            if *parts > 0 {
                drop(
                    self.part_ended
                        .wait(parts)
                        .unwrap_or_else(PoisonError::into_inner),
                );
            }
        }
    }

    /// [`Self::call`], and turns a failure status into its [`StoreError`].
    pub(crate) fn exec(
        &self,
        op: StoreOp,
        key: Option<&FileKey>,
        build: impl FnOnce(&RequestBuilder, Timestamp) -> Result<HttpRequest, RequestError>,
    ) -> Result<HttpResponse, StoreError> {
        let response = self.call(op, build)?;
        classify(op, key, None, &response)?;
        Ok(response)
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

    /// One request per item, sent as one batch. `build` makes an item's
    /// request and what judging its answer needs; `judge` turns each response
    /// into the item's result. An item whose request could not be built keeps
    /// that error and is not sent.
    pub(crate) fn batch<I, J, R>(
        &self,
        op: StoreOp,
        limit: NonZeroUsize,
        items: impl IntoIterator<Item = I>,
        mut build: impl FnMut(I) -> Result<(HttpRequest, J), StoreError>,
        judge: impl Fn(J, HttpResponse) -> Result<R, StoreError>,
    ) -> Vec<Result<R, StoreError>> {
        let mut requests = Vec::new();
        let mut contexts = Vec::new();
        for item in items {
            match build(item) {
                Ok((request, context)) => {
                    requests.push(request);
                    contexts.push(Ok(context));
                }
                Err(err) => contexts.push(Err(err)),
            }
        }
        let mut sent = self.send_many(op, limit, requests).into_iter();
        contexts
            .into_iter()
            .map(|context| {
                let context = context?;
                let response = sent.next().unwrap_or(Err(transient_other(op)))?;
                judge(context, response)
            })
            .collect()
    }

    fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        let op = StoreOp::Read;
        let response = self.call(op, |b, now| b.get_range(now, key, offset, len))?;
        Self::range_body(key, offset, len, response)
    }

    /// One HEAD: the created-at time the object carries, else the `LastModified` the
    /// listing gave for it, checked against the size the caller saw. An
    /// unparseable created-at time is `Corrupt { BadCreatedAt }` here, not at listing time (a listing cannot see metadata).
    fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        let result = self.head_created_at(file);
        self.tally_created_at(&result);
        result
    }

    fn head_created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        let op = StoreOp::Read;
        let key = file.key;
        let response = self.call(op, |b, now| b.head(now, &key))?;
        Self::judge_head(file, &response)
    }

    fn judge_head(file: &FileInfo, response: &HttpResponse) -> Result<CreatedAt, StoreError> {
        let op = StoreOp::Read;
        let key = file.key;
        classify(op, Some(&key), None, response)?;
        let head = parse_head(response).map_err(|err| err.into_store(op, Some(key)))?;
        let listed = match file.listed {
            ListedTime::Created(created_at) => created_at.at(),
            ListedTime::LastModified(at) => at,
        };
        created_at_from_head(op, &head, file.size, listed)
    }

    fn created_at_many(&self, files: &[FileInfo]) -> Vec<Result<CreatedAt, StoreError>> {
        let op = StoreOp::Read;
        let results = self.batch(
            op,
            self.width(BatchKind::ResolvedCreatedAt),
            files.iter(),
            |file| Ok((self.request(op, |b, now| b.head(now, &file.key))?, file)),
            |file, response| Self::judge_head(file, &response),
        );
        for result in &results {
            self.tally_created_at(result);
        }
        results
    }

    /// The first bytes and the created-at time from one ranged GET, which carries the
    /// object's metadata; a response without it costs one HEAD more.
    fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        let op = StoreOp::Read;
        let key = file.key;
        let response = self.call(op, |b, now| b.get_range(now, &key, 0, len))?;
        // The metadata is read before the body is taken out of the response, and judged after
        // the body's own errors.
        let carried = match response.status() {
            200 | 206 => Some(parse_created_at_header(&response)),
            _ => None,
        };
        let bytes = Self::range_body(&key, 0, len, response).inspect_err(|err| {
            if let StoreError::NotFound { .. } = err {
                self.tally_created_at(&Err(err.clone()));
            }
        })?;
        let carried = match carried {
            Some(header) => header.map_err(|err| err.into_store(op, Some(key)))?,
            None => None,
        };
        match carried {
            Some(at) => {
                let created_at = CreatedAt::metadata(at);
                self.tally_created_at(&Ok(created_at));
                Ok((bytes, created_at))
            }
            None => Ok((bytes, self.created_at(file)?)),
        }
    }

    /// A ranged GET's answer judged by its head: `None` past the end of the object, else
    /// whether it is the range asked for (a 206) rather than the whole object.
    pub(crate) fn range_head(
        key: &FileKey,
        offset: u64,
        response: &HttpResponse,
    ) -> Result<Option<bool>, StoreError> {
        let op = StoreOp::Read;
        if is_range_past_end(response) {
            return Ok(None);
        }
        classify(op, Some(key), None, response)?;
        let partial = response.status() == 206;
        // A 206 for another range would hand back the wrong bytes under the right key.
        if partial
            && response
                .header("content-range")
                .and_then(content_range_start)
                != Some(offset)
        {
            return Err(invalid_data(op));
        }
        Ok(Some(partial))
    }

    /// The bytes a ranged GET answered, taken out of the response, not copied: the body was
    /// sized to its length when it was read.
    fn range_body(
        key: &FileKey,
        offset: u64,
        len: ReadLen,
        response: HttpResponse,
    ) -> Result<Vec<u8>, StoreError> {
        let Some(partial) = Self::range_head(key, offset, &response)? else {
            return Ok(Vec::new());
        };
        let mut body = response.into_body();
        if !partial {
            // A server that ignored the Range header sent the whole object.
            let from = usize::try_from(offset).unwrap_or(usize::MAX);
            body.drain(..from.min(body.len()));
        }
        let want = usize::try_from(len.get()).unwrap_or(usize::MAX);
        if body.len() > want {
            body.truncate(want);
            body.shrink_to_fit();
        }
        Ok(body)
    }

    /// Deletes in batches of `MAX_DELETE_KEYS`, in key order, naming each key once.
    pub(crate) fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        let op = StoreOp::Delete;
        let mut sorted = keys.to_vec();
        sorted.sort();
        sorted.dedup();
        let start = self.now();
        for batch in sorted.chunks(MAX_DELETE_KEYS) {
            self.within_budget(op, start)?;
            let response = self.exec(op, None, |b, now| b.delete_objects(now, batch))?;
            // A key that is already gone is not a failure; anything else is.
            let failed =
                parse_delete_failure_codes(&response).map_err(|err| err.into_store(op, None))?;
            classify_delete_failures(op, &failed)?;
        }
        Ok(())
    }
}
