//! What minio.rs and tigris.rs share: a store over a real server, raw signed
//! requests for what the store never sends (signed by the store's own
//! `RequestBuilder::raw`, behind the `testing` feature), a redacting dump, and the case
//! bodies that hold on every provider. Each including file declares it with
//! `#[cfg(test)] #[path = "common/real.rs"] mod real;`.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use lsr_core::WriteMode;
use lsr_core::conformance::{Failure, Harness, block_on};
use lsr_core::{
    Again, BoxFuture, Class, Clock, CorruptCause, FileKey, Level, ObjectStore, PageLimit, ReadLen,
    Reread, StoreError, StoreOp, Upload, classify as classify_error,
};
use lsr_ltx::{Timestamp, Txid, TxidRange};
use lsr_store_s3::{
    BucketName, Endpoint, HttpRequest, HttpResponse, Prefix, Region, RequestBuilder,
    ReqwestTransport, S3Code, S3Config, S3Credentials, S3Store, SecretString, StreamedRequest,
    Task, Transport, TransportError, UploadId, classify, level_prefix, object_key,
};

pub const CREATED_AT_HEADER: &str = "x-amz-meta-litestream-timestamp";
pub const PART: usize = 5 * 1024 * 1024;

/// Tigris starts a multipart upload at 16 MiB, so a 5 MiB body there is one PUT and proves nothing.
pub const TIGRIS_PART: usize = 16 * 1024 * 1024;

/// The body size at which this provider's store goes multipart.
pub fn part(h: &RealHarness) -> usize {
    if h.server.name == "tigris" {
        TIGRIS_PART
    } else {
        PART
    }
}

/// The store's own wall clock: these suites sign against a real server's clock.
pub use lsr_store_s3::SystemClock as WallClock;

/// One server and its throwaway credentials. No Debug: the secret must not print.
#[derive(Clone)]
pub struct Server {
    pub name: &'static str,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access: String,
    pub secret: String,
    /// Every test prefix sits under this one (the Tigris run's own prefix).
    pub root: Option<String>,
}

/// Removes what must never reach a log or a document: the key pair, signatures,
/// credentials in a URL and Authorization headers.
pub fn redact(server: &Server, text: &str) -> String {
    let mut out = text.to_owned();
    for secret in [&server.access, &server.secret] {
        if !secret.is_empty() {
            out = out.replace(secret.as_str(), "<redacted>");
        }
    }
    for marker in [
        "X-Amz-Signature=",
        "X-Amz-Credential=",
        "X-Amz-Security-Token=",
        "Authorization:",
    ] {
        let mut pieces = out.split(marker);
        let mut kept = pieces.next().unwrap_or("").to_owned();
        for piece in pieces {
            kept.push_str(marker);
            kept.push_str("<redacted>");
            let end = piece
                .find(['&', '"', '\n', ' ', '<'])
                .unwrap_or(piece.len());
            kept.push_str(piece.split_at(end).1);
        }
        out = kept;
    }
    out
}

/// A response to a raw request.
pub struct Raw {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Raw {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(have, _)| have.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The text between <tag> and </tag>, first occurrence.
    pub fn tag(&self, tag: &str) -> Option<String> {
        let text = self.text();
        let after = text.split_once(&format!("<{tag}>"))?.1;
        Some(after.split_once(&format!("</{tag}>"))?.0.to_owned())
    }
}

/// What the store sent and saw, by kind.
#[derive(Default)]
pub struct Counts {
    pub lists: AtomicU64,
    pub heads: AtomicU64,
    pub requests: AtomicU64,
    /// Uploads started again after a retryable answer, as the engine would.
    pub retried: AtomicU64,
    pub header_names: Mutex<BTreeSet<String>>,
    pub statuses: Mutex<BTreeSet<u16>>,
}

pub struct Counting {
    inner: Box<dyn Transport>,
    counts: Arc<Counts>,
}

impl Counting {
    pub fn new(inner: Box<dyn Transport>, counts: Arc<Counts>) -> Self {
        Self { inner, counts }
    }
}

/// The runtime the real clients run on. A test polls the store from its own thread with a
/// blocking `block_on`; these workers drive the sockets and the timers meanwhile, and run the
/// parts of uploads.
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    })
}

/// A future polled inside [`runtime`]'s context, as the client needs.
struct Entered<'a, T>(BoxFuture<'a, T>);

impl<T> Future for Entered<'_, T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let _entered = runtime().enter();
        self.0.as_mut().poll(cx)
    }
}

/// A body read inside [`runtime`]'s context.
struct EnteredBody(Box<dyn lsr_store_s3::Body>);

impl lsr_store_s3::Body for EnteredBody {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(Entered(self.0.read(buf)))
    }
}

/// The shipped client on [`runtime`], for a test that drives the store without one.
pub struct OnRuntime(ReqwestTransport);

impl OnRuntime {
    pub fn new(deadline: std::time::Duration) -> Self {
        Self(ReqwestTransport::new(deadline).expect("a TLS provider"))
    }
}

impl Transport for OnRuntime {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(Entered(self.0.send(request)))
    }

    fn send_streamed<'a>(
        &'a self,
        request: StreamedRequest<'a>,
    ) -> BoxFuture<'a, Result<HttpResponse, TransportError>> {
        Box::pin(Entered(self.0.send_streamed(request)))
    }

    fn open(
        &self,
        request: HttpRequest,
    ) -> BoxFuture<'_, Result<lsr_store_s3::Opened, TransportError>> {
        Box::pin(Entered(Box::pin(async move {
            let (response, body) = self.0.open(request).await?;
            let body: Box<dyn lsr_store_s3::Body> = Box::new(EnteredBody(body));
            Ok((response, body))
        })))
    }

    fn pause(&self, wait: std::time::Duration) -> BoxFuture<'_, ()> {
        Box::pin(Entered(self.0.pause(wait)))
    }

    fn spawn(&self, task: Task) {
        drop(runtime().spawn(task));
    }
}

/// The store's client.
fn store_transport(deadline: std::time::Duration) -> Box<dyn Transport> {
    Box::new(OnRuntime::new(deadline))
}

impl Transport for Counting {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        let is_list = request
            .url()
            .query()
            .is_some_and(|q| q.contains("list-type=2"));
        if is_list {
            self.counts.lists.fetch_add(1, Ordering::Relaxed);
        } else if request.method() == lsr_store_s3::Method::Head {
            self.counts.heads.fetch_add(1, Ordering::Relaxed);
        }
        self.counts.requests.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let response = self.inner.send(request).await?;
            self.counts.note(&response);
            Ok(response)
        })
    }

    /// A body read while it is sent goes to the client as it is, so the real server is sent
    /// it the way the shipped store sends it; the request is counted.
    fn send_streamed<'a>(
        &'a self,
        request: StreamedRequest<'a>,
    ) -> BoxFuture<'a, Result<HttpResponse, TransportError>> {
        self.counts.requests.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let response = self.inner.send_streamed(request).await?;
            self.counts.note(&response);
            Ok(response)
        })
    }

    fn pause(&self, wait: std::time::Duration) -> BoxFuture<'_, ()> {
        self.inner.pause(wait)
    }

    /// Parts go out on the client's runtime, as the shipped store sends them.
    fn spawn(&self, task: Task) {
        self.inner.spawn(task);
    }
}

impl Counts {
    fn note(&self, response: &HttpResponse) {
        self.statuses.lock().unwrap().insert(response.status());
    }

    fn note_raw(&self, raw: &Raw) {
        self.statuses.lock().unwrap().insert(raw.status);
        let mut names = self.header_names.lock().unwrap();
        for (name, _) in &raw.headers {
            names.insert(name.to_ascii_lowercase());
        }
    }
}

pub struct RealHarness {
    pub store: S3Store<Counting>,
    pub counts: Arc<Counts>,
    pub server: Server,
    pub config: S3Config,
    pub prefix: Prefix,
}

#[expect(
    clippy::disallowed_methods,
    reason = "a run prefix unique across runs against a real bucket"
)]
fn unique_prefix(server: &Server) -> Prefix {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let leaf = format!(
        "t{nanos}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let text = match &server.root {
        Some(root) => format!("{root}/{leaf}"),
        None => leaf,
    };
    Prefix::new(&text).unwrap()
}

impl Drop for RealHarness {
    fn drop(&mut self) {
        let statuses = self.counts.statuses.lock().unwrap().clone();
        eprintln!(
            "{}-requests: total={} lists={} heads={} retried={} statuses={statuses:?}",
            self.server.name,
            self.counts.requests.load(Ordering::Relaxed),
            self.counts.lists.load(Ordering::Relaxed),
            self.counts.heads.load(Ordering::Relaxed),
            self.counts.retried.load(Ordering::Relaxed),
        );
    }
}

impl RealHarness {
    pub fn connect(server: &Server) -> Self {
        Self::connect_at(server, unique_prefix(server))
    }

    /// A store over a bucket of its own, used whole: no path inside it.
    pub fn connect_bare(server: &Server) -> Self {
        let mut server = server.clone();
        // A fresh prefix's name, which is a bucket name too.
        server.bucket = unique_prefix(&server).as_str().to_owned();
        let bare = Self::connect_at(&server, Prefix::new("").unwrap());
        let made = bare.raw("PUT", None, &[], &[], b"");
        assert_eq!(made.status, 200, "{}", bare.dump(&made));
        bare
    }

    fn connect_at(server: &Server, prefix: Prefix) -> Self {
        let config = S3Config::new(
            Endpoint::new(&server.endpoint).unwrap(),
            BucketName::new(&server.bucket).unwrap(),
            prefix.clone(),
        )
        .with_region(Region::new(&server.region).unwrap());
        let counts = Arc::new(Counts::default());
        let transport = Counting::new(store_transport(config.deadline()), Arc::clone(&counts));
        let store = S3Store::with_transport(
            config.clone(),
            self_credentials(server),
            transport,
            WallClock,
        )
        .unwrap();
        Self {
            store,
            counts,
            server: server.clone(),
            config,
            prefix,
        }
    }

    /// A store over the same bucket and prefix that remembers nothing: the next process.
    pub fn next_process(&self) -> S3Store<Counting> {
        let transport = Counting::new(
            store_transport(self.config.deadline()),
            Arc::new(Counts::default()),
        );
        S3Store::with_transport(
            self.config.clone(),
            self_credentials(&self.server),
            transport,
            WallClock,
        )
        .unwrap()
    }

    pub fn builder(&self) -> RequestBuilder {
        RequestBuilder::new(&self.config, &self_credentials(&self.server)).unwrap()
    }

    /// A request built by the store's builder, sent through a plain client, counted.
    pub fn send(&self, request: impl Into<HttpRequest>) -> HttpResponse {
        let request = request.into();
        let transport = Counting::new(
            store_transport(self.config.deadline()),
            Arc::clone(&self.counts),
        );
        block_on(transport.send(request)).unwrap()
    }

    /// A signed request the builder cannot make: any method, query, headers, body, signed
    /// by the store's own raw builder (`RequestBuilder::raw`) and sent through a plain client.
    /// `object` is a full key; None addresses the bucket.
    pub fn raw(
        &self,
        method: &str,
        object: Option<&str>,
        query: &[(&str, &str)],
        headers: &[(&'static str, &str)],
        body: &[u8],
    ) -> Raw {
        let verb = match method {
            "GET" => lsr_store_s3::Method::Get,
            "HEAD" => lsr_store_s3::Method::Head,
            "PUT" => lsr_store_s3::Method::Put,
            "POST" => lsr_store_s3::Method::Post,
            "DELETE" => lsr_store_s3::Method::Delete,
            other => panic!("method {other}"),
        };
        let headers = headers.iter().map(|(n, v)| (*n, (*v).to_owned())).collect();
        let request = self
            .builder()
            .raw(WallClock.now(), verb, object, query, headers, body.to_vec())
            .unwrap();
        let response = block_on(store_transport(self.config.deadline()).send(request))
            .unwrap_or_else(|err| {
                panic!(
                    "{method} failed: {}",
                    redact(&self.server, &err.to_string())
                )
            });
        let raw = Raw {
            status: response.status(),
            headers: response.headers().to_vec(),
            body: response.body().to_vec(),
        };
        self.counts.requests.fetch_add(1, Ordering::Relaxed);
        self.counts.note_raw(&raw);
        raw
    }

    /// A PUT that bypasses the store: any key, any headers.
    pub fn raw_put(&self, object: &str, body: &[u8], headers: &[(&'static str, &str)]) {
        let raw = self.raw("PUT", Some(object), &[], headers, body);
        assert_eq!(raw.status, 200, "{}", self.dump(&raw));
    }

    /// Status, error code, the interesting headers and the start of the body, redacted.
    pub fn dump(&self, raw: &Raw) -> String {
        let mut text = format!("status={}", raw.status);
        if let Some(code) = raw.tag("Code") {
            text.push_str(&format!(" code={code}"));
        }
        for name in [
            "etag",
            "content-length",
            "content-range",
            "last-modified",
            "date",
            "retry-after",
            "server",
            "x-amz-request-id",
            "x-amz-version-id",
            "x-amz-meta-litestream-timestamp",
            "x-tigris-consistent",
            "x-tigris-region",
            "x-amz-checksum-sha256",
            "x-amz-storage-class",
        ] {
            if let Some(value) = raw.header(name) {
                text.push_str(&format!(" {name}={value}"));
            }
        }
        let body: String = raw.text().chars().take(400).collect();
        if !body.is_empty() && raw.status >= 300 {
            text.push_str(&format!(" body={body}"));
        }
        redact(&self.server, &text)
    }

    pub fn key(&self, level: u8, min: u64, max: u64) -> FileKey {
        let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
        FileKey::new(Level::new(level).unwrap(), range)
    }

    pub fn object(&self, key: &FileKey) -> String {
        object_key(&self.prefix, key)
    }

    /// Runs one whole upload, again from its start on a retryable answer (a 5xx or a throttle: R2
    /// answers a plain 500 now and then), as the engine would. A provider check judges the
    /// answers it is about, not whether one request in thousands failed; `retried` counts them.
    fn upload_with_retry(&self, mut attempt: impl FnMut() -> Result<(), StoreError>) {
        const ATTEMPTS: u8 = 5;
        for _ in 0..ATTEMPTS {
            match attempt() {
                Ok(()) => return,
                Err(err) if matches!(classify_error(&err), Class::Retry | Class::RetryAfter(_)) => {
                    self.counts.retried.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => panic!("upload: {err}"),
            }
        }
        panic!("upload stayed retryable for {ATTEMPTS} attempts");
    }

    pub fn put(&self, key: &FileKey, created_at: Timestamp, bytes: &[u8]) {
        self.upload_with_retry(|| {
            block_on(async {
                let mut upload = self
                    .store
                    .begin_upload(key, created_at, WriteMode::Replace)
                    .await?;
                upload.write(bytes).await?;
                upload.commit().await.map(drop)
            })
        });
    }

    pub fn list_all(&self, level: u8, limit: u16) -> lsr_core::Listing {
        let level = Level::new(level).unwrap();
        block_on(self.store.list(level, None, PageLimit::new(limit).unwrap())).unwrap()
    }

    pub fn write_all(&self, key: &FileKey, created_at: Timestamp, bytes: &[u8], chunk: usize) {
        self.upload_with_retry(|| {
            block_on(async {
                let mut upload = self
                    .store
                    .begin_upload(key, created_at, WriteMode::Replace)
                    .await?;
                for piece in bytes.chunks(chunk) {
                    upload.write(piece).await?;
                }
                upload.commit().await.map(drop)
            })
        });
    }

    pub fn read_back(&self, key: &FileKey, len: usize) -> Vec<u8> {
        let mut out = Vec::new();
        while out.len() < len {
            let want = u32::try_from(len.saturating_sub(out.len()).min(1 << 20)).unwrap();
            let offset = u64::try_from(out.len()).unwrap();
            let chunk =
                block_on(self.store.read(key, offset, ReadLen::new(want).unwrap())).unwrap();
            assert!(!chunk.is_empty(), "short read at {offset}");
            out.extend_from_slice(&chunk);
        }
        out
    }

    /// ListMultipartUploads under this test's prefix, which no store call makes.
    /// MinIO ignores the prefix parameter, so the count keeps only this test's keys.
    pub fn open_uploads(&self) -> usize {
        let raw = self.raw("GET", None, &[("uploads", "")], &[], b"");
        assert_eq!(raw.status, 200, "{}", self.dump(&raw));
        let mine = format!("<Key>{}/", self.prefix.as_str());
        raw.text().matches(mine.as_str()).count()
    }
}

fn self_credentials(server: &Server) -> S3Credentials {
    S3Credentials::new(
        server.access.clone(),
        SecretString::new(server.secret.clone()),
    )
}

impl Harness for RealHarness {
    type Store = S3Store<Counting>;

    fn store(&self) -> &Self::Store {
        &self.store
    }

    fn plant_unrecognized(&self, level: Level, name: &str) -> Result<(), Failure> {
        let object = format!("{}{name}", level_prefix(&self.prefix, level));
        self.raw_put(&object, b"stray", &[]);
        Ok(())
    }
}

pub fn at(text: &str) -> Timestamp {
    Timestamp::parse_rfc3339(text).unwrap()
}

pub fn body(len: usize) -> Vec<u8> {
    (0..=250).cycle().take(len).collect()
}

/// The conformance case names core's suite lists, to check a provider's list against.
pub fn conformance_names_in_core() -> Vec<&'static str> {
    let source = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../core/src/conformance.rs"
    ));
    let listed = source
        .split("@each $make:expr")
        .next()
        .and_then(|head| head.rsplit("conformance_suite!(@each $make;").next())
        .unwrap();
    let mut names: Vec<&str> = listed
        .split(|c: char| c == ',' || c.is_whitespace() || c == ')' || c == ';')
        .filter(|word| !word.is_empty() && word.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
        .collect();
    names.sort_unstable();
    names
}

// The cases below hold on every provider; each provider's file runs them.

pub fn created_at_survives_round_trip(h: &RealHarness) {
    let resolved = [
        Timestamp::from_unix_millis(0),
        Timestamp::from_unix_millis(1),
        at("2024-02-29T12:34:56.789Z"),
        at("9999-12-31T23:59:59.999Z"),
    ];
    for (n, created_at) in (1_u64..).zip(resolved.iter()) {
        h.put(&h.key(0, n, n), *created_at, b"x");
    }
    let listing = h.list_all(0, 10);
    let got: Vec<Timestamp> = listing
        .files
        .iter()
        .map(|f| block_on(h.store.created_at(f)).unwrap().at())
        .collect();
    assert_eq!(got, resolved);
}

pub fn go_created_at_parses(h: &RealHarness) {
    let key = h.key(0, 5, 5);
    h.raw_put(
        &h.object(&key),
        b"go wrote this",
        &[(CREATED_AT_HEADER, "2025-01-02T03:04:05.123456789Z")],
    );
    let listing = h.list_all(0, 10);
    let resolved: Vec<Timestamp> = listing
        .files
        .iter()
        .map(|f| block_on(h.store.created_at(f)).unwrap().at())
        .collect();
    assert_eq!(resolved, [at("2025-01-02T03:04:05.123Z")]);
    assert_eq!(h.store.created_at_stats().from_metadata, 1);
}

pub fn object_without_metadata_falls_back(h: &RealHarness) {
    let key = h.key(0, 7, 7);
    h.raw_put(&h.object(&key), b"no created-at time", &[]);
    let listing = h.list_all(0, 10);
    let [file] = listing.files.as_slice() else {
        panic!("one file expected, got {listing:?}");
    };
    let now = WallClock.now().unix_millis();
    let recorded = block_on(h.store.created_at(file))
        .unwrap()
        .at()
        .unix_millis();
    assert!(now.abs_diff(recorded) < 600_000);
    let stats = h.store.created_at_stats();
    assert_eq!((stats.from_metadata, stats.fell_back), (0, 1));
}

pub fn unparseable_created_at_fails_the_reader_not_the_listing(h: &RealHarness) {
    let key = h.key(0, 9, 9);
    h.raw_put(&h.object(&key), b"bad", &[(CREATED_AT_HEADER, "yesterday")]);
    let listing = h.list_all(0, 10);
    let [file] = listing.files.as_slice() else {
        panic!("the listing keeps the file: {listing:?}");
    };
    assert_eq!(
        block_on(h.store.created_at(file)),
        Err(StoreError::Corrupt {
            key: Some(key),
            cause: CorruptCause::BadCreatedAt
        })
    );
}

/// Objects over one page: a listing page of 1000 sends no HEAD.
pub const PAGED_OBJECTS: u64 = 1100;

pub fn listing_makes_no_head_requests(h: &RealHarness) {
    for n in 1..=PAGED_OBJECTS {
        h.put(&h.key(0, n, n), Timestamp::from_unix_millis(1), b"x");
    }
    h.counts.lists.store(0, Ordering::Relaxed);
    h.counts.heads.store(0, Ordering::Relaxed);
    let page = h.list_all(0, 1000);
    assert_eq!(page.files.len(), 1000);
    assert!(page.next.is_some());
    assert!(h.counts.lists.load(Ordering::Relaxed) <= 2);
    assert_eq!(h.counts.heads.load(Ordering::Relaxed), 0);
}

/// The bytes an upload is written from, given back only when they are what was seen when
/// they were first handed over: the engine's source in miniature.
#[derive(Clone)]
struct Handed(Arc<Vec<u8>>);

impl Reread for Handed {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Again>, StoreError>> {
        let reader: Box<dyn Again> = Box::new(self.clone());
        Box::pin(std::future::ready(Ok(reader)))
    }
}

impl Again for Handed {
    fn read<'a>(
        &'a mut self,
        offset: u64,
        was: &'a lsr_core::Seen,
    ) -> BoxFuture<'a, Result<Vec<u8>, StoreError>> {
        let start = usize::try_from(offset).unwrap();
        let end = start.saturating_add(usize::try_from(was.len()).unwrap());
        let bytes = self.0.get(start..end).map(<[u8]>::to_vec);
        Box::pin(async move {
            let bytes = bytes.unwrap_or_default();
            if lsr_core::Seen::of(&bytes) == *was {
                Ok(bytes)
            } else {
                Err(StoreError::Transient {
                    op: StoreOp::Read,
                    kind: std::io::ErrorKind::InvalidData,
                })
            }
        })
    }
}

/// An upload written from a source it reads again: the client sends each part's body as it
/// reads it back, under the length and digest of the first read, and the server takes them
/// (a multipart object and one below a part).
pub fn an_upload_from_a_source_round_trips(h: &RealHarness) {
    for (n, len) in [(1, part(h).saturating_mul(5) / 2), (2, 100_000)] {
        let key = h.key(0, n, n);
        let bytes = body(len);
        let source = Handed(Arc::new(bytes.clone()));
        h.upload_with_retry(|| {
            block_on(async {
                let created_at = at("2024-05-01T12:00:00.123Z");
                let mut upload = h
                    .store
                    .begin_upload(&key, created_at, WriteMode::Replace)
                    .await?;
                for piece in bytes.chunks(1_500_003) {
                    upload.write_from(piece, &source).await?;
                }
                upload.commit().await.map(drop)
            })
        });
        assert!(h.read_back(&key, len) == bytes, "{len} bytes");
    }
    assert_eq!(h.open_uploads(), 0);
    assert_eq!(h.store.pending_orphans(), 0);
}

pub fn multipart_round_trip(h: &RealHarness) {
    let key = h.key(0, 1, 1);
    let len = part(h).saturating_mul(5) / 2;
    let bytes = body(len);
    h.write_all(&key, at("2024-05-01T12:00:00.123Z"), &bytes, 1_500_003);
    assert!(h.read_back(&key, len) == bytes);
    let listed = h.list_all(0, 10);
    let [file] = listed.files.as_slice() else {
        panic!("one file expected: {listed:?}");
    };
    assert_eq!(file.size, u64::try_from(len).unwrap());
    assert_eq!(
        block_on(h.store.created_at(file)).unwrap().at(),
        at("2024-05-01T12:00:00.123Z")
    );
    assert_eq!(h.open_uploads(), 0);
    assert_eq!(h.store.pending_orphans(), 0);
}

/// Rounds of the consistency probe: `LSR_PROBE_ROUNDS`, else 20 (a nightly
/// run sets more; each round is about six requests).
fn probe_rounds() -> u64 {
    std::env::var("LSR_PROBE_ROUNDS")
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(20)
}

/// How a second client saw one write or delete right after it returned.
#[derive(Default, Debug)]
struct Seen {
    rounds: u64,
    listed_late: u64,
    read_late: u64,
    delete_listed_late: u64,
    delete_read_late: u64,
}

/// The consistency probe: one client writes a key and then deletes it, and
/// a second client (its own connections) lists and reads right after each.
/// Every stale answer is counted and printed as an `OBS consistency` table;
/// nothing is asserted about the provider beyond the rounds running, since
/// the table is the measurement.
pub fn consistency_probe(h: &RealHarness) {
    let reader = h.next_process();
    let one = ReadLen::new(1).unwrap();
    let mut seen = Seen::default();
    for n in 1..=probe_rounds() {
        let key = h.key(0, n, n);
        h.write_all(&key, Timestamp::from_unix_millis(1), b"x", 64);
        let after = n.checked_sub(1).and_then(Txid::new).map(TxidRange::single);
        let listed = |store: &S3Store<Counting>| {
            block_on(store.list(Level::ZERO, after, PageLimit::ONE))
                .unwrap()
                .files
                .iter()
                .any(|f| f.key == key)
        };
        let readable = |store: &S3Store<Counting>| match block_on(store.read(&key, 0, one)) {
            Ok(_) => true,
            Err(StoreError::NotFound { .. }) => false,
            Err(err) => panic!("probe read: {err}"),
        };
        seen.listed_late = seen.listed_late.saturating_add(u64::from(!listed(&reader)));
        seen.read_late = seen.read_late.saturating_add(u64::from(!readable(&reader)));
        block_on(h.store.delete(&[key])).unwrap();
        seen.delete_listed_late = seen
            .delete_listed_late
            .saturating_add(u64::from(listed(&reader)));
        seen.delete_read_late = seen
            .delete_read_late
            .saturating_add(u64::from(readable(&reader)));
        seen.rounds = n;
    }
    eprintln!(
        "OBS consistency | provider | rounds | write not listed | write not read | delete still listed | delete still read |"
    );
    eprintln!(
        "OBS consistency | {} | {} | {} | {} | {} | {} |",
        h.server.name,
        seen.rounds,
        seen.listed_late,
        seen.read_late,
        seen.delete_listed_late,
        seen.delete_read_late
    );
    assert_eq!(seen.rounds, probe_rounds(), "every round ran");
}

/// A create-only multipart upload into a taken key: the server refuses the
/// complete (`If-None-Match: *` is checked there), the object stays, and the
/// refused upload is left open for the orphan list to abort.
pub fn create_only_multipart_into_a_taken_key_is_refused(h: &RealHarness) {
    let key = h.key(0, 1, 1);
    h.write_all(&key, Timestamp::from_unix_millis(1), b"first", 64);
    let len = part(h).saturating_mul(2);
    let err = block_on(async {
        let mut upload = h
            .store
            .begin_upload(&key, Timestamp::from_unix_millis(2), WriteMode::New)
            .await
            .unwrap();
        for piece in body(len).chunks(part(h)) {
            upload.write(piece).await.unwrap();
        }
        upload.commit().await.unwrap_err()
    });
    assert_eq!(err, StoreError::AlreadyExists { key });
    assert_eq!(h.read_back(&key, 5), b"first");
    assert_eq!(h.store.write_stats().refused_taken, 1);
    assert_eq!(block_on(h.store.abort_orphans()).unwrap(), 1);
    assert_eq!(h.open_uploads(), 0);
}

pub fn part_size_boundary(h: &RealHarness) {
    for (n, len) in [
        (1, part(h)),
        (2, part(h).saturating_sub(1)),
        (3, part(h).saturating_add(1)),
        (4, part(h).saturating_mul(2)),
    ] {
        let key = h.key(0, n, n);
        let bytes = body(len);
        h.write_all(&key, Timestamp::from_unix_millis(9), &bytes, part(h));
        assert!(h.read_back(&key, len) == bytes, "length {len}");
    }
    assert_eq!(h.open_uploads(), 0);
}

pub fn dropped_multipart_is_invisible_then_aborted(h: &RealHarness) {
    block_on(async {
        let mut upload = h
            .store
            .begin_upload(
                &h.key(0, 1, 1),
                Timestamp::from_unix_millis(9),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        upload.write(&body(part(h))).await.unwrap();
    });
    assert!(h.list_all(0, 10).files.is_empty());
    assert_eq!(h.open_uploads(), 1);
    // The part the write started may still be on a sender thread; the id is orphaned when it
    // lets go.
    block_on(h.store.wait_for_parts());
    assert_eq!(h.store.pending_orphans(), 1);
    assert_eq!(block_on(h.store.abort_orphans()).unwrap(), 1);
    assert_eq!(h.open_uploads(), 0);
}

/// A process killed mid-upload takes its ids with it; the next process's boot finds the
/// upload in the bucket's listing and aborts it.
/// The upload is begun as the engine begins a level-0 file (create-only, its length known) and
/// has three parts on the wire when the process dies. On Tigris this is the evidence that the
/// sweep sees such uploads: a drill's `aws s3api list-multipart-uploads`, which sends no
/// `X-Tigris-Consistent`, never listed one (docs/limitations.md).
pub fn a_killed_process_s_upload_is_aborted_at_the_next_boot(h: &RealHarness) {
    let part = part(h);
    let parts = 3_u64;
    block_on(async {
        let mut upload = h
            .store
            .begin_sized_upload(
                &h.key(0, 1, 1),
                Timestamp::from_unix_millis(9),
                WriteMode::New,
                Some(u64::try_from(part).unwrap().saturating_mul(parts)),
            )
            .await
            .unwrap();
        for _ in 0..parts {
            upload.write(&body(part)).await.unwrap();
        }
        // Dropped: its id lands in this process's memory only, which a kill loses.
        drop(upload);
    });
    assert_eq!(h.open_uploads(), 1);
    let next = h.next_process();
    assert_eq!(block_on(next.remove_scratch()), Ok(1));
    assert_eq!(h.open_uploads(), 0);
}

pub fn abort_leaves_nothing(h: &RealHarness) {
    block_on(async {
        let mut upload = h
            .store
            .begin_upload(
                &h.key(0, 1, 1),
                Timestamp::from_unix_millis(9),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        upload.write(&body(part(h))).await.unwrap();
        upload.abort().await.unwrap();
    });
    assert_eq!(h.open_uploads(), 0);
    assert!(h.list_all(0, 10).files.is_empty());
}

/// S3 answers 404 NoSuchUpload to an abort of an unknown upload and MinIO 204;
/// the store treats both as aborted.
pub fn abort_of_an_unknown_upload_is_not_a_failure(h: &RealHarness) {
    let key = h.key(0, 1, 1);
    let request = h
        .builder()
        .abort_multipart(
            WallClock.now(),
            &key,
            &UploadId::new("no-such-id".to_owned()),
        )
        .unwrap();
    let response = h.send(request);
    let no_such = response.status() == 404
        && S3Code::from_body(response.body()) == Some(S3Code::NoSuchUpload);
    assert!(response.status() == 204 || no_such, "{}", response.status());
    if response.status() == 204 {
        assert_eq!(
            classify(StoreOp::Upload, Some(&key), None, &response),
            Ok(())
        );
    }
}

/// One test per conformance case. `$ignored` is a cfg predicate: `all()` ignores every
/// test (Tigris: only `just test-tigris` runs them), `any()` ignores none.
macro_rules! conformance_cases {
    ($connect:path, $ignored:meta; $($case:ident),+ $(,)?) => {
        pub const NAMES: &[&str] = &[$(stringify!($case)),+];
        $(
            #[test]
            #[cfg_attr($ignored, ignore = "needs a real server (just test-s3, just test-tigris)")]
            fn $case() {
                let Some(h) = $connect() else { return };
                lsr_core::conformance::block_on(lsr_core::conformance::$case(&h)).unwrap();
            }
        )+
    };
}

macro_rules! plain_cases {
    ($connect:path, $ignored:meta; $($case:ident),+ $(,)?) => {
        $(
            #[test]
            #[cfg_attr($ignored, ignore = "needs a real server (just test-s3, just test-tigris)")]
            fn $case() {
                let Some(h) = $connect() else { return };
                $crate::real::$case(&h);
            }
        )+
    };
}

/// Gives a provider's file one test per shared case and per conformance case.
macro_rules! shared_cases {
    ($connect:path, $ignored:meta) => {
        mod shared_cases {
            use super::*;

            $crate::real::conformance_cases!($connect, $ignored;
                list_empty_level,
                paging_at_every_limit,
                cursor_is_exclusive,
                levels_are_separate,
                unrecognized_names_are_skipped_and_counted,
                scratch_names_are_not_unrecognized,
                commit_error_may_leave_the_object_visible,
                abort_publishes_nothing,
                pending_and_dropped_uploads_are_invisible,
                read_spans_the_end,
                an_opened_object_reads_as_a_read_by_range,
                read_of_missing_key_is_not_found,
                delete_is_idempotent,
                two_uploads_to_one_key,
                a_new_upload_never_replaces,
                chunks_concatenate_and_created_at_survives,
                created_at_returns_the_committed_created_at,
                listed_created_at_is_exact_or_marked,
                created_at_of_a_vanished_file_is_not_found,
                created_at_of_an_overwritten_file_is_refused,
                read_with_created_at_agrees_with_read_and_created_at,
                read_stream_agrees_with_read,
                read_span_agrees_with_read,
                list_many_agrees_with_list,
                created_at_many_agrees_with_created_at,
            );

            /// A case added to core's suite and missing from the list above would
            /// silently not run on this provider.
            #[test]
            fn conformance_list_matches_core() {
                let mut ours: Vec<&str> = NAMES.to_vec();
                ours.sort_unstable();
                assert_eq!(ours, $crate::real::conformance_names_in_core());
            }

            $crate::real::plain_cases!($connect, $ignored;
                created_at_survives_round_trip,
                go_created_at_parses,
                object_without_metadata_falls_back,
                unparseable_created_at_fails_the_reader_not_the_listing,
                listing_makes_no_head_requests,
                multipart_round_trip,
                an_upload_from_a_source_round_trips,
                create_only_multipart_into_a_taken_key_is_refused,
                consistency_probe,
                part_size_boundary,
                dropped_multipart_is_invisible_then_aborted,
                a_killed_process_s_upload_is_aborted_at_the_next_boot,
                abort_leaves_nothing,
                abort_of_an_unknown_upload_is_not_a_failure,
            );
        }
    };
}
pub(crate) use {conformance_cases, plain_cases, shared_cases};
