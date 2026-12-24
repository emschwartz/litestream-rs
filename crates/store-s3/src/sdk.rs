//! The S3 requests themselves, built, signed and parsed by the AWS SDK for Rust
//! (`aws-sdk-s3`) and sent by the store's own [`Transport`].
//!
//! The store keeps what the SDK does not decide for it: what a status or code means
//! (`classify`), when a request is sent again (never here: the SDK's retries are off, and
//! only the requests of a multipart upload are repeated, `multipart.rs`), the bounds on a request (the
//! transport's, D235) and the replica's layout. The SDK is configured as Go's SDK is
//! (litestream#1607): checksums only where an operation requires one, so no
//! `x-amz-checksum-*` header and no aws-chunked body is ever sent; `Content-MD5` on a
//! DeleteObjects, which S3 requires and Go sends; no stalled-stream protection, no identity
//! cache, no S3 Express session.
//!
//! Integrity (D222): every request signs the SHA-256 of its body in `x-amz-content-sha256`.
//! An upload hands the signer the hash it already holds, as a precomputed payload hash
//! ([`Signed`]): taken over its buffer, or for a part written from its source over the
//! first read, so the SDK never reads a body to hash it and never signs one
//! `UNSIGNED-PAYLOAD`. Any other body is small and in memory, and the SDK hashes it as it
//! signs. The server checks the body it receives against that hash and refuses one changed
//! in flight with `XAmzContentSHA256Mismatch`.
//!
//! Every call's future is boxed where it is awaited (`.boxed()`): the SDK's futures run to
//! tens of kilobytes in a debug build, and held inline in the store's own futures they
//! overflowed the stack of a runtime worker thread.
//!
//! The connector ([`Wire`]) hands each request to the [`Transport`] as the store's own
//! [`HttpRequest`] and gives back what it answered. A GetObject is opened, so its body is
//! read as the caller reads it; an answer whose body ended before its declared length ends
//! the SDK's body in an error, so a body cut short is never taken as whole. A
//! [`TransportError`] travels inside the SDK's error and is read back out
//! ([`failure`]), so the store classifies it as before.

use std::fmt;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_credential_types::provider::{ProvideCredentials, future};
use aws_runtime::auth::PayloadSigningOverride;
use aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextMut;
use aws_sdk_s3::config::{
    AppName, BehaviorVersion, ConfigBag, IdentityCache, Intercept, Region,
    RequestChecksumCalculation, ResponseChecksumValidation, RuntimeComponents,
    StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::SdkError;
use aws_smithy_async::time::TimeSource;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{
    HttpRequest as SdkRequest, HttpResponse as SdkResponse,
};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::http::StatusCode;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::retry::RetryConfig;
use aws_smithy_types::timeout::TimeoutConfig;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http_body::{Body as _, Frame, SizeHint};
use lsr_core::{BoxFuture, Clock, FileKey, PartNumber, StoreError, StoreOp};
use md5::{Digest as _, Md5};
use url::Url;

use crate::classify::{
    classify, classify_transport, error_in_ok_body, invalid_data, transient_other,
};
use crate::config::{Provider, S3Config, UrlStyle};
use crate::credentials::S3Credentials;
use crate::payload::PayloadHash;
use crate::request::{HttpRequest, Method};
use crate::transport::{
    Body, Chunks, HttpResponse, MAX_BODY, StreamedRequest, Transport, TransportError,
};

/// The most a piece of an opened body is: one read of the transport's body. A read in flight
/// holds a buffer this size for each open body, so a merge of many inputs holds one per input.
const PIECE: usize = 16 * 1024;

/// The SDK client of one store, and the bucket its requests name.
pub(crate) struct Sdk {
    pub(crate) client: aws_sdk_s3::Client,
    pub(crate) bucket: String,
    pub(crate) provider: Provider,
}

/// The credentials the next request signs with: the store refreshes them before each request
/// (`signer.rs`) and the SDK reads them here, with no cache of its own.
#[derive(Clone)]
pub(crate) struct Keys(Arc<Mutex<S3Credentials>>);

impl Keys {
    pub(crate) fn new(credentials: S3Credentials) -> Self {
        Self(Arc::new(Mutex::new(credentials)))
    }

    pub(crate) fn set(&self, credentials: S3Credentials) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = credentials;
    }
}

impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Keys(..)")
    }
}

impl ProvideCredentials for Keys {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let held = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .to_sdk();
        future::ProvideCredentials::ready(Ok(held))
    }
}

/// The store's clock, which the SDK signs with: the simulator's, or the wall clock.
struct ClockTime(Arc<dyn Clock>);

impl fmt::Debug for ClockTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClockTime")
    }
}

impl TimeSource for ClockTime {
    fn now(&self) -> SystemTime {
        let millis = u64::try_from(self.0.now().unix_millis()).unwrap_or(0);
        UNIX_EPOCH
            .checked_add(Duration::from_millis(millis))
            .unwrap_or(UNIX_EPOCH)
    }
}

/// The endpoint as the SDK takes it: with a trailing slash when it has a path, which the SDK
/// otherwise joins to the bucket without one (awslabs/aws-sdk-rust#1387), and none when it
/// has not.
fn endpoint_url(url: &Url) -> String {
    let text = url.as_str();
    if url.path() == "/" {
        text.trim_end_matches('/').to_owned()
    } else if text.ends_with('/') {
        text.to_owned()
    } else {
        format!("{text}/")
    }
}

impl Sdk {
    /// The client for `config`, sending through `transport`, signing at `clock`'s time with
    /// what `keys` holds.
    pub(crate) fn new<T: Transport>(
        config: &S3Config,
        transport: Arc<T>,
        clock: Arc<dyn Clock>,
        keys: Keys,
    ) -> Self {
        let mut builder = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::v2026_11_17())
            .region(Region::new(config.region().as_str().to_owned()))
            .endpoint_url(endpoint_url(config.endpoint().url()))
            .force_path_style(config.style() == UrlStyle::Path)
            .credentials_provider(keys)
            .identity_cache(IdentityCache::no_cache())
            .retry_config(RetryConfig::disabled())
            .timeout_config(TimeoutConfig::disabled())
            .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .disable_s3_express_session_auth(true)
            .time_source(ClockTime(clock))
            .http_client(Wire(transport));
        if let Ok(name) = AppName::new("litestream-rs") {
            builder = builder.app_name(name);
        }
        if config.provider() == Provider::Tigris {
            builder = builder.interceptor(TigrisConsistent);
        }
        Self {
            client: aws_sdk_s3::Client::from_conf(builder.build()),
            bucket: config.bucket().as_str().to_owned(),
            provider: config.provider(),
        }
    }
}

/// `Content-MD5` over a DeleteObjects body, in place of the SDK's CRC32: S3 requires a digest on
/// it, and Go sends this one and no other (`s3/replica_client.go`, rc.go:921-954), which every
/// provider Go works with takes. Set before signing, so it is signed. It is an interceptor of
/// the call, not of the client: those run after the SDK's own, so the CRC32 it adds is there
/// to take away.
#[derive(Debug)]
pub(crate) struct Md5OnDelete;

impl Intercept for Md5OnDelete {
    fn name(&self) -> &'static str {
        "Md5OnDelete"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let request = context.request_mut();
        let digest = request
            .body()
            .bytes()
            .map(|body| STANDARD.encode(Md5::digest(body)));
        if let Some(digest) = digest {
            request.headers_mut().insert("content-md5", digest);
        }
        // The SDK's own checksum of the body (CRC32 today), which a provider Go works with may
        // not know; the digest above is the one S3 requires, and the only one Go sends.
        let checksums: Vec<String> = request
            .headers()
            .iter()
            .map(|(name, _)| name.to_owned())
            .filter(|name| name.starts_with("x-amz-checksum-"))
            .collect();
        for name in checksums {
            request.headers_mut().remove(name);
        }
        request.headers_mut().remove("x-amz-sdk-checksum-algorithm");
        Ok(())
    }
}

/// Tigris's read-after-write header on every request, signed as Go signs it.
#[derive(Debug)]
struct TigrisConsistent;

impl Intercept for TigrisConsistent {
    fn name(&self) -> &'static str {
        "TigrisConsistent"
    }

    fn modify_before_signing(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        context
            .request_mut()
            .headers_mut()
            .insert("x-tigris-consistent", "true");
        Ok(())
    }
}

/// The SHA-256 a body read while it is sent is signed with: the hash of its first read
/// (the module docs). Without it the SDK signs such a body `UNSIGNED-PAYLOAD`.
#[derive(Debug)]
pub(crate) struct Signed(pub(crate) PayloadHash);

impl Intercept for Signed {
    fn name(&self) -> &'static str {
        "Signed"
    }

    fn modify_before_signing(
        &self,
        _context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        cfg.interceptor_state()
            .store_put(PayloadSigningOverride::Precomputed(self.0.to_hex()));
        Ok(())
    }
}

/// Why an SDK call gave no output: an answer the store judges (`classify`), or a failure
/// already judged.
pub(crate) enum Failure {
    Answer(HttpResponse),
    Store(StoreError),
}

/// A failed call judged for `op`: an answer by its status and code (`classify`), and an
/// error document inside a 2xx, as S3 can send for a CompleteMultipartUpload, as that error.
pub(crate) fn judge(
    op: StoreOp,
    key: Option<&FileKey>,
    part: Option<PartNumber>,
    failed: Failure,
) -> StoreError {
    match failed {
        Failure::Store(err) => err,
        Failure::Answer(answer) => match classify(op, key, part, &answer) {
            Err(err) => err,
            Ok(()) => key
                .and_then(|key| error_in_ok_body(op, key, &answer))
                .unwrap_or_else(|| invalid_data(op)),
        },
    }
}

/// A response body that failed while it was read: the transport's failure when one is inside.
pub(crate) fn body_failure(op: StoreOp, err: &(dyn std::error::Error + 'static)) -> StoreError {
    transport_error(err).map_or_else(|| transient_other(op), |err| classify_transport(op, &err))
}

/// The [`TransportError`] somewhere in `err`'s chain of sources.
fn transport_error(err: &(dyn std::error::Error + 'static)) -> Option<TransportError> {
    let mut at = Some(err);
    while let Some(err) = at {
        if let Some(found) = err.downcast_ref::<TransportError>() {
            return Some(*found);
        }
        at = err.source();
    }
    None
}

/// What an SDK call's error means for `op`. A service error is the answer as it came; every
/// other failure is judged here: a transport's failure as the transport judges it, a request
/// the SDK could not build as a refusal (status 0: no exchange happened), and an answer
/// whose body could not be read or parsed as one worth asking for again.
pub(crate) fn failure<E>(op: StoreOp, err: SdkError<E, SdkResponse>) -> Failure
where
    E: std::error::Error + 'static,
{
    match err {
        SdkError::ServiceError(service) => Failure::Answer(answer_of(service.raw())),
        SdkError::ConstructionFailure(_) => Failure::Store(StoreError::Refused { op, status: 0 }),
        SdkError::TimeoutError(_) => Failure::Store(StoreError::Transient {
            op,
            kind: io::ErrorKind::TimedOut,
        }),
        SdkError::DispatchFailure(dispatch) => Failure::Store(
            dispatch
                .as_connector_error()
                .and_then(|err| transport_error(err))
                .map_or_else(|| transient_other(op), |err| classify_transport(op, &err)),
        ),
        other @ (SdkError::ResponseError(_) | _) => Failure::Store(
            transport_error(&other)
                .map_or_else(|| invalid_data(op), |err| classify_transport(op, &err)),
        ),
    }
}

/// The store's view of an answer the SDK holds: status, headers and the body it read.
fn answer_of(raw: &SdkResponse) -> HttpResponse {
    let headers = raw
        .headers()
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    let body = raw.body().bytes().map(<[u8]>::to_vec).unwrap_or_default();
    HttpResponse::new(raw.status().as_u16(), headers, body, true)
}

/// The SDK's connector over a [`Transport`].
pub(crate) struct Wire<T>(pub(crate) Arc<T>);

impl<T> fmt::Debug for Wire<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Wire")
    }
}

impl<T: Transport> HttpClient for Wire<T> {
    fn http_connector(
        &self,
        _settings: &HttpConnectorSettings,
        _components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(Self(Arc::clone(&self.0)))
    }
}

impl<T: Transport> HttpConnector for Wire<T> {
    fn call(&self, request: SdkRequest) -> HttpConnectorFuture {
        let transport = Arc::clone(&self.0);
        HttpConnectorFuture::new(async move {
            exchange(&*transport, request)
                .await
                .map_err(connector_error)
        })
    }
}

/// The SDK's form of a transport's failure, which keeps it whole for [`failure`].
fn connector_error(err: TransportError) -> ConnectorError {
    match err {
        TransportError::Timeout => ConnectorError::timeout(Box::new(err)),
        TransportError::Tls => ConnectorError::other(Box::new(err), None),
        TransportError::ConnectionReset | TransportError::Connect | TransportError::Io(_) => {
            ConnectorError::io(Box::new(err))
        }
    }
}

fn method_of(name: &str) -> Result<Method, TransportError> {
    match name {
        "GET" => Ok(Method::Get),
        "HEAD" => Ok(Method::Head),
        "PUT" => Ok(Method::Put),
        "POST" => Ok(Method::Post),
        "DELETE" => Ok(Method::Delete),
        _ => Err(TransportError::Io(io::ErrorKind::InvalidInput)),
    }
}

/// Sends one SDK request through `transport`.
async fn exchange<T: Transport>(
    transport: &T,
    mut request: SdkRequest,
) -> Result<SdkResponse, TransportError> {
    let invalid = TransportError::Io(io::ErrorKind::InvalidInput);
    let method = method_of(request.method())?;
    let url = Url::parse(request.uri()).map_err(|_bad| invalid)?;
    let headers: Vec<(String, String)> = request
        .headers()
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    let opened = method == Method::Get
        && url
            .query_pairs()
            .any(|(name, value)| name == "x-id" && value == "GetObject");
    let body = request.take_body();
    if body.bytes().is_some() {
        let held = whole(body).await?;
        let request = HttpRequest::new(method, url, headers, held);
        if opened {
            let (head, mut body) = transport.open(request).await?;
            if !(200..300).contains(&head.status()) {
                // An error's body names its code: read whole, as far as `MAX_BODY`.
                let kept = read_capped(&mut *body).await?;
                return response_of(head, SdkBody::from(kept));
            }
            if head.status() == 206 && head.header("content-range").is_none() {
                // A part of the object that does not say where it starts cannot be placed.
                return Err(TransportError::Io(io::ErrorKind::InvalidData));
            }
            let declared = head
                .header("content-length")
                .and_then(|text| text.trim().parse::<u64>().ok());
            return response_of(head, SdkBody::from_body_1_x(Reading::new(body, declared)));
        }
        let answer = transport.send(request).await?;
        return answered(answer);
    }
    let len = request
        .headers()
        .get("content-length")
        .and_then(|text| text.parse::<u64>().ok())
        .ok_or(invalid)?;
    let mut chunks = Streamed(body);
    let request = HttpRequest::new(method, url, headers, Bytes::new());
    let answer = transport
        .send_streamed(StreamedRequest::new(request, len, &mut chunks))
        .await?;
    answered(answer)
}

/// `body` read to its end or to `MAX_BODY`, whichever comes first.
async fn read_capped(body: &mut dyn Body) -> Result<Vec<u8>, TransportError> {
    let mut kept = Vec::new();
    let mut buf = vec![0; PIECE];
    loop {
        let room = usize::try_from(MAX_BODY)
            .unwrap_or(usize::MAX)
            .saturating_sub(kept.len())
            .min(buf.len());
        let Some(window) = buf.get_mut(..room).filter(|window| !window.is_empty()) else {
            return Ok(kept);
        };
        let read = body.read(window).await?;
        let Some(bytes) = window.get(..read).filter(|bytes| !bytes.is_empty()) else {
            return Ok(kept);
        };
        kept.extend_from_slice(bytes);
    }
}

/// A body in memory, taken out of the SDK's body without a copy.
async fn whole(mut body: SdkBody) -> Result<Bytes, TransportError> {
    let mut pieces: Vec<Bytes> = Vec::new();
    while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let frame = frame.map_err(|err| body_error(&*err))?;
        if let Ok(data) = frame.into_data() {
            pieces.push(data);
        }
    }
    if pieces.len() <= 1 {
        return Ok(pieces.pop().unwrap_or_default());
    }
    Ok(pieces.concat().into())
}

/// A request body's own failure: the transport's, when one is inside it.
fn body_error(err: &(dyn std::error::Error + 'static)) -> TransportError {
    transport_error(err).unwrap_or(TransportError::Io(io::ErrorKind::Other))
}

/// An answer as the SDK takes it. A body cut short ends in an error after the bytes that
/// came, so the SDK never reads it as whole.
fn answered(answer: HttpResponse) -> Result<SdkResponse, TransportError> {
    let complete = answer.body_complete();
    let head = HttpResponse::new(answer.status(), answer.headers().to_vec(), Vec::new(), true);
    let bytes = Bytes::from(answer.into_body());
    let body = if complete {
        SdkBody::from(bytes)
    } else {
        SdkBody::from_body_1_x(CutShort(Some(bytes)))
    };
    response_of(head, body)
}

fn response_of(head: HttpResponse, body: SdkBody) -> Result<SdkResponse, TransportError> {
    let status = StatusCode::try_from(head.status())
        .map_err(|_bad| TransportError::Io(io::ErrorKind::InvalidData))?;
    let mut response = SdkResponse::new(status, body);
    for (name, value) in head.headers() {
        response
            .headers_mut()
            .try_append(name.clone(), value.clone())
            .map_err(|_bad| TransportError::Io(io::ErrorKind::InvalidData))?;
    }
    Ok(response)
}

/// A request body the SDK streams, handed to the transport a piece at a time.
struct Streamed(SdkBody);

impl Chunks for Streamed {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
        Box::pin(async move {
            loop {
                let Some(frame) = poll_fn(|cx| Pin::new(&mut self.0).poll_frame(cx)).await else {
                    return Ok(None);
                };
                let frame = frame.map_err(|err| body_error(&*err))?;
                if let Ok(data) = frame.into_data() {
                    return Ok(Some(Vec::from(data)));
                }
            }
        })
    }
}

/// The bytes that arrived of a body cut short, then the error that says so.
struct CutShort(Option<Bytes>);

impl http_body::Body for CutShort {
    type Data = Bytes;
    type Error = TransportError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, TransportError>>> {
        Poll::Ready(Some(match self.0.take() {
            Some(bytes) => Ok(Frame::data(bytes)),
            None => Err(TransportError::Io(io::ErrorKind::UnexpectedEof)),
        }))
    }
}

type Read = (Box<dyn Body>, Vec<u8>, Result<usize, TransportError>);

/// An opened body ([`Transport::open`]) as the SDK reads it: one read of the transport's body
/// at a time, the body and one buffer owned by the read in flight and kept between reads. A
/// body that ends before the length its answer declared ends in the transport's error for
/// that, `UnexpectedEof`, as an answer read whole does ([`CutShort`]).
struct Reading(Mutex<ReadState>);

/// The body and its buffer between reads, or the read that holds them, and what is still to
/// come of the length the answer declared.
struct ReadState {
    body: Option<Box<dyn Body>>,
    buf: Vec<u8>,
    pending: Option<BoxFuture<'static, Read>>,
    left: Option<u64>,
}

impl Reading {
    fn new(body: Box<dyn Body>, declared: Option<u64>) -> Self {
        Self(Mutex::new(ReadState {
            body: Some(body),
            buf: Vec::new(),
            pending: None,
            left: declared,
        }))
    }
}

impl http_body::Body for Reading {
    type Data = Bytes;
    type Error = TransportError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, TransportError>>> {
        let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let state = &mut *guard;
        if state.pending.is_none() {
            let Some(mut taken) = state.body.take() else {
                return Poll::Ready(None);
            };
            let mut buf = std::mem::take(&mut state.buf);
            // On the heap, once per body: a future that holds it across a read would be as large.
            buf.resize(PIECE, 0);
            state.pending = Some(Box::pin(async move {
                let read = taken.read(&mut buf).await;
                (taken, buf, read)
            }));
        }
        let Some(read) = state.pending.as_mut() else {
            return Poll::Ready(None);
        };
        let Poll::Ready((taken, buf, read)) = read.as_mut().poll(cx) else {
            return Poll::Pending;
        };
        state.pending = None;
        match read {
            Ok(0) if state.left.is_some_and(|left| left > 0) => {
                Poll::Ready(Some(Err(TransportError::Io(io::ErrorKind::UnexpectedEof))))
            }
            Ok(0) => Poll::Ready(None),
            Ok(n) => {
                state.body = Some(taken);
                state.left = state
                    .left
                    .map(|left| left.saturating_sub(u64::try_from(n).unwrap_or(u64::MAX)));
                // Only what was read, copied out: the buffer goes on to the next read, and a
                // piece that kept it would hold a whole buffer while the caller takes the piece.
                let piece = buf.get(..n).map(Bytes::copy_from_slice).unwrap_or_default();
                state.buf = buf;
                Poll::Ready(Some(Ok(Frame::data(piece))))
            }
            Err(err) => Poll::Ready(Some(Err(err))),
        }
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}
