//! The [`Transport`] over `reqwest`: the store's HTTP client.
//!
//! Two constructors, by how much of the application's stack to share:
//! - [`ReqwestTransport::new`] and [`ReqwestTransport::for_config`]: the store's own client.
//! - [`ReqwestTransport::with_client`]: the application's `reqwest::Client` (its pool, proxy
//!   and TLS roots).
//!
//! The futures run on the Tokio runtime that polls the store: the replicator thread's own
//! (`lsr-replica`), or the application's. A part of an upload is a task spawned on that runtime
//! ([`Transport::spawn`]); a pause between a part's tries sleeps on its timer.
//!
//! The policy: a non-2xx status is a response, nothing is retried, and a body held whole over
//! `MAX_BODY` is an error. The bounds (D235), each on the runtime's timer:
//! - **Stall.** A request fails as [`TransportError::Timeout`] once it goes the deadline without
//!   progress: no piece of its body taken by the client since the last (a server that stops
//!   reading), no response head the deadline after the body ended (a server that never
//!   answers), no chunk of an answer the deadline after the one before. reqwest has no bound
//!   on a stalled write, so the body is handed over a piece at a time and the time of the last
//!   piece taken is the progress a timer watches. The own client's connect has the same bound.
//! - **Cap.** A request is capped in all at the deadline plus the time its body, and its
//!   answer's declared length, need at 16 KiB a second.
//!
//! The own client follows no redirects. An application client keeps its own redirect policy;
//! reqwest's default follows up to ten, and a presigned URL redirected to another host fails its
//! signature there, so the store sees a 403 instead of the redirect. Build the client with
//! `redirect(Policy::none())` to see the redirect itself.
//!
//! TLS on the own client is rustls on the provider the application or the crate features
//! choose, set up by the store and handed to reqwest whole, trusting what Go's `crypto/x509`
//! trusts (the `trust` module): the system's certificate authorities (the operating system's
//! verifier on macOS and Windows), or Mozilla's when a Linux or BSD system has none, and the
//! replica's own CA file ([`CaFile`], Go's `ca-file`) besides. This crate enables reqwest's
//! `rustls-no-provider` only, so it brings no crypto provider of its own (reqwest's default is
//! aws-lc-rs, a C build; docs/decisions/D249.md). An application client keeps its own TLS and
//! its own roots; it needs a provider from the application's reqwest features or one the
//! application installed as the process default, or reqwest panics building it. An
//! application client on native-tls needs this crate's `native-tls` feature for its TLS
//! failures to be [`TransportError::Tls`] rather than a connection error.

use std::convert::Infallible;
use std::io;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::{Either, select};
use http_body::{Frame, SizeHint};
use lsr_core::BoxFuture;
use tokio::sync::mpsc;

use crate::request::{HttpRequest, Method};
use crate::transport::{
    Body, BodyCap, Bounds, Chunks, Declared, HttpResponse, MAX_BODY, Opened, StreamedRequest, Task,
    Transport, TransportError, map_io,
};
use crate::trust;
use crate::{CaFile, ConfigError, S3Config};

/// A [`Transport`] over a `reqwest::Client`.
pub struct ReqwestTransport {
    client: reqwest::Client,
    bounds: Bounds,
}

impl std::fmt::Debug for ReqwestTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReqwestTransport")
            .field("bounds", &self.bounds)
            .finish_non_exhaustive()
    }
}

/// The piece a held body is handed to the client in, so a server that stops reading shows
/// as a body that stops moving.
const PIECE: usize = 64 * 1024;

impl ReqwestTransport {
    /// The store's own client; a request that goes `deadline` without progress fails. It
    /// trusts the certificate authorities the module docs name.
    ///
    /// # Errors
    /// [`ConfigError::NoTlsProvider`] when rustls has no provider to use, or
    /// [`ConfigError::HttpClient`] when the client cannot be built.
    pub fn new(deadline: Duration) -> Result<Self, ConfigError> {
        Self::trusting(deadline, None, true)
    }

    /// The store's own client for `config`: [`Self::new`] with the configuration's deadline,
    /// trusting its CA file besides the system's roots (the `trust` module).
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn for_config(config: &S3Config) -> Result<Self, ConfigError> {
        Self::trusting(config.deadline(), config.ca_file(), true)
    }

    /// The credential chain's client ([`CredentialChain::with_transport`](crate::CredentialChain::with_transport)):
    /// [`Self::new`] keeping no connection between requests. The chain resolves without a
    /// runtime, each fetch on one of its own, and a connection kept from one would belong to a
    /// runtime that is gone by the next.
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn for_credentials(deadline: Duration) -> Result<Self, ConfigError> {
        Self::trusting(deadline, None, false)
    }

    fn trusting(
        deadline: Duration,
        ca_file: Option<&CaFile>,
        pooled: bool,
    ) -> Result<Self, ConfigError> {
        let provider = trust::crypto_provider().map_err(|_none| ConfigError::NoTlsProvider)?;
        let tls = trust::rustls_config(trust::roots(ca_file), provider)
            .map_err(|_tls| ConfigError::HttpClient)?;
        let bounds = Bounds::new(deadline);
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            // A connect that makes no progress ends at the stall bound. The rest of a request
            // is bounded by the store's own timers (`exchange`), never by reqwest's, whose read
            // timeout starts with the request and would cut a long upload.
            .connect_timeout(bounds.stall())
            .tls_backend_preconfigured(tls);
        if !pooled {
            builder = builder.pool_max_idle_per_host(0);
        }
        let client = builder.build().map_err(|_build| ConfigError::HttpClient)?;
        Ok(Self { client, bounds })
    }

    /// The application's client. It keeps its own roots: a configuration's CA file is not
    /// added to them.
    #[must_use]
    pub fn with_client(client: reqwest::Client, deadline: Duration) -> Self {
        Self {
            client,
            bounds: Bounds::new(deadline),
        }
    }

    /// The same transport with another floor under its uploads' speed, for a test.
    #[cfg(test)]
    fn with_floor(mut self, bytes_per_second: std::num::NonZeroU64) -> Self {
        self.bounds = self.bounds.with_floor(bytes_per_second);
        self
    }

    /// The request with every header as signed and `body` as its body.
    fn build(&self, request: &HttpRequest, body: Outgoing) -> reqwest::RequestBuilder {
        let mut builder = self
            .client
            .request(method(request.method()), request.url().as_str())
            .body(reqwest::Body::wrap(body));
        // Every header is sent as signed, `content-length` included: hyper keeps a
        // given length (it equals the body's), and without it an empty PUT goes
        // out with no length at all, which Tigris refuses with 411.
        for (name, value) in request.headers() {
            builder = builder.header(*name, value.as_str());
        }
        builder
    }

    /// Sends `builder` and waits for the response head: within the cap the body's `sent`
    /// bytes allow, and never the stall bound without progress (the module docs).
    async fn head(
        &self,
        builder: reqwest::RequestBuilder,
        progress: &Progress,
        sent: u64,
    ) -> Result<reqwest::Response, TransportError> {
        let sending = pin!(tokio::time::timeout(self.bounds.cap(sent), builder.send()));
        let watch = pin!(progress.stalled(self.bounds.stall()));
        match select(sending, watch).await {
            Either::Left((Ok(answered), _)) => answered.map_err(|err| map_error(&err)),
            Either::Left((Err(_elapsed), _)) => Err(TransportError::Timeout),
            Either::Right((stalled, _)) => Err(stalled),
        }
    }

    /// One request and its whole answer: the request up to the response head ([`Self::head`]),
    /// then the answer's body within the cap its declared length allows, no chunk later than
    /// the stall bound after the one before.
    async fn exchange(
        &self,
        request: &HttpRequest,
        body: Outgoing,
    ) -> Result<HttpResponse, TransportError> {
        let (head_only, sent) = (request.method() == Method::Head, body.len);
        let progress = Arc::clone(&body.progress);
        let mut response = self
            .head(self.build(request, body), &progress, sent)
            .await?;
        let status = response.status().as_u16();
        let headers = head_of(&response);
        let declared = Declared::new(response.content_length(), head_only);
        let stall = self.bounds.stall();
        // Sized once from the declared length, so a body is never held twice while it grows.
        let sized = match response.content_length() {
            Some(len) if !head_only => usize::try_from(len.min(MAX_BODY)).unwrap_or(0),
            _ => 0,
        };
        let mut whole = Vec::with_capacity(sized);
        let read = async {
            loop {
                let next = tokio::time::timeout(stall, response.chunk())
                    .await
                    .map_err(|_elapsed| TransportError::Timeout)?
                    .map_err(|err| map_error(&err))?;
                let Some(chunk) = next else {
                    return Ok(());
                };
                whole.extend_from_slice(&chunk);
                if u64::try_from(whole.len()).map_or(true, |len| len > MAX_BODY) {
                    return Err(TransportError::Io(io::ErrorKind::InvalidData));
                }
            }
        };
        tokio::time::timeout(self.bounds.cap(declared.expected()), read)
            .await
            .map_err(|_elapsed| TransportError::Timeout)??;
        let complete = declared.complete(whole.len());
        Ok(HttpResponse::new(status, headers, whole, complete))
    }
}

fn method(method: Method) -> reqwest::Method {
    match method {
        Method::Get => reqwest::Method::GET,
        Method::Head => reqwest::Method::HEAD,
        Method::Put => reqwest::Method::PUT,
        Method::Post => reqwest::Method::POST,
        Method::Delete => reqwest::Method::DELETE,
    }
}

/// When a request last moved: a piece of its body taken by the client, or its body ended.
/// It starts when the request does, so the connect and the head of a request with no body
/// count from there.
struct Progress(Mutex<Instant>);

impl Progress {
    #[expect(
        clippy::disallowed_methods,
        reason = "a stall bound runs on the real clock, which no injected clock reaches"
    )]
    fn new() -> Self {
        Self(Mutex::new(Instant::now()))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a stall bound runs on the real clock, which no injected clock reaches"
    )]
    fn mark(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
    }

    fn last(&self) -> Instant {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends with [`TransportError::Timeout`] once `stall` passes with no progress.
    async fn stalled(&self, stall: Duration) -> TransportError {
        loop {
            let seen = self.last();
            let Some(at) = seen.checked_add(stall) else {
                return std::future::pending().await;
            };
            tokio::time::sleep_until(at.into()).await;
            if self.last() == seen {
                return TransportError::Timeout;
            }
        }
    }
}

/// Where a request's body comes from.
enum Source {
    /// Held whole; what is left of it.
    Held(Bytes),
    /// Read while it is sent (`send_streamed`), fed through a channel of one piece.
    Fed(mpsc::Receiver<Result<Bytes, TransportError>>),
}

/// A request's body as the client takes it, marking progress at every piece.
struct Outgoing {
    source: Source,
    len: u64,
    progress: Arc<Progress>,
}

impl Outgoing {
    fn new(source: Source, len: u64) -> Self {
        Self {
            source,
            len,
            progress: Arc::new(Progress::new()),
        }
    }

    /// The body `request` holds, shared with it rather than copied.
    fn held(request: &HttpRequest) -> Self {
        let bytes = Bytes::from_owner(Shared(Arc::clone(request.shared_body())));
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        Self::new(Source::Held(bytes), len)
    }
}

/// A request's body, shared.
struct Shared(Arc<Vec<u8>>);

impl AsRef<[u8]> for Shared {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl http_body::Body for Outgoing {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        let next = match &mut this.source {
            Source::Held(rest) if rest.is_empty() => None,
            Source::Held(rest) => Some(Ok(rest.split_to(PIECE.min(rest.len())))),
            Source::Fed(pieces) => match pieces.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(next) => next,
            },
        };
        this.progress.mark();
        Poll::Ready(next.map(|piece| piece.map(Frame::data).map_err(io::Error::other)))
    }

    fn is_end_stream(&self) -> bool {
        matches!(&self.source, Source::Held(rest) if rest.is_empty())
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len)
    }
}

/// Hands `body`'s pieces to the client one at a time, then closes the channel. A body that
/// fails ends with its error, never short and clean. Ends early when the client lets go.
async fn feed(body: &mut dyn Chunks, pieces: mpsc::Sender<Result<Bytes, TransportError>>) {
    loop {
        let (piece, last) = match body.next().await {
            Ok(Some(piece)) => (Ok(Bytes::from(piece)), false),
            Ok(None) => return,
            Err(err) => (Err(err), true),
        };
        if pieces.send(piece).await.is_err() || last {
            return;
        }
    }
}

/// A streamed GET's body ([`Transport::open`]): each chunk no later than the stall bound after
/// the one before, and the whole body within the cap its declared length allows from its head.
struct Streamed {
    stall: Duration,
    response: reqwest::Response,
    /// What is left of the chunk being handed out: the client's own buffer, never a copy.
    pending: Bytes,
    cap: BodyCap,
}

impl Body for Streamed {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            if self.pending.is_empty() {
                self.cap.check()?;
                let next = tokio::time::timeout(self.stall, self.response.chunk())
                    .await
                    .map_err(|_elapsed| TransportError::Timeout)?
                    .map_err(|err| map_error(&err))?;
                let Some(chunk) = next else { return Ok(0) };
                self.pending = chunk;
            }
            let take = buf.len().min(self.pending.len());
            let piece = self.pending.split_to(take);
            if let Some(into) = buf.get_mut(..take) {
                into.copy_from_slice(&piece);
            }
            Ok(take)
        })
    }
}

impl Transport for ReqwestTransport {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(async move { self.exchange(&request, Outgoing::held(&request)).await })
    }

    fn open(&self, request: HttpRequest) -> BoxFuture<'_, Result<Opened, TransportError>> {
        Box::pin(async move {
            // No cap over the whole exchange, which would cut a long body: the request up to
            // its head has the bounds of a request with no body, and the body its own cap from
            // there.
            let body = Outgoing::held(&request);
            let progress = Arc::clone(&body.progress);
            let response = self.head(self.build(&request, body), &progress, 0).await?;
            let head = HttpResponse::new(
                response.status().as_u16(),
                head_of(&response),
                Vec::new(),
                true,
            );
            let cap = BodyCap::start(self.bounds, response.content_length().unwrap_or(0));
            let body: Box<dyn Body> = Box::new(Streamed {
                stall: self.bounds.stall(),
                response,
                pending: Bytes::new(),
                cap,
            });
            Ok((head, body))
        })
    }

    /// The body is read while it is sent, one piece ahead of the client: a part holds one
    /// piece, not its whole length.
    fn send_streamed<'a>(
        &'a self,
        request: StreamedRequest<'a>,
    ) -> BoxFuture<'a, Result<HttpResponse, TransportError>> {
        Box::pin(async move {
            let len = request.len();
            let (request, body) = request.into_parts();
            let (pieces, fed) = mpsc::channel(1);
            let exchange = pin!(self.exchange(&request, Outgoing::new(Source::Fed(fed), len)));
            let feeding = pin!(async move {
                feed(body, pieces).await;
                std::future::pending::<Infallible>().await
            });
            match select(exchange, feeding).await {
                Either::Left((answered, _)) => answered,
                Either::Right((never, _)) => match never {},
            }
        })
    }

    fn pause(&self, wait: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(wait))
    }

    /// On the runtime polling the store. Outside one nothing could send it: it is dropped,
    /// and a part dropped unrun reports a failure (`upload.rs`).
    fn spawn(&self, task: Task) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            drop(runtime.spawn(task));
        }
    }
}

fn head_of(response: &reqwest::Response) -> Vec<(String, String)> {
    response
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect()
}

/// Maps a reqwest failure to a kind; the error's own text carries the URL.
fn map_error(err: &reqwest::Error) -> TransportError {
    if err.is_timeout() {
        return TransportError::Timeout;
    }
    if is_tls(err) {
        return TransportError::Tls;
    }
    if err.is_connect() {
        return TransportError::Connect;
    }
    io_kind(err).map_or(TransportError::Io(io::ErrorKind::Other), map_io)
}

/// The next error down: an `io::Error`'s wrapped error itself (its `source`
/// skips past it), else the error's `source`.
fn below<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a (dyn std::error::Error + 'static)> {
    match err.downcast_ref::<io::Error>().and_then(io::Error::get_ref) {
        Some(inner) => Some(inner),
        None => err.source(),
    }
}

/// Whether a TLS library's error is anywhere in the chain, so a certificate
/// failure is `Tls` whichever client sent it: rustls's (hyper-rustls nests it in
/// two `io::Error`s), and with the `native-tls` feature, native-tls's, from a
/// application client built on it. reqwest has no TLS kind of its own to ask for, so
/// the chain is matched by type.
fn is_tls(err: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(here) = current {
        if is_tls_library_error(here) {
            return true;
        }
        current = below(here);
    }
    false
}

fn is_tls_library_error(err: &(dyn std::error::Error + 'static)) -> bool {
    #[cfg(feature = "native-tls")]
    if err.downcast_ref::<native_tls::Error>().is_some() {
        return true;
    }
    err.downcast_ref::<rustls::Error>().is_some()
}

fn io_kind(err: &reqwest::Error) -> Option<io::ErrorKind> {
    let mut kind = None;
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(here) = current {
        if let Some(io_err) = here.downcast_ref::<io::Error>() {
            kind = Some(io_err.kind());
        }
        current = below(here);
    }
    kind
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    use url::Url;

    use super::*;

    /// Polls `future` to its end on a runtime of its own, as the replicator thread does.
    fn run<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    fn serve_once(reply: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut buf = [0_u8; 4096];
            let _read = stream.read(&mut buf);
            let _wrote = stream.write_all(reply);
        });
        format!("http://{addr}/key")
    }

    fn serve_silence() -> (String, std::sync::mpsc::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (done, wait) = std::sync::mpsc::channel::<()>();
        thread::spawn(move || {
            let (_stream, _) = listener.accept().expect("accept");
            let _released = wait.recv();
        });
        (format!("http://{addr}/key"), done)
    }

    fn request(method: Method, url: &str) -> HttpRequest {
        HttpRequest::for_test(
            method,
            Url::parse(url).expect("url"),
            vec![
                ("x-test", "1".to_owned()),
                ("content-length", "0".to_owned()),
            ],
        )
    }

    fn own() -> ReqwestTransport {
        ReqwestTransport::new(Duration::from_secs(5)).expect("transport")
    }

    fn send(
        transport: &ReqwestTransport,
        request: HttpRequest,
    ) -> Result<HttpResponse, TransportError> {
        run(transport.send(request))
    }

    /// An application's client: with only `rustls-no-provider` enabled, reqwest needs
    /// a rustls config (or a process default provider) to build one.
    fn app_client() -> reqwest::Client {
        let provider = trust::crypto_provider().expect("a TLS provider");
        let tls = trust::rustls_config(trust::roots(None), provider).expect("tls config");
        reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .build()
            .expect("client")
    }

    const OK: &[u8] =
        b"HTTP/1.1 200 OK\r\netag: \"abc\"\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello";

    #[test]
    fn a_response_comes_back_whole() {
        let response = send(&own(), request(Method::Get, &serve_once(OK))).expect("send");
        assert_eq!(response.status(), 200);
        assert_eq!(response.header("ETag"), Some("\"abc\""));
        assert_eq!(response.body(), b"hello");
        assert!(response.body_complete());
    }

    #[test]
    fn an_error_status_is_a_response() {
        let url = serve_once(
            b"HTTP/1.1 503 Slow Down\r\nretry-after: 2\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
        let response = send(&own(), request(Method::Get, &url)).expect("send");
        assert_eq!(response.status(), 503);
        assert_eq!(response.header("retry-after"), Some("2"));
    }

    #[test]
    fn a_redirect_is_a_response_not_followed() {
        let url = serve_once(
            b"HTTP/1.1 307 Temporary Redirect\r\nlocation: http://127.0.0.1:1/\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
        let response = send(&own(), request(Method::Get, &url)).expect("send");
        assert_eq!(response.status(), 307);
    }

    /// A bare bucket's empty path segment survives the `url` type and reqwest, in both URL
    /// styles and every request form.
    #[test]
    fn a_bare_buckets_leading_slash_reaches_the_socket() {
        use crate::config::UrlStyle;
        use crate::transport::wire_proof::{assert_bare_bucket_arrived, sent_by};
        let transport = own();
        for style in [UrlStyle::Path, UrlStyle::VirtualHost] {
            assert_bare_bucket_arrived(&sent_by(&transport, style), style);
        }
    }

    #[test]
    fn a_head_is_complete_without_a_body() {
        let url =
            serve_once(b"HTTP/1.1 200 OK\r\ncontent-length: 1234\r\nconnection: close\r\n\r\n");
        let response = send(&own(), request(Method::Head, &url)).expect("send");
        assert!(response.body_complete());
        assert!(response.body().is_empty());
    }

    #[test]
    fn an_empty_put_sends_its_length() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (head, seen) = std::sync::mpsc::channel::<String>();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut buf = [0_u8; 4096];
            let read = stream.read(&mut buf).unwrap_or(0);
            let _sent = head.send(String::from_utf8_lossy(&buf[..read]).to_ascii_lowercase());
            let _wrote = stream.write_all(OK);
        });
        let response =
            send(&own(), request(Method::Put, &format!("http://{addr}/key"))).expect("send");
        assert_eq!(response.status(), 200);
        let head = seen.recv().expect("request head");
        assert_eq!(head.matches("content-length: 0\r\n").count(), 1, "{head}");
    }

    #[test]
    fn a_connection_closed_early_is_an_error() {
        let _closed = send(&own(), request(Method::Get, &serve_once(b""))).unwrap_err();
    }

    #[test]
    fn a_truncated_body_is_never_a_whole_response() {
        let url =
            serve_once(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\nconnection: close\r\n\r\nabc");
        match send(&own(), request(Method::Get, &url)) {
            Ok(response) => assert!(!response.body_complete()),
            Err(err) => assert!(
                matches!(err, TransportError::ConnectionReset | TransportError::Io(_)),
                "{err:?}"
            ),
        }
    }

    const MIB: usize = 1024 * 1024;

    /// Half a MiB a second: the floor the upload tests hold a request to, so that a cap that
    /// scales with the body is seconds here and not minutes.
    fn floor() -> std::num::NonZeroU64 {
        std::num::NonZeroU64::new(524_288).expect("nonzero")
    }

    fn upload(url: &str, len: usize) -> HttpRequest {
        HttpRequest::new(
            Method::Put,
            Url::parse(url).expect("url"),
            vec![("content-length", len.to_string())],
            vec![7; len],
        )
    }

    /// The server reads 4 MiB at about 1 MiB a second, so the request takes about 4 s on a
    /// 3 s stall bound (the socket buffers hold some of it, a second's worth at most): it never
    /// stalls, and it is not cut for taking longer than the bound.
    #[test]
    fn an_upload_that_keeps_moving_outlives_the_stall_bound() {
        use crate::transport::slow_servers::serve_paced_reader;
        let (url, served) = serve_paced_reader(4 * MIB, Duration::from_millis(62));
        let transport = ReqwestTransport::new(Duration::from_secs(3))
            .expect("transport")
            .with_floor(floor());
        let response =
            send(&transport, upload(&url, 4 * MIB)).expect("an upload that moves is not a timeout");
        assert_eq!(response.status(), 200);
        assert_eq!(served.join().expect("server"), 4 * MIB);
    }

    /// A server that never reads fails the write at the stall bound, not at the cap the body's
    /// length allows (64 s here).
    #[test]
    fn a_body_the_server_never_reads_times_out_at_the_stall_bound() {
        use crate::transport::slow_servers::{serve_never_reading, timed};
        let (url, release) = serve_never_reading();
        let transport = ReqwestTransport::new(Duration::from_millis(300))
            .expect("transport")
            .with_floor(floor());
        let (err, took) = timed(|| send(&transport, upload(&url, 32 * MIB)).err());
        assert_eq!(err, Some(TransportError::Timeout));
        assert!(took < Duration::from_secs(5), "{took:?}");
        let _released = release.send(());
    }

    /// A body read while it is sent, 32 MiB in pieces of 256 KiB, to a server that never reads.
    struct Pieces(usize);

    impl Chunks for Pieces {
        fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
            let piece = (self.0 > 0).then(|| vec![5_u8; 256 * 1024]);
            self.0 = self.0.saturating_sub(1);
            Box::pin(std::future::ready(Ok(piece)))
        }
    }

    /// The same bound holds for a body read while it is sent: the client stops taking pieces,
    /// and the request fails the stall bound after the last one.
    #[test]
    fn a_streamed_body_the_server_never_reads_times_out_at_the_stall_bound() {
        use crate::transport::slow_servers::{serve_never_reading, timed};
        let (url, release) = serve_never_reading();
        let transport = ReqwestTransport::new(Duration::from_millis(300))
            .expect("transport")
            .with_floor(floor());
        let len = 32 * MIB;
        let request = upload(&url, 0);
        let request = HttpRequest::new(
            Method::Put,
            request.url().clone(),
            vec![("content-length", len.to_string())],
            Vec::new(),
        );
        let mut body = Pieces(128);
        let streamed = StreamedRequest::new(request, u64::try_from(len).expect("len"), &mut body);
        let (err, took) = timed(|| run(transport.send_streamed(streamed)).err());
        assert_eq!(err, Some(TransportError::Timeout));
        assert!(took < Duration::from_secs(5), "{took:?}");
        let _released = release.send(());
    }

    /// A body that fails while it is sent fails the request; it never ends short and clean.
    #[test]
    fn a_streamed_body_that_fails_fails_the_request() {
        struct Fails(bool);
        impl Chunks for Fails {
            fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>> {
                let first = std::mem::replace(&mut self.0, false);
                Box::pin(std::future::ready(if first {
                    Ok(Some(vec![1_u8; 10]))
                } else {
                    Err(TransportError::Io(io::ErrorKind::InvalidData))
                }))
            }
        }
        let (url, served) =
            crate::transport::slow_servers::serve_paced_reader(20, Duration::from_millis(1));
        let request = HttpRequest::new(
            Method::Put,
            Url::parse(&url).expect("url"),
            vec![("content-length", "20".to_owned())],
            Vec::new(),
        );
        let mut body = Fails(true);
        let streamed = StreamedRequest::new(request, 20, &mut body);
        let transport = ReqwestTransport::new(Duration::from_secs(2)).expect("transport");
        let _failed = run(transport.send_streamed(streamed)).unwrap_err();
        assert!(
            served.join().expect("server") < 20,
            "the server never had the whole body"
        );
    }

    /// A server that takes the whole body and never answers fails at the stall bound after it.
    #[test]
    fn a_server_that_never_answers_times_out_at_the_stall_bound() {
        use crate::transport::slow_servers::timed;
        let (url, release) = serve_silence();
        let transport = ReqwestTransport::new(Duration::from_millis(300))
            .expect("transport")
            .with_floor(floor());
        let (err, took) = timed(|| send(&transport, request(Method::Get, &url)).err());
        assert_eq!(err, Some(TransportError::Timeout));
        assert!(took < Duration::from_secs(5), "{took:?}");
        let _released = release.send(());
    }

    /// A download that keeps moving is not cut for taking longer than the stall bound: 1 MiB comes
    /// in 16 KiB pieces 31 ms apart (about 2 s, never less, a sleep does not return early) on a
    /// 1 s bound. The floor is 64 KiB a second so that the whole-request cap (1 s plus 16 s) sits
    /// far from the pacing: at the shared half-MiB floor the cap was 3 s, and a slow timer on a
    /// loaded macOS runner pushed the 2 s of sleeps past it.
    #[test]
    fn a_download_that_keeps_moving_outlives_the_stall_bound() {
        use crate::transport::slow_servers::serve_paced_writer;
        let url = serve_paced_writer(MIB, 16 * 1024, Duration::from_millis(31));
        let transport = ReqwestTransport::new(Duration::from_secs(1))
            .expect("transport")
            .with_floor(std::num::NonZeroU64::new(64 * 1024).expect("nonzero"));
        let response = send(&transport, request(Method::Get, &url))
            .expect("a download that moves is not a timeout");
        assert_eq!(response.body().len(), MIB);
        assert!(response.body_complete());
    }

    #[test]
    fn a_tls_handshake_with_a_plain_server_is_tls() {
        let url = serve_once(OK).replacen("http://", "https://", 1);
        assert_eq!(
            send(&own(), request(Method::Get, &url)).err(),
            Some(TransportError::Tls)
        );
    }

    /// The application's client, polled on the application's multi-threaded runtime.
    #[test]
    fn an_app_client_on_the_app_runtime() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let transport = ReqwestTransport::with_client(app_client(), Duration::from_secs(5));
        let response = runtime
            .block_on(transport.send(request(Method::Get, &serve_once(OK))))
            .expect("send");
        assert_eq!(response.body(), b"hello");
    }
}
