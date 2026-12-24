//! The seam between the sans-IO code and a real HTTP client.
//!
//! A [`Transport`] sends one [`HttpRequest`] and returns the response it got,
//! whatever the status. Only a failure to get a response at all is an error,
//! and [`TransportError`] carries kinds only, never a URL, a header or a body.
//!
//! Every method returns a future and names no runtime. The socket client
//! ([`ReqwestTransport`](crate::ReqwestTransport)) needs Tokio's: its futures are polled inside
//! the replicator thread's runtime (`lsr-replica`) or the application's. The in-memory and
//! fault-injecting transports answer at once, so the simulator polls them with a no-op waker.
//!
//! The parts of an upload run beside the call that started them: [`Transport::spawn`] takes a
//! part's work as a task. The socket client spawns it on the runtime polling the store; the
//! default runs it before `spawn` returns, so the in-memory and fault-injecting transports send
//! one request at a time, in order; [`Manual`] (tests and the simulator) keeps every task until
//! it is told which one lands, so a test decides the order parts end in.

use std::fmt;
use std::future::Future;
use std::io;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use lsr_core::BoxFuture;
use thiserror::Error;

use crate::request::HttpRequest;

/// The body of a [`StreamedRequest`], handed over a piece at a time.
pub trait Chunks: Send {
    /// The next piece of the body; `None` once it is whole.
    ///
    /// # Errors
    /// [`TransportError`] when the body cannot be made: the request must then fail, never end
    /// short of the length it declared.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, TransportError>>;
}

/// A write whose body is read while it is sent: a part, or a small object, that the upload
/// did not keep and reads again from its source (`again.rs`). The request carries every
/// header to send, `Content-Length` among them, and no body of its own.
pub struct StreamedRequest<'a> {
    request: HttpRequest,
    len: u64,
    body: &'a mut dyn Chunks,
}

impl<'a> StreamedRequest<'a> {
    /// `request`, to be sent with the `len` bytes `body` yields.
    pub(crate) fn new(request: HttpRequest, len: u64, body: &'a mut dyn Chunks) -> Self {
        Self { request, len, body }
    }

    /// The request: method, URL and headers. Its own body is empty.
    #[must_use]
    pub fn request(&self) -> &HttpRequest {
        &self.request
    }

    /// How many bytes the body is: the `Content-Length` the request declares.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether the body is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The request and its body, apart.
    pub fn into_parts(self) -> (HttpRequest, &'a mut dyn Chunks) {
        (self.request, self.body)
    }

    /// The same request with its body read whole into memory, for a transport that sends
    /// only buffers.
    ///
    /// # Errors
    /// The body's own failure, [`TransportError::Io`] with `UnexpectedEof` when it ended before
    /// its length or ran past it, or `OutOfMemory` when there is no room for it.
    pub async fn into_buffered(self) -> Result<HttpRequest, TransportError> {
        let Self {
            mut request,
            len,
            body,
        } = self;
        let room =
            usize::try_from(len).map_err(|_wide| TransportError::Io(io::ErrorKind::OutOfMemory))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(room)
            .map_err(|_full| TransportError::Io(io::ErrorKind::OutOfMemory))?;
        while let Some(piece) = body.next().await? {
            if piece.len() > room.saturating_sub(bytes.len()) {
                return Err(TransportError::Io(io::ErrorKind::UnexpectedEof));
            }
            bytes.extend_from_slice(&piece);
        }
        if bytes.len() != room {
            return Err(TransportError::Io(io::ErrorKind::UnexpectedEof));
        }
        request.set_body(bytes);
        Ok(request)
    }
}

impl fmt::Debug for StreamedRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamedRequest")
            .field("request", &self.request)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

/// A response as received: status, headers, body.
#[derive(Clone, PartialEq, Eq)]
pub struct HttpResponse {
    status: u16,
    // The fault layer rewrites a response it forwarded.
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
    pub(crate) body_complete: bool,
}

impl HttpResponse {
    /// A response. `body_complete` is `false` when the connection ended before
    /// the body reached its `Content-Length`.
    #[must_use]
    pub fn new(
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
        body_complete: bool,
    ) -> Self {
        Self {
            status,
            headers,
            body,
            body_complete,
        }
    }

    /// The HTTP status.
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The first header named `name`, compared case-insensitively.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(have, _)| have.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The body.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// The body, moved out of the response: a caller that keeps it need not copy it.
    #[must_use]
    pub fn into_body(self) -> Vec<u8> {
        self.body
    }

    /// Every header, as received.
    #[must_use]
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    /// Whether the whole body arrived.
    #[must_use]
    pub fn body_complete(&self) -> bool {
        self.body_complete
    }
}

/// Prints the status and the body length: headers carry ETags and metadata,
/// bodies carry listings.
impl fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .field("body_complete", &self.body_complete)
            .finish_non_exhaustive()
    }
}

/// A response body read while the caller uses it ([`Transport::open`]).
pub trait Body: Send + Sync {
    /// Up to `buf.len()` more bytes; 0 only at the end of the body, which may be short of the
    /// length the response declared when the connection ended early.
    ///
    /// # Errors
    /// [`TransportError`]: the connection failed, or the body passed its time bound.
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>>;
}

/// A body already held whole: [`Transport::open`]'s default.
struct Held(io::Cursor<Vec<u8>>);

impl Body for Held {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        let read = io::Read::read(&mut self.0, buf).map_err(|err| TransportError::Io(err.kind()));
        Box::pin(std::future::ready(read))
    }
}

/// What [`Transport::open`] got: the status and headers (an empty body), and the body to read.
/// The body borrows nothing, so a reader can hold it between ticks (a compaction part-way).
pub type Opened = (HttpResponse, Box<dyn Body>);

/// Why no response came back.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum TransportError {
    /// The request's deadline passed.
    #[error("request timed out")]
    Timeout,
    /// The peer reset or closed the connection.
    #[error("connection reset")]
    ConnectionReset,
    /// No connection could be made (DNS, refused, unreachable).
    #[error("could not connect")]
    Connect,
    /// The TLS handshake or certificate check failed.
    #[error("tls failure")]
    Tls,
    /// Any other I/O failure, by kind.
    #[error("i/o error ({0})")]
    Io(io::ErrorKind),
}

/// How long a request may take, by what it moves rather than by the clock alone.
///
/// A request fails as [`TransportError::Timeout`] when it makes no progress for `stall`: no
/// connection, no response head after its body was sent, or (where the client can tell) no write
/// or read. Progress is not enough on its own, because a peer that takes a byte a minute never
/// stalls, so a whole request also has a cap: `stall` plus the time the bytes it moves need at `floor`
/// bytes a second: an upload's body, a download's declared length. A request that moves no bytes
/// is capped at `stall`, as it was when one deadline bounded every request (D235).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Bounds {
    stall: Duration,
    floor: NonZeroU64,
}

impl Bounds {
    /// The slowest upload that is not a failure: 16 KiB a second, so a 5 MiB part may take
    /// 320 s and a 64 MiB one about 68 minutes (Go has no floor, only 24 hours in all).
    const DEFAULT_FLOOR: NonZeroU64 = NonZeroU64::MIN.saturating_add(16 * 1024 - 1);

    /// Bounds that fail a request after `stall` without progress.
    pub(crate) const fn new(stall: Duration) -> Self {
        Self {
            stall,
            floor: Self::DEFAULT_FLOOR,
        }
    }

    /// The same bounds with a different floor, for a test that cannot wait minutes.
    #[cfg(test)]
    pub(crate) const fn with_floor(self, bytes_per_second: NonZeroU64) -> Self {
        Self {
            floor: bytes_per_second,
            ..self
        }
    }

    /// How long a request may go without progress.
    pub(crate) const fn stall(self) -> Duration {
        self.stall
    }

    /// The most a request with a body of `body_len` bytes may take in all.
    pub(crate) fn cap(self, body_len: u64) -> Duration {
        let nanos = u128::from(body_len)
            .saturating_mul(1_000_000_000)
            .checked_div(u128::from(self.floor.get()))
            .unwrap_or(u128::MAX);
        self.stall.saturating_add(Duration::from_nanos(
            u64::try_from(nanos).unwrap_or(u64::MAX),
        ))
    }
}

/// The time a response body may take from its head, for the length it declares
/// ([`Bounds::cap`]). Checked between reads: a body that stops moving fails at the client's
/// own stall bound instead.
pub(crate) struct BodyCap {
    began: std::time::Instant,
    allowed: Duration,
}

impl BodyCap {
    /// Starts the clock for a body of `declared` bytes.
    #[expect(
        clippy::disallowed_methods,
        reason = "a socket timeout runs on the real clock, which no injected clock reaches"
    )]
    pub(crate) fn start(bounds: Bounds, declared: u64) -> Self {
        Self {
            began: std::time::Instant::now(),
            allowed: bounds.cap(declared),
        }
    }

    /// [`TransportError::Timeout`] once the body has taken longer than it may.
    pub(crate) fn check(&self) -> Result<(), TransportError> {
        if self.began.elapsed() > self.allowed {
            Err(TransportError::Timeout)
        } else {
            Ok(())
        }
    }
}

/// The length a response declares and whether it has a body at all, for a client that reads
/// whole answers.
#[derive(Clone, Copy)]
pub(crate) struct Declared {
    len: Option<u64>,
    /// A HEAD answer declares the length of a body it does not send.
    head_only: bool,
}

impl Declared {
    pub(crate) const fn new(len: Option<u64>, head_only: bool) -> Self {
        Self { len, head_only }
    }

    /// The bytes to expect, at most `MAX_BODY`.
    pub(crate) fn expected(self) -> u64 {
        self.len
            .filter(|_| !self.head_only)
            .map_or(0, |n| n.min(MAX_BODY))
    }

    /// Whether `body_len` bytes are all the answer declared.
    pub(crate) fn complete(self, body_len: usize) -> bool {
        self.head_only || self.len.is_none_or(|n| u64::try_from(body_len) == Ok(n))
    }
}

/// The largest response body held whole: twice the largest ranged read (a test pins
/// the relation), which is room for a listing page or a delete result and no more. A
/// streamed body ([`Transport::open`]) is read a piece at a time and has no such limit.
pub(crate) const MAX_BODY: u64 = 33_554_432;

/// Maps an I/O failure kind to a transport kind, for every [`Transport`] built on sockets.
pub(crate) fn map_io(kind: io::ErrorKind) -> TransportError {
    if matches!(kind, io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock) {
        TransportError::Timeout
    } else if matches!(
        kind,
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    ) {
        TransportError::ConnectionReset
    } else if matches!(
        kind,
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::NotConnected
            | io::ErrorKind::AddrNotAvailable
    ) {
        TransportError::Connect
    } else {
        TransportError::Io(kind)
    }
}

/// One part's work, as [`Transport::spawn`] takes it: send the part, report the answer to its
/// upload. It reports its own end; nothing comes back through the transport.
pub type Task = BoxFuture<'static, ()>;

/// An HTTP client. It follows no redirects and retries nothing: both are decisions for the
/// layers above.
pub trait Transport: Send + Sync + 'static {
    /// Sends `request`.
    ///
    /// # Errors
    /// [`TransportError`] when no response arrived.
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>>;

    /// Sends a GET whose answer's body the caller reads as it uses it, however long it is: a
    /// restore's whole object. A transport over sockets overrides it, so the body is read from
    /// the connection, bounded by progress and by its declared length at the floor rate, never
    /// by `MAX_BODY`. The default answers with [`Self::send`], the body held whole: what the
    /// in-memory and fault-injecting transports need.
    ///
    /// # Errors
    /// [`TransportError`] when no response arrived.
    fn open(&self, request: HttpRequest) -> BoxFuture<'_, Result<Opened, TransportError>> {
        Box::pin(async move {
            let mut response = self.send(request).await?;
            let body = std::mem::take(&mut response.body);
            // The head is whole; a body cut short shows as fewer bytes than declared.
            response.body_complete = true;
            let body: Box<dyn Body> = Box::new(Held(io::Cursor::new(body)));
            Ok((response, body))
        })
    }

    /// [`Self::send`] for a request whose body is read while it is sent. The default reads
    /// the body whole and sends it as any request, so a transport that does not override it
    /// sends what it always sent and holds one body for it.
    ///
    /// # Errors
    /// [`TransportError`] when no response arrived, or the body's own failure: the request is
    /// then not sent, or ends short of the length it declared.
    fn send_streamed<'a>(
        &'a self,
        request: StreamedRequest<'a>,
    ) -> BoxFuture<'a, Result<HttpResponse, TransportError>> {
        Box::pin(async move { self.send(request.into_buffered().await?).await })
    }

    /// Waits `wait`, between the attempts of a multipart upload's request (`multipart.rs`). The default waits for
    /// nothing, so the in-memory and fault-injecting transports stay deterministic and a test
    /// records the waits instead; the socket client sleeps on its runtime's timer.
    fn pause(&self, wait: Duration) -> BoxFuture<'_, ()> {
        let _ = wait;
        Box::pin(std::future::ready(()))
    }

    /// Runs a part's `task` beside the call that started it, without waiting for it: the upload
    /// bounds how many it has started (`upload.rs`). The default runs it before returning
    /// ([`run_inline`]).
    fn spawn(&self, task: Task) {
        run_inline(task);
    }

    /// Runs one started task on the caller when this transport has nothing else that will;
    /// `false` when it ran none. A caller about to wait for a part asks this first, so the wait
    /// cannot outlast the work. The default has nothing to run: its tasks ran in `spawn`.
    fn help(&self) -> bool {
        false
    }
}

/// Runs `task` to its end on the calling thread, parking it while the task waits. For a
/// transport with no runtime of its own (an in-memory store, the simulator's): what such a task
/// waits on is a source that yields, which wakes it at once. A task waiting on a runtime's I/O
/// would park this thread for good, so a socket client spawns onto its runtime instead.
pub fn run_inline(mut task: Task) {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    while task.as_mut().poll(&mut cx).is_pending() {
        std::thread::park();
    }
}

/// Wakes the thread [`run_inline`] parked.
struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs `future` to its end for a caller that cannot wait on it, the credential chain's
/// sources, on a thread of its own with a current-thread runtime of its own: the chain is asked
/// from inside the store's futures, where the runtime that polls them cannot be blocked on.
/// A runtime that cannot start, or a future that panics, is a failure of the request.
pub(crate) fn block<T: Send>(
    future: impl Future<Output = Result<T, TransportError>> + Send,
) -> Result<T, TransportError> {
    std::thread::scope(|scope| {
        let ran = scope.spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| TransportError::Io(err.kind()))?
                .block_on(future)
        });
        ran.join()
            .unwrap_or(Err(TransportError::Io(io::ErrorKind::Other)))
    })
}

/// Which of the tasks started, counted from zero, lands next.
#[cfg(any(test, feature = "testing"))]
type Pick = Box<dyn FnMut(usize) -> usize + Send>;

/// Parts a test drives: every task waits until the test, or a caller that waits for a part,
/// lands one. A transport hands its tasks here from [`Transport::spawn`] and asks
/// [`Manual::help`] from [`Transport::help`].
#[cfg(any(test, feature = "testing"))]
pub struct Manual {
    tasks: std::sync::Mutex<std::collections::VecDeque<Task>>,
    pick: std::sync::Mutex<Pick>,
}

#[cfg(any(test, feature = "testing"))]
impl fmt::Debug for Manual {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Manual")
            .field("started", &self.started())
            .finish_non_exhaustive()
    }
}

#[cfg(any(test, feature = "testing"))]
impl Manual {
    /// Tasks whose waiting callers land the one `pick` names, given how many are started
    /// (taken modulo that count).
    #[must_use]
    pub fn new(pick: impl FnMut(usize) -> usize + Send + 'static) -> Self {
        Self {
            tasks: std::sync::Mutex::new(std::collections::VecDeque::new()),
            pick: std::sync::Mutex::new(Box::new(pick)),
        }
    }

    fn tasks(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<Task>> {
        self.tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Keeps `task` until it is landed or lost.
    pub fn start(&self, task: Task) {
        self.tasks().push_back(task);
    }

    /// How many tasks are started and have not run.
    #[must_use]
    pub fn started(&self) -> usize {
        self.tasks().len()
    }

    /// Runs the task at `at`, counted from zero in the order they were started; `false` when
    /// there is none.
    pub fn land(&self, at: usize) -> bool {
        self.take(at).map(run_inline).is_some()
    }

    /// Takes the task at `at` for the caller to run as it likes.
    pub fn take(&self, at: usize) -> Option<Task> {
        self.tasks().remove(at)
    }

    /// Drops the task at `at` without running it, as a process killed before the request
    /// left would; `false` when there is none.
    pub fn lose(&self, at: usize) -> bool {
        self.take(at).is_some()
    }

    /// Lands the task the pick names; `false` when none is started.
    pub fn help(&self) -> bool {
        let started = self.started();
        let Some(count) = std::num::NonZeroUsize::new(started) else {
            return false;
        };
        let at = (self
            .pick
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))(started)
        .checked_rem(count.get());
        at.is_some_and(|at| self.land(at))
    }
}

#[cfg(test)]
pub(crate) mod slow_servers;
#[cfg(test)]
pub(crate) mod wire_proof;

#[cfg(test)]
mod tests {
    use lsr_core::ReadLen;

    use super::*;

    #[test]
    fn body_cap_is_twice_the_largest_read() {
        assert_eq!(MAX_BODY, 2 * u64::from(ReadLen::MAX_RAW));
    }

    #[test]
    fn a_requests_cap_grows_with_its_body_at_the_floor() {
        let bounds = Bounds::new(Duration::from_secs(60));
        assert_eq!(bounds.stall(), Duration::from_secs(60));
        assert_eq!(bounds.cap(0), Duration::from_secs(60));
        assert_eq!(bounds.cap(5 * 1024 * 1024), Duration::from_secs(380));
        let fast = bounds.with_floor(NonZeroU64::new(1_000_000).expect("nonzero"));
        assert_eq!(fast.cap(1_500_000), Duration::from_millis(61_500));
        // A restore streams a 4 GiB snapshot in one GET: 2^32 bytes at 16 KiB a second is
        // 262 144 s (about 73 hours) past the stall bound, so only a stall or a crawl cuts it.
        assert_eq!(bounds.cap(4 << 30), Duration::from_secs(60 + 262_144));
        // A length no body has saturates instead of wrapping.
        assert!(fast.cap(u64::MAX) > Duration::from_secs(1_000_000_000));
    }

    #[test]
    fn io_kinds_map_to_transport_kinds() {
        assert_eq!(map_io(io::ErrorKind::TimedOut), TransportError::Timeout);
        assert_eq!(
            map_io(io::ErrorKind::BrokenPipe),
            TransportError::ConnectionReset
        );
        assert_eq!(
            map_io(io::ErrorKind::ConnectionRefused),
            TransportError::Connect
        );
        assert_eq!(
            map_io(io::ErrorKind::PermissionDenied),
            TransportError::Io(io::ErrorKind::PermissionDenied)
        );
    }
}

#[cfg(test)]
mod manual_tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn manual_tasks_land_what_they_are_told_to_and_lose_what_they_are_told_to() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let task = |n: u8| -> Task {
            let order = Arc::clone(&order);
            Box::pin(async move { order.lock().unwrap().push(n) })
        };
        // A waiting caller lands the newest.
        let manual = Manual::new(|started| started - 1);
        for n in 1..=4 {
            manual.start(task(n));
        }
        assert_eq!(manual.started(), 4);
        assert!(manual.land(1));
        assert!(manual.lose(0));
        assert!(manual.help());
        assert!(manual.help());
        assert!(!manual.help());
        assert!(!manual.land(0));
        assert_eq!(*order.lock().unwrap(), [2, 4, 3]);
    }
}
