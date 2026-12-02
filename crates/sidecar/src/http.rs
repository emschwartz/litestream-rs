//! The listener on Go's `addr`: `/metrics` ([`crate::metrics`]) and `/healthz`
//! ([`crate::health`]), on a server written by hand over [`TcpListener`] (no new dependency).
//!
//! **The address.** Read as Go reads it (`replicate.go:449-459`): `net.SplitHostPort`, a
//! port required ("must specify port for bind address"), refused at load here rather than
//! after the databases start. The listener binds exactly what the address says, as Go's
//! `ListenAndServe` does: an empty host (`:9090`) is every interface, IPv6 and IPv4 where the
//! system allows, else every IPv4 one; a host name binds the first address it resolves to.
//! Go's log line says `localhost` for an empty host although it binds every interface; this
//! one names the socket actually bound. A port that is taken is logged and the daemon keeps
//! replicating, as Go's goroutine does.
//!
//! **The server.** One accepting thread; each connection gets its own thread, at most
//! [`MAX_CONNECTIONS`] at once. Past that a connection is answered 503 on a thread of its
//! own, at most as many again; past both it is closed unanswered. So at most twice
//! [`MAX_CONNECTIONS`] threads and buffers exist, whatever arrives.
//! One request per connection: the head is read into a fixed [`MAX_REQUEST`]-byte buffer
//! (a longer one is answered 431, so memory per connection never grows), under one
//! [`DEADLINE`] for the whole connection, read from the injected clock: each read and each
//! write, a partial one included, is armed with the time left (never more than the deadline), so
//! a peer that sends or takes a byte at a time cannot hold a place past it, in the head, the
//! reply or the drain after a refusal. A clock stepped back before the connection began ends
//! it; one stepped back after that lengthens it by the step. The body, if any, is never read. Only `GET` of
//! `/metrics` and `/healthz` is served, a query string ignored; another method on them is
//! 405, any other path 404, a request line that is not HTTP/1 is 400. Go's `/debug/pprof`
//! paths are 404 too, with a body naming the decision not to serve them (D161), so an operator
//! who reaches for Go's profiler learns why it is absent. Every response closes the connection.

use lsr_replica::stack;

/// What every `/debug/pprof` path answers: Go serves its profiler there, and litestream-rs
/// does not, by the owner's decision.
pub const PPROF_NOT_SERVED: &str =
    "not found: /debug/pprof is not served by litestream-rs (docs/decisions.md D161)\n";
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use lsr_core::Clock;
use lsr_ltx::Timestamp;

use crate::health::{Board, healthz};
use crate::metrics;

/// Connections served at once.
pub const MAX_CONNECTIONS: usize = 8;
/// The longest request head read.
pub const MAX_REQUEST: usize = 8 * 1024;
/// How long one connection may last, from its accept to its close. A scrape or a health
/// check takes milliseconds; a longer one holds a place that another client needs (#598).
pub(crate) const DEADLINE: Duration = Duration::from_secs(5);
/// The most one write call is given. A blocking write of a large buffer returns only when the
/// peer has taken all of it (or the timeout passes), so the deadline is checked between chunks.
const WRITE_CHUNK: usize = 16 * 1024;
/// What is read and dropped after a refused request, so the close is clean.
const DRAIN: usize = 64 * 1024;

/// Why `addr` cannot be bound as written.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AddrError {
    /// Go's own refusal.
    #[error("must specify port for bind address: {addr:?}")]
    NoPort {
        /// The address.
        addr: String,
    },
    /// The port is not a number (Go would fail to listen, after the databases start, and
    /// keep running without the listener).
    #[error("address {addr:?}: the port is not a number from 0 to 65535: {source}")]
    BadPort {
        /// The address.
        addr: String,
        /// Why the port does not parse.
        source: std::num::ParseIntError,
    },
}

/// Where to listen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// Every interface (an empty host).
    Every {
        /// The port.
        port: u16,
    },
    /// One host.
    Host {
        /// The host, without brackets.
        host: String,
        /// The port.
        port: u16,
    },
}

/// Go's `net.SplitHostPort`, then Go's port check, then a numeric port.
///
/// # Errors
/// [`AddrError`].
pub(crate) fn target(addr: &str) -> Result<Target, AddrError> {
    // Go discards SplitHostPort's error and sees an empty port: every malformed address
    // gets Go's one message.
    let no_port = || AddrError::NoPort {
        addr: addr.to_owned(),
    };
    let (host, port) = split_host_port(addr).ok_or_else(no_port)?;
    if port.is_empty() {
        return Err(no_port());
    }
    let port = port.parse().map_err(|source| AddrError::BadPort {
        addr: addr.to_owned(),
        source,
    })?;
    Ok(if host.is_empty() {
        Target::Every { port }
    } else {
        Target::Host {
            host: host.to_owned(),
            port,
        }
    })
}

/// Go's `net.SplitHostPort`: `host:port` or `[host]:port`, one colon outside brackets.
fn split_host_port(addr: &str) -> Option<(&str, &str)> {
    let (host, port) = if let Some(rest) = addr.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        (host, after.strip_prefix(':')?)
    } else {
        let (host, port) = addr.rsplit_once(':')?;
        if host.contains(':') {
            return None;
        }
        (host, port)
    };
    if host.contains(['[', ']']) || port.contains(['[', ']']) {
        return None;
    }
    Some((host, port))
}

/// Binds `target` and serves on a thread of its own; the address actually bound.
///
/// # Errors
/// The bind or the thread failed.
pub(crate) fn serve(
    target: &Target,
    board: Board,
    clock: Arc<dyn Clock>,
) -> io::Result<SocketAddr> {
    let listener = match target {
        Target::Every { port } => {
            TcpListener::bind(("::", *port)).or_else(|_v6| TcpListener::bind(("0.0.0.0", *port)))?
        }
        Target::Host { host, port } => TcpListener::bind((host.as_str(), *port))?,
    };
    let local = listener.local_addr()?;
    stack::spawn("lsr-http", stack::WAIT_STACK, move || {
        accept(&listener, &board, &clock);
    })?;
    Ok(local)
}

/// One connection's place among [`MAX_CONNECTIONS`], given back on drop.
struct Slot(Arc<AtomicUsize>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Slot {
    fn take(count: &Arc<AtomicUsize>) -> Option<Self> {
        if count.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
            count.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Self(Arc::clone(count)))
    }

    /// Runs `work` on a thread of its own that holds this place until it ends.
    fn run(self, work: impl FnOnce() + Send + 'static) {
        let spawned = stack::spawn("lsr-http-conn", stack::WAIT_STACK, move || {
            let _slot = self;
            work();
        });
        if spawned.is_err() {
            // The thread could not start; the place came back with the closure.
        }
    }
}

/// Serves each connection on its own thread; past [`MAX_CONNECTIONS`], answers 503 on one of
/// at most as many more (an answer drains what the peer sends, which must not hold up the
/// accepting thread); past both, closes the connection unanswered.
fn accept(listener: &TcpListener, board: &Board, clock: &Arc<dyn Clock>) {
    let live = Arc::new(AtomicUsize::new(0));
    let refusing = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        // A failed accept (the peer gave up first) leaves nothing to answer.
        let Ok(mut stream) = stream else { continue };
        if let Some(slot) = Slot::take(&live) {
            let (board, clock) = (board.clone(), Arc::clone(clock));
            slot.run(move || handle(stream, &board, &*clock));
        } else if let Some(slot) = Slot::take(&refusing) {
            let clock = Arc::clone(clock);
            slot.run(move || {
                refuse(
                    &mut stream,
                    503,
                    "too many connections\n",
                    &Deadline::new(&*clock),
                );
            });
        }
    }
}

/// The end of one connection's life, by the injected clock.
struct Deadline<'a> {
    clock: &'a dyn Clock,
    start: Timestamp,
}

impl<'a> Deadline<'a> {
    fn new(clock: &'a dyn Clock) -> Self {
        Self {
            clock,
            start: clock.now(),
        }
    }

    /// Limits the stream's next read and write to the time left; false when none is. A clock
    /// that reads earlier than the start has stepped back: the connection ends rather than
    /// gain the time of the step, and no wait exceeds [`DEADLINE`].
    fn arm(&self, stream: &TcpStream) -> bool {
        let now = self.clock.now();
        let left = DEADLINE.saturating_sub(now.saturating_duration_since(self.start));
        now >= self.start
            && !left.is_zero()
            && stream.set_read_timeout(Some(left)).is_ok()
            && stream.set_write_timeout(Some(left)).is_ok()
    }
}

/// Answers `status` and closes cleanly: what the peer still sends is read (up to [`DRAIN`])
/// and dropped while the deadline allows, so the close is not a reset that loses the answer.
fn refuse(stream: &mut TcpStream, status: u16, body: &str, deadline: &Deadline<'_>) {
    if !deadline.arm(stream) {
        return;
    }
    respond(
        stream,
        status,
        "text/plain; charset=utf-8",
        &[],
        body,
        deadline,
    );
    let mut scratch = [0_u8; 1024];
    let mut left = DRAIN;
    while left > 0 && deadline.arm(stream) {
        match stream.read(&mut scratch) {
            Ok(0) | Err(_) => break,
            Ok(n) => left = left.saturating_sub(n),
        }
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

/// Writes all of `bytes` while the deadline allows; false when it ran out or the write failed.
fn write_all(stream: &mut TcpStream, mut bytes: &[u8], deadline: &Deadline<'_>) -> bool {
    while !bytes.is_empty() {
        if !deadline.arm(stream) {
            return false;
        }
        let chunk = bytes.get(..WRITE_CHUNK).unwrap_or(bytes);
        match stream.write(chunk) {
            Ok(0) => return false,
            Ok(n) => bytes = bytes.get(n..).unwrap_or_default(),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
    true
}

fn respond(
    stream: &mut TcpStream,
    status: u16,
    kind: &str,
    extra: &[&str],
    body: &str,
    deadline: &Deadline<'_>,
) {
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n",
        reason(status),
        body.len()
    );
    for line in extra {
        head.push_str(line);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    // Each write is armed with the time left: a peer that takes the reply a few bytes at a time
    // gets no fresh timeout per partial write. A peer that went away or ran out the deadline
    // has no one to tell.
    if write_all(stream, head.as_bytes(), deadline) {
        write_all(stream, body.as_bytes(), deadline);
    }
    if stream.shutdown(Shutdown::Write).is_err() {
        // Already closed.
    }
}

/// How the request head ended.
enum Head {
    /// The head, up to the blank line.
    Complete(usize),
    /// The buffer filled first.
    TooLarge,
    /// The peer closed, or a read failed or timed out.
    Gone,
}

fn read_head(stream: &mut TcpStream, buf: &mut [u8; MAX_REQUEST], deadline: &Deadline<'_>) -> Head {
    let mut len = 0;
    loop {
        if !deadline.arm(stream) {
            return Head::Gone;
        }
        let Some(free) = buf.get_mut(len..).filter(|free| !free.is_empty()) else {
            return Head::TooLarge;
        };
        match stream.read(free) {
            Ok(0) | Err(_) => return Head::Gone,
            Ok(n) => len = len.saturating_add(n),
        }
        let read = buf.get(..len).unwrap_or_default();
        if let Some(end) = read.windows(4).position(|w| w == b"\r\n\r\n") {
            return Head::Complete(end);
        }
    }
}

fn handle(mut stream: TcpStream, board: &Board, clock: &dyn Clock) {
    let deadline = Deadline::new(clock);
    let mut buf = [0_u8; MAX_REQUEST];
    let end = match read_head(&mut stream, &mut buf, &deadline) {
        Head::Complete(end) => end,
        Head::TooLarge => {
            return refuse(&mut stream, 431, "request head too large\n", &deadline);
        }
        Head::Gone => return,
    };
    let head = buf.get(..end).unwrap_or_default();
    let line = head.split(|b| *b == b'\n').next().unwrap_or_default();
    let line = String::from_utf8_lossy(line);
    let mut parts = line.trim_end_matches('\r').split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return refuse(&mut stream, 400, "bad request line\n", &deadline);
    };
    if !version.starts_with("HTTP/1.") {
        return refuse(&mut stream, 400, "only HTTP/1 is served\n", &deadline);
    }
    let path = target.split_once('?').map_or(target, |(path, _)| path);
    if path == "/debug/pprof" || path.starts_with("/debug/pprof/") {
        return refuse(&mut stream, 404, PPROF_NOT_SERVED, &deadline);
    }
    if path != "/metrics" && path != "/healthz" {
        return refuse(
            &mut stream,
            404,
            "not found: /metrics and /healthz are served\n",
            &deadline,
        );
    }
    if method != "GET" {
        respond(
            &mut stream,
            405,
            "text/plain; charset=utf-8",
            &["Allow: GET"],
            "GET only\n",
            &deadline,
        );
        return;
    }
    let views = board.views();
    let now = clock.now();
    if path == "/metrics" {
        let body = metrics::render(&views, now);
        respond(
            &mut stream,
            200,
            "text/plain; version=0.0.4; charset=utf-8",
            &[],
            &body,
            &deadline,
        );
    } else {
        let (up, body) = healthz(&views, now);
        let status = if up { 200 } else { 503 };
        respond(
            &mut stream,
            status,
            "application/json",
            &[],
            &body,
            &deadline,
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use lsr_core::FakeClock;

    use super::*;

    /// A connected pair: the server's end and the peer's.
    fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        (listener.accept().unwrap().0, peer)
    }

    /// A peer that sends one byte after the deadline has passed gets nothing more from the
    /// server: the head read gives up. Without the connection deadline the read waits for
    /// the next byte, and the five seconds the test allows it (a wait that only a failure
    /// reaches) run out.
    #[test]
    fn a_head_that_trickles_past_the_deadline_is_dropped() {
        let clock = FakeClock::new(Timestamp::from_unix_millis(1_000_000));
        let deadline = Deadline::new(&clock);
        let (mut server, mut peer) = pair();
        let (done, result) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                let mut buf = [0_u8; MAX_REQUEST];
                let head = read_head(&mut server, &mut buf, &deadline);
                done.send(matches!(head, Head::Gone)).unwrap();
            });
            peer.write_all(b"GET /metrics HT").unwrap();
            clock.advance(DEADLINE);
            peer.write_all(b"T").unwrap();
            let gave_up = result.recv_timeout(Duration::from_secs(2));
            assert_eq!(gave_up, Ok(true), "the head read outlived the deadline");
        });
    }

    /// A peer that reads the reply slowly cannot hold the connection past the deadline: once
    /// the clock is past it, the next partial write ends the reply. A reply far larger than
    /// the socket buffers blocks the write until the peer reads; without a deadline check
    /// between writes each partial write is waited for afresh, and the two seconds the test
    /// allows (a wait that only a failure reaches) run out.
    #[test]
    fn a_reply_a_peer_reads_slowly_is_dropped_at_the_deadline() {
        let clock = FakeClock::new(Timestamp::from_unix_millis(1_000_000));
        let deadline = Deadline::new(&clock);
        let (mut server, mut peer) = pair();
        let body = "x".repeat(16 * 1024 * 1024);
        let (done, result) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                respond(&mut server, 200, "text/plain", &[], &body, &deadline);
                done.send(()).unwrap();
            });
            let mut chunk = [0_u8; 64 * 1024];
            peer.read_exact(&mut chunk).unwrap();
            clock.advance(DEADLINE);
            // How much the sockets had buffered differs by system, so read to the end: a reply
            // cut at the deadline is short, one that outlived it is whole.
            let mut rest = Vec::new();
            peer.read_to_end(&mut rest).unwrap();
            result.recv().unwrap();
            assert!(
                chunk.len() + rest.len() < body.len(),
                "the reply outlived the deadline"
            );
        });
    }

    /// A clock stepped back must not lengthen the connection: the read ends at once.
    #[test]
    fn a_clock_stepped_back_ends_the_connection() {
        let clock = FakeClock::new(Timestamp::from_unix_millis(1_000_000));
        let deadline = Deadline::new(&clock);
        clock.set(Timestamp::from_unix_millis(1_000_000 - 3_600_000));
        let (server, _peer) = pair();
        assert!(!deadline.arm(&server));
        clock.set(Timestamp::from_unix_millis(1_000_000));
        assert!(deadline.arm(&server));
        assert_eq!(server.read_timeout().unwrap(), Some(DEADLINE));
    }

    /// The drain after a refusal ends at the deadline too, not after 64 KiB of trickle.
    #[test]
    fn a_drain_that_trickles_past_the_deadline_ends() {
        let clock = FakeClock::new(Timestamp::from_unix_millis(1_000_000));
        let deadline = Deadline::new(&clock);
        let (mut server, mut peer) = pair();
        let (done, result) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                refuse(&mut server, 404, "no\n", &deadline);
                done.send(()).unwrap();
            });
            let mut answer = [0_u8; 1];
            peer.read_exact(&mut answer).unwrap();
            clock.advance(DEADLINE);
            peer.write_all(b"x").unwrap();
            let ended = result.recv_timeout(Duration::from_secs(2));
            assert_eq!(ended, Ok(()), "the drain outlived the deadline");
        });
    }

    /// Go's `net.SplitHostPort` and its port check, as `replicate.go:449-452` applies them.
    #[test]
    fn the_address_is_read_as_go_reads_it() {
        assert_eq!(target(":9090"), Ok(Target::Every { port: 9090 }));
        assert_eq!(
            target("127.0.0.1:0"),
            Ok(Target::Host {
                host: "127.0.0.1".to_owned(),
                port: 0
            })
        );
        assert_eq!(
            target("[::1]:9090"),
            Ok(Target::Host {
                host: "::1".to_owned(),
                port: 9090
            })
        );
        for bad in [
            "localhost:",
            ":",
            "localhost",
            "::1:9090",
            "[::1]9090",
            "[a]:[b]",
        ] {
            assert!(
                matches!(target(bad), Err(AddrError::NoPort { .. })),
                "{bad}"
            );
        }
        for bad in ["a:b", "host:99999"] {
            assert!(
                matches!(target(bad), Err(AddrError::BadPort { .. })),
                "{bad}"
            );
        }
    }
}
