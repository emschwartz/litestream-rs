//! [`S3Stream`]: an object from an offset to its end as one GET, its body read as the
//! caller takes pieces ([`ObjectStore::read_stream`](lsr_core::ObjectStore::read_stream)).
//!
//! The GET goes out at the first piece. A success's body is read from the connection a piece
//! at a time, so memory is one piece whatever the object's size, and the transport bounds the
//! body by progress and by its declared length at the floor rate (`Bounds`), never by
//! `MAX_BODY`. Any other answer is read whole by the SDK and judged as a ranged read's is. The body must
//! reach the length it declared: a connection that ends before is `Transient`, never the end
//! of the object, so a retry goes on from the bytes already handed out instead of taking a
//! short file. A server that ignores the `Range` of a stream opened past the start sends the
//! whole object, and the bytes before the offset are skipped.

use futures_util::FutureExt as _;
use std::io;
use std::sync::Arc;

use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use lsr_core::{BoxFuture, FileKey, ReadLen, ReadStream, SPAN_TO_END, StoreError, StoreOp};
use tokio::sync::mpsc;

use super::Inner;
use crate::sdk::{body_failure, failure};
use crate::transport::Transport;

/// One object read through one GET. It borrows nothing, so a reader can hold it between
/// ticks ([`ObjectStore::hold_stream`](lsr_core::ObjectStore::hold_stream)).
pub(crate) struct S3Stream<T> {
    inner: Arc<Inner<T>>,
    key: FileKey,
    from: u64,
    /// Where it ends (exclusive) for a span, `None` for the rest of the object.
    end: Option<u64>,
    state: State,
}

enum State {
    Unsent,
    /// The body, and how much of it the response declared that is still to come.
    Open {
        body: Opened,
        left: Option<u64>,
    },
    /// The object ended, or a failure spent the stream.
    Done,
}

impl<T: Transport> S3Stream<T> {
    pub(crate) const fn new(inner: Arc<Inner<T>>, key: FileKey, from: u64) -> Self {
        Self {
            inner,
            key,
            from,
            end: None,
            state: State::Unsent,
        }
    }

    /// Bytes `from` to `end` (exclusive) through one GET.
    pub(crate) const fn span(inner: Arc<Inner<T>>, key: FileKey, from: u64, end: u64) -> Self {
        Self {
            inner,
            key,
            from,
            end: Some(end),
            state: State::Unsent,
        }
    }

    async fn open(&self) -> Result<State, StoreError> {
        let op = StoreOp::Read;
        let key = self.key;
        // No `Range` from the first byte to the end, as Go's whole-object GET sends; an empty
        // span asks for its first byte.
        let range = match self.end {
            None => (self.from > 0).then(|| format!("bytes={}-", self.from)),
            Some(end) => Some(format!(
                "bytes={}-{}",
                self.from,
                end.saturating_sub(1).max(self.from)
            )),
        };
        self.inner.ready(op).await?;
        let got = self
            .inner
            .s3()
            .get_object()
            .bucket(self.inner.bucket())
            .key(self.inner.object(&key))
            .set_range(range)
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err));
        let Some((partial, out)) = Inner::<T>::range_head(&key, self.from, got)? else {
            return Ok(State::Done);
        };
        let mut left = out.content_length().and_then(|len| u64::try_from(len).ok());
        let mut body = Opened {
            stream: out.body,
            rest: Bytes::new(),
        };
        if !partial && self.from > 0 {
            // A server that ignored the Range header sends the whole object.
            body.consume(self.from, |_| {}).await?;
            left = left.map(|declared| declared.saturating_sub(self.from));
        }
        if let Some(end) = self.end {
            // A whole object sent for a span runs past it: what is past `end` is never read.
            let span = end.saturating_sub(self.from);
            left = Some(left.map_or(span, |left| left.min(span)));
        }
        Ok(State::Open { body, left })
    }

    /// The next `len` bytes, fewer only at the end.
    async fn piece(&mut self, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        if matches!(self.state, State::Unsent) {
            // A failed open spends the stream: the caller opens another.
            self.state = State::Done;
            self.state = self.open().await?;
        }
        let State::Open { body, left } = &mut self.state else {
            return Ok(Vec::new());
        };
        let want = left.map_or(len.get(), |left| left.min(len.get()));
        let mut out = Vec::with_capacity(usize::try_from(want).unwrap_or(0));
        let read = body
            .consume(want, |bytes| out.extend_from_slice(bytes))
            .await;
        let got = u64::try_from(out.len()).unwrap_or(u64::MAX);
        *left = left.map(|left| left.saturating_sub(got));
        let ended = got < want;
        // A body short of its `Content-Length` fails in the read (`sdk::Reading`); one with no
        // length that ends short of the span asked for fails here.
        if let Err(err) = read {
            self.state = State::Done;
            return Err(err);
        }
        if ended && left.is_some_and(|left| left > 0) {
            self.state = State::Done;
            return Err(StoreError::Transient {
                op: StoreOp::Read,
                kind: io::ErrorKind::UnexpectedEof,
            });
        }
        if ended || *left == Some(0) {
            self.state = State::Done;
        }
        Ok(out)
    }
}

impl<T: Transport> ReadStream for S3Stream<T> {
    fn next(&mut self, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(self.piece(len))
    }
}

/// An answer's body as it is read: the SDK's stream, and what is left of its last piece.
struct Opened {
    stream: ByteStream,
    rest: Bytes,
}

impl Opened {
    /// Reads up to `count` bytes into `sink`; fewer only when the body ends first.
    async fn consume(
        &mut self,
        count: u64,
        mut sink: impl FnMut(&[u8]) + Send,
    ) -> Result<(), StoreError> {
        let mut left = count;
        while left > 0 {
            if self.rest.is_empty() {
                match self.stream.next().await {
                    None => break,
                    Some(Err(err)) => return Err(body_failure(StoreOp::Read, &err)),
                    Some(Ok(piece)) => self.rest = piece,
                }
                continue;
            }
            let take =
                usize::try_from(left).map_or(self.rest.len(), |left| left.min(self.rest.len()));
            sink(&self.rest.split_to(take));
            left = left.saturating_sub(u64::try_from(take).unwrap_or(u64::MAX));
        }
        Ok(())
    }
}

/// The most pieces a span's task reads ahead: a restore's 8 MiB span whole, so it downloads
/// while the spans before it are taken, and never more than 16 MiB however long a span is asked.
const AHEAD_PIECES: u64 = 16;

/// Bytes a span's task reads at a time.
const AHEAD_PIECE: ReadLen = ReadLen::CHUNK;

/// A span read ahead by a task of its own ([`ObjectStore::read_span`](lsr_core::ObjectStore::read_span)):
/// one GET, sent when the span is opened, its pieces queued for the caller [`AHEAD_PIECES`] deep,
/// so a restore that opens several spans has them all downloading while it takes each in turn.
/// Memory per span: the queued pieces (up to [`AHEAD_PIECES`]), the one the task is reading
/// and the one being handed out.
/// The task ends when the span does, when a read fails (the failure is the last piece), or at
/// its next piece once the caller drops the span; a read in progress first runs to its end or to
/// the transport's deadline.
pub(crate) struct Ahead {
    pieces: Pieces,
    held: Vec<u8>,
    at: usize,
    ended: bool,
}

/// Where a span's pieces come from.
enum Pieces {
    /// The task reading ahead.
    Ahead(mpsc::Receiver<Result<Vec<u8>, StoreError>>),
    /// The GET itself, read a piece at a time as the caller takes them, when there is no
    /// runtime to run a task (the in-memory bucket under the simulator and the tests).
    Inline(Box<dyn ReadStream>),
}

/// Opens bytes `start` to `end` of `key` ([`ObjectStore::read_span`](lsr_core::ObjectStore::read_span)):
/// read ahead by a task on the runtime polling the store, or, with no runtime to run one, read
/// in the same pieces as the caller takes them.
pub(crate) fn span<T: Transport + 'static>(
    inner: Arc<Inner<T>>,
    key: FileKey,
    start: u64,
    end: u64,
) -> Box<dyn ReadStream> {
    // The whole span waits read ahead, up to [`AHEAD_PIECES`]; the rest of an object, one piece.
    let (mut stream, depth) = if end == SPAN_TO_END {
        (S3Stream::new(inner, key, start), 1)
    } else {
        let depth = end
            .saturating_sub(start)
            .div_ceil(AHEAD_PIECE.get())
            .clamp(1, AHEAD_PIECES);
        (S3Stream::span(inner, key, start, end), depth)
    };
    let new = |pieces| Ahead {
        pieces,
        held: Vec::new(),
        at: 0,
        ended: false,
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return Box::new(new(Pieces::Inline(Box::new(stream))));
    };
    let (queue, pieces) = mpsc::channel(usize::try_from(depth).unwrap_or(1));
    let full = usize::try_from(AHEAD_PIECE.get()).unwrap_or(usize::MAX);
    drop(runtime.spawn(async move {
        loop {
            let piece = stream.piece(AHEAD_PIECE).await;
            let last = !matches!(&piece, Ok(bytes) if bytes.len() == full);
            if queue.send(piece).await.is_err() || last {
                return;
            }
        }
    }));
    Box::new(new(Pieces::Ahead(pieces)))
}

impl Ahead {
    /// The next `len` bytes, fewer only at the span's end.
    async fn take(&mut self, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        let want = usize::try_from(len.get()).unwrap_or(usize::MAX);
        let mut out = Vec::new();
        while out.len() < want {
            if let Some(rest) = self.held.get(self.at..).filter(|rest| !rest.is_empty()) {
                let take = rest.len().min(want.saturating_sub(out.len()));
                out.extend_from_slice(rest.get(..take).unwrap_or_default());
                self.at = self.at.saturating_add(take);
                continue;
            }
            if self.ended {
                break;
            }
            let next = match &mut self.pieces {
                Pieces::Ahead(pieces) => pieces.recv().await,
                Pieces::Inline(stream) => Some(stream.next(AHEAD_PIECE).await),
            };
            match next {
                Some(Ok(piece)) => {
                    self.ended = u64::try_from(piece.len()).unwrap_or(u64::MAX) < AHEAD_PIECE.get();
                    self.held = piece;
                    self.at = 0;
                }
                Some(Err(err)) => {
                    self.ended = true;
                    return Err(err);
                }
                None => {
                    // The task stopped without a last piece: its runtime is shutting down.
                    self.ended = true;
                    return Err(StoreError::Transient {
                        op: StoreOp::Read,
                        kind: io::ErrorKind::Other,
                    });
                }
            }
        }
        Ok(out)
    }
}

impl ReadStream for Ahead {
    fn next(&mut self, len: ReadLen) -> BoxFuture<'_, Result<Vec<u8>, StoreError>> {
        Box::pin(self.take(len))
    }
}
