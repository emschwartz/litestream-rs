//! A latency-modelling transport on a virtual clock, for the request-shape gates.
//!
//! The wall time of a restore or an upload is the number of sequential round
//! trips on its critical path times the link's latency, plus transfer time. A
//! test that sleeps cannot hold a bound on that (AGENTS.md bans sleeps), and a
//! test that only counts requests cannot see a batch that was serialised. This
//! transport models the link instead: a lone request is one round trip, and a
//! batch of `n` requests at limit `w` is `ceil(n / w)` waves, each as long as
//! its slowest member. A request goes out on its first poll and is answered on
//! the next, so a wave is every request that went out before any of them was
//! answered. The virtual clock adds each wave's time and nothing sleeps, so a
//! test reads the critical-path depth and the elapsed time of the store's own
//! batching exactly and in microseconds of real time.
//!
//! The requests are really sent, one after another, to the transport inside, so
//! the answers are the fake bucket's and the run is deterministic. A test drives
//! the store with a blocking `block_on` and no runtime, so a read-ahead is no
//! task of its own here.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "tallies and virtual time on small counts in test code"
)]

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use lsr_core::BoxFuture;
use lsr_store_s3::{HttpRequest, HttpResponse, Shape, Task, Transport, TransportError};

/// One round trip with no payload: a plausible bucket far from its client.
pub const ROUND_TRIP: Duration = Duration::from_millis(40);

/// What one stream moves per second once a request is in flight.
const STREAM_BYTES_PER_SECOND: u64 = 80_000_000;

/// Requests sent, by kind, and how the batches were cut.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Tally {
    /// ListObjectsV2 requests.
    pub list: usize,
    /// HEAD requests.
    pub head: usize,
    /// GET requests.
    pub get: usize,
    /// Parts of multipart uploads.
    pub part: usize,
    /// DeleteObjects requests.
    pub delete: usize,
    /// Every other shape (PUT, create, complete, abort).
    pub other: usize,
    /// Sequential waves of requests: the critical-path depth in round trips.
    pub rounds: usize,
    /// The most requests that were ever in flight at once.
    pub widest: usize,
    /// Virtual time spent: each wave costs [`ROUND_TRIP`] plus its largest body at stream speed.
    pub elapsed: Duration,
}

impl Tally {
    /// Every request sent.
    pub fn requests(&self) -> usize {
        self.list + self.head + self.get + self.part + self.delete + self.other
    }

    fn add(&mut self, request: &HttpRequest) {
        let slot = match Shape::of(request) {
            Some(Shape::List) => &mut self.list,
            Some(Shape::Head) => &mut self.head,
            Some(Shape::Get) => &mut self.get,
            Some(Shape::UploadPart) => &mut self.part,
            Some(Shape::DeleteObjects) => &mut self.delete,
            _ => &mut self.other,
        };
        *slot += 1;
    }
}

/// The bytes a wave moves on its slowest stream, at stream speed.
fn transfer(bytes: usize) -> Duration {
    let bytes = u64::try_from(bytes).unwrap();
    Duration::from_micros(bytes * 1_000_000 / STREAM_BYTES_PER_SECOND)
}

/// Wraps a transport and tallies what crosses it on a virtual clock. Clones
/// share one tally, so the test keeps a handle after the store takes its own.
pub struct Link<T>(Arc<Shared<T>>);

impl<T> Clone for Link<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

struct Shared<T> {
    inner: T,
    tally: Mutex<Tally>,
    /// Parts of uploads started and not landed.
    started: Mutex<Vec<Task>>,
    /// The waves so far: a wave is every request that went out before any of them was
    /// answered. The last one takes new requests until one of its own is answered.
    waves: Mutex<Waves>,
}

#[derive(Default)]
struct Waves {
    /// The wave a request that goes out now joins, if it is still taking them.
    open: Option<usize>,
    /// Each wave's members, how many are not answered yet and its largest payload.
    all: Vec<(usize, usize, usize)>,
}

impl<T: Transport> Link<T> {
    pub fn new(inner: T) -> Self {
        Self(Arc::new(Shared {
            inner,
            tally: Mutex::new(Tally::default()),
            started: Mutex::new(Vec::new()),
            waves: Mutex::new(Waves::default()),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Tally> {
        self.0.tally.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Everything tallied so far.
    pub fn tally(&self) -> Tally {
        *self.lock()
    }

    /// What `op` added to the tally, so a test measures one operation of many.
    pub fn measure<R>(&self, op: impl FnOnce() -> R) -> (R, Tally) {
        let before = self.tally();
        let out = op();
        let after = self.tally();
        let delta = Tally {
            list: after.list - before.list,
            head: after.head - before.head,
            get: after.get - before.get,
            part: after.part - before.part,
            delete: after.delete - before.delete,
            other: after.other - before.other,
            rounds: after.rounds - before.rounds,
            widest: after.widest,
            elapsed: after.elapsed.saturating_sub(before.elapsed),
        };
        (out, delta)
    }
}

/// The bytes a request carries out plus the bytes its answer carries back.
fn payload(request: &HttpRequest, answer: &Result<HttpResponse, TransportError>) -> usize {
    request.body().len() + answer.as_ref().map_or(0, |response| response.body().len())
}

impl<T: Transport> Link<T> {
    /// `request` goes out: it joins the open wave, or opens one.
    fn out(&self) -> usize {
        let mut waves = self.0.waves.lock().unwrap_or_else(PoisonError::into_inner);
        let at = match waves.open {
            Some(at) => at,
            None => {
                waves.all.push((0, 0, 0));
                let at = waves.all.len() - 1;
                waves.open = Some(at);
                at
            }
        };
        let wave = &mut waves.all[at];
        wave.0 += 1;
        wave.1 += 1;
        at
    }

    /// The request of wave `at` is answered: its wave takes no more, and once every member
    /// is answered it is one round trip as long as its slowest member.
    async fn answer(
        &self,
        at: usize,
        request: HttpRequest,
    ) -> Result<HttpResponse, TransportError> {
        let sent = request.clone();
        let answer = self.0.inner.send(request).await;
        let mut tally = self.lock();
        tally.add(&sent);
        let mut waves = self.0.waves.lock().unwrap_or_else(PoisonError::into_inner);
        waves.open = None;
        let wave = &mut waves.all[at];
        wave.1 -= 1;
        wave.2 = wave.2.max(payload(&sent, &answer));
        if wave.1 == 0 {
            tally.rounds += 1;
            tally.widest = tally.widest.max(wave.0);
            tally.elapsed += ROUND_TRIP + transfer(wave.2);
        }
        answer
    }
}

/// Yields once: what lets every request a batch has out at once go out before any answer.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

impl<T: Transport> Transport for Link<T> {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(async move {
            let at = self.out();
            yield_once().await;
            self.answer(at, request).await
        })
    }

    /// Parts stay in flight until the upload waits for one.
    fn spawn(&self, task: Task) {
        self.0
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(task);
    }

    /// Every part started lands, all polled together, so their requests go out as one wave.
    fn help(&self) -> bool {
        let mut tasks = std::mem::take(
            &mut *self
                .0
                .started
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        if tasks.is_empty() {
            return false;
        }
        let mut cx = Context::from_waker(Waker::noop());
        while !tasks.is_empty() {
            tasks.retain_mut(|task| task.as_mut().poll(&mut cx).is_pending());
        }
        true
    }
}
