//! Each kind of request has its own limit on requests in flight: multipart
//! parts by `concurrency` (5; R2 2 unless set), creation-time HEADs 16,
//! ranged reads and listing pages 8. A transport whose requests each stay in flight across one
//! poll, and which keeps an upload's parts until the upload waits for one, counts the most it
//! held at once: what the store asked for.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use lsr_core::conformance::block_on;
use lsr_core::{
    BatchKind, BoxFuture, FakeClock, FileInfo, Level, ListAt, ListedTime, ObjectStore, Upload,
};
use lsr_ltx::Timestamp;
use lsr_store_s3::{
    FakeS3, FaultTransport, HttpRequest, HttpResponse, Manual, Provider, S3Config, S3Store, Task,
    Transport, TransportError,
};

use crate::common::*;
use crate::real::{PART, body};
use lsr_core::WriteMode;

/// How many requests, and how many parts, were in flight at once: now and at the most.
#[derive(Default)]
struct Counts {
    flying: usize,
    widest: usize,
    widest_parts: usize,
}

/// Passes every request to the fake one poll late, and holds parts until the upload waits.
struct Recording {
    inner: Arc<FaultTransport<FakeS3>>,
    counts: Arc<Mutex<Counts>>,
    parts: Manual,
}

/// One request: in flight from its first poll until its second.
struct Late<'a> {
    transport: &'a Recording,
    request: Option<HttpRequest>,
    polled: bool,
}

impl Future for Late<'_> {
    type Output = Result<HttpResponse, TransportError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut counts = self
            .transport
            .counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !self.polled {
            self.polled = true;
            counts.flying = counts.flying.saturating_add(1);
            counts.widest = counts.widest.max(counts.flying);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        counts.flying = counts.flying.saturating_sub(1);
        drop(counts);
        let request = self.request.take().expect("polled once more");
        Poll::Ready(block_on(self.transport.inner.send(request)))
    }
}

impl Transport for Recording {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(Late {
            transport: self,
            request: Some(request),
            polled: false,
        })
    }

    fn spawn(&self, task: Task) {
        self.parts.start(task);
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        counts.widest_parts = counts.widest_parts.max(self.parts.started());
    }

    /// Lands a part by sending its requests at once: a part is never polled by a batch.
    fn help(&self) -> bool {
        let Some(task) = self.parts.take(0) else {
            return false;
        };
        block_on(task);
        true
    }
}

/// A store and what its transport counted.
fn recorded(config: S3Config) -> (S3Store<Recording>, Arc<Mutex<Counts>>) {
    let counts = Arc::new(Mutex::new(Counts::default()));
    let transport = Recording {
        inner: Arc::new(FaultTransport::new(fake())),
        counts: Arc::clone(&counts),
        parts: Manual::new(|_| 0),
    };
    let store =
        S3Store::with_transport(config, credentials(), transport, FakeClock::new(now())).unwrap();
    (store, counts)
}

/// The most requests in flight at once since the last look.
fn widest(counts: &Mutex<Counts>) -> usize {
    std::mem::take(&mut counts.lock().unwrap_or_else(PoisonError::into_inner).widest)
}

fn n(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

/// The most parts a store keeps in flight for a six-part upload.
fn part_limit(config: S3Config) -> usize {
    let (store, counts) = recorded(config);
    block_on(async {
        let mut up = store
            .begin_upload(
                &key(0, 1, 1),
                Timestamp::from_unix_millis(5),
                WriteMode::Replace,
            )
            .await
            .unwrap();
        up.write(&body(PART * 6)).await.unwrap();
        up.commit().await.unwrap();
    });
    let counts = counts.lock().unwrap_or_else(PoisonError::into_inner);
    counts.widest_parts
}

/// Twenty files the batch reads the creation times of (absent ones answer too).
fn files() -> Vec<FileInfo> {
    (1..=20)
        .map(|txid| FileInfo {
            key: key(0, txid, txid),
            size: 4,
            listed: ListedTime::LastModified(now()),
        })
        .collect()
}

#[test]
fn parts_follow_the_concurrency_setting_per_provider() {
    let generic = config();
    let tigris = config().with_provider(Provider::Tigris);
    let r2 = config().with_provider(Provider::R2);
    assert_eq!(part_limit(generic.clone()), 5);
    assert_eq!(part_limit(generic.with_concurrency(n(3))), 3);
    assert_eq!(part_limit(tigris.clone()), 5);
    assert_eq!(part_limit(tigris.with_concurrency(n(3))), 3);
    assert_eq!(part_limit(r2.clone()), 2);
    assert_eq!(part_limit(r2.with_concurrency(n(3))), 3);
}

/// A setting that is not about parts changes no other kind's limit.
#[test]
fn concurrency_governs_only_parts() {
    let (store, counts) = recorded(config().with_concurrency(n(1)));
    block_on(store.list_many(&[ListAt::first(Level::ZERO); 20], limit(10)));
    assert_eq!(widest(&counts), 8);
    block_on(store.created_at_many(&files()));
    assert_eq!(widest(&counts), 16);
}

#[test]
fn creation_time_heads_go_sixteen_at_a_time() {
    let (store, counts) = recorded(config());
    assert_eq!(block_on(store.created_at_many(&files())).len(), 20);
    assert_eq!(widest(&counts), 16);
    assert_eq!(store.batch_width(BatchKind::ResolvedCreatedAt).get(), 16);
}

/// A restore reads as many spans of one file at once as the `concurrency` setting, Go's key for
/// parts in flight, says: the provider's default when unset.
#[test]
fn spans_follow_the_concurrency_setting() {
    let (generic, _) = recorded(config());
    assert_eq!(generic.batch_width(BatchKind::Spans).get(), 5);
    let (set, _) = recorded(config().with_concurrency(n(8)));
    assert_eq!(set.batch_width(BatchKind::Spans).get(), 8);
}

#[test]
fn listings_go_eight_at_a_time() {
    let (store, counts) = recorded(config());
    let pages = [ListAt::first(Level::ZERO); 20];
    assert_eq!(block_on(store.list_many(&pages, limit(10))).len(), 20);
    assert_eq!(widest(&counts), 8);
    assert_eq!(store.batch_width(BatchKind::Lists).get(), 8);
}
