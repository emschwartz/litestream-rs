//! A store opened before its credential chain can answer (`S3Store::deferred_over`): each
//! request asks the chain again until it does, and a request made meanwhile fails as any
//! failed credential fetch does (`Transient` when waiting may fix it, `Denied(Credentials)`
//! when not), with nothing sent to the bucket. Go's SDK fetches credentials lazily per request
//! the same way, so a source that is down at start costs it a failed sync, not the database.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

use lsr_core::BoxFuture;
use lsr_core::conformance::block_on;
use lsr_core::{FakeClock, Level, ObjectStore, StoreError, StoreOp};
use lsr_store_s3::{
    CredentialError, CredentialSource, Expiring, FakeS3, FaultTransport, HttpRequest, HttpResponse,
    S3Credentials, S3Store, SecretString, Transport, TransportError,
};

use crate::common::*;

/// What the credential source does right now.
const DOWN: u8 = 0;
const FORBIDDEN: u8 = 1;
const UP: u8 = 2;

/// A credential source as the chain is one: it answers as its mode says and counts the asks.
#[derive(Debug)]
struct Source {
    mode: AtomicU8,
    asked: AtomicUsize,
}

impl CredentialSource for Source {
    fn fetch(&self) -> Result<Expiring, CredentialError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        match self.mode.load(Ordering::SeqCst) {
            DOWN => Err(CredentialError::Source {
                why: "connection refused".to_owned(),
                transient: true,
            }),
            FORBIDDEN => Err(CredentialError::Source {
                why: "AccessDenied".to_owned(),
                transient: false,
            }),
            _ => Ok(Expiring::forever(S3Credentials::new(
                "id".to_owned(),
                SecretString::new("secret".to_owned()),
            ))),
        }
    }

    fn name(&self) -> &'static str {
        "scripted"
    }
}

/// The bucket's side, counting what it is sent.
struct Bucket(Arc<FaultTransport<FakeS3>>);

impl Transport for Bucket {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        self.0.send(request)
    }
}

struct Rig {
    store: S3Store<Bucket>,
    source: Arc<Source>,
    bucket: Arc<FaultTransport<FakeS3>>,
}

/// A store whose credential source is in `mode`.
fn rig(mode: u8) -> Rig {
    let source = Arc::new(Source {
        mode: AtomicU8::new(mode),
        asked: AtomicUsize::new(0),
    });
    let bucket = Arc::new(FaultTransport::new(fake()));
    let shared: Arc<dyn CredentialSource> = source.clone();
    let store = S3Store::deferred_over(
        config(),
        shared,
        Bucket(Arc::clone(&bucket)),
        FakeClock::new(now()),
    )
    .unwrap();
    Rig {
        store,
        source,
        bucket,
    }
}

fn list(rig: &Rig) -> Result<usize, StoreError> {
    block_on(rig.store.list(Level::ZERO, None, limit(10))).map(|listing| listing.files.len())
}

#[test]
fn a_chain_that_cannot_be_reached_fails_each_request_transient_and_sends_nothing() {
    let rig = rig(DOWN);
    for _ in 0..2 {
        assert_eq!(
            list(&rig),
            Err(StoreError::Transient {
                op: StoreOp::List,
                kind: std::io::ErrorKind::NotConnected,
            })
        );
    }
    assert!(rig.bucket.requests().is_empty());
}

#[test]
fn a_chain_the_service_refuses_is_a_credentials_refusal_and_sends_nothing() {
    let rig = rig(FORBIDDEN);
    assert_eq!(
        list(&rig),
        Err(StoreError::Denied {
            op: StoreOp::List,
            why: lsr_core::Denied::Credentials,
        })
    );
    assert!(rig.bucket.requests().is_empty());
}

/// The point of the store: the service comes up after the process did, and replication starts
/// with no restart, then stops asking.
#[test]
fn the_store_signs_once_the_chain_answers_and_asks_no_more() {
    let rig = rig(DOWN);
    list(&rig).unwrap_err();
    rig.source.mode.store(UP, Ordering::SeqCst);
    assert_eq!(list(&rig), Ok(0));
    assert_eq!(rig.bucket.requests().len(), 1);
    let asked = rig.source.asked.load(Ordering::SeqCst);
    assert_eq!(list(&rig), Ok(0));
    assert_eq!(rig.source.asked.load(Ordering::SeqCst), asked);
}
