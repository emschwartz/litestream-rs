//! The part size is chosen per upload from the object's length (`part_plan.rs`), so an
//! object that no 10000 parts of the configured size could carry is neither sent whole and
//! refused at the end, nor sent again for ever: the part grows to fit, and an object no part
//! size can carry is refused before a byte is sent.

use std::sync::Arc;

use lsr_core::BoxFuture;
use lsr_core::conformance::block_on;
use lsr_core::{FakeClock, ObjectStore, StoreError, Upload, WriteMode};
use lsr_ltx::Timestamp;
use lsr_store_s3::{
    FakeS3, FaultTransport, HttpRequest, HttpResponse, S3Store, Transport, TransportError,
};

use crate::common::*;
use crate::real::PART;

const GIB: u64 = 1024 * 1024 * 1024;
const TIB: u64 = 1024 * GIB;

/// Passes every request to the fake, which the test can ask what it was sent.
struct Seen(Arc<FaultTransport<FakeS3>>);

impl Transport for Seen {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        self.0.send(request)
    }
}

fn store() -> (S3Store<Seen>, Arc<FaultTransport<FakeS3>>) {
    let wire = Arc::new(FaultTransport::new(fake()));
    let store = S3Store::with_transport(
        config(),
        credentials(),
        Seen(Arc::clone(&wire)),
        FakeClock::new(now()),
    )
    .unwrap();
    (store, wire)
}

fn begin(
    store: &S3Store<Seen>,
    len: Option<u64>,
) -> Result<lsr_store_s3::S3Upload<Seen>, StoreError> {
    block_on(store.begin_sized_upload(
        &key(0, 1, 1),
        Timestamp::from_unix_millis(5),
        WriteMode::Replace,
        len,
    ))
}

/// An object over 5 TiB is S3's to refuse, and every retry would send it all again; the
/// refusal names the object, its size and the limit, and nothing was sent.
#[test]
fn an_object_over_the_store_limit_is_refused_before_a_byte_is_sent() {
    let (store, wire) = store();
    let err = begin(&store, Some(5 * TIB + 1)).unwrap_err();
    assert_eq!(
        err,
        StoreError::ObjectTooLarge {
            key: key(0, 1, 1),
            len: 5 * TIB + 1,
            max: 5 * TIB,
        }
    );
    assert!(wire.requests().is_empty(), "{:?}", wire.requests());
}

/// The largest object S3 holds is carried: it is not refused.
#[test]
fn an_object_of_exactly_the_store_limit_begins() {
    let (store, wire) = store();
    begin(&store, Some(5 * TIB)).unwrap();
    assert!(wire.requests().is_empty());
}

/// A 60 GiB object needs parts larger than the 5 MiB it was configured with (a 5 MiB part
/// stops at 48.8 GiB): a write of one configured part starts no multipart upload, because the
/// part it is filling is larger.
#[test]
fn an_object_over_ten_thousand_configured_parts_fills_a_larger_part() {
    let (store, wire) = store();
    let mut upload = begin(&store, Some(60 * GIB)).unwrap();
    block_on(upload.write(&vec![0_u8; PART])).unwrap();
    assert!(wire.requests().is_empty(), "{:?}", wire.requests());
    drop(upload);
}

/// With no length given, or one that fits, the configured part is the part: a write of one
/// part starts the multipart upload.
#[test]
fn an_object_that_fits_is_cut_at_the_configured_part() {
    for len in [None, Some(60 * 1024 * 1024)] {
        let (store, wire) = store();
        let mut upload = begin(&store, len).unwrap();
        block_on(upload.write(&vec![0_u8; PART])).unwrap();
        // The create, and the part, sent as soon as it was whole.
        assert_eq!(wire.requests().len(), 2, "{len:?}: {:?}", wire.requests());
        drop(upload);
    }
}

/// An upper-bound hint over 48.8 GiB scales the part size above 5 MiB, and committing fewer
/// bytes than the hint (even fewer than one scaled part) publishes the exact bytes written as a
/// single PUT without error.
#[test]
fn an_upper_bound_hint_commits_a_smaller_single_put_cleanly() {
    let (store, wire) = store();
    let hint = 60 * GIB;
    let mut upload = begin(&store, Some(hint)).unwrap();
    let body = vec![0xAB_u8; PART];
    block_on(upload.write(&body)).unwrap();
    // 5 MiB is below the ~6.4 MiB scaled part, so no multipart upload started.
    assert!(wire.requests().is_empty(), "{:?}", wire.requests());
    let info = block_on(upload.commit()).unwrap();
    assert_eq!(info.size, u64::try_from(body.len()).unwrap());
    assert_eq!(
        wire.requests().len(),
        1,
        "single PUT: {:?}",
        wire.requests()
    );
    let got = block_on(store.read(
        &info.key,
        0,
        lsr_core::ReadLen::new(8 * 1024 * 1024).unwrap(),
    ))
    .unwrap();
    assert_eq!(got, body);
}

/// An upper-bound hint over 48.8 GiB scales the part size above 5 MiB, and committing a
/// multipart object much smaller than the hint completes with the exact bytes written.
#[test]
fn an_upper_bound_hint_commits_a_smaller_multipart_object_cleanly() {
    let (store, _wire) = store();
    let hint = 60 * GIB;
    // Scaled part is ceil(60 GiB / 10000) = 6,442,451 bytes (~6.14 MiB).
    // Writing 8 MiB crosses one scaled part and finishes with a short second part.
    let body: Vec<u8> = (0..(8 * 1024 * 1024))
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let mut upload = begin(&store, Some(hint)).unwrap();
    block_on(upload.write(&body)).unwrap();
    let info = block_on(upload.commit()).unwrap();
    assert_eq!(info.size, u64::try_from(body.len()).unwrap());
    let got = block_on(store.read(
        &info.key,
        0,
        lsr_core::ReadLen::new(lsr_core::ReadLen::MAX_RAW).unwrap(),
    ))
    .unwrap();
    assert_eq!(got, body);
}
