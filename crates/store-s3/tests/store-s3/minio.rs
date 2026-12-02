//! The S3 store against a real MinIO (`just test-s3`).
//!
//! Every test needs `LSR_MINIO_ENDPOINT` (`http://127.0.0.1:9000`, set by the
//! recipe) and a server that answers; without both it fails (`lsr_core::needs`), unless the
//! runner opted out with `LSR_SKIP=minio`. The tests are `#[ignore]`d out of `just check`
//! (which never needs Docker); `just test-s3` runs them. The server, its pinned image and its throwaway credentials
//! live in `scripts/minio.sh`; the credential defaults in `lsr_core::needs::minio` repeat that
//! script and can be overridden with `LSR_MINIO_ACCESS_KEY` and `LSR_MINIO_SECRET_KEY`.
//! Each test works under its own prefix in the shared bucket, so tests run in
//! parallel and a rerun never sees an earlier run's objects. The cases every
//! provider must pass are shared with tigris.rs through `common/real.rs`.

use lsr_core::conformance::block_on;
use lsr_core::{
    Clock, CorruptCause, Level, ObjectStore, PageLimit, ReadLen, StoreError, StoreOp, Upload,
    WriteMode,
};
use lsr_ltx::Timestamp;
use lsr_store_s3::classify;

use crate::real::{RealHarness, Server, WallClock};

/// The local MinIO of scripts/minio.sh, or None when the runner opted out with `LSR_SKIP=minio`.
fn server() -> Option<Server> {
    let minio = lsr_core::needs::minio()?;
    Some(Server {
        name: "minio",
        endpoint: minio.endpoint,
        bucket: "lsr-test".into(),
        region: "us-east-1".into(),
        access: minio.access,
        secret: minio.secret,
        root: None,
    })
}

fn connect() -> Option<RealHarness> {
    server().map(|server| RealHarness::connect(&server))
}

crate::real::shared_cases!(connect, all());

/// MinIO refuses a listing prefix with a `.` segment, and holds no key with one either. A bare
/// bucket whose replica is under `0000/` is still listed, read and continued there (D383).
#[test]
#[ignore = "needs MinIO; just test-s3"]
fn a_bare_bucket_with_a_replica_under_0000_works_on_minio() {
    let Some(server) = server() else {
        return;
    };
    let h = RealHarness::connect_bare(&server);
    let key = h.key(0, 1, 1);
    let object = format!("0000/{}", key.file_name());
    h.raw_put(&object, b"old", &[]);
    let listed = block_on(h.store.list(Level::ZERO, None, PageLimit::MAX)).unwrap();
    assert_eq!(
        listed.files.iter().map(|f| f.key).collect::<Vec<_>>(),
        [key]
    );
    let read = block_on(h.store.read(&key, 0, ReadLen::new(16).unwrap()));
    assert_eq!(read, Ok(b"old".to_vec()));
    let next = h.key(0, 2, 2);
    h.put(&next, Timestamp::from_unix_millis(1), b"new");
    let listed = block_on(h.next_process().list(Level::ZERO, None, PageLimit::MAX)).unwrap();
    assert_eq!(
        listed.files.iter().map(|f| f.key).collect::<Vec<_>>(),
        [key, next]
    );
    // The answer the store takes for "no replica there".
    let look = [("list-type", "2"), ("prefix", "./000"), ("max-keys", "1")];
    let refused = h.raw("GET", None, &look, &[], b"");
    assert_eq!(refused.status, 400, "{}", h.dump(&refused));
    assert_eq!(
        refused.tag("Code").as_deref(),
        Some("XMinioInvalidResourceName")
    );
}

/// MinIO would save `/0000/<file>` as `0000/<file>`, so an empty bare bucket there is refused by
/// every request and again by the next process, and nothing is stored (D384).
#[test]
#[ignore = "needs MinIO; just test-s3"]
fn an_empty_bare_bucket_on_minio_is_refused_with_nothing_stored() {
    let Some(server) = server() else {
        return;
    };
    let refused = StoreError::RootRefused {
        why: lsr_core::RootRefusal::DropsSlash,
    };
    let h = RealHarness::connect_bare(&server);
    for len in [3, crate::real::PART + 1] {
        let wrote = block_on(async {
            let at = Timestamp::from_unix_millis(1);
            let key = h.key(0, 1, 1);
            let mut up = h.store.begin_upload(&key, at, WriteMode::New).await?;
            up.write(&vec![7; len]).await?;
            up.commit().await
        });
        assert_eq!(wrote, Err(refused.clone()));
    }
    for store in [&h.store, &h.next_process()] {
        let listed = block_on(store.list(Level::ZERO, None, PageLimit::MAX));
        assert_eq!(listed, Err(refused.clone()));
    }
    let count = || {
        let all = h.raw("GET", None, &[("list-type", "2")], &[], b"");
        all.tag("KeyCount")
    };
    assert_eq!(count().as_deref(), Some("0"));
    // Why: the server keeps the file under the other name, and lists none under this one.
    h.raw_put("/0000/file", b"x", &[]);
    assert_eq!(count().as_deref(), Some("1"));
    let look = [("list-type", "2"), ("prefix", "/")];
    let listed = h.raw("GET", None, &look, &[], b"");
    assert_eq!(listed.tag("KeyCount").as_deref(), Some("0"));
    let look = [("list-type", "2"), ("prefix", "0000/")];
    let listed = h.raw("GET", None, &look, &[], b"");
    assert_eq!(listed.tag("Key").as_deref(), Some("0000/file"));
}

#[test]
#[ignore = "needs MinIO; just test-s3"]
fn a_body_other_than_the_signed_one_is_refused_by_minio() {
    let Some(h) = connect() else {
        return;
    };
    let key = h.key(0, 3, 3);
    // The signed SHA-256 is of "hello"; the body that goes out is not.
    let request = h
        .builder()
        .put_object(
            WallClock.now(),
            &key,
            b"hello".to_vec(),
            Timestamp::from_unix_millis(1),
        )
        .unwrap()
        .tamper_body(b"other".to_vec());
    let judged = h.send(request);
    assert_eq!(
        classify(StoreOp::Upload, Some(&key), None, &judged),
        Err(StoreError::Corrupt {
            key: Some(key),
            cause: CorruptCause::ChecksumMismatch { part: None }
        })
    );
    // Nothing was stored under the key.
    let read = block_on(lsr_core::ObjectStore::read(
        &h.store,
        &key,
        0,
        ReadLen::new(16).unwrap(),
    ));
    assert_eq!(read, Err(StoreError::NotFound { key }));
}
