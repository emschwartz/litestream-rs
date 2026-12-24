use super::*;

/// A world whose last process ended with parts started and never landed must free them: they
/// sit in the lanes holding the store that holds the lanes, so only the remote's drop breaks
/// that cycle (found by LeakSanitizer in the swarm over real SQLite).
#[test]
fn a_dropped_remote_frees_the_parts_it_never_landed() {
    let clock = Arc::new(FakeClock::new(Timestamp::from_unix_millis(1_000)));
    let parts = Parts::new(64, 2).unwrap();
    let (backend, _bucket) = s3(&clock, Some((parts, 1)), &crate::clock::Stall::default()).unwrap();
    let RemoteBackend::S3(remote) = &backend else {
        panic!("an S3 backend was asked for");
    };
    let lanes = Arc::downgrade(&remote.landing().unwrap().lanes);
    let key = FileKey::new(
        Level::ZERO,
        TxidRange::single(lsr_ltx::Txid::new(1).unwrap()),
    );
    let mut upload =
        block_on(backend.begin_upload(&key, Timestamp::from_unix_millis(1_000), WriteMode::New))
            .unwrap();
    block_on(Upload::write(&mut upload, &[7_u8; 300])).unwrap();
    assert!(
        remote.landing().unwrap().started() > 0,
        "the upload left parts started"
    );
    drop(upload);
    drop(backend);
    assert_eq!(lanes.strong_count(), 0, "the lanes outlived their remote");
}

/// An upload of one level-0 file whose first part will be refused, sending one part at a time.
fn upload_with_a_part_to_refuse() -> (Arc<S3Remote>, RemoteUpload) {
    let clock = Arc::new(FakeClock::new(Timestamp::from_unix_millis(1_000)));
    let parts = Parts::new(64, 1).unwrap();
    let (backend, _bucket) = s3(&clock, Some((parts, 1)), &crate::clock::Stall::default()).unwrap();
    let key = FileKey::staged(lsr_ltx::Txid::new(2).unwrap());
    let upload =
        block_on(backend.begin_upload(&key, Timestamp::from_unix_millis(1_000), WriteMode::New))
            .unwrap();
    let RemoteBackend::S3(remote) = backend else {
        panic!("an S3 backend was asked for");
    };
    let denied = HttpFault::Denied(HttpShape::UploadPart, DenialCode::NoSuchBucket);
    remote.wire.push(provider_fault(denied).unwrap());
    (remote, upload)
}

/// Whether the engine counts as told of the one refusal met.
fn told_of_the_refusal(remote: &S3Remote) -> bool {
    let paths = remote.wire.fired_paths();
    assert_eq!(paths.len(), 1, "{paths:?}");
    remote.landing().unwrap().asked_since(&paths[0], 0)
}

/// A write that waits for a part returns that part's refusal, and so tells the engine of it.
#[test]
fn a_write_that_meets_a_refused_part_tells_the_engine() {
    let (remote, mut upload) = upload_with_a_part_to_refuse();
    assert!(matches!(
        block_on(Upload::write(&mut upload, &[7_u8; 300])),
        Err(StoreError::Denied { .. })
    ));
    assert!(told_of_the_refusal(&remote));
}

/// A commit waits for the parts on their way and returns the refusal of one in the same way.
#[test]
fn a_commit_that_meets_a_refused_part_tells_the_engine() {
    let (remote, mut upload) = upload_with_a_part_to_refuse();
    block_on(Upload::write(&mut upload, &[7_u8; 100])).unwrap();
    assert!(matches!(
        block_on(upload.commit()),
        Err(StoreError::Denied { .. })
    ));
    assert!(told_of_the_refusal(&remote));
}
