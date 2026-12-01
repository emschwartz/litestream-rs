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
