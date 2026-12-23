//! What sending a backlog of staged files asks of staging (`docs/decisions/D755.md`).

use super::*;

/// Each file of a backlog is opened by its name. Staging is never listed for it: a listing reads
/// the whole directory, so one a file made a long backlog cost the square of its length.
#[test]
fn a_backlog_is_sent_without_listing_staging() {
    let (staging, remote) = (Probe::default(), MemStore::default());
    staging.log().hold_open = true;
    let staged: Vec<Vec<u8>> = (1..=5).map(|n| stage(&staging.inner, n)).collect();
    let mut state = UploadState::At(None);
    for _ in &staged {
        state = block_on(upload_next(state, &staging, &remote, Some(txid(5))))
            .unwrap()
            .state;
    }
    assert_eq!(state, UploadState::At(Some(txid(5))));
    assert_eq!(files(&remote).len(), 5);
    let log = staging.log();
    assert_eq!((log.lists, log.opens), (0, 5));
}

/// A staged file that is not there is lost, whether the store says so on the open or, holding
/// nothing open, by a listing without it.
#[test]
fn a_missing_staged_file_is_lost_however_staging_is_read() {
    for hold_open in [true, false] {
        let (staging, remote) = (Probe::default(), MemStore::default());
        staging.log().hold_open = hold_open;
        stage(&staging.inner, 2);
        let failed = block_on(upload_next(
            UploadState::At(None),
            &staging,
            &remote,
            Some(txid(2)),
        ))
        .unwrap_err();
        assert_eq!(failed.fault, Fault::StagedLost, "{hold_open}");
        assert!(files(&remote).is_empty());
    }
}
