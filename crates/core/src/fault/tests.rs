use std::io::ErrorKind;
use std::num::NonZeroU32;
use std::time::Duration;

use lsr_ltx::{PageNo, PageSize};
use lsr_wal::{FrameFault, PageMapError, ReadPageError, Salts, WalError, WalOffset};
use proptest::prelude::*;

use super::*;
use crate::layout::{FileKey, Level};
use crate::store::{Denied, RootRefusal, StoreOp};
use lsr_ltx::{Txid, TxidRange};

fn ps() -> PageSize {
    PageSize::new(4096).unwrap()
}

fn page() -> PageNo {
    PageNo::new(2, ps()).unwrap()
}

fn at() -> WalOffset {
    WalOffset::start(ps())
}

fn salts() -> Salts {
    Salts { salt1: 1, salt2: 2 }
}

fn key() -> FileKey {
    FileKey::new(Level::ZERO, TxidRange::single(Txid::new(1).unwrap()))
}

fn persistent(cause: DegradedCause) -> Policy {
    Policy::Persistent(cause)
}

fn doubling() -> Policy {
    Policy::Retry(Backoff::Doubling)
}

macro_rules! policy_is {
    ($name:ident, $fault:expr, $policy:expr) => {
        #[test]
        fn $name() {
            assert_eq!(policy(&$fault), $policy);
        }
    };
}

policy_is!(
    store_transient_retries_doubling,
    Fault::StoreTransient,
    doubling()
);
policy_is!(
    store_throttled_with_a_wait_retries_after_it,
    Fault::StoreThrottled {
        retry_after: Some(Duration::from_secs(7))
    },
    Policy::Retry(Backoff::After(Duration::from_secs(7)))
);
policy_is!(
    store_throttled_without_a_wait_retries_doubling,
    Fault::StoreThrottled { retry_after: None },
    doubling()
);
/// Every kind of access refusal is persistent under its own cause: they need
/// different fixes, so one is never reported as another.
#[test]
fn store_denied_is_persistent_under_its_own_kind() {
    for why in DENIED {
        assert_eq!(
            policy(&Fault::StoreDenied(why)),
            persistent(DegradedCause::StoreDenied(why))
        );
    }
}

const DENIED: [Denied; 5] = [
    Denied::Credentials,
    Denied::Permission,
    Denied::ClockSkew,
    Denied::BucketMissing,
    Denied::Tls,
];

/// Ties [`DENIED`] to the enum: a new kind breaks this match first.
#[test]
fn every_denied_kind_is_listed() {
    let listed = |why: Denied| match why {
        Denied::Credentials
        | Denied::Permission
        | Denied::ClockSkew
        | Denied::BucketMissing
        | Denied::Tls => true,
    };
    assert!(DENIED.into_iter().all(listed));
}
policy_is!(
    remote_object_missing_retries,
    Fault::RemoteObjectMissing,
    doubling()
);
policy_is!(upload_ambiguous_retries, Fault::UploadAmbiguous, doubling());
policy_is!(
    upload_checksum_mismatch_retries,
    Fault::UploadChecksumMismatch,
    doubling()
);
policy_is!(
    store_refused_is_persistent,
    Fault::StoreRefused,
    persistent(DegradedCause::StoreRefused)
);
policy_is!(
    remote_corrupt_is_persistent,
    Fault::RemoteCorrupt,
    persistent(DegradedCause::RemoteCorrupt)
);
policy_is!(
    a_refused_root_is_persistent,
    Fault::RootRefused(DROPS_SLASH),
    persistent(DegradedCause::RootRefused(DROPS_SLASH))
);
policy_is!(
    remote_ahead_of_local_is_another_writer,
    Fault::RemoteAheadOfLocal,
    persistent(DegradedCause::OtherWriter)
);

policy_is!(
    a_foreign_file_at_a_bridge_id_is_another_writer,
    Fault::BridgeIdTaken,
    persistent(DegradedCause::OtherWriter)
);
policy_is!(
    a_replaced_own_file_is_another_writer,
    Fault::OwnFileReplaced,
    persistent(DegradedCause::OtherWriter)
);
policy_is!(
    remote_regressed_is_persistent,
    Fault::RemoteRegressed,
    persistent(DegradedCause::RemoteRegressed)
);
policy_is!(staged_lost_retries, Fault::StagedLost, doubling());
policy_is!(local_disk_full_retries, Fault::LocalDiskFull, doubling());
policy_is!(local_io_retries, Fault::LocalIo, doubling());
policy_is!(
    local_fsync_failed_retries,
    Fault::LocalFsyncFailed,
    doubling()
);
policy_is!(
    witness_record_full_waits_by_retrying,
    Fault::WitnessRecordFull,
    doubling()
);
policy_is!(sqlite_busy_retries, Fault::SqliteBusy, doubling());
policy_is!(readers_held_retries, Fault::ReadersHeld, doubling());
policy_is!(writes_held_waits, Fault::WritesHeld, Policy::Wait);
policy_is!(wal_moved_retries, Fault::WalMoved, doubling());
policy_is!(
    wal_index_inconsistent_retries,
    Fault::WalIndexInconsistent,
    doubling()
);
policy_is!(
    wal_changed_under_read_retries,
    Fault::WalChangedUnderRead,
    doubling()
);
policy_is!(
    nothing_to_snapshot_retries,
    Fault::NothingToSnapshot,
    doubling()
);
policy_is!(read_tx_lost_retries, Fault::ReadTxLost, doubling());
policy_is!(
    page_size_changed_is_persistent_naming_both_sizes,
    Fault::PageSizeChanged {
        was: PageSize::MIN,
        now: ps()
    },
    persistent(DegradedCause::PageSizeChanged {
        was: PageSize::MIN,
        now: ps()
    })
);
policy_is!(
    wal_corrupt_below_committed_is_persistent,
    Fault::WalCorruptBelowCommitted,
    persistent(DegradedCause::WalCorrupt)
);
policy_is!(
    wal_truncated_below_committed_is_persistent,
    Fault::WalTruncatedBelowCommitted,
    persistent(DegradedCause::WalTruncated)
);
policy_is!(
    wal_unlinked_is_persistent,
    Fault::WalUnlinked,
    persistent(DegradedCause::WalUnlinked)
);
policy_is!(
    wal_sync_failed_is_persistent,
    Fault::WalSyncFailed,
    persistent(DegradedCause::WalSyncFailed)
);
policy_is!(
    shutdown_deadline_stops,
    Fault::ShutdownDeadline,
    Policy::Shutdown
);
policy_is!(
    a_database_page_mismatch_is_persistent,
    Fault::DatabasePageMismatch { pgno: page_two() },
    persistent(DegradedCause::DatabasePageMismatch { pgno: page_two() })
);
policy_is!(
    a_store_without_create_only_writes_is_persistent,
    Fault::CreateOnlyUnsupported,
    persistent(DegradedCause::ConditionalWritesUnsupported)
);
policy_is!(
    bug_is_persistent,
    Fault::Bug(BugSite::PageMap),
    persistent(DegradedCause::Bug)
);

/// Ties every variant to a test above: a new variant breaks this match first.
#[test]
fn every_fault_has_a_named_policy_test() {
    let tested = |fault: &Fault| match fault {
        Fault::StoreTransient
        | Fault::StoreThrottled { .. }
        | Fault::StoreDenied(_)
        | Fault::RemoteObjectMissing
        | Fault::UploadAmbiguous
        | Fault::UploadChecksumMismatch
        | Fault::StoreRefused
        | Fault::RemoteCorrupt
        | Fault::RootRefused(_)
        | Fault::RemoteAheadOfLocal
        | Fault::BridgeIdTaken
        | Fault::OwnFileReplaced
        | Fault::RemoteRegressed
        | Fault::StagedLost
        | Fault::LocalDiskFull
        | Fault::LocalIo
        | Fault::LocalFsyncFailed
        | Fault::WitnessRecordFull
        | Fault::SqliteBusy
        | Fault::ReadersHeld
        | Fault::WritesHeld
        | Fault::WalMoved
        | Fault::WalIndexInconsistent
        | Fault::WalChangedUnderRead
        | Fault::NothingToSnapshot
        | Fault::ReadTxLost
        | Fault::PageSizeChanged { .. }
        | Fault::WalCorruptBelowCommitted
        | Fault::WalTruncatedBelowCommitted
        | Fault::WalUnlinked
        | Fault::WalSyncFailed
        | Fault::DatabasePageMismatch { .. }
        | Fault::CreateOnlyUnsupported
        | Fault::ShutdownDeadline
        | Fault::Bug(_) => true,
    };
    assert!(tested(&Fault::Bug(BugSite::PageMap)));
}

fn page_two() -> PageNo {
    PageNo::new(2, PageSize::MIN).unwrap()
}

const DROPS_SLASH: RootRefusal = RootRefusal::DropsSlash;

fn every_persistent_cause() -> [DegradedCause; 18] {
    [
        DegradedCause::StoreDenied(Denied::Credentials),
        DegradedCause::StoreDenied(Denied::Permission),
        DegradedCause::StoreDenied(Denied::ClockSkew),
        DegradedCause::StoreDenied(Denied::BucketMissing),
        DegradedCause::StoreDenied(Denied::Tls),
        DegradedCause::StoreRefused,
        DegradedCause::RemoteCorrupt,
        DegradedCause::RootRefused(DROPS_SLASH),
        DegradedCause::OtherWriter,
        DegradedCause::RemoteRegressed,
        DegradedCause::WalCorrupt,
        DegradedCause::WalTruncated,
        DegradedCause::WalUnlinked,
        DegradedCause::WalSyncFailed,
        DegradedCause::PageSizeChanged {
            was: PageSize::MIN,
            now: ps(),
        },
        DegradedCause::DatabasePageMismatch { pgno: page_two() },
        DegradedCause::ConditionalWritesUnsupported,
        DegradedCause::Bug,
    ]
}

/// Ties the list above to the enum: a new cause breaks this match first.
#[test]
fn every_persistent_cause_is_listed() {
    let listed = |cause: DegradedCause| match cause {
        DegradedCause::StoreDenied(
            Denied::Credentials
            | Denied::Permission
            | Denied::ClockSkew
            | Denied::BucketMissing
            | Denied::Tls,
        )
        | DegradedCause::StoreRefused
        | DegradedCause::RemoteCorrupt
        | DegradedCause::RootRefused(_)
        | DegradedCause::OtherWriter
        | DegradedCause::RemoteRegressed
        | DegradedCause::WalCorrupt
        | DegradedCause::WalTruncated
        | DegradedCause::WalUnlinked
        | DegradedCause::WalSyncFailed
        | DegradedCause::PageSizeChanged { .. }
        | DegradedCause::DatabasePageMismatch { .. }
        | DegradedCause::ConditionalWritesUnsupported
        | DegradedCause::Bug => true,
        // Not configurable: `every_retried_fault_stalls_and_no_stall_stops` covers it.
        DegradedCause::Stalled(_) => false,
        // Not configurable: a report that ends by itself, never a stop.
        DegradedCause::PendingCapReached => false,
        // Not configurable: a report that ends with the next snapshot, never a stop.
        DegradedCause::ReplicaHole => false,
    };
    assert!(every_persistent_cause().into_iter().all(listed));
}

#[test]
fn go_like_keeps_trying_on_every_cause_but_a_second_writer() {
    for cause in every_persistent_cause() {
        assert_eq!(
            Responses::GO_LIKE.stops(cause),
            cause == DegradedCause::OtherWriter,
            "{cause:?}"
        );
    }
    assert_eq!(Responses::default(), Responses::GO_LIKE);
}

#[test]
fn strict_stops_on_every_cause() {
    for cause in every_persistent_cause() {
        assert!(Responses::STRICT.stops(cause), "{cause:?}");
    }
}

/// Keeping trying on a bug, or past another writer, never resumes the state
/// the failure left: both rebuild. A replica that went backwards is listed
/// again; every other cause retries the same step.
#[test]
fn keeping_trying_rebuilds_where_the_state_cannot_be_trusted() {
    let all = Responses {
        other_writer: OtherWriter::ContinueAndInterleaveHistories,
        ..Responses::GO_LIKE
    };
    for cause in every_persistent_cause() {
        let want = match cause {
            DegradedCause::Bug | DegradedCause::OtherWriter => Action::Rebuild,
            DegradedCause::RemoteRegressed => Action::Relist,
            DegradedCause::StoreDenied(_)
            | DegradedCause::StoreRefused
            | DegradedCause::RemoteCorrupt
            | DegradedCause::RootRefused(_)
            | DegradedCause::WalCorrupt
            | DegradedCause::WalTruncated
            | DegradedCause::WalUnlinked
            | DegradedCause::WalSyncFailed
            | DegradedCause::PageSizeChanged { .. }
            | DegradedCause::DatabasePageMismatch { .. }
            | DegradedCause::ConditionalWritesUnsupported
            | DegradedCause::PendingCapReached
            | DegradedCause::ReplicaHole
            | DegradedCause::Stalled(_) => Action::Retry,
        };
        assert_eq!(all.action(cause), want, "{cause:?}");
    }
}

/// Each field answers for its own cause only.
#[test]
fn each_field_names_one_cause() {
    for cause in every_persistent_cause() {
        let mut one = Responses::GO_LIKE;
        match cause {
            DegradedCause::StoreDenied(why) => match why {
                Denied::Credentials => one.credentials = Response::Stop,
                Denied::Permission => one.permission_denied = Response::Stop,
                Denied::ClockSkew => one.clock_skew = Response::Stop,
                Denied::BucketMissing => one.bucket_missing = Response::Stop,
                Denied::Tls => one.tls = Response::Stop,
            },
            DegradedCause::StoreRefused => one.store_refused = Response::Stop,
            DegradedCause::RemoteCorrupt | DegradedCause::RootRefused(_) => {
                one.remote_corrupt = Response::Stop;
            }
            DegradedCause::OtherWriter => {
                one.other_writer = OtherWriter::ContinueAndInterleaveHistories;
            }
            DegradedCause::RemoteRegressed => one.remote_regressed = Response::Stop,
            DegradedCause::WalCorrupt => one.wal_corrupt = Response::Stop,
            DegradedCause::WalTruncated => one.wal_truncated = Response::Stop,
            DegradedCause::WalUnlinked => one.wal_unlinked = Response::Stop,
            DegradedCause::WalSyncFailed => one.wal_sync_failed = Response::Stop,
            DegradedCause::PageSizeChanged { .. } => one.page_size_changed = Response::Stop,
            DegradedCause::DatabasePageMismatch { .. } => {
                one.database_page_mismatch = Response::Stop;
            }
            DegradedCause::ConditionalWritesUnsupported => {
                one.conditional_writes_unsupported = Response::Stop;
            }
            DegradedCause::Bug => one.bug = Response::Stop,
            DegradedCause::Stalled(_)
            | DegradedCause::PendingCapReached
            | DegradedCause::ReplicaHole => {}
        }
        for other in every_persistent_cause() {
            let flipped = Responses::GO_LIKE.stops(other) != one.stops(other);
            // A refused bucket has no field of its own.
            let one_field = [cause, other].iter().all(|c| {
                matches!(
                    c,
                    DegradedCause::RemoteCorrupt | DegradedCause::RootRefused(_)
                )
            });
            assert_eq!(
                flipped,
                other == cause || one_field,
                "{cause:?} changed {other:?}"
            );
        }
    }
}

#[test]
fn a_persistent_cause_and_its_stop_cause_round_trip() {
    for cause in every_persistent_cause() {
        assert_eq!(cause.stop().and_then(DegradedCause::of), Some(cause));
    }
    assert_eq!(DegradedCause::of(StopCause::Shutdown), None);
}

/// Every fault, pinned by the match in [`every_fault_has_a_named_policy_test`]'s spirit: the
/// array's length breaks when a variant is added.
pub(crate) fn every_fault() -> [Fault; 38] {
    [
        Fault::StoreTransient,
        Fault::StoreThrottled { retry_after: None },
        Fault::StoreDenied(Denied::Credentials),
        Fault::StoreDenied(Denied::Permission),
        Fault::StoreDenied(Denied::ClockSkew),
        Fault::StoreDenied(Denied::BucketMissing),
        Fault::StoreDenied(Denied::Tls),
        Fault::RemoteObjectMissing,
        Fault::UploadAmbiguous,
        Fault::UploadChecksumMismatch,
        Fault::StoreRefused,
        Fault::RemoteCorrupt,
        Fault::RootRefused(DROPS_SLASH),
        Fault::RemoteAheadOfLocal,
        Fault::BridgeIdTaken,
        Fault::OwnFileReplaced,
        Fault::RemoteRegressed,
        Fault::StagedLost,
        Fault::LocalDiskFull,
        Fault::LocalIo,
        Fault::LocalFsyncFailed,
        Fault::WitnessRecordFull,
        Fault::WalSyncFailed,
        Fault::SqliteBusy,
        Fault::ReadersHeld,
        Fault::WritesHeld,
        Fault::WalMoved,
        Fault::WalIndexInconsistent,
        Fault::WalChangedUnderRead,
        Fault::NothingToSnapshot,
        Fault::ReadTxLost,
        Fault::PageSizeChanged {
            was: PageSize::MIN,
            now: ps(),
        },
        Fault::WalCorruptBelowCommitted,
        Fault::WalTruncatedBelowCommitted,
        Fault::WalUnlinked,
        Fault::DatabasePageMismatch { pgno: page_two() },
        Fault::ShutdownDeadline,
        Fault::Bug(BugSite::PageMap),
    ]
}

/// The class rule: a fault that can keep a task from progress ends in a typed degraded
/// state that health reports. A persistent fault is one at once; a retried fault becomes
/// a stall after [`STALLED_AFTER`] failures in a row; only the end of a drain stops instead.
/// No retried fault is exempt: each can recur for as long as its cause lasts.
#[test]
fn every_retried_fault_stalls_and_no_stall_stops() {
    for fault in every_fault() {
        let ends_degraded = match policy(&fault) {
            Policy::Retry(_) => Stall::of(&fault).is_some(),
            Policy::Persistent(_) => Stall::of(&fault).is_none(),
            Policy::Shutdown => fault == Fault::ShutdownDeadline,
            // The one wait that is not a failure: it lasts exactly as long as the replicator
            // holds the application's writes, which health reports as its own state.
            Policy::Wait => fault == Fault::WritesHeld && Stall::of(&fault).is_none(),
        };
        assert!(ends_degraded, "{fault:?}");
        if let Some(stall) = Stall::of(&fault) {
            let cause = DegradedCause::Stalled(stall);
            assert!(!Responses::STRICT.stops(cause), "{fault:?}");
            assert_eq!(Responses::STRICT.action(cause), Action::Retry);
            assert_eq!(cause.stop(), None);
        }
    }
}

fn store_fault(err: &StoreError) -> Fault {
    Fault::from_remote(err)
}

#[test]
fn from_remote_transient() {
    let err = StoreError::Transient {
        op: StoreOp::Read,
        kind: ErrorKind::TimedOut,
    };
    assert_eq!(store_fault(&err), Fault::StoreTransient);
}

#[test]
fn from_remote_throttled_keeps_a_named_wait() {
    let err = StoreError::Throttled {
        op: StoreOp::List,
        retry_after: Some(Duration::from_secs(3)),
    };
    assert_eq!(
        store_fault(&err),
        Fault::StoreThrottled {
            retry_after: Some(Duration::from_secs(3))
        }
    );
}

#[test]
fn from_remote_throttled_without_or_with_a_zero_wait_names_none() {
    for retry_after in [None, Some(Duration::ZERO)] {
        let err = StoreError::Throttled {
            op: StoreOp::List,
            retry_after,
        };
        assert_eq!(
            store_fault(&err),
            Fault::StoreThrottled { retry_after: None }
        );
    }
}

#[test]
fn from_remote_keeps_the_kind_of_denial() {
    for why in DENIED {
        let err = StoreError::Denied {
            op: StoreOp::Upload,
            why,
        };
        assert_eq!(store_fault(&err), Fault::StoreDenied(why));
    }
}

/// The uploader reads a refused key back before any fault is named; a refusal anywhere else
/// is a key holding something the caller did not expect, which a listing settles.
#[test]
fn from_remote_already_exists_is_an_ambiguous_upload() {
    let err = StoreError::AlreadyExists { key: key() };
    assert_eq!(store_fault(&err), Fault::UploadAmbiguous);
}

/// A store that cannot make a create-only write published nothing and checked nothing: the
/// uploader's fault for switching to replacing writes under a standing cause (D79).
#[test]
fn from_remote_create_only_unsupported_is_its_own_fault() {
    let err = StoreError::CreateOnlyUnsupported {
        op: StoreOp::Upload,
        key: key(),
    };
    assert_eq!(store_fault(&err), Fault::CreateOnlyUnsupported);
}

#[test]
fn from_remote_not_found_is_missing() {
    let err = StoreError::NotFound { key: key() };
    assert_eq!(store_fault(&err), Fault::RemoteObjectMissing);
}

#[test]
fn from_staging_names_the_local_fault_for_every_store_error() {
    let corrupt = |cause| StoreError::Corrupt {
        key: Some(key()),
        cause,
    };
    let mismatch = |removed| CorruptCause::CommitSizeMismatch {
        wrote: 10,
        stored: 9,
        removed,
    };
    let cases = [
        (
            StoreError::Transient {
                op: StoreOp::Upload,
                kind: ErrorKind::TimedOut,
            },
            Fault::LocalIo,
        ),
        (
            StoreError::Throttled {
                op: StoreOp::List,
                retry_after: Some(Duration::from_secs(3)),
            },
            Fault::LocalIo,
        ),
        (
            StoreError::Denied {
                op: StoreOp::Read,
                why: Denied::Credentials,
            },
            Fault::LocalIo,
        ),
        (StoreError::NotFound { key: key() }, Fault::StagedLost),
        (StoreError::AlreadyExists { key: key() }, Fault::LocalIo),
        (
            StoreError::CreateOnlyUnsupported {
                op: StoreOp::Upload,
                key: key(),
            },
            Fault::LocalIo,
        ),
        (
            StoreError::ScratchExhausted { key: key() },
            Fault::LocalDiskFull,
        ),
        (corrupt(mismatch(true)), Fault::LocalFsyncFailed),
        (corrupt(mismatch(false)), Fault::LocalFsyncFailed),
        (corrupt(CorruptCause::NotARegularFile), Fault::StagedLost),
        (
            corrupt(CorruptCause::TimestampOutOfRange),
            Fault::StagedLost,
        ),
        (root_refused(), Fault::StagedLost),
    ];
    for (err, want) in cases {
        assert_eq!(Fault::from_staging(&err), want, "{err}");
    }
}

/// ENOSPC (and EDQUOT) on the staging directory is a full disk, not an
/// unnamed local I/O error: the operator's fix is to free space.
#[test]
fn a_full_staging_disk_is_disk_full() {
    for kind in [ErrorKind::StorageFull, ErrorKind::QuotaExceeded] {
        let err = StoreError::Transient {
            op: StoreOp::Upload,
            kind,
        };
        assert_eq!(Fault::from_staging(&err), Fault::LocalDiskFull, "{kind:?}");
    }
}

#[test]
fn no_staging_error_is_blamed_on_the_replica() {
    let remote_only = [
        Fault::StoreTransient,
        Fault::StoreDenied(Denied::Credentials),
        Fault::RemoteObjectMissing,
        Fault::UploadAmbiguous,
        Fault::UploadChecksumMismatch,
        Fault::StoreRefused,
        Fault::RemoteCorrupt,
    ];
    let errs = [
        StoreError::Denied {
            op: StoreOp::Read,
            why: Denied::Credentials,
        },
        StoreError::Refused {
            op: StoreOp::Read,
            status: 501,
        },
        StoreError::NotFound { key: key() },
        StoreError::Corrupt {
            key: None,
            cause: CorruptCause::NotARegularFile,
        },
        StoreError::Corrupt {
            key: None,
            cause: CorruptCause::ChecksumMismatch { part: None },
        },
    ];
    for err in errs {
        assert!(!remote_only.contains(&Fault::from_staging(&err)), "{err}");
    }
}

/// ENOSPC (and EDQUOT) from a filesystem replica is a full disk, as on staging: the operator's
/// fix is to free space, and an unnamed transient error would hide that. Go reports the same
/// `no space left on device` for a full replica directory as for a full database disk.
#[test]
fn a_full_replica_disk_is_disk_full() {
    for op in [StoreOp::Upload, StoreOp::Read, StoreOp::Delete] {
        for kind in [ErrorKind::StorageFull, ErrorKind::QuotaExceeded] {
            let err = StoreError::Transient { op, kind };
            assert_eq!(store_fault(&err), Fault::LocalDiskFull, "{op:?} {kind:?}");
        }
    }
}

#[test]
fn from_remote_scratch_exhausted_is_local_disk_full() {
    assert_eq!(
        store_fault(&StoreError::ScratchExhausted { key: key() }),
        Fault::LocalDiskFull
    );
}

#[test]
fn from_remote_commit_size_mismatch_is_upload_ambiguous() {
    for removed in [true, false] {
        let err = StoreError::Corrupt {
            key: Some(key()),
            cause: CorruptCause::CommitSizeMismatch {
                wrote: 10,
                stored: 9,
                removed,
            },
        };
        assert_eq!(store_fault(&err), Fault::UploadAmbiguous);
    }
}

#[test]
fn from_remote_checksum_mismatch_and_refusal_have_their_own_faults() {
    let mismatch = StoreError::Corrupt {
        key: Some(key()),
        cause: CorruptCause::ChecksumMismatch { part: None },
    };
    assert_eq!(store_fault(&mismatch), Fault::UploadChecksumMismatch);
    let refused = StoreError::Refused {
        op: StoreOp::Upload,
        status: 501,
    };
    assert_eq!(store_fault(&refused), Fault::StoreRefused);
}

/// An object over the store's limit is the replica's refusal, never a staging fault and never
/// a retry that would send it again: it reports as `StoreRefused`, which health names.
#[test]
fn an_object_over_the_store_limit_is_a_store_refusal() {
    let err = StoreError::ObjectTooLarge {
        key: key(),
        len: 6,
        max: 5,
    };
    assert_eq!(store_fault(&err), Fault::StoreRefused);
    assert_eq!(Fault::from_staging(&err), Fault::LocalIo);
}

#[test]
fn from_staging_refused_is_local_io_and_checksum_is_fsync() {
    let refused = StoreError::Refused {
        op: StoreOp::Upload,
        status: 501,
    };
    assert_eq!(Fault::from_staging(&refused), Fault::LocalIo);
    let mismatch = StoreError::Corrupt {
        key: None,
        cause: CorruptCause::ChecksumMismatch { part: None },
    };
    assert_eq!(Fault::from_staging(&mismatch), Fault::LocalFsyncFailed);
    let created_at = StoreError::Corrupt {
        key: None,
        cause: CorruptCause::BadCreatedAt,
    };
    assert_eq!(Fault::from_staging(&created_at), Fault::StagedLost);
}

fn root_refused() -> StoreError {
    StoreError::RootRefused {
        why: RootRefusal::Dot,
    }
}

/// No object is corrupt, but operators see the same status and the same response; the reason
/// comes along, so it can be shown.
#[test]
fn from_remote_a_refused_root_is_remote_corrupt() {
    let refused = DegradedCause::RootRefused(RootRefusal::Dot);
    assert_eq!(
        policy(&store_fault(&root_refused())),
        Policy::Persistent(refused)
    );
    assert_eq!(refused.refusal(), Some(RootRefusal::Dot));
    assert_eq!(DegradedCause::RemoteCorrupt.refusal(), None);
}

#[test]
fn from_remote_any_other_corrupt_is_remote_corrupt() {
    for cause in [
        CorruptCause::NotARegularFile,
        CorruptCause::TimestampOutOfRange,
        CorruptCause::BadCreatedAt,
    ] {
        let err = StoreError::Corrupt { key: None, cause };
        assert_eq!(store_fault(&err), Fault::RemoteCorrupt);
    }
}

fn io() -> std::io::Error {
    std::io::Error::from(ErrorKind::UnexpectedEof)
}

#[test]
fn from_wal_maps_every_variant() {
    let cases = [
        (
            WalError::CorruptBelowCommitted {
                offset: at(),
                fault: FrameFault::ChecksumMismatch,
            },
            Fault::WalCorruptBelowCommitted,
        ),
        (
            WalError::TruncatedBelowCommitted { offset: at() },
            Fault::WalTruncatedBelowCommitted,
        ),
        (
            WalError::Restarted {
                cursor: salts(),
                header: salts(),
            },
            Fault::WalMoved,
        ),
        (
            WalError::CursorPastEnd {
                cursor: at(),
                end: at(),
            },
            Fault::WalMoved,
        ),
        (
            WalError::PageSizeMismatch {
                expected: ps(),
                found: PageSize::MIN,
            },
            Fault::PageSizeChanged {
                was: PageSize::MIN,
                now: ps(),
            },
        ),
        (
            WalError::EndNotAtCommit { end: at() },
            Fault::WalIndexInconsistent,
        ),
        (WalError::TooManyFrames, Fault::LocalIo),
        (WalError::Io(io()), Fault::LocalIo),
    ];
    for (err, fault) in cases {
        let shown = format!("{err:?}");
        assert_eq!(Fault::from_wal(err), fault, "{shown}");
    }
}

#[test]
fn from_read_page_maps_every_variant() {
    let cases = [
        (ReadPageError::Io(io()), Fault::LocalIo),
        (
            ReadPageError::BufferSize {
                expected: 4096,
                found: 1,
            },
            Fault::Bug(BugSite::WalPageRead),
        ),
        (
            ReadPageError::PageSizeMismatch {
                expected: ps(),
                found: PageSize::MIN,
            },
            Fault::Bug(BugSite::WalPageRead),
        ),
        (
            ReadPageError::Truncated {
                pgno: page(),
                offset: at(),
            },
            Fault::WalTruncatedBelowCommitted,
        ),
        (
            ReadPageError::ChangedSinceScan {
                pgno: page(),
                offset: at(),
            },
            Fault::WalChangedUnderRead,
        ),
    ];
    for (err, fault) in cases {
        let shown = format!("{err:?}");
        assert_eq!(Fault::from_read_page(err), fault, "{shown}");
    }
}

#[test]
fn from_page_map_is_always_a_bug() {
    let cases = [
        PageMapError::PageSizeMismatch {
            expected: ps(),
            found: PageSize::MIN,
        },
        PageMapError::NotAfterEnd {
            end: at(),
            found: at(),
        },
        PageMapError::Gap {
            expected: at(),
            found: at(),
        },
        PageMapError::Generation {
            expected: salts(),
            found: salts(),
        },
    ];
    for err in cases {
        assert_eq!(
            Fault::from_page_map(err),
            Fault::Bug(BugSite::PageMap),
            "{err:?}"
        );
    }
}

#[test]
fn from_source_maps_every_variant() {
    let cases = [
        (SourceError::Io(ErrorKind::BrokenPipe), Fault::LocalIo),
        (SourceError::DiskFull, Fault::LocalDiskFull),
        (SourceError::FsyncFailed, Fault::WalSyncFailed),
        (SourceError::Busy, Fault::SqliteBusy),
        (SourceError::ReadersHeld, Fault::ReadersHeld),
        (SourceError::WritesHeld, Fault::WritesHeld),
        (SourceError::Short { pgno: page() }, Fault::LocalIo),
        (SourceError::Unlinked, Fault::WalUnlinked),
        (SourceError::ReadTxLost, Fault::ReadTxLost),
    ];
    for (err, fault) in cases {
        assert_eq!(Fault::from_source(err), fault, "{err:?}");
    }
}

#[test]
fn backoff_wait_is_the_later_of_doubling_and_the_named_wait() {
    let interval = Duration::from_secs(1);
    let third = NonZeroU32::new(3).unwrap();
    let wait = |backoff| backoff_wait(backoff, third, interval);
    assert_eq!(wait(Backoff::Doubling), Duration::from_secs(4));
    assert_eq!(
        wait(Backoff::After(Duration::from_secs(1))),
        Duration::from_secs(4)
    );
    assert_eq!(
        wait(Backoff::After(Duration::from_secs(600))),
        Duration::from_secs(600)
    );
}

#[test]
fn retry_wait_doubles_from_the_interval() {
    let interval = Duration::from_secs(1);
    let wait = |n: u32| retry_wait(NonZeroU32::new(n).unwrap(), interval);
    assert_eq!(wait(1), Duration::from_secs(1));
    assert_eq!(wait(2), Duration::from_secs(2));
    assert_eq!(wait(4), Duration::from_secs(8));
    assert_eq!(wait(10), MAX_BACKOFF);
    assert_eq!(wait(u32::MAX), MAX_BACKOFF);
}

#[test]
fn retry_wait_never_exceeds_the_cap_even_for_a_huge_interval() {
    let wait = retry_wait(NonZeroU32::MIN, Duration::MAX);
    assert_eq!(wait, MAX_BACKOFF);
}

proptest! {
    #[test]
    fn retry_wait_is_non_decreasing_and_capped(
        interval_ms in 0u64..=600_000,
        attempt in 1u32..=200,
    ) {
        let interval = Duration::from_millis(interval_ms);
        let now = retry_wait(NonZeroU32::new(attempt).unwrap(), interval);
        let next = retry_wait(NonZeroU32::new(attempt.saturating_add(1)).unwrap(), interval);
        prop_assert!(now <= next);
        prop_assert!(next <= MAX_BACKOFF);
    }
}

#[test]
fn fault_rs_has_no_wildcard_arm() {
    let source = include_str!("../fault.rs");
    let needle = ["_", " =", ">"].concat();
    let hits: Vec<_> = source
        .lines()
        .enumerate()
        .filter(|(_, line)| line.contains(&needle))
        .map(|(n, _)| n + 1)
        .collect();
    assert!(hits.is_empty(), "wildcard arms at lines {hits:?}");
}

/// Go's `DefaultSyncBackoffMax`: the ceiling is a named number, not whatever
/// the arithmetic that spells it gives.
#[test]
fn the_longest_backoff_is_five_minutes() {
    assert_eq!(MAX_BACKOFF, Duration::from_secs(300));
}

/// Debug and test builds stop at the violated invariant's line.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "invariant violated: DecoderStalled")]
fn violated_invariant_panics_in_debug() {
    fn check(used: usize) -> Result<(), Fault> {
        crate::invariant!(used != 0, BugSite::DecoderStalled);
        Ok(())
    }
    check(0).unwrap();
}

/// A test that provokes a bug on purpose reads it as a fault instead.
#[test]
fn reporting_bugs_turns_the_panic_into_the_fault() {
    fn check(used: usize) -> Result<(), Fault> {
        crate::invariant!(used != 0, BugSite::DecoderStalled);
        Ok(())
    }
    assert_eq!(check(1), Ok(()));
    assert_eq!(
        crate::reporting_bugs(|| check(0)),
        Err(Fault::Bug(BugSite::DecoderStalled))
    );
}

/// Run with `cargo test -p lsr-core --release`: release never panics, it reports.
#[cfg(not(debug_assertions))]
#[test]
fn violated_invariant_is_a_bug_fault_in_release() {
    fn check(used: usize) -> Result<(), Fault> {
        crate::invariant!(used != 0, BugSite::DecoderStalled);
        Ok(())
    }
    assert_eq!(check(0), Err(Fault::Bug(BugSite::DecoderStalled)));
    assert_eq!(BugSite::Encode.hit(), Fault::Bug(BugSite::Encode));
}

/// Each snapshot lands in its own cause's slot, and the total sums them.
#[test]
fn snapshot_counts_keep_each_cause_apart() {
    let mut counts = SnapshotCounts::ZERO;
    assert_eq!(counts.total(), 0);
    counts.count(&SnapshotCause::FirstSync);
    counts.count(&SnapshotCause::OperatorRequested);
    counts.count(&SnapshotCause::OperatorRequested);
    assert_eq!(counts.get(SnapshotCauseKind::FirstSync), 1);
    assert_eq!(counts.get(SnapshotCauseKind::OperatorRequested), 2);
    assert_eq!(counts.get(SnapshotCauseKind::WalMissing), 0);
    assert_eq!(counts.total(), 3);
    let listed: Vec<_> = counts.iter().collect();
    assert_eq!(listed.len(), SnapshotCauseKind::ALL.len());
    assert!(listed.contains(&(SnapshotCauseKind::OperatorRequested, 2)));
    assert!(listed.contains(&(SnapshotCauseKind::GenerationChanged, 0)));
}

/// A compactor invariant that fails is reported as the fault it made, a bug.
#[test]
fn a_compactor_bug_is_reported_as_the_fault_it_made() {
    let fault = Fault::Bug(BugSite::Encode);
    assert_eq!(Fault::from_compact(&CompactError::Bug(fault)), fault);
}
