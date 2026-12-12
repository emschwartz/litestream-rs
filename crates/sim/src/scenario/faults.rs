//! One scenario per [`Fault`], and the scenarios of faults that are not
//! faults: the clock stepping back.
//!
//! A persistent fault's scenarios hold under every set of responses: each
//! names its cause with [`Expect::Stopped`], which is a stop where the
//! responses stop and a degraded task where they keep trying, and the ones
//! whose fault clears also expect [`Expect::Recovered`].

use std::time::Duration;

use lsr_core::{
    DegradedCause, Denied, Did, Event, Fault, SnapshotCause, SourceError, SourceOp, StopCause,
    StoreError, StoreOp,
};
use lsr_ltx::PageSize;

use super::{
    CauseKind, EventMatch, Expect, FIRST, SEED, SETTLE, Scenario, build, commit, ticks,
    vacuum_page_size_change, vacuum_page_size_change_and_back,
};
use crate::generate::{AppAt, AppOp, EnvFault, MetaOp, Op, RemoteOp, Target, WalOp};
use crate::run::{RunReport, Seen};
use crate::seed::Seed;
use crate::sqlite::OtherProcessMode;
use crate::store::{FaultShape, RecorderEvent};

/// A [`Fault`] without its payload: one variant per fault, so a new fault
/// does not compile until [`fault_scenarios`] names its scenarios.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultKind {
    /// [`Fault::StoreTransient`].
    StoreTransient,
    /// [`Fault::StoreThrottled`].
    StoreThrottled,
    /// [`Fault::StoreDenied`] for [`Denied::Credentials`].
    StoreCredentials,
    /// [`Fault::StoreDenied`] for [`Denied::Permission`].
    StorePermission,
    /// [`Fault::StoreDenied`] for [`Denied::ClockSkew`].
    StoreClockSkew,
    /// [`Fault::StoreDenied`] for [`Denied::BucketMissing`].
    StoreBucketMissing,
    /// [`Fault::StoreDenied`] for [`Denied::Tls`].
    StoreTls,
    /// [`Fault::RemoteObjectMissing`].
    RemoteObjectMissing,
    /// [`Fault::UploadAmbiguous`].
    UploadAmbiguous,
    /// [`Fault::UploadChecksumMismatch`].
    UploadChecksumMismatch,
    /// [`Fault::StoreRefused`].
    StoreRefused,
    /// [`Fault::RemoteCorrupt`].
    RemoteCorrupt,
    /// [`Fault::RemoteAheadOfLocal`].
    RemoteAheadOfLocal,
    /// [`Fault::BridgeIdTaken`].
    BridgeIdTaken,
    /// [`Fault::OwnFileReplaced`].
    OwnFileReplaced,
    /// [`Fault::RemoteRegressed`].
    RemoteRegressed,
    /// [`Fault::StagedLost`].
    StagedLost,
    /// [`Fault::LocalDiskFull`].
    LocalDiskFull,
    /// [`Fault::LocalIo`].
    LocalIo,
    /// [`Fault::LocalFsyncFailed`].
    LocalFsyncFailed,
    /// [`Fault::WitnessRecordFull`].
    WitnessRecordFull,
    /// [`Fault::SqliteBusy`].
    SqliteBusy,
    /// [`Fault::ReadersHeld`].
    ReadersHeld,
    /// [`Fault::WritesHeld`].
    WritesHeld,
    /// [`Fault::WalMoved`].
    WalMoved,
    /// [`Fault::WalIndexInconsistent`].
    WalIndexInconsistent,
    /// [`Fault::WalChangedUnderRead`].
    WalChangedUnderRead,
    /// [`Fault::NothingToSnapshot`].
    NothingToSnapshot,
    /// [`Fault::ReadTxLost`].
    ReadTxLost,
    /// [`Fault::PageSizeChanged`].
    PageSizeChanged,
    /// [`Fault::WalCorruptBelowCommitted`].
    WalCorruptBelowCommitted,
    /// [`Fault::WalTruncatedBelowCommitted`].
    WalTruncatedBelowCommitted,
    /// [`Fault::WalUnlinked`].
    WalUnlinked,
    /// [`Fault::WalSyncFailed`].
    WalSyncFailed,
    /// [`Fault::DatabasePageMismatch`].
    DatabasePageMismatch,
    /// [`Fault::CreateOnlyUnsupported`].
    CreateOnlyUnsupported,
    /// [`Fault::ShutdownDeadline`].
    ShutdownDeadline,
    /// [`Fault::Bug`].
    Bug,
}

impl FaultKind {
    /// Every fault, in the order of [`Fault`].
    pub const ALL: [Self; 38] = [
        Self::StoreTransient,
        Self::StoreThrottled,
        Self::StoreCredentials,
        Self::StorePermission,
        Self::StoreClockSkew,
        Self::StoreBucketMissing,
        Self::StoreTls,
        Self::RemoteObjectMissing,
        Self::UploadAmbiguous,
        Self::UploadChecksumMismatch,
        Self::StoreRefused,
        Self::RemoteCorrupt,
        Self::RemoteAheadOfLocal,
        Self::BridgeIdTaken,
        Self::OwnFileReplaced,
        Self::RemoteRegressed,
        Self::StagedLost,
        Self::LocalDiskFull,
        Self::LocalIo,
        Self::LocalFsyncFailed,
        Self::WitnessRecordFull,
        Self::SqliteBusy,
        Self::ReadersHeld,
        Self::WritesHeld,
        Self::WalMoved,
        Self::WalIndexInconsistent,
        Self::WalChangedUnderRead,
        Self::NothingToSnapshot,
        Self::ReadTxLost,
        Self::PageSizeChanged,
        Self::WalCorruptBelowCommitted,
        Self::WalTruncatedBelowCommitted,
        Self::WalUnlinked,
        Self::WalSyncFailed,
        Self::DatabasePageMismatch,
        Self::CreateOnlyUnsupported,
        Self::ShutdownDeadline,
        Self::Bug,
    ];
}

impl FaultKind {
    /// The kind for one access refusal.
    #[must_use]
    pub const fn denied(why: Denied) -> Self {
        match why {
            Denied::Credentials => Self::StoreCredentials,
            Denied::Permission => Self::StorePermission,
            Denied::ClockSkew => Self::StoreClockSkew,
            Denied::BucketMissing => Self::StoreBucketMissing,
            Denied::Tls => Self::StoreTls,
        }
    }
}

impl From<&Fault> for FaultKind {
    fn from(fault: &Fault) -> Self {
        match fault {
            Fault::StoreTransient => Self::StoreTransient,
            Fault::StoreThrottled { .. } => Self::StoreThrottled,
            Fault::StoreDenied(why) => Self::denied(*why),
            Fault::RemoteObjectMissing => Self::RemoteObjectMissing,
            Fault::UploadAmbiguous => Self::UploadAmbiguous,
            Fault::UploadChecksumMismatch => Self::UploadChecksumMismatch,
            Fault::StoreRefused => Self::StoreRefused,
            // The simulator's replicas have a path, so no bucket is refused.
            Fault::RemoteCorrupt | Fault::RootRefused(_) => Self::RemoteCorrupt,
            Fault::RemoteAheadOfLocal => Self::RemoteAheadOfLocal,
            Fault::BridgeIdTaken => Self::BridgeIdTaken,
            Fault::OwnFileReplaced => Self::OwnFileReplaced,
            Fault::RemoteRegressed => Self::RemoteRegressed,
            Fault::StagedLost => Self::StagedLost,
            Fault::LocalDiskFull => Self::LocalDiskFull,
            Fault::LocalIo => Self::LocalIo,
            Fault::LocalFsyncFailed => Self::LocalFsyncFailed,
            Fault::WitnessRecordFull => Self::WitnessRecordFull,
            Fault::SqliteBusy => Self::SqliteBusy,
            Fault::ReadersHeld => Self::ReadersHeld,
            Fault::WritesHeld => Self::WritesHeld,
            Fault::WalMoved => Self::WalMoved,
            Fault::WalIndexInconsistent => Self::WalIndexInconsistent,
            Fault::WalChangedUnderRead => Self::WalChangedUnderRead,
            Fault::NothingToSnapshot => Self::NothingToSnapshot,
            Fault::ReadTxLost => Self::ReadTxLost,
            Fault::PageSizeChanged { .. } => Self::PageSizeChanged,
            Fault::WalCorruptBelowCommitted => Self::WalCorruptBelowCommitted,
            Fault::WalTruncatedBelowCommitted => Self::WalTruncatedBelowCommitted,
            Fault::WalUnlinked => Self::WalUnlinked,
            Fault::WalSyncFailed => Self::WalSyncFailed,
            Fault::DatabasePageMismatch { .. } => Self::DatabasePageMismatch,
            Fault::CreateOnlyUnsupported => Self::CreateOnlyUnsupported,
            Fault::ShutdownDeadline => Self::ShutdownDeadline,
            Fault::Bug(_) => Self::Bug,
        }
    }
}

/// The persistent cause a fault's policy names, if it has one.
#[must_use]
pub fn persistent_of(kind: FaultKind) -> Option<DegradedCause> {
    stop_of(kind).and_then(DegradedCause::of)
}

/// The stop cause a fault's policy names, if its policy can stop the engine.
#[must_use]
pub fn stop_of(kind: FaultKind) -> Option<StopCause> {
    let page = PageSize::MIN;
    match kind {
        FaultKind::StoreCredentials => Some(StopCause::StoreDenied(Denied::Credentials)),
        FaultKind::StorePermission => Some(StopCause::StoreDenied(Denied::Permission)),
        FaultKind::StoreClockSkew => Some(StopCause::StoreDenied(Denied::ClockSkew)),
        FaultKind::StoreBucketMissing => Some(StopCause::StoreDenied(Denied::BucketMissing)),
        FaultKind::StoreTls => Some(StopCause::StoreDenied(Denied::Tls)),
        FaultKind::StoreRefused => Some(StopCause::StoreRefused),
        FaultKind::RemoteCorrupt => Some(StopCause::RemoteCorrupt),
        FaultKind::RemoteAheadOfLocal | FaultKind::BridgeIdTaken | FaultKind::OwnFileReplaced => {
            Some(StopCause::OtherWriter)
        }
        FaultKind::RemoteRegressed => Some(StopCause::RemoteRegressed),
        FaultKind::PageSizeChanged => Some(StopCause::PageSizeChanged {
            was: page,
            now: page,
        }),
        FaultKind::WalCorruptBelowCommitted => Some(StopCause::WalCorrupt),
        FaultKind::WalTruncatedBelowCommitted => Some(StopCause::WalTruncated),
        FaultKind::WalUnlinked => Some(StopCause::WalUnlinked),
        FaultKind::WalSyncFailed => Some(StopCause::WalSyncFailed),
        FaultKind::DatabasePageMismatch => {
            lsr_ltx::PageNo::new(1, page).map(|pgno| StopCause::DatabasePageMismatch { pgno })
        }
        FaultKind::CreateOnlyUnsupported => Some(StopCause::ConditionalWritesUnsupported),
        FaultKind::ShutdownDeadline => Some(StopCause::Shutdown),
        FaultKind::Bug => Some(StopCause::Bug),
        FaultKind::StoreTransient
        | FaultKind::StoreThrottled
        | FaultKind::RemoteObjectMissing
        | FaultKind::UploadAmbiguous
        | FaultKind::UploadChecksumMismatch
        | FaultKind::StagedLost
        | FaultKind::LocalDiskFull
        | FaultKind::LocalIo
        | FaultKind::LocalFsyncFailed
        | FaultKind::WitnessRecordFull
        | FaultKind::SqliteBusy
        | FaultKind::ReadersHeld
        | FaultKind::WritesHeld
        | FaultKind::WalMoved
        | FaultKind::WalIndexInconsistent
        | FaultKind::WalChangedUnderRead
        | FaultKind::NothingToSnapshot
        | FaultKind::ReadTxLost => None,
    }
}

/// Whether a scenario's expectations name this fault: the retry it ends in,
/// or the stop cause its policy names.
#[must_use]
pub fn names_fault(scenario: &Scenario, kind: FaultKind) -> bool {
    scenario
        .expect
        .iter()
        .any(|want| match (want, stop_of(kind)) {
            (Expect::Event(EventMatch::Retrying(got)), _) => *got == kind,
            (Expect::Event(EventMatch::WritesHeld), _) => kind == FaultKind::WritesHeld,
            // The lost file's policy is a snapshot at the first transaction the
            // replica lacks, announced as this resnapshot.
            (Expect::Event(EventMatch::Resnapshot(CauseKind::NewestStagedFileUnreadable)), _) => {
                kind == FaultKind::StagedLost
            }
            (Expect::Stopped(got @ StopCause::StoreDenied(_)), Some(stop)) => *got == stop,
            (Expect::Stopped(got), Some(stop)) => {
                std::mem::discriminant(got) == std::mem::discriminant(&stop)
            }
            _ => false,
        })
}

/// The scenarios that make the engine meet [`kind`].
#[must_use]
pub fn fault_scenarios(kind: FaultKind) -> &'static [fn() -> Scenario] {
    match kind {
        FaultKind::StoreTransient => &[
            store_flaky_5pct,
            commit_fails_after_publish,
            fault_drops_what_the_engine_remembers_of_the_replica,
        ],
        FaultKind::StoreThrottled => &[store_429_retry_after],
        FaultKind::StoreCredentials => &[creds_revoked_mid_run],
        FaultKind::StorePermission => &[permission_revoked_mid_run],
        FaultKind::StoreClockSkew => &[clock_skewed_against_the_store_mid_run],
        FaultKind::StoreBucketMissing => &[bucket_deleted_mid_run],
        FaultKind::StoreTls => &[tls_fails_mid_run],
        FaultKind::RemoteObjectMissing => &[remote_file_deleted_externally],
        FaultKind::UploadAmbiguous => &[size_mismatch_on_commit],
        FaultKind::UploadChecksumMismatch => &[etag_mismatch_on_put],
        FaultKind::StoreRefused => &[store_refuses_upload],
        FaultKind::RemoteCorrupt => &[remote_bitrot_on_list_read],
        FaultKind::RemoteAheadOfLocal => &[
            older_copy_on_a_new_host,
            older_copy_with_the_working_folder_kept,
            second_writer_mid_run,
            second_writer_survives_restart,
            second_writer_between_whole_listings,
            super::foreign_file_while_down_stops,
        ],
        FaultKind::BridgeIdTaken => &[go_writes_inside_an_unsent_bridge],
        FaultKind::OwnFileReplaced => &[
            go_puts_over_an_uploaded_file,
            go_puts_another_state_under_an_id_this_engine_wrote,
        ],
        FaultKind::RemoteRegressed => &[bucket_rolled_back, bucket_rolled_back_while_idle],
        FaultKind::StagedLost => &[staged_byte_flip_before_upload, meta_dir_deleted_mid_run],
        FaultKind::LocalDiskFull => &[disk_full_on_staging],
        FaultKind::LocalIo => &[eio_on_wal_read],
        FaultKind::LocalFsyncFailed => &[fsync_fails_once],
        FaultKind::WitnessRecordFull => &[],
        FaultKind::SqliteBusy => &[shm_header_mid_update],
        FaultKind::ReadersHeld => &[readers_hold_the_wal],
        FaultKind::WritesHeld => &[writes_held_through_a_checkpoint],
        FaultKind::WalMoved => &[wal_header_torn_while_running],
        FaultKind::WalIndexInconsistent => &[shm_end_inside_tx],
        FaultKind::WalChangedUnderRead => &[frame_overwritten_between_scan_and_read],
        FaultKind::NothingToSnapshot => &[db_created_no_pages],
        FaultKind::ReadTxLost => &[reacquire_fails_after_checkpoint],
        FaultKind::PageSizeChanged => &[vacuum_page_size_change, vacuum_page_size_change_and_back],
        FaultKind::WalCorruptBelowCommitted => &[
            bit_flip_in_committed_frame,
            bit_flip_in_committed_frame_healed,
        ],
        FaultKind::WalTruncatedBelowCommitted => &[wal_truncated_externally_under_lock],
        FaultKind::WalUnlinked => &[wal_unlinked_mid_run],
        FaultKind::WalSyncFailed => &[
            wal_fsync_fails,
            wal_fsync_fails_then_power_loss,
            wal_fsync_fails_then_restart,
        ],
        FaultKind::DatabasePageMismatch => &[db_page_flipped_under_sync],
        FaultKind::CreateOnlyUnsupported => &[create_only_refused_mid_run],
        FaultKind::ShutdownDeadline => &[sigterm_during_upload],
        FaultKind::Bug => &[],
    }
}

/// Why a fault has no scenario that holds under every response set. [`FaultKind::Bug`]: the
/// oracle's bug-fault violation fails every run that meets it, so every scenario and every
/// random history asserts it never fires.
#[must_use]
pub const fn fault_reason(kind: FaultKind) -> Option<&'static str> {
    if matches!(kind, FaultKind::Bug) {
        Some("every run fails on it: the oracle's BugFault violation")
    } else if matches!(kind, FaultKind::WitnessRecordFull) {
        Some(
            "the witness record fills only when more puts are in doubt at once than it has room \
             for, which no fault the simulator plants holds; core's record tests reach it",
        )
    } else {
        None
    }
}

/// Scenarios that are not tied to one fault: the clock steps back.
#[must_use]
pub fn clock_scenarios() -> &'static [fn() -> Scenario] {
    &[
        clock_steps_back_10s,
        clock_steps_back_an_hour_mid_retry,
        clock_jumps_forward_an_hour,
    ]
}

/// Scenarios that are not tied to one fault: the application checkpoints on its own.
#[must_use]
pub fn app_scenarios() -> &'static [fn() -> Scenario] {
    &[app_autocheckpoints]
}

/// A checkpoint whose seal staged the app's commit inside the tick, and
/// whose next step then failed: the scenarios that are not tied to one fault.
/// A failed barrier release has none: the rules keep a barrier whose release
/// failed held, so the app never writes again (core's actor tests cover it).
#[must_use]
pub fn seal_scenarios() -> &'static [fn() -> Scenario] {
    &[
        sealed_then_checkpoint_busy,
        sealed_then_checkpoint_io,
        sealed_then_bump_busy,
        sealed_then_bump_io,
    ]
}

/// The crash windows of a compaction's output: the scenarios that are not tied
/// to one fault.
#[must_use]
pub fn window_scenarios() -> &'static [fn() -> Scenario] {
    &[
        corrupt_l1_publish_then_power_loss,
        corrupt_l2_publish_then_power_loss,
        corrupt_l9_publish_then_power_loss,
        corrupt_l0_publish_then_power_loss,
    ]
}

fn remote_fault(op: StoreOp, ahead: u16, shape: FaultShape) -> Op {
    Op::StoreFault {
        target: Target::Remote,
        op,
        ahead,
        shape,
    }
}

fn staging_fault(op: StoreOp, ahead: u16, shape: FaultShape) -> Op {
    Op::StoreFault {
        target: Target::Staging,
        op,
        ahead,
        shape,
    }
}

fn transient(op: StoreOp) -> StoreError {
    StoreError::Transient {
        op,
        kind: std::io::ErrorKind::ConnectionReset,
    }
}

/// A first commit, ticked until its first files are on the replica: the boot, the bridge and its
/// cap (`docs/decisions/D431.md`), and their uploads.
fn live() -> Vec<Op> {
    let mut ops = vec![commit(3, false)];
    ops.extend(ticks(FIRST));
    ops
}

fn injected(name: &'static str, fault: Vec<Op>, expect: Vec<Expect>) -> Scenario {
    let mut expect = expect;
    expect.push(Expect::Oracle);
    build(
        name,
        vec![
            live(),
            fault,
            vec![commit(2, false)],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        expect,
    )
}

fn retries(kind: FaultKind) -> Expect {
    Expect::Event(EventMatch::Retrying(kind))
}

/// Every call to the replica fails now and then, at 5 in 100.
#[must_use]
pub fn store_flaky_5pct() -> Scenario {
    let mut s = build(
        "store_flaky_5pct",
        vec![
            live(),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::Rate {
                        per_mille: 50,
                        err: transient(StoreOp::Upload),
                    },
                ),
                remote_fault(
                    StoreOp::List,
                    0,
                    FaultShape::Rate {
                        per_mille: 50,
                        err: transient(StoreOp::List),
                    },
                ),
            ],
            (0..40)
                .flat_map(|_| [commit(2, false), Op::Tick, Op::Tick])
                .collect(),
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::StoreTransient), Expect::Oracle],
    );
    s.seed = Seed::new(SEED);
    s
}

/// The store throttles one upload and names a wait longer than the first
/// backoff. The retry waits for the later of the two, and a tick that comes
/// early makes no call to the replica.
#[must_use]
pub fn store_429_retry_after() -> Scenario {
    let throttled = StoreError::Throttled {
        op: StoreOp::Upload,
        retry_after: Some(THROTTLE),
    };
    let mut s = build(
        "store_429_retry_after",
        vec![
            live(),
            vec![
                remote_fault(StoreOp::Upload, 0, FaultShape::Error(throttled)),
                commit(2, false),
                Op::Tick,
                Op::Tick,
                // The clock is at the retry time now; one second before the
                // wait ends is later than the tick that failed.
                Op::ClockJump(-1_500),
                Op::Tick,
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::StoreThrottled), Expect::Oracle],
    );
    s.check = Some(throttle_waits);
    s
}

const THROTTLE: Duration = Duration::from_secs(2);

fn throttle_waits(report: &RunReport) -> Result<(), String> {
    use lsr_core::{Backoff, backoff_wait};
    let mut began = None;
    let mut waiting: Option<lsr_ltx::Timestamp> = None;
    let mut early = 0_u32;
    for seen in &report.seen {
        match seen {
            Seen::Tick {
                at, remote_calls, ..
            } => {
                began = Some(*at);
                if let Some(until) = waiting {
                    if *at < until {
                        early = early.saturating_add(1);
                        if *remote_calls != 0 {
                            return Err(format!(
                                "{remote_calls} calls to the replica at {at:?}, before {until:?}"
                            ));
                        }
                    } else {
                        waiting = None;
                    }
                }
            }
            Seen::Event(Event::Retrying {
                fault:
                    Fault::StoreThrottled {
                        retry_after: Some(named),
                    },
                until,
                ..
            }) => {
                let at = began.ok_or("a retry with no tick before it")?;
                let wait = backoff_wait(
                    Backoff::After(*named),
                    std::num::NonZeroU32::MIN,
                    std::time::Duration::from_secs(1),
                );
                let want = at
                    .unix_millis()
                    .saturating_add(i64::try_from(wait.as_millis()).unwrap_or(i64::MAX));
                if until.unix_millis() != want {
                    return Err(format!(
                        "waits until {until:?}, the later of the backoff and the named wait is {want}"
                    ));
                }
                waiting = Some(*until);
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle => {}
        }
    }
    if early == 0 {
        return Err("no tick came before the wait ended".to_owned());
    }
    Ok(())
}

/// A stop for the scenario's fault, not the end of a drain whose deadline a
/// degraded task outlasted.
fn stopped_by_fault(seen: &Seen) -> bool {
    matches!(seen, Seen::Stop(cause) if *cause != StopCause::Shutdown)
}

/// No later tick calls the replica: the stop is final until a restart. Where
/// the responses keep trying there is no stop to be quiet after: a task was
/// degraded instead, which the expectations check.
fn quiet_after_stop(report: &RunReport) -> Result<(), String> {
    let degraded = report
        .seen
        .iter()
        .any(|seen| matches!(seen, Seen::Event(Event::Degraded { .. })));
    if degraded && !report.seen.iter().any(stopped_by_fault) {
        return Ok(());
    }
    let mut stopped = false;
    for (at, seen) in report.seen.iter().enumerate() {
        match seen {
            Seen::Stop(_) if stopped_by_fault(seen) => stopped = true,
            // A stopped engine only reports its stop: a boot asking for a
            // takeover record is a new process's, as a boot is.
            Seen::Event(Event::Booted { .. } | Event::TakeoverWanted(_)) => stopped = false,
            // A restore's reboot lists the replica in its first tick, and the
            // oracle has just judged: that tick is not the stopped engine's.
            Seen::Tick { remote_calls, .. }
                if stopped
                    && *remote_calls != 0
                    && !matches!(
                        at.checked_sub(1).and_then(|p| report.seen.get(p)),
                        Some(Seen::Oracle)
                    ) =>
            {
                return Err(format!(
                    "{remote_calls} calls to the replica after the stop"
                ));
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => {}
        }
    }
    if report.seen.iter().any(stopped_by_fault) {
        Ok(())
    } else {
        Err("the engine never stopped".to_owned())
    }
}

/// The store refuses an upload for `why` in the middle of the run: a stop
/// under that kind of refusal and no other, and no further calls.
fn store_denies_upload(name: &'static str, why: Denied) -> Scenario {
    let mut s = injected(
        name,
        vec![remote_fault(
            StoreOp::Upload,
            0,
            FaultShape::Error(StoreError::Denied {
                op: StoreOp::Upload,
                why,
            }),
        )],
        vec![
            Expect::Stopped(StopCause::StoreDenied(why)),
            Expect::Recovered,
        ],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// The credentials stop working in the middle of the run.
#[must_use]
pub fn creds_revoked_mid_run() -> Scenario {
    store_denies_upload("creds_revoked_mid_run", Denied::Credentials)
}

/// A policy starts refusing uploads in the middle of the run.
#[must_use]
pub fn permission_revoked_mid_run() -> Scenario {
    store_denies_upload("permission_revoked_mid_run", Denied::Permission)
}

/// The host clock drifts too far from the store's in the middle of the run.
#[must_use]
pub fn clock_skewed_against_the_store_mid_run() -> Scenario {
    store_denies_upload("clock_skewed_against_the_store_mid_run", Denied::ClockSkew)
}

/// The bucket is deleted in the middle of the run.
#[must_use]
pub fn bucket_deleted_mid_run() -> Scenario {
    store_denies_upload("bucket_deleted_mid_run", Denied::BucketMissing)
}

/// The store's certificate stops verifying in the middle of the run.
#[must_use]
pub fn tls_fails_mid_run() -> Scenario {
    store_denies_upload("tls_fails_mid_run", Denied::Tls)
}

/// The backend refuses an upload for a reason a retry does not change.
#[must_use]
pub fn store_refuses_upload() -> Scenario {
    let mut s = injected(
        "store_refuses_upload",
        vec![remote_fault(
            StoreOp::Upload,
            0,
            FaultShape::Error(StoreError::Refused {
                op: StoreOp::Upload,
                status: 403,
            }),
        )],
        vec![Expect::Stopped(StopCause::StoreRefused), Expect::Recovered],
    );
    s.check = Some(quiet_after_stop);
    s
}

fn some_key() -> lsr_core::FileKey {
    lsr_core::FileKey::new(
        lsr_core::Level::ZERO,
        lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
    )
}

/// A file the listing named is gone when boot reads it back: another process
/// deleted it (the first read after the listing). A compaction that loses an input replans
/// instead, so boot is where this fault reaches the engine.
#[must_use]
pub fn remote_file_deleted_externally() -> Scenario {
    build(
        "remote_file_deleted_externally",
        vec![
            vec![commit(3, false)],
            ticks(FIRST),
            vec![
                remote_fault(
                    StoreOp::Read,
                    0,
                    FaultShape::Error(StoreError::NotFound { key: some_key() }),
                ),
                Op::Restart,
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::RemoteObjectMissing), Expect::Oracle],
    )
}

/// The commit publishes the object and then fails: the response was lost.
#[must_use]
pub fn commit_fails_after_publish() -> Scenario {
    injected(
        "commit_fails_after_publish",
        vec![remote_fault(
            StoreOp::Upload,
            0,
            FaultShape::ErrorAfterPublish(transient(StoreOp::Upload)),
        )],
        vec![retries(FaultKind::StoreTransient)],
    )
}

/// The commit reports a size that is not the size written.
#[must_use]
pub fn size_mismatch_on_commit() -> Scenario {
    injected(
        "size_mismatch_on_commit",
        vec![remote_fault(StoreOp::Upload, 0, FaultShape::SizeMismatch)],
        vec![retries(FaultKind::UploadAmbiguous)],
    )
}

/// The store says the stored bytes are not the ones sent. The uploader deletes nothing and
/// writes the key again with no listing between; the store kept the bytes, so the create-only
/// retry is refused and reads them back (`docs/decisions/D280.md`).
#[must_use]
pub fn etag_mismatch_on_put() -> Scenario {
    let mut s = injected(
        "etag_mismatch_on_put",
        vec![remote_fault(
            StoreOp::Upload,
            0,
            FaultShape::ChecksumMismatch,
        )],
        vec![retries(FaultKind::UploadChecksumMismatch)],
    );
    s.check = Some(kept_then_put_again);
    s
}

fn kept_then_put_again(report: &RunReport) -> Result<(), String> {
    // The retry's refusal reads the kept bytes back: the key was never deleted.
    let mut rejected = false;
    let mut confirmed = false;
    for seen in &report.seen {
        match seen {
            Seen::Event(Event::Retrying {
                fault: Fault::UploadChecksumMismatch,
                ..
            }) => rejected = true,
            Seen::Event(Event::Uploaded(lsr_core::Did::AlreadyPut(_))) if rejected => {
                confirmed = true;
                break;
            }
            Seen::Event(Event::Uploaded(other)) if rejected => {
                return Err(format!(
                    "the retry did not read the kept key back: {other:?}"
                ));
            }
            Seen::Tick { remote_lists, .. } if rejected && *remote_lists != 0 => {
                return Err(
                    "the replica was listed between the rejection and the rewrite".to_owned(),
                );
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => {}
        }
    }
    if !confirmed {
        return Err("the retry after the rejection confirmed no kept key".to_owned());
    }
    Ok(())
}

/// The staging directory is gone and the replica is read back at boot (the first read
/// after the listing): one byte of the newest object has rotted, there is no staged copy to compare with, so
/// the object must decode, and it does not.
#[must_use]
pub fn remote_bitrot_on_list_read() -> Scenario {
    build(
        "remote_bitrot_on_list_read",
        vec![
            live(),
            vec![
                remote_fault(StoreOp::Read, 0, FaultShape::FlipByteOnRead { at: 100 }),
                Op::EnvFault(EnvFault::WipeStaging),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Stopped(StopCause::RemoteCorrupt),
            Expect::Recovered,
            Expect::Oracle,
        ],
    )
}

/// A Go-shaped writer puts a file at each id of a bridge the engine staged and has not sent
/// yet, then stops. A restart with a new meta directory puts the id past the replica's tip in
/// doubt, so the engine stages its bridge over that id and the next; its put fails, and the
/// other writer's files go up at both ids before the engine lists again. The file at the
/// bridge's second id records no WAL chain checksum, so it is not the engine's own, and the
/// engine stops for another writer instead of building its cap on it (`docs/decisions/D497.md`).
/// Before, the engine confirmed the other writer's file and put its cap above it.
#[must_use]
pub fn go_writes_inside_an_unsent_bridge() -> Scenario {
    let failed_put = |ahead| {
        remote_fault(
            StoreOp::Upload,
            ahead,
            FaultShape::Error(transient(StoreOp::Upload)),
        )
    };
    let mut s = build(
        "go_writes_inside_an_unsent_bridge",
        vec![
            live(),
            vec![
                Op::Remote(RemoteOp::GoStart),
                Op::Shutdown,
                Op::Meta(MetaOp::DeleteAll),
                failed_put(0),
                failed_put(1),
                failed_put(2),
                Op::Restart,
                Op::Tick,
                Op::Tick,
                Op::Tick,
                Op::Tick,
                commit(1, false),
                Op::Remote(RemoteOp::GoPut),
                commit(1, false),
                Op::Remote(RemoteOp::GoPut),
                Op::Crash(crate::sqlite::CrashKind::Process),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// Another writer put two transactions on the replica while the engine staged
/// one. The upload's reply is lost, so the engine lists, and finds the replica
/// ahead of everything it staged.
#[must_use]
pub fn second_writer_mid_run() -> Scenario {
    let mut s = build(
        "second_writer_mid_run",
        vec![
            live(),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::ErrorAfterPublish(transient(StoreOp::Upload)),
                ),
                commit(2, false),
                Op::Remote(RemoteOp::PutUnrecognized),
                Op::Remote(RemoteOp::PutUnrecognized),
            ],
            ticks(SETTLE),
            vec![Op::Remote(RemoteOp::RemoveUnrecognized), Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// Issue #346: a writer that puts without a condition (Go) writes over a level-0 file this
/// engine uploaded, below the newest, at another length, and writes nothing past it, so no
/// file stands above the engine's position and the uploader's read-back of the newest key
/// does not see it. The next maintenance listing shows the key at a length this
/// process did not put, and the engine stops for another writer before it plans anything from
/// that listing. Before, nothing judged a key the engine had written: it went on, and its
/// next compaction took the other writer's file into level 1.
#[must_use]
pub fn go_puts_over_an_uploaded_file() -> Scenario {
    let mut s = build(
        "go_puts_over_an_uploaded_file",
        vec![
            live(),
            steady(2),
            vec![
                Op::Remote(RemoteOp::PutOverBelowNewest),
                Op::ClockJump(40_000),
            ],
            ticks(SETTLE),
        ],
        vec![Expect::Stopped(StopCause::OtherWriter)],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// Issue #346 as Go makes it: a Go replicator starts on the bucket and numbers its next file
/// from the tip it lists; this engine then uploads two commits, the first under that id; Go
/// puts its file under the same id, holding every page of the newest state, so the object
/// has another length and another database than this engine's file at that id. No file stands
/// past the engine's position. The engine's next whole listing must stop it for another
/// writer, and the run judges that deadline at every tick (`Violation::OtherWriterMissed`).
/// Before, nothing judged a key the engine had written and it went on.
#[must_use]
pub fn go_puts_another_state_under_an_id_this_engine_wrote() -> Scenario {
    let mut s = build(
        "go_puts_another_state_under_an_id_this_engine_wrote",
        vec![
            live(),
            steady(1),
            vec![Op::Remote(RemoteOp::GoStart)],
            steady(2),
            vec![Op::Remote(RemoteOp::GoPut), Op::ClockJump(40_000)],
            ticks(SETTLE),
        ],
        vec![Expect::Stopped(StopCause::OtherWriter)],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// Work that leaves the engine listing a tail of the replica instead of all of it: the
/// clock moves past a compaction window each round, so maintenance has something to plan.
fn steady(rounds: usize) -> Vec<Op> {
    let mut ops = Vec::new();
    for _ in 0..rounds {
        ops.push(commit(2, false));
        ops.push(Op::ClockJump(40_000));
        ops.extend(ticks(3));
    }
    ops
}

/// The listings one tick made (recorded before the tick's own event), in order.
fn listings(report: &RunReport) -> Vec<(usize, u64)> {
    report
        .seen
        .iter()
        .enumerate()
        .filter_map(|(at, seen)| match seen {
            Seen::Tick { remote_lists, .. } => Some((at, *remote_lists)),
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle => None,
        })
        .collect()
}

/// A listing of every level asks for this many pages at least; a tail pass asks for fewer.
const WHOLE_LISTING: u64 = 10;

/// Another writer's file lands between two whole listings, while the engine lists a tail and
/// uploads nothing: level 0 is always listed whole, so maintenance alone stops the engine.
#[must_use]
pub fn second_writer_between_whole_listings() -> Scenario {
    let mut s = build(
        "second_writer_between_whole_listings",
        vec![
            live(),
            steady(3),
            // No commit: the upload path would find it, and the point is that maintenance does.
            vec![Op::Remote(RemoteOp::PutUnrecognized), Op::ClockJump(40_000)],
            ticks(SETTLE),
            vec![Op::Remote(RemoteOp::RemoveUnrecognized), Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle],
    );
    s.check = Some(|report| {
        let stop = report
            .seen
            .iter()
            .position(|seen| matches!(seen, Seen::Stop(StopCause::OtherWriter)))
            .ok_or("the engine never stopped")?;
        let tail_passes = listings(report)
            .iter()
            .filter(|(at, lists)| *at < stop && (1..WHOLE_LISTING).contains(lists))
            .count();
        if tail_passes == 0 {
            return Err("no tail pass ran before the stop: the scenario tests nothing".into());
        }
        quiet_after_stop(report)
    });
    s
}

/// A fault drops what the engine remembers of the replica: the first listing after it asks for
/// every level, where the passes before it asked for a tail.
#[must_use]
pub fn fault_drops_what_the_engine_remembers_of_the_replica() -> Scenario {
    let mut s = build(
        "fault_drops_what_the_engine_remembers_of_the_replica",
        vec![
            live(),
            steady(3),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::ErrorAfterPublish(transient(StoreOp::Upload)),
                ),
                commit(2, false),
            ],
            ticks(SETTLE),
            steady(2),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::StoreTransient), Expect::Oracle],
    );
    s.check = Some(|report| {
        let fault = report
            .seen
            .iter()
            .position(|seen| matches!(seen, Seen::Event(Event::Retrying { .. })))
            .ok_or("no retried fault")?;
        let all = listings(report);
        if !all
            .iter()
            .any(|(at, lists)| *at < fault && (1..WHOLE_LISTING).contains(lists))
        {
            return Err("no tail pass before the fault: the scenario tests nothing".into());
        }
        // Passes of five levels or more are maintenance's: the first after the fault is whole.
        let after = all
            .iter()
            .find(|(at, lists)| *at > fault && *lists >= 5)
            .ok_or("no maintenance listing after the fault")?;
        if after.1 < WHOLE_LISTING {
            return Err(format!(
                "the first listing after the fault asked for {} pages, not every level",
                after.1
            ));
        }
        Ok(())
    });
    s
}

/// As [`second_writer_mid_run`], then a supervisor restarts the engine while
/// the other writer's files still stand: the restart must stop again, not take
/// them as history and snapshot above them. Once an operator removes them and
/// restarts it once more, the engine replicates again.
#[must_use]
pub fn second_writer_survives_restart() -> Scenario {
    let mut s = build(
        "second_writer_survives_restart",
        vec![
            live(),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::ErrorAfterPublish(transient(StoreOp::Upload)),
                ),
                commit(2, false),
                Op::Remote(RemoteOp::PutUnrecognized),
                Op::Remote(RemoteOp::PutUnrecognized),
            ],
            ticks(SETTLE),
            vec![Op::Restart, commit(1, false)],
            ticks(SETTLE),
            vec![
                Op::Remote(RemoteOp::RemoveUnrecognized),
                Op::Remote(RemoteOp::RemoveUnrecognized),
                Op::Restart,
                commit(1, false),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle],
    );
    s.check = Some(stop_survives_restart);
    s
}

/// The first stop for another writer is followed, at the restart's boot (the
/// first tick after it that calls the replica), by another stop and nothing
/// else: no boot, no snapshot above the other writer's files. Later a boot
/// replicates and no stop follows it.
fn stop_survives_restart(report: &RunReport) -> Result<(), String> {
    let seen = &report.seen;
    let other = |seen: &Seen| matches!(seen, Seen::Stop(StopCause::OtherWriter));
    let first = seen
        .iter()
        .position(other)
        .ok_or("the engine never stopped for another writer")?;
    let calls = |seen: &Seen| matches!(seen, Seen::Tick { remote_calls, .. } if *remote_calls > 0);
    let boot = seen
        .iter()
        .skip(first)
        .position(calls)
        .map(|at| at.saturating_add(first))
        .ok_or("no tick after the stop called the replica")?;
    let verdict = seen
        .iter()
        .skip(boot.saturating_add(1))
        .find(|seen| !matches!(seen, Seen::Tick { .. }));
    if !verdict.is_some_and(other) {
        return Err(format!(
            "the restart with the other writer's files still there did {verdict:?}, not stop"
        ));
    }
    let booted = seen
        .iter()
        .rposition(|seen| matches!(seen, Seen::Event(Event::Booted { .. })))
        .filter(|at| *at > boot)
        .ok_or("the engine never booted once the other writer's files were gone")?;
    let after = seen.get(booted..).unwrap_or_default();
    if after.iter().any(other) {
        return Err("the engine still stopped once the other writer's files were gone".to_owned());
    }
    let replicated = seen
        .iter()
        .skip(boot)
        .any(|seen| matches!(seen, Seen::Event(Event::Uploaded(_))));
    if !replicated {
        return Err("the engine never replicated again after the operator's restart".to_owned());
    }
    Ok(())
}

/// The replica lost its newest files after the engine had confirmed them: the
/// next listing is behind what was confirmed.
#[must_use]
pub fn bucket_rolled_back() -> Scenario {
    let mut s = build(
        "bucket_rolled_back",
        vec![
            live(),
            vec![
                commit(2, false),
                Op::Tick,
                Op::Tick,
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::ErrorAfterPublish(transient(StoreOp::Upload)),
                ),
                commit(2, false),
                Op::Tick,
                Op::Tick,
                Op::Remote(RemoteOp::RollBack),
                Op::Remote(RemoteOp::RollBack),
            ],
            // Room for the snapshot over two ids and its cap that follow the drop.
            ticks(SETTLE * 2),
            vec![Op::Restore],
        ],
        vec![
            Expect::Stopped(StopCause::RemoteRegressed),
            Expect::Recovered,
            Expect::Oracle,
        ],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// The replica loses its newest file while the engine is idle, after its upload and before
/// the maintenance listing that follows it. The settling ticks first give the engine a whole
/// listing, so the listing that follows is a short pass, whose own check reports it (a whole
/// listing is checked separately, and would report it first on a fresh engine): the listing ends below what the engine confirmed,
/// the regression is reported and, as configured, replication goes on. The engine let go of
/// the confirmed file's token, so it drops the staged copy; it had sent that id, so the
/// snapshot that follows takes two ids and a cap follows (`docs/decisions/D425.md`), and a
/// restore finds the replica whole.
#[must_use]
pub fn bucket_rolled_back_while_idle() -> Scenario {
    build(
        "bucket_rolled_back_while_idle",
        vec![
            live(),
            ticks(SETTLE),
            vec![
                commit(2, false),
                Op::Tick,
                Op::Tick,
                Op::Remote(RemoteOp::RollBack),
            ],
            ticks(SETTLE * 2),
            vec![Op::Restore],
        ],
        vec![
            Expect::Stopped(StopCause::RemoteRegressed),
            Expect::Recovered,
            Expect::Oracle,
        ],
    )
}

/// One staged file does not verify at upload, and a later one is staged after
/// it.
#[must_use]
pub fn staged_byte_flip_before_upload() -> Scenario {
    let mut s = build(
        "staged_byte_flip_before_upload",
        vec![
            live(),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::Error(transient(StoreOp::Upload)),
                ),
                commit(2, false),
                Op::Tick,
                commit(2, false),
                Op::Tick,
                Op::Meta(MetaOp::FlipNewestByte),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Resnapshot(
                CauseKind::NewestStagedFileUnreadable,
            )),
            Expect::Event(EventMatch::Snapshotted),
            Expect::Oracle,
        ],
    );
    s.check = Some(staged_files_dropped);
    s
}

/// The staging directory is deleted while the engine runs.
#[must_use]
pub fn meta_dir_deleted_mid_run() -> Scenario {
    let mut s = build(
        "meta_dir_deleted_mid_run",
        vec![
            live(),
            vec![
                remote_fault(
                    StoreOp::Upload,
                    0,
                    FaultShape::Error(transient(StoreOp::Upload)),
                ),
                commit(2, false),
                Op::Tick,
                commit(2, false),
                Op::Tick,
                Op::Meta(MetaOp::DeleteAll),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Resnapshot(
                CauseKind::NewestStagedFileUnreadable,
            )),
            Expect::Event(EventMatch::Snapshotted),
            Expect::Oracle,
        ],
    );
    s.check = Some(staged_files_dropped);
    s
}

fn staged_files_dropped(report: &RunReport) -> Result<(), String> {
    let mut lost = false;
    for seen in &report.seen {
        match seen {
            Seen::Stop(cause) => return Err(format!("stopped: {cause:?}")),
            Seen::Event(Event::Degraded { cause, .. }) => {
                return Err(format!("degraded: {cause:?}"));
            }
            Seen::Event(Event::Resnapshot(SnapshotCause::NewestStagedFileUnreadable)) => {
                lost = true
            }
            Seen::Event(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => {}
        }
    }
    if lost {
        Ok(())
    } else {
        Err("the lost staged file did not turn into a snapshot".to_owned())
    }
}

/// Staging has no room for the next file.
#[must_use]
pub fn disk_full_on_staging() -> Scenario {
    let full = StoreError::ScratchExhausted { key: some_key() };
    injected(
        "disk_full_on_staging",
        vec![staging_fault(StoreOp::Upload, 0, FaultShape::Error(full))],
        vec![retries(FaultKind::LocalDiskFull)],
    )
}

/// Reading the WAL fails with EIO.
#[must_use]
pub fn eio_on_wal_read() -> Scenario {
    injected(
        "eio_on_wal_read",
        vec![
            commit(2, false),
            Op::EnvFault(EnvFault::Source(
                SourceOp::Open,
                SourceError::Io(std::io::ErrorKind::Other),
            )),
        ],
        vec![retries(FaultKind::LocalIo)],
    )
}

/// The staging directory's fsync fails once: the written size differs.
#[must_use]
pub fn fsync_fails_once() -> Scenario {
    injected(
        "fsync_fails_once",
        vec![staging_fault(
            StoreOp::Upload,
            0,
            FaultShape::Error(StoreError::Corrupt {
                key: Some(some_key()),
                cause: lsr_core::CorruptCause::CommitSizeMismatch {
                    wrote: 100,
                    stored: 99,
                    removed: true,
                },
            }),
        )],
        vec![retries(FaultKind::LocalFsyncFailed)],
    )
}

/// Another connection holds the write lock when the checkpoint asks for its barrier: the
/// checkpoint waits and asks again, and nothing fails.
#[must_use]
pub fn busy_on_barrier() -> Scenario {
    let mut s = injected(
        "busy_on_barrier",
        vec![
            Op::EnvFault(EnvFault::Source(SourceOp::BeginBarrier, SourceError::Busy)),
            commit(9, true),
        ],
        vec![Expect::Event(EventMatch::CheckpointDeferred)],
    );
    s.check = Some(nothing_failed_and_nothing_snapshotted);
    s
}

/// No step failed and no snapshot was announced: what a write lock that another connection
/// holds must cost a checkpoint.
fn nothing_failed_and_nothing_snapshotted(report: &RunReport) -> Result<(), String> {
    let bad = report.seen.iter().find(|seen| {
        matches!(
            seen,
            Seen::Event(Event::Retrying { .. } | Event::Degraded { .. } | Event::Resnapshot(_))
        )
    });
    bad.map_or(Ok(()), |seen| Err(format!("the run saw {seen:?}")))
}

/// A writer begins its transaction between the PASSIVE's barrier and the sequence bump, in a
/// WAL the checkpoint copied whole, so it restarts the WAL and holds the write lock when the
/// bump asks for it (nine frames make the checkpoint due; the commit after the tick ends the
/// writer's transaction). No fault is injected: this is an application writing. The engine
/// follows the restart with no retry and no snapshot, the needless-snapshot oracle judges
/// the run with nothing to excuse one, and the restore holds every commit. That the restart
/// happens is held by the planted bug `unpinned-after-own-checkpoint`, which this scenario
/// must fail under.
#[must_use]
pub fn bump_overtaken_then_the_wal_restarts() -> Scenario {
    let mut ops = vec![
        commit(9, true),
        Op::AppInTick {
            at: AppAt::Before(SourceOp::BumpSeq),
            op: AppOp::Spill { pages: 2 },
        },
        commit(2, false),
    ];
    ops.extend(ticks(SETTLE));
    ops.push(Op::Restore);
    let mut s = build(
        "bump_overtaken_then_the_wal_restarts",
        vec![live(), ops],
        vec![
            Expect::Event(EventMatch::Checkpointed(lsr_core::CheckpointMode::Passive)),
            Expect::Oracle,
        ],
    );
    s.check = Some(overtaken_at_the_bump);
    s
}

fn overtaken_at_the_bump(report: &RunReport) -> Result<(), String> {
    if report.reach.get("point.BumpSeq.Spill.ran") != 1 {
        return Err("no write transaction began right before the sequence bump".to_owned());
    }
    nothing_failed_and_nothing_snapshotted(report)
}

/// A writer holds the write lock, with frames it has not committed, when the checkpoint comes
/// due: no fault is injected. The tick defers the checkpoint and fails nothing; the writer
/// commits, the wait (ten milliseconds) passes, the checkpoint runs, and the restore holds
/// every commit.
#[must_use]
pub fn write_lock_held_at_the_barrier() -> Scenario {
    let mut ops = vec![
        commit(9, true),
        Op::Spill,
        Op::Tick,
        commit(2, false),
        Op::ClockJump(10),
    ];
    ops.extend(ticks(SETTLE));
    ops.push(Op::Restore);
    let mut s = build(
        "write_lock_held_at_the_barrier",
        vec![live(), ops],
        vec![
            Expect::Event(EventMatch::CheckpointDeferred),
            Expect::Event(EventMatch::Checkpointed(lsr_core::CheckpointMode::Passive)),
            Expect::Oracle,
        ],
    );
    s.check = Some(nothing_failed_and_nothing_snapshotted);
    s
}

/// The application's readers hold the WAL when a checkpoint is asked for: it is
/// refused before SQLite is asked, and retried.
#[must_use]
pub fn readers_hold_the_wal() -> Scenario {
    injected(
        "readers_hold_the_wal",
        vec![
            Op::EnvFault(EnvFault::Source(
                SourceOp::Checkpoint,
                SourceError::ReadersHeld,
            )),
            commit(9, true),
        ],
        vec![retries(FaultKind::ReadersHeld)],
    )
}

/// The replicator holds the application's writes when a checkpoint comes due: the checkpoint
/// waits, uncounted and never degraded, and runs once writes go through again.
#[must_use]
pub fn writes_held_through_a_checkpoint() -> Scenario {
    injected(
        "writes_held_through_a_checkpoint",
        vec![
            Op::EnvFault(EnvFault::Source(
                SourceOp::Checkpoint,
                SourceError::WritesHeld,
            )),
            commit(9, true),
        ],
        vec![Expect::Event(EventMatch::WritesHeld)],
    )
}

/// A writer is mid-update in the wal-index header.
#[must_use]
pub fn shm_header_mid_update() -> Scenario {
    injected(
        "shm_header_mid_update",
        vec![commit(2, false), Op::EnvFault(EnvFault::ShmMidUpdate)],
        vec![retries(FaultKind::SqliteBusy)],
    )
}

/// A TRUNCATE from outside empties the WAL between the engine's steps, while
/// its read was lapsed. The next sync is a `WalMissing` snapshot, which writes
/// the WAL header itself rather than wait for the app's next write.
#[must_use]
pub fn restart_between_steps() -> Scenario {
    build(
        "restart_between_steps",
        vec![
            live(),
            vec![
                Op::OurReader { begin: false },
                Op::OtherProcessCheckpoint(OtherProcessMode::Truncate),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Resnapshot(CauseKind::WalMissing)),
            Expect::Event(EventMatch::Snapshotted),
            Expect::Oracle,
        ],
    )
}

/// The WAL header is zeroed under a running engine. The snapshot that follows
/// writes a frame to get a header, but SQLite writes a header only at the
/// start of a log, so the header stays torn and the step retries as the WAL
/// having moved, on the task's backoff, until a TRUNCATE and a commit heal it.
#[must_use]
pub fn wal_header_torn_while_running() -> Scenario {
    build(
        "wal_header_torn_while_running",
        vec![
            live(),
            vec![Op::Wal(WalOp::TearHeader)],
            ticks(SETTLE),
            vec![
                Op::OurReader { begin: false },
                Op::OtherProcessCheckpoint(OtherProcessMode::Truncate),
                commit(1, false),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Resnapshot(CauseKind::WalMissing)),
            retries(FaultKind::WalMoved),
            Expect::Event(EventMatch::Snapshotted),
            Expect::Oracle,
        ],
    )
}

/// The wal-index end falls inside a transaction.
#[must_use]
pub fn shm_end_inside_tx() -> Scenario {
    injected(
        "shm_end_inside_tx",
        vec![commit(3, false), Op::EnvFault(EnvFault::ShmEndInsideTx)],
        vec![retries(FaultKind::WalIndexInconsistent)],
    )
}

/// A frame is overwritten after the scan verified it and before its page is
/// read.
#[must_use]
pub fn frame_overwritten_between_scan_and_read() -> Scenario {
    injected(
        "frame_overwritten_between_scan_and_read",
        vec![commit(3, false), Op::EnvFault(EnvFault::OverwriteLastFrame)],
        vec![retries(FaultKind::WalChangedUnderRead)],
    )
}

/// The database exists and holds no page yet.
#[must_use]
pub fn db_created_no_pages() -> Scenario {
    build(
        "db_created_no_pages",
        vec![
            vec![Op::EnvFault(EnvFault::EmptyDatabase)],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::NothingToSnapshot), Expect::Oracle],
    )
}

/// The engine's read transaction is gone after a checkpoint.
#[must_use]
pub fn reacquire_fails_after_checkpoint() -> Scenario {
    injected(
        "reacquire_fails_after_checkpoint",
        vec![
            Op::EnvFault(EnvFault::Source(
                SourceOp::Checkpoint,
                SourceError::ReadTxLost,
            )),
            commit(9, true),
        ],
        vec![retries(FaultKind::ReadTxLost)],
    )
}

/// One bit of a committed frame that is not yet synced flips on disk, and
/// stays flipped. Where the responses keep trying, the sync task stays
/// degraded to the end: nothing past the frame is staged, and no snapshot is.
#[must_use]
pub fn bit_flip_in_committed_frame() -> Scenario {
    let mut s = injected(
        "bit_flip_in_committed_frame",
        vec![
            commit(3, false),
            Op::Wal(WalOp::FlipLastFrameBit),
            Op::RequestSnapshot,
        ],
        vec![Expect::Stopped(StopCause::WalCorrupt)],
    );
    s.check = Some(nothing_staged_past_the_corrupt_frame);
    s
}

/// As [`bit_flip_in_committed_frame`], and the bit flips back before the
/// next commit: the frame verifies again and the task recovers.
#[must_use]
pub fn bit_flip_in_committed_frame_healed() -> Scenario {
    let mut s = injected(
        "bit_flip_in_committed_frame_healed",
        vec![
            commit(3, false),
            Op::Wal(WalOp::FlipLastFrameBit),
            Op::Tick,
            Op::Tick,
            Op::Wal(WalOp::FlipLastFrameBit),
        ],
        vec![Expect::Stopped(StopCause::WalCorrupt), Expect::Recovered],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// The stop is quiet; or, where the responses keep trying, from the first
/// degraded sync to the end no file is staged at all: not the corrupt
/// frame's transaction, not one after it, and not a snapshot.
fn nothing_staged_past_the_corrupt_frame(report: &RunReport) -> Result<(), String> {
    if report.seen.iter().any(stopped_by_fault) {
        return quiet_after_stop(report);
    }
    let mut degraded = false;
    for seen in &report.seen {
        match seen {
            Seen::Event(Event::Degraded {
                cause: DegradedCause::WalCorrupt,
                ..
            }) => degraded = true,
            Seen::Event(Event::Synced { files }) if degraded && *files > 0 => {
                return Err("a file was staged past the corrupt frame".to_owned());
            }
            Seen::Snapshot(txid) if degraded => {
                return Err(format!(
                    "a snapshot at {txid} was staged past the corrupt frame"
                ));
            }
            Seen::Recovered(task) if degraded => {
                return Err(format!("{task:?} recovered while the frame is corrupt"));
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle
            | Seen::Tick { .. } => {}
        }
    }
    if degraded {
        Ok(())
    } else {
        Err("the sync task was never degraded".to_owned())
    }
}

/// The WAL file is cut short below the committed end while the engine holds
/// the lock.
#[must_use]
pub fn wal_truncated_externally_under_lock() -> Scenario {
    let mut expect = vec![Expect::Stopped(StopCause::WalTruncated), Expect::Oracle];
    let mut s = build(
        "wal_truncated_externally_under_lock",
        vec![
            live(),
            vec![
                commit(3, false),
                commit(3, false),
                Op::Wal(WalOp::TruncateAtFrame(5)),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        std::mem::take(&mut expect),
    );
    s.check = Some(quiet_after_stop);
    s
}

/// The WAL file is unlinked while SQLite keeps writing it.
#[must_use]
pub fn wal_unlinked_mid_run() -> Scenario {
    let mut s = injected(
        "wal_unlinked_mid_run",
        vec![Op::EnvFault(EnvFault::UnlinkWal), commit(2, false)],
        vec![Expect::Stopped(StopCause::WalUnlinked)],
    );
    s.check = Some(quiet_after_stop);
    s
}

/// The engine's sync of the WAL fails once, and the kernel keeps the pages it covered off the
/// disk for good (the simulator's lost writeback): nothing from that generation is staged until
/// a sync succeeds, the sync task is degraded at `wal_sync_failed` meanwhile, and the next try
/// syncs again and goes on, as Go does. Where the responses stop instead, the run ends there.
#[must_use]
pub fn wal_fsync_fails() -> Scenario {
    build(
        "wal_fsync_fails",
        vec![
            live(),
            vec![
                Op::EnvFault(EnvFault::Source(SourceOp::Sync, SourceError::FsyncFailed)),
                commit(2, false),
                commit(2, false),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Stopped(StopCause::WalSyncFailed),
            Expect::Recovered,
            Expect::Oracle,
        ],
    )
}

/// [`wal_fsync_fails`], then a power loss: the retried sync went on and staged frames the
/// kernel may have dropped, so the database can come back behind what was staged. How much of
/// the unsynced tail survives is drawn, so the boot may or may not snapshot (`LocalRewound`);
/// either way the oracle restores the replica (`docs/decisions/D173.md`).
#[must_use]
pub fn wal_fsync_fails_then_power_loss() -> Scenario {
    build(
        "wal_fsync_fails_then_power_loss",
        vec![
            live(),
            vec![
                Op::EnvFault(EnvFault::Source(SourceOp::Sync, SourceError::FsyncFailed)),
                commit(2, false),
            ],
            ticks(SETTLE),
            vec![commit(2, false)],
            ticks(SETTLE),
            vec![Op::PowerLoss],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::WalSyncFailed), Expect::Oracle],
    )
}

/// The engine's sync of the WAL fails, and the process restarts before its retry. The new
/// process knows nothing of the failure and syncs as any boot does: nothing is remembered across
/// a restart, as in Go.
#[must_use]
pub fn wal_fsync_fails_then_restart() -> Scenario {
    build(
        "wal_fsync_fails_then_restart",
        vec![
            live(),
            vec![
                Op::EnvFault(EnvFault::Source(SourceOp::Sync, SourceError::FsyncFailed)),
                commit(2, false),
                Op::Tick,
                Op::Restart,
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::WalSyncFailed), Expect::Oracle],
    )
}

/// The database page a stray write flips in [`db_page_flipped_under_sync`]:
/// one the database file alone holds after the scenario's first commit.
const FLIPPED: u32 = 3;

/// A byte of a database page flips between two syncs, outside SQLite, and an
/// operator's snapshot then reads the page from the file. The page checksum
/// table recorded it at the first snapshot, so the read is a mismatch naming
/// the page: a stop under strict responses, before the page is shipped; under
/// the default a degraded sync task that ships the page as the file holds it
/// (the database the application serves, which the oracle then judges by), keeps
/// syncing and pins retention.
#[must_use]
pub fn db_page_flipped_under_sync() -> Scenario {
    let pgno = lsr_ltx::PageNo::new(FLIPPED, PageSize::MIN);
    let flipped = pgno.map_or(StopCause::Bug, |pgno| StopCause::DatabasePageMismatch {
        pgno,
    });
    injected(
        "db_page_flipped_under_sync",
        vec![
            Op::EnvFault(EnvFault::FlipDatabasePage(FLIPPED)),
            Op::RequestSnapshot,
        ],
        vec![Expect::Stopped(flipped)],
    )
}

/// The replica's store turns out to have no conditional writes: the next level-0 upload is
/// refused with nothing published, and under responses that stop the engine stops on it; under
/// keep-trying responses uploads replace from then on, with the upload task degraded (D79).
#[must_use]
pub fn create_only_refused_mid_run() -> Scenario {
    build(
        "create_only_refused_mid_run",
        vec![
            live(),
            vec![
                Op::Remote(RemoteOp::RefuseCreateOnly),
                commit(2, false),
                Op::Tick,
            ],
            ticks(SETTLE),
        ],
        vec![
            Expect::Stopped(StopCause::ConditionalWritesUnsupported),
            Expect::Oracle,
        ],
    )
}

/// SIGTERM while the replica keeps failing: the retries outlast the grace.
#[must_use]
pub fn sigterm_during_upload() -> Scenario {
    let failures = (0..6)
        .map(|ahead| {
            remote_fault(
                StoreOp::Upload,
                ahead,
                FaultShape::Error(transient(StoreOp::Upload)),
            )
        })
        .collect();
    build(
        "sigterm_during_upload",
        vec![
            live(),
            failures,
            vec![commit(2, false), Op::Tick, Op::Shutdown],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Stopped(StopCause::Shutdown), Expect::Oracle],
    )
}

/// The clock reads ten seconds earlier than the last tick: one event, and the
/// engine goes on with the later time.
#[must_use]
pub fn clock_steps_back_10s() -> Scenario {
    let mut s = build(
        "clock_steps_back_10s",
        vec![
            live(),
            vec![commit(2, false), Op::ClockJump(-10_000), Op::Tick],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Event(EventMatch::Clamped), Expect::Oracle],
    );
    s.check = Some(one_clamp_no_fault);
    s
}

/// The clock steps back an hour while an upload waits out its one-second
/// retry: the retry still runs within seconds of wall clock, never an hour.
#[must_use]
pub fn clock_steps_back_an_hour_mid_retry() -> Scenario {
    let transient = StoreError::Transient {
        op: StoreOp::Upload,
        kind: std::io::ErrorKind::TimedOut,
    };
    let mut s = build(
        "clock_steps_back_an_hour_mid_retry",
        vec![
            live(),
            vec![
                remote_fault(StoreOp::Upload, 0, FaultShape::Error(transient)),
                commit(2, false),
                Op::Tick,
                Op::Tick,
                Op::ClockJump(-3_600_000),
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Retrying(FaultKind::StoreTransient)),
            Expect::Event(EventMatch::Clamped),
            Expect::Oracle,
        ],
    );
    s.check = Some(uploads_soon_after_the_clamp);
    s
}

fn uploads_soon_after_the_clamp(report: &RunReport) -> Result<(), String> {
    let mut at = None;
    let mut clamped_at = None;
    for seen in &report.seen {
        match seen {
            Seen::Tick { at: began, .. } => at = Some(*began),
            Seen::Event(Event::Clamped(_)) => clamped_at = at,
            Seen::Event(Event::Uploaded(Did::Put(_))) => {
                if let (Some(clamped), Some(now)) = (clamped_at, at) {
                    let waited = now.saturating_duration_since(clamped);
                    return if waited < Duration::from_secs(60) {
                        Ok(())
                    } else {
                        Err(format!("the upload waited {waited:?} of wall clock"))
                    };
                }
            }
            Seen::Event(_)
            | Seen::Stop(_)
            | Seen::Recovered(_)
            | Seen::Snapshot(_)
            | Seen::Oracle => {}
        }
    }
    Err("no upload after the clamp".to_owned())
}

/// The clock jumps an hour forward: timers that pass early run, nothing
/// faults, and every acknowledged commit restores.
#[must_use]
pub fn clock_jumps_forward_an_hour() -> Scenario {
    let mut s = build(
        "clock_jumps_forward_an_hour",
        vec![
            live(),
            vec![commit(2, false), Op::ClockJump(3_600_000), Op::Tick],
            vec![commit(3, false)],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Oracle],
    );
    s.check = Some(no_fault);
    s
}

fn no_fault(report: &RunReport) -> Result<(), String> {
    let faulted = report.seen.iter().any(|seen| {
        matches!(
            seen,
            Seen::Event(Event::Retrying { .. } | Event::Degraded { .. } | Event::Clamped(_))
                | Seen::Stop(_)
        )
    });
    if faulted {
        return Err("a fault, a stop or a clamp followed a forward jump".to_owned());
    }
    Ok(())
}

fn one_clamp_no_fault(report: &RunReport) -> Result<(), String> {
    let mut clamps = 0_u32;
    let mut faulted = false;
    for seen in &report.seen {
        match seen {
            Seen::Event(Event::Clamped(_)) => clamps = clamps.saturating_add(1),
            Seen::Event(Event::Retrying { .. } | Event::Degraded { .. })
            | Seen::Stop(_)
            | Seen::Recovered(_) => faulted = true,
            Seen::Event(_) | Seen::Snapshot(_) | Seen::Oracle | Seen::Tick { .. } => {}
        }
    }
    if clamps != 1 {
        return Err(format!("{clamps} clamp events, want 1"));
    }
    if faulted {
        return Err("a fault or a stop followed the clamp".to_owned());
    }
    Ok(())
}

/// The store acknowledges the next upload to the replica with one byte
/// changed, and the delete that would remove the object fails.
fn corrupt_publish() -> Vec<Op> {
    vec![
        remote_fault(StoreOp::Upload, 0, FaultShape::CorruptPublish),
        remote_fault(
            StoreOp::Delete,
            0,
            FaultShape::Error(transient(StoreOp::Delete)),
        ),
    ]
}

/// A compaction publishes an object whose bytes are wrong and whose size is
/// right; the delete that would remove it fails, and power is lost before a
/// retry. The next process has no memory of the object.
fn corrupt_publish_then_power_loss(name: &'static str, jump: Option<i64>) -> Scenario {
    let mut fault = corrupt_publish();
    fault.extend(jump.map(Op::ClockJump));
    build(
        name,
        vec![
            live(),
            vec![commit(3, false), Op::Tick, Op::Tick],
            fault,
            vec![Op::Tick, Op::Tick, Op::PowerLoss],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![Expect::Oracle],
    )
}

/// What the next boot must do about the object: read it back, delete it
/// because the level below still covers it, and build the level again.
/// A published body the store damaged, past a boot that reads only headers and tails: the
/// first read of the body degrades maintenance, which recovers, and the replica restores.
fn found_on_read(mut scenario: Scenario) -> Scenario {
    scenario.expect = vec![
        retries(FaultKind::UploadChecksumMismatch),
        Expect::Stopped(StopCause::RemoteCorrupt),
        Expect::Oracle,
        Expect::Recovered,
    ];
    scenario
}

/// The damaged file fails every merge of its level that takes it, and no other job's success is
/// a recovery while that level waits over it (`docs/decisions/D458.md`): maintenance recovers
/// only once the next snapshot covers the file and retention takes it. The clock moves a day,
/// past the snapshot interval, and the ticks after let that happen.
fn covered_by_the_next_snapshot() -> Vec<Op> {
    let mut ops = vec![Op::ClockJump(86_400_000)];
    ops.extend(ticks(4 * SETTLE));
    ops
}

/// Ticks after the clock jump before level 1's compaction publishes: the checkpoint, the upload
/// of what it staged and the listing that plans the job.
const L1_PRE_TICKS: usize = 3;
/// The same for level 2, which goes after level 1's compaction and one more tick.
const L2_PRE_TICKS: usize = 5;

/// The operations that end just before the next compaction at `level` publishes: the first
/// snapshot (the levels start above it), a second commit that reaches the replica, then a
/// clock jump past the level windows.
fn level_window(pre_ticks: usize) -> Vec<Op> {
    let mut ops = live();
    ops.push(commit(2, false));
    ops.extend(ticks(3));
    ops.push(Op::ClockJump(60_000));
    ops.extend(ticks(pre_ticks));
    ops
}

/// The level 1 compaction's output rots in the window: the first compaction
/// above the first snapshot. Its header and tail are sound, so the boot's read-back (header
/// and tail only, `docs/decisions/D272.md`) passes it; the first read of its body (the next
/// compaction's input) finds it, and maintenance is degraded `RemoteCorrupt` until a level
/// above covers it. No restore is wrong meanwhile.
#[must_use]
pub fn corrupt_l1_publish_then_power_loss() -> Scenario {
    let scenario = build(
        "corrupt_l1_publish_then_power_loss",
        vec![
            level_window(L1_PRE_TICKS),
            corrupt_publish(),
            vec![Op::Tick, Op::PowerLoss],
            ticks(SETTLE),
            vec![Op::Restore],
            covered_by_the_next_snapshot(),
        ],
        Vec::new(),
    );
    found_on_read(scenario)
}

/// The level 2 compaction's output rots in the window: level 1 is inside its
/// interval after [`live`], so the next upload to the replica is level 2's. Found as the
/// level 1 case is.
#[must_use]
pub fn corrupt_l2_publish_then_power_loss() -> Scenario {
    let scenario = build(
        "corrupt_l2_publish_then_power_loss",
        vec![
            level_window(L2_PRE_TICKS),
            corrupt_publish(),
            vec![Op::Tick, Op::PowerLoss],
            ticks(SETTLE),
            vec![Op::Restore],
            covered_by_the_next_snapshot(),
        ],
        Vec::new(),
    );
    found_on_read(scenario)
}

/// The level 9 compaction's output rots in the window.
#[must_use]
pub fn corrupt_l9_publish_then_power_loss() -> Scenario {
    snapshot_window("corrupt_l9_publish_then_power_loss")
}

/// The first snapshot rots in the window. The first files' ticks without the spare one take
/// the first files to the replica, so the next upload to it is level 9's (the first snapshot
/// goes before any level).
/// The snapshot job deletes what the store rejected; that delete fails, and
/// power is lost before the retry.
fn snapshot_window(name: &'static str) -> Scenario {
    let mut s = build(
        name,
        vec![
            vec![commit(3, false)],
            ticks(FIRST - 1),
            vec![
                remote_fault(StoreOp::Upload, 0, FaultShape::CorruptPublish),
                remote_fault(
                    StoreOp::Delete,
                    0,
                    FaultShape::Error(transient(StoreOp::Delete)),
                ),
                Op::Tick,
                Op::PowerLoss,
            ],
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![retries(FaultKind::UploadChecksumMismatch), Expect::Oracle],
    );
    s.check = Some(damaged_a_snapshot);
    s
}

/// The one object the corrupt publish changed, when it is at `level`.
fn damaged_at(report: &RunReport, level: u8) -> Result<lsr_core::FileKey, String> {
    match report.remote_damaged.as_slice() {
        [key] if key.level().get() == level => Ok(*key),
        other => Err(format!(
            "the corrupt publish changed {other:?}, want one object at level {level}"
        )),
    }
}

fn damaged_a_snapshot(report: &RunReport) -> Result<(), String> {
    damaged_at(report, 9).map(drop)
}

/// The level 0 upload's object rots in the window: after a day's clock jump
/// the passive checkpoint stages one more file, and its upload is the next
/// to the replica. The uploader's delete fails and power is lost. The next
/// boot compares the replica's newest level 0 file with the staged one by their
/// ends (`docs/decisions/D405.md`): the damage is in the body, the ends are equal,
/// and the object is taken as the tip and not put again. Level 1 is built from the
/// staged copy, so the restore after it returns every commit.
#[must_use]
pub fn corrupt_l0_publish_then_power_loss() -> Scenario {
    let mut s =
        corrupt_publish_then_power_loss("corrupt_l0_publish_then_power_loss", Some(93_600_000));
    s.expect = vec![
        retries(FaultKind::UploadChecksumMismatch),
        Expect::Event(EventMatch::Booted(None)),
        Expect::Oracle,
    ];
    s.check = Some(left_for_level_one);
    s
}

/// The damaged object is a level 0 file the replica accepted once, at the corrupt publish: the
/// boot's compare of its ends does not read the body, so nothing writes over it.
fn left_for_level_one(report: &RunReport) -> Result<(), String> {
    let key = damaged_at(report, 0)?;
    let puts = report
        .remote_events
        .iter()
        .filter(|event| matches!(event, RecorderEvent::Put { key: put, .. } if *put == key))
        .count();
    if puts == 1 {
        Ok(())
    } else {
        Err(format!("{key} was uploaded {puts} times, want 1"))
    }
}

/// The app's automatic checkpoint threshold in [`app_autocheckpoints`], in frames: small,
/// so a few commits cross it, and below the engine's own PASSIVE threshold.
const APP_THRESHOLD: u32 = 4;

/// The app runs SQLite's automatic checkpoint (at [`APP_THRESHOLD`] frames) and the engine is
/// told so. With the read lock above read mark 0 (the driver's first frame), the app's first checkpoint
/// past the threshold copies the frames below the read lock and its next attempts copy nothing; a
/// another process's read stops the engine's own checkpoint short, so the read lock is retaken above read mark 0
/// and the app backfills once more; after the engine's full checkpoints the read lock is on read mark 0
/// and every attempt copies nothing. The engine counts each backfill the app made and none of
/// its own, infers the attempts that copied nothing on both marks, and the replica restores
/// every commit.
#[must_use]
pub fn app_autocheckpoints() -> Scenario {
    let step = |pages| vec![commit(pages, false), Op::Tick];
    let ones = |n| (0..n).flat_map(|_| step(1)).collect::<Vec<_>>();
    let mut s = build(
        "app_autocheckpoints",
        vec![
            vec![Op::AppAutocheckpoint(Some(APP_THRESHOLD))],
            ticks(4),
            step(3),
            step(1),
            step(1),
            step(1),
            vec![Op::OtherProcessReader { begin: true }],
            step(4),
            ticks(2),
            vec![Op::OtherProcessReader { begin: false }],
            ones(6),
            ticks(SETTLE),
            ones(8),
            ticks(SETTLE),
            vec![Op::Restore],
        ],
        vec![
            Expect::Event(EventMatch::Checkpointed(lsr_core::CheckpointMode::Passive)),
            Expect::Oracle,
        ],
    );
    s.check = Some(app_counted);
    s
}

/// Every backfill the app's automatic checkpoints made was counted, nothing else was counted
/// as a checkpoint that ran, and the attempts that copied nothing were inferred.
fn app_counted(report: &RunReport) -> Result<(), String> {
    let (seen, app) = (report.app_checkpoints, report.app_autocheckpoints);
    if app.backfilled < 2 || app.attempts <= app.backfilled {
        return Err(format!("the scenario did not run both halves: {app:?}"));
    }
    if seen.backfilled != app.backfilled || seen.restarted != 0 {
        return Err(format!("counted {seen:?}, the app ran {app:?}"));
    }
    if seen.stalled < 2 {
        return Err(format!(
            "a stall not inferred: {seen:?}, the app ran {app:?}"
        ));
    }
    Ok(())
}

/// The app commits inside a tick, after the sync read the committed end and
/// before the PASSIVE checkpoint's barrier (nine frames make one due), so the
/// checkpoint's seal stages that commit; then `op` fails with `err`. The
/// engine stops before any other commit: the drain must upload the sealed
/// file on its own and name its transaction, and the oracle restore it.
fn sealed_then(name: &'static str, op: SourceOp, err: SourceError) -> Scenario {
    let mut s = build(
        name,
        vec![
            live(),
            vec![
                commit(9, false),
                Op::EnvFault(EnvFault::Source(op, err)),
                Op::CommitInTick { pages: 2 },
                Op::Shutdown,
                Op::Restore,
            ],
        ],
        vec![Expect::Oracle],
    );
    s.check = Some(sealed_then_failed);
    s
}

fn sealed_then_failed(report: &RunReport) -> Result<(), String> {
    if report.commits_in_tick != 1 {
        return Err(format!(
            "{} commits inside a tick, not one",
            report.commits_in_tick
        ));
    }
    let failed = report
        .seen
        .iter()
        .any(|seen| matches!(seen, Seen::Event(Event::Retrying { .. })));
    if failed {
        Ok(())
    } else {
        Err("no checkpoint step failed".to_owned())
    }
}

/// [`sealed_then`]: the checkpoint is busy.
#[must_use]
pub fn sealed_then_checkpoint_busy() -> Scenario {
    sealed_then(
        "sealed_then_checkpoint_busy",
        SourceOp::Checkpoint,
        SourceError::Busy,
    )
}

/// [`sealed_then`]: the checkpoint fails with an I/O error.
#[must_use]
pub fn sealed_then_checkpoint_io() -> Scenario {
    sealed_then(
        "sealed_then_checkpoint_io",
        SourceOp::Checkpoint,
        SourceError::Io(std::io::ErrorKind::Other),
    )
}

/// [`sealed_then`]: the sequence bump is busy. Another writer holds the lock, so the
/// checkpoint is finished and nothing failed; the drain still uploads the sealed file.
#[must_use]
pub fn sealed_then_bump_busy() -> Scenario {
    let mut s = sealed_then(
        "sealed_then_bump_busy",
        SourceOp::BumpSeq,
        SourceError::Busy,
    );
    s.check = Some(sealed_then_overtaken);
    s
}

fn sealed_then_overtaken(report: &RunReport) -> Result<(), String> {
    if report.commits_in_tick != 1 {
        return Err(format!(
            "{} commits inside a tick, not one",
            report.commits_in_tick
        ));
    }
    let ran = report
        .seen
        .iter()
        .any(|seen| matches!(seen, Seen::Event(Event::Checkpointed { .. })));
    if !ran {
        return Err("no checkpoint ran".to_owned());
    }
    nothing_failed_and_nothing_snapshotted(report)
}

/// [`sealed_then`]: the sequence bump fails with an I/O error.
#[must_use]
pub fn sealed_then_bump_io() -> Scenario {
    sealed_then(
        "sealed_then_bump_io",
        SourceOp::BumpSeq,
        SourceError::Io(std::io::ErrorKind::Other),
    )
}

/// Host A replicates, a file backup of the database is taken, A commits more (the replicator's
/// counter goes up with its checkpoints) and replicates, and A is lost: the backup goes in
/// place of the database with no working folder, as a plain `cp` puts it on a new host. It
/// holds most of the replica's pages and was written after the replica's newest file, but its
/// counter is below the replica's: the boot stops instead of snapshotting the older database
/// above the replica's newest state (`docs/decisions/D214.md`).
#[must_use]
pub fn older_copy_on_a_new_host() -> Scenario {
    let mut s = super::older_copy_history("older_copy_on_a_new_host", 2, false);
    s.expect = vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle];
    s.check = Some(quiet_after_stop);
    s
}

/// Issue 541: the same older copy put back on the same host, the working folder kept. The start
/// finds the WAL gone or restarted and would snapshot the copy; its counter is below the
/// replica's, so it stops (`docs/decisions/D397.md`).
#[must_use]
pub fn older_copy_with_the_working_folder_kept() -> Scenario {
    let mut s =
        super::older_copy_history_with("older_copy_with_the_working_folder_kept", 2, false, false);
    s.expect = vec![Expect::Stopped(StopCause::OtherWriter), Expect::Oracle];
    s.check = Some(quiet_after_stop);
    s
}
