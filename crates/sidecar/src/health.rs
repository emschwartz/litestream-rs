//! What `/healthz` and `/metrics` read: the [`Board`], one entry per database in config
//! order, and the `/healthz` body.
//!
//! The daemon updates an entry when a database starts, fails or begins waiting. A request
//! copies the entries under the board's lock (a path and one `Arc` per replicator), lets go,
//! and only then asks each replicator for its `Health`, itself a copy taken under the
//! replicator's own short lock. No lock is held across a socket write.
//!
//! **Status.** 200 while every database is booting, running, draining, degraded or waiting
//! for its file to appear: a degraded task keeps retrying and recovers on its own, and an
//! orchestrator that restarted on it would only repeat the boot. 503 once any database has
//! stopped (a stop cause, or the drain's end), its thread is gone, it failed to start, or
//! fail-stop tripped for it (`crate::failstop`); the body's `down` lists which.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use lsr_replica::{
    AppNotice, DegradedCause, Denial, Gone, Health, Phase, Replicator, SnapshotCause,
    SnapshotCauseKind, Stall, StopCause, Task, Timestamp, lock,
};

use serde_json::{Map, Value};

/// Where one database stands, as the board holds it.
#[derive(Clone, Debug)]
pub(crate) enum Entry {
    /// Its file does not exist yet.
    Waiting,
    /// Its store, restore or start failed.
    Failed,
    /// Its replicator.
    Running(Replicator),
}

#[derive(Debug)]
struct Row {
    path: PathBuf,
    replica_type: &'static str,
    entry: Entry,
}

/// Every database the daemon was given, and where each stands.
#[derive(Clone, Debug, Default)]
pub(crate) struct Board(Arc<Mutex<Vec<Row>>>);

impl Board {
    /// Adds a database at the end.
    pub(crate) fn push(&self, path: PathBuf, replica_type: &'static str, entry: Entry) {
        lock(&self.0).push(Row {
            path,
            replica_type,
            entry,
        });
    }

    /// Changes the `index`th database's entry.
    pub(crate) fn set(&self, index: usize, entry: Entry) {
        if let Some(row) = lock(&self.0).get_mut(index) {
            row.entry = entry;
        }
    }

    /// A copy of every database's state, the replicators' health read after the lock.
    #[must_use]
    pub(crate) fn views(&self) -> Vec<DbView> {
        let rows: Vec<_> = lock(&self.0)
            .iter()
            .map(|row| (row.path.clone(), row.replica_type, row.entry.clone()))
            .collect();
        rows.into_iter()
            .map(|(path, replica_type, entry)| DbView {
                path,
                replica_type,
                state: match entry {
                    Entry::Waiting => DbState::Waiting,
                    Entry::Failed => DbState::Failed,
                    Entry::Running(replicator) => DbState::Running(Box::new(replicator.health())),
                },
            })
            .collect()
    }
}

/// One database, read for a request.
#[derive(Clone, Debug)]
pub(crate) struct DbView {
    /// The database path.
    pub path: PathBuf,
    /// Go's `replica_type` label: `file` or `s3`.
    pub replica_type: &'static str,
    /// Where it stands.
    pub state: DbState,
}

/// Where one database stands, read for a request.
#[derive(Clone, Debug)]
pub(crate) enum DbState {
    /// Its file does not exist yet.
    Waiting,
    /// It failed to start.
    Failed,
    /// Its replicator's health.
    Running(Box<Health>),
}

impl DbView {
    /// The state's name: the replicator's phase, or `waiting` or `failed`.
    #[must_use]
    pub(crate) fn state_name(&self) -> &'static str {
        match &self.state {
            DbState::Waiting => "waiting",
            DbState::Failed => "failed",
            DbState::Running(health) => phase_name(health.phase),
        }
    }

    /// Whether this database makes `/healthz` 503.
    #[must_use]
    pub(crate) fn down(&self) -> bool {
        match &self.state {
            DbState::Waiting => false,
            DbState::Failed => true,
            DbState::Running(health) => match health.phase {
                // A fail-stop trip is 503 under every mode (`crate::failstop`).
                Phase::Booting | Phase::Running | Phase::Draining => {
                    health.fail_stop.trip().is_some()
                }
                Phase::Stopped(_) | Phase::Gone(_) => true,
            },
        }
    }
}

#[must_use]
pub(crate) const fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Booting => "booting",
        Phase::Running => "running",
        Phase::Draining => "draining",
        Phase::Stopped(_) => "stopped",
        Phase::Gone(Gone::ThreadDied) => "gone",
        Phase::Gone(Gone::Forked) => "forked",
    }
}

#[must_use]
pub(crate) const fn task_name(task: Task) -> &'static str {
    match task {
        Task::Sync => "sync",
        Task::Checkpoint => "checkpoint",
        Task::Upload => "upload",
        Task::Prune => "prune",
        Task::Maintenance => "maintenance",
    }
}

/// A degraded cause's name (the page number and sizes are in `/healthz` only).
#[must_use]
pub(crate) const fn cause_name(cause: DegradedCause) -> &'static str {
    match cause {
        DegradedCause::StoreDenied => "denied",
        DegradedCause::StoreRefused => "store_refused",
        DegradedCause::RemoteCorrupt | DegradedCause::RootRefused(_) => "remote_corrupt",
        DegradedCause::OtherWriter => "other_writer",
        DegradedCause::RemoteRegressed => "remote_regressed",
        DegradedCause::WalCorrupt => "wal_corrupt",
        DegradedCause::WalTruncated => "wal_truncated",
        DegradedCause::WalUnlinked => "wal_unlinked",
        DegradedCause::WalSyncFailed => "wal_sync_failed",
        DegradedCause::PageSizeChanged { .. } => "page_size_changed",
        DegradedCause::ConditionalWritesUnsupported => "conditional_writes_unsupported",
        DegradedCause::ReplicaHole => "replica_hole",
        DegradedCause::Bug => "bug",
        DegradedCause::Stalled(stall) => stall_name(stall),
    }
}

/// What ends the refusals over two level-0 files that do not line up (`docs/decisions/D718.md`).
/// While level 1 is empty, a level-9 snapshot past the two ends the refused merges as well: level 1
/// then starts above it. Once level 1 holds a file, its merges start right above its newest one, so
/// they read the two until someone deletes them, and retention keeps what level 1 has not merged. A
/// restart changes neither, and none is needed after the delete: the next whole listing shows the
/// files gone. They must stay until the snapshot, which replaces what they hold.
pub(crate) const SEAM_REMEDY: &str = "the next level-9 snapshot makes the latest restore work \
     again. If merges are still refused after it, delete the two files the log names from the \
     replica, and merges go on. A restart does not help";

/// A degraded cause in full: the text of a refused bucket or of a file that cannot be used, which says what to do; the store's
/// error code for a refused request (`denial`, from `Health::denial`); else the cause with its
/// numbers. A refusal's message stays out: `/healthz` answers without authentication, and a
/// provider's message can name the account, the role and the bucket. The log carries it.
#[must_use]
pub(crate) fn cause_detail(cause: DegradedCause, denial: Option<&Denial>) -> String {
    match (cause, denial) {
        (DegradedCause::StoreDenied, Some(denial)) => {
            denial.code().unwrap_or("denied, no code given").to_owned()
        }
        (DegradedCause::RemoteCorrupt, _) => format!(
            "a file on the replica cannot be used. If the log says that it does not follow the file \
             before it: {SEAM_REMEDY}"
        ),
        _ => cause
            .refusal()
            .map_or_else(|| format!("{cause:?}"), |why| why.to_string()),
    }
}

/// A stalled task's cause: the retried fault that kept failing.
#[must_use]
pub(crate) const fn stall_name(stall: Stall) -> &'static str {
    match stall {
        Stall::StoreTransient => "store_transient",
        Stall::StoreThrottled => "store_throttled",
        Stall::RemoteObjectMissing => "remote_object_missing",
        Stall::UploadAmbiguous => "upload_ambiguous",
        Stall::UploadChecksumMismatch => "upload_checksum_mismatch",
        Stall::StagedLost => "staged_lost",
        Stall::LocalDiskFull => "local_disk_full",
        Stall::LocalIo => "local_io",
        Stall::LocalFsyncFailed => "local_fsync_failed",
        Stall::SqliteBusy => "sqlite_busy",
        Stall::ReadersHeld => "readers_held",
        Stall::WalMoved => "wal_moved",
        Stall::WalIndexInconsistent => "wal_index_inconsistent",
        Stall::WalChangedUnderRead => "wal_changed_under_read",
        Stall::NothingToSnapshot => "nothing_to_snapshot",
        Stall::ReadTxLost => "read_tx_lost",
    }
}

/// A stop cause's name: the degraded cause it stopped on, or `shutdown` for a drain's end.
/// The names are in `/healthz` and `/metrics`, so they match [`cause_name`]'s.
#[must_use]
pub(crate) const fn stop_name(cause: StopCause) -> &'static str {
    match cause {
        StopCause::OtherWriter => cause_name(DegradedCause::OtherWriter),
        StopCause::Shutdown => "shutdown",
    }
}

#[must_use]
pub(crate) fn snapshot_name(cause: SnapshotCause) -> &'static str {
    snapshot_kind_name(SnapshotCauseKind::from(&cause))
}

#[must_use]
pub(crate) const fn snapshot_kind_name(kind: SnapshotCauseKind) -> &'static str {
    match kind {
        SnapshotCauseKind::FirstSync => "first_sync",
        SnapshotCauseKind::BehindRemote => "behind_remote",
        SnapshotCauseKind::NewestStagedFileUnreadable => "newest_staged_file_unreadable",
        SnapshotCauseKind::WalMissing => "wal_missing",
        SnapshotCauseKind::GenerationChanged => "generation_changed",
        SnapshotCauseKind::PrevFrameMismatch => "prev_frame_mismatch",
        SnapshotCauseKind::LastPageMismatch => "last_page_mismatch",
        SnapshotCauseKind::LocalRewound => "local_rewound",
        SnapshotCauseKind::OperatorRequested => "operator_requested",
        SnapshotCauseKind::StagedUnverified => "staged_unverified",
        SnapshotCauseKind::AheadOfReplica => "ahead_of_replica",
    }
}

#[must_use]
pub(crate) const fn notice_name(notice: AppNotice) -> &'static str {
    match notice {
        AppNotice::Checkpointing { .. } => "checkpointing",
        AppNotice::Stalled { .. } => "stalled",
    }
}

/// A JSON object, built field by field; its keys come out in the order they were added.
struct Object(Map<String, Value>);

impl Object {
    fn new() -> Self {
        Self(Map::new())
    }

    fn raw(&mut self, key: &str, value: Value) {
        self.0.insert(key.to_owned(), value);
    }

    fn text(&mut self, key: &str, value: &str) {
        self.raw(key, value.into());
    }

    fn num(&mut self, key: &str, value: impl Into<Value>) {
        self.raw(key, value.into());
    }

    fn maybe(&mut self, key: &str, value: Option<String>) {
        self.raw(key, value.map_or(Value::Null, Value::from));
    }

    fn end(self) -> Value {
        Value::Object(self.0)
    }
}

fn degraded_json(health: &Health) -> Value {
    let tasks: Vec<Value> = Task::ALL
        .iter()
        .filter_map(|task| {
            let degraded = health.task(*task)?;
            let mut o = Object::new();
            o.text("task", task_name(*task));
            o.text("cause", cause_name(degraded.cause));
            o.text(
                "detail",
                &cause_detail(degraded.cause, health.denial.as_ref()),
            );
            o.text("since", &degraded.since.to_string());
            o.num("retries", degraded.retries);
            Some(o.end())
        })
        .collect();
    Value::Array(tasks)
}

fn running_json(o: &mut Object, health: &Health) {
    match health.phase {
        Phase::Stopped(cause) => {
            o.text("stop_cause", stop_name(cause));
            let detail = match cause {
                StopCause::OtherWriter => {
                    cause_detail(DegradedCause::OtherWriter, health.denial.as_ref())
                }
                StopCause::Shutdown => format!("{cause:?}"),
            };
            o.text("stop_detail", &detail);
        }
        Phase::Booting | Phase::Running | Phase::Draining | Phase::Gone(_) => {
            o.raw("stop_cause", Value::Null);
        }
    }
    o.maybe(
        "denial_code",
        health
            .denial
            .as_ref()
            .and_then(|d| d.code().map(str::to_owned)),
    );
    o.raw("degraded", degraded_json(health));
    o.maybe("synced_txid", health.synced.map(|(t, _)| t.to_string()));
    o.maybe("synced_at", health.synced.map(|(_, at)| at.to_string()));
    o.maybe(
        "replicated_txid",
        health.replicated.map(|(t, _)| t.to_string()),
    );
    o.maybe(
        "replicated_at",
        health.replicated.map(|(_, at)| at.to_string()),
    );
    o.maybe(
        "unreplicated_since",
        health.unreplicated_since.map(|at| at.to_string()),
    );
    o.num("wal_bytes", health.wal_bytes);
    o.num("db_bytes", health.db_bytes);
    o.maybe(
        "resnapshot",
        health.resnapshot.map(|c| snapshot_name(c).to_owned()),
    );
    o.maybe("app_notice", health.app_notice().map(|n| n.to_string()));
    o.maybe(
        "held_by",
        health
            .fail_stop
            .trip()
            .map(|trip| crate::failstop::trip_name(trip).to_owned()),
    );
    o.text("app", crate::failstop::gate_name(health.fail_stop.gate()));
    o.text("reported_at", &health.reported_at.to_string());
}

/// The `/healthz` body, and whether every database is up.
#[must_use]
pub(crate) fn healthz(views: &[DbView], now: Timestamp) -> (bool, String) {
    let down: Vec<Value> = views
        .iter()
        .filter(|v| v.down())
        .map(|v| v.path.display().to_string().into())
        .collect();
    let dbs: Vec<Value> = views
        .iter()
        .map(|view| {
            let mut o = Object::new();
            o.text("path", &view.path.display().to_string());
            o.text("replica_type", view.replica_type);
            o.text("state", view.state_name());
            if let DbState::Running(health) = &view.state {
                running_json(&mut o, health);
            }
            o.end()
        })
        .collect();
    let up = down.is_empty();
    let mut o = Object::new();
    o.text("status", if up { "ok" } else { "down" });
    o.text("time", &now.to_string());
    o.raw("down", Value::Array(down));
    o.raw("dbs", Value::Array(dbs));
    (up, o.end().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `/healthz` bytes an orchestrator or script reads: compact, keys in the order the
    /// daemon has always written them, a quote escaped.
    #[test]
    fn the_healthz_body_is_pinned_byte_for_byte() {
        let at = Timestamp::from_unix_millis(1_700_000_000_000);
        let view = |path: &str, replica_type, state| DbView {
            path: PathBuf::from(path),
            replica_type,
            state,
        };
        let (up, body) = healthz(
            &[
                view("/a.db", "file", DbState::Waiting),
                view("/b\"d.db", "s3", DbState::Failed),
            ],
            at,
        );
        assert!(!up);
        assert_eq!(
            body,
            r#"{"status":"down","time":"2023-11-14T22:13:20.000Z","down":["/b\"d.db"],"dbs":[{"path":"/a.db","replica_type":"file","state":"waiting"},{"path":"/b\"d.db","replica_type":"s3","state":"failed"}]}"#
        );
        let (up, body) = healthz(&[], at);
        assert!(up);
        assert_eq!(
            body,
            r#"{"status":"ok","time":"2023-11-14T22:13:20.000Z","down":[],"dbs":[]}"#
        );
    }

    /// A fail-stop trip is 503 whatever the phase and the mode: a database still running that
    /// the store refused at start is down; the same database untripped is up.
    #[test]
    fn a_trip_is_503_while_the_database_runs() {
        let at = Timestamp::from_unix_millis(1_700_000_000_000);
        let mut health = Health::new(at);
        health.phase = Phase::Running;
        let view = |health: &Health| DbView {
            path: PathBuf::from("/app.db"),
            replica_type: "file",
            state: DbState::Running(Box::new(health.clone())),
        };
        assert!(!view(&health).down());
        health.fail_stop = lsr_replica::FailStop::Allowed {
            trip: Some(lsr_replica::Trip::RefusedAtStart),
        };
        assert!(view(&health).down(), "report and hold-start still say 503");
        let (up, body) = healthz(&[view(&health)], at);
        assert!(!up);
        assert!(body.contains("\"held_by\":\"refused_at_start\""), "{body}");
        assert!(body.contains("\"app\":\"allowed\""), "{body}");
    }

    /// Go's `litestream_wal_size` is the offset the last sync read the WAL to, not the WAL
    /// file's length, which `lsr_wal_bytes` reports: a WAL SQLite reuses after a restart
    /// stays long while the synced offset starts again.
    #[test]
    fn the_wal_size_is_the_synced_offset_and_not_the_file() {
        let at = Timestamp::from_unix_millis(1_700_000_000_000);
        let mut health = Health::new(at);
        health.phase = Phase::Running;
        health.wal_bytes = 4_153_032;
        health.wal_synced_offset = 4_152;
        let view = DbView {
            path: PathBuf::from("/app.db"),
            replica_type: "file",
            state: DbState::Running(Box::new(health)),
        };
        let metrics = crate::metrics::render(&[view], at);
        for line in [
            "litestream_wal_size{db=\"/app.db\"} 4152\n",
            "lsr_wal_bytes{db=\"/app.db\"} 4153032\n",
            "litestream_disk_full{db=\"/app.db\"} 0\n",
            "litestream_checkpoint_count{db=\"/app.db\",mode=\"TRUNCATE\"} 0\n",
            "litestream_sync_seconds{db=\"/app.db\"} 0.000\n",
        ] {
            assert!(metrics.contains(line), "{line}{metrics}");
        }
    }

    /// Go sets `litestream_db_size` after a sync, so a database whose sync never ran, a store
    /// that failed the boot, reads 0 there (`db.go:1892`); and the series Go serves for every
    /// database is served at its zero (`litestream_compaction_verify_error_count`).
    #[test]
    fn the_db_size_reads_zero_until_a_sync_ran() {
        let at = Timestamp::from_unix_millis(1_700_000_000_000);
        let mut health = Health::new(at);
        health.phase = Phase::Running;
        health.db_bytes = 8192;
        let render = |health: &Health| {
            let view = DbView {
                path: PathBuf::from("/app.db"),
                replica_type: "file",
                state: DbState::Running(Box::new(health.clone())),
            };
            crate::metrics::render(&[view], at)
        };
        let before = render(&health);
        assert!(
            before.contains("litestream_db_size{db=\"/app.db\"} 0\n"),
            "{before}"
        );
        assert!(
            before.contains("litestream_compaction_verify_error_count{db=\"/app.db\"} 0\n"),
            "{before}"
        );
        health.synced = Some((lsr_replica::Txid::new(1).unwrap(), at));
        let after = render(&health);
        assert!(
            after.contains("litestream_db_size{db=\"/app.db\"} 8192\n"),
            "{after}"
        );
    }

    /// The log and `/healthz` both say what ends a refusal over a replaced file: a snapshot, then
    /// deleting the two files when that was not enough. A restart ends none.
    #[test]
    fn a_corrupt_replica_file_is_reported_with_what_ends_the_refusal() {
        let detail = cause_detail(DegradedCause::RemoteCorrupt, None);
        assert!(detail.contains(SEAM_REMEDY), "{detail}");
        assert!(SEAM_REMEDY.contains("next level-9 snapshot"));
        assert!(SEAM_REMEDY.contains("A restart does not help"));
        assert!(SEAM_REMEDY.contains("delete the two files"));
    }

    /// One name for every access refusal, and the store's own words beside it: the provider's
    /// code and message reach `/healthz`, where they tell an operator which key, policy,
    /// clock or bucket to look at (`docs/decisions/D611.md`).
    #[test]
    fn a_refusal_names_one_cause_and_carries_the_stores_code_only() {
        assert_eq!(cause_name(DegradedCause::StoreDenied), "denied");
        let denial = Denial::new(Some("RequestTimeTooSkewed"), "The difference is too large");
        assert_eq!(
            cause_detail(DegradedCause::StoreDenied, Some(&denial)),
            "RequestTimeTooSkewed"
        );
        let at = Timestamp::from_unix_millis(1_700_000_000_000);
        let mut health = Health::new(at);
        health.phase = Phase::Running;
        health.denial = Some(denial);
        let view = DbView {
            path: PathBuf::from("/app.db"),
            replica_type: "file",
            state: DbState::Running(Box::new(health)),
        };
        let (_, body) = healthz(&[view], at);
        assert!(
            body.contains("\"denial_code\":\"RequestTimeTooSkewed\""),
            "{body}"
        );
        assert!(!body.contains("The difference is too large"), "{body}");
    }
}
