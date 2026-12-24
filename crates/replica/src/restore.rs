//! Restore and verify over the store the application also replicates with, as free functions: restoring
//! over a live database must not look as easy as a method on the replicator would make it.
//!
//! Each runs on the caller's thread, over a runtime of its own for the call ([`crate::block_on`]),
//! and blocks until done; a runtime that cannot start fails it as a transient store error. The restore writes a scratch file
//! beside the target and renames it into place only after every file verified
//! ([`crate::local::FileSink`]). An existing target, an empty file included, or a stale sidecar
//! is refused, at the start and again just before the rename. A file another process creates
//! after that last look is replaced, and journal files it makes beside it stay
//! (`docs/decisions/D770.md`).
//! The target's missing directories are made first, and removed again when nothing is published.
//! A [`Cancel`] ends a restore from another thread by dropping what it waits on, so it cleans up
//! as after any failure.
//!
//! A restore reads through the retry layer ([`retried_for_restore`]), the `lsr restore`
//! command's too: a request that fails for a passing reason is sent again, up to the policy's
//! five tries, and all the listing together is held to [`RESTORE_LISTING_BUDGET`].
//!
//! A restore then records a takeover record through the transaction it restored, in the target's
//! meta directory as the replicator's [`Config`] names it (`Restore::config`; the default
//! is `.<name>-litestream` beside the target, see `crate::meta`), so a replicator started on
//! the restored database builds on the replica it came from instead of refusing it.

use std::future::{Future, poll_fn};
use std::io;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::watch;

use crate::local::{CreateError, FileSink, IntegrityCheck, create_parents, remove_created};
use lsr_core::{
    Depth, ObjectStore, Report, RestoreOptions, RestoreTarget, Restored, RetryPolicy, Retrying,
    StoreError, StoreOp, TakeoverRecord, VerifyError,
};
use lsr_ltx::Txid;

use crate::config::Config;
use crate::error::{RestoreError, TrustLocalError};
use crate::exec::block_on_with;
use crate::meta::write_takeover;
use crate::runtime::{OsEntropy, SystemClock, ThreadSleeper};
use crate::store::{DynStore, Erased};

/// Ends the restores holding a clone of it, from any thread: each drops the request it waits
/// on, removes its scratch file and the directories it made, and returns
/// [`RestoreError::Cancelled`]. It takes effect where the restore next waits: a pause between
/// two tries of a request runs out first, and a restore that never waits (from a file replica)
/// finishes.
#[derive(Clone, Debug, Default)]
pub struct Cancel(watch::Sender<bool>);

impl Cancel {
    /// Cancels them, and any restore that starts with a clone later.
    pub fn cancel(&self) {
        self.0.send_replace(true);
    }

    /// The output of `work`, or `None` once cancelled, with `work` dropped.
    async fn unless_cancelled<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let mut seen = self.0.subscribe();
        let mut cancelled = pin!(seen.wait_for(|cancelled| *cancelled));
        let mut work = pin!(work);
        poll_fn(|cx| {
            if cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }
}

/// How long a restore keeps listing the replica before it gives up. Someone is waiting on it,
/// so an endpoint that takes connections and never answers must fail in minutes, not the
/// policy's five tries of a minute each for every level (about half an hour). The longest a
/// listing phase can take is this plus one request's deadline, since a request in flight is not
/// cut short. Go tries each S3 request up to 8 times and bounds no phase
/// (`docs/decisions/D211.md`, `docs/decisions/D764.md`).
#[doc(hidden)]
pub const RESTORE_LISTING_BUDGET: Duration = Duration::from_secs(120);

/// The store a restore reads through, built here alone so that [`restore`], and with it the
/// sidecar's restore at start, and the `lsr restore` command cannot differ: `store` under the
/// retry policy, so that one 503 or lost connection costs a request and not the restore, with
/// every listing held to `budget` ([`RESTORE_LISTING_BUDGET`]; a test gives less). A restore
/// that meets no failure sends `store` what it would send it bare.
#[doc(hidden)]
pub fn retried_for_restore<S: ObjectStore>(
    store: S,
    budget: Duration,
) -> Retrying<S, ThreadSleeper, OsEntropy> {
    Retrying::with_listing_budget(
        store,
        ThreadSleeper,
        OsEntropy::default(),
        RetryPolicy::DEFAULT,
        Arc::new(SystemClock::start()),
        budget,
    )
}

/// What [`restore`] restores and how. Each field's default is the one a restore without it
/// gets: `Restore { target, ..Restore::default() }`.
#[derive(Clone, Debug, Default)]
pub struct Restore {
    /// The state to restore; the newest the replica holds by default.
    pub target: RestoreTarget,
    /// The options for the cases a restore can either refuse or accept, such as an instant
    /// inside a compacted file.
    pub options: RestoreOptions,
    /// The SQLite check run on the restored file before it is published (Go's
    /// `-integrity-check`); off by default, as in Go.
    pub integrity: IntegrityCheck,
    /// The configuration the database will be replicated with: the takeover record goes in its
    /// meta directory (`Config::meta_dir`), where the replicator's start reads it.
    pub config: Config,
    /// Ends the restore from another thread.
    pub cancel: Cancel,
}

/// Restores into a new database at `to` what `how` asks for from `store`, then records the
/// takeover record that lets a replicator build on the replica it came from. Missing
/// directories above `to` are created, as Go's restore does, and removed again when the
/// restore publishes nothing, an empty replica's included.
///
/// # Errors
/// [`RestoreError::Destination`] when `to` (or a sidecar beside it) exists, or its directory or
/// the scratch file cannot be made; [`RestoreError::Restore`] when the replica has no exact answer,
/// a read still fails after its retries, or a file or the publish fails; [`RestoreError::NoMetaDir`]
/// when `to` names no file and no meta directory was configured; [`RestoreError::Cancelled`]
/// once `how.cancel` is called. Nothing is published on these errors, except a publish failure
/// that says it left the database visible, and
/// [`RestoreError::TrustRecord`], which carries the restore that succeeded.
pub fn restore(store: &dyn DynStore, to: &Path, how: &Restore) -> Result<Restored, RestoreError> {
    // A path that names no file has no default meta directory, and is refused before
    // anything is written rather than restored without a takeover record.
    let meta = how
        .config
        .meta_dir_for(to)
        .ok_or_else(|| RestoreError::NoMetaDir {
            path: to.to_owned(),
        })?;
    let created = create_parents(to).map_err(|source| CreateError::Parent {
        path: to.to_owned(),
        source,
    })?;
    let restored = publish(store, to, how).inspect_err(|_| remove_created(&created))?;
    write_takeover(&meta, TakeoverRecord::through(restored.reached())).map_err(|err| {
        RestoreError::TrustRecord {
            restored,
            kind: err.kind(),
        }
    })?;
    Ok(restored)
}

/// The database alone, into a directory that exists. A failure leaves no scratch file.
fn publish(store: &dyn DynStore, to: &Path, how: &Restore) -> Result<Restored, RestoreError> {
    let sink = FileSink::create(to)?.with_integrity_check(how.integrity);
    let store = retried_for_restore(Erased(store), RESTORE_LISTING_BUDGET);
    let restored = block_on_with(|| async {
        let restore = lsr_core::restore_with(&store, how.target, how.options, sink);
        how.cancel.unless_cancelled(restore).await
    })
    .map_err(|err| lsr_core::RestoreError::Store(unstarted(&err)))?;
    Ok(restored.ok_or(RestoreError::Cancelled)??)
}

/// Records a takeover record through `through` in the meta directory `meta` (created if
/// missing): the database there may replicate over the replica's files through `through`.
/// Every restore records one itself; this is for a caller retrying a
/// [`RestoreError::TrustRecord`] with `restored.reached()`, which trusts exactly what was
/// restored, where [`trust_local`] would trust the replica's newest transaction.
///
/// # Errors
/// The first failed file operation.
pub fn record_trust(meta: &Path, through: Txid) -> io::Result<()> {
    write_takeover(meta, TakeoverRecord::through(through))
}

/// `lsr trust-local`: the caller trusts the local database over the replica. Records that the
/// database whose meta directory is `meta` may replicate over everything `store` holds now,
/// through its newest transaction (a takeover record). Returns that transaction, or `None` for
/// an empty replica (nothing is written). A replicator's next start then builds on those files
/// (a snapshot above them) instead of refusing them; a file another writer puts above them
/// later is refused again. When the replica is the right one instead, [`restore`] from it.
///
/// # Errors
/// [`TrustLocalError`]: the replica cannot be listed, or the record cannot be written.
pub fn trust_local(store: &dyn DynStore, meta: &Path) -> Result<Option<Txid>, TrustLocalError> {
    let inventory = block_on_with(|| async { lsr_core::Inventory::load(&Erased(store)).await })
        .map_err(|err| lsr_core::InventoryError::Store(unstarted(&err)))??;
    let Some(through) = inventory.newest() else {
        return Ok(None);
    };
    write_takeover(meta, TakeoverRecord::through(through))
        .map_err(|err| TrustLocalError::Write { kind: err.kind() })?;
    Ok(Some(through))
}

/// Checks every file of the replica, to `depth`, without restoring.
///
/// # Errors
/// [`VerifyError`] when the walk itself stops (the listing fails); damage is in the report.
pub fn verify(store: &dyn DynStore, depth: Depth) -> Result<Report, VerifyError> {
    block_on_with(|| async { lsr_core::verify(&Erased(store), depth).await })
        .map_err(|err| VerifyError::Store(unstarted(&err)))?
}

/// A runtime that could not start, as the store's: the replica could not be reached, which a
/// later call may well do.
fn unstarted(err: &io::Error) -> StoreError {
    StoreError::Transient {
        op: StoreOp::Read,
        kind: err.kind(),
    }
}

/// What [`restore_if_missing`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum IfMissing {
    /// Nothing was at the path, and the replica's newest state was restored there.
    Restored(Restored),
    /// A database is already at the path; nothing was done.
    Exists,
    /// Nothing was at the path and the replica holds nothing: a first start. Nothing was
    /// written. Start the replicator with `StartOptions::create_if_missing`,
    /// which creates the empty database as SQLite would, or create it before the start, and
    /// replicate from scratch (Go's `replicate -restore-if-db-not-exists` starts fresh the
    /// same way).
    EmptyReplica,
}

/// Go's `restore -if-db-not-exists`: restores the newest state into `to` only when nothing is
/// there, recording the takeover record in `config`'s meta directory.
///
/// # Errors
/// As [`restore`], except that an existing target is [`IfMissing::Exists`] and an empty
/// replica is [`IfMissing::EmptyReplica`].
pub fn restore_if_missing(
    store: &dyn DynStore,
    to: &Path,
    config: &Config,
) -> Result<IfMissing, RestoreError> {
    let how = Restore {
        config: config.clone(),
        ..Restore::default()
    };
    restore_if_missing_with(store, to, &how)
}

/// [`restore_if_missing`] with the rest of [`Restore`], a [`Cancel`] for one.
///
/// # Errors
/// As [`restore_if_missing`].
pub fn restore_if_missing_with(
    store: &dyn DynStore,
    to: &Path,
    how: &Restore,
) -> Result<IfMissing, RestoreError> {
    match std::fs::symlink_metadata(to) {
        Ok(_) => return Ok(IfMissing::Exists),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(RestoreError::Destination(CreateError::Inspect {
                path: to.to_owned(),
                source,
            }));
        }
    }
    match restore(store, to, how) {
        Ok(restored) => Ok(IfMissing::Restored(restored)),
        // Another process restored it between the look and the create.
        Err(RestoreError::Destination(CreateError::TargetExists(_))) => Ok(IfMissing::Exists),
        Err(RestoreError::Restore(lsr_core::RestoreError::NoPlan(none)))
            if *none.outcome() == lsr_core::PlanOutcome::EmptyReplica =>
        {
            Ok(IfMissing::EmptyReplica)
        }
        Err(other) => Err(other),
    }
}
