//! The S3 half of opening a replica: credentials from the AWS environment
//! variables and shared files, the store, and the retry layer around it.
//!
//! The store is wrapped once, in [`Retrying`] with the default policy; its sleeper
//! blocks the thread, which is all a one-shot command needs: the command's future runs on
//! the main thread (`lsr_replica::block_on`) while the runtime's worker drives the sockets. A
//! restore's store is the library's own (`lsr_replica::retried_for_restore`), so the command
//! and the library cannot differ. How many created-at times fell back to the object's
//! `LastModified` is the store's own count (`S3Store::created_at_stats`), which counts a
//! file once however many times a read of it was retried.

use std::time::Duration;

use lsr_core::{RetryPolicy, Retrying};
use lsr_replica::{OsEntropy, RESTORE_LISTING_BUDGET, ThreadSleeper, retried_for_restore};
use lsr_store_s3::{
    CredentialChain, ReqwestTransport, S3Config, S3Credentials, S3Store, Transport,
};

use crate::run::CliError;

/// The store a command runs against for an S3 replica.
pub type Remote<T = ReqwestTransport> = Retrying<S3Store<T>, ThreadSleeper, OsEntropy>;

/// Wraps a store in the retry layer.
pub fn remote<T: Transport>(store: S3Store<T>) -> Remote<T> {
    Retrying::new(
        store,
        ThreadSleeper,
        OsEntropy::default(),
        RetryPolicy::DEFAULT,
    )
}

/// The store for an S3 replica over HTTP(S), credentials from the AWS
/// environment variables or shared files ([`CredentialChain`]).
///
/// # Errors
/// [`CliError::Credentials`], or [`CliError::S3Config`] when the endpoint
/// cannot address the bucket.
pub fn open_s3(config: S3Config) -> Result<Remote, CliError> {
    open_s3_with(config, None)
}

/// [`open_s3`], with a config file's keys as the chain's explicit values (as the daemon
/// builds it, so the shared files are still read first).
///
/// # Errors
/// As [`open_s3`].
pub fn open_s3_with(config: S3Config, keys: Option<S3Credentials>) -> Result<Remote, CliError> {
    Ok(remote(resolved_store(config, keys)?))
}

/// [`open_s3_with`] for a restore: the same store, with every listing held to
/// [`RESTORE_LISTING_BUDGET`] (`Retrying::listing_expired` says when it ran out). Replication
/// keeps the policy alone.
///
/// # Errors
/// As [`open_s3`].
pub fn open_s3_for_restore(
    config: S3Config,
    keys: Option<S3Credentials>,
) -> Result<Remote, CliError> {
    restore_remote(resolved_store(config, keys)?, RESTORE_LISTING_BUDGET)
}

/// [`remote`] with the listing budget `budget`.
pub(crate) fn restore_remote<T: Transport>(
    store: S3Store<T>,
    budget: Duration,
) -> Result<Remote<T>, CliError> {
    Ok(retried_for_restore(store, budget))
}

fn resolved_store(
    config: S3Config,
    keys: Option<S3Credentials>,
) -> Result<S3Store<ReqwestTransport>, CliError> {
    let chain = match keys {
        Some(keys) => CredentialChain::from_process().with_explicit(keys),
        None => CredentialChain::from_process(),
    };
    let resolved = chain
        .with_region(config.region().as_str())
        .resolve()
        .map_err(CliError::Credentials)?;
    S3Store::resolved(config, &resolved).map_err(CliError::S3Config)
}
