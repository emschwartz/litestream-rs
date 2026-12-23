//! Thread spawning for the library and the daemon.
//!
//! Every thread the library and the daemon start gets a 2 MiB stack (`STACK_SIZE`), matching
//! Rust's standard library default and Tokio's `lsr-io` worker (`crate::exec`), set explicitly
//! so a low `RUST_MIN_STACK` environment variable cannot shrink it (`docs/decisions/D742.md`).
//! Only the stack pages a thread touches are resident.
//!
//! **Threads per database.** One replicator thread for the database's life; one verify thread
//! while a scheduled verify runs, when `validation.interval` is set; one short-lived watcher
//! while a final sync is awaited. The daemon adds a fixed few for the whole process: the
//! signal reader (and under `-once` one more that ends the run at a signal), the waiter for
//! databases not created yet, the HTTP listener and its connections, the `-exec` reaper, and at
//! the start one that restores the missing databases. So N databases take N to 2N long-lived threads; a
//! pool is issue #17.

use std::io;
use std::thread::{Builder, JoinHandle};

/// The stack size given to every spawned thread: 2 MiB, matching the standard library default
/// while ignoring any smaller `RUST_MIN_STACK` environment variable.
const STACK_SIZE: usize = 2 * 1024 * 1024;

/// Starts a thread named `name` with a 2 MiB stack.
///
/// # Errors
/// The OS refused the thread: the process is at its thread limit (`RLIMIT_NPROC`,
/// `kernel.threads-max`) or out of memory or address space.
pub fn spawn<F, T>(name: &str, f: F) -> io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    Builder::new()
        .name(name.to_owned())
        .stack_size(STACK_SIZE)
        .spawn(f)
}
