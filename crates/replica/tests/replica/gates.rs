//! What the public restore entry point asks of the store.
//!
//! `lsr_replica::restore` hands the store to core behind a trait object. If that erasure
//! dropped the store's stream, each 4 MiB chunk of a file would be a request of its own without
//! changing a single answer, and only the bill would show it. A store that counts requests is
//! restored from, and a restore of a snapshot and three level-0 files is held to one request per
//! file, not one per chunk (the snapshot alone is 11).
//!
//! The same entry reads through the retry layer, so one refused listing or lost connection
//! costs one request and not the restore, and a restore that meets neither sends what core's
//! restore sends over the bare store.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use lsr_core::conformance::block_on;
use lsr_core::{MemSink, MemStore, RestoreTarget};
use lsr_replica::{Restore, restore};

use crate::waves::{RESTORE_CHUNK, Waves, put_increment, snapshot_store};

/// A snapshot and three level-0 files, and the snapshot's length.
fn chain_store() -> (MemStore, usize) {
    let (inner, size) = snapshot_store();
    for (n, pages) in [(2, 300), (3, 10), (4, 1)] {
        put_increment(&inner, n, pages);
    }
    (inner, size)
}

#[test]
fn restore_through_the_public_entry_reads_each_file_in_one_request() {
    let (inner, size) = chain_store();
    let waves = Waves::new(inner);
    let (requests, pieces) = (Arc::clone(&waves.requests), Arc::clone(&waves.pieces));
    let dir = tempfile::tempdir().unwrap();
    let restored = restore(&waves, &dir.path().join("db"), &Restore::default()).unwrap();
    assert_eq!(restored.files(), 4);
    assert!(pieces.load(Ordering::SeqCst) > size.div_ceil(RESTORE_CHUNK));
    assert_eq!(requests.load(Ordering::SeqCst), 4, "one request per file");
}

/// The retry layer under the entry adds nothing to a restore that meets no failure: the
/// requests are the ones core's restore sends over the bare store, in the same order.
#[test]
fn restore_through_the_public_entry_sends_what_a_bare_restore_sends() {
    let (inner, _) = chain_store();
    let bare = Waves::new(inner.clone());
    block_on(lsr_core::restore(
        &bare,
        RestoreTarget::Latest,
        MemSink::new(),
    ))
    .unwrap();
    let public = Waves::new(inner);
    let dir = tempfile::tempdir().unwrap();
    restore(&public, &dir.path().join("db"), &Restore::default()).unwrap();
    assert_eq!(*public.sent.lock().unwrap(), *bare.sent.lock().unwrap());
}

#[test]
fn restore_through_the_public_entry_survives_a_lost_connection() {
    let (inner, _) = chain_store();
    let waves = Waves::new(inner);
    waves.resets.store(1, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let restored = restore(&waves, &dir.path().join("db"), &Restore::default()).unwrap();
    assert_eq!(restored.files(), 4);
    assert_eq!(
        waves.requests.load(Ordering::SeqCst),
        5,
        "one request per file, and the lost one again"
    );
}

#[test]
fn restore_through_the_public_entry_survives_a_refused_listing() {
    let (inner, _) = chain_store();
    let waves = Waves::new(inner);
    waves.throttles.store(1, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let restored = restore(&waves, &dir.path().join("db"), &Restore::default()).unwrap();
    assert_eq!(restored.files(), 4);
}
