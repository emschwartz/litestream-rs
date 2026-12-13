//! Integration tests for lsr-compat: one binary, one module per former test file, so the
//! crate's tests link once instead of once per file.

// `cfg(test)` is always set here; it marks the helpers as test code, so clippy.toml's
// allow-*-in-tests cover them as they cover #[test] fns.
#[cfg(test)]
mod alternate;
#[cfg(test)]
mod alternation;
#[cfg(test)]
mod behavior;
#[cfg(test)]
mod compaction;
#[cfg(test)]
mod dropin_cli;
#[cfg(test)]
mod dropin_config;
#[cfg(test)]
mod dropin_creds;
#[cfg(test)]
mod dropin_dir;
#[cfg(test)]
mod dropin_inspect;
#[cfg(test)]
mod dropin_metrics;
#[cfg(test)]
mod dropin_once;
#[cfg(test)]
mod dropin_restore;
#[cfg(test)]
mod dropin_retention;
#[cfg(test)]
mod dropin_roles;
#[cfg(test)]
mod first_file_bridge;
#[cfg(test)]
mod fixtures;
#[cfg(test)]
mod go_compacts_levels;
#[cfg(test)]
mod go_judge;
#[cfg(test)]
mod handover;
#[cfg(test)]
mod incremental_bridge;
#[cfg(test)]
mod layout;
#[cfg(test)]
mod live_matches_sim;
#[cfg(test)]
mod live_source;
#[cfg(test)]
mod matrix;
#[cfg(test)]
mod merged_snapshot;
#[cfg(test)]
mod pinned;
#[cfg(test)]
mod releases;
#[cfg(test)]
mod rust_chains;
#[cfg(test)]
mod s3;
#[cfg(test)]
mod seeded;
#[cfg(test)]
mod sidecar;
#[cfg(test)]
mod tracked_checksums;
#[cfg(test)]
mod upstream_test_map;
#[cfg(test)]
mod verify;
#[cfg(test)]
mod vfs;

/// The child half of the credential differentials: `lsr_compat::rust_dump` runs this binary
/// again on this test alone, with the case's environment, because aws-config reads only the
/// process's own. Run any other way it does nothing.
#[test]
fn credentials_child() {
    lsr_compat::credentials_child();
}
