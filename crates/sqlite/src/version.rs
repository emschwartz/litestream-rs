//! The SQLite this crate runs on must be at least [`MINIMUM_SQLITE_VERSION`] (3.51.3).
//!
//! Nothing older than 3.51.3 is accepted: 3.51.2 shipped a bug in the WAL reset. Builds at or
//! above 3.51.3 are accepted regardless of their `SQLITE_SOURCE_ID` (newer patch/minor releases
//! and distribution-patched builds included). The only cross-process structure this crate reads
//! from SQLite is the `-shm` wal-index header (`WalIndexHdr` and `WalCkptInfo` in `shm.rs`),
//! whose on-disk ABI has been stable since SQLite 3.7 and is validated on every read by
//! `iVersion == 3_007_000` and the 40-byte `aCksum` (docs/decisions/D743.md).
//!
//! [`VERIFIED`] records the builds CI runs the full `lsr-sqlite` suite against (`just
//! sqlite-build`). A build at or above [`MINIMUM_SQLITE_VERSION`] whose `(SQLITE_VERSION_NUMBER,
//! SQLITE_SOURCE_ID)` is not in [`VERIFIED`] is reported as [`BuildStatus::Untested`] so callers
//! can emit a one-time warning while continuing to replicate.
//!
//! This sees only the SQLite this crate's calls reach. A second copy linked into the
//! application for its own connections breaks the one-SQLite rule (see the crate doc) without
//! changing what this crate's calls answer.

use std::ffi::c_int;

use crate::error::OpenError;

/// The oldest SQLite version number this library requires: 3.51.3.
/// 3.51.2 shipped a bug in the WAL reset.
pub const MINIMUM_SQLITE_VERSION: c_int = 3_051_003;

/// Whether the running SQLite build is one CI has verified, or another build at or above
/// [`MINIMUM_SQLITE_VERSION`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuildStatus {
    /// `(SQLITE_VERSION_NUMBER, SQLITE_SOURCE_ID)` matches a build verified in CI.
    Verified,
    /// The version meets [`MINIMUM_SQLITE_VERSION`], but `(SQLITE_VERSION_NUMBER,
    /// SQLITE_SOURCE_ID)` is not in the CI-verified list (for example, a newer release or a
    /// distribution-patched build).
    Untested {
        /// `sqlite3_libversion_number()` of the running library.
        version: c_int,
        /// `sqlite3_sourceid()` of the running library.
        source_id: String,
    },
}

/// One SQLite build the full `lsr-sqlite` suite has been verified against in CI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Build {
    /// `SQLITE_VERSION_NUMBER`.
    pub(crate) number: c_int,
    /// `SQLITE_SOURCE_ID`.
    pub(crate) source_id: &'static str,
}

/// Builds verified in CI, oldest first, with the libsqlite3-sys versions that bundle them.
pub(crate) const VERIFIED: [Build; 5] = [
    // libsqlite3-sys 0.37.0.
    Build {
        number: 3_051_003,
        source_id: "2026-03-13 10:38:09 737ae4a34738ffa0c3ff7f9bb18df914dd1cad163f28fd6b6e114a344fe6d618",
    },
    // libsqlite3-sys 0.38.0.
    Build {
        number: 3_053_001,
        source_id: "2026-05-05 10:34:17 c88b22011a54b4f6fbd149e9f8e4de77658ce58143a1af0e3785e4e6475127e9",
    },
    // libsqlite3-sys 0.38.1 and 0.38.2.
    Build {
        number: 3_053_002,
        source_id: "2026-06-03 19:12:13 d6e03d8c777cfa2d35e3b60d8ec3e0187f3e9f99d8e2ee9cac695fd6fcdf1a24",
    },
    // libsqlite3-sys 0.39.0.
    Build {
        number: 3_054_000,
        source_id: "2026-10-09 15:46:58 be8d059e9a49089ab2dce5ed26dd87aaf598fdc5fbe0b107c0dd758464bcd5e3",
    },
    // libsqlite3-sys 0.39.1 and 0.40.0.
    Build {
        number: 3_054_001,
        source_id: "2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6ca76",
    },
];

/// Checks the SQLite that answers this crate's calls.
///
/// # Errors
/// [`OpenError::SqliteBuild`] when the running SQLite is older than [`MINIMUM_SQLITE_VERSION`].
pub fn check_linked() -> Result<BuildStatus, OpenError> {
    check(crate::capi::version_number(), &crate::capi::source_id())
}

fn check(found: c_int, source_id: &str) -> Result<BuildStatus, OpenError> {
    if found < MINIMUM_SQLITE_VERSION {
        return Err(OpenError::SqliteBuild {
            found,
            source_id: source_id.to_owned(),
            minimum: MINIMUM_SQLITE_VERSION,
        });
    }
    if VERIFIED
        .iter()
        .any(|build| build.number == found && build.source_id == source_id)
    {
        return Ok(BuildStatus::Verified);
    }
    Ok(BuildStatus::Untested {
        version: found,
        source_id: source_id.to_owned(),
    })
}

#[cfg(test)]
mod tests;
