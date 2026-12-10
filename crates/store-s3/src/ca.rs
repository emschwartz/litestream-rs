//! A CA file of a replica's own: Go's `ca-file` (v0.5.19 and later), PEM certificates that the
//! HTTP clients built for one replica's configuration trust besides the system's roots (the
//! `trust` module). The credential sources' client does not read it, as Go's does not.
//!
//! The file is read once, when the configuration is built, so a missing or unusable file refuses
//! the configuration at load rather than failing every request later. It is read as Go's
//! `x509.CertPool.AppendCertsFromPEM` reads it: text between blocks and blocks of another type
//! are skipped, a certificate block whose contents are not a certificate is skipped, and a file
//! that gives no certificate is refused. One difference: a block that is not well-formed PEM (no
//! end line, bad base64) refuses the file, where Go skips it and reads on
//! (`docs/decisions/D545.md`). A build with neither HTTP client
//! has no TLS stack to parse certificates with, and keeps every certificate block.

use std::fmt;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;

use crate::ConfigError;

/// The largest CA file read: a full system bundle is about 200 KiB.
pub(crate) const MAX_CA_FILE: u64 = 4 << 20;

/// The certificates of a CA file, at least one.
#[derive(Clone, PartialEq, Eq)]
pub struct CaFile {
    path: PathBuf,
    certs: Vec<CertificateDer<'static>>,
}

impl CaFile {
    /// Reads the PEM file at `path`.
    ///
    /// # Errors
    /// [`ConfigError::CaFileUnreadable`] when the file cannot be read,
    /// [`ConfigError::CaFileTooLarge`] past 4 MiB, [`ConfigError::CaFileMalformed`] when a block
    /// is not well-formed PEM, and [`ConfigError::CaFileNoCertificates`] when it holds no
    /// certificate.
    pub fn read(path: &Path) -> Result<Self, ConfigError> {
        let unreadable = |error: std::io::Error| ConfigError::CaFileUnreadable(error.kind());
        let mut pem = Vec::new();
        File::open(path)
            .map_err(unreadable)?
            .take(MAX_CA_FILE.saturating_add(1))
            .read_to_end(&mut pem)
            .map_err(unreadable)?;
        if u64::try_from(pem.len()).unwrap_or(u64::MAX) > MAX_CA_FILE {
            return Err(ConfigError::CaFileTooLarge);
        }
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_malformed| ConfigError::CaFileMalformed)?
            .into_iter()
            .filter(parses)
            .collect();
        if certs.is_empty() {
            return Err(ConfigError::CaFileNoCertificates);
        }
        Ok(Self {
            path: path.to_owned(),
            certs,
        })
    }

    /// The file the certificates came from.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The certificates, at least one.
    #[cfg(any(feature = "ureq", feature = "reqwest"))]
    pub(crate) fn certs(&self) -> &[CertificateDer<'static>] {
        &self.certs
    }
}

impl fmt::Debug for CaFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CaFile")
            .field("path", &self.path)
            .field("certificates", &self.certs.len())
            .finish()
    }
}

/// Whether the TLS stack can trust `cert` as a root: Go skips a block that does not parse.
#[cfg(any(feature = "ureq", feature = "reqwest"))]
fn parses(cert: &CertificateDer<'static>) -> bool {
    rustls::RootCertStore::empty().add(cert.clone()).is_ok()
}

#[cfg(not(any(feature = "ureq", feature = "reqwest")))]
fn parses(_cert: &CertificateDer<'static>) -> bool {
    true
}

#[cfg(test)]
mod tests;
