//! The SHA-256 of a request body, which every request signs (`x-amz-content-sha256`).

use sha2::{Digest as _, Sha256};

/// The SHA-256 of a request body: what `x-amz-content-sha256` carries and the signature covers.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PayloadHash([u8; 32]);

impl PayloadHash {
    /// The hash of `body`.
    #[must_use]
    pub fn of(body: &[u8]) -> Self {
        Self(Sha256::digest(body).into())
    }

    /// A hash taken in pieces, over a body handed over in chunks (`again.rs`).
    pub(crate) fn from_hasher(hasher: Sha256) -> Self {
        Self(hasher.finalize().into())
    }

    /// The lower-case hex form the header and the signature carry.
    #[must_use]
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }
}
