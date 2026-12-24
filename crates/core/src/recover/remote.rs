//! The newest staged file read back from the replica, for a boot whose staging directory
//! holds no level-0 file (a meta directory wiped, lost or new).
//!
//! With no staged file there is nothing to compare the WAL with. But the replica's newest
//! level-0 file is the one the staging directory last held: its header names the WAL range it
//! came from (offset, size, salts) and the commit size, and its pages are what the WAL held
//! there. `NewestStagedFile::load_remote_in` reads it and runs the same checks a staged file
//! gets (the frame before its end, and the chain checksum it records), so `recover` continues
//! without a snapshot exactly when it would have with the file still staged.
//!
//! The read is one GET of the key the boot's listing named newest, from byte 0 for up to
//! [`NEWEST_STAGED_READ`] bytes (`docs/decisions/D766.md`). A level-0 file holds one
//! transaction, so most often this is the whole object, and the decoder verifies its checksum on
//! that read. A longer file (the
//! first snapshot of a database, at any size) goes on only when the WAL still holds the frame it
//! ended on: the last page is then compared, so the rest is read, in the same bounded memory,
//! and verified whole. When the WAL does not hold it, or there is none, no page can change the
//! answer, and the file is not downloaded for it. No checksum covers a header on its own, so a
//! second read of the header must agree with the first.
//!
//! There is no newest staged file when its header names no usable WAL origin. A file
//! that does not decode, or whose header names another range than its key, is a corrupt
//! replica. Go reaches the same position another way: `checkDatabaseBehindReplica` (`db.go`)
//! downloads the replica's newest level-0 file into the empty meta directory, and `verify`
//! then reads it as its local newest file.

use std::convert::Infallible;
use std::io::{Read, Seek};

use lsr_ltx::{Event, HEADER_LEN, Header};

use super::{BootWal, Compare, NEWEST_STAGED_READ, NewestStagedFile, Origin, read_header};
use crate::fault::Fault;
use crate::fault::role::Role;
use crate::layout::FileKey;
use crate::ltx_read::{LtxRead, ReadFault};
use crate::store::ObjectStore;

impl NewestStagedFile {
    /// The replica's level-0 file for `newest`, for tests.
    ///
    /// # Errors
    /// As [`Self::load_remote_in`].
    #[cfg(test)]
    pub(crate) async fn load_remote<S: ObjectStore, R: Read + Seek>(
        remote: &S,
        wal: Option<BootWal<'_, R>>,
        newest: lsr_ltx::Txid,
    ) -> Result<Option<Self>, Fault> {
        let remote = crate::fault::role::Replica(remote);
        let read = Self::load_remote_in(&remote, wal, FileKey::staged(newest), false).await?;
        Ok(read.0)
    }

    /// Reads the replica's level-0 file `key` and checks it against `wal` as
    /// [`NewestStagedFile::load`] checks a staged file. `None` when its header names no WAL
    /// origin: there is no position to continue from. With `keep`, a file that one read held
    /// whole comes back too, verified, so that a later step of the boot that needs its pages
    /// does not download it again.
    ///
    /// # Errors
    /// [`Fault::RemoteCorrupt`] when what was read does not decode and verify or its header
    /// names another range than its key; [`Fault::StoreTransient`] when two reads of its header
    /// differ; the replica's fault for a store error, a missing file among them; a failed WAL
    /// read.
    pub(crate) async fn load_remote_in<S: Role, R: Read + Seek>(
        remote: &S,
        wal: Option<BootWal<'_, R>>,
        key: FileKey,
        keep: bool,
    ) -> Result<(Option<Self>, Option<Vec<u8>>), Fault> {
        let first = remote
            .read(&key, 0, NEWEST_STAGED_READ)
            .await
            .map_err(|err| S::fault(&err))?;
        let header = first
            .first_chunk::<HEADER_LEN>()
            .and_then(|raw| Header::decode(raw).ok())
            .filter(|header| header.txids() == key.range())
            .ok_or(Fault::RemoteCorrupt)?;
        let mut compare = match Origin::of(&header) {
            Some(at) => Some(Compare::begin(at, wal)?),
            None => None,
        };
        let more = u64::try_from(first.len()).is_ok_and(|len| len >= NEWEST_STAGED_READ.get());
        let whole = (keep && !more).then(|| first.clone());
        if more && compare.as_ref().is_none_or(Compare::settled) {
            // One small request, against the rest of a file that can be the whole database.
            if read_header(remote, &key, S::fault).await? != Some(header) {
                return Err(Fault::StoreTransient);
            }
        } else {
            LtxRead::with_first(key, NEWEST_STAGED_READ, first)
                .read_verified(remote, |event| {
                    if let (Event::Page(page), Some(compare)) = (event, &mut compare) {
                        compare.page(page.pgno(), page.checksum());
                    }
                    Ok::<(), Infallible>(())
                })
                .await
                .map_err(|err| match err {
                    ReadFault::Store(err) => S::fault(&err),
                    ReadFault::Decode(_) => Fault::RemoteCorrupt,
                    ReadFault::Rejected(never) => match never {},
                })?;
        }
        let view = compare.map(|compare| compare.end(&header)).transpose()?;
        Ok((view, whole))
    }
}

#[cfg(test)]
mod tests;
