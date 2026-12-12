//! The read-back after a boot: is the newest file of each level what its key
//! says it is?
//!
//! A compaction output or a snapshot that the store acknowledged at a wrong size
//! is deleted at once, and remembered as distrusted when that delete fails
//! (`state`). Neither survives the process: a crash between the publish and
//! the delete leaves an object the listing shows as cover, that no restore can
//! decode. Level 0 has its own read-back in the uploader (`judge_tail`, which compares the same
//! ends of the replica's newest level-0 file with its staged copy, `docs/decisions/D405.md`);
//! this is the same check for every level above it.
//!
//! The actor owes it again after a store refused an output or a snapshot against
//! its checksum (`docs/decisions/D280.md`): that refusal deletes nothing, since the
//! key may hold an earlier attempt's sound file, so the read-back is what removes
//! one a store took cut short or with a bad tail before it refused. A body damaged
//! behind a sound header and tail is not looked for here either (D272): its first
//! whole read refuses it.
//!
//! Only the newest file of a level is read. An older one was the newest at an earlier boot and
//! read then, was written by a commit an engine saw succeed, or closed a hole behind the newest
//! file (see "Holes" in [`super`]): a crash can leave that one damaged and no read-back reads it.
//! A listing does not tell them apart, so below the top level none of them is cover for
//! level-0 retention ([`ReadBackFrom`]). The next level's compaction reads them whole, and its
//! output is the cover then.
//!
//! One read that fails verification is evidence about the read, not the
//! object: the actor reads the file again on a later maintenance tick and acts
//! only when that read fails too.
//!
//! A file that does not verify is deleted only when [`restores_without`] says
//! the replica loses nothing by it: a restore to the file's last transaction
//! still plans from the other files. Compaction then builds the level again
//! from the same inputs, and a missing snapshot is due at once. When nothing
//! else reaches that transaction the file stays where it is and the read-back
//! fails with `RemoteCorrupt`, as any corrupt object does (a persistent fault:
//! the configured response keeps maintenance degraded or stops the engine).
//!
//! The read is of each newest file's header and tail (the page index's terminator, its size
//! field and the trailer): two ranged reads of about 125 bytes a file, never its body. The
//! header must decode and name the file's key; the tail must end where the listing says the
//! object ends, with a zero terminator, an index that fits between the header and the
//! tail, and a trailer that decodes against the header. An object cut short, or one that
//! holds another file, fails. A body with wrong bytes behind a sound header and tail is not
//! looked for: a signed upload (S3's SHA-256, a part's `Content-MD5`) has the store refuse
//! one, and reading every newest file whole cost about 16 GB of egress a restart at full size
//! (the owner's decision, `docs/decisions/D272.md`, amending D6's reasoning).

use std::collections::BTreeMap;

use lsr_ltx::{Header, TRAILER_LEN, Trailer, Txid};

use crate::fault::Fault;
use crate::fault::role::{Remote, Role};
use crate::inventory::Inventory;
use crate::layout::{FileInfo, FileKey, Level};
use crate::plan::{KeyTarget, plan_without};
use crate::recover::{HEADER_READ, read_header};
use crate::store::ReadLen;

/// The bytes read of a file's end: the page index's zero terminator, the index size field and
/// the trailer.
const TAIL: ReadLen = ReadLen::or_chunk(25);

/// By level, the first transaction of the newest file a read-back found sound: the files of the
/// level below it were not read. One of them can be a compaction that closed a hole, which no
/// read-back ever sees as the newest, so they are no cover for retention (`retain`).
#[derive(Clone, Debug, Default)]
pub(crate) struct ReadBackFrom(BTreeMap<Level, Txid>);

impl ReadBackFrom {
    /// The files of `level` (ascending) that are not older than the file that was read: it, and
    /// what was written above it since.
    pub(super) fn since<'a>(&self, level: Level, files: &'a [FileInfo]) -> &'a [FileInfo] {
        let Some(from) = self.0.get(&level) else {
            return files;
        };
        let older = files.partition_point(|info| info.key.range().min() < *from);
        files.get(older..).unwrap_or_default()
    }
}

/// What the read-back found.
#[derive(Debug)]
pub(crate) enum ReadBack {
    /// Every newest file's header and tail are sound and name its key.
    Sound(ReadBackFrom),
    /// This file's are not.
    Rotten {
        /// The file.
        key: FileKey,
        /// Whether [`restores_without`] holds for it.
        covered: bool,
    },
}

/// The newest file of each level above 0 that holds one, lowest level first.
pub(crate) fn newest_per_level(inventory: &Inventory) -> impl Iterator<Item = &FileInfo> {
    Level::ALL
        .iter()
        .skip(1)
        .filter_map(|level| inventory.level(*level).last())
}

/// Whether a restore to `key`'s last transaction still plans from the
/// listing's other files, so deleting `key` shortens no history.
#[must_use]
pub(crate) fn restores_without(inventory: &Inventory, key: &FileKey) -> bool {
    plan_without(
        inventory,
        std::slice::from_ref(key),
        KeyTarget::Txid(key.range().max()),
    )
    .chain()
    .is_some()
}

/// Reads the header and tail of the newest file of each level above 0 and stops at the first
/// that is not sound.
///
/// # Errors
/// The replica's fault when a read fails; nothing was judged then.
pub(crate) async fn read_back<R: Remote>(
    remote: &R,
    inventory: &Inventory,
) -> Result<ReadBack, Fault> {
    for info in newest_per_level(inventory) {
        if !ends_sound(remote, info).await? {
            return Ok(ReadBack::Rotten {
                key: info.key,
                covered: restores_without(inventory, &info.key),
            });
        }
    }
    Ok(ReadBack::Sound(ReadBackFrom(
        newest_per_level(inventory)
            .map(|info| (info.key.level(), info.key.range().min()))
            .collect(),
    )))
}

/// Whether `info`'s object begins with a header naming its key and ends, at the listed size,
/// with a page index terminator, an index size that fits the file and a trailer that decodes
/// against the header.
///
/// # Errors
/// The replica's fault when a read fails.
async fn ends_sound<R: Remote>(remote: &R, info: &FileInfo) -> Result<bool, Fault> {
    Ok(sound_ends(remote, &info.key, info.size).await?.is_some())
}

/// The ends of `key`'s object in `store`, when it is `size` bytes long and its ends are sound
/// as [`ends_sound`] judges them: its header, and its last bytes as read, which hold the page
/// index terminator, the index size and the trailer with the whole file's checksum. Two
/// copies of a file of one size with equal ends are the same file but for a body damaged
/// behind them (`docs/decisions/D272.md`, `docs/decisions/D405.md`).
///
/// # Errors
/// The store's fault when a read fails.
pub(crate) async fn sound_ends<R: Role>(
    store: &R,
    key: &FileKey,
    size: u64,
) -> Result<Option<(Header, Vec<u8>)>, Fault> {
    let Some(header) = read_header(store, key, R::fault)
        .await?
        .filter(|header| header.txids() == key.range())
    else {
        return Ok(None);
    };
    let Some(at) = size
        .checked_sub(TAIL.get())
        .filter(|at| *at >= HEADER_READ.get())
    else {
        return Ok(None);
    };
    let tail = store
        .read(key, at, TAIL)
        .await
        .map_err(|err| R::fault(&err))?;
    let Some((terminator, rest)) = tail.split_first() else {
        return Ok(None);
    };
    let Some((index, trailer)) = rest.split_first_chunk::<8>() else {
        return Ok(None);
    };
    let Ok(trailer) = <&[u8; TRAILER_LEN]>::try_from(trailer) else {
        return Ok(None);
    };
    let index = u64::from_be_bytes(*index);
    let fits = index
        .checked_add(HEADER_READ.get())
        .is_some_and(|end| end <= at.saturating_add(1));
    let sound = *terminator == 0 && index > 0 && fits && Trailer::decode(trailer, &header).is_ok();
    Ok(sound.then_some((header, tail)))
}

#[cfg(test)]
mod tests;
