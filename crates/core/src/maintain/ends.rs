//! The check of a file's two ends: does the object begin with a header naming its key, and end,
//! at the size it was sent or listed at, with a sound tail?
//!
//! The level-0 uploader checks a staged file so, and then compares its tail with the end of the
//! replica's object under the same key (`docs/decisions/D405.md`, `docs/decisions/D766.md`).
//! There is no boot read-back of the newest file of each higher level: a damaged one is found by
//! the whole read of the merge or the restore that uses it, which decodes every byte
//! (`docs/decisions/D606.md`).
//!
//! The read is of the header and the tail (the page index's terminator, its size field and the
//! trailer): two ranged reads of about 125 bytes, never the body. The header must decode and name
//! the file's key; the tail must end where `size` says the object ends, with a zero terminator, an
//! index that fits between the header and the tail, and a trailer that decodes against the header.
//! A body with wrong bytes behind a sound header and tail is not looked for: a signed upload has
//! the store refuse one (`docs/decisions/D272.md`).

use lsr_ltx::{TRAILER_LEN, Trailer};

use crate::fault::Fault;
use crate::fault::role::Role;
use crate::layout::FileKey;
use crate::recover::{HEADER_READ, read_header};
use crate::store::ReadLen;

/// The bytes read of a file's end: the page index's zero terminator, the index size field and
/// the trailer.
const TAIL: ReadLen = ReadLen::or_chunk(25);

/// The tail of `key`'s object in `store`, when it is `size` bytes long and its ends are sound
/// as the module doc describes: where the tail starts, and its bytes as read, which hold the
/// page index terminator, the index size and the trailer with the whole file's checksum. Two
/// copies of a file of one size with equal tails are the same file but for damage before them
/// (`docs/decisions/D272.md`, `docs/decisions/D405.md`).
///
/// # Errors
/// The store's fault when a read fails.
pub(crate) async fn sound_ends<R: Role>(
    store: &R,
    key: &FileKey,
    size: u64,
) -> Result<Option<(u64, Vec<u8>)>, Fault> {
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
    Ok(sound.then_some((at, tail)))
}

#[cfg(test)]
mod tests;
