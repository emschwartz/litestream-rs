//! Retention never deletes what must stay restorable.
//!
//! Retention measures ages from an anchor that is never later than the
//! engine's clock, and the engine's clock is never later than the latest time
//! it was told, which the recorder notes with every delete. It ages a file by the time the
//! listing gives it (`docs/decisions/D605.md`): the created-at time, or the bucket's
//! last-modified time cut to the second. That is taken to be no earlier than the second of the earliest
//! of the file's created-at time, the moment its upload began and the moment it landed: S3 dates
//! a multipart object from the request that began it, which can come just before the snapshot is
//! stamped, and any other object when it lands, which is the earliest of the three when the clock
//! stepped back during the upload (`docs/decisions/D704.md`). An engine whose clock stepped back
//! stamps its files with the newest time it read, ahead of the bucket's clock
//! (`docs/decisions/D624.md`). Another writer that puts over the file dates it again
//! (`docs/decisions/D751.md`). So a file whose earliest listed time is within a
//! window of that latest time is within the window of the anchor too, and retention keeps it: a snapshot created less
//! than the snapshot retention before it (every snapshot from the first one
//! not created before `anchor - retention` is kept), and a level-0 file
//! created after `latest - l0 retention` (a level-0 file goes only once it is
//! that old). See the module doc of `crates/core/src/maintain/retain.rs`.
//!
//! A file at a level 1 to 8 has no age of its own. What it is for is restores: a chain is a
//! snapshot and the files past its end, so a restore point stays restorable while the files
//! from the last snapshot before it stay. The points promised are those the oldest snapshot
//! still kept carries (the oldest in its window, or the newest when every one is older). One
//! snapshot further back may still be under a restore that began while it stood, and that
//! restore reads on from its end. So the file may go only if every transaction in it lies at
//! or below the end of the last snapshot before the oldest kept one: no chain from that
//! snapshot, or from any kept one, reads it. With no such snapshot, none may go. A file that
//! another level merged is not excused: its end is a restore point, and the merged file has
//! only its own. The snapshots are those the store took, less the ones deleted, and the window
//! is measured from the latest time the engine was told, so this allows no less than the
//! engine's own, earlier anchor would. A snapshot that left some other way only raises what
//! this allows.
//!
//! One snapshot counts though it is gone: when a late delete took a sound copy, a request sent
//! while the copy stood is judged with it ([`SentUnder`], `docs/decisions/D784.md`). The files the
//! copy did not free then are refused as ever.
//!
//! The engine also deletes a file it put and could not trust (the store
//! reported the commit failed or the bytes wrong); such keys are passed in and exempt.

use std::collections::BTreeMap;
use std::time::Duration;

use lsr_core::FileKey;
use lsr_ltx::{Timestamp, Txid};

use super::Violation;
use crate::store::RecorderEvent;

#[cfg(test)]
mod tests;

/// How long retention keeps each kind of file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Windows {
    /// How long a snapshot is kept.
    pub snapshots: Duration,
    /// How long a level-0 file is kept, when retention deletes level 0.
    pub level_zero: Option<Duration>,
}

/// The earliest time a listing can give a file created at `created_at` whose upload began at
/// `begun` and landed at `landed`: the second the earliest of the three falls in (see the
/// module doc).
fn listed_floor(created_at: Timestamp, begun: Timestamp, landed: Timestamp) -> Timestamp {
    let earliest = created_at.min(begun).min(landed).unix_millis();
    Timestamp::from_unix_millis(earliest.div_euclid(1000).saturating_mul(1000))
}

fn before(high: Timestamp, window: Duration) -> Timestamp {
    let millis = i64::try_from(window.as_millis()).unwrap_or(i64::MAX);
    Timestamp::from_unix_millis(high.unix_millis().saturating_sub(millis))
}

/// A put another hand made at a key around the engine: the recorder never holds it, but the
/// bucket lists the object by it from then on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PutOver {
    /// How many events the replica's recorder held then.
    pub place: usize,
    /// The key.
    pub key: FileKey,
    /// The earliest time a listing can give the object: the earlier of its created-at time and
    /// the clock at the put.
    pub at: Timestamp,
}

/// A key that a request landing late took, sent while a sound snapshot stood above it that another
/// late delete has taken since (`docs/decisions/D784.md`). `World::late_delete_took` alone decides
/// which keys these are, for the restores and for the deletes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentUnder {
    /// Where the delete of the key stands in the replica recorder's events.
    pub place: usize,
    /// The key.
    pub key: FileKey,
    /// The copy that stood when the request was sent.
    pub copy: FileKey,
}

/// How many deleted keys were judged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeletesJudged {
    /// At level 0 or the snapshot level, by age.
    pub aged: u32,
    /// At levels 1 to 8, by the snapshots whose restores read them.
    pub compacted: u32,
}

/// The snapshots the replica took.
#[derive(Default)]
struct Snapshots {
    /// Where each ever taken ends, with the earliest listed time of its last put.
    taken: BTreeMap<Txid, Timestamp>,
    /// The earliest listed time of each not deleted since: the engine ages a snapshot by its
    /// listed time.
    held: BTreeMap<Txid, Timestamp>,
}

impl Snapshots {
    /// The last transaction that only restores no longer promised read, if any: the end of
    /// the last snapshot before the oldest kept one.
    fn unpromised_upto(&self, kept_after: Timestamp) -> Option<Txid> {
        self.unpromised_with(&self.held, kept_after)
    }

    /// [`Self::unpromised_upto`] as if `copy` were still held.
    fn unpromised_under(&self, copy: &FileKey, kept_after: Timestamp) -> Option<Txid> {
        let mut held = self.held.clone();
        let end = copy.range().max();
        if copy.level().is_snapshot()
            && let Some(listed) = self.taken.get(&end)
        {
            held.insert(end, *listed);
        }
        self.unpromised_with(&held, kept_after)
    }

    fn unpromised_with(
        &self,
        held: &BTreeMap<Txid, Timestamp>,
        kept_after: Timestamp,
    ) -> Option<Txid> {
        // `held` is each snapshot's listed whole second, as the delete judge ages it.
        let in_window = held.iter().find(|(_, listed)| **listed > kept_after);
        let (kept, _) = in_window.or_else(|| held.last_key_value())?;
        let (end, _) = self.taken.range(..*kept).next_back()?;
        Some(*end)
    }
}

/// Judges every delete the replica took. `over` is each put another hand made, in order: an
/// engine file put over is aged by the earlier of the two puts, since the delete may have been
/// planned from a listing on either side of the second. `under` is each key a late request took that
/// is judged with the snapshot that stood when it was sent.
///
/// # Errors
/// [`Violation::RetentionTooEager`] for the first key deleted inside its
/// window, and [`Violation::RetentionCutsRestores`] for the first file at a
/// level 1 to 8 that a kept snapshot's restores, or those of the snapshot
/// before it, may read.
pub fn deletes(
    remote: impl IntoIterator<Item = RecorderEvent>,
    windows: Windows,
    exempt: &[FileKey],
    over: &[PutOver],
    under: &[SentUnder],
) -> Result<DeletesJudged, Violation> {
    // Each file's created-at time, and the earliest time a listing can give it.
    let mut created: BTreeMap<FileKey, (Timestamp, Timestamp)> = BTreeMap::new();
    let mut snapshots = Snapshots::default();
    let mut judged = DeletesJudged::default();
    let mut over = over.iter().peekable();
    for (place, event) in remote.into_iter().enumerate() {
        while let Some(put) = over.next_if(|put| put.place <= place) {
            if let Some((_, listed)) = created.get_mut(&put.key) {
                *listed = (*listed).min(listed_floor(put.at, put.at, put.at));
            }
        }
        match event {
            RecorderEvent::Put {
                key,
                created_at,
                begun,
                at,
                ..
            } => {
                let listed = listed_floor(created_at, begun, at);
                created.insert(key, (created_at, listed));
                if key.level().is_snapshot() {
                    snapshots.taken.insert(key.range().max(), listed);
                    snapshots.held.insert(key.range().max(), listed);
                }
            }
            RecorderEvent::Delete { keys, high, .. } => {
                // One request deletes its keys in any order: judged by the snapshots before it.
                let snapshots_after = before(high, windows.snapshots);
                let unpromised = snapshots.unpromised_upto(snapshots_after);
                let under: BTreeMap<FileKey, Option<Txid>> = (under.iter())
                    .filter(|one| one.place == place)
                    .map(|one| {
                        let upto = snapshots.unpromised_under(&one.copy, snapshots_after);
                        (one.key, upto)
                    })
                    .collect();
                for key in keys {
                    if key.level().is_snapshot() {
                        snapshots.held.remove(&key.range().max());
                    }
                    let Some((created_at, listed)) = created.remove(&key) else {
                        continue;
                    };
                    if exempt.contains(&key) {
                        continue;
                    }
                    let kept_after = if key.level().is_snapshot() {
                        Some(snapshots_after)
                    } else if key.level().get() == 0 {
                        windows.level_zero.map(|window| before(high, window))
                    } else {
                        judged.compacted = judged.compacted.saturating_add(1);
                        let unpromised = under.get(&key).copied().unwrap_or(unpromised);
                        if unpromised.is_none_or(|upto| key.range().max() > upto) {
                            return Err(Violation::RetentionCutsRestores {
                                key,
                                unpromised: unpromised.map(Txid::get),
                            });
                        }
                        None
                    };
                    if let Some(kept_after) = kept_after {
                        judged.aged = judged.aged.saturating_add(1);
                        if listed > kept_after {
                            return Err(Violation::RetentionTooEager {
                                key,
                                created_at,
                                latest: high,
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(judged)
}
