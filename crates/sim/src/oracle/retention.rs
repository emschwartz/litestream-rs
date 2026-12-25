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
//! A delete is judged by what the replica held when the store carried it out, except one case: when
//! a late delete took a sound copy, a request sent while the copy stood is judged by the snapshots
//! held and the time the engine had been told when it was sent ([`SentUnder`],
//! `docs/decisions/D784.md`). The restore judge excuses the gap such a request leaves, so a level-0
//! file in it must also have been merged then, or lie past every promised restore.
//!
//! The engine also deletes a file it put and could not trust (the store
//! reported the commit failed or the bytes wrong); such keys are passed in and exempt.

use std::collections::{BTreeMap, BTreeSet};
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
    /// How many events the recorder held before the tick that sent the request.
    pub sent: usize,
    /// The latest time the engine had been told by the end of that tick: no earlier than the time
    /// it planned the request at, so the judge is never stricter than the engine's own rule.
    pub told: Timestamp,
}

/// What a [`SentUnder`] key is judged by.
struct AtSend {
    told: Timestamp,
    /// [`Snapshots::unpromised_upto`] then.
    unpromised: Option<Txid>,
    /// Whether files at levels 1 to 8 covered the key then.
    merged: bool,
}

/// How many deleted keys were judged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeletesJudged {
    /// At level 0 or the snapshot level, by age.
    pub aged: u32,
    /// At levels 1 to 8, by the snapshots whose restores read them.
    pub compacted: u32,
    /// Those of them that pass only because they are judged as of their send ([`SentUnder`]).
    pub at_send: u32,
}

/// The snapshots the replica took.
#[derive(Default)]
struct Snapshots {
    /// Where each ever taken ends.
    ends: BTreeSet<Txid>,
    /// The earliest listed time of each not deleted since: the engine ages a snapshot by its
    /// listed time.
    held: BTreeMap<Txid, Timestamp>,
}

impl Snapshots {
    /// The last transaction that only restores no longer promised read, if any: the end of
    /// the last snapshot before the oldest kept one.
    fn unpromised_upto(&self, kept_after: Timestamp) -> Option<Txid> {
        // `held` is each snapshot's listed whole second, as the delete judge ages it.
        let in_window = self.held.iter().find(|(_, listed)| **listed > kept_after);
        let (kept, _) = in_window.or_else(|| self.held.last_key_value())?;
        self.ends.range(..*kept).next_back().copied()
    }
}

/// Whether `held` files at levels 1 to 8 cover every transaction of `key`.
fn merged<'a>(held: impl Iterator<Item = &'a FileKey> + Clone, key: &FileKey) -> bool {
    let range = key.range();
    (range.min().get()..=range.max().get()).all(|id| {
        held.clone().any(|file| {
            let over = file.range();
            (1..=8).contains(&file.level().get())
                && (over.min().get()..=over.max().get()).contains(&id)
        })
    })
}

/// Judges every delete the replica took. `over` is each put another hand made, in order: an
/// engine file put over is aged by the earlier of the two puts, since the delete may have been
/// planned from a listing on either side of the second. `under` is each key a late request took that
/// is judged as of its send.
///
/// # Errors
/// [`Violation::RetentionTooEager`] for the first key deleted inside its
/// window, and [`Violation::RetentionCutsRestores`] for the first file at a
/// level 1 to 8 that a kept snapshot's restores, or those of the snapshot
/// before it, may read, or the first level-0 file of `under` that they may
/// read and that was not merged.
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
    let mut at_send: BTreeMap<(usize, FileKey), AtSend> = BTreeMap::new();
    for (place, event) in remote.into_iter().enumerate() {
        while let Some(put) = over.next_if(|put| put.place <= place) {
            if let Some((_, listed)) = created.get_mut(&put.key) {
                *listed = (*listed).min(listed_floor(put.at, put.at, put.at));
            }
        }
        for one in under.iter().filter(|one| one.sent == place) {
            let then = AtSend {
                told: one.told,
                unpromised: snapshots.unpromised_upto(before(one.told, windows.snapshots)),
                merged: merged(created.keys(), &one.key),
            };
            at_send.insert((one.place, one.key), then);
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
                    snapshots.ends.insert(key.range().max());
                    snapshots.held.insert(key.range().max(), listed);
                }
            }
            RecorderEvent::Delete { keys, high, .. } => {
                // One request deletes its keys in any order: judged by the snapshots before it.
                let unpromised = snapshots.unpromised_upto(before(high, windows.snapshots));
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
                    let sent = at_send.get(&(place, key));
                    let told = sent.map_or(high, |sent| sent.told);
                    let allowed = sent.map_or(unpromised, |sent| sent.unpromised);
                    let past =
                        |upto: Option<Txid>| upto.is_none_or(|upto| key.range().max() > upto);
                    let level_zero = key.level().get() == 0;
                    // Any other level-0 file is judged by age here, and by the restores that need it.
                    let by_restores = if level_zero {
                        sent.is_some_and(|sent| !sent.merged)
                    } else {
                        !key.level().is_snapshot()
                    };
                    if by_restores && past(allowed) {
                        return Err(Violation::RetentionCutsRestores {
                            key,
                            unpromised: allowed.map(Txid::get),
                        });
                    }
                    let kept_after = if key.level().is_snapshot() {
                        Some(before(told, windows.snapshots))
                    } else if level_zero {
                        windows.level_zero.map(|window| before(told, window))
                    } else {
                        judged.compacted = judged.compacted.saturating_add(1);
                        if past(unpromised) {
                            judged.at_send = judged.at_send.saturating_add(1);
                        }
                        None
                    };
                    if let Some(kept_after) = kept_after {
                        judged.aged = judged.aged.saturating_add(1);
                        if listed > kept_after {
                            return Err(Violation::RetentionTooEager {
                                key,
                                created_at,
                                latest: told,
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(judged)
}
