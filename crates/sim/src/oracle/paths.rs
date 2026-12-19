//! Path independence: every chain the contract allows restores the same database.
//!
//! The planner picks one chain among the replica's files. The files of the others are
//! never read by the restores above, so a compacted file whose pages are wrong, or one the
//! planner always passes over, is judged only by luck. Here a chain
//! ([`crate::contract::chains::minimal`]) is copied alone into a fresh `MemStore`, where
//! the planner has one choice, and restored to `Latest`: the pages must be the model's for the
//! chain's end, whichever files led there (`docs/decisions/D332.md`).
//!
//! Left out, and counted by nothing: a file the store damaged, one inside another writer's
//! range (judged by content in [`crate::taint`]), and a stale one: a file put before an id it
//! holds was put again for another commit, which the oracle excused
//! ([`super::covers_with_reuse`]). The exemption is scoped to those files: every chain that
//! avoids them is still restored, and every file put after the reuse is judged.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lsr_core::conformance::block_on;
use lsr_core::{
    FileInfo, FileKey, MemSink, MemStore, ObjectStore, ReadLen, RestoreError, RestoreOptions,
    RestoreTarget, Upload, WriteMode, restore_with,
};
use lsr_ltx::{Timestamp, Txid};

use super::as_of::Judge;
use super::{Checked, PastKey, PathAnswer, Violation, bug_fault, first_diff};
use crate::contract::chains::minimal;
use crate::store::{RecorderEvent, RecorderLog};

/// The files in `files` last put before an id they hold was put again for another commit
/// (`reused`: each such id with the recorder position of the put that took it over). What such
/// a file holds at that id is the earlier commit, which no other file holds. A file the recorder
/// never saw put is counted stale, since nothing says what it holds.
pub(super) fn stale_files(
    recorder: &RecorderLog,
    reused: &BTreeMap<Txid, usize>,
    files: &[FileInfo],
) -> BTreeSet<FileKey> {
    if reused.is_empty() {
        return BTreeSet::new();
    }
    let mut last: BTreeMap<FileKey, usize> = BTreeMap::new();
    for (at, event) in recorder.events().iter().enumerate() {
        if let RecorderEvent::Put { key, .. } = event {
            last.insert(*key, at);
        }
    }
    files
        .iter()
        .filter(|f| {
            let put = last.get(&f.key).copied();
            let range = f.key.range();
            reused
                .range(range.min()..=range.max())
                .any(|(_, took)| put.is_none_or(|put| put < *took))
        })
        .map(|f| f.key)
        .collect()
}

/// A key sent with two contents whose replica copy holds the older one, the put that was in
/// doubt. The later files were built on the newer content, so a restore past the key's id, up to
/// the next snapshot, builds a database no commit had: what D435 accepts after an outside deletion
/// of staging, and `docs/decisions/D716.md` after an earlier process's late put, each under its
/// own conditions ([`PastKey`]). Such a restore is judged as the same restore over a copy of the
/// replica with the newer content put back (`docs/decisions/D463.md`), so every other file on its
/// path is still held to the commit it covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OlderHeld {
    /// The key.
    pub key: FileKey,
    /// [`crate::store::content_digest`] of the older content, the bytes the key holds.
    pub held: u64,
    /// The bytes of the newer content, when the recorder kept them.
    pub newer: Option<Arc<Vec<u8>>>,
    /// The end of the first snapshot (level 9) at or past the key's id, which a restore that
    /// far starts from instead of reading the key.
    pub until: Option<Txid>,
    /// The limit that allows a restore past the key, or none.
    pub past: Option<PastKey>,
}

impl OlderHeld {
    /// The limit that allows a restore of `target` that reached `reached` through the key:
    /// none when it did not pass the key, or when no accepted limit covers it.
    #[must_use]
    pub fn passes(&self, target: RestoreTarget, reached: Txid) -> Option<PastKey> {
        let through =
            self.key.range().max() < reached && self.until.is_none_or(|until| reached < until);
        self.allows(target).filter(|_| through)
    }

    /// The limit that allows a restore of `target` to read the key's older content at all.
    #[must_use]
    pub fn allows(&self, target: RestoreTarget) -> Option<PastKey> {
        self.past.filter(|past| match past {
            PastKey::OutsideHand | PastKey::NoCreateOnly => true,
            PastKey::FreedByRetention => target != RestoreTarget::Latest,
        })
    }

    /// The same restore of `target` over a copy of `remote` (listed as `files`) whose key holds
    /// the newer content: `None` when the recorder kept no newer bytes or that restore fails.
    ///
    /// # Errors
    /// A bug fault when the copy cannot be made or the restore publishes nothing.
    pub fn repaired(
        &self,
        remote: &crate::remote::Bucket,
        files: &[FileInfo],
        target: RestoreTarget,
    ) -> Result<Option<crate::restores::Built>, Violation> {
        let Some(newer) = self.newer.as_ref() else {
            return Ok(None);
        };
        restored_with(remote, files, (self.key, newer), target)
    }
}

/// The restore of `target` over a copy of `remote` (listed as `files`) whose key `put_back.0`
/// holds the bytes `put_back.1`: `None` when that restore fails.
///
/// # Errors
/// A bug fault when the copy cannot be made or the restore publishes nothing.
pub(crate) fn restored_with(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    put_back: (FileKey, &[u8]),
    target: RestoreTarget,
) -> Result<Option<crate::restores::Built>, Violation> {
    let store = copy_of(remote, files, files.iter().map(|f| f.key), Some(put_back))?;
    Ok(crate::restores::run(&store, target)?
        .ok()
        .map(|(built, _)| built))
}

/// The keys of `sent_twice` whose copy in `remote` (listed as `files`) holds the older of
/// their two contents, with the newer content's bytes when the recorder kept them.
///
/// # Errors
/// A bug fault when a listed key cannot be read.
pub(crate) fn older_held(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    sent_twice: &[super::SentTwice],
) -> Result<Vec<OlderHeld>, Violation> {
    let mut out = Vec::new();
    for sent in sent_twice.iter().filter(|s| s.contents.len() <= 2) {
        let key = sent.key;
        let Some(file) = files.iter().find(|f| f.key == key) else {
            continue;
        };
        let len = u32::try_from(file.size).ok().and_then(ReadLen::new);
        let Some(len) = len else { continue };
        let bytes = block_on(remote.read(&key, 0, len))
            .map_err(|e| bug_fault(format!("reading {key:?}: {e}")))?;
        let digest = crate::store::content_digest(&bytes);
        let held = sent
            .contents
            .iter()
            .find(|(d, _)| *d == digest)
            .and_then(|(_, commit)| *commit);
        // The files after the deletion were built on the newer content; the older one is the
        // put that was in doubt.
        let older = held.is_some_and(|held| {
            sent.contents
                .iter()
                .any(|(_, c)| c.is_some_and(|c| c > held))
        });
        if !older {
            continue;
        }
        let newer = sent.newer.clone();
        let id = key.range().max();
        // A snapshot the recorder saw put closes the window for good, even once retention
        // deletes it; one listed now and not put through the recorder closes it too.
        let listed = files
            .iter()
            .filter(|f| f.key.level().is_snapshot())
            .map(|f| f.key.range().max())
            .filter(|end| *end >= id)
            .min();
        let until = [sent.snapshot, listed].into_iter().flatten().min();
        out.push(OlderHeld {
            key,
            held: digest,
            newer,
            until,
            past: sent.past,
        });
    }
    Ok(out)
}

/// A fresh store holding `keys` of `remote` (listed as `files`), each with the bytes and the
/// created-at time the replica holds, except the key `put_back` names, which holds its bytes.
fn copy_of(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    keys: impl Iterator<Item = FileKey>,
    put_back: Option<(FileKey, &[u8])>,
) -> Result<MemStore, Violation> {
    let fail = |what: &dyn std::fmt::Display| bug_fault(format!("copying a chain: {what}"));
    let store = MemStore::new();
    for key in keys {
        let file = files
            .iter()
            .find(|f| f.key == key)
            .ok_or_else(|| fail(&format_args!("{key:?} is not in the listing")))?;
        let created = file
            .created_at()
            .map_or(Timestamp::from_unix_millis(0), |c| c.at());
        let bytes = match put_back {
            Some((put, bytes)) if put == key => bytes.to_vec(),
            Some(_) | None => {
                let len = u32::try_from(file.size)
                    .ok()
                    .and_then(ReadLen::new)
                    .ok_or_else(|| fail(&format_args!("{key:?} has size {}", file.size)))?;
                block_on(remote.read(&key, 0, len)).map_err(|e| fail(&e))?
            }
        };
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let mut up = block_on(store.begin_sized_upload(&key, created, WriteMode::New, Some(size)))
            .map_err(|e| fail(&e))?;
        block_on(up.write(&bytes)).map_err(|e| fail(&e))?;
        block_on(up.commit()).map_err(|e| fail(&e))?;
    }
    Ok(store)
}

impl Judge<'_> {
    /// Whether a file may lie on a chain restored alone.
    fn chainable(&self, file: &FileInfo) -> bool {
        let range = file.key.range();
        crate::contract::usable(file)
            && !self.damaged.contains(&file.key)
            && !self.taint.is_some_and(|(_, span)| span.touches(range))
            && !self.stale.contains(&file.key)
    }

    /// Restores the minimal chains over the replica ([`minimal`]) one at a time, each alone in
    /// a store, and compares every result with the model's database for `latest`, counting
    /// them into `out`.
    ///
    /// # Errors
    /// [`Violation::PathDependent`] for the first chain that does not restore to it, a
    /// `BugFault` where the copy fails or the model holds no image.
    pub fn paths(&self, latest: Txid, out: &mut Checked) -> Result<(), Violation> {
        let eligible: Vec<FileInfo> = self
            .files
            .iter()
            .filter(|f| self.chainable(f))
            .cloned()
            .collect();
        let found = minimal(&eligible, latest);
        if found.chains.is_empty() {
            return Ok(());
        }
        let commit = self
            .cover
            .get(&latest)
            .and_then(|id| self.model.rec(*id))
            .ok_or_else(|| {
                bug_fault(format!("no commit known for transaction {}", latest.get()))
            })?;
        let mut excused = 0_u32;
        for chain in &found.chains {
            // A file the replica was sent two contents for, after an outside deletion of
            // staging, may hold the older: the chain it is in builds another database.
            if self.holds_other_content(chain)? {
                excused = excused.saturating_add(1);
                continue;
            }
            let differs = |answer| Violation::PathDependent {
                chain: describe(chain),
                end: latest.get(),
                answer,
            };
            let store = self.copy(chain)?;
            let sink = MemSink::new();
            let done = block_on(restore_with(
                &store,
                RestoreTarget::Latest,
                RestoreOptions::default(),
                sink.clone(),
            ))
            .map_err(|e: RestoreError| {
                differs(PathAnswer::Failed {
                    detail: e.to_string(),
                })
            })?;
            self.restores.applied(done.files());
            if done.reached() != latest {
                return Err(differs(PathAnswer::Reached {
                    reached: done.reached().get(),
                }));
            }
            let db = sink
                .published()
                .ok_or_else(|| bug_fault("restore returned without publishing"))?;
            if let Some(page) = first_diff(&commit.image, &db) {
                return Err(differs(PathAnswer::DiffersAt { page }));
            }
        }
        out.chains_excused = out.chains_excused.saturating_add(excused);
        out.chains = out.chains.saturating_add(
            u32::try_from(found.chains.len())
                .unwrap_or(u32::MAX)
                .saturating_sub(excused),
        );
        out.chain_files = out
            .chain_files
            .saturating_add(u32::try_from(found.covered).unwrap_or(u32::MAX));
        if found.chains.len() > 1 {
            out.chain_choice = out.chain_choice.saturating_add(1);
        }
        Ok(())
    }

    /// Whether a file of `chain` holds, as the replica has it now, the older of its two contents
    /// under a limit that allows a restore past it ([`PastKey`]).
    pub(super) fn holds_other_content(&self, chain: &[FileKey]) -> Result<bool, Violation> {
        let older = older_held(self.remote, self.files, self.sent_twice)?;
        Ok(older
            .iter()
            .any(|o| o.past.is_some() && chain.contains(&o.key)))
    }

    /// A fresh store holding `chain`'s files, each with the bytes and the created-at time the
    /// replica holds.
    fn copy(&self, chain: &[FileKey]) -> Result<MemStore, Violation> {
        copy_of(self.remote, self.files, chain.iter().copied(), None)
    }
}

fn describe(chain: &[FileKey]) -> String {
    chain
        .iter()
        .map(|k| {
            format!(
                "{}:{}-{}",
                k.level().get(),
                k.range().min().get(),
                k.range().max().get()
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}
