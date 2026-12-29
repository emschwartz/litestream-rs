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
    FileFault, FileInfo, FileKey, Inventory, KeyTarget, Level, MemSink, MemStore, ObjectStore,
    ReadLen, RestoreError, RestoreOptions, RestoreTarget, Upload, WriteMode, plan, restore_with,
};
use lsr_ltx::{HEADER_LEN, Header, Timestamp, Txid};

use super::as_of::Judge;
use super::{Checked, PathAnswer, Violation, bug_fault, first_diff};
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
/// doubt. The later files were built on the newer content, so a restore past the key's id reads
/// files that do not belong together, unless it could start from a snapshot past the key. Two
/// answers are right:
///
/// - The restore refuses, because the file after the key has another page size
///   (`docs/decisions/D787.md`), or is a level-0 file that does not continue the WAL where the key's
///   file ended (`docs/decisions/D718.md`, [`with_newer`]).
/// - It builds a database no commit had, where nothing shows that ([`OlderHeld::unseen`]), the
///   limit the same decision records. It is judged as the same restore over a copy of the replica
///   with the newer content put back (`docs/decisions/D463.md`), so every other file on its path
///   is still held to the commit it covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OlderHeld {
    /// The key.
    pub key: FileKey,
    /// [`crate::store::content_digest`] of the older content, the bytes the key holds.
    pub held: u64,
    /// The bytes of the newer content, when the recorder kept them.
    pub newer: Option<Arc<Vec<u8>>>,
    /// The snapshots (level 9) that end at or past the key's id, which a restore that can use one
    /// starts from instead of reading the key ([`Self::covered`]).
    pub snapshots: Vec<Snapshot>,
}

/// Where a level-9 snapshot ends, and its created-at time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// Its last transaction.
    pub end: Txid,
    /// Its created-at time.
    pub created: Timestamp,
}

/// Whether a restore of `target` may read a file created at `created`: one to an instant takes
/// only files created before it.
fn admits(target: RestoreTarget, created: Timestamp) -> bool {
    match target {
        RestoreTarget::Latest | RestoreTarget::Txid(_) => true,
        RestoreTarget::AsOf(instant) => created < instant,
    }
}

impl OlderHeld {
    /// Whether a restore of `target` that reached `reached` may have gone on past the key.
    #[must_use]
    pub fn passes(&self, target: RestoreTarget, reached: Txid) -> bool {
        self.key.range().max() < reached && !self.covered(target, reached)
    }

    /// Whether a restore of `target` that reached `reached` had a snapshot to start from that
    /// holds the key's id, so that reading the key is the engine's error. A restore to an instant
    /// has none in a snapshot created at or after it (`docs/decisions/D782.md`).
    #[must_use]
    pub fn covered(&self, target: RestoreTarget, reached: Txid) -> bool {
        self.snapshots
            .iter()
            .any(|snapshot| snapshot.end <= reached && admits(target, snapshot.created))
    }

    /// The same restore of `target` over a copy of `remote` (listed as `files`) whose key holds
    /// the newer content: `None` when the recorder kept no newer bytes, that restore fails, or
    /// the file after the key on its path shows that the key was replaced, so that a restore
    /// which did not refuse is wrong whatever the newer content gives.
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
        let Ok(built) = restored_with(remote, files, &[(self.key, newer)], target)? else {
            return Ok(None);
        };
        let path = path_to(files, target, built.reached)?;
        Ok(self.unseen(remote, files, &path)?.then_some(built))
    }

    /// Whether nothing on `path` shows that the key was replaced: the path ends at the key, or
    /// the file after it has the key's page size and is no level-0 file, starts a WAL generation,
    /// or starts where the older content ended too. Read from the two headers, not from what the
    /// engine said of them.
    fn unseen(
        &self,
        remote: &crate::remote::Bucket,
        files: &[FileInfo],
        path: &[FileKey],
    ) -> Result<bool, Violation> {
        let mut rest = path.iter().skip_while(|key| **key != self.key).skip(1);
        let Some(next) = rest.next() else {
            return Ok(true);
        };
        Ok(!out_of_line(remote, files, [self.key, *next])?)
    }
}

/// Whether the headers of two neighbouring files show that one was replaced: they have two page
/// sizes, or both are level-0 files and the second starts past the WAL's first frame, and not where
/// the first ends under the same salts. Read from the replica's bytes, not from what the engine
/// said of them. A merged file or a snapshot whose header does not decode shows nothing.
///
/// # Errors
/// A bug fault when a file is not listed, or the header of one of two level-0 files does not decode.
pub(crate) fn out_of_line(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    [first, second]: [FileKey; 2],
) -> Result<bool, Violation> {
    let read = |key: &FileKey| -> Result<Option<Header>, Violation> {
        let bytes = read_whole(remote, files, key)?;
        let raw = bytes.first_chunk::<HEADER_LEN>();
        Ok(raw.and_then(|raw| Header::decode(raw).ok()))
    };
    let level_zero = first.level() == Level::ZERO && second.level() == Level::ZERO;
    let (before, after) = match (read(&first)?, read(&second)?) {
        (Some(before), Some(after)) => (before, after),
        _ if !level_zero => return Ok(false),
        (None, _) => {
            return Err(bug_fault(format!(
                "the header of {first:?} does not decode"
            )));
        }
        (_, None) => {
            return Err(bug_fault(format!(
                "the header of {second:?} does not decode"
            )));
        }
    };
    if before.page_size() != after.page_size() {
        return Ok(true);
    }
    if !level_zero {
        return Ok(false);
    }
    let (Some(held), Some(starts)) = (before.fields().wal, after.fields().wal) else {
        return Ok(false);
    };
    let first_frame = u64::try_from(lsr_wal::HEADER_LEN).unwrap_or(u64::MAX);
    let follows = held.salts() == starts.salts()
        && held.offset().checked_add(held.size()) == Some(starts.offset());
    Ok(starts.offset() > first_frame && !follows)
}

/// The files a restore of `target` that reaches `reached` applies, in order, by the planner's own
/// choice among those the target admits.
fn path_to(
    files: &[FileInfo],
    target: RestoreTarget,
    reached: Txid,
) -> Result<Vec<FileKey>, Violation> {
    let admitted = files
        .iter()
        .filter(|file| admits(target, created_of(file)))
        .copied();
    let inventory = Inventory::from_files(admitted)
        .map_err(|e| bug_fault(format!("listing the replica: {e}")))?;
    let outcome = plan(&inventory, KeyTarget::Txid(reached));
    Ok(outcome.chain().map_or_else(Vec::new, |chain| {
        std::iter::once(chain.snapshot())
            .chain(chain.files())
            .map(|file| file.key)
            .collect()
    }))
}

/// The created-at time `file` is listed with. One listed with none is taken as created before
/// every instant, which excuses less.
fn created_of(file: &FileInfo) -> Timestamp {
    file.created_at()
        .map_or(Timestamp::from_unix_millis(0), |created| created.at())
}

fn read_whole(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    key: &FileKey,
) -> Result<Vec<u8>, Violation> {
    let file = files
        .iter()
        .find(|f| f.key == *key)
        .ok_or_else(|| bug_fault(format!("{key:?} is not in the listing")))?;
    let len = u32::try_from(file.size)
        .ok()
        .and_then(ReadLen::new)
        .ok_or_else(|| bug_fault(format!("{key:?} has size {}", file.size)))?;
    block_on(remote.read(key, 0, len)).map_err(|e| bug_fault(format!("reading {key:?}: {e}")))
}

/// What a refused restore gives once the newer content is put back ([`with_newer`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WithNewer {
    /// It builds this.
    Built(crate::restores::Built),
    /// It stops on this object, which the store damaged and which does not decode, as a restore
    /// that met no replaced file may (`docs/decisions/D733.md`).
    Damaged(FileKey),
}

/// What a restore of `target` that refused the two files of `seam` gives once every key of
/// `older` holds its newer content: the refusal is right when one of the two is such a key, their
/// headers do not line up, and this is a state a commit made or a stop on an object of `damaged`.
/// `None` when one of the first two is not so, or that restore fails in any other way.
///
/// # Errors
/// As [`restored_with`].
pub(crate) fn with_newer(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    older: &[OlderHeld],
    seam: [FileKey; 2],
    target: RestoreTarget,
    damaged: &[FileKey],
) -> Result<Option<WithNewer>, Violation> {
    if !older.iter().any(|one| seam.contains(&one.key)) || !out_of_line(remote, files, seam)? {
        return Ok(None);
    }
    let newer: Vec<(FileKey, &[u8])> = older
        .iter()
        .filter_map(|one| Some((one.key, one.newer.as_ref()?.as_slice())))
        .collect();
    Ok(match restored_with(remote, files, &newer, target)? {
        Ok(built) => Some(WithNewer::Built(built)),
        // Only bytes that do not read: a stop on a file that reads whole is the engine's to explain.
        Err(RestoreError::File {
            key,
            fault: FileFault::Decode(_),
        }) if damaged.contains(&key) => Some(WithNewer::Damaged(key)),
        Err(_) => None,
    })
}

/// The restore of `target` over a copy of `remote` (listed as `files`) whose keys in `put_back`
/// hold the bytes given, or that restore's own error.
///
/// # Errors
/// A bug fault when the copy cannot be made or the restore publishes nothing.
pub(crate) fn restored_with(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    put_back: &[(FileKey, &[u8])],
    target: RestoreTarget,
) -> Result<Result<crate::restores::Built, RestoreError>, Violation> {
    let store = copy_of(remote, files, files.iter().map(|f| f.key), put_back)?;
    Ok(crate::restores::run(&store, target)?.map(|(built, _)| built))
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
        // deletes it; one listed now and not put through the recorder closes it too. A listed
        // one counts by its listed time alone, which is the one the engine goes by.
        let listed: Vec<Snapshot> = files
            .iter()
            .filter(|f| f.key.level().is_snapshot())
            .map(|f| Snapshot {
                end: f.key.range().max(),
                created: created_of(f),
            })
            .filter(|snapshot| snapshot.end >= id)
            .collect();
        let gone = |put: &&Snapshot| listed.iter().all(|now| now.end != put.end);
        let recorded = sent.snapshots.iter().filter(gone).copied();
        let snapshots = recorded.chain(listed.iter().copied()).collect();
        out.push(OlderHeld {
            key,
            held: digest,
            newer,
            snapshots,
        });
    }
    Ok(out)
}

/// A fresh store holding `keys` of `remote` (listed as `files`), each with the bytes and the
/// created-at time the replica holds, except the keys `put_back` names, which hold its bytes.
fn copy_of(
    remote: &crate::remote::Bucket,
    files: &[FileInfo],
    keys: impl Iterator<Item = FileKey>,
    put_back: &[(FileKey, &[u8])],
) -> Result<MemStore, Violation> {
    let fail = |what: &dyn std::fmt::Display| bug_fault(format!("copying a chain: {what}"));
    let store = MemStore::new();
    for key in keys {
        let file = files
            .iter()
            .find(|f| f.key == key)
            .ok_or_else(|| fail(&format_args!("{key:?} is not in the listing")))?;
        let created = created_of(file);
        let bytes = match put_back.iter().find(|(put, _)| *put == key) {
            Some((_, bytes)) => bytes.to_vec(),
            None => read_whole(remote, files, &key)?,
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
            // A file the replica was sent two contents for may hold the older: the chain it is in
            // builds another database, or is refused where the file after it shows that.
            let older = self.older_in(chain)?;
            let mut unseen = false;
            for held in &older {
                unseen |= held.unseen(self.remote, self.files, chain)?;
            }
            if unseen {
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
            let done = match block_on(restore_with(
                &store,
                RestoreTarget::Latest,
                RestoreOptions::default(),
                sink.clone(),
            )) {
                Ok(done) => done,
                Err(RestoreError::File {
                    key,
                    fault:
                        FileFault::WalSeam(lsr_core::WalSeam { previous, .. })
                        | FileFault::PageSizeChanged { previous, .. },
                }) if older.iter().any(|held| [previous, key].contains(&held.key))
                    && out_of_line(self.remote, self.files, [previous, key])? =>
                {
                    excused = excused.saturating_add(1);
                    continue;
                }
                Err(e) => {
                    return Err(differs(PathAnswer::Failed {
                        detail: e.to_string(),
                    }));
                }
            };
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

    /// The files of `chain` that hold, as the replica has them now, the older of their two
    /// contents.
    fn older_in(&self, chain: &[FileKey]) -> Result<Vec<OlderHeld>, Violation> {
        let mut older = older_held(self.remote, self.files, self.sent_twice)?;
        older.retain(|one| chain.contains(&one.key));
        Ok(older)
    }

    /// A fresh store holding `chain`'s files, each with the bytes and the created-at time the
    /// replica holds.
    fn copy(&self, chain: &[FileKey]) -> Result<MemStore, Violation> {
        copy_of(self.remote, self.files, chain.iter().copied(), &[])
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
