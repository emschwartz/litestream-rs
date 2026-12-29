//! The restores an oracle check runs, shared by its two judges and kept from one check to the
//! next.
//!
//! At every check the oracle and the history judge each restore every transaction from 1 to
//! the newest (the sweep), and every restore applies its whole chain. With N level-0 files a
//! sweep applies about N²/2 files, twice, and a run checks every few steps, so a seed whose
//! compaction fell behind spent hours applying the same files to the same databases
//! (docs/decisions/D370.md).
//!
//! A `Txid` restore is a function of the files the replica lists that end at or before its
//! transaction, and of their bytes: the planner's plan to a transaction reads only the files
//! that end at or before it (a later file is not eligible, and the plan is the chain that
//! reaches the transaction exactly), the restore then reads only the plan's files, and it reads
//! no clock and draws no entropy, while the raw bucket the judges restore from injects no fault.
//! So each judge's sweep lists the replica once, as the restore does, and fingerprints, for every
//! transaction, every listed file that ends at or before it (key, size and content digest),
//! one prefix at a time. A restore whose fingerprint is one the engine already answered gives
//! that answer; every transaction is still asked for and judged at every check, and what is
//! skipped is applying a chain already applied to bytes that have not changed.
//! `restores::tests` holds the planner to that locality. Only answers that built a database are
//! kept: a refusal or a failed read runs the restore again. An answer no sweep asked for since
//! the one before is dropped, so the kept answers number at most two sweeps' worth.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use lsr_core::conformance::block_on;
use lsr_core::{
    AsOfInside, Database, FileFault, FileKey, Inventory, MemSink, NoPlan, ObjectStore,
    RestoreError, RestoreOptions, RestoreTarget, restore_with,
};
use lsr_history::Digest;
use lsr_ltx::Txid;
use sha2::{Digest as _, Sha256};

use crate::model::{CommitId, CommitRec};
use crate::oracle::{Violation, bug_fault};
use crate::remote::{Bucket, Frozen, FrozenLevel};

/// What a restore built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Built {
    /// The database it built, digested as the history judge digests one.
    pub digest: Digest,
    /// The transaction it reached.
    pub reached: Txid,
    /// The file an instant fell inside, when it took the state before it.
    pub inside: Option<FileKey>,
    /// The files it applied.
    pub files: usize,
}

/// Why a restore gave no database.
#[derive(Debug)]
pub enum Refused {
    /// The replica has no exact plan for the target.
    NoPlan(NoPlan),
    /// A file the plan chose is unusable. Kept for a transaction like a database is: which
    /// file, and how, is a function of the chain's bytes. `why` is the restore's own message.
    Unusable {
        /// The file.
        key: FileKey,
        /// What the restore said of it.
        why: String,
        /// The file before it, when it was refused for not following that one: another page size,
        /// or a WAL range that does not start where that one's ends.
        seam: Option<FileKey>,
    },
    /// Any other failure, which is run again.
    Other(RestoreError),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoPlan(no) => write!(f, "no exact restore plan: {:?}", no.outcome()),
            Self::Unusable { why, .. } => f.write_str(why),
            Self::Other(err) => err.fmt(f),
        }
    }
}

/// What a kept answer is: a database, or the file that stopped the chain.
#[derive(Clone, Debug)]
enum Answer {
    Built(Built),
    Unusable {
        key: FileKey,
        why: String,
        seam: Option<FileKey>,
    },
}

/// A transaction and the fingerprint of every listed file that ends at or before it: each
/// file's key, size and content digest.
type Key = (Txid, [u8; 32]);

/// The answers kept, and the check that may reuse them.
#[derive(Default)]
pub struct Restores {
    state: RefCell<State>,
}

#[derive(Default)]
struct State {
    /// For the sweep under way, the fingerprint of the listed files that end at or before
    /// each transaction a file ends at; `None` from a file that could not be read on. Empty
    /// between sweeps, when nothing is reused.
    prefixes: BTreeMap<Txid, Option<[u8; 32]>>,
    /// Answers the sweep under way asked for.
    asked: HashMap<Key, Answer>,
    /// Answers the sweep before asked for.
    before: HashMap<Key, Answer>,
    /// Each commit's image digest: a commit's image never changes.
    images: HashMap<CommitId, Digest>,
    /// The replica's listing for the sweep under way, which nothing writes to: every restore of
    /// the sweep lists from it instead of reading the replica's keys again.
    frozen: Option<Rc<[FrozenLevel]>>,
    /// Restores run, and answers reused.
    ran: u64,
    reused: u64,
    /// Files those restores applied, and the oracle's chains restored alone ([`Restores::applied`]).
    files: u64,
}

impl std::fmt::Debug for Restores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ran, reused) = self.counts();
        f.debug_struct("Restores")
            .field("ran", &ran)
            .field("reused", &reused)
            .finish_non_exhaustive()
    }
}

impl Restores {
    /// A sweep begins: it lists `remote` once, as a restore does, fingerprints the listing,
    /// and may reuse what the sweep before asked for.
    pub fn begin(&self, remote: &Bucket) {
        let mut state = self.state.borrow_mut();
        state.before = std::mem::take(&mut state.asked);
        state.prefixes.clear();
        state.frozen = None;
        // A listing that fails reuses nothing: every restore runs and meets the failure itself.
        let Ok(listed) = block_on(Inventory::load(remote)) else {
            return;
        };
        state.frozen = remote.freeze().map(Rc::from);
        let mut files: Vec<_> = listed.files().iter().collect();
        files.sort_by_key(|file| (file.key.range().max(), file.key));
        let landed = remote.landed();
        let mut hash = Some(Sha256::new());
        for file in files {
            if let Some(hash) = hash.as_mut() {
                hash.update([file.key.level().get()]);
                hash.update(file.key.range().min().get().to_be_bytes());
                hash.update(file.key.range().max().get().to_be_bytes());
                hash.update(file.size.to_be_bytes());
            }
            hash = hash.zip(landed(&file.key)).map(|(mut hash, content)| {
                hash.update(content.to_be_bytes());
                hash
            });
            let prefix = hash.clone().map(|hash| hash.finalize().into());
            state.prefixes.insert(file.key.range().max(), prefix);
        }
    }

    /// The sweep ended: the store may change from now on.
    pub fn end(&self) {
        let mut state = self.state.borrow_mut();
        state.prefixes.clear();
        state.frozen = None;
    }

    /// Restores `target` from `remote`, or gives the answer a restore of the same chain over
    /// the same bytes gave.
    ///
    /// # Errors
    /// The restore's own error, untouched, inside; a bug fault for a restore that returned
    /// without publishing.
    pub fn restore(
        &self,
        remote: &Bucket,
        target: RestoreTarget,
    ) -> Result<Result<Built, Refused>, Violation> {
        let key = match target {
            RestoreTarget::Txid(txid) => self.key(txid),
            RestoreTarget::Latest | RestoreTarget::AsOf(_) => None,
        };
        if let Some(key) = key
            && let Some(answer) = self.reuse(key)
        {
            return Ok(match answer {
                Answer::Built(built) => Ok(built),
                Answer::Unusable { key, why, seam } => Err(Refused::Unusable { key, why, seam }),
            });
        }
        let frozen = self.state.borrow().frozen.clone();
        let done = match &frozen {
            Some(levels) => run(&Frozen::new(remote, levels), target)?,
            None => run(remote, target)?,
        };
        if let Ok((built, _)) = &done {
            self.applied(built.files);
        }
        let mut state = self.state.borrow_mut();
        state.ran = state.ran.saturating_add(1);
        let answer = match done {
            Ok((built, _)) => Answer::Built(built),
            Err(RestoreError::NoPlan(no)) => return Ok(Err(Refused::NoPlan(no))),
            Err(RestoreError::File { key, fault }) => Answer::Unusable {
                key,
                seam: if let FileFault::WalSeam(lsr_core::WalSeam { previous, .. })
                | FileFault::PageSizeChanged { previous, .. } = &fault
                {
                    Some(*previous)
                } else {
                    None
                },
                why: RestoreError::File { key, fault }.to_string(),
            },
            Err(err) => return Ok(Err(Refused::Other(err))),
        };
        if let Some(key) = key {
            state.asked.insert(key, answer.clone());
        }
        Ok(match answer {
            Answer::Built(built) => Ok(built),
            Answer::Unusable { key, why, seam } => Err(Refused::Unusable { key, why, seam }),
        })
    }

    /// Counts `files` applied by a restore run outside [`Self::restore`].
    pub fn applied(&self, files: usize) {
        let mut state = self.state.borrow_mut();
        let files = u64::try_from(files).unwrap_or(u64::MAX);
        state.files = state.files.saturating_add(files);
    }

    /// The files applied so far by every restore run: what the judges' work grows with, and the
    /// same in every run of a seed.
    #[must_use]
    pub fn files(&self) -> u64 {
        self.state.borrow().files
    }

    /// The digest of `commit`'s image.
    pub fn image(&self, commit: &CommitRec) -> Digest {
        *self
            .state
            .borrow_mut()
            .images
            .entry(commit.id)
            .or_insert_with(|| crate::history::image_digest(&commit.image))
    }

    /// Adds the restores run and the answers reused to `reach`.
    pub fn tally(&self, reach: &mut crate::reach::Reach) {
        let (ran, reused) = self.counts();
        reach.add("restores.ran", ran);
        reach.add("restores.reused", reused);
        reach.add("restores.files", self.files());
    }

    /// Restores run, and answers reused.
    #[must_use]
    pub fn counts(&self) -> (u64, u64) {
        let state = self.state.borrow();
        (state.ran, state.reused)
    }

    fn reuse(&self, key: Key) -> Option<Answer> {
        let mut state = self.state.borrow_mut();
        let answer = match state.asked.get(&key) {
            Some(answer) => answer.clone(),
            None => {
                let answer = state.before.remove(&key)?;
                state.asked.insert(key, answer.clone());
                answer
            }
        };
        state.reused = state.reused.saturating_add(1);
        Some(answer)
    }

    /// The fingerprint of the files listed at the sweep's start that end at or before `txid`:
    /// `None` between sweeps, before the first file ends, or past a file that could not be read.
    fn key(&self, txid: Txid) -> Option<Key> {
        let state = self.state.borrow();
        let (_, prefix) = state.prefixes.range(..=txid).next_back()?;
        prefix.map(|prefix| (txid, prefix))
    }
}

/// Restores `target` from `remote`, taking the earlier state when an instant falls inside a
/// file, and digests what it built.
///
/// # Errors
/// The restore's own error, untouched, inside; a bug fault for a restore that returned without
/// publishing.
pub fn run<S: ObjectStore>(
    store: &S,
    target: RestoreTarget,
) -> Result<Result<(Built, Database), RestoreError>, Violation> {
    let sink = MemSink::new();
    let options = RestoreOptions {
        as_of_inside: AsOfInside::TakeEarlier,
    };
    let done = match block_on(restore_with(store, target, options, sink.clone())) {
        Ok(done) => done,
        Err(err) => return Ok(Err(err)),
    };
    let db = sink
        .published()
        .ok_or_else(|| bug_fault("restore returned without publishing"))?;
    let built = Built {
        digest: crate::history::database_digest(&db),
        reached: done.reached(),
        inside: done.inside_file(),
        files: done.files(),
    };
    Ok(Ok((built, db)))
}

#[cfg(test)]
mod tests;
