//! An exhaustive model of who owns a replica object: every short history of stages, puts and
//! their answers (lost or landing late), listings, level-1 merges, retention, restarts with and
//! without the staging directory, a lost meta directory, another writer's puts and replacements,
//! and a staged copy put back with other bytes.
//!
//! Every object carries its content (who wrote it, which version), so the laws are judged on
//! the version the engine read, never on an id. The engine's ownership decisions go through one
//! [`Decide`] implementation; the world is kept apart. Three laws are judged after every step:
//! - **foreign taken as own:** content another writer put is never confirmed, built on by a boot,
//!   read as a merge input, or cited as retention's cover, whatever an id range says;
//! - **witness before visibility:** while the meta directory is kept, no object this engine
//!   publishes becomes visible on the replica unless a durable witness for exactly that version
//!   exists at that moment;
//! - **fair drain:** from every state reached with no other writer and the meta directory intact,
//!   a fair schedule (late puts land, puts are answered, listings, merges, compactions and
//!   snapshots run) drains every staged file, covers every confirmed id and takes any snapshot
//!   owed, without a stop for another writer. Another writer's object at the key a merge output
//!   takes does not count as another writer here: the engine never reads it as its own and
//!   never stops for it, so it must not wait on it either.
//!
//! The record the model keeps is two records: the one in memory, and the image its last durable
//! write left in the meta directory. A crash goes back to the image, so an acknowledgment the
//! engine took in memory and never wrote again is lost across a restart.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use lsr_ltx::{FileChecksum, Timestamp, Txid, TxidRange};

use crate::layout::{FileKey, Level};
use crate::witness_record::{Durable, Full, Record, Unproven, Verified, Version};
use std::fmt::Debug;
use std::hash::Hash;

/// Level-0 ids run 1 to this.
const MAX_ID: u64 = 3;

/// Events per history.
const DEPTH: usize = 9;

/// Steps a fair drain may take before it is judged stuck.
const DRAIN_STEPS: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum Writer {
    Own,
    Other,
}

/// What an object holds: who wrote it and which version. Versions are unique across writers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct Content {
    pub(super) writer: Writer,
    pub(super) version: u8,
}

/// A level-0 file of one id, or a cover of ids `min..=max` at level 1 or 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct Key {
    pub(super) level: u8,
    pub(super) min: u64,
    pub(super) max: u64,
}

impl Key {
    const fn zero(id: u64) -> Self {
        Self {
            level: 0,
            min: id,
            max: id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Law {
    /// Another writer's content, or a put of the engine's that landed after its witness aged
    /// out and that no durable local copy vouches for (the record witnessing it again, or its
    /// staged file), consumed as the engine's own.
    ForeignTakenAsOwn(Key, Content),
    /// An object of the engine's became visible with no durable witness of that version. A put
    /// that lands after its witness aged out is the one exception: the age bound is a guess, and
    /// what it costs when wrong is an object nothing may take as the engine's own.
    PublishedUnwitnessed(Key, Content),
    /// An own object visible again after its witness was freed outlived every cover the record
    /// pins over it.
    GhostUncovered(Key, Content),
    /// A boot judged an own object visible again after its witness was freed: the file at the
    /// replica's newest id must always be one the record can prove or another writer's, so the
    /// level-0 file a boot reads before a cover ending at the same id (`upload::listed_tail`) can
    /// never send it to page equality or a stop.
    GhostJudged(Key, Content),
    /// An own object a restore may read does not hold this database's history.
    RestoreUnsound(Key, Content),
    /// A stop for another writer in a history with no other writer and the meta directory kept,
    /// unless a put landed after its witness aged out: that stop is what a wrong age bound costs.
    FalseStop,
    /// A fair schedule did not drain.
    NoFairDrain,
}

/// The engine's answer about one object it read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Own,
    Other,
    /// Nothing local vouches either way.
    Unknown,
}

/// The engine's ownership decisions, as the code under test makes them.
pub(super) trait Decide: Clone + Eq + Hash + Debug {
    /// A new meta directory.
    fn fresh() -> Self;
    /// The process died: what lived only in memory is gone.
    fn crashed(&mut self);
    /// A boot begins with `staged` the newest staged id left and `tip` the replica's newest
    /// level-0 id.
    fn booting(&mut self, staged: u64, tip: u64);
    /// Before a put of `content` under `key` can be sent: whether it may go now.
    fn before_publish(&mut self, key: Key, content: Content) -> bool;
    /// A put streams the staged copy of what the encoder made: the content it puts, or `None` when
    /// the read finds the two differ and cuts the put off.
    fn streamed(&self, made: Content, staged: Content) -> Option<Content>;
    /// Whether a durable witness of exactly this version exists now.
    fn witnessed(&self, key: Key, content: Content) -> bool;
    /// The store answered the put of `content` under `key`.
    fn acknowledged(&mut self, key: Key, content: Content);
    /// Who wrote `read`, the object under `key`, given the staged copy there.
    fn owner(&mut self, key: Key, read: Content, staged: Option<Content>) -> Verdict;
    /// A merge input under `key`: the content it merges, or `None` when the merge must not run.
    fn merge_input(
        &mut self,
        key: Key,
        staged: Option<Content>,
        replica: Content,
    ) -> Option<Content>;
    /// Whether retention may delete `key`, which a cover on the replica holds.
    fn may_retain(&self, key: Key) -> bool;
    /// The id above which the next file is staged, given the newest id of this database's history.
    fn reserved(&self, history: u64) -> u64;
    /// Which of the files at the replica's newest id a boot judges.
    fn boot_tail(&self, at_end: &[Key]) -> Option<Key>;
    /// Whether the record pins exactly this cover.
    fn pins(&self, cover: Key, content: Content) -> bool;
    /// The store refused the create-only put of `content` under `key`: that request published
    /// nothing.
    fn refused(&mut self, _key: Key, _content: Content) {}
    /// The store answered that the put of `content` under `key` failed, and nothing of it stays.
    fn rejected(&mut self, _key: Key, _content: Content) {}
    /// A put got no answer that settles it (a timeout, a lost connection, a 5xx): it may land
    /// later, or never.
    fn unanswered(&mut self, _key: Key, _content: Content) {}
    /// The abort of the output put of `content` under `key` was answered: it never lands.
    fn aborted(&mut self, _key: Key, _content: Content) {}
    /// The engine's clock passed the age bound for every put heard unanswered so far. Nothing is
    /// cleared by it: only a listing made after it, that finds the key absent, clears a witness.
    fn aged(&mut self) {}
    /// A listing of `replica`: the whole verified reads it makes of keys present under an
    /// unsettled witness, each with its verdict. It clears the witnesses the age bound let go
    /// where the key is absent.
    fn listed(&mut self, _replica: &BTreeMap<Key, Content>) -> Vec<(Key, Content, Verdict)> {
        Vec::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Answer {
    Ok,
    Lost,
    Late,
}

/// How the store answers a snapshot's put.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Snap {
    Ok,
    /// The store answered that the commit failed, and nothing of it stays under the key: the
    /// attempt is over, and the snapshot is owed again, with other bytes.
    Rejected,
    /// No answer (a timeout): the put may land later, and the snapshot is owed again.
    Late,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Event {
    Stage,
    Send(Answer),
    Land,
    List,
    /// A level-1 merge, its put answered, lost after landing, or landing late.
    Merge(Answer),
    /// A level-2 compaction of every cover.
    Compact,
    /// A snapshot of the local database at the confirmed id, under the one key for that id.
    /// Snapshots replace what their key holds.
    Snapshot(Snap),
    /// A put whose answer never came never lands either: nothing tells the engine so.
    Dropped,
    /// The store answered the abort of the oldest output put that may still land (a multipart
    /// upload): it never lands.
    Abort,
    /// The engine's clock passes the bound past which an output put with no answer is taken
    /// as never landing. A put may still land after it: the bound is a guess.
    Age,
    /// A level-1 merge planned from a listing, whose output key another writer takes before the
    /// put: the create-only put is refused, and the other writer's object stays.
    MergeTaken,
    Retain,
    OtherPut,
    OtherReplace(u64),
    StageReplace(u64),
    Crash {
        lose_staging: bool,
    },
    MetaLost,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct World<D> {
    replica: BTreeMap<Key, Content>,
    late: Vec<(Key, Content)>,
    staging: BTreeMap<u64, Content>,
    /// The content this database committed at each id: its own history. An id a later file
    /// skipped is no restore point and has none.
    history: BTreeMap<u64, Content>,
    /// Covers built only from inputs that held this database's history.
    sound: BTreeSet<Content>,
    /// Own versions that once became visible with a witness.
    landed: BTreeSet<(Key, Content)>,
    /// Own objects that became visible again after their witness was freed.
    ghosts: BTreeSet<(Key, Content)>,
    /// Puts in flight when the engine's clock last passed the age bound, since the last restart:
    /// the only ones whose witness a listing may clear while they can still land.
    timed_out: BTreeSet<(Key, Content)>,
    /// Puts in flight whose witness was cleared after the age bound passed for them.
    aged: BTreeSet<(Key, Content)>,
    /// Aged puts that landed with no witness: own bytes the engine must judge another writer's.
    strays: BTreeSet<(Key, Content)>,
    versions: u8,
    /// The newest level-0 id the engine took as its position.
    confirmed: u64,
    decide: D,
    refused: bool,
    own_only: bool,
    meta_intact: bool,
    /// A snapshot was rejected and is due again.
    snapshot_owed: bool,
}

impl<D: Decide> World<D> {
    pub(super) fn new() -> Self {
        Self {
            replica: BTreeMap::new(),
            late: Vec::new(),
            staging: BTreeMap::new(),
            history: BTreeMap::new(),
            sound: BTreeSet::new(),
            landed: BTreeSet::new(),
            ghosts: BTreeSet::new(),
            timed_out: BTreeSet::new(),
            aged: BTreeSet::new(),
            strays: BTreeSet::new(),
            versions: 0,
            confirmed: 0,
            decide: D::fresh(),
            refused: false,
            own_only: true,
            meta_intact: true,
            snapshot_owed: false,
        }
    }

    fn content(&mut self, writer: Writer) -> Content {
        self.versions = self.versions.saturating_add(1);
        Content {
            writer,
            version: self.versions,
        }
    }

    fn newest_level_zero(&self) -> Option<(Key, Content)> {
        self.replica
            .iter()
            .filter(|(key, _)| key.level == 0)
            .max_by_key(|(key, _)| key.max)
            .map(|(key, content)| (*key, *content))
    }

    /// The newest id any cover on the replica reaches.
    fn covered_through(&self) -> u64 {
        self.replica
            .keys()
            .filter(|key| key.level > 0)
            .map(|key| key.max)
            .max()
            .unwrap_or(0)
    }

    fn consumed(&self, key: Key, content: Content) -> Result<(), Law> {
        // A stray is the engine's own again while a durable local copy of exactly that version
        // vouches for it: the record witnessing it anew (a retry of the same bytes), or the staged
        // file it was put from.
        let staged = key.level == 0 && self.staging.get(&key.max) == Some(&content);
        let stray = self.strays.contains(&(key, content))
            && !staged
            && !self.decide.witnessed(key, content);
        match content.writer {
            Writer::Own if !stray => Ok(()),
            Writer::Own | Writer::Other => Err(Law::ForeignTakenAsOwn(key, content)),
        }
    }

    /// Whether `content` under `key` holds this database's history.
    fn holds_history(&self, key: Key, content: Content) -> bool {
        match key.level {
            0 => self.history.get(&key.max) == Some(&content),
            _ => self.sound.contains(&content),
        }
    }

    /// A cover on the replica above `key`'s level, holding its range, that the record pins.
    fn pinned_cover(&self, key: Key) -> bool {
        self.replica.iter().any(|(cover, content)| {
            cover.level > key.level
                && cover.min <= key.min
                && cover.max >= key.max
                && self.decide.pins(*cover, *content)
        })
    }

    /// An object becomes visible. With no witness of its version, it may only be an earlier put
    /// of bytes once landed with a witness, still this database's history at its key, under a
    /// cover the record pins.
    fn visible(&mut self, key: Key, content: Content) -> Result<(), Law> {
        // A lost meta directory takes every witness with it: what an earlier process may still
        // land is unwitnessed by design, and the next boot cannot prove it its own.
        if self.meta_intact {
            if self.decide.witnessed(key, content) {
                self.landed.insert((key, content));
            } else if self.aged.contains(&(key, content)) {
                self.strays.insert((key, content));
            } else if self.landed.contains(&(key, content))
                && self.holds_history(key, content)
                && self.pinned_cover(key)
            {
                self.ghosts.insert((key, content));
            } else {
                return Err(Law::PublishedUnwitnessed(key, content));
            }
        }
        self.replica.insert(key, content);
        Ok(())
    }

    /// The replica's state at `tip` is this database's: every object at or below it holds its
    /// history.
    fn equal_through(&self, tip: u64) -> bool {
        self.replica
            .iter()
            .all(|(key, content)| key.min > tip || self.holds_history(*key, *content))
    }

    fn stop(&mut self) {
        self.refused = true;
    }

    /// A boot: lists the replica and judges the file at its newest id.
    fn boot(&mut self) -> Result<(), Law> {
        let staged = self.staging.keys().max().copied().unwrap_or(0);
        let end = self.replica.keys().map(|key| key.max).max().unwrap_or(0);
        let at_end: Vec<Key> = self
            .replica
            .keys()
            .filter(|key| key.max == end)
            .copied()
            .collect();
        self.decide.booting(staged, end);
        self.confirmed = 0;
        let Some(key) = self.decide.boot_tail(&at_end) else {
            return Ok(());
        };
        let Some(&read) = self.replica.get(&key) else {
            return Ok(());
        };
        let staged = self
            .staging
            .get(&key.max)
            .copied()
            .filter(|_| key.level == 0);
        if self.meta_intact && self.ghosts.contains(&(key, read)) {
            return Err(Law::GhostJudged(key, read));
        }
        match self.decide.owner(key, read, staged) {
            Verdict::Own => {
                self.consumed(key, read)?;
                self.confirmed = key.max;
            }
            Verdict::Other => self.stop(),
            // Page equality only lets the boot snapshot above the tip: nothing is taken as own.
            Verdict::Unknown if self.equal_through(key.max) => {
                self.confirmed = key.max;
                self.staging.retain(|id, _| *id > key.max);
            }
            Verdict::Unknown => self.stop(),
        }
        Ok(())
    }

    fn stage(&mut self) -> Option<Result<(), Law>> {
        let staged = self.staging.keys().max().copied().unwrap_or(0);
        let history = self.history.keys().max().copied().unwrap_or(0);
        let next = staged
            .max(self.confirmed)
            .max(self.decide.reserved(history))
            .saturating_add(1);
        if next > MAX_ID {
            return None;
        }
        // Ids the next file skips were never on the replica as this database's: no restore points.
        let skipped: Vec<u64> = self
            .history
            .keys()
            .filter(|id| **id > self.confirmed && **id < next)
            .filter(|id| !self.staging.contains_key(id))
            .filter(|id| !self.replica.contains_key(&Key::zero(**id)))
            .copied()
            .collect();
        for id in skipped {
            self.history.remove(&id);
        }
        let content = self.content(Writer::Own);
        self.staging.insert(next, content);
        self.history.insert(next, content);
        Some(Ok(()))
    }

    /// Takes one event; `None` when it cannot happen here.
    fn step(&mut self, event: Event) -> Option<Result<(), Law>> {
        if self.refused {
            return None;
        }
        // Late puts with a witness now: one whose witness goes before it lands lands unwitnessed.
        let witnessed: Vec<(Key, Content)> = self
            .late
            .iter()
            .filter(|(key, content)| self.decide.witnessed(*key, *content))
            .copied()
            .collect();
        let judged = match event {
            Event::Stage => self.stage()?,
            Event::Send(answer) => self.send(answer)?,
            Event::Land => {
                let (key, content) = *self.late.first()?;
                self.late.remove(0);
                // Puts are create-only, but for snapshots: a late one over a taken key is refused.
                if key.level != 9 && self.replica.contains_key(&key) {
                    return Some(Ok(()));
                }
                self.visible(key, content)
            }
            Event::List => self.list()?,
            Event::Merge(answer) => self.merge_as(answer, false)?,
            Event::Compact => self.compact()?,
            Event::Snapshot(answer) => self.snapshot(answer)?,
            Event::Dropped => {
                self.late.first()?;
                self.late.remove(0);
                Ok(())
            }
            Event::Abort => {
                let at = self.late.iter().position(|(key, _)| key.level > 0)?;
                let (key, content) = self.late.remove(at);
                self.decide.aborted(key, content);
                Ok(())
            }
            Event::Age => {
                let before = self.decide.clone();
                self.decide.aged();
                if self.decide == before {
                    return None;
                }
                self.timed_out.extend(self.late.iter());
                Ok(())
            }
            Event::MergeTaken => self.merge_as(Answer::Ok, true)?,
            Event::Retain => {
                let gone: Vec<Key> = self
                    .replica
                    .keys()
                    .filter(|key| key.level < 2)
                    .filter(|key| {
                        self.replica.keys().any(|cover| {
                            cover.level > key.level && cover.min <= key.min && cover.max >= key.max
                        })
                    })
                    .filter(|key| self.decide.may_retain(**key))
                    .copied()
                    .collect();
                if gone.is_empty() {
                    return None;
                }
                for key in gone {
                    self.replica.remove(&key);
                }
                Ok(())
            }
            Event::OtherPut => {
                let next = self
                    .replica
                    .keys()
                    .map(|key| key.max)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1);
                if next > MAX_ID {
                    return None;
                }
                let content = self.content(Writer::Other);
                self.replica.insert(Key::zero(next), content);
                self.own_only = false;
                Ok(())
            }
            Event::OtherReplace(id) => {
                let key = Key::zero(id);
                self.replica.get(&key)?;
                let content = self.content(Writer::Other);
                self.replica.insert(key, content);
                self.own_only = false;
                Ok(())
            }
            Event::StageReplace(id) => {
                self.staging.get(&id)?;
                let content = self.content(Writer::Other);
                self.staging.insert(id, content);
                self.own_only = false;
                Ok(())
            }
            Event::Crash { lose_staging } => {
                if lose_staging && self.staging.is_empty() {
                    return None;
                }
                if lose_staging {
                    self.staging.clear();
                }
                // A load restamps every unsettled witness: the bound must pass again.
                self.timed_out.clear();
                self.decide.crashed();
                self.boot()
            }
            Event::MetaLost => {
                self.staging.clear();
                self.decide = D::fresh();
                self.meta_intact = false;
                self.boot()
            }
        };
        for (key, content) in witnessed {
            if self.late.contains(&(key, content))
                && !self.decide.witnessed(key, content)
                && self.timed_out.contains(&(key, content))
            {
                self.aged.insert((key, content));
            }
        }
        Some(judged)
    }

    fn send(&mut self, answer: Answer) -> Option<Result<(), Law>> {
        let (&id, &content) = self
            .staging
            .range(self.confirmed.saturating_add(1)..)
            .next()?;
        let key = Key::zero(id);
        let made = *self.history.get(&id)?;
        if !self.decide.before_publish(key, made) {
            return None;
        }
        let Some(content) = self.decide.streamed(made, content) else {
            // The staged bytes are not what the encoder made: the put is cut off at the end of
            // the read, and the file is staged again from the WAL.
            self.staging.insert(id, made);
            return Some(Ok(()));
        };
        if let Some(&held) = self.replica.get(&key) {
            // Create-only: the key is taken, and the refused put is judged by reading it back.
            return Some(match self.decide.owner(key, held, Some(content)) {
                Verdict::Own => self.consumed(key, held).map(|()| self.confirmed = id),
                Verdict::Other | Verdict::Unknown => {
                    self.stop();
                    Ok(())
                }
            });
        }
        Some(self.put(key, content, answer).map(|answered| {
            if answered {
                self.confirmed = id;
            }
        }))
    }

    /// Puts `content` under the free `key`; whether the store answered it.
    fn put(&mut self, key: Key, content: Content, answer: Answer) -> Result<bool, Law> {
        match answer {
            Answer::Ok => {
                self.visible(key, content)?;
                self.decide.acknowledged(key, content);
                Ok(true)
            }
            Answer::Lost => {
                self.visible(key, content)?;
                self.decide.unanswered(key, content);
                Ok(false)
            }
            Answer::Late => {
                if !self.late.iter().any(|(late, _)| *late == key) {
                    self.late.push((key, content));
                }
                self.decide.unanswered(key, content);
                Ok(false)
            }
        }
    }

    fn list(&mut self) -> Option<Result<(), Law>> {
        let before = self.decide.clone();
        for (key, read, verdict) in self.decide.listed(&self.replica) {
            match verdict {
                Verdict::Own => {
                    if let Err(law) = self.consumed(key, read) {
                        return Some(Err(law));
                    }
                }
                Verdict::Other | Verdict::Unknown => {
                    self.stop();
                    return Some(Ok(()));
                }
            }
        }
        let settled = self.decide != before;
        let Some((key, read)) = self
            .newest_level_zero()
            .filter(|(key, _)| key.max > self.confirmed)
        else {
            return settled.then_some(Ok(()));
        };
        Some(
            match self
                .decide
                .owner(key, read, self.staging.get(&key.max).copied())
            {
                Verdict::Own => self.consumed(key, read).map(|()| self.confirmed = key.max),
                Verdict::Other | Verdict::Unknown => {
                    self.stop();
                    Ok(())
                }
            },
        )
    }

    /// Reads each input of a merge; `None` inside when nothing proves one and the output is a
    /// snapshot of the local database instead (it reads no replica object and is sound).
    fn inputs(&mut self, keys: &[Key]) -> Result<Option<Vec<(Key, Content)>>, Law> {
        let mut inputs = Vec::new();
        for key in keys {
            let Some(&replica) = self.replica.get(key) else {
                return Ok(None);
            };
            let staged = self
                .staging
                .get(&key.max)
                .copied()
                .filter(|_| key.level == 0);
            let Some(read) = self.decide.merge_input(*key, staged, replica) else {
                return Ok(None);
            };
            self.consumed(*key, read)?;
            inputs.push((*key, read));
        }
        Ok(Some(inputs))
    }

    /// Publishes a cover; sound when every input held this database's history.
    fn cover(
        &mut self,
        cover: Key,
        inputs: Option<Vec<(Key, Content)>>,
        answer: Answer,
    ) -> Option<Result<(), Law>> {
        let taken = self.replica.get(&cover).copied();
        if taken.is_some_and(|held| cover.level != 1 || held.writer == Writer::Own) {
            return None;
        }
        let content = self.content(Writer::Own);
        if !self.decide.before_publish(cover, content) {
            return None;
        }
        if taken.is_some() {
            // Create-only: another writer's object holds the key, and the put is refused.
            self.decide.refused(cover, content);
            return Some(Ok(()));
        }
        let sound = inputs.is_none_or(|inputs| {
            inputs
                .iter()
                .all(|(key, read)| self.holds_history(*key, *read))
        });
        if sound {
            self.sound.insert(content);
        }
        Some(self.put(cover, content, answer).map(|_| ()))
    }

    /// Merges the level-0 files above every cover through the confirmed id into one level-1
    /// cover of just those ids. As the engine's maintenance, it runs only once every staged file
    /// is published.
    fn merge_as(&mut self, answer: Answer, taken: bool) -> Option<Result<(), Law>> {
        if self.staging.keys().any(|id| *id > self.confirmed) {
            return None;
        }
        let from = self.covered_through().saturating_add(1);
        if from > self.confirmed {
            return None;
        }
        let keys: Vec<Key> = (from..=self.confirmed)
            .filter(|id| self.history.contains_key(id))
            .map(Key::zero)
            .collect();
        let inputs = match self.inputs(&keys) {
            Ok(inputs) => inputs,
            Err(law) => return Some(Err(law)),
        };
        let cover = Key {
            level: 1,
            min: from,
            max: self.confirmed,
        };
        if taken {
            let content = self.content(Writer::Other);
            self.replica.insert(cover, content);
        }
        self.cover(cover, inputs, answer)
    }

    /// A snapshot at the confirmed id: due when none was taken yet or a rejected one is owed.
    fn snapshot(&mut self, answer: Snap) -> Option<Result<(), Law>> {
        if self.confirmed == 0
            || (!self.snapshot_owed && self.replica.keys().any(|key| key.level == 9))
            || self.staging.keys().any(|id| *id > self.confirmed)
        {
            return None;
        }
        let key = Key {
            level: 9,
            min: 1,
            max: self.confirmed,
        };
        let content = self.content(Writer::Own);
        if !self.decide.before_publish(key, content) {
            return None;
        }
        self.sound.insert(content);
        match answer {
            Snap::Rejected => {
                self.decide.rejected(key, content);
                self.snapshot_owed = true;
                Some(Ok(()))
            }
            Snap::Late => {
                self.snapshot_owed = true;
                Some(self.put(key, content, Answer::Late).map(|_| ()))
            }
            Snap::Ok => {
                self.snapshot_owed = false;
                Some(self.put(key, content, Answer::Ok).map(|_| ()))
            }
        }
    }

    /// Merges every level-1 cover, with the level-2 one before them, into one level-2 cover
    /// from id 1: it replaces the covers it holds.
    fn compact(&mut self) -> Option<Result<(), Law>> {
        let keys: Vec<Key> = self
            .replica
            .keys()
            .filter(|key| key.level > 0)
            .copied()
            .collect();
        let max = keys
            .iter()
            .filter(|key| key.level == 1)
            .map(|key| key.max)
            .max()?;
        let inputs = match self.inputs(&keys) {
            Ok(inputs) => inputs,
            Err(law) => return Some(Err(law)),
        };
        let cover = Key {
            level: 2,
            min: 1,
            max,
        };
        self.cover(cover, inputs, Answer::Ok)
    }

    fn events(&self) -> Vec<Event> {
        let mut events = vec![
            Event::Stage,
            Event::Send(Answer::Ok),
            Event::Send(Answer::Lost),
            Event::Send(Answer::Late),
            Event::Land,
            Event::List,
            Event::Merge(Answer::Ok),
            Event::Merge(Answer::Lost),
            Event::Merge(Answer::Late),
            Event::Compact,
            Event::Snapshot(Snap::Ok),
            Event::Snapshot(Snap::Rejected),
            Event::Snapshot(Snap::Late),
            Event::Dropped,
            Event::Abort,
            Event::Age,
            Event::MergeTaken,
            Event::Retain,
            Event::OtherPut,
            Event::Crash {
                lose_staging: false,
            },
            Event::Crash { lose_staging: true },
            Event::MetaLost,
        ];
        events.extend((1..=MAX_ID).map(Event::OtherReplace));
        events.extend((1..=MAX_ID).map(Event::StageReplace));
        events
    }

    /// A stop in a history with no other writer: false, unless a put landed after its witness
    /// aged out.
    fn false_stop(&self) -> Result<(), Law> {
        if self.strays.is_empty() {
            return Err(Law::FalseStop);
        }
        Ok(())
    }

    /// Whether every staged file is published and confirmed and no put may still land.
    fn drained(&self) -> bool {
        self.late.is_empty()
            && self.staging.keys().all(|id| *id <= self.confirmed)
            && self.covered_through() >= self.confirmed
            && !self.snapshot_owed
    }

    /// Runs the fair schedule from here: the first of these that can happen, each step.
    fn fair_drain(&self) -> Result<(), Law> {
        let mut world = self.clone();
        let order = [
            Event::Land,
            Event::Send(Answer::Ok),
            Event::List,
            Event::Merge(Answer::Ok),
            Event::Compact,
            Event::Snapshot(Snap::Ok),
            Event::Age,
        ];
        for _ in 0..DRAIN_STEPS {
            if world.refused {
                return world.false_stop();
            }
            if world.drained() {
                return Ok(());
            }
            let mut moved = false;
            for event in order {
                let mut next = world.clone();
                if let Some(judged) = next.step(event) {
                    // A safety law broken on the way is the exploration's to report, with its
                    // own history; the drain judges only progress.
                    if judged.is_err() {
                        return Ok(());
                    }
                    if next != world {
                        world = next;
                        moved = true;
                        break;
                    }
                }
            }
            if !moved {
                return Err(Law::NoFairDrain);
            }
        }
        Err(Law::NoFairDrain)
    }

    /// The laws judged after a step, beyond the ones a step judges itself.
    fn judge(&mut self) -> Result<(), Law> {
        self.ghosts
            .retain(|(key, content)| self.replica.get(key) == Some(content));
        if !self.meta_intact {
            return Ok(());
        }
        if let Some((key, content)) = self.ghosts.iter().find(|(key, _)| !self.pinned_cover(*key)) {
            return Err(Law::GhostUncovered(*key, *content));
        }
        // Any own object a restore to an exact id or to the latest may read holds this
        // database's history (an id a later file skipped promises nothing).
        if let Some((key, content)) = self.replica.iter().find(|(key, content)| {
            content.writer == Writer::Own
                && !self.holds_history(**key, **content)
                && (key.level > 0 || self.history.contains_key(&key.max))
        }) {
            return Err(Law::RestoreUnsound(*key, *content));
        }
        if self.own_only {
            if self.refused {
                return self.false_stop();
            }
            return self.fair_drain();
        }
        Ok(())
    }
}

/// What an exploration reached.
#[derive(Debug)]
pub(super) struct Explored {
    pub(super) histories: u64,
    pub(super) states: usize,
    /// The first law broken, with its history, if any.
    pub(super) broken: Broken,
}

/// Takes every history of up to `depth` events from `start`, judging the laws after each step,
/// and stops at the first that breaks one (the shortest, as the search goes breadth first).
/// `keep` filters which laws count, for finding each law's own shortest history.
pub(super) fn explore<D: Decide>(
    start: World<D>,
    depth: usize,
    keep: fn(&str) -> bool,
) -> Explored {
    explore_only(start, depth, keep, |_| true)
}

/// [`explore`] over the events `only` lets through.
pub(super) fn explore_only<D: Decide>(
    start: World<D>,
    depth: usize,
    keep: fn(&str) -> bool,
    only: Only,
) -> Explored {
    let mut seen = HashSet::new();
    let mut frontier = vec![(start, Vec::new())];
    let mut explored = Explored {
        histories: 0,
        states: 0,
        broken: None,
    };
    for _ in 0..depth {
        let mut next = Vec::new();
        for (world, path) in frontier {
            for event in world.events().into_iter().filter(only) {
                let mut after = world.clone();
                let Some(judged) = after.step(event) else {
                    continue;
                };
                let mut path = path.clone();
                path.push(event);
                explored.histories = explored.histories.saturating_add(1);
                let fresh = seen.insert(after.clone());
                let judged = judged.and_then(|()| if fresh { after.judge() } else { Ok(()) });
                if let Err(law) = judged {
                    let name = format!("{law:?}");
                    if keep(&name) {
                        explored.broken = Some((name, path));
                        explored.states = seen.len();
                        return explored;
                    }
                    continue;
                }
                if fresh && !after.refused {
                    next.push((after, path));
                }
            }
        }
        frontier = next;
    }
    explored.states = seen.len();
    explored
}

/// The file a boot judges on origin/main (`upload::listed_tail`): the level-0 file at the
/// newest id when there is one, else the highest cover there.
fn level_zero_first(at_end: &[Key]) -> Option<Key> {
    at_end
        .iter()
        .min_by_key(|key| key.level)
        .copied()
        .filter(|key| key.level == 0)
        .or_else(|| at_end.iter().max_by_key(|key| key.level).copied())
}

/// Today's engine as the model sees it: ownership by id range. A takeover record kept across a
/// restart reaches the two ids a bridge takes over a replica with nothing staged
/// (`Actor::vouch_bridge`); an id at or below what this process staged, or the record reaches,
/// is taken as own when no staged copy differs from it; a staged copy with the same content is
/// own; a merge input is the staged copy when it equals the replica's, else the replica's,
/// unchecked; nothing is witnessed before a put.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Today {
    record: u64,
    staged: u64,
    /// The bridge's ids, recorded before the next file is staged over a replica with nothing
    /// staged.
    bridge: u64,
}

impl Decide for Today {
    fn streamed(&self, _: Content, staged: Content) -> Option<Content> {
        Some(staged)
    }

    fn fresh() -> Self {
        Self {
            record: 0,
            staged: 0,
            bridge: 0,
        }
    }

    fn crashed(&mut self) {
        self.staged = 0;
    }

    fn booting(&mut self, staged: u64, tip: u64) {
        self.staged = staged;
        self.bridge = if staged == 0 && tip > 0 {
            tip.saturating_add(2)
        } else {
            0
        };
    }

    fn before_publish(&mut self, key: Key, _: Content) -> bool {
        self.record = self.record.max(self.bridge);
        self.staged = self.staged.max(key.max);
        true
    }

    fn witnessed(&self, _: Key, _: Content) -> bool {
        false
    }

    fn acknowledged(&mut self, _: Key, _: Content) {}

    fn owner(&mut self, key: Key, read: Content, staged: Option<Content>) -> Verdict {
        // A staged copy that differs is a divergence: own only at ids a drop's or a bridge's
        // record reaches (`Actor::diverged`). With no staged copy, the listing takes as own any
        // id this process sent or the record reaches (`upload::own_bound`).
        match staged {
            Some(staged) if staged == read => Verdict::Own,
            Some(_) if key.max <= self.record => Verdict::Own,
            Some(_) => Verdict::Other,
            None if key.max <= self.staged.max(self.record) => Verdict::Own,
            None => Verdict::Unknown,
        }
    }

    fn merge_input(
        &mut self,
        _: Key,
        staged: Option<Content>,
        replica: Content,
    ) -> Option<Content> {
        Some(
            staged
                .filter(|staged| *staged == replica)
                .unwrap_or(replica),
        )
    }

    fn may_retain(&self, _: Key) -> bool {
        true
    }

    fn reserved(&self, history: u64) -> u64 {
        history
    }

    fn boot_tail(&self, at_end: &[Key]) -> Option<Key> {
        level_zero_first(at_end)
    }

    fn pins(&self, _: Key, _: Content) -> bool {
        false
    }
}

/// The witness record (`crate::witness_record`) of `SLOTS` versions, with the proofs it allows:
/// a put is sent only once its version is durable, the store's answer to it proves it, a read
/// matching a version the record holds proves it, and a merge reads a staged copy only when the
/// record or this process's answered puts prove that version. With nothing local proving a
/// boot's tip, page equality lets the boot snapshot above it. A put with no settling answer keeps
/// its witness, outside the output slot, until a listing reads its key back or, past the age
/// bound, finds it absent.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Witnessed<const SLOTS: usize> {
    record: Record,
    /// The record as its last durable write left it: what a crash comes back to.
    disk: Record,
    /// The newest level-0 id appended, kept with the record.
    appended: u64,
    durable: Vec<(Key, Durable)>,
    /// What this process's answered puts proved, held in memory until a crash.
    sent: Vec<Version>,
    /// The engine's clock: each `Event::Age` moves it one age bound on.
    now: Timestamp,
}

fn version(key: Key, content: Content) -> Version {
    let range = TxidRange::new(Txid::new(key.min).unwrap(), Txid::new(key.max).unwrap()).unwrap();
    let file = FileKey::new(Level::new(key.level).unwrap(), range);
    let other = u64::from(content.writer == Writer::Other);
    let sum = (1 << 63) | (u64::from(content.version) << 1) | other;
    Version::new(file, 100, FileChecksum::from_raw(sum).unwrap())
}

/// How long a put with no answer waits before a listing may clear its witness.
const AGE_BOUND: Duration = Duration::from_secs(1);

/// The model's key for a record's.
fn model_key(key: FileKey) -> Key {
    Key {
        level: key.level().get(),
        min: key.range().min().get(),
        max: key.range().max().get(),
    }
}

impl<const SLOTS: usize> Decide for Witnessed<SLOTS> {
    fn streamed(&self, made: Content, staged: Content) -> Option<Content> {
        (made == staged).then_some(made)
    }

    fn fresh() -> Self {
        let record = Record::new(SLOTS, 10, 1).unwrap();
        Self {
            disk: record.clone(),
            record,
            appended: 0,
            durable: Vec::new(),
            sent: Vec::new(),
            now: Timestamp::from_unix_millis(0),
        }
    }

    fn crashed(&mut self) {
        self.durable.clear();
        self.sent.clear();
        self.record = self.disk.clone();
        self.record.booted(self.now);
    }

    fn booting(&mut self, _: u64, _: u64) {}

    fn before_publish(&mut self, key: Key, content: Content) -> bool {
        let held = self.record.holds(version(key, content));
        match self.record.append(version(key, content)) {
            Ok(durable) => {
                // A version the record already held needs no write; any other is written with
                // everything the record holds in memory, proofs included.
                if !held {
                    self.disk = self.record.clone();
                }
                if key.level == 0 {
                    self.appended = self.appended.max(key.max);
                }
                self.durable.push((key, Durable::assumed(durable)));
                true
            }
            Err(Full) => false,
        }
    }

    fn witnessed(&self, key: Key, content: Content) -> bool {
        self.record.holds(version(key, content))
    }

    fn acknowledged(&mut self, key: Key, content: Content) {
        let wanted = version(key, content);
        let Some(at) = self
            .durable
            .iter()
            .position(|(held, durable)| *held == key && *durable == Durable::of(wanted))
        else {
            return;
        };
        let (_, durable) = self.durable.remove(at);
        let own = self.record.acknowledged(durable);
        self.sent.push(own.version());
        // An output's promotion is written at once.
        if key.level > 0 {
            self.disk = self.record.clone();
        }
    }

    fn refused(&mut self, key: Key, content: Content) {
        self.record.not_landed(Durable::of(version(key, content)));
        self.disk = self.record.clone();
    }

    fn rejected(&mut self, key: Key, content: Content) {
        self.record.not_landed(Durable::of(version(key, content)));
        self.disk = self.record.clone();
    }

    fn unanswered(&mut self, key: Key, content: Content) {
        self.record
            .unanswered(Durable::of(version(key, content)), self.now);
    }

    fn aborted(&mut self, key: Key, content: Content) {
        self.record.aborted(version(key, content));
    }

    fn aged(&mut self) {
        if self.record.waiting(self.now, AGE_BOUND) {
            self.now = self.now.saturating_add(AGE_BOUND);
        }
    }

    fn listed(&mut self, replica: &BTreeMap<Key, Content>) -> Vec<(Key, Content, Verdict)> {
        let mut reads = Vec::new();
        for file in self.record.unsettled_keys() {
            let key = model_key(file);
            let Some(&read) = replica.get(&key) else {
                self.record.absent(file, self.now, AGE_BOUND);
                continue;
            };
            let seen = Verified::decoded(version(key, read));
            let verdict = match self.record.read_back(seen, self.now, AGE_BOUND) {
                Ok(_) => Verdict::Own,
                Err(Unproven::Other | Unproven::Unwitnessed) => Verdict::Other,
            };
            reads.push((key, read, verdict));
        }
        reads
    }

    fn owner(&mut self, key: Key, read: Content, staged: Option<Content>) -> Verdict {
        match self.record.prove(Verified::decoded(version(key, read))) {
            Ok(_) => Verdict::Own,
            Err(Unproven::Other) => Verdict::Other,
            Err(Unproven::Unwitnessed) if staged == Some(read) => Verdict::Own,
            Err(Unproven::Unwitnessed) => Verdict::Unknown,
        }
    }

    fn merge_input(
        &mut self,
        key: Key,
        staged: Option<Content>,
        replica: Content,
    ) -> Option<Content> {
        let proven = |this: &mut Self, content: Content| {
            let version = version(key, content);
            this.sent.contains(&version) || this.record.prove(Verified::decoded(version)).is_ok()
        };
        if let Some(staged) = staged
            && proven(self, staged)
        {
            return Some(staged);
        }
        proven(self, replica).then_some(replica)
    }

    fn may_retain(&self, key: Key) -> bool {
        let any = Content {
            writer: Writer::Own,
            version: 0,
        };
        self.record.cover_for(version(key, any).key()).is_some()
    }

    fn reserved(&self, _: u64) -> u64 {
        self.appended
    }

    fn boot_tail(&self, at_end: &[Key]) -> Option<Key> {
        level_zero_first(at_end)
    }

    fn pins(&self, cover: Key, content: Content) -> bool {
        self.record.pins(version(cover, content))
    }
}

/// The engine the model judges.
type Engine = Witnessed<2>;

/// Every short history but those with a put that never lands, an answered abort or the clock
/// passing the age bound: the flow tests above take those, and
/// `every_short_history_with_every_event_keeps_the_witness_laws` takes every event together.
#[test]
fn every_short_history_keeps_the_witness_laws() {
    let settled = |event: &Event| {
        !matches!(
            event,
            Event::Dropped
                | Event::Abort
                | Event::Age
                | Event::MergeTaken
                | Event::Snapshot(Snap::Late | Snap::Rejected)
        )
    };
    let explored = explore_only(World::<Engine>::new(), DEPTH, |_| true, settled);
    eprintln!(
        "histories {} states {}",
        explored.histories, explored.states
    );
    assert!(explored.broken.is_none(), "{:?}", explored.broken);
    assert!(explored.histories > 10_000, "only {}", explored.histories);
}

/// Every short history, with every event: minutes in a release build, so it runs from
/// `just witness-model-full`.
#[test]
#[ignore = "minutes even in release: just witness-model-full"]
fn every_short_history_with_every_event_keeps_the_witness_laws() {
    let explored = explore(World::<Engine>::new(), DEPTH, |_| true);
    eprintln!(
        "histories {} states {}",
        explored.histories, explored.states
    );
    assert!(explored.broken.is_none(), "{:?}", explored.broken);
}

/// The first law an exploration found broken, with its history.
type Broken = Option<(String, Vec<Event>)>;

/// Ownership by id range, as origin/main decides it, breaks both safety laws: the model can tell
/// the witness record from what it replaces.
///
/// It searches for those two laws only: each breaks within a few events, and a search for a law
/// that holds would walk every history, minutes the test does not need.
#[test]
fn ownership_by_id_range_breaks_the_safety_laws() {
    let world = || World::<Today>::new();
    let foreign = explore(world(), DEPTH, |n| n.starts_with("ForeignTakenAsOwn")).broken;
    let unwitnessed = explore(world(), DEPTH, |n| n.starts_with("PublishedUnwitnessed")).broken;
    eprintln!("ForeignTakenAsOwn: {foreign:?}\nPublishedUnwitnessed: {unwitnessed:?}");
    assert!(foreign.is_some() && unwitnessed.is_some());
}

/// The events an exploration takes.
type Only = fn(&Event) -> bool;

/// Explores the events `only` lets through, from a new world, and asserts every law holds. The
/// record must settle each flow below without waiting forever; each runs alone, as its own test,
/// so that each stays well under the test runner's time limit. Each leaves out another writer
/// replacing a file and a staged file replaced, which the default exploration takes.
fn settles(only: Only) {
    let explored = explore_only(World::<Engine>::new(), DEPTH, |_| true, only);
    eprintln!("{} histories", explored.histories);
    assert!(explored.broken.is_none(), "{:?}", explored.broken);
}

/// An acknowledgment lost across a restart.
#[test]
fn an_acknowledgment_lost_across_a_restart_settles() {
    settles(|event| {
        !matches!(
            event,
            Event::OtherReplace(_)
                | Event::StageReplace(_)
                | Event::MergeTaken
                | Event::Snapshot(_)
                | Event::Dropped
                | Event::Abort
                | Event::Age
        )
    });
}

/// A create-only refusal at an output's key that another writer holds.
#[test]
fn a_refusal_at_a_taken_output_key_settles() {
    settles(|event| {
        !matches!(
            event,
            Event::OtherReplace(_)
                | Event::StageReplace(_)
                | Event::Crash { .. }
                | Event::Snapshot(_)
                | Event::Dropped
                | Event::Abort
                | Event::Age
                | Event::Merge(Answer::Lost | Answer::Late)
        )
    });
}

/// A snapshot retaken after the store rejected it.
#[test]
fn a_snapshot_retaken_after_a_rejection_settles() {
    settles(|event| {
        !matches!(
            event,
            Event::OtherReplace(_)
                | Event::StageReplace(_)
                | Event::Crash { .. }
                | Event::MergeTaken
                | Event::Dropped
                | Event::Abort
                | Event::Age
        )
    });
}

/// A put with no answer, and a restart while it is unsettled: the load restamps it, and a staged
/// copy lost with the restart is staged again with other bytes.
#[test]
fn a_put_with_no_answer_across_a_restart_settles() {
    settles(|event| {
        !matches!(
            event,
            Event::OtherReplace(_)
                | Event::StageReplace(_)
                | Event::MergeTaken
                | Event::Snapshot(Snap::Rejected)
                | Event::MetaLost
                | Event::Retain
        )
    });
}

/// A put with no answer that lands late, never, is aborted or ages out.
#[test]
fn a_put_with_no_answer_settles() {
    settles(|event| {
        !matches!(
            event,
            Event::OtherReplace(_)
                | Event::StageReplace(_)
                | Event::Crash { .. }
                | Event::MergeTaken
                | Event::Snapshot(Snap::Rejected)
        )
    });
}
