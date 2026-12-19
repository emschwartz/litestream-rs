//! An exhaustive model of the ledger: every short history of sends, answers, listings, drops,
//! wipes, restarts, another writer's puts and late landings, with the engine's side of each
//! step decided only through [`ReplicaReach`] and [`Takeovers`] and the world kept apart.
//!
//! The world is the replica's level-0 keys with whose content each holds, the puts whose answer
//! was lost and that may still land, the staging directory, the takeover record, and the WAL's
//! word (the newest content this database staged under each key). The engine's steps follow the
//! actor's: a sync step stages the next file, the uploader puts the file after the confirmed one
//! or lists first, a listing's newest file is judged by its bytes against staging, a staged file
//! lost twice is dropped with what follows it, and a boot lists, drops what diverged and
//! recovers. Any listed tail may read torn, whoever put it and whatever staging holds under its
//! key, so two faults may meet on one key: a staged copy lost or other while the replica's object
//! under it reads torn (`docs/decisions/D495.md`). Two laws are judged at every step:
//! - an own put this process reaches (what it staged, sent a put for, or holds a takeover record
//!   through) is never judged another writer's. An earlier process's lost put past all of that
//!   cannot be told from another writer's file: a stop over it is the fail-safe false alarm
//!   `docs/decisions/D495.md` accepts;
//! - another writer's file is never taken as this engine's past what the simulator's judge takes
//!   as this process's own (`Runner::go_owed`): what it staged, sent a put for, or holds a takeover
//!   record through. It is never confirmed as this engine's, and a listing at any tick must stop
//!   for it (maintenance's, judged after every step as the simulator judges every tick).
//!
//! A key may be sent with other content while a create-only put of it may still land: a level-0
//! id is given new content again after a drop or a restart, as Go does, and that late put can
//! hold the key once retention deleted the newer file (`docs/decisions/D600.md`). The model
//! asserts some history reaches it. No key is sent while a replace of it with other content may
//! still land: a replace lands over whatever the key then holds, so it would take the place of
//! the file the engine sent and built on (`docs/decisions/D535.md`).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use lsr_ltx::{Txid, TxidRange};

use super::{Remember, ReplicaReach, Takeovers, Vouch};
use crate::layout::{FileKey, Level};
use crate::takeover::TakeoverRecord;
use crate::upload::{MayHaveLanded, UploadState};

/// Ids run 1 to this.
const MAX_ID: u64 = 5;

/// Events per history.
const DEPTH: usize = 10;

/// Events per history after a replace put is lost, seven events in.
const REPLACED_DEPTH: usize = 8;

fn txid(n: u64) -> Option<Txid> {
    Txid::new(n)
}

fn num(txid: Option<Txid>) -> u64 {
    txid.map_or(0, Txid::get)
}

fn record(n: u64) -> TakeoverRecord {
    TakeoverRecord::through(txid(n).unwrap())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Writer {
    Own,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Content {
    writer: Writer,
    version: u8,
}

/// A level-0 key: its first and last id.
type Key = (u64, u64);

/// How a put whose answer was lost lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Put {
    /// Create-only: it lands only on a key that holds nothing.
    Create,
    /// The staged copy put over a refused key's torn object (`WriteMode::Replace`): it lands
    /// over whatever the key then holds, a file staged and sent again since included.
    Replace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Answer {
    /// Committed, and the answer read.
    Ok,
    /// The answer lost; the put lands later, or never.
    Lost,
    /// The answer lost; the put landed.
    LostLanded,
    /// Refused before anything was published.
    Refused,
    /// Refused as taken, the key holding other content (`upload::taken`), with the read named
    /// torn.
    Taken(TakenRead),
}

/// Which read of a refused put's step reads the replica torn on two reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum TakenRead {
    /// The read-back of the refused key: the staged copy is put over it, with this answer.
    ReadBack(Replaced),
    /// The relist after it, at the listing's newest tail.
    Relist,
}

/// The answer to a put of the staged copy over a refused key's torn object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Replaced {
    /// Committed, and the answer read.
    Ok,
    /// The answer lost; the put lands later, over whatever the key then holds, or never.
    Lost,
    /// The answer lost; the put landed.
    LostLanded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Event {
    Stage,
    Send(Answer),
    List {
        torn: bool,
    },
    Drop,
    OtherPut,
    Land(usize),
    /// A restart. `wipe`: the staging directory and the record are gone. `torn`: the boot's
    /// listing reads the replica's newest file torn. `lose`: the boot drops the newest staged
    /// file, which failed verification twice, with nothing after it.
    Crash {
        wipe: bool,
        torn: bool,
        lose: bool,
    },
    /// The operator answers a stop for another writer as the simulator does
    /// (`Runner::resolve_other_writer`): `lsr trust-local` writes a takeover record through the
    /// replica's newest id, and the engine starts again.
    Resolve,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Law {
    OwnPutForeign(Key),
    OtherFileMine(Key),
    /// A key sent while a replace of it with other content may still land.
    TwoContents(Key),
    /// A running listing showed another writer's file past what the engine staged, confirmed,
    /// sent or holds a takeover record through, and the engine went on (the simulator's
    /// `Violation::OtherWriterMissed`, `Runner::go_owed`).
    OtherWriterMissed(Key),
}

/// The engine's memory: lost at a crash.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Engine {
    reach: ReplicaReach,
    takeovers: Takeovers,
    /// The newest staged id the course names (`Course::staged`).
    pos: u64,
    /// The next sync step is a snapshot.
    snapshot: bool,
    /// The newest id this process asked the store to commit, whatever the answer.
    sent: u64,
    /// The newest id a takeover record this process held or wrote reached.
    taken: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    replica: BTreeMap<Key, Content>,
    /// Puts whose answer was lost, with whether the process that sent them has ended since.
    late: Vec<(Key, Content, Put, bool)>,
    /// Puts a process lost that landed after it ended.
    orphans: BTreeSet<(Key, Content)>,
    staged: Vec<(Key, Content)>,
    wal: BTreeMap<Key, Content>,
    record: Option<u64>,
    versions: u8,
    /// `None`: stopped.
    engine: Option<Engine>,
    /// Stopped for another writer, which an operator may resolve (`Event::Resolve`).
    refused: bool,
}

/// What a listing found.
enum Listing {
    At(UploadState),
    Diverged(u64),
    Foreign(Key),
    /// The tail read torn with no staged copy under its key that verifies: the listing fails
    /// (`Fault::RemoteCorrupt`), confirms nothing, and is taken again.
    Corrupt,
}

impl World {
    fn new() -> Self {
        let mut world = Self {
            replica: BTreeMap::new(),
            late: Vec::new(),
            orphans: BTreeSet::new(),
            staged: Vec::new(),
            wal: BTreeMap::new(),
            record: None,
            versions: 0,
            engine: None,
            refused: false,
        };
        world.boot(false, false).unwrap();
        world
    }

    fn fresh(&mut self, writer: Writer) -> Content {
        self.versions = self.versions.saturating_add(1);
        Content {
            writer,
            version: self.versions,
        }
    }

    fn newest_staged(&self) -> u64 {
        self.staged.last().map_or(0, |(key, _)| key.1)
    }

    fn replica_newest(&self) -> u64 {
        self.replica.keys().map(|key| key.1).max().unwrap_or(0)
    }

    /// The level-0 key a listing shows ending at `id`.
    fn listed_tail(&self, id: u64) -> Option<(Key, Content)> {
        self.replica
            .iter()
            .filter(|(key, _)| key.1 == id)
            .min_by_key(|(key, _)| key.0)
            .map(|(key, content)| (*key, *content))
    }

    fn engine(&mut self) -> &mut Engine {
        self.engine.as_mut().unwrap()
    }

    /// A stop for another writer over `key`: only another writer's file may cause it, or a put
    /// an earlier process lost that landed after it ended, which nothing local tells from
    /// another writer's file (the fail-safe false alarm `docs/decisions/D495.md` accepts).
    fn foreign(&mut self, key: Key) -> Result<(), Law> {
        self.engine = None;
        self.refused = true;
        match self.replica.get(&key) {
            Some(content)
                if content.writer == Writer::Own && !self.orphans.contains(&(key, *content)) =>
            {
                Err(Law::OwnPutForeign(key))
            }
            Some(_) | None => Ok(()),
        }
    }

    /// The engine now takes `id` as its own on the replica: never another writer's file past
    /// what the simulator's judge takes as this process's own ([`Self::judged_ours`]).
    fn mine(&self, id: u64) -> Result<(), Law> {
        match self.listed_tail(id) {
            Some((key, content)) if content.writer == Writer::Other && id > self.judged_ours() => {
                Err(Law::OtherFileMine(key))
            }
            Some(_) | None => Ok(()),
        }
    }

    /// The uploader's listing (`upload::list_step`), with the bound and the ids the drops
    /// vouched for that the caller passes.
    fn list(&self, state: UploadState, bound: u64, vouched: u64, torn: bool) -> Listing {
        let newest = self.replica_newest();
        let confirmed = num(state.confirmed());
        if newest > bound {
            return Listing::Foreign(self.listed_tail(newest).unwrap().0);
        }
        if newest < confirmed {
            return Listing::At(UploadState::ListFirst { confirmed: None });
        }
        if newest == confirmed {
            return Listing::At(UploadState::At(txid(newest)));
        }
        let (key, content) = self.listed_tail(newest).unwrap();
        let copy = self.staged.iter().find(|(staged, _)| *staged == key);
        let replace = match copy {
            None if torn => return Listing::Corrupt,
            None => false,
            Some(_) if torn => {
                if newest <= vouched {
                    return Listing::Diverged(newest);
                }
                true
            }
            Some((_, staged)) if *staged == content => false,
            Some(_) => return Listing::Diverged(newest),
        };
        let known = if replace {
            newest.saturating_sub(1).max(confirmed)
        } else {
            newest
        };
        Listing::At(UploadState::At(txid(known)))
    }

    /// The actor's `set_upload` after a step that confirmed `state`, judged.
    fn confirm(&mut self, state: UploadState) -> Result<(), Law> {
        let was = num(self.engine().reach.confirmed());
        let now = num(state.confirmed());
        self.engine().reach.answered(state);
        if now > was { self.mine(now) } else { Ok(()) }
    }

    /// The actor's handling of a listing taken while running.
    fn listed(
        &mut self,
        state: UploadState,
        bound: u64,
        vouched: u64,
        torn: bool,
    ) -> Result<(), Law> {
        let newest = txid(self.replica_newest());
        match self.list(state, bound, vouched, torn) {
            Listing::Foreign(key) => self.foreign(key),
            Listing::At(listed) => {
                self.engine().reach.listed(listed, newest);
                self.confirm(listed)
            }
            Listing::Diverged(tail) => self.diverged(tail),
            Listing::Corrupt => Ok(()),
        }
    }

    /// `Actor::diverged`: the replica's verifying object at `tail` differs from staging.
    fn diverged(&mut self, tail: u64) -> Result<(), Law> {
        let token = self.staged.iter().any(|(key, _)| key.1 == tail);
        let at = txid(tail).unwrap();
        let engine = self.engine();
        if token && !engine.reach.vouches(at) && !engine.takeovers.covers(at) {
            let key = self.listed_tail(tail).unwrap().0;
            return self.foreign(key);
        }
        self.vouch_before_drop(tail, Some(tail));
        self.confirm(UploadState::At(txid(tail)))?;
        self.lose_staged(tail, Some(tail));
        Ok(())
    }

    /// `Actor::vouch_before_drop`: the driver writes the record at once.
    fn vouch_before_drop(&mut self, from: u64, cap: Option<u64>) {
        let engine = self.engine();
        let vouch =
            engine
                .reach
                .vouch_drop(txid(engine.pos), txid(from).unwrap(), cap.and_then(txid));
        if let Some(through) = vouch
            .through()
            .filter(|through| !engine.takeovers.covers(*through))
        {
            self.write_record(through.get());
        }
    }

    fn write_record(&mut self, through: u64) {
        self.record = Some(through);
        let engine = self.engine();
        engine.taken = engine.taken.max(through);
        self.engine().takeovers.remember(record(through));
    }

    /// `Actor::lose_staged`.
    fn lose_staged(&mut self, from: u64, cap: Option<u64>) {
        let engine = self.engine();
        let vouch =
            engine
                .reach
                .vouch_drop(txid(engine.pos), txid(from).unwrap(), cap.and_then(txid));
        self.staged.retain(|(key, _)| key.1 < from);
        let engine = self.engine();
        Remember::Ledger(&mut engine.reach, vouch).ended(true);
        engine.pos = from.saturating_sub(1);
        engine.snapshot = true;
    }

    /// A put of this engine's of `key` is confirmed: a record below it is spent and deleted.
    fn spend(&mut self, key: Key) {
        let engine = self.engine();
        engine.takeovers.spend(txid(key.1).unwrap());
        if let Some(spent) = engine.takeovers.spent() {
            engine.takeovers.forget(spent);
            self.record = None;
        }
    }

    /// The file the uploader plans after the confirmed one, if the course names one.
    fn planned(&self) -> Option<(Key, Option<Content>)> {
        let engine = self.engine.as_ref()?;
        let UploadState::At(confirmed) = engine.reach.state() else {
            return None;
        };
        let next = num(confirmed).saturating_add(1);
        if next > engine.pos {
            return None;
        }
        let file = self.staged.iter().find(|(key, _)| key.0 == next);
        Some(file.map_or(((next, next), None), |(key, content)| {
            (*key, Some(*content))
        }))
    }

    fn step(&mut self, event: Event) -> Option<Result<(), Law>> {
        if event == Event::Resolve {
            self.refused.then_some(())?;
            self.refused = false;
            self.record = self.record.max(Some(self.replica_newest()));
            return Some(self.boot(false, false));
        }
        self.engine.as_ref()?;
        match event {
            Event::Resolve => None,
            Event::Stage => self.stage(),
            Event::Send(answer) => self.send(answer),
            Event::List { torn } => self.list_first(torn),
            Event::Drop => {
                let (key, _) = self.planned()?;
                self.vouch_before_drop(key.0, None);
                self.lose_staged(key.0, None);
                Some(Ok(()))
            }
            Event::OtherPut => {
                let id = self.replica_newest().saturating_add(1);
                (id <= MAX_ID).then_some(())?;
                let content = self.fresh(Writer::Other);
                self.replica.insert((id, id), content);
                Some(Ok(()))
            }
            Event::Land(at) => {
                (at < self.late.len()).then_some(())?;
                let (key, content, put, orphaned) = self.late.remove(at);
                if orphaned {
                    self.orphans.insert((key, content));
                }
                match put {
                    Put::Create => {
                        self.replica.entry(key).or_insert(content);
                    }
                    Put::Replace => {
                        self.replica.insert(key, content);
                    }
                }
                Some(Ok(()))
            }
            Event::Crash { wipe, torn, lose } => {
                // Nothing revokes a put already sent; its process has ended.
                for late in &mut self.late {
                    late.3 = true;
                }
                if wipe {
                    self.staged.clear();
                    self.record = None;
                }
                self.boot_possible(torn, lose).then_some(())?;
                Some(self.boot(torn, lose))
            }
        }
    }

    /// A maintenance listing may come at any tick (`Actor::listing_untrusted`): it stops for a
    /// newest file past the engine's own reach. One the simulator's judge calls another writer's
    /// (`Runner::go_owed`) it must stop for, and an own put it must not stop for, unless an
    /// earlier process lost that put and it landed after it ended ([`Self::foreign`]). Judged
    /// after every step, as the simulator judges every tick.
    fn maintenance_judged(&self) -> Result<(), Law> {
        let Some(engine) = self.engine.as_ref() else {
            return Ok(());
        };
        let newest = self.replica_newest();
        let Some((key, content)) = self.listed_tail(newest) else {
            return Ok(());
        };
        let stops = txid(newest) > engine.reach.own_through(txid(engine.pos));
        let ours = self.judged_ours().max(num(engine.reach.confirmed()));
        if content.writer == Writer::Other && newest > ours && !stops {
            return Err(Law::OtherWriterMissed(key));
        }
        if content.writer == Writer::Own && stops && !self.orphans.contains(&(key, content)) {
            return Err(Law::OwnPutForeign(key));
        }
        Ok(())
    }

    /// What the simulator's judge takes as this process's own (`Runner::go_owed`): what it
    /// staged (no writer identity tells another writer's file from its own there), what a
    /// takeover record this process held or wrote reaches (a drop's, `docs/decisions/D351.md`),
    /// and what this process sent a put for. An id that none of these reaches is another
    /// writer's: an earlier process's lost put is not enough.
    fn judged_ours(&self) -> u64 {
        self.engine
            .as_ref()
            .map_or(0, |engine| engine.taken.max(engine.sent).max(engine.pos))
            .max(self.newest_staged())
    }

    /// A sync step: the next file.
    fn stage(&mut self) -> Option<Result<(), Law>> {
        let engine = self.engine.as_ref()?;
        let after = if engine.snapshot {
            engine.pos.max(num(engine.reach.confirmed()))
        } else {
            engine.pos
        };
        let key = (after.saturating_add(1), after.saturating_add(1));
        (key.1 <= MAX_ID).then_some(())?;
        let content = self.fresh(Writer::Own);
        self.staged.push((key, content));
        self.wal.insert(key, content);
        let engine = self.engine();
        engine.pos = key.1;
        engine.snapshot = false;
        Some(Ok(()))
    }

    fn send(&mut self, answer: Answer) -> Option<Result<(), Law>> {
        let (key, content) = self.planned()?;
        let content = content?;
        let state = self.engine().reach.state();
        let range = TxidRange::new(txid(key.0)?, txid(key.1)?)?;
        if answer != Answer::Refused {
            let landed = MayHaveLanded::of(FileKey::new(Level::ZERO, range));
            self.engine().reach.asked(landed);
            let engine = self.engine();
            engine.sent = engine.sent.max(key.1);
        }
        if self.late.iter().any(|(late, was, put, orphaned)| {
            *late == key && *was != content && *put == Put::Replace && !orphaned
        }) {
            return Some(Err(Law::TwoContents(key)));
        }
        let list_first = UploadState::ListFirst {
            confirmed: state.confirmed(),
        };
        Some(match answer {
            Answer::Refused => Ok(()),
            Answer::Taken(read) => {
                let held = self.replica.get(&key).copied();
                (held.is_some_and(|held| held != content)).then_some(())?;
                match read {
                    TakenRead::ReadBack(Replaced::Ok) => {
                        self.replica.insert(key, content);
                        self.engine().reach.answered(UploadState::At(txid(key.1)));
                        self.spend(key);
                        Ok(())
                    }
                    TakenRead::ReadBack(Replaced::LostLanded) => {
                        self.replica.insert(key, content);
                        self.engine().reach.answered(list_first);
                        Ok(())
                    }
                    TakenRead::ReadBack(Replaced::Lost) => {
                        self.late.push((key, content, Put::Replace, false));
                        self.late.sort();
                        self.late.dedup();
                        self.engine().reach.answered(list_first);
                        Ok(())
                    }
                    TakenRead::Relist => self.relist(key, list_first, true),
                }
            }
            Answer::Lost => {
                self.late.push((key, content, Put::Create, false));
                self.late.sort();
                self.late.dedup();
                self.engine().reach.answered(list_first);
                Ok(())
            }
            Answer::LostLanded => {
                self.replica.entry(key).or_insert(content);
                self.engine().reach.answered(list_first);
                Ok(())
            }
            Answer::Ok => match self.replica.get(&key) {
                None => {
                    self.replica.insert(key, content);
                    self.engine().reach.answered(UploadState::At(txid(key.1)));
                    self.spend(key);
                    Ok(())
                }
                Some(held) if *held == content => {
                    let confirmed = self.confirm(UploadState::At(txid(key.1)));
                    self.spend(key);
                    confirmed
                }
                Some(_) => self.relist(key, list_first, false),
            },
        })
    }

    /// `upload::taken`'s relist after a put of `key` was refused as taken, judged as the
    /// uploader's own listing is. One that confirms less than `key` without a divergence hides
    /// the file the bucket refused for: a regression, and a listing first again. A failed one
    /// leaves a listing first too.
    fn relist(&mut self, key: Key, list_first: UploadState, torn: bool) -> Result<(), Law> {
        let engine = self.engine();
        let bound = num(engine.reach.own_through(txid(engine.pos)));
        let vouched = num(engine.reach.vouched());
        let newest = txid(self.replica_newest());
        let listing = self.list(list_first, bound, vouched, torn);
        if let Listing::At(listed) = listing {
            self.engine().reach.listed(listed, newest);
        }
        match listing {
            Listing::At(listed) if num(listed.confirmed()) < key.1 => {
                self.engine().reach.answered(list_first);
                Ok(())
            }
            Listing::At(listed) => self.confirm(listed),
            Listing::Diverged(tail) => self.diverged(tail),
            Listing::Foreign(key) => self.foreign(key),
            Listing::Corrupt => {
                self.engine().reach.answered(list_first);
                Ok(())
            }
        }
    }

    /// The uploader's listing, when it lists before writing.
    fn list_first(&mut self, torn: bool) -> Option<Result<(), Law>> {
        let engine = self.engine.as_ref()?;
        let state = engine.reach.state();
        (state != UploadState::At(state.confirmed())).then_some(())?;
        let newest = self.replica_newest();
        if torn {
            self.listed_tail(newest)?;
        }
        let bound = num(engine.reach.own_through(txid(engine.pos)));
        let vouched = num(engine.reach.vouched());
        Some(self.listed(state, bound, vouched, torn))
    }

    /// A boot: list, drop what diverged, recover (`Actor::boot_attempt`). A drop it needs a
    /// record for asks, and the boot runs again over it.
    fn boot(&mut self, torn: bool, lose: bool) -> Result<(), Law> {
        loop {
            if let Some(booted) = self.boot_once(torn, lose) {
                return booted;
            }
        }
    }

    /// Whether a boot can read the replica's tail torn (`torn`) and drop the newest staged file
    /// (`lose`). Any tail may read torn, whoever put it and whatever staging holds under its
    /// key (`docs/decisions/D495.md`); one with no staged copy that verifies fails the boot's
    /// listing, which is taken again. Only a staged file above what the listing confirmed is
    /// dropped here: one above every key the replica lists, or the copy that was to go over a
    /// tail read torn.
    fn boot_possible(&self, torn: bool, lose: bool) -> bool {
        let start = UploadState::ListFirst { confirmed: None };
        if torn
            && (self.listed_tail(self.replica_newest()).is_none()
                || matches!(self.list(start, MAX_ID, 0, true), Listing::Corrupt))
        {
            return false;
        }
        if lose {
            let tip = match self.list(start, MAX_ID, 0, torn) {
                Listing::At(state) => num(state.confirmed()),
                Listing::Diverged(_) | Listing::Foreign(_) | Listing::Corrupt => return false,
            };
            let from = self.staged.last().map_or(0, |((from, _), _)| *from);
            return from > tip;
        }
        true
    }

    fn boot_once(&mut self, torn: bool, lose: bool) -> Option<Result<(), Law>> {
        let held = self.record.map(record);
        let mut takeovers = Takeovers::default();
        if let Some(held) = held {
            takeovers.remember(held);
        }
        let covers = |id: u64| txid(id).is_some_and(|id| takeovers.covers(id));
        let local = self.newest_staged();
        let start = UploadState::ListFirst { confirmed: None };
        let (upload, diverged) = match self.list(start, MAX_ID, 0, torn) {
            Listing::At(state) => (state, None),
            Listing::Diverged(tail) => (UploadState::At(txid(tail)), Some(tail)),
            Listing::Foreign(key) => return Some(self.foreign(key)),
            // A failed listing is taken again: `Self::boot_possible` leaves this boot out, and
            // reached, it ends the history with no engine.
            Listing::Corrupt => {
                self.engine = None;
                return Some(Ok(()));
            }
        };
        let tip = num(upload.confirmed());
        if let Some(from) = diverged {
            if !covers(tip) {
                let (key, _) = self.listed_tail(tip)?;
                return Some(self.foreign(key));
            }
            if local > 0 && !covers(local) {
                let at = |id| txid(id).unwrap();
                let through = at(tip).min(at(local));
                if !covers(through.get()) {
                    self.record = Some(through.get());
                    return None;
                }
            }
            self.staged.retain(|(key, _)| key.1 < from);
        }
        // `boot_staged`'s drop of a staged file that failed verification twice, vouched for by
        // `BootGate::vouch` over the replica's newest key as listed.
        let replica = tip.max(self.replica_newest());
        if lose && let Some(&((from, _), _)) = self.staged.last() {
            if local > 0 && !covers(local) && replica > 0 {
                let at = |id| txid(id).unwrap();
                let through = at(replica).min(at(local));
                if !covers(through.get()) {
                    self.record = Some(through.get());
                    return None;
                }
            }
            self.staged.retain(|(key, _)| key.1 < from);
        }
        let staged = self.newest_staged();
        let wanted = tip > 0 && staged < tip && (staged == 0 || local < tip);
        let vouched = wanted
            && self
                .listed_tail(tip)
                .is_some_and(|(key, content)| self.wal.get(&key) == Some(&content));
        let fresh = local == 0 && held.is_none();
        if !vouched && tip > 0 && local < tip && !covers(tip) {
            let (key, content) = self.listed_tail(tip)?;
            // A new meta directory compares the database with the replica instead (`identity`).
            if !(fresh && content.writer == Writer::Own) {
                return Some(self.foreign(key));
            }
        }
        let behind = tip > 0 && staged < tip;
        let (pos, snapshot) = if vouched {
            (tip, false)
        } else {
            (
                staged,
                diverged.is_some() || behind || (tip == 0 && staged == 0),
            )
        };
        self.engine = Some(Engine {
            reach: ReplicaReach::booted(upload, txid(self.replica_newest())),
            takeovers,
            pos,
            snapshot,
            sent: 0,
            taken: self.record.unwrap_or(0),
        });
        Some(if tip > 0 { self.mine(tip) } else { Ok(()) })
    }

    /// The key `event` sends again with other content while an earlier create-only put of it may
    /// still land: the accepted limit of `docs/decisions/D600.md`.
    fn resent_in_doubt(&self, event: Event) -> Option<Key> {
        let Event::Send(Answer::Ok | Answer::Lost | Answer::LostLanded | Answer::Taken(_)) = event
        else {
            return None;
        };
        let (key, content) = self.planned()?;
        let content = content?;
        self.late
            .iter()
            .any(|(late, was, _, _)| *late == key && *was != content)
            .then_some(key)
    }

    /// The key `event` lands a lost replace put at over other content, the key staged again
    /// with other content since the put was sent.
    fn late_replace_over_restaged(&self, event: Event) -> Option<Key> {
        let Event::Land(at) = event else {
            return None;
        };
        let (key, content, put, _) = *self.late.get(at)?;
        let held = self.replica.get(&key)?;
        (put == Put::Replace && *held != content && self.wal.get(&key) != Some(&content))
            .then_some(key)
    }

    fn events(&self) -> Vec<Event> {
        let mut events = vec![
            Event::Stage,
            Event::Send(Answer::Ok),
            Event::Send(Answer::Lost),
            Event::Send(Answer::LostLanded),
            Event::Send(Answer::Refused),
            Event::Send(Answer::Taken(TakenRead::ReadBack(Replaced::Ok))),
            Event::Send(Answer::Taken(TakenRead::ReadBack(Replaced::Lost))),
            Event::Send(Answer::Taken(TakenRead::ReadBack(Replaced::LostLanded))),
            Event::Send(Answer::Taken(TakenRead::Relist)),
            Event::List { torn: false },
            Event::List { torn: true },
            Event::Drop,
            Event::OtherPut,
            Event::Crash {
                wipe: false,
                torn: false,
                lose: false,
            },
            Event::Crash {
                wipe: true,
                torn: false,
                lose: false,
            },
            Event::Crash {
                wipe: false,
                torn: true,
                lose: false,
            },
            Event::Crash {
                wipe: false,
                torn: false,
                lose: true,
            },
            Event::Crash {
                wipe: false,
                torn: true,
                lose: true,
            },
        ];
        events.push(Event::Resolve);
        events.extend((0..self.late.len()).map(Event::Land));
        events
    }
}

/// What an exploration of every short history from one world reached.
struct Explored {
    histories: u64,
    /// The keys sent again with other content while a lost create-only put of it may land.
    resent: BTreeSet<Key>,
    /// The keys a lost replace landed at over a key staged again with other content since.
    replaced: BTreeSet<Key>,
}

/// Takes every history of up to `depth` events from `start`, judging the laws after each
/// step, and panics with the first history that breaks one.
fn explore(start: World, depth: usize) -> Explored {
    let mut seen = HashSet::new();
    let mut frontier = vec![(start, Vec::new())];
    let mut explored = Explored {
        histories: 0,
        resent: BTreeSet::new(),
        replaced: BTreeSet::new(),
    };
    for _ in 0..depth {
        let mut next = Vec::new();
        for (world, path) in frontier {
            for event in world.events() {
                let mut after = world.clone();
                let again = world.resent_in_doubt(event);
                let replaced = world.late_replace_over_restaged(event);
                let Some(judged) = after.step(event) else {
                    continue;
                };
                let judged = judged.and_then(|()| after.maintenance_judged());
                let mut path: Vec<Event> = path.clone();
                path.push(event);
                explored.histories = explored.histories.saturating_add(1);
                if let Err(law) = judged {
                    panic!("{law:?} after {path:?}");
                }
                explored.resent.extend(again);
                explored.replaced.extend(replaced);
                if (after.engine.is_some() || after.refused) && seen.insert(after.clone()) {
                    next.push((after, path));
                }
            }
        }
        frontier = next;
    }
    explored
}

#[test]
fn every_short_history_keeps_the_laws() {
    let explored = explore(World::new(), DEPTH);
    assert!(
        explored.histories > 10_000,
        "only {} histories",
        explored.histories
    );
    // The accepted limit is reached, and judged rather than ended: a key sent again with other
    // content over the empty replica (`1-1`) and over a non-empty one, each while a lost put of
    // it may land.
    let resent = explored.resent;
    assert!(resent.contains(&(1, 1)), "{resent:?}");
    assert!(resent.iter().any(|key| key.0 > 1), "{resent:?}");
}

/// Runs `events` from a fresh world, each of which must be possible where it falls.
fn replay(events: &[Event]) -> Result<(), Law> {
    let mut world = World::new();
    for event in events {
        world
            .step(*event)
            .expect("an event the history cannot take")?;
        world.maintenance_judged()?;
    }
    Ok(())
}

/// Two files staged, the first put answered, the second put's answer lost, a restart, the
/// second staged file lost twice, a restart, and the next file staged and put while the lost put
/// of 2 may still land: the same key with other content, the accepted limit
/// (`docs/decisions/D600.md`), and no law broken.
#[test]
fn a_put_in_doubt_after_a_drop_and_two_restarts_breaks_no_law() {
    let history = [
        Event::Stage,
        Event::Stage,
        Event::Send(Answer::Ok),
        Event::Send(Answer::Lost),
        Event::Crash {
            wipe: false,
            torn: false,
            lose: false,
        },
        Event::Drop,
        Event::Crash {
            wipe: false,
            torn: false,
            lose: false,
        },
        Event::Stage,
        Event::Send(Answer::Ok),
    ];
    assert_eq!(replay(&history), Ok(()));
}

/// A boot whose listing reads the replica's newest file torn takes it for its own put, since it
/// would write its staged copy over it: a drop of that copy keeps a record through it, and the
/// file staged in its place never makes the torn object another writer's
/// (`ReplicaReach::torn_tail`).
#[test]
fn a_drop_past_a_tail_read_torn_keeps_the_tail_its_own() {
    let torn_drop = Event::Crash {
        wipe: false,
        torn: true,
        lose: true,
    };
    let start = [
        Event::Stage,
        Event::Stage,
        Event::Send(Answer::Ok),
        Event::Send(Answer::Lost),
        torn_drop,
    ];
    let sent = [
        Event::Stage,
        Event::Send(Answer::Ok),
        Event::Send(Answer::Ok),
    ];
    assert_eq!(replay(&[start.as_slice(), &sent].concat()), Ok(()));
    let restart = Event::Crash {
        wipe: false,
        torn: false,
        lose: false,
    };
    let after = [restart, Event::Stage, Event::Send(Answer::Ok)];
    assert_eq!(replay(&[start.as_slice(), &after].concat()), Ok(()));
    let landed = [
        Event::Send(Answer::Lost),
        Event::Land(1),
        Event::List { torn: false },
    ];
    assert_eq!(replay(&[start.as_slice(), &landed].concat()), Ok(()));
}

/// Another writer's file at an id nothing of this process reaches (no staged file, no takeover
/// record, no put of its own) must stop the engine at its next listing, as the simulator judges
/// (`Runner::go_owed`): over an empty replica before the first file, and after the operator ran
/// `lsr trust-local` over another writer's file and the boot came up behind the replica
/// (nightly-mix seeds 0x4ce526380841e3be and 0x4ce526380841e397).
#[test]
fn another_writers_file_at_an_id_nothing_holds_is_seen() {
    assert_eq!(replay(&[Event::OtherPut]), Ok(()));
    let restart = Event::Crash {
        wipe: false,
        torn: false,
        lose: false,
    };
    let trusted = [
        Event::Stage,
        Event::Send(Answer::Ok),
        Event::OtherPut,
        restart,
        Event::Resolve,
        Event::OtherPut,
    ];
    assert_eq!(replay(&trusted), Ok(()));
}

/// The first file `1-1` landed and confirmed, then read torn by a boot (nothing confirmed), its
/// staged copy lost twice: the snapshot after the drop is `1-1` again, with other content. After
/// another boot that reads the replica's `1-1` torn, the put of the new file is refused as taken,
/// and the relist finds the replica's `1-1` whole and other than staging: the engine's own
/// earlier file, at an id the takeover record it holds covers, never another writer's
/// (docs/decisions/D495.md).
#[test]
fn a_file_sent_again_over_its_own_landed_file_is_its_own() {
    let torn = Event::Crash {
        wipe: false,
        torn: true,
        lose: false,
    };
    let history = [
        Event::Stage,
        Event::Send(Answer::Ok),
        torn,
        Event::Drop,
        Event::Stage,
        torn,
        Event::Send(Answer::Ok),
    ];
    assert_eq!(replay(&history), Ok(()));
}

/// Every short history after a replace put is lost (docs/decisions/D535.md). The first file
/// `1-1` landed and confirmed, a boot read it torn and the staged copy was lost twice, the file
/// was staged again with other content, a second boot read the replica's `1-1` torn, and the put
/// of the new file was refused as taken: the read-back read the replica's object torn and put the
/// staged copy over it, its answer lost. The replace may land at any later step, over the file
/// staged a third time too, which the history from a fresh world reaches only past [`DEPTH`]. No
/// history may send that third file while the replace may land.
#[test]
fn every_short_history_after_a_lost_replace_keeps_the_laws() {
    let torn = Event::Crash {
        wipe: false,
        torn: true,
        lose: false,
    };
    let lost_replace = [
        Event::Stage,
        Event::Send(Answer::Ok),
        torn,
        Event::Drop,
        Event::Stage,
        torn,
        Event::Send(Answer::Taken(TakenRead::ReadBack(Replaced::Lost))),
    ];
    let mut world = World::new();
    for event in lost_replace {
        assert_eq!(world.step(event), Some(Ok(())), "{event:?}");
    }
    assert_eq!(world.late.len(), 1);
    let explored = explore(world, REPLACED_DEPTH);
    assert!(
        explored.histories > 10_000,
        "only {} histories",
        explored.histories
    );
    assert!(
        explored.replaced.contains(&(1, 1)),
        "{:?}",
        explored.replaced
    );
}

/// A listing's newest file is a torn tail only when it is above what the listing confirmed: the
/// confirmed id itself is read whole.
#[test]
fn a_listed_newest_at_the_confirmed_id_is_no_torn_tail() {
    let at = UploadState::At(txid(2));
    assert_eq!(ReplicaReach::torn_tail(at, txid(2)), None);
    assert_eq!(ReplicaReach::torn_tail(at, txid(3)), txid(3));
    assert_eq!(ReplicaReach::torn_tail(at, txid(1)), None);
}

/// A drop that vouched for no more than what is confirmed leaves the uploader as it was: no
/// listing is owed on its account, whether the confirmed id is one or the empty replica.
#[test]
fn a_drop_that_vouched_for_nothing_past_the_confirmed_id_owes_no_listing() {
    let from = txid(1).unwrap();
    for (confirmed, through) in [(txid(2), txid(2)), (None, None), (txid(2), txid(1))] {
        let mut reach = ReplicaReach::at(UploadState::At(confirmed));
        reach.dropped(Vouch { from, through });
        assert_eq!(reach.state(), UploadState::At(confirmed));
    }
    let mut reach = ReplicaReach::at(UploadState::At(txid(2)));
    reach.dropped(Vouch {
        from,
        through: txid(3),
    });
    assert_eq!(reach.state(), UploadState::ListFirst { confirmed: txid(2) });
}

/// The driver keeps one durable record. While the delete of a spent record keeps failing, the
/// engine asks for a new one and the driver writes it over the old: nothing is left to delete, or
/// the next try would delete the new record and a restart would not know the ids it covers.
#[test]
fn a_record_written_over_a_spent_one_leaves_nothing_to_delete() {
    let mut takeovers = Takeovers::default();
    takeovers.remember(record(3));
    takeovers.spend(txid(4).unwrap());
    assert_eq!(takeovers.spent(), Some(record(3)));
    assert!(!takeovers.want(record(6)));
    takeovers.remember(record(6));
    assert_eq!(takeovers.spent(), None);
    assert_eq!(takeovers.held(), Some(record(6)));
}
