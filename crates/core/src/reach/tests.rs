//! An exhaustive model of the ledger: every short history of sends, answers, listings, drops,
//! wipes, restarts, another writer's puts and late landings, with the engine's side of each
//! step decided only through [`ReplicaReach`] and [`Takeovers`] and the world kept apart.
//!
//! The world is the replica's level-0 keys with whose content each holds, the puts whose answer
//! was lost and that may still land, the staging directory, the takeover record, and the WAL's
//! word (the newest content this database staged under each key). The engine's steps follow the
//! actor's: a sync step stages the next file (a bridge where the ledger says the id is in doubt),
//! the uploader puts the file after the confirmed one or lists first, a listing's newest file is
//! judged by its bytes against staging, a staged file lost twice is dropped with what follows it,
//! and a boot lists, drops what diverged and recovers. A maintenance listing may come between any
//! two steps, and a restart's boot may be refused the sweep of open uploads, so a bridge still in
//! flight lands after it (`docs/decisions/D206.md`). Any listed tail may read torn, whoever put
//! it and whatever staging holds under its key, so two faults may meet on one key: a staged copy
//! lost or other while the replica's object under it reads torn (`docs/decisions/D495.md`).
//! Three laws are judged at every step:
//! - an own put is never judged another writer's (a stop for another writer names a file only
//!   another writer put), but maintenance's stop over an earlier process's lost put at an id
//!   nothing of this process reaches, which `docs/decisions/D495.md` accepts as fail-safe;
//! - another writer's file is never taken as this engine's past what the simulator's judge takes
//!   as this process's own (`Runner::go_owed`): what it staged, sent a put for, or holds a takeover
//!   record through (a bridge's ids, `docs/decisions/D425.md`). It is never confirmed as this
//!   engine's, and a listing at any tick must stop for it (maintenance's, judged after every step
//!   as the simulator judges every tick). An id in doubt that none of these reaches is another
//!   writer's: an earlier process's lost put there cannot be told from another writer's file, so a
//!   maintenance stop over one is not judged (the simulator excuses that degraded state too);
//! - no single-id key is sent while a put of it with other content may still land, and every
//!   level-0 key of more than one id is exactly `(T+1)-(T+2)` over the tip `T` it follows (the
//!   bridge, `docs/decisions/D425.md`). A bridge may be sent again with other content while an
//!   earlier create-only put of it may still land: the fixed key is what keeps a lost put from
//!   outranking a later process's files, and the two ids it takes are not promised restore points
//!   while that put may land (`docs/decisions/D431.md`). No key, a bridge included, is sent
//!   while a replace of it with other content may still land: a replace lands over whatever the
//!   key then holds, so it would take the place of the file the engine sent and built on
//!   (`docs/decisions/D535.md`).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use lsr_ltx::{Txid, TxidRange};

use super::{Owner, Remember, ReplicaReach, Takeovers, boot_doubt, boot_drop_through};
use crate::layout::{FileKey, Level};
use crate::takeover::TakeoverRecord;
use crate::upload::UploadState;

/// Ids run 1 to this: room for a file, a lost put, a bridge and its cap.
const MAX_ID: u64 = 5;

/// Events per history.
const DEPTH: usize = 10;

/// Events per history after a bridge's replace put is lost, seven events in.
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
    /// over whatever the key then holds, a bridge staged and sent again since included.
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
    /// A maintenance listing (`Actor::listing_untrusted`): it stops for another writer over a
    /// newest file the engine's ownership answer calls another writer's.
    Maintain,
    /// A restart. `wipe`: the staging directory and the record are gone. `torn`: the boot's
    /// listing reads the replica's newest file torn. `lose`: the boot drops the newest staged
    /// file, which failed verification twice, with nothing after it.
    Crash {
        wipe: bool,
        torn: bool,
        lose: bool,
    },
    /// A restart whose boot may not sweep the replica's open uploads (a bucket that refuses to
    /// list them, `docs/decisions/D206.md`): a bridge still in flight may land after it.
    CrashUnswept,
    /// The operator answers a stop for another writer as the simulator does
    /// (`Runner::resolve_other_writer`): `lsr trust-local` writes a takeover record through the
    /// replica's newest id, and the engine starts again.
    Resolve,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Law {
    OwnPutForeign(Key),
    OtherFileMine(Key),
    /// A single-id key sent while a put of it with other content may still land, or any key
    /// while a replace of it with other content may still land.
    TwoContents(Key),
    /// A level-0 key of more than one id that is not the two ids after the tip it follows.
    BridgeShape(Key),
    /// A running listing showed another writer's file past what the engine staged, confirmed,
    /// sent or holds a takeover record through, and the engine went on (the simulator's
    /// `Violation::OtherWriterMissed`, `Runner::go_owed`).
    OtherWriterMissed(Key),
    /// Maintenance waits on a file it takes as unjudged while the engine owes no step that has
    /// the uploader judge it: no file staged past the confirmed one, no listing owed, no snapshot
    /// or bridge owed. Nothing ends the wait (AGENTS.md: never retry silently).
    JudgementNeverCome(Key),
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
    late: Vec<(Key, Content, Put)>,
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

    /// The level-0 key a listing shows ending at `id`: the one that starts first.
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

    /// A stop for another writer over `key`: only another writer's file may cause it.
    fn foreign(&mut self, key: Key) -> Result<(), Law> {
        self.engine = None;
        self.refused = true;
        match self.replica.get(&key) {
            Some(content) if content.writer == Writer::Own => Err(Law::OwnPutForeign(key)),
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
        let first = self.staged.iter().find(|(staged, _)| staged.0 >= key.0);
        let bridged = first
            .is_some_and(|(staged, _)| key.0 == newest && staged.0 == newest && staged.1 > newest);
        let copy = first.filter(|(staged, _)| *staged == key);
        let replace = match copy {
            _ if bridged => true,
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
            key.0.saturating_sub(1).max(confirmed)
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
        match self.list(state, bound, vouched, torn) {
            Listing::Foreign(key) => self.foreign(key),
            Listing::At(listed) => self.confirm(listed),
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
            Event::Maintain => self.maintain(),
            Event::Send(answer) => self.send(answer),
            Event::List { torn } => self.list_first(torn),
            Event::Drop => {
                // A bridge whose put is in doubt, lost from staging, is followed by a bridge of
                // the same two ids: the second law's accepted case, judged by the bridge's shape.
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
                let (key, content, put) = self.late.remove(at);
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
            Event::CrashUnswept => {
                self.boot_possible(false, false).then_some(())?;
                Some(self.boot(false, false))
            }
            Event::Crash { wipe, torn, lose } => {
                // The next boot's sweep aborts a bridge still in flight, a replace of one too: it
                // goes in parts whatever its size. Nothing revokes a single put already sent.
                self.late.retain(|(key, _, _)| key.0 == key.1);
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
    /// (`Runner::go_owed`) it must stop for, judged after every step as the simulator judges
    /// every tick. Its stop for an own file is the event `Event::Maintain` (`Self::maintain`).
    fn maintenance_misses(&self) -> Result<(), Law> {
        let Some(engine) = self.engine.as_ref() else {
            return Ok(());
        };
        let newest = self.replica_newest();
        let Some((key, content)) = self.listed_tail(newest) else {
            return Ok(());
        };
        let owner = engine.reach.owner(txid(newest), txid(engine.pos));
        let stops = owner == Owner::Foreign;
        let ours = self.judged_ours().max(num(engine.reach.confirmed()));
        if content.writer == Writer::Other && newest > ours && !stops {
            return Err(Law::OtherWriterMissed(key));
        }
        Ok(())
    }

    /// A maintenance listing that waits on an unjudged newest file must have a step of the engine
    /// coming that judges it: a staged file to put past the confirmed one, a listing owed, or a
    /// snapshot or bridge owed (`Actor::pending`, `Actor::bridge_due`), which the engine stages
    /// with no commit and puts.
    fn judgement_owed(&self) -> Result<(), Law> {
        let Some(engine) = self.engine.as_ref() else {
            return Ok(());
        };
        let newest = self.replica_newest();
        let Some((key, _)) = self.listed_tail(newest) else {
            return Ok(());
        };
        // Only a wait the held record makes is judged here, an id past what the ledger alone
        // takes as the engine's own. Within that bound the model's engine re-stages after a
        // drop without an event of its own, so what it owes there is not modelled.
        let past_ledger = txid(newest) > engine.reach.own_through(txid(engine.pos));
        let owner = engine.reach.owner(txid(newest), txid(engine.pos));
        if owner != Owner::Unjudged || !past_ledger {
            return Ok(());
        }
        let state = engine.reach.state();
        let listing = state != UploadState::At(state.confirmed());
        let after = if engine.snapshot {
            engine.pos.max(num(engine.reach.confirmed()))
        } else {
            engine.pos
        };
        let bridge = engine.reach.bridge_through(txid(after)).is_some();
        if listing || bridge || engine.snapshot || self.planned().is_some() {
            return Ok(());
        }
        Err(Law::JudgementNeverCome(key))
    }

    /// A maintenance listing that stops for another writer (`Actor::listing_untrusted`): only
    /// another writer's file may cause it. One that plans nothing changes nothing here.
    fn maintain(&mut self) -> Option<Result<(), Law>> {
        let engine = self.engine.as_ref()?;
        let newest = self.replica_newest();
        let owner = engine.reach.owner(txid(newest), txid(engine.pos));
        if owner != Owner::Foreign {
            return Some(Ok(()));
        }
        let (key, content) = self.listed_tail(newest)?;
        let reached = newest <= self.judged_ours();
        if content.writer == Writer::Own && !reached {
            // An earlier process's lost put at an id nothing of this process reaches: the
            // fail-safe stop docs/decisions/D495.md accepts.
            self.engine = None;
            self.refused = true;
            return Some(Ok(()));
        }
        Some(self.foreign(key))
    }

    /// What the simulator's judge takes as this process's own (`Runner::go_owed`): what it
    /// staged (no writer identity tells another writer's file from its own there), what a
    /// takeover record this process held or wrote reaches (a bridge's ids,
    /// `docs/decisions/D425.md`; a drop's, `docs/decisions/D351.md`), and what this process sent
    /// a put for. An id in doubt that none of these reaches is another writer's: an earlier
    /// process's lost put is not enough.
    fn judged_ours(&self) -> u64 {
        self.engine
            .as_ref()
            .map_or(0, |engine| engine.taken.max(engine.sent).max(engine.pos))
            .max(self.newest_staged())
    }

    /// A sync step: the next file, a bridge over an id in doubt.
    fn stage(&mut self) -> Option<Result<(), Law>> {
        let engine = self.engine.as_ref()?;
        let after = if engine.snapshot {
            engine.pos.max(num(engine.reach.confirmed()))
        } else {
            engine.pos
        };
        let key = match engine.reach.bridge_through(txid(after)) {
            Some(through) => (after.saturating_add(1), through.get()),
            None => (after.saturating_add(1), after.saturating_add(1)),
        };
        (key.1 <= MAX_ID).then_some(())?;
        if key.1 > key.0 {
            if key != (after.saturating_add(1), after.saturating_add(2)) {
                return Some(Err(Law::BridgeShape(key)));
            }
            // `Actor::vouch_bridge`.
            let through = txid(key.1)?;
            self.engine().reach.burn(through);
            if !self.engine().takeovers.covers(through) {
                self.write_record(key.1);
            }
        }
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
            self.engine().reach.asked(FileKey::new(Level::ZERO, range));
            let engine = self.engine();
            engine.sent = engine.sent.max(key.1);
        }
        if self.late.iter().any(|(late, was, put)| {
            *late == key && *was != content && (key.0 == key.1 || *put == Put::Replace)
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
                        self.late.push((key, content, Put::Replace));
                        self.late.sort();
                        self.late.dedup();
                        self.engine().reach.answered(list_first);
                        Ok(())
                    }
                    TakenRead::Relist => self.relist(key, list_first, true),
                }
            }
            Answer::Lost => {
                self.late.push((key, content, Put::Create));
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
        match self.list(list_first, bound, vouched, torn) {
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
    /// listing, which is taken again. Only a staged file above every key the replica lists is
    /// dropped here.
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
            return from > tip.max(self.replica_newest());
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
                let through = boot_drop_through(txid(tip), at(tip), at(local), at(from));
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
                let through = boot_drop_through(txid(tip), at(replica), at(local), at(from));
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
        let doubt = boot_doubt(txid(tip), txid(replica), txid(local), held);
        self.engine = Some(Engine {
            reach: ReplicaReach::booted(
                upload,
                doubt,
                txid(local).max(held.map(TakeoverRecord::txid)),
                held.map(TakeoverRecord::txid),
            ),
            takeovers,
            pos,
            snapshot,
            sent: 0,
            taken: self.record.unwrap_or(0),
        });
        Some(if tip > 0 { self.mine(tip) } else { Ok(()) })
    }

    /// The key `event` sends again with other content while an earlier put of it may still
    /// land: the accepted case of the second law, a bridge.
    fn resent_in_doubt(&self, event: Event) -> Option<Key> {
        let Event::Send(Answer::Ok | Answer::Lost | Answer::LostLanded | Answer::Taken(_)) = event
        else {
            return None;
        };
        let (key, content) = self.planned()?;
        let content = content?;
        self.late
            .iter()
            .any(|(late, was, _)| *late == key && *was != content)
            .then_some(key)
    }

    /// The key `event` lands a lost replace put at over other content, the key staged again
    /// with other content since the put was sent.
    fn late_replace_over_restaged(&self, event: Event) -> Option<Key> {
        let Event::Land(at) = event else {
            return None;
        };
        let (key, content, put) = *self.late.get(at)?;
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
            Event::Maintain,
            Event::CrashUnswept,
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
    /// The keys a bridge was sent again at with other content while a lost put of it may land.
    resent: BTreeSet<Key>,
    /// The keys a lost replace landed at over a key staged again with other content since.
    replaced: BTreeSet<Key>,
}

/// Takes every history of up to `depth` events from `start`, judging the three laws after each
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
                let judged = judged
                    .and_then(|()| after.maintenance_misses())
                    .and_then(|()| after.judgement_owed());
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
fn every_short_history_keeps_the_three_laws() {
    let explored = explore(World::new(), DEPTH);
    assert!(
        explored.histories > 10_000,
        "only {} histories",
        explored.histories
    );
    // The two edge histories the model judges rather than ends: a bridge sent again over the
    // empty replica (`1-2`) and over a non-empty one, each while a lost put of it may land.
    let resent = explored.resent;
    assert!(resent.contains(&(1, 2)), "{resent:?}");
    assert!(resent.iter().any(|key| key.0 > 1), "{resent:?}");
}

/// Runs `events` from a fresh world, each of which must be possible where it falls.
fn replay(events: &[Event]) -> Result<(), Law> {
    let mut world = World::new();
    for event in events {
        world
            .step(*event)
            .expect("an event the history cannot take")?;
        world.maintenance_misses()?;
        world.judgement_owed()?;
    }
    Ok(())
}

/// The history that found a running drop forgetting the id in doubt: two files staged, the
/// first put answered, the second put's answer lost, a restart, the second staged file lost
/// twice, a restart, the next file staged and put while the lost put of 2 may still land.
#[test]
fn a_put_in_doubt_survives_a_drop_and_two_restarts() {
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

/// A boot leaves id 2 in doubt: staging held 2 and the replica ends at 1, so a put of 2 may
/// still land. A drop of the staged file at 2 then takes the last local sign of that doubt.
/// Its record reaches the two ids the bridge takes, so the boot after a restart still finds 2
/// in doubt and bridges over it, and the put of 2 never meets new content under its key.
#[test]
fn a_drop_of_the_file_in_doubt_keeps_the_doubt_across_a_restart() {
    let doubt = boot_doubt(txid(1), txid(1), txid(2), None);
    assert_eq!(doubt, txid(2));
    let reach = ReplicaReach::booted(UploadState::At(txid(1)), doubt, txid(2), txid(2));
    let through = reach.drop_through(txid(2), txid(2).unwrap(), None);
    assert_eq!(through, txid(3));
    let record = through.map(TakeoverRecord::through);
    assert_eq!(boot_doubt(txid(1), txid(1), txid(1), record), txid(2));
}

/// The history that found the doubt forgotten past a torn tail: the bridge `1-2` and the next
/// file staged, the bridge put answered, the next put's answer lost, and a restart whose
/// listing reads the bridge torn (nothing confirmed) and drops the staged file at 3. Staging
/// held 3 past the listed tail, so 3 stays in doubt and the next file bridges over it.
#[test]
fn a_staged_file_past_a_tail_read_torn_stays_in_doubt() {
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
    // The drop's record keeps the doubt through a restart whose listing reads honestly.
    let restart = Event::Crash {
        wipe: false,
        torn: false,
        lose: false,
    };
    let after = [restart, Event::Stage, Event::Send(Answer::Ok)];
    assert_eq!(replay(&[start.as_slice(), &after].concat()), Ok(()));
    // The lost put lands while the torn tail is sent again: the id in doubt is the engine's own.
    let landed = [
        Event::Send(Answer::Lost),
        Event::Land(1),
        Event::List { torn: false },
    ];
    assert_eq!(replay(&[start.as_slice(), &landed].concat()), Ok(()));
}

/// Another writer's file at an id in doubt that nothing of this process reaches (no staged file,
/// no takeover record, no put of its own) must stop the engine at its next listing, as the
/// simulator judges (`Runner::go_owed`): over an empty replica before the first bridge, and
/// after the operator ran `lsr trust-local` over another writer's file and the boot came up
/// behind the replica (nightly-mix seeds 0x4ce526380841e3be and 0x4ce526380841e397 failed the
/// first version of docs/decisions/D438.md, which took every id in doubt as the engine's own).
#[test]
fn another_writers_file_at_an_id_in_doubt_nothing_holds_is_seen() {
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

/// The bridge `1-2` landed and confirmed, then read torn by a boot (nothing confirmed), its staged
/// copy lost twice: the snapshot after the drop is the bridge `1-2` again, with other content.
/// After another boot that reads the replica's `1-2` torn, the put of the new bridge is refused
/// as taken, and the relist finds the replica's `1-2` whole and other than staging: the engine's
/// own earlier bridge, at ids the takeover record it holds covers, never another writer's
/// (docs/decisions/D495.md).
#[test]
fn a_bridge_sent_again_over_its_own_landed_bridge_is_its_own() {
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

/// The bridge `1-2` landed and confirmed, the put of `3-3` lost, and a boot that reads `1-2` torn
/// drops the staged `3-3` (its record reaches 4) and then loses the staged `1-2`. The bridge
/// `1-2` is staged again, the lost `3-3` lands, and the new bridge's put is refused as taken.
/// The relist must judge the replica against the ledger's own reach, as the uploader's listing
/// does: `3-3` is the engine's own lost put, at an id in doubt its record reaches
/// (docs/decisions/D495.md).
#[test]
fn a_relist_after_a_refused_bridge_takes_its_own_lost_put_as_its_own() {
    let history = [
        Event::Stage,
        Event::Stage,
        Event::Send(Answer::Ok),
        Event::Send(Answer::Lost),
        Event::Crash {
            wipe: false,
            torn: true,
            lose: true,
        },
        Event::Drop,
        Event::Stage,
        Event::Land(0),
        Event::Send(Answer::Ok),
    ];
    assert_eq!(replay(&history), Ok(()));
}

/// Every short history after a bridge's replace put is lost (docs/decisions/D535.md). The bridge
/// `1-2` landed and confirmed, a boot read it torn and the staged copy was lost twice, the
/// bridge was staged again with other content, a second boot read the replica's `1-2` torn, and
/// the put of the new bridge was refused as taken: the read-back read the replica's object torn
/// and put the staged copy over it, its answer lost. The replace may land at any later step,
/// over the bridge staged a third time too, which the history from a fresh world reaches only
/// past [`DEPTH`]. No history may send that third bridge while the replace may land.
#[test]
fn every_short_history_after_a_lost_replace_of_a_bridge_keeps_the_three_laws() {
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
        explored.replaced.contains(&(1, 2)),
        "{:?}",
        explored.replaced
    );
}

/// A drop above the id in doubt leaves its staged file, which still shows the doubt at the next
/// boot: the record reaches no further than the engine's own reach.
#[test]
fn a_drop_above_the_file_in_doubt_burns_nothing() {
    let reach = ReplicaReach::booted(UploadState::At(txid(1)), txid(2), txid(3), txid(3));
    assert_eq!(reach.drop_through(txid(3), txid(3).unwrap(), None), txid(1));
}

/// The bridge `1-2`'s put loses its answer, a listing finds nothing, and a drop takes the staged
/// bridge (the record through 2 already covers it). A restart whose boot may not sweep open
/// uploads leaves the bridge's put to land after it, and a maintenance listing comes before
/// anything is staged. The held record covers 2: the file is the engine's own, and maintenance
/// must not stop for another writer over it.
#[test]
fn a_late_bridge_at_ids_the_held_record_covers_is_not_another_writers() {
    let history = [
        Event::Stage,
        Event::Send(Answer::Lost),
        Event::List { torn: false },
        Event::Drop,
        Event::CrashUnswept,
        Event::Land(0),
        Event::Maintain,
    ];
    assert_eq!(replay(&history), Ok(()));
}

/// The takeover record the boot held makes the bridge over the doubt, and nothing past it, this
/// engine's own to maintenance's listing: its second id is unjudged, the next one foreign. A
/// record that held only the id in doubt, or staging alone, leaves the second id foreign.
#[test]
fn the_held_record_reaches_its_own_ids_and_no_further() {
    let short = ReplicaReach::booted(UploadState::At(txid(3)), txid(4), txid(4), txid(4));
    assert_eq!(short.owner(txid(4), txid(3)), Owner::Unjudged);
    assert_eq!(short.owner(txid(5), txid(3)), Owner::Foreign);
    let staging_only = ReplicaReach::booted(UploadState::At(txid(3)), txid(4), txid(5), None);
    assert_eq!(staging_only.owner(txid(5), txid(3)), Owner::Foreign);
    for held in [5, 7] {
        let reach = ReplicaReach::booted(UploadState::At(txid(3)), txid(4), txid(held), txid(held));
        assert_eq!(reach.owner(txid(4), txid(3)), Owner::Unjudged);
        assert_eq!(reach.owner(txid(5), txid(3)), Owner::Unjudged);
        assert_eq!(reach.owner(txid(6), txid(3)), Owner::Foreign);
        assert_eq!(reach.owner(txid(3), txid(3)), Owner::Confirmed);
    }
}

/// Another writer's `1-1` lands before this engine's first file, a restart whose boot may not
/// sweep drops the staged copy (its record reaching 3, past the bridge over the doubt), and the
/// engine stages again. A second restart forgets the drop's vouch, the engine's put lands, and
/// the replica's tip is 2 with nothing owed. Another writer then puts 3. The record covers 3, but
/// no bridge the engine owes takes it and nothing will have the uploader judge it: maintenance
/// must stop for another writer, not wait.
#[test]
fn a_record_past_any_owed_bridge_leaves_another_writers_file_foreign() {
    let history = [
        Event::Stage,
        Event::OtherPut,
        Event::CrashUnswept,
        Event::Drop,
        Event::Stage,
        Event::CrashUnswept,
        Event::Send(Answer::Ok),
        Event::OtherPut,
        Event::Maintain,
    ];
    assert_eq!(replay(&history), Ok(()));
}
