//! The engine's word on which of the replica's level-0 ids are its own.
//!
//! Every judgement of whose file the replica holds rests on one belief: what a listing or an
//! answered put confirmed, how far past that a put of this engine's may stand unconfirmed (an
//! answer lost), which ids this engine's own drops and bridges
//! took as its own, and the id a put may still land at after its process lost it. That belief
//! lived in five fields and six hand-written maxima and minima of them, and each defect it had
//! was one combiner that forgot one field. [`ReplicaReach`] is now its only holder: the fields are
//! private, every reader is a method, and every writer is a method named for the event that
//! moves it.
//!
//! The durable half is the takeover record ([`crate::takeover`]), which a boot reads back; the
//! records the driver is asked to write, holds, and deletes live in [`Takeovers`], which a
//! rebuild keeps. A boot builds a new [`ReplicaReach`] from its listing, what staging held and
//! the record ([`boot_doubt`], [`boot_drop_through`]).
//!
//! Three laws hold over every order of sends, answers, listings, drops, wipes, restarts,
//! another writer's puts and late landings (the exhaustive model in `tests`): a put of this
//! engine's is never judged another writer's; another writer's file is never confirmed as this
//! engine's, but at the ids this engine takes as its own by decision (an id in doubt and the
//! next, `docs/decisions/D425.md`, and an id of a put whose answer was lost and whose staged
//! bytes a drop took, `docs/decisions/D351.md`); and no key is sent while a put of it with
//! other content may still land. The model's exceptions are listed in
//! `docs/decisions/D427.md`; `docs/decisions/D495.md` brings in two faults on one key.

use lsr_ltx::{Txid, TxidRange};

use crate::layout::FileKey;
use crate::takeover::TakeoverRecord;
use crate::upload::UploadState;

/// Whose a listed id is, as far as this engine can tell without reading it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    /// Confirmed: a listing or an answered put showed this engine's own file there.
    Confirmed,
    /// This engine's own put may be there unconfirmed, or another writer's file: only the
    /// uploader tells the two apart, by the bytes. The owed bridge's second id that only the
    /// takeover record reaches is one (`ReplicaReach::held_bridge`): the record vouches it the
    /// engine's own, but not that the object is the file the engine put there.
    Unjudged,
    /// Past every id this engine staged, sent or took as its own, and past the owed bridge the
    /// takeover record reaches: another writer's.
    Foreign,
}

/// What this engine believes of its own files on the replica (module doc). A rebuild and a
/// boot replace it whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReplicaReach {
    /// What a listing or an answered put confirmed, and whether a listing is owed first.
    upload: UploadState,
    /// The newest id the replica may hold this engine's own put of with nothing confirming it:
    /// one whose commit this engine asked for, whatever the answer. A tail a listing judged
    /// torn needs no mark of its own: the boot that judged it finds its id in doubt, and a drop
    /// of its staged copy keeps the doubt (`Self::drop_through`). It only grows. Past it and what was
    /// confirmed, only puts whose answer was lost can be this engine's, since a boot's listing
    /// showed everything earlier processes put.
    sent: Option<Txid>,
    /// The newest id one of this engine's own drops vouched for, through the takeover record it
    /// kept first, or a bridge it is about to stage took as its own: the replica may hold those
    /// ids unconfirmed, so a listing never calls them another writer's, and one that finds them
    /// confirms them. Never an operator's or a boot's record.
    vouched: Option<Txid>,
    /// The newest id a put may still land at from this engine or a process before it, with
    /// content the replica does not hold as confirmed: the confirmed tip's next id, or one past
    /// a newer key the boot's listing read torn (`boot_doubt`). A step that would take an id
    /// through it takes that id and the next as one file, the bridge (`docs/decisions/D425.md`).
    doubt: Option<Txid>,
    /// The id in doubt when the staging the boot began with, or the takeover record it held,
    /// reached it: an earlier process of this engine may have put it, so a listing that shows it
    /// before the bridge does shows the engine's own file, not another writer's, even after a
    /// drop took the staged copy (a boot whose listing read the tail torn sends that tail again
    /// before it bridges). An id in doubt neither reached stays another writer's until the bridge
    /// takes it.
    staged_doubt: Option<Txid>,
    /// The bridge's second id over the doubt, when the takeover record the boot honoured reached
    /// it: an earlier process of this engine took the bridge's two ids as its own before a
    /// restart (`docs/decisions/D425.md`), so a listing that shows one shows the engine's own
    /// file, unjudged until the uploader reads it (`docs/decisions/D587.md`). Only maintenance's
    /// answer takes it, and only while the doubt is open: the bridge is owed then, and the step
    /// that puts it has the uploader judge the file. Staging that reached it is no such memory:
    /// a file staged there was never put as the bridge.
    held_bridge: Option<Txid>,
}

impl ReplicaReach {
    /// Before a boot: nothing known, a listing first.
    pub(crate) const fn unknown() -> Self {
        Self::at(UploadState::Unknown)
    }

    /// From `upload` alone, with nothing sent, vouched for or in doubt: an uploader run outside
    /// an engine.
    pub(crate) const fn at(upload: UploadState) -> Self {
        Self {
            upload,
            sent: None,
            vouched: None,
            doubt: None,
            staged_doubt: None,
            held_bridge: None,
        }
    }

    /// What a boot leaves: it ended at `upload`, and `doubt` is the id a put of an earlier
    /// process may still land at ([`boot_doubt`]), a tail its listing judged torn included;
    /// `held` is the newest id staging or the takeover record held when the boot began, and
    /// `record` the newest the record alone reached.
    pub(crate) fn booted(
        upload: UploadState,
        doubt: Option<Txid>,
        held: Option<Txid>,
        record: Option<Txid>,
    ) -> Self {
        Self {
            upload,
            sent: None,
            vouched: None,
            doubt,
            staged_doubt: doubt.filter(|doubt| Some(*doubt) <= held),
            held_bridge: doubt
                .and_then(Txid::next)
                .filter(|end| Some(*end) <= record),
        }
    }

    /// What the uploader plans from.
    pub(crate) const fn state(&self) -> UploadState {
        self.upload
    }

    /// The newest transaction the replica is confirmed to hold, if any is known.
    pub(crate) const fn confirmed(&self) -> Option<Txid> {
        self.upload.confirmed()
    }

    /// The newest id the replica may hold this engine's own put of: confirmed, or sent with
    /// nothing confirming it. A running drop's takeover record reaches this far and no further:
    /// an id past it is not this engine's on the replica, and a record that vouched for it
    /// would let another writer's file there pass the next boot.
    pub(crate) fn own_reach(&self) -> Option<Txid> {
        self.confirmed().max(self.sent)
    }

    /// The newest id a listing may show as this engine's own, given the newest it staged: what
    /// it staged, confirmed, or took as its own by a drop or a bridge, or the id in doubt that
    /// staging held when the boot began (`Self::staged_doubt`).
    pub(crate) fn own_through(&self, staged: Option<Txid>) -> Option<Txid> {
        staged
            .max(self.confirmed())
            .max(self.vouched)
            .max(self.staged_doubt)
    }

    /// Whose a listing's newest id `listed` is, given the newest id this engine staged. Past what
    /// the ledger holds, the bridge the boot found the takeover record reaching is the engine's
    /// own too while it is owed (`Self::held_bridge`), as `Actor::diverged` takes it
    /// (`docs/decisions/D495.md`); an id the record covers past that is another writer's here,
    /// since no step the engine owes would have the uploader judge it.
    pub(crate) fn owner(&self, listed: Option<Txid>, staged: Option<Txid>) -> Owner {
        let held_bridge = self.held_bridge.filter(|_| self.doubt_open());
        if listed > self.own_through(staged).max(held_bridge) {
            Owner::Foreign
        } else if listed > self.confirmed() {
            Owner::Unjudged
        } else {
            Owner::Confirmed
        }
    }

    /// Whether one of this engine's own drops or bridges took `txid` as its own: an object there
    /// that differs from staging is its own earlier upload, never another writer's.
    pub(crate) fn vouches(&self, txid: Txid) -> bool {
        Some(txid) <= self.vouched
    }

    /// The newest id this engine's drops and bridges took as its own (see [`Self::vouches`]).
    pub(crate) const fn vouched(&self) -> Option<Txid> {
        self.vouched
    }

    /// Whether a file after `after` (`None`: the replica's first file) takes an id a put may
    /// still land at.
    pub(crate) fn burns(&self, after: Option<Txid>) -> bool {
        next_after(after).is_some_and(|id| Some(id) <= self.doubt)
    }

    /// The newest id a bridge after `after` takes, when the file after `after` is one: the two
    /// ids become this engine's own before it is staged.
    pub(crate) fn bridge_through(&self, after: Option<Txid>) -> Option<Txid> {
        if !self.burns(after) {
            return None;
        }
        next_after(after).and_then(Txid::next)
    }

    /// Whether an id in doubt is not yet bridged over on the replica.
    pub(crate) fn doubt_open(&self) -> bool {
        self.doubt > self.confirmed()
    }

    /// The ids between the confirmed tip and the one in doubt while it is open: maintenance
    /// plans without the level-0 files that end there (`docs/decisions/D425.md`).
    pub(crate) fn hidden(&self) -> Option<TxidRange> {
        let doubt = self.doubt.filter(|_| self.doubt_open())?;
        TxidRange::new(next_after(self.confirmed())?, doubt)
    }

    /// What a running drop of the staged files from `from` on vouches for, given the newest
    /// staged `staged` and the drop's `cap`: what staging held, no further than this engine's
    /// own reach. A drop that takes the staged file at the id in doubt reaches the two ids the
    /// bridge takes too, as a boot's drop does ([`boot_drop_through`]): staging no longer shows
    /// the doubt, and the next boot remembers it only by a record past the replica's tip. A drop
    /// that reaches nothing on the replica needs no record.
    fn drop_through(&self, staged: Option<Txid>, from: Txid, cap: Option<Txid>) -> Option<Txid> {
        let staged = staged?;
        let held = self
            .own_reach()
            .map(|reach| cap.map_or(staged, |cap| staged.min(cap)).min(reach));
        let burned = self
            .doubt
            .filter(|doubt| self.doubt_open() && from <= *doubt && staged >= *doubt)
            .and_then(Txid::next);
        held.max(burned)
    }

    /// An upload step ended at `state`: a put answered, a listing taken, or a failure that
    /// left the state as it says.
    pub(crate) fn answered(&mut self, state: UploadState) {
        self.upload = state;
    }

    /// This engine asked the store to commit `key`: whatever the answer, the replica may now
    /// hold it.
    pub(crate) fn asked(&mut self, key: FileKey) {
        self.sent = self.sent.max(Some(key.range().max()));
    }

    /// What the replica was known to hold is gone from it: a listing first, from nothing.
    pub(crate) fn relist(&mut self) {
        self.upload = UploadState::ListFirst { confirmed: None };
    }

    /// What a running drop of the staged files from `from` on vouches for, to be kept in a
    /// takeover record before the delete and handed back to the ledger by it ([`Remember`]).
    pub(crate) fn vouch_drop(&self, staged: Option<Txid>, from: Txid, cap: Option<Txid>) -> Vouch {
        Vouch {
            from,
            through: self.drop_through(staged, from, cap),
        }
    }

    /// A drop from `from` failed and the staged files are still there: list first, from below
    /// `from`, so the listing judges them again before anything is uploaded.
    fn drop_failed(&mut self, from: Txid) {
        let confirmed = self.confirmed().min(from.prev());
        self.upload = UploadState::ListFirst { confirmed };
    }

    /// Before a bridge through `through` is staged: its ids are this engine's own, so a stale
    /// bridge of a process before that lands first is its own earlier upload.
    pub(crate) fn burn(&mut self, through: Txid) {
        self.vouched = self.vouched.max(Some(through));
    }

    /// A running drop deleted the staged files from the vouch's id on. The ids it vouched for
    /// stay this engine's own; the file at its first id may be on its way to the replica, so no
    /// new content takes that id unless a listing shows the put landed; and a listing comes
    /// first, so the snapshot goes above what it finds.
    fn dropped(&mut self, vouch: Vouch) {
        let Vouch {
            from,
            through: vouched,
        } = vouch;
        self.vouched = self.vouched.max(vouched);
        let confirmed = self.confirmed();
        let sent = Some(from).filter(|from| Some(*from) <= vouched && Some(*from) > confirmed);
        self.doubt = self.doubt.max(sent);
        if self.vouched > confirmed {
            self.upload = UploadState::ListFirst { confirmed };
        }
    }
}

/// What a running drop vouches for ([`ReplicaReach::vouch_drop`]): how far its takeover record
/// must reach before the delete, and what the ledger learns from the delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Vouch {
    from: Txid,
    through: Option<Txid>,
}

impl Vouch {
    /// The newest id the drop vouches for; `None` when it reaches nothing on the replica.
    pub(crate) const fn through(self) -> Option<Txid> {
        self.through
    }
}

/// Where a delete of staged files leaves what it vouched for. [`crate::upload::drop_staged_from`]
/// takes one and hands it its outcome, and the ledger's drop writers are private to this module,
/// so a running drop cannot delete staged files without the ledger learning it.
#[derive(Debug)]
pub(crate) enum Remember<'a> {
    /// A running drop: the ledger learns what it vouched for once the files are gone, and that
    /// they are still there when the delete fails.
    Ledger(&'a mut ReplicaReach, Vouch),
    /// A boot's drop: the takeover record its gate asked for first keeps it, and the engine the
    /// boot builds starts from that record.
    Record,
    /// A local course's drop: nothing staged on it was ever uploaded.
    NothingSent,
}

impl Remember<'_> {
    /// The delete ended: `done` when every file is gone.
    pub(crate) fn ended(self, done: bool) {
        match self {
            Self::Ledger(reach, vouch) if done => reach.dropped(vouch),
            Self::Ledger(reach, vouch) => reach.drop_failed(vouch.from),
            Self::Record | Self::NothingSent => {}
        }
    }
}

/// The takeover records of this process: the one held, the one the engine asked its driver
/// to write, and one it spent and asked the driver to delete. A rebuild keeps them but the ask.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Takeovers {
    held: Option<TakeoverRecord>,
    wanted: Option<TakeoverRecord>,
    spent: Option<TakeoverRecord>,
}

impl Takeovers {
    /// The record a boot may build on.
    pub(crate) const fn held(&self) -> Option<TakeoverRecord> {
        self.held
    }

    /// Whether the held record covers `txid`.
    pub(crate) fn covers(&self, txid: Txid) -> bool {
        self.held.is_some_and(|held| held.covers(txid))
    }

    /// The driver handed in `record`: the newer of it and the one held stands, and an ask it
    /// covers is answered.
    pub(crate) fn remember(&mut self, record: TakeoverRecord) {
        let held = self.held.filter(|held| held.txid() > record.txid());
        self.held = Some(held.unwrap_or(record));
        if self
            .wanted
            .is_some_and(|wanted| record.covers(wanted.txid()))
        {
            self.wanted = None;
        }
    }

    /// The record the engine asked for and has not been handed.
    pub(crate) const fn wanted(&self) -> Option<TakeoverRecord> {
        self.wanted
    }

    /// Asks for `record`; true when it was asked already and not handed back, so the driver
    /// could not write it (the ask is withdrawn, to be made again after a backoff).
    pub(crate) fn want(&mut self, record: TakeoverRecord) -> bool {
        if self.wanted.take() == Some(record) {
            return true;
        }
        self.wanted = Some(record);
        false
    }

    /// The record spent and not yet deleted.
    pub(crate) const fn spent(&self) -> Option<TakeoverRecord> {
        self.spent
    }

    /// The driver deleted `record`.
    pub(crate) fn forget(&mut self, record: TakeoverRecord) {
        if self.spent == Some(record) {
            self.spent = None;
        }
    }

    /// This engine's put of `txid` is confirmed: a held record below it is spent. It vouches
    /// only for replica files through its transaction, and the replica now holds this engine's
    /// own file above it, so kept it would vouch for a file another writer puts at one of its
    /// ids after a rollback. A put of a covered transaction spends nothing.
    pub(crate) fn spend(&mut self, txid: Txid) {
        if let Some(held) = self.held.filter(|held| txid > held.txid()) {
            self.held = None;
            self.spent = Some(held);
        }
    }

    /// What a rebuilt engine starts with: it boots again and asks again for what it needs.
    pub(crate) const fn rebuilt(&self) -> Self {
        Self {
            wanted: None,
            ..*self
        }
    }
}

/// The id after `after`, the first id when `after` is `None`.
fn next_after(after: Option<Txid>) -> Option<Txid> {
    after.map_or(Some(Txid::MIN), Txid::next)
}

/// The newest id a put of an earlier process may still land at, given the replica's confirmed
/// tip `tip`, the newest level-0 id the boot's listing showed (`listed`, past `tip` when the
/// listing judged that file torn), the newest staged one when the boot began (`local`) and the
/// held record (`None` too when the configuration checks nothing). An id is in doubt past
/// either end, the confirmed one and the listed one, when staging did not end there (it held a
/// file past it, which may have been sent, is behind it, or is new) or the record reaches past
/// it (a drop's memory). Staging that ends exactly at the end shows nothing was sent past it: a
/// file is staged and synced before its put. A torn tail is in doubt itself: the first id past
/// the confirmed tip. Judging only the confirmed tip forgot a staged file past a torn tail,
/// whose put may be in flight. Over an empty replica it is always id 1: nothing tells a first
/// start from one whose process before it lost its staging with a put of `1-1` in flight, so
/// every replica's first file is the bridge `1-2` (`docs/decisions/D431.md`).
pub(crate) fn boot_doubt(
    tip: Option<Txid>,
    listed: Option<Txid>,
    local: Option<Txid>,
    record: Option<TakeoverRecord>,
) -> Option<Txid> {
    let past = |end: Txid| {
        let remembered = record.is_some_and(|record| record.txid() > end);
        (local != Some(end) || remembered)
            .then(|| end.next())
            .flatten()
    };
    let Some(listed) = listed.max(tip) else {
        return Some(Txid::MIN);
    };
    let confirmed = match tip {
        Some(tip) => past(tip),
        None => Some(Txid::MIN),
    };
    confirmed.max(past(listed))
}

/// What a boot's drop of staged files from `from` vouches for: the newest staged transaction
/// when the boot began (`local`), capped at the replica's newest key `replica` (pending files
/// above every replica key vouch for nothing there). A drop that takes the staged file at the
/// next id after the confirmed `tip`, or after `replica` (a newer key the listing judged
/// torn), may leave a put of it in flight: the record then reaches the id after it too, the two
/// ids the bridge takes (`docs/decisions/D425.md`), so the next boot remembers the doubt and
/// takes a stale bridge that lands first as its own.
pub(crate) fn boot_drop_through(tip: Option<Txid>, replica: Txid, local: Txid, from: Txid) -> Txid {
    let burn = |end: Txid| {
        end.next()
            .filter(|next| from <= *next && local >= *next)
            .and_then(Txid::next)
    };
    let burned = tip.and_then(burn).max(burn(replica));
    let held = replica.min(local);
    burned.map_or(held, |burned| burned.max(held))
}

#[cfg(test)]
mod tests;
