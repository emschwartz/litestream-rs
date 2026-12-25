//! The engine's word on which of the replica's level-0 ids are its own.
//!
//! Every judgement of whose file the replica holds rests on one belief: what a listing or an
//! answered put confirmed, how far past that a put of this engine's may stand unconfirmed (an
//! answer lost, or a tail a listing judged torn), and which ids this engine's own drops took as
//! its own. [`ReplicaReach`] is its only holder: the fields are private, every reader is a
//! method, and every writer is a method named for the event that moves it.
//!
//! The durable half is the takeover record ([`crate::takeover`]), which a boot reads back; the
//! records the driver is asked to write, holds, and deletes live in [`Takeovers`], which a
//! rebuild keeps. A boot builds a new [`ReplicaReach`] from its listing.
//!
//! Two laws hold over every order of sends, answers, listings, drops, wipes, restarts,
//! another writer's puts and late landings (the exhaustive model in `tests`): a put of this
//! engine's is never judged another writer's, and another writer's file is never confirmed as
//! this engine's, but at an id of a put whose answer was lost and whose staged bytes a drop took
//! (`docs/decisions/D351.md`). A level-0 id is given new content again after a drop or a lost
//! staging directory, as Go does: a put of the old content still in flight may land under it
//! (`docs/decisions/D600.md`).

use lsr_ltx::Txid;

use crate::takeover::TakeoverRecord;
use crate::upload::{MayHaveLanded, UploadState};

/// Whose a listed id is, as far as this engine can tell without reading it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    /// Confirmed: a listing or an answered put showed this engine's own file there.
    Confirmed,
    /// This engine's own put may be there unconfirmed, or another writer's file: only the
    /// uploader tells the two apart, by the bytes.
    Unjudged,
    /// Past every id this engine staged, sent or took as its own: another writer's.
    Foreign,
}

/// What this engine believes of its own files on the replica (module doc). A rebuild and a
/// boot replace it whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReplicaReach {
    /// What a listing or an answered put confirmed, and whether a listing is owed first.
    upload: UploadState,
    /// The newest id the replica may hold this engine's own put of with nothing confirming it:
    /// one whose commit this engine asked for, whatever the answer, or a tail a listing judged
    /// torn and left for the staged copy to be put over. It only grows. Past it and what was
    /// confirmed, only puts whose answer was lost can be this engine's, since a boot's listing
    /// showed everything earlier processes put.
    sent: Option<Txid>,
    /// The newest id one of this engine's own drops vouched for, through the takeover record it
    /// kept first: the replica may hold those ids unconfirmed, so a listing never calls them
    /// another writer's, and one that finds them confirms them. Never an operator's or a boot's
    /// record.
    vouched: Option<Txid>,
}

impl ReplicaReach {
    /// Before a boot: nothing known, a listing first.
    pub(crate) const fn unknown() -> Self {
        Self {
            upload: UploadState::Unknown,
            sent: None,
            vouched: None,
        }
    }

    /// From `upload` alone, with nothing sent or vouched for: an uploader run outside an engine.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) const fn at(upload: UploadState) -> Self {
        Self {
            upload,
            sent: None,
            vouched: None,
        }
    }

    /// What a boot leaves: it ended at `upload`, and its listing's newest level-0 id was
    /// `listed` ([`Self::torn_tail`]).
    pub(crate) fn booted(upload: UploadState, listed: Option<Txid>) -> Self {
        Self {
            upload,
            sent: Self::torn_tail(upload, listed),
            vouched: None,
        }
    }

    /// The newest transaction a listing that ended at `state` showed, `newest`, when it is above
    /// what the listing confirmed: a tail it judged torn, which the engine takes for its own put,
    /// since it would write its staged copy over it.
    pub(crate) fn torn_tail(state: UploadState, newest: Option<Txid>) -> Option<Txid> {
        newest.filter(|newest| Some(*newest) > state.confirmed())
    }

    /// The same, with one of this engine's own drops having vouched for ids through `through`.
    #[cfg(test)]
    pub(crate) fn vouching(self, through: Txid) -> Self {
        Self {
            vouched: Some(through),
            ..self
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
    /// it staged, confirmed, sent (a torn tail among them, whose staged copy the boot that read it
    /// may have dropped: `docs/decisions/D731.md`), or took as its own by a drop.
    pub(crate) fn own_through(&self, staged: Option<Txid>) -> Option<Txid> {
        staged.max(self.own_reach()).max(self.vouched)
    }

    /// Whose a listing's newest id `listed` is, given the newest id this engine staged.
    pub(crate) fn owner(&self, listed: Option<Txid>, staged: Option<Txid>) -> Owner {
        if listed > self.own_through(staged) {
            Owner::Foreign
        } else if listed > self.confirmed() {
            Owner::Unjudged
        } else {
            Owner::Confirmed
        }
    }

    /// Whether one of this engine's own drops took `txid` as its own: an object there that
    /// differs from staging is its own earlier upload, never another writer's.
    pub(crate) fn vouches(&self, txid: Txid) -> bool {
        Some(txid) <= self.vouched
    }

    /// The newest id this engine's drops took as its own (see [`Self::vouches`]).
    pub(crate) const fn vouched(&self) -> Option<Txid> {
        self.vouched
    }

    /// What a running drop vouches for, given the newest staged `staged` and the drop's `cap`:
    /// what staging held, no further than this engine's own reach. A drop that reaches nothing
    /// on the replica needs no record.
    fn drop_through(&self, staged: Option<Txid>, cap: Option<Txid>) -> Option<Txid> {
        let staged = staged?;
        self.own_reach()
            .map(|reach| cap.map_or(staged, |cap| staged.min(cap)).min(reach))
    }

    /// An upload step ended at `state`: a put answered, a listing taken, or a failure that
    /// left the state as it says.
    pub(crate) fn answered(&mut self, state: UploadState) {
        self.upload = state;
    }

    /// This engine asked the store to commit a file: whatever the answer, the replica may now
    /// hold it.
    pub(crate) fn asked(&mut self, landed: MayHaveLanded) {
        self.sent = self.sent.max(Some(landed.key().range().max()));
    }

    /// A listing that ended at `state` showed `newest` as its newest transaction. A newest
    /// level-0 file above what it confirmed is a tail it judged torn: the replica holds an
    /// object there that the engine takes for its own put, since it would write its staged copy
    /// over it. Should that copy be lost first, the object is still the engine's own, and a
    /// drop's record must vouch for it, or the snapshot that replaces the copy takes its id and
    /// reads as another writer's.
    pub(crate) fn listed(&mut self, state: UploadState, newest: Option<Txid>) {
        self.sent = self.sent.max(Self::torn_tail(state, newest));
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
            through: self.drop_through(staged, cap),
        }
    }

    /// A drop from `from` failed and the staged files are still there: list first, from below
    /// `from`, so the listing judges them again before anything is uploaded.
    fn drop_failed(&mut self, from: Txid) {
        let confirmed = self.confirmed().min(from.prev());
        self.upload = UploadState::ListFirst { confirmed };
    }

    /// A running drop deleted the staged files from the vouch's id on. The ids it vouched for
    /// stay this engine's own, and a listing comes first, so the snapshot goes above what it
    /// finds.
    fn dropped(&mut self, vouch: Vouch) {
        self.vouched = self.vouched.max(vouch.through);
        let confirmed = self.confirmed();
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
}

impl Remember<'_> {
    /// The delete ended: `done` when every file is gone.
    pub(crate) fn ended(self, done: bool) {
        match self {
            Self::Ledger(reach, vouch) if done => reach.dropped(vouch),
            Self::Ledger(reach, vouch) => reach.drop_failed(vouch.from),
            Self::Record => {}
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
    /// covers is answered. It is the driver's one durable record, written over any spent one, so
    /// no delete is owed: one would take this record.
    pub(crate) fn remember(&mut self, record: TakeoverRecord) {
        self.spent = None;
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

#[cfg(test)]
mod tests;
