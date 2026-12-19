//! The transactions another writer's files taint, and what the judges found there.
//!
//! The law the simulator's other writer follows (`crate::go_writer`): a second correct
//! replicator of the same database that numbers from the bucket's tip when it starts, puts
//! without a condition, and compacts what the bucket lists, taking its own copy of a file where
//! it has one. That is Go Litestream: `WriteLTXFile` sends no `If-None-Match`
//! (`.upstream/litestream/s3/replica_client.go`, only `s3/leaser.go` uses one), and its
//! compactor lists the source level from the replica and opens its local copy first, else the
//! bucket's object (`.upstream/litestream/compactor.go`).
//!
//! Neither writer's files carry anything a restore could tell them apart by: no database
//! checksum (`tracked: false` here, `HeaderFlagNoChecksum` in Go), no writer identity, and a
//! listing gives key, size and time only. So once the other writer has put a file, a
//! point-in-time restore of a transaction it may have touched can exit 0 with a state the
//! application never had, whatever the engine does after (issue #346,
//! `docs/decisions/D321.md` ruling b). The judges hold that range, and only it, to less:
//!
//! - **The range.** From the lowest level-0 transaction the other writer ever put, up to the
//!   newest transaction of the first snapshot the engine writes after the operator resolved the
//!   stop (`lsr trust-local` and a restart) that reaches the range, that transaction included: a file the other writer
//!   put at the same transaction still stands beside the snapshot, and a restore may take
//!   either. With no resolution it never ends. Targets outside
//!   it are judged at full strictness and counted as clean.
//! - **Inside it** a restore is sound (a state the application committed), refused (a typed
//!   refusal), or wrong. The excuse for wrong is the engine's own signal by its deadline: a
//!   running engine whose whole listing shows a file of the other writer's it can tell from its
//!   own stops with `StopCause::OtherWriter` in that tick, or the run fails
//!   (`Violation::OtherWriterMissed`, judged at every tick while the engine that saw the writer
//!   start runs). A wrong restore judged before that deadline is counted apart, as is one the
//!   engine could never see: a put over at the same length, or a file an earlier process put
//!   (`docs/decisions/D321.md`, the misses the owner accepted).
//!
//! Every verdict is counted, so a night that never produces a wrong restore shows that the
//! model cannot express the issue, and one that judges no clean target shows the range ate the
//! run.

use std::cell::Cell;
use std::collections::BTreeSet;
use std::ops::Range;

use lsr_core::{Level, RestoreTarget};
use lsr_ltx::Txid;

use crate::reach::Reach;
use crate::store::{RecorderEvent, RecorderLog};

/// What another writer's files have tainted so far.
#[derive(Debug, Default)]
pub struct Taint {
    from: Option<Txid>,
    resolved_at: Option<usize>,
    late: BTreeSet<usize>,
    signalled: bool,
    sound: Cell<u64>,
    refused: Cell<u64>,
    wrong: Cell<u64>,
    unsignalled: Cell<u64>,
    clean: Cell<u64>,
    corrupt: Cell<u64>,
    corrupt_judged: Cell<u64>,
}

/// The tainted range as the judges see it at one check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    from: Txid,
    until: Option<Txid>,
    signalled: bool,
}

/// What a restore inside the range came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// A state the application committed.
    Sound,
    /// A typed refusal.
    Refused,
    /// A state the application never had.
    Wrong,
}

impl Taint {
    /// Another writer put a file whose transactions start at `txid`: the range reaches it,
    /// and a resolution before it no longer ends the range.
    pub fn put(&mut self, txid: Txid) {
        self.from = Some(self.from.map_or(txid, |from| from.min(txid)));
        self.resolved_at = None;
    }

    /// The engine stopped for another writer.
    pub fn signal(&mut self) {
        if self.from.is_some() {
            self.signalled = true;
        }
    }

    /// The operator resolved the stop when the replica's recorder held `at` events: the first
    /// snapshot the engine puts from then on ends the range.
    pub fn resolve(&mut self, at: usize) {
        if self.from.is_some() && self.resolved_at.is_none() {
            self.resolved_at = Some(at);
        }
    }

    /// The replica's recorder holds requests that landed late at `at`. They may have been sent before
    /// the stop was resolved, so a snapshot among them does not end the range.
    pub fn landed_late(&mut self, at: Range<usize>) {
        self.late.extend(at);
    }

    /// The range at this moment, by what the replica's recorder holds; `None` while no other
    /// writer has put anything.
    #[must_use]
    pub fn span(&self, recorder: &RecorderLog) -> Option<Span> {
        let from = self.from?;
        let until = self.resolved_at.and_then(|at| {
            recorder
                .events()
                .iter()
                .enumerate()
                .skip(at)
                .filter(|(position, _)| !self.late.contains(position))
                .find_map(|(_, event)| match event {
                    // One that ends below the range says nothing of the files in it.
                    RecorderEvent::Put { key, .. } if key.level() == Level::SNAPSHOT => {
                        Some(key.range().max()).filter(|end| *end >= from)
                    }
                    RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                })
        });
        Some(Span {
            from,
            until,
            signalled: self.signalled,
        })
    }

    /// Counts a target judged at full strictness while a range exists.
    pub fn clean(&self) {
        bump(&self.clean);
    }

    /// Counts a degraded `RemoteCorrupt` excused because a file of the other writer stands on
    /// the replica (`docs/decisions/D439.md`).
    pub fn corrupt_excused(&self) {
        bump(&self.corrupt);
    }

    /// Counts a degraded `RemoteCorrupt` of maintenance's whose merge named an input, judged
    /// for that excuse whatever the verdict (`docs/decisions/D459.md`).
    pub fn corrupt_judged(&self) {
        bump(&self.corrupt_judged);
    }

    /// Counts `verdict` for a restore inside `span`.
    pub fn judge(&self, span: Span, verdict: Verdict) {
        match verdict {
            Verdict::Sound => bump(&self.sound),
            Verdict::Refused => bump(&self.refused),
            Verdict::Wrong if span.signalled => bump(&self.wrong),
            Verdict::Wrong => bump(&self.unsignalled),
        }
    }

    /// Adds the counts to `reach`.
    pub fn tally(&self, reach: &mut Reach) {
        reach.add("second_writer.tainted.sound", self.sound.get());
        reach.add("second_writer.tainted.refused", self.refused.get());
        reach.add("second_writer.tainted.wrong", self.wrong.get());
        reach.add(
            "second_writer.tainted.wrong_unsignalled",
            self.unsignalled.get(),
        );
        reach.add("second_writer.clean_judged", self.clean.get());
        reach.add("second_writer.remote_corrupt_excused", self.corrupt.get());
        reach.add(
            "second_writer.remote_corrupt_judged",
            self.corrupt_judged.get(),
        );
    }
}

impl Span {
    /// Whether the range has no end yet: the operator never resolved the stop, so another
    /// writer's files may still stand at the replica's tip.
    #[must_use]
    pub const fn open(self) -> bool {
        self.until.is_none()
    }

    /// Whether `txid` lies inside the range.
    #[must_use]
    pub fn holds(self, txid: Txid) -> bool {
        txid >= self.from && self.until.is_none_or(|until| txid <= until)
    }

    /// Whether any transaction of `range` lies inside the range: a file another writer may
    /// have put, or that the engine built from one.
    #[must_use]
    pub fn touches(self, range: lsr_ltx::TxidRange) -> bool {
        range.max() >= self.from && self.until.is_none_or(|until| range.min() <= until)
    }

    /// Whether a restore of `target` that reached `reached` lies inside the range: by the
    /// transaction it reached, or by the one it asked for.
    #[must_use]
    pub fn holds_target(self, target: RestoreTarget, reached: Option<Txid>) -> bool {
        let asked = match target {
            RestoreTarget::Txid(txid) => Some(txid),
            RestoreTarget::Latest | RestoreTarget::AsOf(_) => None,
        };
        asked
            .into_iter()
            .chain(reached)
            .any(|txid| self.holds(txid))
    }
}

fn bump(count: &Cell<u64>) {
    count.set(count.get().saturating_add(1));
}

#[cfg(test)]
mod tests {
    use super::{Span, Taint};
    use crate::remote::LateChange;
    use crate::store::RecorderLog;
    use lsr_core::{FileKey, Level, WriteMode};
    use lsr_ltx::{Txid, TxidRange};

    fn snapshot(through: u64) -> LateChange {
        let txid = |n| Txid::new(n).unwrap();
        let range = TxidRange::new(txid(1), txid(through)).unwrap();
        let key = FileKey::new(Level::SNAPSHOT, range);
        (key, Some((Vec::new(), None, WriteMode::New)))
    }

    /// A bucket rollback can leave another writer's file 3 above a replica whose own files end at 2:
    /// a snapshot that ends at 2 leaves the range open, and one that reaches it ends it
    /// (docs/decisions/D728.md).
    #[test]
    fn a_snapshot_that_ends_below_the_range_does_not_end_it() {
        let log = RecorderLog::default();
        let mut taint = Taint::default();
        taint.put(Txid::new(3).unwrap());
        taint.resolve(0);
        log.landed_late(vec![snapshot(2)]);
        let span = taint.span(&log).unwrap();
        assert!(span.open() && span.holds(Txid::new(3).unwrap()));
        log.landed_late(vec![snapshot(3)]);
        let span = taint.span(&log).unwrap();
        assert!(!span.open() && span.holds(Txid::new(3).unwrap()));
        assert!(!span.holds(Txid::new(4).unwrap()));
    }

    /// A snapshot sent before the stop was resolved says nothing about what followed, so the
    /// range stays open until one that did not land late.
    #[test]
    fn a_snapshot_that_lands_late_does_not_end_the_range() {
        let log = RecorderLog::default();
        let mut taint = Taint::default();
        taint.put(Txid::new(3).unwrap());
        taint.resolve(0);
        log.landed_late(vec![snapshot(2)]);
        taint.landed_late(0..1);
        assert!(taint.span(&log).is_some_and(Span::open));
        log.landed_late(vec![snapshot(5)]);
        let span = taint.span(&log).unwrap();
        assert!(!span.open() && span.holds(Txid::new(5).unwrap()));
        assert!(!span.holds(Txid::new(6).unwrap()));
    }
}
