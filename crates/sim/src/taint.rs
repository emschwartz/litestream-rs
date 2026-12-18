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
//!   newest transaction of the lowest standing snapshot the engine read from its database after
//!   the other writer's last put and at or past the newest transaction of its files, that
//!   transaction included: a file the other writer put at the same transaction still stands beside
//!   the snapshot, and a restore may take either. A restore past the snapshot starts from it and
//!   reads only the engine's own later files, unless a merged file reaches from at or below the
//!   snapshot's end to past it: that one may hold the other writer's pages, and a restore lays them
//!   over the snapshot. A snapshot ends nothing while such a file stands, nor once it is deleted.
//!   It takes no operator: an engine that went on without seeing the writer, or a fresh one, ends
//!   the range the same way (`docs/decisions/D717.md`). Targets outside it are judged at full
//!   strictness and counted as clean.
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
use std::collections::{BTreeMap, BTreeSet};

use lsr_core::{FileKey, Level, RestoreTarget};
use lsr_ltx::{Timestamp, Txid, TxidRange};

use crate::reach::Reach;
use crate::store::{RecorderEvent, RecorderLog};

/// What another writer's files have tainted so far.
#[derive(Debug, Default)]
pub struct Taint {
    // The other writer's files so far: the lowest and the newest transaction among them, and the
    // recorder's length at the last put.
    put: Option<(Txid, Txid, usize)>,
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
    // When the snapshot that ends the range was made.
    ended: Option<Timestamp>,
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
    /// Another writer put a file of `range` when the replica's recorder held `at` events: the
    /// tainted range reaches it, and a snapshot put before it no longer ends the range.
    pub fn put(&mut self, range: TxidRange, at: usize) {
        let (from, top) = self
            .put
            .map_or((range.min(), range.max()), |(from, top, _)| {
                (from.min(range.min()), top.max(range.max()))
            });
        self.put = Some((from, top, at));
    }

    /// The engine stopped for another writer.
    pub fn signal(&mut self) {
        if self.put.is_some() {
            self.signalled = true;
        }
    }

    /// The range at this moment, by what the replica's recorder holds; `None` while no other
    /// writer has put anything.
    #[must_use]
    pub fn span(&self, recorder: &RecorderLog) -> Option<Span> {
        let (from, top, last) = self.put?;
        // A snapshot that landed late may have been sent before the other writer's last put, and the
        // engine deletes one the store reported wrong: neither counts.
        let doubted = recorder.doubted_puts();
        let merged = standing_merged(recorder);
        // The snapshots the engine has put and not deleted, and when it made each one that it read
        // from the database past the other writer's files. With none held, the next one may be merged from
        // level 0 (docs/decisions/D205.md), the other writer's files among its inputs. One deleted
        // since ends nothing: a restore past it starts below it again.
        let mut held: BTreeMap<FileKey, Option<Timestamp>> = BTreeMap::new();
        for (position, event) in recorder.events().iter().enumerate() {
            match event {
                RecorderEvent::Put {
                    key, created_at, ..
                } => {
                    if key.level() == Level::SNAPSHOT && !doubted.contains(&position) {
                        let past = position >= last && key.range().max() >= top && !held.is_empty();
                        held.insert(*key, past.then_some(*created_at));
                    }
                }
                RecorderEvent::Delete { keys, .. } => held.retain(|key, _| !keys.contains(key)),
            }
        }
        let end = held
            .iter()
            .filter_map(|(key, made)| made.map(|made| (key.range().max(), made)))
            .filter(|(through, _)| {
                !merged
                    .iter()
                    .any(|file| file.min() <= *through && *through < file.max())
            })
            .min();
        Some(Span {
            from,
            until: end.map(|(through, _)| through),
            ended: end.map(|(_, made)| made),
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
    /// Whether the range has no end yet: another writer's files may still stand at the replica's
    /// tip.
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
    pub fn touches(self, range: TxidRange) -> bool {
        range.max() >= self.from && self.until.is_none_or(|until| range.min() <= until)
    }

    /// Whether a restore of `target` that reached `reached` lies inside the range: by the
    /// transaction it reached, or by the one it asked for. A restore as of an instant no later than
    /// the snapshot that ends the range cannot start from it, however far it reaches: after the
    /// clock went back, the files past the snapshot may be stamped before it.
    #[must_use]
    pub fn holds_target(self, target: RestoreTarget, reached: Option<Txid>) -> bool {
        let asked = match target {
            RestoreTarget::Txid(txid) => Some(txid),
            RestoreTarget::AsOf(instant) if self.ended.is_some_and(|made| instant <= made) => {
                return reached.is_some_and(|reached| reached >= self.from);
            }
            RestoreTarget::Latest | RestoreTarget::AsOf(_) => None,
        };
        asked
            .into_iter()
            .chain(reached)
            .any(|txid| self.holds(txid))
    }
}

/// The ranges of the merged files the engine has put and not deleted.
fn standing_merged(recorder: &RecorderLog) -> Vec<TxidRange> {
    let mut standing = BTreeSet::new();
    for event in &recorder.events() {
        match event {
            RecorderEvent::Put { key, .. } => {
                if key.level() != Level::ZERO && key.level() != Level::SNAPSHOT {
                    standing.insert(*key);
                }
            }
            RecorderEvent::Delete { keys, .. } => standing.retain(|key| !keys.contains(key)),
        }
    }
    standing.iter().map(FileKey::range).collect()
}

fn bump(count: &Cell<u64>) {
    count.set(count.get().saturating_add(1));
}

#[cfg(test)]
mod tests {
    use super::{Span, Taint};
    use crate::remote::LateChange;
    use crate::store::RecorderLog;
    use lsr_core::{FileKey, Level, RestoreTarget, WriteMode};
    use lsr_ltx::{Timestamp, Txid, TxidRange};

    fn snapshot(through: u64) -> LateChange {
        let txid = |n| Txid::new(n).unwrap();
        let range = TxidRange::new(txid(1), txid(through)).unwrap();
        let key = FileKey::new(Level::SNAPSHOT, range);
        (key, Some((Vec::new(), None, WriteMode::New)))
    }

    fn range(min: u64, max: u64) -> TxidRange {
        TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap()
    }

    /// A log that holds a first snapshot, and another writer's files 3 to 5 put after it.
    fn tainted() -> (RecorderLog, Taint) {
        let log = RecorderLog::default();
        log.answered(vec![snapshot(1)]);
        let mut taint = Taint::default();
        for id in 3..=5 {
            taint.put(range(id, id), log.len());
        }
        assert!(taint.span(&log).is_some_and(Span::open));
        (log, taint)
    }

    /// A snapshot sent before the other writer's last put says nothing about what followed, so the
    /// range stays open until one that did not land late.
    #[test]
    fn a_snapshot_that_lands_late_does_not_end_the_range() {
        let (log, taint) = tainted();
        log.landed_late(vec![snapshot(5)]);
        assert!(taint.span(&log).is_some_and(Span::open));
        log.answered(vec![snapshot(6)]);
        let span = taint.span(&log).unwrap();
        assert!(!span.open() && span.holds(Txid::new(6).unwrap()));
        assert!(!span.holds(Txid::new(7).unwrap()));
    }

    /// The engine deletes a snapshot the store reported wrong, and restores start below it again.
    #[test]
    fn a_snapshot_the_store_reported_wrong_does_not_end_the_range() {
        let (log, taint) = tainted();
        log.answered(vec![snapshot(6)]);
        log.doubt_newest_put(&snapshot(6).0);
        assert!(taint.span(&log).is_some_and(Span::open));
        log.answered(vec![(snapshot(6).0, None), snapshot(8)]);
        let span = taint.span(&log).unwrap();
        assert!(span.holds(Txid::new(8).unwrap()) && !span.holds(Txid::new(9).unwrap()));
    }

    /// The range ends with no operator, at the first snapshot that reaches the other writer's
    /// newest file; a later put of the writer's opens it again.
    #[test]
    fn a_snapshot_past_the_other_writers_files_ends_the_range() {
        let (log, mut taint) = tainted();
        log.answered(vec![snapshot(4)]);
        assert!(taint.span(&log).is_some_and(Span::open), "short of file 5");
        log.answered(vec![snapshot(5)]);
        let span = taint.span(&log).unwrap();
        assert!(span.holds(Txid::new(5).unwrap()) && !span.holds(Txid::new(6).unwrap()));
        taint.put(range(7, 7), log.len());
        assert!(taint.span(&log).is_some_and(Span::open));
    }

    /// A merged file across the snapshot's end may hold the other writer's pages, which a restore
    /// lays over the snapshot: the range ends once it is gone, or at a snapshot that covers it.
    #[test]
    fn a_merged_file_across_the_snapshots_end_keeps_the_range_open() {
        let merged = |min, max| FileKey::new(Level::new(1).unwrap(), range(min, max));
        let put = |key| (key, Some((Vec::new(), None, WriteMode::New)));
        let (log, taint) = tainted();
        log.answered(vec![snapshot(6), put(merged(1, 6)), put(merged(7, 9))]);
        assert!(!taint.span(&log).is_some_and(Span::open), "none across it");
        log.answered(vec![put(merged(5, 8))]);
        assert!(taint.span(&log).is_some_and(Span::open));
        log.answered(vec![snapshot(9)]);
        let span = taint.span(&log).unwrap();
        assert!(span.holds(Txid::new(9).unwrap()) && !span.holds(Txid::new(10).unwrap()));
        log.answered(vec![(merged(5, 8), None)]);
        let span = taint.span(&log).unwrap();
        assert!(span.holds(Txid::new(6).unwrap()) && !span.holds(Txid::new(7).unwrap()));
    }

    /// Once retention deletes the snapshot that ended the range, a restore just past it starts from
    /// the files below, the other writer's among them: the next snapshot that stands ends it.
    #[test]
    fn a_deleted_snapshot_no_longer_ends_the_range() {
        let (log, taint) = tainted();
        log.answered(vec![snapshot(6), snapshot(8)]);
        assert!(!taint.span(&log).unwrap().holds(Txid::new(7).unwrap()));
        log.answered(vec![(snapshot(6).0, None)]);
        let span = taint.span(&log).unwrap();
        assert!(span.holds(Txid::new(7).unwrap()) && !span.holds(Txid::new(9).unwrap()));
        log.answered(vec![(snapshot(8).0, None)]);
        assert!(taint.span(&log).is_some_and(Span::open));
    }

    /// After the clock went back a file past the snapshot is stamped before it, and a restore as of
    /// an instant between the two cannot start from the snapshot.
    #[test]
    fn a_restore_as_of_an_instant_before_the_snapshot_stays_inside() {
        let (log, taint) = tainted();
        let at = Timestamp::from_unix_millis;
        let made = Some((Vec::new(), Some(at(1000)), WriteMode::New));
        log.answered(vec![(snapshot(6).0, made)]);
        let span = taint.span(&log).unwrap();
        let reached = |n| Some(Txid::new(n).unwrap());
        assert!(span.holds_target(RestoreTarget::AsOf(at(950)), reached(7)));
        assert!(!span.holds_target(RestoreTarget::AsOf(at(950)), reached(2)));
        assert!(!span.holds_target(RestoreTarget::AsOf(at(1001)), reached(7)));
        assert!(!span.holds_target(RestoreTarget::Latest, reached(7)));
    }

    /// With no snapshot on the replica the engine may merge its next one from level 0
    /// (docs/decisions/D205.md), the other writer's files among them: that one ends nothing.
    #[test]
    fn a_snapshot_that_may_be_merged_from_level_0_does_not_end_the_range() {
        let log = RecorderLog::default();
        let mut taint = Taint::default();
        taint.put(range(2, 2), 0);
        log.answered(vec![snapshot(3)]);
        assert!(taint.span(&log).is_some_and(Span::open));
        log.answered(vec![(snapshot(3).0, None), snapshot(4)]);
        assert!(
            taint.span(&log).is_some_and(Span::open),
            "the first was deleted"
        );
        log.answered(vec![snapshot(5)]);
        assert!(!taint.span(&log).is_some_and(Span::open));
    }
}
