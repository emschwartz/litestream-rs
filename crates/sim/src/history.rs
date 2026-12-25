//! The history judge (`lsr-history`) inside the simulator, beside the oracle.
//!
//! The oracle maps each transaction id to a commit through the WAL origin the engine wrote in
//! the file's header, and keeps exemptions for runs where that mapping is ambiguous. This judge
//! never reads a header. The log is fed from the model as the app commits (each commit's image,
//! digested) and from every power loss (the commit the database holds afterwards), so it is the
//! tree of everything the database was. A restore of the raw replica is digested by its pages
//! and judged by content alone ([`lsr_history::Judge`]):
//!
//! - at every oracle check and at random moments (one step in [`ONE_IN`], from a seed stream
//!   nothing else draws from, so a seed's history is unchanged): `Latest`, and `AsOf` at
//!   [`INSTANTS`] random instants;
//! - at every oracle check, every restore point from 1 to the newest, in order (the sweep), and
//!   `AsOf` one millisecond after each of the [`BOUNDARIES`] newest created-at times the replica
//!   holds: the instant at which a file stamped before a commit it carries restores that commit
//!   too early, which a random instant almost never lands on;
//! - after a drain that finished, `Latest` is the local head (lag bound 0).
//!
//! The sweep shares its restores with the oracle's ([`crate::restores`]): a transaction whose
//! listed files and bytes are unchanged since an earlier sweep gets the answer the engine gave
//! then.
//!
//! What it may not judge: a restore that stops on an object the store damaged, or that the
//! planner refuses, is counted and left to the oracle. A bucket rollback or an operator's
//! delete of the newest file is a regression the run caused itself, so it is excused once, and
//! a power loss records a rewind; either excuse holds only if the engine reported a loss after
//! it ([`History::signal`], under [`Signals::Required`]): the driver's record alone never
//! explains a `Latest` that went back.

use lsr_core::{
    CreatedAtSource, Database, Entropy, FileKey, RestoreError, RestoreTarget, SeededEntropy,
};
use lsr_history::{AheadMode, Counts, Digest, Judge, Log, NodeId, Signals};
use lsr_ltx::{Timestamp, Txid};

use crate::model::{Model, PageImage};
use crate::oracle::{Violation, WithNewer, bug_fault};
use crate::reach::Reach;
use crate::restores::{Refused, Restores};

/// One step in this many judges the replica at random.
pub const ONE_IN: u64 = 8;
/// `AsOf` instants per judgment.
pub const INSTANTS: u32 = 3;
/// Created-at times, newest first, whose next millisecond is judged at every oracle check.
pub const BOUNDARIES: usize = 8;

/// The digest of a model image.
pub(crate) fn image_digest(image: &PageImage) -> Digest {
    let pages: Vec<_> = (1..=image.db_size())
        .filter_map(|pgno| image.page(pgno))
        .collect();
    let size = u32::try_from(image.page_size().bytes()).unwrap_or(u32::MAX);
    Digest::of_pages(size, pages.iter().map(|p| p.as_slice()))
}

pub(crate) fn database_digest(db: &Database) -> Digest {
    let pages: Vec<Vec<u8>> = (1..=db.page_count())
        .filter_map(|pgno| db.page(pgno))
        .collect();
    let size = u32::try_from(db.page_size().bytes()).unwrap_or(u32::MAX);
    Digest::of_pages(size, pages.iter().map(Vec::as_slice))
}

/// Restores `target` from `store` and digests what it built, as the judge digests it, with the
/// transaction the restore reached.
///
/// # Errors
/// The restore's own error, untouched: the caller decides what the fault it put in place
/// explains.
pub(crate) fn restored_digest<S: lsr_core::ObjectStore>(
    store: &S,
    target: RestoreTarget,
) -> Result<Result<(Digest, Txid), RestoreError>, Violation> {
    Ok(crate::restores::run(store, target)?.map(|(built, _)| (built.digest, built.reached)))
}

/// What a restore came to, by content.
#[derive(PartialEq, Eq)]
enum Restored {
    /// What it built, and the transaction it reached.
    Content(Digest, Txid),
    /// The planner refused, or the restore stopped on a damaged object: the oracle's to judge.
    Unjudged,
    /// The restore refused a file inside another writer's range ([`crate::taint`]).
    TaintRefused,
    /// The restore refused the second of these files for not following the first.
    Seam([FileKey; 2], String),
}

fn restore(
    restores: &Restores,
    remote: &crate::remote::Bucket,
    target: RestoreTarget,
    damaged: &[FileKey],
    taint: Option<crate::taint::Span>,
) -> Result<Restored, Violation> {
    let built = match restores.restore(remote, target)? {
        Ok(built) => built,
        Err(Refused::NoPlan(_)) => return Ok(Restored::Unjudged),
        Err(Refused::Unusable { key, .. }) if damaged.contains(&key) => {
            return Ok(Restored::Unjudged);
        }
        Err(Refused::Unusable { key, .. })
            if taint.is_some_and(|span| span.touches(key.range())) =>
        {
            return Ok(Restored::TaintRefused);
        }
        Err(Refused::Unusable {
            key,
            why,
            seam: Some(before),
        }) => return Ok(Restored::Seam([before, key], why)),
        Err(other) => return Err(bug_fault(format!("restore {target:?}: {other}"))),
    };
    Ok(Restored::Content(built.digest, built.reached))
}

/// What one judgment covers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ask {
    /// Every restore point from 1 to the newest, in order.
    pub sweep: bool,
    /// A drain just finished: `Latest` must be the local head.
    pub drained: bool,
}

/// The transactions another writer's files taint, with its counts ([`crate::taint`]).
pub type Tainted<'a> = Option<(&'a crate::taint::Taint, crate::taint::Span)>;

/// The log, the judge, and which node each model commit is.
#[derive(Debug)]
pub struct History {
    log: Log,
    judge: Judge,
    nodes: Vec<NodeId>,
    rng: SeededEntropy,
    first: i64,
    unjudged: u32,
    // States the world adopted from damage, not from a commit: no restore may give one.
    corrupt: std::collections::BTreeSet<Digest>,
    // The keys whose replica copy holds the older of two contents an outside deletion of
    // staging let be sent, as of the judgment under way.
    older: Vec<crate::oracle::OlderHeld>,
    // Restores that reached past one of them, and those judged as the same restore with the
    // newer content put back.
    past_older: u32,
    through_older: u32,
    // Restores refused because the file after one of them does not continue it.
    refused_older: u32,
}

impl History {
    /// A history whose database starts as the model's genesis at `now`.
    #[must_use]
    pub fn new(model: &Model, now: Timestamp, seed: u64, mode: AheadMode) -> Self {
        let root = model
            .commits()
            .first()
            .map_or_else(Digest::genesis, |rec| image_digest(&rec.image));
        Self {
            log: Log::new(root, now.unix_millis()),
            judge: Judge::new(mode).with_signals(Signals::Required),
            nodes: vec![NodeId::ROOT],
            rng: SeededEntropy::new(seed),
            first: now.unix_millis(),
            unjudged: 0,
            corrupt: std::collections::BTreeSet::new(),
            older: Vec::new(),
            past_older: 0,
            through_older: 0,
            refused_older: 0,
        }
    }

    /// Logs every commit the model took since the last call, on the local head, at `now`.
    pub fn log_commits(&mut self, model: &Model, now: Timestamp) {
        for rec in model.commits().iter().skip(self.nodes.len()) {
            let id = self.log.commit(image_digest(&rec.image), now.unix_millis());
            self.nodes.push(id);
        }
    }

    /// After a power loss: the database holds the model's newest commit.
    pub fn power_loss(&mut self, model: &Model, now: Timestamp) {
        self.log_commits(model, now);
        let node = model
            .newest_commit()
            .and_then(|id| self.nodes.get(id.index()).copied())
            .unwrap_or(NodeId::ROOT);
        self.log.recover(node, now.unix_millis());
    }

    /// The clock reads `now` (after a jump, say).
    pub fn note_time(&mut self, now: Timestamp) {
        self.log.note_time(now.unix_millis());
    }

    /// The model's newest image is a state the world adopted from damage (a flipped bit in a
    /// committed frame), not a commit: the model must follow the database to go on, but a
    /// restore that gives this state is a failure, not a node of the history.
    pub fn adopted_corruption(&mut self, model: &Model) {
        self.corrupt.insert(image_digest(&model.newest_image()));
    }

    /// The engine reported a loss of history: a snapshot cause that says so, or a stop on a
    /// regressed replica.
    pub fn signal(&mut self) {
        self.judge.signal(&self.log);
    }

    /// The run took files from the replica itself.
    pub fn excuse_regression(&mut self) {
        self.judge.excuse_regression();
    }

    /// A late put the run let land took the replica back to `to`: the next `Latest` may go
    /// there and nowhere else.
    pub fn excuse_regression_to(&mut self, to: Digest) {
        self.judge.excuse_regression_to(to);
    }

    /// The engine wrote or booted: an excuse of [`Self::excuse_regression_to`] lapses.
    pub fn withdraw_excuse_to(&mut self) {
        self.judge.withdraw_excuse_to();
    }

    /// Whether this step judges at random.
    pub fn draw(&self) -> bool {
        self.rng.below(ONE_IN) == 0
    }

    /// The log.
    #[must_use]
    pub const fn log(&self) -> &Log {
        &self.log
    }

    /// The keys whose replica copy now holds the older of two contents an outside deletion of
    /// staging let be sent, until the next call: a restore past one of them that
    /// cannot start from a later snapshot may build a state no commit made
    /// (`docs/decisions/D435.md`), and such a state is judged as the same restore with the newer
    /// content put back.
    pub fn older_held(&mut self, older: Vec<crate::oracle::OlderHeld>) {
        self.older = older;
    }

    /// Judges the raw replica now.
    ///
    /// # Errors
    /// [`Violation::History`] for what the judge does not accept; a bug fault for a restore
    /// that failed in a way the oracle would also call a bug.
    pub fn judge(
        &mut self,
        restores: &Restores,
        remote: &crate::remote::Bucket,
        now: Timestamp,
        damaged: &[FileKey],
        ask: Ask,
        taint: Tainted<'_>,
    ) -> Result<(), Violation> {
        self.log.note_time(now.unix_millis());
        let files = crate::oracle::replica_files(remote);
        let Some(newest) = crate::oracle::newest_of(&files) else {
            return Ok(());
        };
        if ask.sweep {
            restores.begin(remote);
            let swept = self.sweep(restores, remote, newest, damaged, taint);
            restores.end();
            swept?;
            self.boundaries(restores, remote, &files, damaged, taint)?;
        }
        if let Some(digest) = self.clean(restores, remote, RestoreTarget::Latest, damaged, taint)? {
            self.judge
                .latest(&self.log, digest)
                .map_err(Violation::History)?;
            if ask.drained {
                let now = now.unix_millis();
                self.judge
                    .lag(&self.log, digest, now, 0)
                    .map_err(Violation::History)?;
            }
        }
        for _ in 0..INSTANTS {
            let span = u64::try_from(now.unix_millis().saturating_sub(self.first)).unwrap_or(0);
            let offset = i64::try_from(self.rng.below(span.saturating_add(2))).unwrap_or(0);
            let instant = self.first.saturating_add(offset);
            let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(instant));
            if let Some(digest) = self.clean(restores, remote, target, damaged, taint)? {
                self.judge
                    .as_of(&self.log, instant, digest, None)
                    .map_err(Violation::History)?;
            }
        }
        Ok(())
    }

    /// A restore of `target` the judge holds to the log: `None` when the planner refused it,
    /// it stopped on a damaged object, or it lies inside another writer's range, where it is
    /// counted by content alone ([`crate::taint`]).
    fn clean(
        &mut self,
        restores: &Restores,
        remote: &crate::remote::Bucket,
        target: RestoreTarget,
        damaged: &[FileKey],
        taint: Tainted<'_>,
    ) -> Result<Option<Digest>, Violation> {
        let restored = self.restored(
            restores,
            remote,
            target,
            damaged,
            taint.map(|(_, span)| span),
        )?;
        let restored = self.repaired(remote, target, restored)?;
        let Restored::Content(digest, reached) = restored else {
            if let Some((taint, span)) = taint
                && (restored == Restored::TaintRefused || span.holds_target(target, None))
            {
                taint.judge(span, crate::taint::Verdict::Refused);
            }
            return Ok(None);
        };
        let Some((taint, span)) = taint else {
            return Ok(Some(digest));
        };
        if !span.holds_target(target, Some(reached)) {
            taint.clean();
            return Ok(Some(digest));
        }
        let verdict = if self.log.find(&digest).is_empty() {
            crate::taint::Verdict::Wrong
        } else {
            crate::taint::Verdict::Sound
        };
        taint.judge(span, verdict);
        Ok(None)
    }

    /// A restore that reached past a key holding the older of two contents an outside deletion
    /// of staging let be sent, and built a state no commit made, is judged as the same restore
    /// over a copy of the replica with the newer content put back, when that reaches as far
    /// (`docs/decisions/D463.md`): every other file on its path is still held to the log.
    fn repaired(
        &mut self,
        remote: &crate::remote::Bucket,
        target: RestoreTarget,
        restored: Restored,
    ) -> Result<Restored, Violation> {
        let Restored::Content(digest, reached) = restored else {
            return Ok(restored);
        };
        if !self.older.iter().any(|o| o.passes(target, reached)) {
            return Ok(restored);
        }
        self.past_older = self.past_older.saturating_add(1);
        if !self.log.find(&digest).is_empty() {
            return Ok(restored);
        }
        let files = crate::oracle::replica_files(remote);
        for one in self.older.iter().filter(|o| o.passes(target, reached)) {
            if let Some(built) = one.repaired(remote, &files, target)?
                && built.reached == reached
            {
                self.through_older = self.through_older.saturating_add(1);
                return Ok(Restored::Content(built.digest, reached));
            }
        }
        Ok(restored)
    }

    /// `AsOf` one millisecond after each of the newest created-at times the store recorded.
    fn boundaries(
        &mut self,
        restores: &Restores,
        remote: &crate::remote::Bucket,
        files: &[lsr_core::FileInfo],
        damaged: &[FileKey],
        taint: Tainted<'_>,
    ) -> Result<(), Violation> {
        let mut stamps: Vec<i64> = files
            .iter()
            .filter_map(lsr_core::FileInfo::created_at)
            .filter(|c| c.origin() != CreatedAtSource::Fallback)
            .map(|c| c.at().unix_millis())
            .collect();
        stamps.sort_unstable_by(|a, b| b.cmp(a));
        stamps.dedup();
        for instant in stamps.into_iter().take(BOUNDARIES) {
            let instant = instant.saturating_add(1);
            let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(instant));
            if let Some(digest) = self.clean(restores, remote, target, damaged, taint)? {
                self.judge
                    .as_of(&self.log, instant, digest, None)
                    .map_err(Violation::History)?;
            }
        }
        Ok(())
    }

    fn restored(
        &mut self,
        restores: &Restores,
        remote: &crate::remote::Bucket,
        target: RestoreTarget,
        damaged: &[FileKey],
        taint: Option<crate::taint::Span>,
    ) -> Result<Restored, Violation> {
        let restored = restore(restores, remote, target, damaged, taint)?;
        if let Restored::Seam(seam, why) = restored {
            let files = crate::oracle::replica_files(remote);
            let built =
                crate::oracle::with_newer(remote, &files, &self.older, seam, target, damaged)?;
            // Inside another writer's range `Self::clean` counts the state by its content.
            let sound = |b: &crate::restores::Built| {
                taint.is_some_and(|span| span.holds_target(target, Some(b.reached)))
                    || !self.log.find(&b.digest).is_empty()
            };
            // Judged on as what it would have given: the bounds on what a restore may miss hold.
            let restored = match built {
                Some(WithNewer::Built(built)) if sound(&built) => {
                    Restored::Content(built.digest, built.reached)
                }
                Some(WithNewer::Damaged(_)) => {
                    self.unjudged = self.unjudged.saturating_add(1);
                    Restored::Unjudged
                }
                Some(WithNewer::Built(_)) | None => {
                    return Err(bug_fault(format!("restore {target:?}: {why}")));
                }
            };
            self.refused_older = self.refused_older.saturating_add(1);
            return Ok(restored);
        }
        if let Restored::Content(digest, _) = restored
            && self.corrupt.contains(&digest)
        {
            return Err(Violation::CorruptionRestored { target });
        }
        if matches!(restored, Restored::Unjudged) {
            self.unjudged = self.unjudged.saturating_add(1);
        }
        Ok(restored)
    }

    fn sweep(
        &mut self,
        restores: &Restores,
        remote: &crate::remote::Bucket,
        newest: Txid,
        damaged: &[FileKey],
        taint: Tainted<'_>,
    ) -> Result<(), Violation> {
        let mut points = Vec::new();
        for txid in (1..=newest.get()).filter_map(Txid::new) {
            if let Some(digest) =
                self.clean(restores, remote, RestoreTarget::Txid(txid), damaged, taint)?
            {
                points.push((txid.get(), digest, false));
            }
        }
        self.judge
            .sweep(&self.log, &points)
            .map_err(Violation::History)
    }

    /// What the judge counted, and the restores it left unjudged.
    #[must_use]
    pub const fn counts(&self) -> (Counts, u32) {
        (self.judge.counts(), self.unjudged)
    }

    /// Holds an `AsOf(instant)` answer that reached `reached` with content `digest` to the as-of
    /// bound alone (G3 in `docs/BEHAVIOR.md`): a state of the history whose commit began before
    /// the instant. The bound is an upper one, so a restore that saw finer files than another may
    /// answer newer and still meet it. `older` is [`Self::older_held`]'s list as of now, used for
    /// this judgment alone: a restore that lived across ticks can read a key after the older of its
    /// two contents landed over the newer, which the list taken at the last oracle check does not
    /// show, and such an answer is judged with the newer content put back, as every other judgment
    /// is (`docs/decisions/D463.md`).
    ///
    /// # Errors
    /// [`Violation::History`] when the answer breaks the bound; a bug fault when the repair's
    /// restore cannot run.
    pub fn judge_as_of(
        &mut self,
        remote: &crate::remote::Bucket,
        older: Vec<crate::oracle::OlderHeld>,
        instant: i64,
        digest: Digest,
        reached: Txid,
    ) -> Result<(), Violation> {
        // The list the last oracle check set stays in place for the judgments that follow it.
        let kept = std::mem::replace(&mut self.older, older);
        let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(instant));
        let repaired = self.repaired(remote, target, Restored::Content(digest, reached));
        self.older = kept;
        let mut digest = digest;
        if let Restored::Content(built, _) = repaired? {
            digest = built;
        }
        self.judge
            .as_of(&self.log, instant, digest, None)
            .map(|_| ())
            .map_err(Violation::History)
    }

    /// Adds what the judge counted to `reach`.
    pub fn tally(&self, reach: &mut Reach) {
        let counts = self.judge.counts();
        reach.add("history.latest", u64::from(counts.latest));
        reach.add("history.points", u64::from(counts.points));
        reach.add("history.asof", u64::from(counts.as_of));
        reach.add("history.asof.untimed", u64::from(counts.as_of_untimed));
        reach.add("history.lag", u64::from(counts.lag));
        reach.add("history.ahead.latest", u64::from(counts.ahead_latest));
        reach.add("history.ahead.asof", u64::from(counts.ahead_as_of));
        reach.add("history.rewound", u64::from(counts.rewound));
        reach.add("history.excused", u64::from(counts.excused));
        reach.add(
            "history.excused.unreported",
            u64::from(self.judge.unreported()),
        );
        reach.add("history.unjudged", u64::from(self.unjudged));
        reach.add("history.past_older", u64::from(self.past_older));
        reach.add("history.late_put.unseen", u64::from(self.through_older));
        reach.add("history.late_put.refused", u64::from(self.refused_older));
        reach.add(
            "history.rewinds",
            u64::try_from(self.log.rewinds().len()).unwrap_or(u64::MAX),
        );
    }
}

#[cfg(test)]
mod tests;
