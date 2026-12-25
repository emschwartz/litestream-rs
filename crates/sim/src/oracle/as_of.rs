//! `AsOf` restores and created-at times, judged.
//!
//! Two kinds of truth meet here. The planner's contract
//! ([`crate::contract::as_of`]) says what an instant must answer over the
//! listing's created-at times. The recorders, which read the simulator's
//! clock below the code under test, say what those times must be. The engine
//! only ever clamps its clock upward to an earlier reading, so a stamp lies
//! between the clock when it was taken and the latest the clock had read. A
//! level-0 file is stamped when it is staged and a compacted file carries its
//! newest input's time, so every file of levels 0 to 8 holds the stamp of a
//! staged file that ended at the same transaction. A level-9 snapshot read
//! from the database is stamped when it is written, so it holds a time from its own put;
//! one built from level 0 (the first, `docs/decisions/D205.md`) is a compaction and holds
//! the stamp of a staged file that ended at its last transaction ([`stamps`]).
//! Together they pin the answer without copying the planner.
//!
//! One property needs only the recorder: an `AsOf(t)` restore that reaches
//! `r` used a file created before `t` whose newest transaction is `r`, and
//! that file's time is no earlier than the first staging of a file ending at
//! `r`. So that staging came before `t`: an `AsOf` restore is never newer than
//! the instant ([`Violation::AsOfTooNew`]).

use std::collections::{BTreeMap, BTreeSet};

use lsr_core::{CreatedAtSource, FileInfo, FileKey, PlanOutcome, RestoreTarget};
use lsr_ltx::{Timestamp, Txid};

use super::{Checked, Violation, WithNewer, bug_fault, first_diff};
use crate::contract::{self, Answer};
use crate::model::{CommitId, Model};
use crate::restores::Refused;
use crate::store::{RecorderEvent, RecorderLog};

/// Instants asked per check, at most: each is a whole restore.
const INSTANTS: usize = 16;

/// For each transaction, the stamps (`at` to `high`) of every staged file
/// that ended at it.
type Stagings = BTreeMap<Txid, Vec<(Timestamp, Timestamp)>>;

fn stagings(staging: &RecorderLog) -> Stagings {
    let mut out = Stagings::new();
    for event in staging.events() {
        if let RecorderEvent::Put { key, at, high, .. } = event {
            out.entry(key.range().max()).or_default().push((at, high));
        }
    }
    out
}

/// Judges the created-at time of every file the replica took: each lies
/// between the clock and its latest reading at some staging of a file that
/// ends at the same transaction, or for a snapshot between its upload's
/// beginning and its put (a snapshot read from the database is stamped when
/// it begins and sent a slice a tick). A file
/// ending at another writer's transaction is skipped. Returns how many were
/// judged.
///
/// # Errors
/// [`Violation::WrongCreatedAt`] for the first that does not.
pub fn stamps(
    remote: &RecorderLog,
    staging: &RecorderLog,
    taint: Option<crate::taint::Span>,
) -> Result<u32, Violation> {
    let staged = stagings(staging);
    let mut judged = 0_u32;
    for event in remote.events() {
        let RecorderEvent::Put {
            key,
            created_at,
            begun,
            high,
            ..
        } = event
        else {
            continue;
        };
        // Another writer stamped its own files, and a file the engine compacted from one of
        // them carries its stamp.
        if taint.is_some_and(|span| span.holds(key.range().max())) {
            continue;
        }
        let within = |(at, high): &(Timestamp, Timestamp)| *at <= created_at && created_at <= *high;
        // A snapshot built from level 0 carries its newest input's time, as a compaction does.
        let from_staged = staged
            .get(&key.range().max())
            .is_some_and(|times| times.iter().any(within));
        let fits = if key.level().is_snapshot() {
            within(&(begun, high)) || from_staged
        } else {
            from_staged
        };
        if !fits {
            return Err(Violation::WrongCreatedAt { key, created_at });
        }
        judged = judged.saturating_add(1);
    }
    Ok(judged)
}

/// Everything an `AsOf` judgment reads.
pub struct Judge<'a> {
    /// The raw replica.
    pub remote: &'a crate::remote::Bucket,
    /// Its listing.
    pub files: &'a [FileInfo],
    /// The commits.
    pub model: &'a Model,
    /// Which commit each transaction covers.
    pub cover: &'a BTreeMap<Txid, CommitId>,
    /// The files put before an id they hold was put again for another commit
    /// ([`super::paths::stale_files`]).
    pub stale: &'a BTreeSet<FileKey>,
    /// The staging recorder, when the run kept one with a clock.
    pub staging: Option<&'a RecorderLog>,
    /// Transactions a bucket rollback took that the engine has not put again since.
    pub still_lost: &'a BTreeSet<Txid>,
    /// Objects the store damaged as it published them.
    pub damaged: &'a [FileKey],
    /// The keys sent with two contents after an outside deletion of staging ([`Ground::sent_twice`]).
    pub sent_twice: &'a [super::SentTwice],
    /// The transactions another writer's files taint, with its counts.
    pub taint: Option<(&'a crate::taint::Taint, crate::taint::Span)>,
    /// The digest of every state the application committed, taken once when a restore inside
    /// the tainted range needs it.
    pub nodes: std::cell::OnceCell<BTreeSet<lsr_history::Digest>>,
    /// Restores that reached past a key holding the older of two contents sent under it
    /// ([`super::paths::OlderHeld`]), judged.
    pub past_older: std::cell::Cell<u32>,
    /// Those of them judged by the same restore with the newer content put back
    /// ([`Judge::repaired_builds`]).
    pub through_older: std::cell::Cell<u32>,
    /// Restores refused because the file after such a key does not continue it.
    pub refused_older: std::cell::Cell<u32>,
    /// The restores the check shares with the history judge ([`crate::restores`]).
    pub restores: &'a crate::restores::Restores,
}

/// The instants worth asking about: just before, at and just after each
/// created-at time, and before and after all of them; spread evenly when
/// there are more than [`INSTANTS`].
fn instants(files: &[FileInfo]) -> Vec<Timestamp> {
    let mut times: Vec<i64> = files
        .iter()
        .filter_map(|f| f.created_at())
        .map(|c| c.at().unix_millis())
        .flat_map(|t| [t.saturating_sub(1), t, t.saturating_add(1)])
        .collect();
    times.sort_unstable();
    times.dedup();
    let len = times.len();
    if len > INSTANTS {
        let last = len.saturating_sub(1);
        let spans = INSTANTS.saturating_sub(1).max(1);
        let step = |i: usize| i.saturating_mul(last).checked_div(spans).unwrap_or(0);
        times = (0..INSTANTS)
            .filter_map(|i| times.get(step(i)).copied())
            .collect();
        times.dedup();
    }
    times.into_iter().map(Timestamp::from_unix_millis).collect()
}

impl Judge<'_> {
    /// Restores and judges every instant [`instants`] picks, counting the
    /// outcomes into `out`. A listing with a file whose created-at time is
    /// not exact is skipped: the contract is stated over exact times.
    ///
    /// # Errors
    /// The first [`Violation`].
    pub fn all(&self, latest: Txid, out: &mut Checked) -> Result<(), Violation> {
        if self.files.is_empty() || self.files.iter().any(|f| f.created_at().is_none()) {
            return Ok(());
        }
        self.after_every_file(latest)?;
        let fell_back = self
            .files
            .iter()
            .filter(|f| {
                f.created_at()
                    .is_some_and(|c| c.origin() == CreatedAtSource::Fallback)
            })
            .count();
        out.as_of_fallback = out
            .as_of_fallback
            .saturating_add(u32::try_from(fell_back).unwrap_or(u32::MAX));
        for instant in instants(self.files) {
            match self.one(instant)? {
                Answer::Reached { inside: None, .. } => {
                    out.as_of_planned = out.as_of_planned.saturating_add(1);
                }
                Answer::Reached {
                    inside: Some(_), ..
                } => {
                    out.as_of_inside = out.as_of_inside.saturating_add(1);
                }
                Answer::Refused(_) => out.as_of_refused = out.as_of_refused.saturating_add(1),
                Answer::Unreadable(_) => out.damaged = out.damaged.saturating_add(1),
            }
        }
        Ok(())
    }

    /// An instant later than every created-at time is `Latest` (the
    /// `RestoreTarget::AsOf` doc): the same transaction, nothing straddled.
    fn after_every_file(&self, latest: Txid) -> Result<(), Violation> {
        let Some(last) = self
            .files
            .iter()
            .filter_map(|f| f.created_at())
            .map(|c| c.at().unix_millis())
            .max()
        else {
            return Ok(());
        };
        let target = RestoreTarget::AsOf(Timestamp::from_unix_millis(last.saturating_add(1)));
        match self.restore(target)? {
            Answer::Reached { txid, inside: None } if txid == latest => Ok(()),
            Answer::Unreadable(_) => Ok(()),
            got @ (Answer::Reached { .. } | Answer::Refused(_)) => Err(Violation::NotLatest {
                target,
                got: Box::new(got),
                latest: latest.get(),
            }),
        }
    }

    fn one(&self, instant: Timestamp) -> Result<Answer, Violation> {
        let target = RestoreTarget::AsOf(instant);
        let expected = contract::as_of(self.files, instant);
        let got = self.restore(target)?;
        if !contract::allows(&expected, self.files, &got) {
            return Err(Violation::WrongAnswer {
                target,
                expected,
                got: Box::new(got),
            });
        }
        if let Answer::Reached { txid, .. } = got {
            self.not_newer(instant, txid)?;
        }
        Ok(got)
    }

    /// The first staging of a file that ends at `reached` came before
    /// `instant`.
    fn not_newer(&self, instant: Timestamp, reached: Txid) -> Result<(), Violation> {
        let Some(staging) = self.staging else {
            return Ok(());
        };
        // Another writer's file carries its own time, not a staging's.
        if self.taint.is_some_and(|(_, span)| span.holds(reached)) {
            return Ok(());
        }
        let first = stagings(staging)
            .get(&reached)
            .and_then(|times| times.iter().map(|(at, _)| *at).min());
        match first {
            Some(staged) if staged >= instant => Err(Violation::AsOfTooNew {
                instant,
                reached: reached.get(),
                staged,
            }),
            Some(_) | None => Ok(()),
        }
    }

    /// Restores `Txid(txid)` and judges the answer by the contract over
    /// `reach`, every chain end of the listing. A refusal from the oldest
    /// snapshot's end on is lost history unless the transaction lies inside
    /// a file.
    pub fn txid(
        &self,
        txid: Txid,
        reach: &contract::Reach,
        oldest: Option<Txid>,
        out: &mut Checked,
    ) -> Result<(), Violation> {
        let target = RestoreTarget::Txid(txid);
        let expected = contract::txid(self.files, reach, txid);
        let got = self.restore(target)?;
        if let Some((taint, span)) = self.taint.filter(|(_, span)| span.holds(txid))
            && matches!(got, Answer::Refused(_))
        {
            taint.judge(span, crate::taint::Verdict::Refused);
            return Ok(());
        }
        if !contract::allows(&expected, self.files, &got) {
            return Err(Violation::WrongAnswer {
                target,
                expected,
                got: Box::new(got),
            });
        }
        let below = oldest.is_none_or(|oldest| txid < oldest);
        match got {
            Answer::Reached { .. } => out.restored = out.restored.saturating_add(1),
            Answer::Unreadable(_) => out.damaged = out.damaged.saturating_add(1),
            Answer::Refused(_) if below => out.below_base = out.below_base.saturating_add(1),
            Answer::Refused(PlanOutcome::InsideFile { .. }) => {
                out.inside_file = out.inside_file.saturating_add(1);
            }
            Answer::Refused(outcome) if self.over_lost(&outcome) => {
                out.lost = out.lost.saturating_add(1);
            }
            Answer::Refused(outcome) => return Err(Violation::RestoreRefused { target, outcome }),
        }
        Ok(())
    }

    /// Restores `Latest`, which is `Txid(newest)`: the same contract, the
    /// same answer. `None` when the answer is a refusal a rollback explains
    /// or a stop on a damaged object (counted into `out`).
    ///
    /// # Errors
    /// [`Violation::WrongAnswer`] or [`Violation::RestoreRefused`].
    pub fn latest(
        &self,
        reach: &contract::Reach,
        newest: Option<Txid>,
        out: &mut Checked,
    ) -> Result<Option<Txid>, Violation> {
        let target = RestoreTarget::Latest;
        match self.restore(target)? {
            Answer::Reached { txid, inside } => {
                let expected = contract::txid(self.files, reach, newest.unwrap_or(txid));
                let got = Answer::Reached { txid, inside };
                if !contract::allows(&expected, self.files, &got) {
                    return Err(Violation::WrongAnswer {
                        target,
                        expected,
                        got: Box::new(got),
                    });
                }
                Ok(Some(txid))
            }
            Answer::Refused(outcome) if self.over_lost(&outcome) => {
                out.lost = out.lost.saturating_add(1);
                Ok(None)
            }
            Answer::Unreadable(_) => {
                out.damaged = out.damaged.saturating_add(1);
                Ok(None)
            }
            Answer::Refused(outcome) => Err(Violation::RestoreRefused { target, outcome }),
        }
    }

    /// Whether `outcome` is explained by what a bucket rollback took: a gap
    /// over a transaction lost and not put again, or no snapshot once transaction 1 was.
    pub fn over_lost(&self, outcome: &PlanOutcome) -> bool {
        match outcome {
            PlanOutcome::Gap {
                have_through,
                next_starts,
            } => self
                .still_lost
                .range(..*next_starts)
                .next_back()
                .is_some_and(|lost| lost > have_through),
            PlanOutcome::NoSnapshot { .. } => self.still_lost.contains(&Txid::MIN),
            PlanOutcome::Plan(_)
            | PlanOutcome::EmptyReplica
            | PlanOutcome::BeyondNewest { .. }
            | PlanOutcome::AsOfInsideFile { .. }
            | PlanOutcome::InsideFile { .. }
            | PlanOutcome::MalformedSnapshot { .. } => false,
        }
    }

    /// Whether the state `digest` names is one the application committed.
    fn is_node(&self, digest: lsr_history::Digest) -> bool {
        let nodes = self.nodes.get_or_init(|| {
            self.model
                .commits()
                .iter()
                .map(|rec| self.restores.image(rec))
                .collect()
        });
        nodes.contains(&digest)
    }

    /// Whether a restore of `target` that reached `reached` passed the older of two contents sent
    /// under one key, where nothing on the path shows it ([`super::paths::OlderHeld`]), and the
    /// same restore over a copy of the replica with the newer content put back reaches `reached`
    /// and builds `want`. A wrong file anywhere else on the path still fails it.
    fn repaired_builds(
        &self,
        target: RestoreTarget,
        reached: Txid,
        want: lsr_history::Digest,
    ) -> Result<bool, Violation> {
        let older = super::paths::older_held(self.remote, self.files, self.sent_twice)?;
        for one in older.iter().filter(|o| o.passes(target, reached)) {
            if let Some(built) = one.repaired(self.remote, self.files, target)?
                && built.reached == reached
                && built.digest == want
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What a restore of `target` that refused the two files of `seam` gives with the newer
    /// content put back, when the refusal was right: one of the two holds the older of two
    /// contents, their headers show it, and this is the commit the model has for the transaction
    /// it reaches, or a stop on an object the store damaged. Where that transaction is the replaced key's own and a bucket rollback took the
    /// newer content, the model has the commit of the older one, which landed last: the newer
    /// content's own commit then counts. Inside another writer's range any state does, as for a
    /// restore that builds one there ([`crate::taint`]).
    fn rightly_refused(
        &self,
        target: RestoreTarget,
        seam: [FileKey; 2],
    ) -> Result<Option<Answer>, Violation> {
        let older = super::paths::older_held(self.remote, self.files, self.sent_twice)?;
        let (remote, files, damaged) = (self.remote, self.files, self.damaged);
        let built = match super::with_newer(remote, files, &older, seam, target, damaged)? {
            Some(WithNewer::Built(built)) => built,
            Some(WithNewer::Damaged(key)) => return Ok(Some(Answer::Unreadable(key))),
            None => return Ok(None),
        };
        let sound = || {
            let reached = Some(built.reached);
            if (self.taint).is_some_and(|(_, span)| span.holds_target(target, reached)) {
                return true;
            }
            let at_the_key = (self.sent_twice.iter())
                .filter(|sent| seam.contains(&sent.key) && sent.key.range().max() == built.reached)
                .filter_map(|sent| sent.contents.iter().filter_map(|(_, commit)| *commit).max());
            (self.cover.get(&built.reached).copied().into_iter())
                .chain(at_the_key)
                .filter_map(|id| self.model.rec(id))
                .any(|commit| self.restores.image(commit) == built.digest)
        };
        Ok(sound().then_some(Answer::Reached {
            txid: built.reached,
            inside: built.inside,
        }))
    }

    /// Writes the counts of restores past a key holding its older content into `out`.
    pub fn count_into(&self, out: &mut Checked) {
        out.restores_past_older = self.past_older.get();
        out.restores_through_older = self.through_older.get();
        out.restores_refused_older = self.refused_older.get();
    }

    /// Counts a restore of `target` that reached `reached` past a key holding its older content.
    fn count_past_older(&self, target: RestoreTarget, reached: Txid) -> Result<(), Violation> {
        let older = super::paths::older_held(self.remote, self.files, self.sent_twice)?;
        if older.iter().any(|o| o.passes(target, reached)) {
            self.past_older.set(self.past_older.get().saturating_add(1));
        }
        Ok(())
    }

    /// Restores `target`, taking the earlier state when an instant falls
    /// inside a file, and compares a database it builds with the model.
    pub fn restore(&self, target: RestoreTarget) -> Result<Answer, Violation> {
        let restored = self.restores.restore(self.remote, target)?;
        // A file another writer put may not follow the engine's chain (another page size,
        // say): the restore's typed refusal of it is counted as one inside the range.
        if let Err(Refused::Unusable { key, .. }) = &restored
            && let Some((taint, span)) = self.taint.filter(|(_, span)| span.touches(key.range()))
        {
            taint.judge(span, crate::taint::Verdict::Refused);
            return Ok(Answer::Unreadable(*key));
        }
        let done = match restored {
            Ok(done) => done,
            Err(Refused::NoPlan(no)) => return Ok(Answer::Refused(no.outcome().clone())),
            Err(Refused::Unusable { key, .. }) if self.damaged.contains(&key) => {
                return Ok(Answer::Unreadable(key));
            }
            Err(other) => {
                let seam = match &other {
                    Refused::Unusable { key, seam, .. } => seam.map(|before| [before, *key]),
                    Refused::NoPlan(_) | Refused::Other(_) => None,
                };
                let answer = match seam {
                    Some(seam) => self.rightly_refused(target, seam)?,
                    None => None,
                };
                let Some(answer) = answer else {
                    return Err(bug_fault(format!("restore {target:?}: {other}")));
                };
                // Judged on as what it would have given, so that a refusal hides no acknowledged
                // file that is gone, and no wrong instant or transaction, beyond what a restore
                // that stops on a damaged object hides anyway.
                self.refused_older
                    .set(self.refused_older.get().saturating_add(1));
                return Ok(answer);
            }
        };
        let reached = done.reached;
        if let Some((taint, span)) = self.taint {
            if span.holds_target(target, Some(reached)) {
                let verdict = if self.is_node(done.digest) {
                    crate::taint::Verdict::Sound
                } else {
                    crate::taint::Verdict::Wrong
                };
                taint.judge(span, verdict);
                return Ok(Answer::Reached {
                    txid: reached,
                    inside: done.inside,
                });
            }
            taint.clean();
        }
        // An id the replica was sent two contents for holds either: the restore must build the
        // database of a commit one of the two names.
        if self.sent_twice.iter().any(|s| {
            s.key.range().max() == reached
                && s.contents.len() <= 2
                && s.contents
                    .iter()
                    .filter_map(|(_, commit)| self.model.rec((*commit)?))
                    .any(|rec| self.restores.image(rec) == done.digest)
        }) {
            return Ok(Answer::Reached {
                txid: reached,
                inside: done.inside,
            });
        }
        let commit = self
            .cover
            .get(&reached)
            .and_then(|id| self.model.rec(*id))
            .ok_or_else(|| {
                bug_fault(format!("no commit known for transaction {}", reached.get()))
            })?;
        self.count_past_older(target, reached)?;
        // Equal digests are equal images. Unequal ones are compared page by page, on a database
        // the restore builds again, to name the first page that differs; an image that differs
        // only in what the comparison ignores (the page size) passes, as it always has.
        if done.digest != self.restores.image(commit)
            && let Ok((_, db)) = crate::restores::run(self.remote, target)?
            && let Some(page) = first_diff(&commit.image, &db)
        {
            if self.repaired_builds(target, reached, self.restores.image(commit))? {
                self.through_older
                    .set(self.through_older.get().saturating_add(1));
                return Ok(Answer::Reached {
                    txid: reached,
                    inside: done.inside,
                });
            }
            return Err(Violation::RestoreMismatch {
                target,
                commit: commit.id,
                first_diff: page,
            });
        }
        Ok(Answer::Reached {
            txid: reached,
            inside: done.inside,
        })
    }
}
