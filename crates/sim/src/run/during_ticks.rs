//! A restore polled between the engine's ticks (docs/decisions/D330.md).
//!
//! Every other restore the simulator makes runs to its end between two ticks, so the planner's
//! claim for a replica that changes under it (a planned file gone to a compaction or to
//! retention is planned again, at most a few times, and then refused as unstable) never runs
//! against an engine that compacts. Here the Runner owns one restore future over a yielding
//! view of the raw replica, as the engine's own store yields, and polls it a drawn number of
//! times before each tick, so a restore lives across the ticks that compact and delete what it
//! planned.
//!
//! What is judged is fixed when the restore starts, by a restore of the same target that runs to
//! its end then:
//!
//! - `Txid`: the pages must equal that restore's exactly, whatever compacted since. Two histories
//!   give way, here and for `Latest`: the late landing described there, and the overwrite docs/decisions/D604.md accepts, when the
//!   engine's replace landed during the restore's life (docs/decisions/D670.md;
//!   [`Runner::newer_landing_explains`]). It never excuses an `AsOf` restore, which stays held to
//!   the as-of bound below.
//! - `AsOf`: the same, unless the restore reports it took an earlier state because the instant
//!   fell inside a file compacted since ([`lsr_core::Restored::inside_file`]), or the run put a
//!   file stamped before the instant during the restore's life, or the run's level-0
//!   stamps run backwards across the instant (`Runner::stamps_straddle`, docs/decisions/D338.md);
//!   those answers are held to the history judge's as-of bound alone, past a key that holds the
//!   older of two contents with that content's newer bytes put back, as every history judgment
//!   is (docs/decisions/D463.md, D585.md).
//! - `Latest`: a state the history holds, reached no earlier than the replica's newest
//!   transaction at the start and no later than at the end. One history gives way, here and for
//!   `Txid`: when a put in doubt lands late during the restore's life over an id that was staged
//!   again, where an accepted limit covers the target (an outside deletion of staging,
//!   docs/decisions/D435.md; an earlier process's put, docs/decisions/D716.md), and the restore read
//!   that key, its pages may differ
//!   from the start's and pass through the key to no committed state. They are excused only when
//!   they equal a restore to the id reached made over the replica as it stands, and the same
//!   restore with the key's newer content put back builds what the judge would hold it to
//!   otherwise (docs/decisions/D463.md, D585.md; [`Runner::older_landing_explains`]).
//!
//! An error is allowed only as `Unstable`, or as a refusal of the plan (a gap, no snapshot, a
//! target inside a compacted file) when the recorder shows a delete during the restore's life.
//! A restore in flight when the harness edits the replica is dropped and counted; the next begins
//! on the edited replica and is judged like any other, except that one that ends in another writer's
//! range ([`crate::taint`]) may fail, and is counted. One that meets new damage of the store's is
//! counted and left to the other judges. Not a fault law: an existing operation on a new
//! schedule.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use lsr_core::{
    AsOfInside, Entropy, FileFault, FileKey, Level, MemSink, PlanOutcome, RestoreError,
    RestoreOptions, RestoreTarget, Restored, SeededEntropy, restore_noting,
};
use lsr_history::Digest;
use lsr_ltx::{Timestamp, Txid};
use thiserror::Error;

use super::Runner;
use crate::oracle::{Violation, WithNewer, bug_fault};
use crate::store::{RecorderEvent, YieldEachCall};

/// A tick without a restore in flight starts one with odds one in this.
const START_ONE_IN: u64 = 2;

/// What a concurrent restore did that the contract does not allow.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DuringFault {
    /// The pages differ from a restore of the same fixed target made when this one began.
    #[error("the pages differ from the same restore made when it began")]
    Differs,
    /// A `Latest` older than the replica's newest transaction when the restore began.
    #[error("reached transaction {reached}, behind {start} at the start")]
    Behind {
        /// What it reached.
        reached: u64,
        /// The newest transaction when it began.
        start: u64,
    },
    /// A `Latest` newer than the replica's newest transaction when the restore ended.
    #[error("reached transaction {reached}, past {end} at the end")]
    Ahead {
        /// What it reached.
        reached: u64,
        /// The newest transaction when it ended.
        end: u64,
    },
    /// A `Latest` that is no state the application ever committed.
    #[error("the pages are no committed state")]
    NotACommit,
    /// An error no delete and no instability explains.
    #[error("failed with {0}")]
    Failed(String),
}

enum Expect {
    /// A fixed target: the digest a restore gave at the start, and the transaction it reached.
    Fixed(Digest, Txid),
    /// `Latest`: the digest and transaction it gave at the start.
    Latest { digest: Digest, reached: Txid },
}

impl Expect {
    /// The transaction the restore at the start reached.
    const fn reached(&self) -> Txid {
        match self {
            Self::Fixed(_, reached) | Self::Latest { reached, .. } => *reached,
        }
    }
}

type Done = Result<Restored, RestoreError>;

struct Active {
    target: RestoreTarget,
    expect: Expect,
    sink: MemSink,
    future: Pin<Box<dyn Future<Output = Done>>>,
    replans: Arc<AtomicU32>,
    /// The recorder's length when it began, to find the deletes of its life.
    began: usize,
    /// What stood damaged when it began, and how many objects the store had damaged by then.
    damaged: (Vec<FileKey>, usize),
}

/// One restore a test places itself, where a drawn one would need luck to meet a geometry: it
/// starts a given number of ticks after the replica's level 0 holds a given transaction, its target
/// is `AsOf` a given level-0 file's created-at time plus an offset, and it is polled a fixed
/// number of times before each tick. No other restore runs beside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScriptedRestore {
    /// The restore starts once a level-0 file ending at this transaction has been put.
    pub after_txid: u64,
    /// Ticks to wait after that before starting.
    pub wait_ticks: u32,
    /// The target is `AsOf` the created-at time of the level-0 file ending at this transaction...
    pub as_of_txid: u64,
    /// ...plus this many milliseconds.
    pub plus_millis: i64,
    /// Polls before each tick.
    pub polls: u8,
}

/// The Runner's concurrent restore: at most one in flight.
pub(super) struct Restoring {
    entropy: SeededEntropy,
    max_polls: u64,
    /// A restore the test placed, whether it has started, and the ticks it has waited.
    script: Option<(ScriptedRestore, bool, u32)>,
    active: Option<Active>,
}

impl Restoring {
    pub(super) fn new(
        seed: crate::Seed,
        max_polls: u8,
        script: Option<ScriptedRestore>,
    ) -> Option<Self> {
        (max_polls > 0 || script.is_some()).then(|| Self {
            entropy: SeededEntropy::new(seed.stream(47)),
            max_polls: u64::from(max_polls),
            script: script.map(|script| (script, false, 0)),
            active: None,
        })
    }
}

impl Runner {
    /// The harness edits the replica itself now: a restore in flight may have read either side
    /// of the edit, so it is dropped. The next one begins on the edited replica and is judged.
    pub(super) fn replica_edited(&mut self) {
        if let Some(restoring) = self.restoring.as_mut()
            && restoring.active.take().is_some()
        {
            self.report.reach.bump("restore.during.dropped");
        }
    }

    /// Before an engine tick: starts a restore when none is in flight, then polls the one that
    /// is a drawn number of times, judging it if it ends.
    pub(super) fn restore_between(&mut self) -> Result<(), Violation> {
        let Some(mut state) = self.restoring.take() else {
            return Ok(());
        };
        let out = self.poll_restore(&mut state);
        self.restoring = Some(state);
        out
    }

    fn poll_restore(&mut self, state: &mut Restoring) -> Result<(), Violation> {
        let polls = match &mut state.script {
            Some((script, started, waited)) => {
                if !*started
                    && let Some(target) = self.scripted_target(script)
                    && std::mem::replace(waited, waited.saturating_add(1)) >= script.wait_ticks
                {
                    *started = true;
                    self.report.reach.bump("restore.during.scripted");
                    state.active = self.begin_target(target)?;
                }
                u64::from(script.polls)
            }
            None => {
                if state.active.is_none() && state.entropy.below(START_ONE_IN) == 0 {
                    state.active = self.begin_restore(&state.entropy)?;
                }
                state.entropy.below(state.max_polls.saturating_add(1))
            }
        };
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..polls {
            let Some(active) = state.active.as_mut() else {
                break;
            };
            if let Poll::Ready(done) = active.future.as_mut().poll(&mut cx)
                && let Some(active) = state.active.take()
            {
                self.judge_restore(active, done)?;
            }
        }
        Ok(())
    }

    /// Picks a target and fixes what it must give, from a restore that runs to its end now.
    fn begin_restore(&mut self, entropy: &SeededEntropy) -> Result<Option<Active>, Violation> {
        let files = crate::oracle::replica_files(&self.w.remote_raw);
        let Some(newest) = crate::oracle::newest_of(&files) else {
            return Ok(None);
        };
        let stamps: Vec<i64> = files
            .iter()
            .filter_map(lsr_core::FileInfo::created_at)
            .map(|c| c.at().unix_millis())
            .collect();
        let target = match entropy.below(3) {
            0 => RestoreTarget::Latest,
            1 => Txid::new(entropy.below(newest.get()).saturating_add(1))
                .map_or(RestoreTarget::Latest, RestoreTarget::Txid),
            _ => {
                let count = u64::try_from(stamps.len()).unwrap_or(u64::MAX);
                let pick = usize::try_from(entropy.below(count)).unwrap_or(0);
                stamps.get(pick).map_or(RestoreTarget::Latest, |at| {
                    let offset = i64::try_from(entropy.below(2)).unwrap_or(0);
                    RestoreTarget::AsOf(Timestamp::from_unix_millis(at.saturating_add(offset)))
                })
            }
        };
        self.begin_target(target)
    }

    /// The scripted restore's target, once the replica's level 0 has held its start transaction.
    fn scripted_target(&self, script: &ScriptedRestore) -> Option<RestoreTarget> {
        let put_at = |txid: u64| {
            self.w.remote_recorder.events().iter().find_map(|event| {
                let RecorderEvent::Put {
                    key, created_at, ..
                } = event
                else {
                    return None;
                };
                (key.level() == Level::ZERO && key.range().max().get() == txid)
                    .then_some(*created_at)
            })
        };
        put_at(script.after_txid)?;
        let at = put_at(script.as_of_txid)?;
        Some(RestoreTarget::AsOf(Timestamp::from_unix_millis(
            at.unix_millis().saturating_add(script.plus_millis),
        )))
    }

    /// Starts a restore of `target` and fixes what it must give, from a restore that runs to
    /// its end now.
    fn begin_target(&mut self, target: RestoreTarget) -> Result<Option<Active>, Violation> {
        let Ok((digest, reached)) = crate::history::restored_digest(&self.w.remote_raw, target)?
        else {
            self.report.reach.bump("restore.during.skipped");
            return Ok(None);
        };
        let expect = match target {
            RestoreTarget::Latest => Expect::Latest { digest, reached },
            RestoreTarget::Txid(_) | RestoreTarget::AsOf(_) => Expect::Fixed(digest, reached),
        };
        let sink = MemSink::new();
        let replans = Arc::new(AtomicU32::new(0));
        let noted = Arc::clone(&replans);
        let store = YieldEachCall::new(self.w.remote_raw.clone());
        let future_sink = sink.clone();
        let future = Box::pin(async move {
            let options = RestoreOptions {
                as_of_inside: AsOfInside::TakeEarlier,
            };
            restore_noting(&store, target, options, future_sink, move |_| {
                noted.fetch_add(1, Ordering::Relaxed);
            })
            .await
        });
        self.report.reach.bump("restore.during.started");
        Ok(Some(Active {
            target,
            expect,
            sink,
            future,
            replans,
            began: self.w.remote_recorder.len(),
            damaged: (
                self.w.remote_faults.damaged(),
                self.w.remote_faults.dealt().len(),
            ),
        }))
    }

    fn judge_restore(&mut self, active: Active, done: Done) -> Result<(), Violation> {
        let target = active.target;
        if active.replans.load(Ordering::Relaxed) > 0 {
            self.report.reach.bump("restore.during.replanned");
        }
        if self.w.remote_faults.dealt().len() > active.damaged.1 {
            self.report.reach.bump("restore.during.unjudged");
            return Ok(());
        }
        let began = active.expect.reached();
        let ended = done.as_ref().ok().map(Restored::reached);
        // Where the restore ended, not where it began: one that ended past the range gives a state
        // the engine answers for.
        let tainted = (self.w.taint.span(&self.w.remote_recorder))
            .is_some_and(|span| span.holds_target(target, ended.or(Some(began))));
        match self.judge_ended(&active, done) {
            Err(_) if tainted => {
                self.report.reach.bump("restore.during.tainted_wrong");
                Ok(())
            }
            judged => judged,
        }
    }

    /// Holds a restore that ended to what was fixed when it began.
    fn judge_ended(&mut self, active: &Active, done: Done) -> Result<(), Violation> {
        let fault = |what| Violation::RestoredDuringTicks {
            target: active.target,
            what,
        };
        match done {
            Ok(restored) => {
                self.report.reach.bump("restore.during.completed");
                let db = active
                    .sink
                    .published()
                    .ok_or_else(|| bug_fault("restore returned without publishing"))?;
                let digest = crate::history::database_digest(&db);
                self.judge_content(active, &restored, digest)
            }
            Err(err) => {
                let deleted = self.w.remote_recorder.events().iter().skip(active.began).any(
                    |event| matches!(event, RecorderEvent::Delete { keys, .. } if !keys.is_empty()),
                );
                match &err {
                    RestoreError::Unstable { .. } => {
                        self.report.reach.bump("restore.during.unstable");
                        Ok(())
                    }
                    RestoreError::NoPlan(no) if deleted && refused_by_deletes(no.outcome()) => {
                        self.report.reach.bump("restore.during.explained");
                        Ok(())
                    }
                    RestoreError::NoPlan(no)
                        if self.restamped_past(active.began, active.target, no.outcome()) =>
                    {
                        self.report.reach.bump("restore.during.restamped");
                        Ok(())
                    }
                    RestoreError::NoPlan(no)
                        if self.gap_over_lost(active.began, active.target, no.outcome()) =>
                    {
                        self.report.reach.bump("restore.during.over_lost");
                        Ok(())
                    }
                    RestoreError::File { key, .. }
                        if active.damaged.0.contains(key)
                            || self.w.remote_faults.damaged().contains(key) =>
                    {
                        self.report.reach.bump("restore.during.unjudged");
                        Ok(())
                    }
                    RestoreError::File {
                        key,
                        fault: FileFault::WalSeam(seam),
                    } if self.seam_explained(
                        active.target,
                        active.began,
                        [seam.previous, *key],
                    )? =>
                    {
                        self.report.reach.bump("restore.during.seam_refused");
                        Ok(())
                    }
                    RestoreError::Inventory(_)
                    | RestoreError::NoPlan(_)
                    | RestoreError::Store(_)
                    | RestoreError::File { .. }
                    | RestoreError::DatabaseChecksum { .. }
                    | RestoreError::StampedLater(_)
                    | RestoreError::CreatedAtRepeated { .. }
                    | RestoreError::Sink { .. }
                    | RestoreError::Publish { .. } => {
                        Err(fault(DuringFault::Failed(err.to_string())))
                    }
                }
            }
        }
    }

    /// Whether a restore fixed inside another writer's range, at `began`, ended below the range
    /// and gave what the same restore gives now. That writer's file may be gone since, so what was
    /// fixed at the start holds nobody to anything; a restore to now, judged by the history, does.
    ///
    /// # Errors
    /// A bug fault when the replica cannot be read.
    pub(super) fn left_taint(
        &self,
        target: RestoreTarget,
        began: Txid,
        (digest, ended): (Digest, Txid),
    ) -> Result<bool, Violation> {
        let below = (self.w.taint.span(&self.w.remote_recorder))
            .is_some_and(|span| span.holds(began) && ended < span.first());
        Ok(below
            && crate::history::restored_digest(&self.w.remote_raw, target)?
                .is_ok_and(|now| now == (digest, ended)))
    }

    /// Holds a restore to the history alone, with nothing fixed at its start to compare: a
    /// committed state, and for `AsOf` one made before the instant.
    pub(super) fn judge_by_history(
        &mut self,
        target: RestoreTarget,
        digest: Digest,
        reached: Txid,
    ) -> Result<(), Violation> {
        let RestoreTarget::AsOf(at) = target else {
            return if self.w.history.log().find(&digest).is_empty() {
                Err(Violation::RestoredDuringTicks {
                    target,
                    what: DuringFault::NotACommit,
                })
            } else {
                Ok(())
            };
        };
        let older = crate::oracle::older_held(
            &self.w.remote_raw,
            &crate::oracle::replica_files(&self.w.remote_raw),
            &self.w.sent_twice(),
        )?;
        self.w
            .history
            .judge_as_of(&self.w.remote_raw, older, at.unix_millis(), digest, reached)
    }

    fn judge_content(
        &mut self,
        active: &Active,
        restored: &Restored,
        digest: Digest,
    ) -> Result<(), Violation> {
        let target = active.target;
        let fault = |what| Violation::RestoredDuringTicks { target, what };
        if self.left_taint(
            target,
            active.expect.reached(),
            (digest, restored.reached()),
        )? {
            self.report.reach.bump("restore.during.left_taint");
            return self.judge_by_history(target, digest, restored.reached());
        }
        match &active.expect {
            Expect::Fixed(want, began) => {
                if digest == *want {
                    return Ok(());
                }
                let RestoreTarget::AsOf(at) = target else {
                    let start = (*want, *began);
                    if self.newer_landing_explains(
                        target,
                        active.began,
                        start,
                        (digest, restored.reached()),
                    )? {
                        self.report.reach.bump("restore.during.newer_landed");
                        return Ok(());
                    }
                    if restored.reached() == *began
                        && self.older_landing_explains(active.began, *began, Some(*want), digest)?
                    {
                        self.report.reach.bump("restore.during.older_landed");
                        return Ok(());
                    }
                    return Err(fault(DuringFault::Differs));
                };
                if restored.inside_file().is_some() {
                    self.report.reach.bump("restore.during.inside_file");
                } else if self.commit_arrived_stamped_before(active.began, at) {
                    self.report.reach.bump("restore.during.late_file");
                } else if self.stamps_straddle(at, restored.reached().max(*began)) {
                    self.report.reach.bump("restore.during.backwards_stamps");
                } else if self
                    .resent_key_changed_since(active.began, restored.reached().max(*began))
                {
                    self.report.reach.bump("restore.during.resent_key");
                } else {
                    return Err(fault(DuringFault::Differs));
                }
                self.judge_by_history(target, digest, restored.reached())
            }
            Expect::Latest {
                digest: began,
                reached,
            } => {
                let got = restored.reached();
                let differs = got == *reached && digest != *began;
                if differs
                    && self.newer_landing_explains(
                        target,
                        active.began,
                        (*began, *reached),
                        (digest, got),
                    )?
                {
                    self.report.reach.bump("restore.during.newer_landed");
                    return Ok(());
                }
                let excused = (differs || self.w.history.log().find(&digest).is_empty())
                    && self.older_landing_explains(
                        active.began,
                        got,
                        differs.then_some(*began),
                        digest,
                    )?;
                if excused {
                    self.report.reach.bump(if differs {
                        "restore.during.older_landed"
                    } else {
                        "restore.during.past_older"
                    });
                }
                if differs && !excused {
                    return Err(fault(DuringFault::Differs));
                }
                if got < *reached {
                    return Err(fault(DuringFault::Behind {
                        reached: got.get(),
                        start: reached.get(),
                    }));
                }
                if let Ok((_, end)) =
                    crate::history::restored_digest(&self.w.remote_raw, RestoreTarget::Latest)?
                    && got > end
                {
                    return Err(fault(DuringFault::Ahead {
                        reached: got.get(),
                        end: end.get(),
                    }));
                }
                if !excused && self.w.history.log().find(&digest).is_empty() {
                    return Err(fault(DuringFault::NotACommit));
                }
                Ok(())
            }
        }
    }
}

impl Runner {
    /// Whether, since the recorder's length `began`, the replica changed a file over a
    /// level-0 key that may hold either of two contents ([`World::resent_keys`], the accepted
    /// limit of `docs/decisions/D600.md`): a put or delete of the key, or a put of a file whose
    /// range covers it (a compaction or snapshot made from the other content). Only a key at or
    /// below `through`, the furthest the restore reached or was expected to, counts: an `AsOf`
    /// restore through that id may then read the other content, and the judge below still
    /// holds the result to a committed state, with either content.
    ///
    /// [`World::resent_keys`]: crate::world::World::resent_keys
    fn resent_key_changed_since(&self, began: usize, through: Txid) -> bool {
        let mut resent = self.w.resent_keys();
        resent.retain(|r| r.range().min() <= through);
        let covers = |key: &FileKey| {
            resent.iter().any(|r| {
                key.range().min() <= r.range().max() && r.range().min() <= key.range().max()
            })
        };
        self.w
            .remote_recorder
            .events()
            .iter()
            .skip(began)
            .any(|event| match event {
                RecorderEvent::Put { key, .. } => covers(key),
                RecorderEvent::Delete { keys, .. } => keys.iter().any(|key| resent.contains(key)),
            })
    }

    /// Whether a restore that lived since recorder event `began` was right to refuse the two files
    /// of `seam`. One is a key sent with two contents, and one of these holds:
    /// - the replica changed one of the two during the restore's life, and a key sent twice held
    ///   its older content at some moment of it, which the restore may have read;
    /// - nothing changed, and the headers and the restore with the newer content put back say
    ///   that the refusal is right ([`crate::oracle::with_newer`]).
    pub(super) fn seam_explained(
        &self,
        target: RestoreTarget,
        began: usize,
        seam: [FileKey; 2],
    ) -> Result<bool, Violation> {
        let sent = self.w.sent_twice();
        let events = self.w.remote_recorder.events();
        let changed = events.iter().skip(began).any(|event| match event {
            RecorderEvent::Put { key, .. } => seam.contains(key),
            RecorderEvent::Delete { keys, .. } => keys.iter().any(|key| seam.contains(key)),
        });
        if changed {
            return Ok(sent.iter().any(|one| {
                let newest = one.contents.iter().filter_map(|(_, commit)| *commit).max();
                let older = |content: &u64| {
                    one.contents
                        .iter()
                        .any(|(digest, commit)| digest == content && *commit < newest)
                };
                seam.contains(&one.key) && held_since(&events, began, &one.key).any(|d| older(&d))
            }));
        }
        let remote = &self.w.remote_raw;
        let files = crate::oracle::replica_files(remote);
        let older = crate::oracle::older_held(remote, &files, &sent)?;
        let damaged = self.w.remote_faults.damaged();
        Ok(
            match crate::oracle::with_newer(remote, &files, &older, seam, target, &damaged)? {
                Some(WithNewer::Built(built)) => {
                    !self.w.history.log().find(&built.digest).is_empty()
                }
                Some(WithNewer::Damaged(_)) => true,
                None => false,
            },
        )
    }

    /// Whether a restore of `Latest` or a transaction that reached `got` and built
    /// `digest` is explained by a put in doubt that landed late over a key sent with two contents,
    /// where no file on the path shows it (docs/decisions/D718.md): the key holds the older content now
    /// ([`crate::oracle::older_held`]) at or below `got`, with no snapshot between that the
    /// restore would start from instead; `digest` is what a restore to `got` builds from the
    /// replica as it stands; and that restore with the key's newer content put back builds
    /// `differs` when it is given (the pages of the restore at the start, which reached the same
    /// id and must be a committed state, and then the put of the older content must have landed
    /// during this restore's life, from recorder event `began`), or else a state the application
    /// committed (docs/decisions/D463.md).
    /// Any other difference is not explained.
    ///
    /// # Errors
    /// A bug fault when the replica cannot be read or the repair's restore cannot run.
    pub(super) fn older_landing_explains(
        &self,
        began: usize,
        got: Txid,
        differs: Option<Digest>,
        digest: Digest,
    ) -> Result<bool, Violation> {
        let files = crate::oracle::replica_files(&self.w.remote_raw);
        let older = crate::oracle::older_held(&self.w.remote_raw, &files, &self.w.sent_twice())?;
        let events = self.w.remote_recorder.events();
        let landed = |one: &crate::oracle::OlderHeld| {
            events.iter().skip(began).any(|event| {
                matches!(event, RecorderEvent::Put { key, digest, .. }
                    if *key == one.key && *digest == one.held)
            })
        };
        let on_path = older.iter().filter(|o| {
            o.key.range().max() <= got
                && o.until.is_none_or(|until| got < until)
                && (differs.is_none() || landed(o))
        });
        let target = RestoreTarget::Txid(got);
        let mut checked = None;
        for one in on_path {
            let now = match checked {
                Some(now) => now,
                None => {
                    let now = crate::history::restored_digest(&self.w.remote_raw, target)?
                        .is_ok_and(|built| built == (digest, got));
                    checked = Some(now);
                    now
                }
            };
            if !now {
                return Ok(false);
            }
            let Some(built) = one.repaired(&self.w.remote_raw, &files, target)? else {
                continue;
            };
            let held = match differs {
                Some(began) => {
                    built.digest == began && !self.w.history.log().find(&began).is_empty()
                }
                None => !self.w.history.log().find(&built.digest).is_empty(),
            };
            if built.reached == got && held {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether an accepted overwrite explains a restore that gave the pages and transaction `got`
    /// where the restore at its start, at recorder length `began`, gave `start`. The key is one the
    /// runner excused for the overwrite of docs/decisions/D604.md
    /// ([`World::torn_replaced`](crate::world::World)), or one a later process that had lost its
    /// staging sent again over an earlier process's late put (docs/decisions/D600.md). It holds two
    /// contents, and the restore read it after the second landed over the first. All of these must hold:
    /// - the target is `Latest` or `Txid`. An `AsOf` restore that reads the second content can give
    ///   a commit made after the instant, which is wrong whatever the store did
    ///   (docs/decisions/D670.md);
    /// - the replica was sent exactly two contents for the key, each naming a commit, the second
    ///   the newer one, and the second first landed during this restore's life;
    /// - the pages are a committed state, and what a restore to that transaction builds from the
    ///   replica as it stands;
    /// - a restore to the key itself, while the replica can still plan one, gives the commit the
    ///   second content names. When staging lost more than its newest file, the second content
    ///   continues a file the replica never got (docs/decisions/D643.md), and the pages are
    ///   another commit's or no commit's: wrong, and not the overwrite D604 accepts;
    /// - the same restore with the key's first content put back gives exactly what the start's did,
    ///   pages and transaction, a committed state too. So both restores reached the same
    ///   transaction, and the key lies on the way to it.
    ///
    /// # Errors
    /// A bug fault when the replica cannot be read or a restore cannot run.
    pub(super) fn newer_landing_explains(
        &self,
        target: RestoreTarget,
        began: usize,
        start: (Digest, Txid),
        got: (Digest, Txid),
    ) -> Result<bool, Violation> {
        let committed = |digest: &Digest| !self.w.history.log().find(digest).is_empty();
        if matches!(target, RestoreTarget::AsOf(_)) || !committed(&start.0) || !committed(&got.0) {
            return Ok(false);
        }
        let to = RestoreTarget::Txid(got.1);
        let remote = &self.w.remote_raw;
        let files = crate::oracle::replica_files(remote);
        let events = self.w.remote_recorder.events();
        let mut accepted = self.w.remote_recorder.resent_later();
        accepted.extend(&self.w.torn_replaced);
        for sent in self.w.sent_twice() {
            let key = sent.key;
            // A course stages what came after the first content, so its commit is the newer.
            let [(first, Some(older)), (second, Some(newer))] = sent.contents.as_slice() else {
                continue;
            };
            let landed = events.iter().position(|event| {
                matches!(event, RecorderEvent::Put { key: put, digest, .. }
                    if *put == key && digest == second)
            });
            if !accepted.contains(&key) || newer <= older || landed.is_none_or(|at| at < began) {
                continue;
            }
            let Some(body) = self.w.remote_recorder.body(&key, *first) else {
                continue;
            };
            let named = (self.w.model.commits().iter())
                .find(|rec| rec.id == *newer)
                .map(|rec| crate::history::image_digest(&rec.image));
            let at_key =
                crate::history::restored_digest(remote, RestoreTarget::Txid(key.range().max()))?;
            if at_key.is_ok_and(|(digest, _)| Some(digest) != named) {
                continue;
            }
            let now = crate::history::restored_digest(remote, to)?;
            let before = crate::oracle::restored_with(remote, &files, &[(key, &body)], to)?;
            if now.is_ok_and(|built| built == got)
                && before.is_ok_and(|built| (built.digest, built.reached) == start)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether, since the recorder held `began` events, a level-0 or snapshot file was put whose
    /// created-at time is before `instant`, the only files `AsOf` admits
    /// (docs/decisions/D476.md). Such a file is an upload that waited in staging, or a snapshot
    /// stamped when it began, so an `AsOf` made before it landed may give an older state than one
    /// made after. A compaction's output carries no commit the replica lacked, so it is not counted.
    fn commit_arrived_stamped_before(&self, began: usize, instant: Timestamp) -> bool {
        self.w
            .remote_recorder
            .events()
            .iter()
            .skip(began)
            .any(|event| {
                matches!(event, RecorderEvent::Put { key, created_at, .. }
                    if (key.level() == Level::ZERO || key.level() == Level::SNAPSHOT)
                        && *created_at < instant)
            })
    }
}

impl Runner {
    /// Whether `outcome` is a gap made only of transactions a bucket rollback took that the engine
    /// had not put again when the restore began, at recorder length `began`: the engine goes on
    /// above the hole, so a `Latest` or `AsOf` begun below it may list both sides. A `Txid` the restore could plan when it began never needs what lies above it.
    pub(super) fn gap_over_lost(
        &self,
        began: usize,
        target: RestoreTarget,
        outcome: &PlanOutcome,
    ) -> bool {
        let PlanOutcome::Gap {
            have_through,
            next_starts,
        } = outcome
        else {
            return false;
        };
        let lost = self.w.still_lost_before(began);
        let mut missing = (have_through.get().saturating_add(1)..next_starts.get()).peekable();
        !matches!(target, RestoreTarget::Txid(_))
            && missing.peek().is_some()
            && missing.all(|id| Txid::new(id).is_some_and(|id| lost.contains(&id)))
    }

    /// Whether `target` is an instant and `outcome` misses a transaction whose level-0 file was put
    /// before the instant and, since the recorder held `began` events, put again stamped at or
    /// after it: the second put of a file whose first was in doubt. The instant no longer admits
    /// the file, and the refusal says so.
    pub(super) fn restamped_past(
        &self,
        began: usize,
        target: RestoreTarget,
        outcome: &PlanOutcome,
    ) -> bool {
        let RestoreTarget::AsOf(instant) = target else {
            return false;
        };
        let missed = |key: &FileKey| {
            crate::store::is_uploaded_tx(*key)
                && match outcome {
                    PlanOutcome::Gap {
                        have_through,
                        next_starts,
                    } => key.range().max() > *have_through && key.range().min() < *next_starts,
                    // Nothing from transaction 1 to start from.
                    PlanOutcome::NoSnapshot { .. } => key.range().min() == Txid::MIN,
                    PlanOutcome::Plan(_)
                    | PlanOutcome::EmptyReplica
                    | PlanOutcome::InsideFile { .. }
                    | PlanOutcome::BeyondNewest { .. }
                    | PlanOutcome::AsOfInsideFile { .. }
                    | PlanOutcome::MalformedSnapshot { .. } => false,
                }
        };
        let events = self.w.remote_recorder.events();
        let (before, since) = events.split_at(began.min(events.len()));
        since.iter().any(|event| {
            let RecorderEvent::Put {
                key, created_at, ..
            } = event
            else {
                return false;
            };
            *created_at >= instant
                && missed(key)
                && before.iter().any(|first| {
                    matches!(first, RecorderEvent::Put { key: put, created_at, .. }
                        if put == key && *created_at < instant)
                })
        })
    }

    /// Whether the level-0 files put in this run carry created-at times that run backwards
    /// across `instant`: a transaction `a` stamped at or after it and a later transaction `b`
    /// stamped before it, the boundary where `AsOf` stops admitting a file
    /// (docs/decisions/D476.md) (the clock stepped back across a restart, and the first file
    /// after it was stamped from the earlier time), with either restore having reached `a`.
    /// The caller passes the newer of the two restores' transactions: the restore made at the
    /// start may be the one that went past `a`, through a file deleted since.
    ///
    /// The judge believed an `AsOf` instant picks the same chain from any listing that holds
    /// the transactions it names. That holds only while stamps rise with transactions. A
    /// compaction stamps its output with its newest input's time (here and in Go), so folding
    /// `a` and `b` into one file makes `a` eligible by `b`'s stamp, and the restore then
    /// reaches past `a` while the same restore over the level-0 files stopped before it. Both
    /// answers are what the contract says of the stamps the listing held; the history judge's
    /// as-of bound still holds the pages.
    fn stamps_straddle(&self, instant: Timestamp, reached: Txid) -> bool {
        let mut after: Option<Txid> = None;
        let mut before: Vec<Txid> = Vec::new();
        for event in self.w.remote_recorder.events() {
            let RecorderEvent::Put {
                key, created_at, ..
            } = event
            else {
                continue;
            };
            if !crate::store::is_uploaded_tx(key) {
                continue;
            }
            let txid = key.range().max();
            if created_at >= instant {
                after = Some(after.map_or(txid, |held| held.min(txid)));
            } else {
                before.push(txid);
            }
        }
        after.is_some_and(|a| a <= reached && before.iter().any(|b| *b > a))
    }
}

/// Plans a compaction or a delete can turn into a refusal for a target that had one.
const fn refused_by_deletes(outcome: &PlanOutcome) -> bool {
    match outcome {
        PlanOutcome::Gap { .. }
        | PlanOutcome::NoSnapshot { .. }
        | PlanOutcome::InsideFile { .. } => true,
        PlanOutcome::Plan(_)
        | PlanOutcome::EmptyReplica
        | PlanOutcome::BeyondNewest { .. }
        | PlanOutcome::AsOfInsideFile { .. }
        | PlanOutcome::MalformedSnapshot { .. } => false,
    }
}

/// The contents `key` held at recorder event `began` and took after it.
fn held_since<'a>(
    events: &'a [RecorderEvent],
    began: usize,
    key: &'a FileKey,
) -> impl Iterator<Item = u64> + 'a {
    let (before, after) = events.split_at(began.min(events.len()));
    let put = move |event: &RecorderEvent| match event {
        RecorderEvent::Put {
            key: put, digest, ..
        } if put == key => Some(Some(*digest)),
        RecorderEvent::Delete { keys, .. } if keys.contains(key) => Some(None),
        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
    };
    let at_start = before.iter().rev().find_map(put).flatten();
    at_start
        .into_iter()
        .chain(after.iter().filter_map(move |event| put(event).flatten()))
}
