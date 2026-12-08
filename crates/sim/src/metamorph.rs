//! Metamorphic reruns: a history that passed, changed by one step that must not change the
//! verdict (docs/decisions/D421.md).
//!
//! The judges decide a run from a summary (a window, a high-water mark, a process lifetime), and
//! a summary can forget across a restart, a repeat or a pause the history never drew. A pass
//! says nothing about those neighbours. Each [`Relation`] names a change the engine's contract
//! says cannot turn a pass into a failure, whatever the history around it, so a changed history
//! that fails is a false alarm of a judge, a fault of the harness or a bug of the engine, already
//! as small as one inserted step ([`Insertion::inserted`]). Which is for a person to read off the
//! violation; the change itself is never the answer.
//!
//! [`neighbours`] lists every place a relation applies in a history and [`pick`] draws one from
//! the seed, so a drawn history is rerun at one place and a pinned scenario at all of them.
//!
//! The relations are closed: [`repeatable`] matches every [`Op`] and [`EnvFault`] without a
//! wildcard, so a new operation forces a decision on whether repeating it is a relation.

use lsr_core::{Entropy, SeededEntropy};

use crate::Seed;
use crate::generate::{EnvFault, MetaOp, Op};

/// The idle ticks [`Relation::IdleTicks`] inserts at once: one, a few, a burst.
const IDLE_RUNS: [usize; 3] = [1, 3, 8];

/// A change to a passing history that the engine's contract says cannot change its verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relation {
    /// One more clean shutdown and start. A shutdown drains what is staged to the replica and
    /// the next boot resumes from the replica and staging, so no acknowledged commit and no
    /// restorable state is lost wherever it falls; the generator already draws it at any step.
    CleanRestart,
    /// An operation of [`repeatable`] kind done again, straight after itself or after the idle
    /// ticks that follow it. The second one finds the world as the first left it: a WAL already
    /// gone, a staging directory already empty, a request already made.
    RepeatedFault,
    /// One, three or eight idle ticks. A tick is the engine's unit of work, so another one with
    /// nothing new to read can only do what the engine was already due to do.
    IdleTicks,
}

impl Relation {
    /// Every relation.
    pub const ALL: [Self; 3] = [Self::CleanRestart, Self::RepeatedFault, Self::IdleTicks];

    /// The stream of the seed this relation draws its place from, apart from the history's.
    const fn stream(self) -> u64 {
        match self {
            Self::CleanRestart => 60,
            Self::RepeatedFault => 61,
            Self::IdleTicks => 62,
        }
    }
}

/// One place a [`Relation`] applies: steps to put before step `at` of a history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Insertion {
    relation: Relation,
    at: usize,
    inserted: Vec<Op>,
}

impl Insertion {
    /// The relation applied.
    #[must_use]
    pub const fn relation(&self) -> Relation {
        self.relation
    }

    /// The index in the original history before which the steps go.
    #[must_use]
    pub const fn at(&self) -> usize {
        self.at
    }

    /// The steps inserted: the whole difference from the original.
    #[must_use]
    pub fn inserted(&self) -> &[Op] {
        &self.inserted
    }

    /// `original` with the steps inserted.
    #[must_use]
    pub fn apply(&self, original: &[Op]) -> Vec<Op> {
        let (head, tail) = original.split_at(self.at.min(original.len()));
        head.iter()
            .chain(&self.inserted)
            .chain(tail)
            .cloned()
            .collect()
    }
}

/// Whether doing `op` a second time, with nothing but ticks between, finds the world as the first
/// left it. Every arm says why not where it is not.
#[must_use]
pub const fn repeatable(op: &Op) -> bool {
    match op {
        // A request is a flag, a heal ends faults that are already ended, a restore only reads.
        Op::Heal | Op::RequestSnapshot | Op::Restore => true,
        Op::EnvFault(fault) => match fault {
            // The WAL is gone; the staging directory is empty.
            EnvFault::DeleteWal | EnvFault::WipeStaging => true,
            // One-shot faults the next call consumes, and scenario-only world edits.
            EnvFault::Source(..)
            | EnvFault::ShmMidUpdate
            | EnvFault::ShmEndInsideTx
            | EnvFault::OverwriteLastFrame
            | EnvFault::UnlinkWal
            | EnvFault::EmptyDatabase
            | EnvFault::TruncateFails
            | EnvFault::FlipDatabasePage(_)
            | EnvFault::DriverWritesNothing => false,
        },
        Op::Meta(step) => match step {
            MetaOp::DeleteAll => true,
            // Each of these acts on "the newest" file, which the first one changes or removes.
            MetaOp::Save
            | MetaOp::Restore
            | MetaOp::DeleteNewest
            | MetaOp::FlipNewestByte
            | MetaOp::FlipOldestByte
            | MetaOp::TruncateNewest
            | MetaOp::StripNewestOrigin => false,
        },
        // The rest write, count, arm a one-shot fault or move a clock: a second one is a new event.
        Op::Commit { .. }
        | Op::CommitInTick { .. }
        | Op::Spill
        | Op::OtherConnectionCommit { .. }
        | Op::Rollback
        | Op::Vacuum { .. }
        | Op::OtherProcessReader { .. }
        | Op::OtherProcessCheckpoint(_)
        | Op::AppInTick { .. }
        | Op::Crash(_)
        | Op::StoreFault { .. }
        | Op::ClockJump(_)
        | Op::Pause { .. }
        | Op::Tick
        | Op::Settle
        | Op::UntilPublished
        | Op::Shutdown
        | Op::ShutdownWithSnapshot
        | Op::ShutdownWithRetention
        | Op::Stop { .. }
        | Op::Restart
        | Op::TrustLocal
        | Op::PowerLoss
        | Op::LyingWalSync
        | Op::Wal(_)
        | Op::Structured { .. }
        | Op::SaveDatabase
        | Op::PutBackDatabase { .. }
        | Op::OurReader { .. }
        | Op::Remote(_)
        | Op::AppAutocheckpoint(_)
        | Op::HttpFault(_)
        | Op::LandLate(_)
        | Op::Parts(_)
        | Op::Shrink { .. }
        | Op::SecondWriter { .. }
        | Op::StagingDamage(_)
        | Op::WalDamage { .. }
        | Op::Hold { .. }
        | Op::Verify => false,
    }
}

/// Every place `relation` applies in `original`: none for [`Relation::RepeatedFault`] when the
/// history has no [`repeatable`] step.
#[must_use]
pub fn neighbours(original: &[Op], relation: Relation) -> Vec<Insertion> {
    let at_each_step = |inserted: Vec<Op>| {
        (0..=original.len()).map(move |at| Insertion {
            relation,
            at,
            inserted: inserted.clone(),
        })
    };
    match relation {
        Relation::CleanRestart => at_each_step(vec![Op::Shutdown]).collect(),
        Relation::IdleTicks => IDLE_RUNS
            .into_iter()
            .flat_map(|ticks| at_each_step(vec![Op::Tick; ticks]))
            .collect(),
        Relation::RepeatedFault => original
            .iter()
            .enumerate()
            .filter(|(_, op)| repeatable(op))
            .flat_map(|(site, op)| {
                let after = site.saturating_add(1);
                // Straight after, or after the idle ticks that follow, where the engine has looked.
                let ticks = original
                    .iter()
                    .skip(after)
                    .take_while(|op| **op == Op::Tick);
                let later = after.saturating_add(ticks.count());
                [after, later].into_iter().map(|at| Insertion {
                    relation,
                    at,
                    inserted: vec![op.clone()],
                })
            })
            .collect(),
    }
}

/// One of [`neighbours`], the one `seed` picks.
#[must_use]
pub fn pick(seed: Seed, original: &[Op], relation: Relation) -> Option<Insertion> {
    let mut all = neighbours(original, relation);
    let entropy = SeededEntropy::new(seed.stream(relation.stream()));
    let upper = u64::try_from(all.len()).unwrap_or(u64::MAX);
    if upper == 0 {
        return None;
    }
    let index = usize::try_from(entropy.below(upper)).unwrap_or(0);
    (index < all.len()).then(|| all.swap_remove(index))
}
