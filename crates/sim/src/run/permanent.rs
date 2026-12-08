//! The permanent-fault tail (docs/decisions/D331.md): conditions that never heal, each held
//! for as long as the tail's commits, with the outcome its row of docs/decisions/D173.md
//! requires.
//!
//! The healthy tail ([`super::tail`]) judges liveness once every fault has healed. This phase
//! comes before it, from the settled, healthy engine the idle check leaves: it puts a drawn
//! subset of survivable conditions in place, runs the tail's commits under them, then lifts them,
//! and the healthy tail that follows judges the recovery. Every condition is an existing
//! injector held longer, never a new fault law. No process dies in it ([`Runner::kill_armed`] is
//! off and the phase draws no crash), because a restart forgets the retry counts a degraded
//! state is made of (docs/decisions/D174.md).
//!
//! The table is [`Condition::outcome`], written from D173's "Handled" and "Continues" rows,
//! never from the engine's fault policy:
//!
//! | Condition | Replication must | Health must |
//! |---|---|---|
//! | [`Condition::DeletesDenied`] | every commit reaches the replica within the lag bound | the maintenance task is degraded as denied for permission once a delete was refused; sync and upload never degrade; never a stop |
//! | [`Condition::RequestsFail`] | every commit reaches the replica within the lag bound, the window starting again after each fault that fired | no task stalled unless faults fired at least [`lsr_core::STALLED_AFTER`] times in the phase; never a stop |
//! | [`Condition::ReadersHeld`] | every commit reaches the replica within the lag bound (the WAL bound is waived) | the checkpoint task may be stalled as readers held or busy; sync and upload never degrade; never a stop |
//! | [`Condition::StoreDown`], [`Condition::UploadsHang`] | nothing | some task stalled as the store being transient, once the condition failed [`lsr_core::STALLED_AFTER`] calls in the phase; the replica still restores (both judges, at least what was acknowledged) |
//! | [`Condition::CredentialsRevoked`] | nothing | some task degraded as denied for credentials, or the engine stopped for it |
//! | [`Condition::DiskFull`] | nothing | some task stalled as the local disk being full |
//!
//! A halting condition is held past the fail-stop bound. Once it is lifted, and before anything
//! restarts the process, a trip it caused must clear (docs/decisions/D387.md).
//!
//! Conditions that halt replication dominate: with one in the set, only its row is judged. Of
//! the others, the draw never pairs two that fail the same calls.

use std::io::ErrorKind;
use std::time::Duration;

use lsr_core::{DegradedCause, Denied, Stall, StopCause, StoreError, StoreOp, Task};

use super::hold::{ALL_OPS, Placed};
use super::tail::{Rule, TAIL_COMMITS};
use super::{Runner, Step, small};
use crate::generate::Hold;
use crate::oracle::Violation;
use crate::store::{FaultShape, HeldFault};

/// What a permanent-fault tail failed to show: a row's required outcome that did not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missed {
    /// The engine stopped, where no row stops it (or for a cause other than the row's).
    Stopped(StopCause),
    /// Replication was halted for the whole phase and no task reported the row's cause.
    NotReported(Condition),
    /// Deletes were refused for permission and no maintenance task said so.
    DeletesUnreported,
    /// The store has no conditional writes and the upload task never said so.
    NoConditionalWritesUnreported,
    /// A task stalled with fewer faults than make one.
    StalledWithoutFaults {
        /// Faults that fired in the phase.
        fired: u64,
    },
    /// Sync or upload degraded under a condition that leaves them healthy.
    Degraded {
        /// The task.
        task: Task,
        /// What it reported.
        cause: DegradedCause,
    },
}

/// A condition of the permanent-fault tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// The store refuses every delete as a permission denial.
    DeletesDenied,
    /// This many requests in a thousand fail as transient, on every operation.
    RequestsFail(u16),
    /// Other processes hold read transactions on the WAL.
    ReadersHeld,
    /// Every call on the replica fails as transient.
    StoreDown,
    /// Every upload to the replica hangs until the client gives up.
    UploadsHang,
    /// Every call on the replica is refused as unauthorized.
    CredentialsRevoked,
    /// Every staging upload fails as the disk is full.
    DiskFull,
}

/// What a condition requires of the run, from its row of the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    /// Replication goes on, and health says what the module doc's table says.
    Progress,
    /// Replication halts, and some task reports this cause.
    Halts(Reported),
}

/// The cause a halting condition has some task report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reported {
    StoreTransient,
    CredentialsDenied,
    DiskFull,
}

impl Reported {
    const fn matches(self, cause: DegradedCause) -> bool {
        match self {
            Self::StoreTransient => matches!(cause, DegradedCause::Stalled(Stall::StoreTransient)),
            Self::CredentialsDenied => {
                matches!(cause, DegradedCause::StoreDenied(Denied::Credentials))
            }
            Self::DiskFull => matches!(cause, DegradedCause::Stalled(Stall::LocalDiskFull)),
        }
    }

    /// The failures between two counts of fired faults ([`Runner::faults_fired`]) toward the
    /// row's stall, `None` where the row's report is owed whatever the count.
    const fn stall_failures(
        self,
        before: (u64, u64, u64, usize),
        after: (u64, u64, u64, usize),
    ) -> Option<u64> {
        match self {
            // The row's conditions are held in the replica store's fault layer, which counts
            // each call they fail.
            Self::StoreTransient => Some(after.1.saturating_sub(before.1)),
            // A full disk fails the sync task, which has a turn every tick: its row stays owed
            // for the whole phase.
            Self::CredentialsDenied | Self::DiskFull => None,
        }
    }
}

impl Condition {
    /// The row of the table.
    pub(super) const fn outcome(self) -> Outcome {
        match self {
            Self::DeletesDenied | Self::RequestsFail(_) | Self::ReadersHeld => Outcome::Progress,
            Self::StoreDown | Self::UploadsHang => Outcome::Halts(Reported::StoreTransient),
            Self::CredentialsRevoked => Outcome::Halts(Reported::CredentialsDenied),
            Self::DiskFull => Outcome::Halts(Reported::DiskFull),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::DeletesDenied => "deletes_denied",
            Self::RequestsFail(_) => "requests_fail",
            Self::ReadersHeld => "readers_held",
            Self::StoreDown => "store_down",
            Self::UploadsHang => "uploads_hang",
            Self::CredentialsRevoked => "credentials_revoked",
            Self::DiskFull => "disk_full",
        }
    }

    /// The hold that puts a halting condition in place.
    const fn hold(self) -> Option<Hold> {
        match self {
            Self::StoreDown => Some(Hold::StoreDownAll),
            Self::UploadsHang => Some(Hold::Hang(StoreOp::Upload)),
            Self::CredentialsRevoked => Some(Hold::CredentialsRevoked),
            Self::DiskFull => Some(Hold::DiskFull),
            Self::DeletesDenied | Self::RequestsFail(_) | Self::ReadersHeld => None,
        }
    }
}

/// What the non-halting conditions of a set impose: what the tail's commit loop needs to know.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Imposed {
    pub(super) deletes_denied: bool,
    pub(super) requests_fail: bool,
    pub(super) readers_held: bool,
    /// The store has no conditional writes (the first row of D173's table, a whole-run
    /// condition the run draws itself): upload reports it and goes on.
    pub(super) no_create_only: bool,
}

impl Imposed {
    fn of(set: &[Condition]) -> Self {
        let mut imposed = Self::default();
        for condition in set {
            match condition {
                Condition::DeletesDenied => imposed.deletes_denied = true,
                Condition::RequestsFail(_) => imposed.requests_fail = true,
                Condition::ReadersHeld => imposed.readers_held = true,
                Condition::StoreDown
                | Condition::UploadsHang
                | Condition::CredentialsRevoked
                | Condition::DiskFull => {}
            }
        }
        imposed
    }

    /// Whether a task may report `cause` while these hold (the table's "never a stop" and
    /// "sync and upload never degrade" are in what this refuses).
    pub(super) fn allows(self, task: Task, cause: DegradedCause) -> bool {
        match (task, cause) {
            (Task::Upload, DegradedCause::ConditionalWritesUnsupported) => self.no_create_only,
            (Task::Sync | Task::Upload, _) => false,
            (_, DegradedCause::StoreDenied(Denied::Permission)) => self.deletes_denied,
            (_, DegradedCause::Stalled(Stall::StoreTransient)) => self.requests_fail,
            (Task::Checkpoint, DegradedCause::Stalled(Stall::ReadersHeld | Stall::SqliteBusy)) => {
                self.readers_held
            }
            (_, _) => false,
        }
    }
}

/// Simulated time between two commits while a condition halts replication: forty of them span
/// longer than the fail-stop bound ([`lsr_core::MaxUnreplicatedAge::DEFAULT`], ten minutes), as
/// a provider's outage does.
const HALT_GAP: Duration = Duration::from_secs(20);

/// Ticks an age trip may stand once the condition is lifted and nothing fails: time for a retry
/// wait to end and the backlog to go up, with room to spare.
const CLEAR_TICKS: u32 = 2_000;

enum Standing {
    Hold(Option<Placed>),
    Remote(Vec<HeldFault>),
    Readers(Vec<crate::sqlite::ReaderId>),
}

impl Runner {
    /// The phase: see the module doc.
    pub(super) fn permanent_tail(&mut self) -> Result<(), Violation> {
        if self.permanent.is_empty() {
            return Ok(());
        }
        let degraded = Task::ALL.iter().any(|task| {
            self.actor
                .degraded(*task)
                .is_some_and(|d| d.cause != DegradedCause::ConditionalWritesUnsupported)
        });
        // A one-shot fault the history left unmet would fire inside the phase, and what it
        // reports is no row's: the phase starts from a world that holds only what it places.
        if self
            .w
            .remote_faults
            .pending()
            .saturating_add(self.w.staging_faults.pending())
            > 0
        {
            self.report.reach.bump("permanent.cancelled_faults");
            self.w.remote_faults.cancel_pending();
            self.w.staging_faults.cancel_pending();
        }
        if !self.actor.booted() || degraded {
            if degraded {
                for task in Task::ALL {
                    if let Some(d) = self.actor.degraded(task) {
                        self.report.reach.bump(format!(
                            "permanent.skipped.degraded.{}",
                            crate::reach::variant(&d.cause)
                        ));
                    }
                }
            } else {
                self.report.reach.bump("permanent.skipped.unbooted");
            }
            return Ok(());
        }
        self.tail = true;
        self.kill_armed = false;
        self.permanent_seen.clear();
        let set = std::mem::take(&mut self.permanent);
        let halting = set
            .iter()
            .copied()
            .find(|c| c.outcome() != Outcome::Progress);
        let standing = match halting {
            Some(halting) => vec![self.place_halting(halting)],
            None => set.iter().map(|c| self.place_standing(*c)).collect(),
        };
        self.report.reach.bump("permanent.runs");
        let judged = match halting {
            Some(halting) => self.halted_commits(halting),
            None => self.progress_commits(&set),
        };
        for one in standing {
            self.lift_standing(one);
        }
        self.permanent = set;
        judged?;
        if halting.is_some() {
            self.clears_in_place()?;
        }
        // Recovery, as the end of every run judges it: the engine drains, the replica restores,
        // and the healthy tail that follows runs on an engine that starts again. (Not the idle
        // check: the phase's commits are fresh level-0 files, and an engine settles only after
        // the retention windows that age them out, longer than that check waits.)
        self.drain()?;
        self.restore_all()?;
        self.reboot();
        self.app.restarted(self.op_began_at);
        self.after_permanent = true;
        Ok(())
    }

    fn place_halting(&mut self, condition: Condition) -> Standing {
        match condition.hold() {
            Some(hold) => Standing::Hold(self.place(hold)),
            None => Standing::Hold(None),
        }
    }

    fn place_standing(&mut self, condition: Condition) -> Standing {
        match condition {
            Condition::DeletesDenied => {
                let err = StoreError::Denied {
                    op: StoreOp::Delete,
                    why: Denied::Permission,
                };
                Standing::Remote(vec![self.w.remote_faults.hold(StoreOp::Delete, err)])
            }
            Condition::RequestsFail(per_mille) => Standing::Remote(
                ALL_OPS
                    .into_iter()
                    .map(|op| {
                        let err = StoreError::Transient {
                            op,
                            kind: ErrorKind::ConnectionReset,
                        };
                        self.w
                            .remote_faults
                            .held(op, 0, FaultShape::Rate { per_mille, err })
                    })
                    .collect(),
            ),
            Condition::ReadersHeld => {
                let count = small(&self.rng, 2).saturating_add(1);
                Standing::Readers(
                    (0..count)
                        .map(|_| self.w.sqlite.other_process_reader_begin())
                        .collect(),
                )
            }
            Condition::StoreDown
            | Condition::UploadsHang
            | Condition::CredentialsRevoked
            | Condition::DiskFull => self.place_halting(condition),
        }
    }

    fn lift_standing(&mut self, standing: Standing) {
        match standing {
            Standing::Hold(placed) => self.lift(placed),
            Standing::Remote(held) => {
                for one in held {
                    self.w.remote_faults.release(one);
                }
            }
            Standing::Readers(readers) => {
                for id in readers {
                    self.w.sqlite.other_process_reader_end(id);
                }
            }
        }
    }

    /// After a halting condition is lifted, before anything restarts the process: an age trip it
    /// caused clears in the same process. (The drain that follows ends in a new process, which
    /// forgets the trip, so nothing later could see one that never clears.)
    fn clears_in_place(&mut self) -> Result<(), Violation> {
        let tripped = |runner: &Self| {
            matches!(
                runner.actor.trip(),
                Some(lsr_core::Trip::UnreplicatedTooLong { .. })
            )
        };
        if !tripped(self) {
            return Ok(());
        }
        self.report.reach.bump("permanent.tripped");
        for _ in 0..CLEAR_TICKS {
            let (step, _) = self.step(None)?;
            if self.ends_idle(&step)? {
                self.report.reach.bump("permanent.tripped.unarmed");
                return Ok(());
            }
            if !tripped(self) {
                self.report.reach.bump("permanent.tripped.cleared");
                return Ok(());
            }
        }
        Err(Violation::FalseTrip {
            trip: format!("{:?}", self.actor.trip()),
            detail: "the outage ended and the trip never cleared".to_owned(),
        })
    }

    /// Records what each task reports now, for the health judgment at the phase's end.
    pub(super) fn note_permanent(&mut self) {
        for task in Task::ALL {
            if let Some(degraded) = self.actor.degraded(task)
                && !self.permanent_seen.contains(&(task, degraded.cause))
            {
                self.permanent_seen.push((task, degraded.cause));
            }
        }
    }

    /// A step under non-halting conditions: never a stop, and a degraded task only as the
    /// table allows.
    pub(super) fn permanent_step(&self, step: &Step, imposed: Imposed) -> Result<(), Violation> {
        match step {
            Step::Stopped(cause) => Err(Violation::PermanentTail {
                missed: Missed::Stopped(*cause),
            }),
            Step::Degraded(cause) => {
                let allowed = Task::ALL.iter().any(|task| {
                    self.actor
                        .degraded(*task)
                        .is_some_and(|d| d.cause == *cause && imposed.allows(*task, *cause))
                });
                if allowed || self.reports_damage(*cause) {
                    Ok(())
                } else {
                    Err(Violation::UnexpectedDegraded { cause: *cause })
                }
            }
            Step::Ran | Step::Drained(_) | Step::Crashed => Ok(()),
        }
    }

    /// Whether `cause` is maintenance's true report of damage the run left on the replica. The
    /// damage stays there, and maintenance reports it whenever it next merges across the key: no
    /// condition of the table causes or clears that, whether it halts replication or not, so the
    /// table does not list it (docs/decisions/D343.md).
    fn reports_damage(&self, cause: DegradedCause) -> bool {
        cause == DegradedCause::RemoteCorrupt
            && self.remote_damage_stands()
            && self
                .actor
                .degraded(Task::Maintenance)
                .is_some_and(|degraded| degraded.cause == cause)
    }

    /// Commits under non-halting conditions: the tail's loop, every commit reaching the replica
    /// within its bound, then the health the rows require.
    fn progress_commits(&mut self, set: &[Condition]) -> Result<(), Violation> {
        let imposed = Imposed {
            no_create_only: self.w.no_create_only,
            ..Imposed::of(set)
        };
        let fired0 = self.faults_fired();
        let refused0 = self.denied_deletes();
        if !self.tail_commits(TAIL_COMMITS, Rule::Permanent(imposed))? {
            return Ok(());
        }
        for condition in set {
            self.report
                .reach
                .bump(format!("permanent.{}.judged", condition.name()));
        }
        for task in [Task::Sync, Task::Upload] {
            if let Some(degraded) = self.actor.degraded(task)
                && !imposed.allows(task, degraded.cause)
            {
                return Err(Violation::PermanentTail {
                    missed: Missed::Degraded {
                        task,
                        cause: degraded.cause,
                    },
                });
            }
        }
        if imposed.no_create_only {
            let reported = self
                .permanent_seen
                .contains(&(Task::Upload, DegradedCause::ConditionalWritesUnsupported));
            if !reported {
                return Err(Violation::PermanentTail {
                    missed: Missed::NoConditionalWritesUnreported,
                });
            }
            self.report.reach.bump("permanent.no_create_only.reported");
        }
        if imposed.deletes_denied && self.denied_deletes() > refused0 {
            self.report.reach.bump("permanent.deletes_denied.refused");
            let reported = self.permanent_seen.iter().any(|(task, cause)| {
                *task == Task::Maintenance
                    && matches!(cause, DegradedCause::StoreDenied(Denied::Permission))
            });
            if !reported {
                return Err(Violation::PermanentTail {
                    missed: Missed::DeletesUnreported,
                });
            }
            self.report.reach.bump("permanent.deletes_denied.reported");
        }
        let fired = self.faults_fired().1.saturating_sub(fired0.1);
        let stalled = self
            .permanent_seen
            .iter()
            .any(|(_, cause)| matches!(cause, DegradedCause::Stalled(_)));
        let threshold = u64::from(lsr_core::STALLED_AFTER.get());
        if imposed.requests_fail && !imposed.readers_held && stalled && fired < threshold {
            return Err(Violation::PermanentTail {
                missed: Missed::StalledWithoutFaults { fired },
            });
        }
        Ok(())
    }

    /// Delete calls the store refused in the phase.
    pub(super) fn denied_deletes(&self) -> u64 {
        self.w
            .remote_faults
            .hits()
            .iter()
            .filter(|(op, _, _)| *op == StoreOp::Delete)
            .fold(0_u64, |sum, (_, _, n)| sum.saturating_add(u64::from(*n)))
    }

    /// Commits under a condition that halts replication: nothing is required to reach the
    /// replica, a task must report the row's cause once the condition failed enough calls to make
    /// one ([`lsr_core::STALLED_AFTER`] for a stall, as the fault policy counts them), and the
    /// replica must still restore. A task tries again only on its turn, which the WAL step and
    /// maintenance share (`docs/decisions/D217.md`), so a phase can end with fewer failures.
    fn halted_commits(&mut self, condition: Condition) -> Result<(), Violation> {
        let Outcome::Halts(reported) = condition.outcome() else {
            return Ok(());
        };
        let fired0 = self.faults_fired();
        let mut stopped = false;
        'commits: for _ in 0..TAIL_COMMITS {
            self.commit(2, false);
            for _ in 0..2 {
                let (step, _) = self.step(None)?;
                self.note_permanent();
                match step {
                    Step::Stopped(cause) => {
                        if !(reported == Reported::CredentialsDenied
                            && cause == StopCause::StoreDenied(Denied::Credentials))
                        {
                            return Err(Violation::PermanentTail {
                                missed: Missed::Stopped(cause),
                            });
                        }
                        stopped = true;
                        break 'commits;
                    }
                    Step::Degraded(cause)
                        if !reported.matches(cause) && !self.reports_damage(cause) =>
                    {
                        return Err(Violation::UnexpectedDegraded { cause });
                    }
                    Step::Degraded(_) | Step::Ran | Step::Drained(_) | Step::Crashed => {}
                }
            }
            self.w.clock.advance(HALT_GAP);
        }
        let said = self
            .permanent_seen
            .iter()
            .any(|(_, cause)| reported.matches(*cause));
        let owed = reported
            .stall_failures(fired0, self.faults_fired())
            .is_none_or(|fired| fired >= u64::from(lsr_core::STALLED_AFTER.get()));
        if !said && !stopped && !owed {
            self.report
                .reach
                .bump(format!("permanent.{}.too_few_failures", condition.name()));
            return self.restore_all();
        }
        if !said && !stopped {
            return Err(Violation::PermanentTail {
                missed: Missed::NotReported(condition),
            });
        }
        self.report
            .reach
            .bump(format!("permanent.{}.judged", condition.name()));
        self.restore_all()
    }
}
