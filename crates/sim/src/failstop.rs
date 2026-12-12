//! The fail-stop judge: no false trip, over every run.
//!
//! What may trip, and what the judge asks of each:
//! - a stop: the run already judges every stop against what it expects;
//! - refused at boot: a store refusal fired in this life, and this life has not booted.
//!
//! A commit that waits long for the replica trips nothing (`docs/decisions/D603.md`), so there
//! is no age to judge.

use lsr_core::Trip;

use crate::oracle::Violation;

/// The simulator's view of the store's refusals.
#[derive(Clone, Debug, Default)]
pub struct FailStopJudge {
    /// A store refusal fired since the last start.
    refused: bool,
}

impl FailStopJudge {
    /// A process start: refusals seen before it are the last life's.
    pub const fn started(&mut self) {
        self.refused = false;
    }

    /// After a tick: whether a store refusal fired in it.
    pub const fn saw(&mut self, refusal_fired: bool) {
        self.refused |= refusal_fired;
    }

    /// Judges the engine's trip, for a life that has (`booted`) or has not booted.
    ///
    /// # Errors
    /// [`Violation::FalseTrip`] when nothing the simulator knows explains it.
    pub fn judge(&self, trip: Option<Trip>, booted: bool) -> Result<(), Violation> {
        let wrong = |detail: &str| {
            Err(Violation::FalseTrip {
                trip: format!("{trip:?}"),
                detail: detail.to_owned(),
            })
        };
        match trip {
            None | Some(Trip::Stopped(_)) => Ok(()),
            Some(Trip::RefusedAtStart(_)) if booted => {
                wrong("this life already listed the replica")
            }
            Some(Trip::RefusedAtStart(_)) if !self.refused => {
                wrong("no store refusal fired in this life")
            }
            Some(Trip::RefusedAtStart(_)) => Ok(()),
        }
    }
}

/// How often a store's scheduled faults have fired: in all, as a refusal, and as an answer that
/// cannot be believed (the object published and the commit reported failed or wrong).
#[must_use]
pub fn fired(handle: &crate::store::FaultHandle) -> Fired {
    handle
        .hits()
        .iter()
        .fold(Fired::default(), |was, (_, shape, hits)| {
            let hits = u64::from(*hits);
            let (denied, doubtful) = match shape {
                crate::store::FaultShape::Error(err)
                | crate::store::FaultShape::Rate { err, .. } => {
                    (matches!(err, lsr_core::StoreError::Denied { .. }), false)
                }
                // A timeout says nothing of whether the request landed.
                crate::store::FaultShape::Hang | crate::store::FaultShape::HangEvery => {
                    (false, false)
                }
                crate::store::FaultShape::ErrorAfterPublish(_)
                | crate::store::FaultShape::HangAfterPublish
                | crate::store::FaultShape::SizeMismatch
                | crate::store::FaultShape::ChecksumMismatch
                | crate::store::FaultShape::CorruptPublish => (false, true),
                // The sweep is best effort: its refusal never trips.
                crate::store::FaultShape::FlipByteOnRead { .. }
                | crate::store::FaultShape::Scratch(_) => (false, false),
            };
            let only = |yes: bool| if yes { hits } else { 0 };
            Fired {
                all: was.all.saturating_add(hits),
                refused: was.refused.saturating_add(only(denied)),
                doubtful: was.doubtful.saturating_add(only(doubtful)),
            }
        })
}

/// Fault fires, counted by [`fired`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fired {
    /// Every fire.
    pub all: u64,
    /// Fires that were a store refusal.
    pub refused: u64,
    /// Fires whose commit published the object and answered failed or wrong.
    pub doubtful: u64,
}
