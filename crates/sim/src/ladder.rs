//! Compressed maintenance ladders: the schedule a swarm seed may run under in place of Go's
//! defaults, so that compactions, snapshots and the retention they feed come due inside a
//! history of a few hundred ticks instead of after a day's clock jump.
//!
//! A ladder is built only through [`Maintenance::new`], so every drawn schedule is one a
//! configuration file can produce; no validation floor is bypassed. A tick is about a second,
//! so scaling Go's 24 hours down evenly would put level 1 at 20 ms, where every tick compacts
//! every level. The ladder is compressed per level instead: level 1 at 2 to 5 s, each level
//! above three to five times the one below, the snapshot two to four times the top level.

use std::time::Duration;

use lsr_core::{Entropy, Interval, L0Retention, Maintenance, SeededEntropy};

/// A drawn maintenance schedule: whole milliseconds, kept so a shrunk history can print it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ladder {
    levels: Vec<u64>,
    snapshot: u64,
    retention: u64,
    l0: Option<u64>,
    l0_check: u64,
    built: Maintenance,
}

impl Ladder {
    /// The schedule of these whole-millisecond settings (`l0` of `None` keeps level 0), or
    /// `None` when [`Maintenance::new`] or the level-0 check interval refuses them.
    #[must_use]
    pub fn new(
        levels: Vec<u64>,
        snapshot: u64,
        retention: u64,
        l0: Option<u64>,
        l0_check: u64,
    ) -> Option<Self> {
        let built = Maintenance::new(
            levels.iter().map(|ms| Duration::from_millis(*ms)).collect(),
            Duration::from_millis(snapshot),
            Duration::from_millis(retention),
            l0.map_or(L0Retention::Keep, |ms| {
                L0Retention::After(Duration::from_millis(ms))
            }),
        )
        .ok()?
        .with_l0_check_interval(Interval::new(Duration::from_millis(l0_check)).ok()?);
        Some(Self {
            levels,
            snapshot,
            retention,
            l0,
            l0_check,
            built,
        })
    }

    /// The schedule the engine runs.
    #[must_use]
    pub const fn maintenance(&self) -> &Maintenance {
        &self.built
    }

    /// One to three levels, the first at 2 to 5 s and each next three to five times the one
    /// below; the snapshot two to four times the top level; snapshot retention one to two
    /// times the snapshot interval; level-0 retention 5 to 30 s or kept; the level-0 check
    /// every 1 to 5 s (unset, it is decided every 120 s and up to 240 s behind a job, which
    /// swamps these windows).
    #[must_use]
    pub fn drawn(entropy: &SeededEntropy) -> Option<Self> {
        let count = entropy.below(3).saturating_add(1);
        let mut level = entropy.below(3_001).saturating_add(2_000);
        let mut levels = Vec::new();
        for _ in 0..count {
            levels.push(level);
            level = level.saturating_mul(entropy.below(3).saturating_add(3));
        }
        let top = levels.last().copied().unwrap_or(level);
        let snapshot = top.saturating_mul(entropy.below(3).saturating_add(2));
        let retention = snapshot.saturating_add(entropy.below(snapshot.saturating_add(1)));
        let l0 = (entropy.below(4) != 0).then(|| entropy.below(25_001).saturating_add(5_000));
        let l0_check = entropy.below(4_001).saturating_add(1_000);
        Self::new(levels, snapshot, retention, l0, l0_check)
    }

    /// Rust source that builds this ladder, for a printed scenario.
    #[must_use]
    pub fn source(&self) -> String {
        format!(
            "lsr_sim::ladder::Ladder::new(vec!{:?}, {}, {}, {:?}, {})",
            self.levels, self.snapshot, self.retention, self.l0, self.l0_check
        )
    }
}
