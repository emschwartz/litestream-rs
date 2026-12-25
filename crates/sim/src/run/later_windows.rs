//! A level with sources keeps compacting in later windows (docs/decisions/D660.md).
//!
//! Every other judge of compaction looks at what a put or a delete did. None asks whether a
//! level that has sources compacts them once a window passes, so an engine that compacted a
//! level once and never again (every later window read as already drained) passed every seed.
//! At the end of a run, with every fault healed and the engine at rest, this check records which
//! level-0 to level-7 files the next compaction of the level above reads
//! (`World::remote_next_run`: the first contiguous run, and none behind a hole, which a fill
//! closes first and a later window passes), moves the clock past the longest compaction
//! interval, lets the engine come to rest again, and requires each recorded file to be covered,
//! deleted or compacted away: its window has closed whatever the interval of its level.
//!
//! It judges nothing when the replica may legitimately keep a source: a file the store damaged (a
//! merge over it fails and waits), a stop or a degraded state that ends the rest (another
//! writer's files stop the engine), or a run with the oracle off.

use std::time::Duration;

use lsr_core::Level;

use super::Runner;
use crate::oracle::Violation;

impl Runner {
    /// Judges that each source waiting at the end of the run is compacted once the clock has
    /// passed every window (the module's doc).
    ///
    /// # Errors
    /// [`Violation::LevelNotCompacted`] for the first source still waiting.
    pub(super) fn later_windows_compact(&mut self) -> Result<(), Violation> {
        let damaged = !self.w.remote_faults.dealt().is_empty();
        if !self.judges.oracle || damaged {
            self.report.reach.bump("later_windows.unjudged");
            return Ok(());
        }
        let top = self.maintenance.top();
        let waiting: Vec<(Level, Vec<lsr_core::FileKey>)> = (1..=top.get())
            .filter_map(|level| {
                let source = Level::new(level.checked_sub(1)?)?;
                let keys = self.w.remote_next_run(source);
                (!keys.is_empty()).then_some((source, keys))
            })
            .collect();
        if waiting.is_empty() {
            self.report.reach.bump("later_windows.nothing_waiting");
            return Ok(());
        }
        // One second past the longest interval, after what the clock was set back by: every window
        // a waiting file fell in has closed. The engine booted since, so what holds a window
        // closed until the clock passes that time again is the time its newest file is listed
        // with, as in Go (docs/decisions/D778.md). That a process compacts again after a step
        // without a restart is for the scenarios (`tests/sim/wall_steps.rs`).
        let now = self.now();
        let behind = self.w.high.at_least(now).saturating_duration_since(now);
        let past = self
            .maintenance
            .interval(top)
            .map_or(Duration::ZERO, lsr_core::Interval::as_duration)
            .saturating_add(Duration::from_secs(1))
            .saturating_add(behind);
        self.clock_jump(i64::try_from(past.as_millis()).unwrap_or(i64::MAX));
        if !self.rest_counted(false)? {
            self.report.reach.bump("later_windows.ended");
            return Ok(());
        }
        for (source, keys) in waiting {
            let still = self.w.remote_merge_inputs(source);
            if let Some(key) = keys.iter().find(|key| still.contains(key)) {
                return Err(Violation::LevelNotCompacted {
                    level: source.get().saturating_add(1),
                    file: format!(
                        "{} {}-{}",
                        key.level().get(),
                        key.range().min().get(),
                        key.range().max().get()
                    ),
                });
            }
        }
        self.report.reach.bump("later_windows.judged");
        if !behind.is_zero() {
            self.report.reach.bump("later_windows.judged_behind");
        }
        Ok(())
    }
}
