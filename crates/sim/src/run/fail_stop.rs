//! The fail-stop judge's place in the run loop (`crate::failstop`): after every tick it learns
//! whether a store refusal fired and judges the engine's trip.

use lsr_ltx::Timestamp;

use super::Runner;
use crate::failstop::Fired;
use crate::oracle::Violation;

impl Runner {
    /// Judges the engine's trip after the tick that began at `began`; `fired0` is what the
    /// stores' faults had fired before it.
    pub(super) fn judge_fail_stop(
        &mut self,
        began: Timestamp,
        fired0: (Fired, Fired),
    ) -> Result<(), Violation> {
        self.fail_stop
            .saw(self.remote_fired().refused > fired0.0.refused);
        let trip = self.actor.trip();
        if self.report.trips.last().map(|(_, was)| *was) != Some(trip) {
            self.report.trips.push((began, trip));
        }
        self.fail_stop.judge(trip, self.booted)
    }

    /// Whether every level-0 file in staging ends at or before the replica's newest
    /// transaction: nothing staged waits to be uploaded (a staging put back from an older
    /// backup is behind it). A store that cannot be listed says nothing waits not.
    pub(super) fn nothing_staged_waits(&self) -> bool {
        let staged = match self.w.newest_staged() {
            Ok(staged) => staged.map(|info| info.key.range().max().get()),
            Err(_) => return false,
        };
        staged.is_none_or(|staged| {
            self.w
                .remote_newest()
                .is_some_and(|remote| staged <= remote)
        })
    }
}
