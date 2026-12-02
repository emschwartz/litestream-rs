//! The runner's side of a replica store without conditional writes (`docs/decisions.md` D79):
//! the world fact, and the judge that no level-0 file is replaced on such a store before the
//! engine reports it.
//!
//! On a store that refuses create-only writes, the engine's uploads replace, as Go's do, and
//! nothing refuses another writer's file under the same key. D79 makes that loud: the upload task
//! stands degraded at `ConditionalWritesUnsupported` (or the engine stops). The judge holds the
//! engine to it: every level-0 replace the replica takes in such a world must find the upload task
//! degraded, or the engine stopped. A task holds one degraded cause, so while another fault holds
//! it (revoked credentials, say) health names that one, and the store's cause shows again at the
//! task's next success; what may never happen is a replace while health calls uploads healthy.

use lsr_core::{DegradedCause, FileKey, Level, StopCause, Task, WriteMode};

use super::Runner;
use crate::oracle::Violation;
use crate::store::RecorderEvent;

impl Runner {
    /// From now on the replica's store refuses every create-only commit; the engine's stop on it
    /// is legitimate.
    pub(super) fn refuse_create_only(&mut self) {
        self.w.remote_raw.refuse_create_only();
        self.w.no_create_only = true;
        self.expect(StopCause::ConditionalWritesUnsupported);
        self.report.reach.bump("remote.no_create_only");
    }

    /// Every level-0 replace the replica took since the last call, on a store without
    /// conditional writes, came with the upload task degraded.
    pub(super) fn judge_unguarded(&mut self) -> Result<(), Violation> {
        let events = self.w.remote_recorder.events();
        let from = self.unguarded_seen.min(events.len());
        self.unguarded_seen = events.len();
        let reported = self.actor.degraded(Task::Upload).is_some();
        self.note_late_sent();
        if !self.w.no_create_only {
            return Ok(());
        }
        self.judge_replaces(events.get(from..).unwrap_or_default(), reported)
    }

    /// Notes, for each request newly kept to land late, whether the process that sent it has
    /// reported. Asked after each tick and before a process is replaced, so one process's report
    /// never stands for another's request.
    pub(super) fn note_late_sent(&mut self) {
        let late = self.w.remote_raw.wire().map_or(0, |wire| wire.late());
        let reported = self.actor.degraded(Task::Upload).is_some();
        self.late_reported.resize(late, reported);
    }

    /// Delivers the late request at `at` and judges what it replaced by what the process that
    /// sent it had reported; whether there was one.
    pub(super) fn land_late(&mut self, at: usize) -> Result<bool, Violation> {
        let from = self.w.remote_recorder.events().len();
        if !self.w.land_late(at) {
            return Ok(false);
        }
        let reported = at < self.late_reported.len() && self.late_reported.remove(at);
        let events = self.w.remote_recorder.events();
        self.w.taint.landed_late(from..events.len());
        self.unguarded_seen = events.len();
        if self.w.no_create_only {
            let landed = events.get(from..).unwrap_or_default();
            self.judge_replaces(landed, reported)?;
            self.report.reach.add(
                "remote.replaced_unguarded.late",
                u64::from(landed.iter().any(|event| replaced(event).is_some())),
            );
        }
        Ok(true)
    }

    fn judge_replaces(
        &mut self,
        events: &[RecorderEvent],
        reported: bool,
    ) -> Result<(), Violation> {
        for event in events {
            let Some(key) = replaced(event) else {
                continue;
            };
            guarded(key, reported)?;
            self.report.reach.bump("remote.replaced_unguarded");
            if self
                .actor
                .degraded(Task::Upload)
                .map(|degraded| degraded.cause)
                == Some(DegradedCause::ConditionalWritesUnsupported)
            {
                self.report.reach.bump("remote.replaced_unguarded.named");
            }
        }
        Ok(())
    }
}

/// The level-0 key `event` replaced, if it did.
fn replaced(event: &RecorderEvent) -> Option<FileKey> {
    match event {
        RecorderEvent::Put { key, mode, .. }
            if *mode == WriteMode::Replace && key.level() == Level::ZERO =>
        {
            Some(*key)
        }
        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
    }
}
/// A level-0 replace must be one the process that sent it had reported.
fn guarded(key: FileKey, reported: bool) -> Result<(), Violation> {
    if reported {
        return Ok(());
    }
    Err(Violation::UnguardedReplace {
        key: key.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use lsr_core::WriteMode;
    use lsr_ltx::Timestamp;

    use super::{guarded, replaced};
    use crate::oracle::Violation;
    use crate::store::RecorderEvent;

    fn put(mode: WriteMode) -> RecorderEvent {
        RecorderEvent::Put {
            key: lsr_core::FileKey::staged(lsr_ltx::Txid::new(1).unwrap()),
            mode,
            header: None,
            origin: None,
            created_at: Timestamp::from_unix_millis(1),
            size: 1,
            digest: 1,
            begun: Timestamp::from_unix_millis(1),
            at: Timestamp::from_unix_millis(1),
            high: Timestamp::from_unix_millis(1),
        }
    }

    /// A replace nothing reported still fails, late or not; a create-only write is no replace.
    #[test]
    fn an_unreported_replace_fails() {
        let key = replaced(&put(WriteMode::Replace)).unwrap();
        assert!(matches!(
            guarded(key, false),
            Err(Violation::UnguardedReplace { .. })
        ));
        guarded(key, true).unwrap();
        assert!(replaced(&put(WriteMode::New)).is_none());
    }
}
