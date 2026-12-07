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
//!
//! It also keeps, for every request held to land late, what the runner saw when it was sent:
//! the process, its report, and the replica's files. A late compaction output is judged against
//! those files, the replica its process planned from. A dead process's late level-0 upload that
//! lands after a boot without staged copies excuses the running process's stop for another
//! writer (`docs/decisions/D399.md`).

use lsr_core::{DegradedCause, FileInfo, FileKey, Level, StopCause, Task, WriteMode};

use super::Runner;
use crate::oracle::Violation;
use crate::store::RecorderEvent;

/// One request kept to land late, as the runner saw it when it was sent.
#[derive(Clone, Debug)]
pub(super) struct LateSent {
    /// Whether the process that sent it had reported the upload task degraded.
    reported: bool,
    /// The process that sent it ([`Runner::processes`]).
    process: u32,
    /// The replica recorder's length then.
    events: usize,
    /// The files the replica held then: what the process planned from.
    files: Vec<FileInfo>,
}

impl LateSent {
    /// The replica events and files to judge `put`, which this request landed, against: those
    /// of when it was sent, with the file as the replica holds it now in place of any copy
    /// then. A file no longer held is left out, so the judges skip it as they skip any file
    /// the replica no longer holds.
    pub(super) fn as_planned<'a>(
        &self,
        events: &'a [RecorderEvent],
        held: &[FileInfo],
        put: &RecorderEvent,
    ) -> (&'a [RecorderEvent], Vec<FileInfo>) {
        let RecorderEvent::Put { key, .. } = put else {
            return (events, self.files.clone());
        };
        let mut files: Vec<FileInfo> = self
            .files
            .iter()
            .filter(|file| file.key != *key)
            .cloned()
            .collect();
        files.extend(held.iter().filter(|file| file.key == *key).cloned());
        (events.get(..self.events).unwrap_or(events), files)
    }
}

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

    /// No key went out twice with other pages, and no level-0 file of more than one id landed
    /// after a later process's boot sweep: the two ways an id whose put is in doubt could be
    /// taken again (`docs/decisions/D425.md`). Both are read at the store, below the engine.
    pub(super) fn judge_burned_ids(&self) -> Result<(), Violation> {
        let log = &self.w.remote_recorder;
        if let Some(key) = log.sent_other_pages().first() {
            return Err(Violation::KeySentWithOtherPages {
                key: key.to_string(),
            });
        }
        match log.landed_after_sweep().first() {
            Some(key) => Err(Violation::BridgeLandedAfterSweep {
                key: key.to_string(),
            }),
            None => Ok(()),
        }
    }

    /// Notes, for each request newly kept to land late, which process sent it, whether that
    /// process has reported, and what the replica held. Asked after each tick and before a
    /// process is replaced, so one process's report never stands for another's request.
    pub(super) fn note_late_sent(&mut self) {
        let late = self.w.remote_raw.wire().map_or(0, |wire| wire.late());
        self.late_sent.truncate(late);
        if self.late_sent.len() == late {
            return;
        }
        let sent = LateSent {
            reported: self.actor.degraded(Task::Upload).is_some(),
            process: self.processes,
            events: self.w.remote_recorder.events().len(),
            files: self.w.remote_raw.stored(),
        };
        self.late_sent.resize(late, sent);
    }

    /// Whether a level-0 file a late request from an earlier process put still differs from
    /// this process's staged copy, where a process after the sender booted without staged
    /// copies of what earlier processes put (`Runner::staging_lost_at`): this one, or one
    /// whose staging this one booted from. Its stop for another writer is then right: no
    /// listing or read tells a dead process's request from another writer's file, and `lsr`
    /// refuses to guess (Go would overwrite it). Both facts are the engine's own: a boot
    /// cause, and the bytes it staged.
    pub(super) fn late_from_earlier_stands(&self) -> bool {
        self.late_from_earlier.iter().any(|key| {
            self.w.staged_level_zero().contains(key)
                && self.w.staging_departs_from_remote(*key).unwrap_or(false)
        })
    }

    /// Delivers the late request at `at` and judges what it replaced by what the process that
    /// sent it had reported; whether there was one.
    pub(super) fn land_late(&mut self, at: usize) -> Result<bool, Violation> {
        let from = self.w.remote_recorder.events().len();
        if !self.w.land_late(at) {
            return Ok(false);
        }
        let sent = (at < self.late_sent.len()).then(|| self.late_sent.remove(at));
        let reported = sent.as_ref().is_some_and(|sent| sent.reported);
        let events = self.w.remote_recorder.events();
        self.w.taint.landed_late(from..events.len());
        if let Some(sent) = sent {
            let lost_since = self.staging_lost_at.is_some_and(|lost| lost > sent.process);
            if lost_since && self.actor.booted() {
                let landed = events.get(from..).unwrap_or_default();
                self.late_from_earlier
                    .extend(landed.iter().filter_map(|event| match event {
                        RecorderEvent::Put { key, .. } if key.level() == Level::ZERO => Some(*key),
                        RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
                    }));
            }
            self.late_landed.push((from..events.len(), sent));
        }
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
