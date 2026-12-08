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
//! those files, the replica its process planned from. A dead process's late level-0 upload
//! excuses no stop for another writer: no level-0 id a put may still land at is taken again with
//! a single-id file (the bridge, `docs/decisions/D425.md` and `docs/decisions/D431.md`), so the
//! excuse `docs/decisions/D399.md` made is gone.

use lsr_core::{DegradedCause, FileInfo, FileKey, Level, StopCause, Task, WriteMode};

use super::Runner;
use crate::oracle::Violation;
use crate::store::RecorderEvent;

/// One request kept to land late, as the runner saw it when it was sent.
#[derive(Clone, Debug)]
pub(super) struct LateSent {
    /// Whether the process that sent it had reported the upload task degraded.
    reported: bool,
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

/// Settles keys sent again with other pages: each is a violation unless it is one of the keys an
/// outside hand deleted the staged file of, after its put was sent and answered with a failure
/// that may still land (`World::staged_deleted`), and has not been sent a third content
/// (`crowded`: the excuse is for two). Returns how many it excused.
fn excuse_sent_again(
    sent: &[FileKey],
    deleted: &[FileKey],
    crowded: &[FileKey],
) -> Result<u64, Violation> {
    let mut excused = 0_u64;
    for key in sent {
        if !deleted.contains(key) || crowded.contains(key) {
            return Err(Violation::KeySentWithOtherPages {
                key: key.to_string(),
            });
        }
        excused = excused.saturating_add(1);
    }
    Ok(excused)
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
    ///
    /// The one excuse is an outside hand's deletion of a newest staged file whose put was sent
    /// before and may still land ([`World::staged_deleted`], `docs/decisions/D435.md`): the
    /// engine then has no evidence that the id was ever sent. It covers those keys and nothing
    /// else. Judged keys are counted, the held keys the law watches apart from the excused
    /// ones; excused keys are counted apart.
    pub(super) fn judge_burned_ids(&mut self) -> Result<(), Violation> {
        let held = self.w.remote_recorder.doubted();
        let watched = held
            .iter()
            .filter(|key| !self.w.staged_deleted.contains(key))
            .count();
        self.report.reach.add(
            "judge.sent_again.judged",
            u64::try_from(watched.saturating_sub(self.sent_again_judged)).unwrap_or(u64::MAX),
        );
        self.sent_again_judged = self.sent_again_judged.max(watched);
        let sent = self.w.remote_recorder.sent_other_pages();
        let fresh = sent.get(self.sent_again_settled..).unwrap_or_default();
        self.sent_again_settled = sent.len();
        let crowded: Vec<FileKey> = self
            .w
            .sent_twice_outside()
            .into_iter()
            .filter(|s| s.contents.len() > 2)
            .map(|s| s.key)
            .collect();
        let excused = excuse_sent_again(fresh, &self.w.staged_deleted, &crowded)?;
        self.report
            .reach
            .add("judge.sent_again.outside_staged_delete", excused);
        let log = &self.w.remote_recorder;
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
            events: self.w.remote_recorder.events().len(),
            files: self.w.remote_raw.stored(),
        };
        self.late_sent.resize(late, sent);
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

    use lsr_core::FileKey;

    use super::{excuse_sent_again, guarded, replaced};
    use crate::oracle::Violation;
    use crate::store::RecorderEvent;
    use crate::testkit::fkey;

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

    /// A key is excused only when it is one of the deleted keys whose put was in doubt: the same
    /// key with no deletion, an early deletion of another id (a reuse at a higher id long after,
    /// with no deletion involved), or another level is a violation.
    #[test]
    fn an_outside_staged_delete_excuses_only_the_keys_it_deleted_in_doubt() {
        let key = fkey(0, 4, 4);
        let violates = |sent: &[FileKey], deleted: &[FileKey], crowded: &[FileKey]| {
            matches!(
                excuse_sent_again(sent, deleted, crowded),
                Err(Violation::KeySentWithOtherPages { .. })
            )
        };
        assert!(violates(&[key], &[], &[]));
        // Id 5 was deleted early with nothing in flight; id 40 is reused much later.
        assert!(violates(&[fkey(0, 40, 40)], &[fkey(0, 5, 5)], &[]));
        assert!(violates(&[fkey(1, 4, 4)], &[key], &[]));
        assert!(violates(&[key, fkey(0, 3, 3)], &[key], &[]));
        // The excuse is for two contents: a key sent a third is the engine's.
        assert!(violates(&[key], &[key], &[key]));
        assert_eq!(excuse_sent_again(&[key], &[key], &[]), Ok(1));
        assert_eq!(
            excuse_sent_again(&[key, fkey(0, 6, 6)], &[fkey(0, 6, 6), key], &[]),
            Ok(2)
        );
        assert_eq!(excuse_sent_again(&[], &[], &[]), Ok(0));
    }
}
