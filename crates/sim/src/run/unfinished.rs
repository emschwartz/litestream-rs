//! What a drain cut by its deadline says it left ([`lsr_core::Unfinished`]), judged against the
//! replica's own listing and the model's commits.
//!
//! The report may count high (an upload whose answer was lost is on the replica and not
//! confirmed), never low: it counts every staged file past the replica's newest transaction, and
//! every WAL byte past the newest file held when the newest commit is in the WAL. It may say a
//! count is unknown only when the read it needs failed in that tick: the staging listing of an
//! engine that had not booted, or the WAL file's length. Those are counted under
//! `drain_report.unknown_files` and `drain_report.unknown_bytes`. A run in
//! which staging or the replica was changed from outside has no such count to hold the engine
//! to: those reports are counted under `drain_report.skipped`, every other under `drain_report.judged`.

use lsr_core::Unfinished;
use lsr_wal::HEADER_LEN;

use super::Runner;
use crate::bug_fault;
use crate::oracle::Violation;

/// A drain its deadline cut: what the engine said was left, and what was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CutDrain {
    /// What the engine reported.
    pub reported: Unfinished,
    /// Staged files past the replica's newest transaction, a local course's in its slot
    /// (`crate::slot`) among them.
    pub staged: u64,
    /// The newest commit is in no staged file and not on the replica.
    pub unstaged: bool,
    /// That commit's frames are in the WAL as it is now.
    pub in_wal: bool,
    /// The WAL bytes from the end of the newest file, staged or on the replica, to the end of
    /// the newest commit, or to that end from the WAL's first frame when the two are in
    /// different generations: the WAL header holds no commit, and an engine whose position
    /// is the new generation's start counts only frames.
    pub unstaged_bytes: u64,
}

/// Reads that failed in the tick that cut the drain.
#[derive(Clone, Copy, Debug)]
pub(super) struct FailedReads {
    /// A listing of staging.
    pub(super) staging_list: bool,
    /// A read of the WAL file's length, or there was no file.
    pub(super) wal_len: bool,
}

impl Runner {
    /// Judges what a drain reported at its deadline.
    pub(super) fn judge_cut_drain(
        &mut self,
        reported: Unfinished,
        failed: FailedReads,
    ) -> Result<(), Violation> {
        let cut = self.cut_drain(reported)?;
        self.report.cut_drains.push(cut);
        // Judged in every run: a disturbed staging directory excuses no unknown.
        let unknown = [
            (
                "drain_report.unknown_files",
                reported.staged_not_uploaded.is_none(),
                failed.staging_list && !self.actor.booted(),
            ),
            (
                "drain_report.unknown_bytes",
                reported.unsynced_wal_bytes.is_none(),
                failed.wal_len,
            ),
        ];
        for (mark, _, allowed) in unknown.into_iter().filter(|(_, unknown, _)| *unknown) {
            if !allowed {
                return Err(bug_fault(format!(
                    "a drain's deadline reported unknown with nothing unread: {cut:?}, {failed:?}"
                )));
            }
            self.report.reach.bump(mark);
        }
        let outside = self.staging_disturbed
            || self.put_back > 0
            || self.database_put_back
            || !self.w.lost.is_empty()
            || self.w.model.rewound()
            || self.foreign_stands()?;
        if outside {
            self.report.reach.bump("drain_report.skipped");
            return Ok(());
        }
        self.report.reach.bump("drain_report.judged");
        if cut.unstaged {
            self.report.reach.bump("drain_report.unstaged");
        }
        if cut.staged > 0 {
            self.report.reach.bump("drain_report.staged");
        }
        // Commits checkpointed out of the WAL before the engine staged them are in the database
        // file alone, which the report has no count for (known wrong, pinned by
        // `a_stop_before_the_boot_snapshot_counts_only_the_wal_that_is_left`).
        if cut.unstaged && !cut.in_wal {
            self.report.reach.bump("drain_report.out_of_the_wal");
        }
        let files = reported.staged_not_uploaded.map(u64::from);
        let low = files.is_some_and(|files| files < cut.staged)
            || (cut.in_wal
                && reported
                    .unsynced_wal_bytes
                    .is_some_and(|bytes| bytes < cut.unstaged_bytes));
        if low {
            return Err(bug_fault(format!(
                "a drain's deadline reported less than the replica lacks: {cut:?}"
            )));
        }
        Ok(())
    }

    fn cut_drain(&self, reported: Unfinished) -> Result<CutDrain, Violation> {
        let held = self.w.remote_newest();
        let files = self
            .w
            .staged_and_slot()
            .map_err(|err| bug_fault(format!("listing staging failed: {err}")))?;
        let staged = files
            .iter()
            .filter(|key| Some(key.range().max().get()) > held)
            .count();
        let newest = self.w.model.newest_commit();
        let origin = self.w.newest_commit_held();
        let unstaged = newest.is_some() && origin.is_none_or(|(commit, _)| Some(commit) != newest);
        // A file whose header names no WAL range (a snapshot, or the one-page cap after a bridge)
        // holds the commit the model noted it was cut from: what follows that commit's end is
        // what it lacks.
        let held_end = origin.and_then(|(commit, end)| {
            end.or_else(|| {
                self.w
                    .model
                    .rec(commit)
                    .map(|rec| (rec.salts, rec.end.get()))
            })
        });
        let unstaged_bytes = newest
            .filter(|_| unstaged)
            .and_then(|id| self.w.model.rec(id))
            .map_or(0, |rec| match held_end {
                Some((salts, end)) if salts == rec.salts => rec.end.get().saturating_sub(end),
                Some(_) | None => rec
                    .end
                    .get()
                    .saturating_sub(u64::try_from(HEADER_LEN).unwrap_or(u64::MAX)),
            });
        let in_wal = unstaged
            && newest
                .and_then(|id| self.w.model.rec(id))
                .is_some_and(|rec| {
                    rec.salts == self.w.sqlite.salts() && self.w.sqlite.mx_frame() > 0
                });
        Ok(CutDrain {
            reported,
            staged: u64::try_from(staged).unwrap_or(u64::MAX),
            unstaged,
            in_wal,
            unstaged_bytes,
        })
    }
}
