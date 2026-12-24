//! The two paths a booted tick takes: `run`, which chooses the next unit of work, and `drain`,
//! which ends the engine at a shutdown. They are apart from `actor.rs` because they only order
//! the units the rest of `Actor` implements, and from `drain.rs` because that module holds pure
//! decisions over typed facts with a model test, and touches no engine field.

use super::*;

impl Actor {
    pub(super) async fn run<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Tick {
        if self.sliced_owed()
            && let Some(tick) = self.sliced_unit(env, now).await
        {
            return tick;
        }
        let owed = self.owed_upload();
        if owed && let Some(tick) = self.upload_unit(env, now).await {
            return tick;
        }
        self.engine.slices_ahead = 0;
        if let Some(tick) = self.wal_unit(env, now, true).await {
            return self.passed_over_uploads(tick);
        }
        if self.fair_turn() {
            if let Some(tick) = self.prune_unit(env, now).await {
                return tick;
            }
            if let Some(tick) = self.maintain_unit(env, now).await {
                return tick;
            }
        }
        // Once a tick: an upload that waits for its parts is asked about them once.
        if !owed && let Some(tick) = self.upload_unit(env, now).await {
            return tick;
        }
        if let Some(tick) = self.prune_unit(env, now).await {
            return tick;
        }
        if let Some(tick) = self.sliced_unit(env, now).await {
            return tick;
        }
        if let Some(tick) = self.maintain_unit(env, now).await {
            return tick;
        }
        self.ran(Event::Idle, now)
    }

    /// Only sync and upload run; maintenance and checkpoints wait for the next start.
    pub(super) async fn drain<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
        deadline: Timestamp,
    ) -> Tick {
        // A drain runs no maintenance: a job part-way ends, its upload aborted.
        self.end_sliced().await;
        // A retention pass the drain was asked to end with is not cut by the deadline once
        // everything is uploaded (`once_retention`).
        if now >= deadline {
            return if self.settled(env.wal) {
                self.drain_ends(env, now).await
            } else {
                self.missed(env, now).await
            };
        }
        let owed = self.owed_upload();
        if owed && let Some(tick) = self.upload_unit(env, now).await {
            return tick;
        }
        self.engine.slices_ahead = 0;
        // Everything committed when the drain began is staged: the WAL is read again only for a
        // snapshot or a failed stage still owed, so an application that keeps committing cannot
        // hold the drain.
        let owes_step = !self.engine.stop_staged
            || self.pending().is_some()
            || self.stage() == drain::Stage::MayHaveLanded;
        if owes_step && let Some(tick) = self.wal_unit(env, now, false).await {
            return self.passed_over_uploads(tick);
        }
        if !owed && let Some(tick) = self.upload_unit(env, now).await {
            return tick;
        }
        if self.settled(env.wal) {
            self.drain_ends(env, now).await
        } else {
            self.ran(Event::Idle, now)
        }
    }

    /// Everything is uploaded: the work the drain was asked to end with, then the end.
    async fn drain_ends<W, P, C, L, R>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Tick
    where
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Role,
        R: Role,
    {
        // The snapshot first, as Go takes it before retention; a snapshot that was not written
        // skips this database's retention, as Go returns before it.
        let snapshot = self.final_snapshot_unit(env, now).await;
        if matches!(self.kept.final_snapshot, FinalSnapshot::Failed(_)) {
            self.skip_final_retention();
        }
        if let Some(tick) = snapshot {
            return tick;
        }
        match self.final_retention_unit(env, now).await {
            Some(tick) => tick,
            None => self.drained(),
        }
    }

    /// The drain's deadline passed with work left: what was left, and the
    /// stop the deadline's fault routes to.
    pub(super) async fn missed<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Tick {
        // A file part-way sent is abandoned: its upload is aborted, and it counts as not uploaded.
        self.engine.in_flight.stop().await;
        let unfinished = self.unfinished(env).await;
        match self.fault(Task::Sync, Fault::ShutdownDeadline, now) {
            Tick::Stopped(StopCause::Shutdown) => Tick::DeadlineReached(unfinished),
            other @ (Tick::Ran { .. }
            | Tick::Stopped(_)
            | Tick::Drained { .. }
            | Tick::DeadlineReached(_)) => other,
        }
    }

    /// What is not on the replica ([`drain::report`]): this gathers the facts, and a failed read
    /// counts high, never low.
    async fn unfinished<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &self,
        env: &mut Env<'_, W, P, C, L, R>,
    ) -> Unfinished {
        let confirmed = self.engine.reach.confirmed();
        let synced = self.position();
        let mut saw_synced = false;
        let listed = staged_past(env.staging, confirmed, |info| {
            saw_synced |= synced.as_ref().map(Position::txid) == Some(info.key.range().max());
        })
        .await;
        let record = match self.engine.course {
            Course::Unbooted => drain::Record::Unbooted,
            Course::Local(_) | Course::Snapshot { .. } | Course::At { .. } => {
                drain::Record::Booted {
                    staged: self.staged(),
                    stage: self.stage(),
                }
            }
        };
        drain::report(drain::Facts {
            confirmed,
            files: listed.map_or(drain::Files::Unreadable, drain::Files::Counted),
            saw_synced,
            record,
            committed: match env.wal.committed() {
                Ok(committed) => drain::Committed::End(committed.end().into()),
                Err(_) => drain::Committed::Unread {
                    len: env.wal.len().ok().flatten().map(|len| len.bytes()),
                },
            },
            synced: synced.as_ref().map(drain::SyncedAt::from),
        })
    }

    /// Everything the drain owes is staged and on the replica ([`drain::finished`]).
    pub(super) fn settled<W: WalSource>(&self, wal: &mut W) -> bool {
        drain::finished(drain::Progress {
            wal_synced: wal
                .committed()
                .is_ok_and(|committed| !self.wal_moved(committed)),
            stop_staged: self.engine.stop_staged,
            snapshot_pending: self.pending().is_some(),
            more_wal: self.more_wal(),
            uploads_idle: self.uploads_idle(),
            stage: self.stage(),
        })
    }
}
