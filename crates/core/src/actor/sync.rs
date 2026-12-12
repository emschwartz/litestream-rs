//! The actor's sync steps: reading the WAL, planning and staging level-0 files from it, and
//! the checkpoint that a sync's proof allows. They are apart from `actor.rs` because the
//! scheduler there only chooses when a sync runs; everything here concerns what the WAL says.

use super::*;

impl Actor {
    /// Sync, then the checkpoint that sync's proof allows.
    pub(super) async fn wal_unit<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
        may_checkpoint: bool,
    ) -> Option<Tick> {
        // A held sync is held by this tick or not at all: a wake left from an earlier tick
        // would be a deadline nothing acts on.
        self.engine.sync_due = None;
        if !self.kept.tasks.ready(Task::Sync, now) {
            return None;
        }
        let committed = match env.wal.committed() {
            Ok(committed) => committed,
            Err(err) => return Some(self.fault(Task::Sync, Fault::from_source(err), now)),
        };
        self.kept.app.poll(committed);
        let wants_live = may_checkpoint && self.kept.live.wanted() && self.caught_up();
        let wants_proof = may_checkpoint && (self.checkpoint_decision(now).is_some() || wants_live);
        // Without one of these a step has only new commits to stage, and those wait out the
        // sync interval: every tick that follows another at once (a file to upload, a
        // compaction) would else stage the commits made since the last as a file of their own.
        // A drain steps again over a failed step: it does not finish while one stands
        // (`drain::finished`), and a step with nothing new is what clears it.
        let forced = wants_proof
            || self.pending().is_some()
            || self.more_wal()
            || self.cap_due()
            || self.bridge_due()
            || (!self.running() && self.stage() == drain::Stage::MayHaveLanded);
        if !forced {
            if !self.wal_moved(committed) {
                return None;
            }
            if let Some(due) = self.sync_held_until(now) {
                self.engine.sync_due = Some(due);
                return None;
            }
        }
        if let Some(tick) = self.vouch_bridge(now) {
            return Some(tick);
        }
        self.engine.synced_at = Some(now);
        let began = self.step_began(env.clock);
        let stepped = self.step(env, now).await;
        self.step_ended(env.clock, began, &stepped);
        let (files, proof) = match self.stepped(stepped, now) {
            Ok(synced) => synced,
            Err(tick) => return Some(tick),
        };
        if wants_live
            && let Some(proof) = &proof
            && let Err(fault) = self.live_read(env, proof)
        {
            return Some(self.fault(Task::Sync, fault, now));
        }
        let decision = self.checkpoint_decision(now).filter(|_| may_checkpoint);
        if let (Some(proof), Some((decision, mode))) = (proof, decision) {
            return Some(self.checkpoint_unit(env, proof, decision, mode, now).await);
        }
        (files > 0).then(|| self.ran(Event::Synced { files }, now))
    }

    /// When a sync step that only new commits ask for may run, if not yet: one
    /// [`ActorConfig::sync_interval`] after the last step began. Engine time never reads
    /// earlier than it did (`actor/clock.rs`), so the wait is never longer than the
    /// interval. A drain waits for nothing.
    pub(super) fn sync_held_until(&self, now: Timestamp) -> Option<Timestamp> {
        let last = self.engine.synced_at?;
        let due = last.checked_add(self.kept.cfg.sync_interval)?;
        (self.running() && now < due).then_some(due)
    }

    pub(super) fn caught_up(&self) -> bool {
        self.staged().is_some() && self.staged() == self.engine.reach.confirmed()
    }

    /// Reads the live pages when `proof` is at the transaction the replica
    /// holds; a proof past it (this tick staged more) waits for its upload.
    pub(super) fn live_read<W: WalSource, P: PageSource, C, L, R>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        proof: &SyncedThrough,
    ) -> Result<(), Fault> {
        if Some(proof.position().txid()) != self.engine.reach.confirmed() {
            return Ok(());
        }
        let live = read_live(proof, env.wal, env.db, &mut self.engine.pages)?;
        self.kept.live = Live::Read(live);
        Ok(())
    }

    /// A step's result as what was staged, or as the tick a fault or a
    /// recovery verdict ends.
    #[expect(
        clippy::result_large_err,
        reason = "Tick is the early-exit value of a private step and is returned at once; FileInfo's created-at time pushed it past the threshold"
    )]
    pub(super) fn stepped(
        &mut self,
        stepped: Result<Stepped, Fault>,
        now: Timestamp,
    ) -> Result<(u32, Option<SyncedThrough>), Tick> {
        match stepped {
            Ok(Stepped::Synced { files, proof }) => {
                self.kept.tasks.get_mut(Task::Sync).succeed();
                Ok((files, proof))
            }
            Ok(Stepped::Resnapshot(cause)) => {
                match self.engine.course {
                    // The WAL no longer continues staging, and only a boot numbers a
                    // snapshot: it knows what the replica holds.
                    Course::Local(_) => self.leave_local(),
                    Course::Unbooted | Course::Snapshot { .. } | Course::At { .. } => {
                        self.engine.course.snapshot_for(cause, false);
                    }
                }
                Err(self.ran(Event::Resnapshot(cause), now))
            }
            Ok(Stepped::Held) => Ok((0, None)),
            Ok(Stepped::Stop(cause)) => Err(self.verdict(Task::Sync, cause, now)),
            Err(fault) => Err(self.fault(Task::Sync, fault, now)),
        }
    }

    /// What a sync step is counted from (`crate::counts`): when it began and where the
    /// position stood. Plain calls around the step, not a wrapper future, so counting adds no
    /// frame to the replicator thread's stack.
    pub(super) fn step_began(&self, clock: &dyn Clock) -> (Timestamp, Option<Position>) {
        (clock.now(), self.position())
    }

    /// Counts the sync step that began at `began` from `from` and ended as `stepped`.
    pub(super) fn step_ended(
        &mut self,
        clock: &dyn Clock,
        (began, from): (Timestamp, Option<Position>),
        stepped: &Result<Stepped, Fault>,
    ) {
        let took = clock.now().saturating_duration_since(began);
        let fault = stepped.as_ref().err().copied();
        let to = self.position();
        self.kept
            .work
            .sync_step(fault, took, from.as_ref(), to.as_ref());
    }

    pub(super) async fn step<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Result<Stepped, Fault> {
        if !self.staging_has_room() {
            // Marked as a step cut short, so the sync runs again when room
            // frees up: no new WAL change may come to wake it.
            self.engine.course.set_tail(Tail::More);
            self.engine.held_at_cap.get_or_insert(now);
            return Ok(Stepped::Held);
        }
        self.engine.held_at_cap = None;
        let (mut reader, committed, len) = match self.open_wal(env)? {
            Ok(opened) => opened,
            Err(verdict) => return Ok(verdict),
        };
        // After the committed read: see `Env::clock`.
        let stamp = env.clock.now().max(self.stamp_floor(now));
        let size = reader.header().page_size();
        if let Some(was) = self.engine.page_size.filter(|was| *was != size) {
            return Err(Fault::PageSizeChanged { was, now: size });
        }
        self.engine.page_size = Some(size);
        let read = ResetRead::of(committed, reader.header().salts(), len);
        let snapshotting;
        let step = match self.plan_step(len, &mut reader, committed)? {
            Ok(step) => {
                snapshotting = matches!(step, Step::Snapshot { .. });
                step
            }
            // The same verdict over the same reads the snapshot taken under this reset already
            // acted on: it holds everything the stale frames could, and a second would read the
            // whole database again, on every wake, until a commit changes the index.
            Err(Stepped::Resnapshot(SnapshotCause::GenerationChanged))
                if self.pending().is_none()
                    && read.is_some()
                    && self.engine.snapshot_read == read =>
            {
                return Ok(Stepped::Synced {
                    files: 0,
                    proof: None,
                });
            }
            Err(verdict) => {
                // The frames are read after the length and the header: a TRUNCATE checkpoint
                // that lands between shows as frames gone from a file now shorter than the one
                // first statted, and a restart as frames overwritten under the old header, what
                // a power loss leaves with no power loss. The step runs again over the file as
                // it is.
                let judged = Some(reader.header().salts());
                if matches!(
                    verdict,
                    Stepped::Resnapshot(SnapshotCause::LocalRewound { .. })
                ) && wal_moved(&mut *env.wal, len, judged)?
                {
                    return Err(Fault::WalMoved);
                }
                return Ok(verdict);
            }
        };
        if matches!(step, Step::Snapshot { .. }) {
            self.check_staging_space(env, size, now);
        }
        wal_barrier(&mut *env.wal)?;
        let synced = sync_step(
            step,
            &mut reader,
            committed,
            &mut *env.db,
            &mut self.engine.pages,
            env.staging,
            &self.kept.cfg.sync,
            stamp,
        )
        .await
        .map_err(|failed| failed.fault)?;
        if snapshotting {
            self.engine.snapshot_read = read;
        }
        Ok(self.absorb(synced, committed.end(), &*env.wal))
    }

    /// Before a whole-database copy is staged: tells `env.notice` and the sync task's health when
    /// the staging disk has less free space than the copy can take. It only reports; the copy
    /// runs either way, as Go's does, and a disk that cannot say, or a database that cannot be
    /// sized yet (the step meets that itself), reports nothing.
    pub(super) fn check_staging_space<W, P: PageSource, C, L: Role, R>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        size: PageSize,
        now: Timestamp,
    ) {
        // A disk that cannot say is not asked about the database: sizing it is a call on the
        // page source that the step itself makes next.
        let Some(free) = env.staging.free_bytes() else {
            self.kept.staging_short = None;
            return;
        };
        self.kept.staging_short = match env.db.page_count().map(|pages| pages.bytes(size)) {
            Ok(needed) if free < needed => {
                (env.notice)(&Event::StagingShort { needed, free });
                Some(self.kept.staging_short.unwrap_or(now))
            }
            Ok(_) | Err(_) => None,
        };
    }

    pub(super) fn plan_step<R: std::io::Read + std::io::Seek>(
        &mut self,
        len: Option<WalFileLen>,
        reader: &mut WalReader<R>,
        committed: CommittedRead,
    ) -> Result<Result<Step, Stepped>, Fault> {
        match (self.pending(), self.position()) {
            // A snapshot that keeps the page table trusts it to describe the
            // database, which holds only while the WAL still follows the
            // position: recovery first, and a verdict (a WAL that moved
            // under the position) replaces the cause with one that clears it.
            (Some(cause), Some(position)) if !snapshot_clears(&cause) => Ok(self
                .recovered(len, reader, committed, &position)?
                .map(|_| self.snapshot_step(Some(position.timestamp()), cause))),
            (Some(cause), position) => Ok(Ok(
                self.snapshot_step(position.map(|position| position.timestamp()), cause)
            )),
            (None, Some(position)) => Ok(self
                .recovered(len, reader, committed, &position)?
                .and_then(|step| self.fenced(step))),
            // Unreachable by construction: no position means a `Course`
            // that names a snapshot's cause. Retried as the WAL having moved.
            (None, None) => Err(Fault::WalMoved),
        }
    }

    /// What recovery makes of the WAL past a running position.
    pub(super) fn recovered<R: std::io::Read + std::io::Seek>(
        &mut self,
        len: Option<WalFileLen>,
        reader: &mut WalReader<R>,
        committed: CommittedRead,
        position: &Position,
    ) -> Result<Result<Step, Stepped>, Fault> {
        let probes = Probes::read_against(reader, position, &committed)?;
        let view = wal_view(len, Some(&*reader), committed);
        let source = PositionSource::Running(position, probes);
        let verdict = recover_traced(Some(source), &view, self.engine.reach.confirmed());
        Ok(step_of(self.noted(verdict)))
    }

    /// The WAL a step reads, with the wal-index read and the read-lock hold it
    /// runs under, or what recovery makes of a WAL with no header.
    ///
    /// A pending snapshot that finds no header writes one first, through one
    /// `_litestream_seq` bump, as Go's `ensureWALExists` does before every
    /// sync (`db.go:826`). A database a restore just published, or one whose
    /// WAL an application truncated while we were down, has none until someone writes,
    /// and the snapshot is what puts the database file's pages on the replica:
    /// waiting for the application's next write would leave them off it, and a drain
    /// could never finish. A WAL still without a header after the bump is
    /// `WalMoved`, retried on the sync task's backoff.
    #[expect(
        clippy::type_complexity,
        reason = "a private step's two exits: the opened WAL, or the verdict that ends it"
    )]
    pub(super) fn open_wal<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
    ) -> Result<Result<(WalReader<W::Wal>, CommittedRead, Option<WalFileLen>), Stepped>, Fault>
    {
        // The length first, as the boot reads it: a file an application's TRUNCATE checkpoint
        // empties after it shows in the wal-index or header read below (a missing WAL, a new
        // generation), never as a file shorter than the header, which recovery takes for a power
        // loss.
        let len = env.wal.len().map_err(Fault::from_source)?;
        let committed = env.wal.committed().map_err(Fault::from_source)?;
        if let Some(reader) = open_reader(env.wal)? {
            return Ok(Ok((reader, committed, len)));
        }
        if self.pending().is_none() {
            return self.without_wal(len, committed).map(Err);
        }
        env.ck.bump_seq().map_err(Fault::from_source)?;
        let len = env.wal.len().map_err(Fault::from_source)?;
        let committed = env.wal.committed().map_err(Fault::from_source)?;
        let reader = open_reader(env.wal)?.ok_or(Fault::WalMoved)?;
        Ok(Ok((reader, committed, len)))
    }

    /// No readable WAL and no snapshot pending: recovery classifies the loss.
    pub(super) fn without_wal(
        &mut self,
        len: Option<WalFileLen>,
        committed: CommittedRead,
    ) -> Result<Stepped, Fault> {
        let (None, Some(position)) = (self.pending(), self.position()) else {
            return Err(Fault::WalMoved);
        };
        let view = wal_view::<std::io::Cursor<Vec<u8>>>(len, None, committed);
        // With no header, recovery decides before it looks at the probes.
        let probes = Probes {
            prev: FrameCheck::Miss(Miss::Truncated),
            stale_next: false,
            rechained: false,
        };
        let source = PositionSource::Running(&position, probes);
        Ok(
            match step_of(self.noted(recover_traced(
                Some(source),
                &view,
                self.engine.reach.confirmed(),
            ))) {
                Ok(_) => Stepped::Resnapshot(SnapshotCause::WalMissing),
                Err(verdict) => verdict,
            },
        )
    }

    /// Takes in a step's result. A step that reached the committed end is
    /// confirmed against `wal`'s epoch, read again here, after the staging
    /// commit: when it moved, the position is not pinned and there is no
    /// proof. `committed` is the wal-index read
    /// the step ran under: a reset at it is remembered, so the actor waits for
    /// the index to change instead of stepping again.
    pub(super) fn absorb<W: WalSource>(
        &mut self,
        synced: Synced,
        committed: CommittedEnd,
        wal: &W,
    ) -> Stepped {
        let (files, txs, end, cap) = match synced {
            Synced::Idle(through) => (0, 0, StepEnd::Through(through), None),
            Synced::IndexReset => {
                self.engine.course.set_tail(Tail::Reset(committed));
                return Stepped::Synced {
                    files: 0,
                    proof: None,
                };
            }
            Synced::Wrote {
                end,
                txs,
                witness,
                changes,
                ..
            } => {
                let key = witness.key();
                let cap = Cap::after(&key);
                self.engine.witnesses.insert(witness);
                // With a cause pending, the step that wrote was the snapshot.
                if !changes || self.pending().is_none() && self.staged_only_own_frame(txs, &end) {
                    self.note_quiet_file(key);
                }
                if let Some(cause) = self.pending() {
                    if changes {
                        self.note_quiet_snapshot(cause, key, &end);
                    }
                    self.kept.snapshot_asked = false;
                    self.kept.snapshots.count(&cause);
                }
                if self.engine.gate == Next::OnWalChange {
                    self.engine.gate = Next::Now;
                }
                (1, txs, end, Some(cap))
            }
        };
        let (position, proof, tail) = match end {
            StepEnd::Through(reached) => match reached.confirm(wal) {
                Ok(through) => (*through.position(), Some(through), Tail::Synced),
                Err(position) => (position, None, Tail::Synced),
            },
            // Neither is pinned: the step never claimed the committed end.
            StepEnd::Limited(position) => (position, None, Tail::More),
            StepEnd::Unproven(position) => (position, None, Tail::Reset(committed)),
        };
        self.engine.course.moved(position, tail, files == 1, cap);
        self.engine.checkpoint = after_sync(
            self.engine.checkpoint,
            txs,
            position.synced().offset().frame_index(),
            &self.kept.cfg.checkpoint,
        );
        Stepped::Synced { files, proof }
    }

    /// What a checkpoint staged, finished or not: the files its steps staged
    /// are uploaded from the position it left, whose transaction is the
    /// newest of them, so a fault after the seal cannot leave one behind.
    pub(super) fn took(&mut self, staged: Staged) -> Position {
        for token in staged.witnesses() {
            self.engine.witnesses.insert(*token);
        }
        for key in staged.quiet() {
            self.note_quiet_file(*key);
        }
        let position = staged.position();
        let tail = self.engine.course.tail();
        // A checkpoint's steps stage only what the WAL holds, never a bridge: a file of theirs
        // after one ends at an id of its own, as the cap would.
        let cap = (!staged.witnesses().is_empty()).then_some(Cap::Settled);
        self.engine.course.moved(position, tail, false, cap);
        position
    }
}
