//! The actor's upload steps: sending staged level-0 files to the replica within the per-tick
//! limits, what a success or a failure of a send does to the engine's beliefs, and the paths
//! where staged files are lost or the replica has diverged. They are apart from `actor.rs`
//! because the scheduler there only chooses when an upload runs.

use super::*;

impl Actor {
    /// The newest id an upload step may treat as this engine's own.
    ///
    /// A listing judges the replica against everything this engine put
    /// there: what it staged, and what one of its own drops vouched for
    /// (files the replica may hold unconfirmed). Other plans ignore drops.
    pub(super) fn upload_bound(&self, plan: UploadPlan) -> Option<Txid> {
        match plan {
            UploadPlan::List => self.engine.reach.own_through(self.staged()),
            UploadPlan::Idle | UploadPlan::Upload(_) => self.staged(),
        }
    }

    /// Staged files to the replica, up to the per-tick limits: so many files, and so many
    /// bytes of them. A file the bytes run out in is left in flight, and the tick says so.
    pub(super) async fn upload_unit<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Role,
        R: Role,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Option<Tick> {
        if !self.upload_ready(now) {
            return None;
        }
        let turns = (
            self.engine.syncs_ahead,
            self.engine.maintain.passed_over,
            self.engine.job_went_last(),
        );
        self.engine.syncs_ahead = 0;
        self.engine.set_job_went_last(false);
        // Owed or in its own turn, an upload tick is one that passed prune and maintenance over.
        let maintain = &mut self.engine.maintain;
        maintain.passed_over = maintain.passed_over.saturating_add(1);
        let limit = self
            .kept
            .cfg
            .upload
            .files_per_tick
            .map_or(u32::MAX, NonZeroU32::get);
        let mut last = Did::Nothing;
        let mut budget = self.kept.cfg.upload.bytes_per_tick.get();
        let tick_budget = budget;
        for _ in 0..limit {
            let plan = plan_upload(
                &self.engine.reach.state(),
                self.staged(),
                &self.engine.witnesses,
            );
            let bound = self.upload_bound(plan);
            let with = (
                &self.engine.witnesses,
                self.guard(),
                self.kept.cfg.responses.other_writer,
            );
            let uploaded = upload_step(
                &mut self.engine.reach,
                (env.staging, env.remote),
                bound,
                with,
                (&mut self.engine.in_flight, &mut budget),
            )
            .await;
            match uploaded {
                // The send stopped for parts its upload has in flight and read nothing (the
                // tick's budget is whole, which a send begun again cannot fake by reaching the
                // offset it had): not a slice, and no turn taken. The tick goes on to its other work; the upload
                // wakes this task when a part ends (`docs/decisions/D233.md`).
                Ok(None)
                    if last == Did::Nothing
                        && self.engine.in_flight.waits()
                        && budget == tick_budget =>
                {
                    (self.engine.syncs_ahead, self.engine.maintain.passed_over) =
                        (turns.0, turns.1);
                    self.engine.set_job_went_last(turns.2);
                    return None;
                }
                Ok(None) if last == Did::Nothing => {
                    self.engine.slices_ahead = self.engine.slices_ahead.saturating_add(1);
                    let bytes = self.engine.in_flight.sent().unwrap_or_default();
                    return Some(self.ran(Event::Sending { bytes }, now));
                }
                // The tick published a file before this one ran out of budget: it says that.
                Ok(None) => break,
                Ok(Some(uploaded)) => {
                    if let Did::Diverged { confirmed } = uploaded.did {
                        return Some(self.diverged(env, uploaded.state, confirmed, now).await);
                    }
                    // Before the confirmed position lets the token go.
                    match &uploaded.did {
                        Did::Put(info) => self.engine.maintain.remembered.note_put(*info),
                        // A key this engine did not see itself put: a listing says what it holds.
                        Did::AlreadyPut(_) => self.engine.maintain.remembered.end_first_start(),
                        Did::Nothing | Did::Listed { .. } | Did::Diverged { .. } => {}
                    }
                    if let Did::Put(info) = &uploaded.did {
                        self.engine.known.put(*info);
                        if let Some(token) = self.engine.witnesses.get(&info.key) {
                            self.engine.sent.put(*token);
                        }
                    }
                    self.set_upload(uploaded.state);
                    last = uploaded.did;
                }
                Err(failed) => {
                    // The store answered the files this tick already put, so what fails now is
                    // the first failure in a row, not one more of a run that moved nothing: a
                    // backlog under a store that fails some requests keeps its pace
                    // (`docs/decisions/D336.md`).
                    if matches!(last, Did::Put(_) | Did::AlreadyPut(_)) {
                        self.upload_succeeded();
                    }
                    return Some(self.upload_failed(env, failed, plan, now).await);
                }
            }
            if matches!(last, Did::Put(_) | Did::AlreadyPut(_)) {
                self.kept.suspect_staged = None;
            }
            if !self.after_upload_step(&last, now) {
                break;
            }
            if self.uploads_idle() {
                break;
            }
        }
        self.upload_succeeded();
        // A tick that published a file and began the next spent its bytes as a slice does, and
        // the file it began goes first next tick: without the count, a backlog of such files
        // keeps the WAL step from its turn until the last of them is up. A file put whole beside
        // a job part-way is followed by the job's slices, so it counts with them.
        if self.engine.in_flight.sent().is_some() || self.engine.sliced.is_some() {
            self.engine.slices_ahead = self.engine.slices_ahead.saturating_add(1);
        }
        Some(self.ran(Event::Uploaded(last), now))
    }

    /// The upload task succeeded. Its degraded state goes, unless the store cannot make
    /// create-only writes: the uploads replace for the rest of the process, so that cause stands
    /// again whatever other cause the success just cleared (D79). Every success of the upload
    /// task goes through here.
    pub(super) fn upload_succeeded(&mut self) {
        let upload = self.kept.tasks.get_mut(Task::Upload);
        upload.succeed();
        if let Some(since) = self.kept.create_only.refused_since() {
            upload.stand(DegradedCause::ConditionalWritesUnsupported, since);
        }
    }

    /// An upload step that failed: a staged file read wrong twice is dropped, a store that
    /// cannot make create-only writes switches the uploads to replacing ones, and the fault is
    /// routed.
    pub(super) async fn upload_failed<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Role,
        R: Role,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        failed: UploadFailed,
        plan: UploadPlan,
        now: Timestamp,
    ) -> Tick {
        self.set_upload(failed.state);
        // One failed read says nothing about the staged bytes: the
        // file is dropped only when a read on a later tick fails too.
        if let (Fault::StagedLost, UploadPlan::Upload(key)) = (failed.fault, plan)
            && self.kept.suspect_staged.replace(key) == Some(key)
        {
            if let Some(tick) = self.vouch_before_drop(Task::Upload, key.range().min(), None, now) {
                return tick;
            }
            self.kept.suspect_staged = None;
            return self.lose_staged(env, key.range().min(), None, now).await;
        }
        if failed.fault == Fault::CreateOnlyUnsupported {
            // Raised before any replacing write: `fault` degrades the upload task (or stops),
            // and only the next put replaces (D79). That put is the first retry, at once: the
            // store answered, so earlier failures say nothing about when to ask it again
            // (`docs/decisions/D394.md`).
            if self.kept.create_only.upload_refused(now) {
                return self.fault(Waiter::AtOnce(Task::Upload), failed.fault, now);
            }
        }
        self.fault(Task::Upload, failed.fault, now)
    }

    /// A listing while running found the replica's object at `from` verifying
    /// and other than the staged file. If the staged file is still the bytes
    /// this process witnessed, the object is another writer's: this process
    /// uploads a key only from its witnessed copy, so nothing it wrote can differ from that copy.
    /// That is the stop for another writer, never a snapshot above its file,
    /// which would interleave the two histories; the stop's record leaves the
    /// contested id out, so a restart stops again while the object stands.
    /// A staged file that changed under the engine (a backup put back) says
    /// nothing about writers, and the divergence goes as before
    /// ([`Self::lose_staged`]). A boot's divergence is recovery's: it cannot
    /// tell an earlier run's upload from another writer's.
    pub(super) async fn diverged<W: WalSource, P: PageSource, C: Checkpointer, L: Role, R: Role>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        state: UploadState,
        from: Txid,
        now: Timestamp,
    ) -> Tick {
        let key = self
            .engine
            .witnesses
            .ending_at(from)
            .unwrap_or(FileKey::staged(from));
        let token = self.engine.witnesses.get(&key).copied();
        // An id one of this engine's own drops vouched for holds its own
        // earlier upload on the replica (one whose answer was lost), not
        // another writer's: that object stands, and the staged file that
        // took its id goes, as for a staged file that changed. So does an id
        // the held takeover record covers, as the boot judges it: a bridge's
        // record keeps its ids this engine's own across a restart, and a
        // bridge staged again after a drop meets its own earlier bridge there
        // (docs/decisions/D495.md).
        let vouched = self.engine.reach.vouches(from) || self.kept.takeovers.covers(from);
        let ours = match token {
            Some(token) if !vouched => still_holds(env.staging, &token).await,
            Some(_) | None => Ok(false),
        };
        match ours {
            Ok(true) => self.fault(Task::Upload, Fault::RemoteAheadOfLocal, now),
            Ok(false) => {
                if let Some(tick) = self.vouch_before_drop(Task::Upload, from, Some(from), now) {
                    return tick;
                }
                self.set_upload(state);
                self.lose_staged(env, from, Some(from), now).await
            }
            Err(fault) => self.fault(Task::Upload, fault, now),
        }
    }

    /// The staged file `from` is missing, does not verify, or differs from the
    /// replica's verifying object under the same key. It and every staged file
    /// after it are deleted, and the next sync is a snapshot after the newer of
    /// `from - 1` and the confirmed transaction: the replica holds everything
    /// before `from` (the upload task only uploads the confirmed transaction
    /// plus one), so the chain has no hole, and when it holds `from` itself
    /// (a divergence confirms it) the snapshot goes above it.
    pub(super) async fn lose_staged<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Role,
        R: Role,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        from: Txid,
        cap: Option<Txid>,
        now: Timestamp,
    ) -> Tick {
        // What the takeover record kept before this drop vouches for
        // (`Self::vouch_before_drop`, with the same caps): the replica may hold
        // those files unconfirmed, and they stay this engine's own. An id past
        // `ReplicaReach::own_reach` cannot hold its own upload, so a file there is another
        // writer's.
        let vouch = self.engine.reach.vouch_drop(self.staged(), from, cap);
        self.engine.witnesses.drop_from(from);
        let unsent = self.engine.in_flight.stop().await;
        // The ids the drop vouched for stay this engine's own, the file at `from` may be on its
        // way to the replica, and a listing confirms what landed before maintenance or a
        // snapshot judges it (`ReplicaReach::vouch_drop`).
        let remember = Remember::Ledger(&mut self.engine.reach, vouch);
        if let Err(fault) = drop_staged_from(env.staging, from, &unsent, remember).await {
            // The staged files from `from` on are still there, and the next
            // upload would take the one after the confirmed transaction as
            // following it. The ledger lists first, from below `from`, so the
            // listing judges the divergence again and this runs again before
            // anything is uploaded.
            self.engine
                .witnesses
                .confirmed(self.engine.reach.confirmed());
            return self.fault(Task::Upload, fault, now);
        }
        // The position is past `from`; a snapshot after it would leave a hole.
        let cause = SnapshotCause::NewestStagedFileUnreadable;
        self.engine.course = Course::Snapshot {
            staged: from.prev(),
            cause,
        };
        // The unreadable files are gone, so the next upload may run at once; but nothing has
        // reached the replica, so the failures so far still count toward a stall, and a
        // degraded state stays until an upload goes through.
        self.kept.tasks.get_mut(Task::Upload).probe();
        self.ran(Event::Resnapshot(cause), now)
    }
}
