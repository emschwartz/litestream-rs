//! The actor's steps over maintenance's decisions: pruning staged files, listing the replica and
//! planning from it, running a compaction, a delete or a snapshot job (whole or in slices), and
//! what each end of a job does to the engine's beliefs. `crate::maintain` holds the pure decisions
//! these steps run; they are apart from `actor.rs` because the scheduler there only chooses when
//! one runs, and everything here concerns what a listing or a job's outcome means.

use super::*;
use crate::fault::role::{Local, Remote};

impl Actor {
    /// Deletes staged level-0 files the replica no longer needs from staging,
    /// oldest first, at most `MAX_DELETE` (W3). A failure waits on its own
    /// task and holds nothing else.
    pub(super) async fn prune_unit<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Local,
        R: Remote,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Option<Tick> {
        let bound = self.prune_ready(now)?;
        // The upload task sends the file after the confirmed one, which is past any bound;
        // a file in flight at or below it would be deleted under its send, so nothing is.
        let unsent = self.engine.in_flight.unsent_through(bound)?;
        let listing = match env.staging.list(Level::ZERO, None, PageLimit::MAX).await {
            Ok(listing) => listing,
            Err(err) => return Some(self.fault(Task::Prune, L::fault(&err), now)),
        };
        let keys: Vec<FileKey> = listing
            .files
            .iter()
            .map(|info| info.key)
            .take_while(|key| key.range().max() <= bound)
            .take(MAX_DELETE)
            .collect();
        // A full page of candidates may have more behind it: continue from
        // the last one next tick rather than skip them.
        let more = keys.len() == listing.files.len() && listing.next.is_some();
        let through = keys
            .last()
            .filter(|_| more)
            .map_or(bound, |key| key.range().max());
        if !keys.is_empty()
            && let Err(err) = crate::publish::remove_staged(env.staging, &keys, &unsent).await
        {
            return Some(self.fault(Task::Prune, L::fault(&err), now));
        }
        self.kept.tasks.get_mut(Task::Prune).succeed();
        self.engine.pruned = Some(through);
        self.engine.sent.pruned_through(through);
        if keys.is_empty() {
            return None;
        }
        self.engine.maintain.passed_over = 0;
        Some(self.ran_maintained(MaintainedEvent::Deleted(keys.len()), 0, now))
    }

    /// The newest staged transaction a prune may delete through, when it is
    /// past what was pruned: confirmed at the replica, compacted into its
    /// level 1 (compaction reads staged inputs first), and below the newest staged file
    /// (boot's rule 9 compares the whole newest staged file with the WAL). `None` before the
    /// first maintenance listing.
    pub(super) fn prune_bound(&self) -> Option<Txid> {
        let below_newest_staged_file = self.staged()?.prev()?;
        let bound = self
            .engine
            .reach
            .confirmed()?
            .min(self.engine.maintain.level_one?)
            .min(below_newest_staged_file);
        Some(bound).filter(|bound| self.engine.pruned < Some(*bound))
    }

    /// Lists the replica and runs what maintenance says is due, only once
    /// every staged file is published (so a snapshot's last transaction is at or below the
    /// published one).
    pub(super) async fn maintain_unit<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Local,
        R: Remote,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
    ) -> Option<Tick> {
        if !self.maintain_ready(now) {
            return None;
        }
        if let Some(job) = self.engine.maintain.snapshot_retry.take() {
            return Some(self.snapshot_job(env, &job, now, 0).await);
        }
        if self.short_pass_ok(now) {
            return Some(match self.maintain_short(env, now).await {
                Ok(pass) => {
                    self.act_on(env, pass.due, pass.after_delete, pass.created_at_read, now)
                        .await
                }
                Err(tick) => *tick,
            });
        }
        let levels = self
            .engine
            .maintain
            .empty
            .whole(self.kept.cfg.maintenance.top());
        let (loaded, listed) = match self.engine.maintain.remembered.first_start() {
            Some(own) => (Ok(own), false),
            None => (Inventory::load_from(env.remote, &levels).await, true),
        };
        let inventory = match loaded.map_err(|err| inventory_fault::<R>(&err)) {
            Ok(inventory) => inventory,
            Err(fault) => return Some(self.fault(Task::Maintenance, fault, now)),
        };
        // Only a listing the store answered settles a put: a remembered one is no evidence.
        if listed {
            let witness = &mut Witness::new(&mut self.engine.record, &mut *env.record, now);
            if let Err(fault) = crate::upload::settle_listed(env.remote, &inventory, witness).await
            {
                return Some(self.fault(Task::Maintenance, fault, now));
            }
        }
        self.engine.maintain.empty.learn(&inventory, &levels);
        if let Some(tick) = self.listing_replaced(env.notice, inventory.files(), now) {
            return Some(tick);
        }
        if let Some(tick) = self.listing_untrusted(inventory.newest(), now) {
            return Some(tick);
        }
        if let Some(tick) = self.listing_regressed(&inventory, now) {
            return Some(tick);
        }
        self.listing_confirmed();
        if self.engine.maintain.read_back_owed
            && let Some(tick) = self.read_back_unit(env.remote, &inventory, now).await
        {
            return Some(tick);
        }
        let published = self.engine.reach.confirmed();
        let cut = self
            .engine
            .reach
            .hidden()
            .map(|burned| inventory.hiding(burned));
        let planned = cut.as_ref().unwrap_or(&inventory);
        // The planner reads the kept restore point from its state: handed over here, where
        // it is read, and stored nowhere else.
        self.engine
            .maintain
            .state
            .set_kept_restore_point(self.kept.kept_restore_point());
        // Before the decision: a pass that waits reports the recovery (`Self::act_on`).
        self.engine.maintain.state.settle_damage(planned, true);
        let decided = {
            let (cfg, state) = (&self.kept.cfg.maintenance, &mut self.engine.maintain.state);
            let mut step = |resolved: &ResolvedCreatedAt| {
                due_full(planned, now, cfg, published, state, resolved)
            };
            resolve_knowing(env.remote, &mut self.engine.known, &mut step).await
        };
        // A failed created-at time read leaves the listing owed: the next tick lists again.
        let decided = match decided {
            Ok(decided) => decided,
            Err(err) => {
                return Some(self.fault(Task::Maintenance, Fault::from_created_at(&err), now));
            }
        };
        self.engine.maintain.stale = false;
        self.engine.maintain.passed_over = 0;
        self.engine.maintain.snapshot_waits = false;
        // Level 1 starts above the newest snapshot when it is empty (D224), so what the
        // snapshot holds is as compacted as level 1 would make it.
        self.engine.maintain.level_one = inventory
            .level(Level::ONE)
            .last()
            .map(|info| info.key.range().max())
            .or_else(|| crate::maintain::snapshot_end(&inventory));
        self.engine.maintain.remembered.learn_full(
            &inventory,
            now,
            &self.kept.cfg.maintenance,
            &decided.value,
        );
        Some(
            self.act_on(env, decided.value.due, None, decided.created_at_read, now)
                .await,
        )
    }

    /// A listing that ends below the transaction this engine confirmed: the replica lost
    /// its newest files (a bucket rolled back, files deleted by hand). Reported as
    /// `RemoteRegressed`, whose configured response relists and goes on. The same
    /// comparison the uploader's own listing makes, with nothing remembered: a hole below
    /// the newest file is not seen here, and restore reports it.
    fn listing_regressed(&mut self, inventory: &Inventory, now: Timestamp) -> Option<Tick> {
        (inventory.newest() < self.engine.reach.confirmed())
            .then(|| self.fault(Task::Upload, Fault::RemoteRegressed, now))
    }

    /// A maintenance listing that did not end below what the uploader confirmed, with every
    /// staged file confirmed: the files a regression made it send again are on the replica,
    /// and the regression's degradation ends. Before the relist, or before what it found
    /// missing was sent again, the listing proves nothing.
    pub(super) fn listing_confirmed(&mut self) {
        if matches!(self.engine.reach.state(), UploadState::At(_)) && self.uploads_idle() {
            self.kept.tasks.get_mut(Task::Upload).listing_confirms();
        }
    }

    /// The read-back a boot owes (see `maintain::audit`). `None` when every
    /// newest file is sound: the same listing then plans the next job.
    async fn read_back_unit<R: Remote>(
        &mut self,
        remote: &R,
        inventory: &Inventory,
        now: Timestamp,
    ) -> Option<Tick> {
        let (key, covered) = match read_back(remote, inventory).await {
            Ok(ReadBack::Sound(from)) => {
                self.engine.maintain.state.note_read_back(from);
                self.engine.maintain.read_back_owed = false;
                self.engine.maintain.suspect = None;
                return None;
            }
            Ok(ReadBack::Rotten { key, covered }) => (key, covered),
            Err(fault) => return Some(self.fault(Task::Maintenance, fault, now)),
        };
        // One failed read says nothing about the bytes: act only when a read on
        // a later tick fails too.
        if self.engine.maintain.suspect.replace(key) != Some(key) {
            return Some(self.list_again_later(now));
        }
        self.engine.maintain.suspect = None;
        if !covered {
            return Some(self.fault(Task::Maintenance, Fault::RemoteCorrupt, now));
        }
        if let Err(err) = crate::publish::remove_one(remote, key, Why::RottenCovered).await {
            return Some(self.fault(Task::Maintenance, R::fault(&err), now));
        }
        // The listing no longer holds: the next tick lists and reads back again.
        self.engine.maintain.stale = true;
        self.maintained(now);
        Some(self.ran_maintained(MaintainedEvent::Repaired(key), 0, now))
    }

    pub(super) async fn run_job<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Local,
        R: Remote,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        job: &Job,
        now: Timestamp,
        created_at_read: u64,
    ) -> Tick {
        let outcome = if let Some((inputs, level)) = job.merge() {
            let sent = &self.engine.sent;
            // Boxed, as the merge's slices are below: a merge's futures are the deepest the
            // replicator thread polls (`lsr_replica::stack`).
            let begun = Box::pin(Merging::begin(
                inputs,
                level,
                (env.staging, env.remote),
                sent,
            ));
            match begun.await {
                Ok(merging) => {
                    let sliced = Sliced::Merge(merging);
                    self.engine.sliced = Some(SlicedJob::begun(job.clone(), sliced));
                    return match self.sliced_unit(env, now, created_at_read).await {
                        Some(tick) => tick,
                        None => self.ran(Event::Sending { bytes: 0 }, now),
                    };
                }
                Err(outcome) => {
                    notice_refused_input(&mut *env.notice, &outcome);
                    outcome
                }
            }
        } else if let Job::Delete(delete) = job {
            run_delete(delete, env.remote).await
        } else {
            return self.snapshot_job(env, job, now, created_at_read).await;
        };
        self.job_ended(job, outcome, now, created_at_read)
    }

    /// The tick a job's `outcome` ends: what it records, and the event it reports.
    pub(super) fn job_ended(
        &mut self,
        job: &Job,
        outcome: Outcome,
        now: Timestamp,
        created_at_read: u64,
    ) -> Tick {
        if let Outcome::Failed(err) = &outcome
            && Fault::from_maintain(err) == Fault::CreateOnlyUnsupported
        {
            // Nothing was published. The fault degrades the task (or stops), and from here
            // on outputs and level-0 uploads replace, as after a refused upload (D79), so the
            // upload task says so now, not after its first replacing write.
            let since = self.kept.create_only.output_refused(now);
            self.kept
                .tasks
                .get_mut(Task::Upload)
                .stand(DegradedCause::ConditionalWritesUnsupported, since);
        }
        if let Job::Snapshot(_) = job {
            return self.snapshot_merged(job, outcome, now, created_at_read);
        }
        self.engine.maintain.state.record(now, job, &outcome);
        let event = match outcome {
            Outcome::Compacted { info, .. } => {
                self.engine.known.put(info);
                MaintainedEvent::Compacted(info)
            }
            Outcome::Deleted { count } => {
                if let Job::Delete(delete) = job {
                    self.engine.known.deleted(delete.keys());
                }
                MaintainedEvent::Deleted(count)
            }
            // The job did nothing, so it ends no degraded state.
            Outcome::Replan { .. } => {
                return self.ran_maintained(MaintainedEvent::Replan, created_at_read, now);
            }
            Outcome::Failed(err) => {
                let fault = Fault::from_maintain(&err);
                self.owe_read_back(fault);
                // Running a merge over a damaged input again reads every input again; Go does
                // so once a level interval (its compaction monitor waits for the next one after
                // a failure), and the doubling wait alone came sooner (docs/decisions/D458.md).
                if fault == Fault::RemoteCorrupt
                    && let Job::Compact(compact) = job
                    && let Some(interval) = self.kept.cfg.maintenance.interval(compact.level())
                {
                    // The whole interval, past the five minutes every other retry wait is
                    // capped at: the owner's ruling, to match Go (docs/decisions/D458.md).
                    let until = now.saturating_add(interval.as_duration());
                    let input =
                        if let MaintainError::Compact(CompactError::Input { key, .. }) = &err {
                            Some(*key)
                        } else {
                            None
                        };
                    self.engine
                        .maintain
                        .state
                        .hold_over_damage(compact.level(), until, input);
                }
                let waiter = self.job_waiter(job, now);
                return self.fault(waiter, fault, now);
            }
        };
        self.maintained(now);
        self.ran_maintained(event, created_at_read, now)
    }

    /// What ends a maintenance tick before anything is planned from a listing that shows a level
    /// 0 to 8 file this process put, under the same key at another length (`Known::replaced`):
    /// another writer put over it. Go's uploads and compaction outputs replace without a
    /// condition, so this is how a Go replicator on the same prefix shows itself when it takes
    /// an id this engine already wrote, which create-only writes cannot refuse. The same length
    /// with other bytes is not seen here (`docs/decisions/D321.md`).
    pub(super) fn listing_replaced<'a>(
        &mut self,
        notice: &mut dyn FnMut(&Event),
        files: impl IntoIterator<Item = &'a FileInfo>,
        now: Timestamp,
    ) -> Option<Tick> {
        let (listed, put) = self.engine.known.replaced(files)?;
        notice(&Event::Replaced {
            key: listed.key,
            put,
            listed: listed.size,
        });
        Some(self.fault(Task::Maintenance, Fault::OwnFileReplaced, now))
    }

    /// What ends a maintenance tick before anything is planned from a listing whose newest
    /// file ends at `listed`: a file this engine does not know to be its own. No compaction,
    /// snapshot or delete takes such a file as input.
    ///
    /// - Past everything this engine staged or confirmed, and past the ids one of its own
    ///   running drops vouched for (UP-10: the replica may hold its unconfirmed upload there
    ///   while staging, emptied by the drop, stands lower), the file is another writer's
    ///   (`RemoteAheadOfLocal`). In steady state this listing is the first to see one.
    /// - Above what the uploader confirmed, at an id this engine staged and has not put yet,
    ///   it is unjudged: another writer's, or this engine's own put whose answer was lost.
    ///   Maintenance has its turn while uploads are busy (`run`), between the slices of a
    ///   file in flight too, so it can list before the uploader has looked. Only the uploader
    ///   tells the two apart, by the bytes (`crate::upload`), and it does so at its next put
    ///   or listing of that id: maintenance lists again after the retry interval and plans
    ///   nothing meanwhile. Taken as this engine's own, another writer's file went into a
    ///   compaction, and the boot after the stop took that output as holding the commit.
    pub(super) fn listing_untrusted(
        &mut self,
        listed: Option<Txid>,
        now: Timestamp,
    ) -> Option<Tick> {
        match self.engine.reach.owner(listed, self.staged()) {
            Owner::Foreign => Some(self.fault(Task::Maintenance, Fault::RemoteAheadOfLocal, now)),
            Owner::Unjudged => Some(self.list_again_later(now)),
            Owner::Confirmed => None,
        }
    }

    /// Maintenance plans nothing from this listing and lists again after the
    /// retry interval: a read contradicted it, a failed read must fail
    /// again on a later tick before anything acts on it, or the listing shows
    /// a file the uploader has yet to judge (`Self::listing_untrusted`). Nothing
    /// succeeded, so a degraded state and its count stay ([`Self::maintained`]).
    pub(super) fn list_again_later(&mut self, now: Timestamp) -> Tick {
        let again = now.saturating_add(self.kept.cfg.retry_interval);
        self.engine.maintain.stale = false;
        self.engine.maintain.until = Some(again);
        self.ran_maintained(MaintainedEvent::Waiting { held: None }, 0, now)
    }

    /// A maintenance step went well. The task's degraded state goes unless a
    /// job's level is still waiting out its own backoff: that job has not
    /// succeeded, whatever else did, and the listing that finds it waiting
    /// (or another level's job) is not its success.
    pub(super) fn maintained(&mut self, now: Timestamp) {
        let task = self.kept.tasks.get_mut(Task::Maintenance);
        let state = &self.engine.maintain.state;
        // A level held over a damaged input still fails when it runs again: lower levels run
        // first, and their success is not a recovery (docs/decisions/D458.md).
        if state.backing_off(now) || state.held_over_damage() {
            task.clear_wait();
        } else {
            task.succeed();
        }
    }

    /// Where a failed job waits: its level's backoff when `MaintainState`
    /// keeps one (the other levels keep running), else the maintenance
    /// task, so a failing retention delete backs off instead of relisting
    /// at once. A level's wait is not the task's failure, so the task's wait
    /// resets; a degraded state stays.
    fn job_waiter(&mut self, job: &Job, now: Timestamp) -> Waiter {
        match self.engine.maintain.state.retry_at(job, now) {
            Some(until) => {
                self.kept.tasks.get_mut(Task::Maintenance).clear_wait();
                Waiter::Kept(until)
            }
            None => Waiter::Task(Task::Maintenance),
        }
    }

    pub(super) fn snapshot_written(
        &mut self,
        info: FileInfo,
        now: Timestamp,
        created_at_read: u64,
    ) -> Tick {
        self.maintained(now);
        self.engine.known.put(info);
        let event = MaintainedEvent::Snapshot(info);
        self.ran_maintained(event, created_at_read, now)
    }

    /// How a snapshot built from the replica's level-0 files ended ([`Job::merge`]): no step, no
    /// proof and no read of the database file. A failure makes the next snapshot a read of the
    /// database, so a replica whose files cannot be merged still gets one.
    pub(super) fn snapshot_merged(
        &mut self,
        job: &Job,
        outcome: Outcome,
        now: Timestamp,
        created_at_read: u64,
    ) -> Tick {
        let state = &mut self.engine.maintain.state;
        match outcome {
            Outcome::Compacted { info, .. } => {
                state.record_snapshot(now, None);
                self.snapshot_written(info, now, created_at_read)
            }
            // The listing changed under the job; the next listing is what to plan from.
            Outcome::Replan { .. } | Outcome::Deleted { .. } => {
                self.engine.maintain.remembered.owe_full();
                let event = MaintainedEvent::Replan;
                self.ran_maintained(event, created_at_read, now)
            }
            Outcome::Failed(err) => {
                if let MaintainError::OutputDistrusted { key, .. } = &err {
                    state.distrust_snapshot(*key);
                }
                let fault = Fault::from_maintain(&err);
                state.record_snapshot(now, Some(&fault));
                state.refuse_seed();
                self.owe_read_back(fault);
                let waiter = self.job_waiter(job, now);
                self.fault(waiter, fault, now)
            }
        }
    }

    /// A level-9 snapshot of a fresh proof. A sync that staged a file first
    /// ends the tick: the upload runs before the snapshot is due again.
    async fn snapshot_job<W: WalSource, P: PageSource, C: Checkpointer, L: Local, R: Remote>(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        job: &Job,
        now: Timestamp,
        created_at_read: u64,
    ) -> Tick {
        // The snapshot's step is the sync task's work and waits on its wait.
        if !self.kept.tasks.ready(Task::Sync, now) {
            self.wait_for_sync();
            let event = MaintainedEvent::Waiting { held: None };
            return self.ran_maintained(event, created_at_read, now);
        }
        let began = self.step_began(env.clock);
        let stepped = self.step(env, now).await;
        self.step_ended(env.clock, began, &stepped);
        let proof = match self.stepped(stepped, now) {
            Ok((0, Some(proof))) => proof,
            // A reset wal-index gives no proof until the next commit, and
            // nothing new is committed until then: the listing after that
            // commit's upload plans the snapshot again.
            Ok((0, None)) if self.reset().is_some() => {
                self.engine.maintain.stale = false;
                self.engine.maintain.until = None;
                let event = MaintainedEvent::Waiting { held: None };
                return self.ran_maintained(event, created_at_read, now);
            }
            Ok((files, _)) => {
                self.engine.maintain.snapshot_retry = Some(job.clone());
                return self.ran(Event::Synced { files }, now);
            }
            // A failed step waits on the sync task, and the listing with it:
            // the next is due when the step may run again, not at once.
            Err(Tick::Ran { event, .. }) => {
                self.wait_for_sync();
                return self.ran(event, now);
            }
            Err(tick @ (Tick::Stopped(_) | Tick::Drained { .. } | Tick::DeadlineReached(_))) => {
                return tick;
            }
        };
        let stamp = self.kept.clock.map_or(now, EngineClock::stamp_floor);
        match Snapshotting::begin(&proof, &mut *env.wal, env.remote, stamp, true).await {
            Ok(snapshot) => {
                // The table as the snapshot's proof left it; the syncs between its slices
                // record pages the database file does not hold yet.
                self.engine.pages.pin();
                let sliced = Sliced::Snapshot(snapshot);
                self.engine.sliced = Some(SlicedJob::begun(job.clone(), sliced));
                match self.sliced_unit(env, now, 0).await {
                    Some(tick) => tick,
                    None => self.ran(Event::Sending { bytes: 0 }, now),
                }
            }
            Err(failed) => {
                let state = &mut self.engine.maintain.state;
                state.record_snapshot(now, Some(&failed.fault));
                self.snapshot_failed(env.remote, job, failed, now).await
            }
        }
    }

    /// The next slice of the job part-way (`docs/decisions/D217.md` for a staged file's):
    /// `None` when there is none, or when it only found its upload's parts in the way.
    pub(super) async fn sliced_unit<
        W: WalSource,
        P: PageSource,
        C: Checkpointer,
        L: Local,
        R: Remote,
    >(
        &mut self,
        env: &mut Env<'_, W, P, C, L, R>,
        now: Timestamp,
        created_at_read: u64,
    ) -> Option<Tick> {
        let SlicedJob {
            job,
            sliced,
            went_last,
        } = self.engine.sliced.take()?;
        let budget = self.kept.cfg.upload.bytes_per_tick.get();
        let sliced = match *sliced {
            Sliced::Snapshot(mut snapshot) => {
                let sources = (&mut *env.wal, &mut *env.db, &mut self.engine.pages);
                let witness = &mut Witness::new(&mut self.engine.record, &mut *env.record, now);
                let sliced = snapshot
                    .slice::<_, _, R>(sources, witness, budget, false)
                    .await;
                let state = &mut self.engine.maintain.state;
                match sliced {
                    Ok(None) => Sliced::Snapshot(snapshot),
                    Ok(Some(info)) => {
                        state.record_snapshot(now, None);
                        self.engine.pages.unpin();
                        return Some(self.snapshot_written(info, now, 0));
                    }
                    Err(fault) => {
                        state.record_snapshot(now, Some(&fault));
                        let key = snapshot.key();
                        snapshot.abort().await;
                        self.engine.pages.unpin();
                        let failed = SnapshotFailed { fault, key };
                        return Some(self.snapshot_failed(env.remote, &job, failed, now).await);
                    }
                }
            }
            Sliced::Merge(merging) => {
                // The guard now, not when the merge was planned: an upload refused while the
                // merge's inputs opened must not leave its output to be refused too (D79).
                let guard = self.guard();
                // Boxed: on the heap, the merge's state is not part of every poll frame below
                // `block_on`, which the half-stack headroom gate measures (`lsr_replica::stack`).
                let witness = &mut Witness::new(&mut self.engine.record, &mut *env.record, now);
                let sliced =
                    merging.slice((env.staging, env.remote), witness, budget, false, guard);
                match Box::pin(sliced).await {
                    Ok(merging) => Sliced::Merge(merging),
                    Err(outcome) => {
                        notice_refused_input(&mut *env.notice, &outcome);
                        let tick = self.job_ended(&job, outcome, now, created_at_read);
                        self.after_job(&job, &tick, None, now);
                        return Some(tick);
                    }
                }
            }
        };
        let handoff = sliced.handoff();
        // A slice that asked the store for anything but where its parts stand is the tick's unit,
        // however it ended: the tick has spent its requests.
        let unit = !handoff.idle();
        self.engine.sliced = Some(SlicedJob {
            job,
            sliced: Box::new(sliced),
            went_last: went_last || unit,
        });
        if !unit {
            return None;
        }
        let bytes = handoff.sent;
        self.engine.slices_ahead = self.engine.slices_ahead.saturating_add(1);
        Some(self.ran(Event::Sending { bytes }, now))
    }

    pub(super) async fn end_sliced(&mut self) {
        if let Some(SlicedJob { sliced, .. }) = self.engine.sliced.take() {
            if sliced.is_snapshot() {
                self.engine.pages.unpin();
            }
            sliced.abort().await;
        }
    }

    /// Whether a job part-way is work to tick for. One that waits for its upload's parts is
    /// not: a part that ends wakes the task, and the next tick's slice reads on, as for a send.
    pub(super) fn sliced_ready(&self) -> bool {
        self.engine
            .slicing()
            .is_some_and(|sliced| !sliced.handoff().waits)
    }

    /// Whether the job's slice goes first this tick: until [`state::FAIR_SHARE`] slices, its
    /// own and a staged file's together, ran since the WAL step's turn, and only once an
    /// upload with work had its turn after the job's last slice.
    pub(super) fn sliced_owed(&self) -> bool {
        let turn = !self.engine.job_went_last() || self.uploads_idle();
        self.engine.sliced.is_some() && self.engine.slices_ahead < state::FAIR_SHARE && turn
    }

    /// A snapshot that did not publish. When the store took the commit at another size, the
    /// object is this attempt's and listed, so it goes, as such a compaction output does. The
    /// same for another number of parts, which Go leaves listed (`docs/decisions/D377.md`).
    async fn snapshot_failed<R: Remote>(
        &mut self,
        remote: &R,
        job: &Job,
        SnapshotFailed { fault, key }: SnapshotFailed,
        now: Timestamp,
    ) -> Tick {
        if fault.leaves_bad_snapshot()
            && crate::publish::remove_one(remote, key, Why::RejectedSnapshot)
                .await
                .is_err()
        {
            self.engine.maintain.state.distrust_snapshot(key);
        }
        self.owe_read_back(fault);
        let waiter = self.job_waiter(job, now);
        self.fault(waiter, fault, now)
    }

    /// A compaction output or snapshot the store refused against its checksum deletes nothing
    /// (`docs/decisions/D280.md`): S3 checks the body before the key, so the key may hold an
    /// earlier attempt's file, sound, or this attempt's, damaged by a store that took it first.
    /// The next listing reads back the header and tail of the newest file of each level before
    /// anything is planned from it, as after a boot, and removes one whose header or tail fails.
    pub(super) fn owe_read_back(&mut self, fault: Fault) {
        if fault == Fault::UploadChecksumMismatch {
            self.engine.maintain.read_back_owed = true;
        }
    }
}
