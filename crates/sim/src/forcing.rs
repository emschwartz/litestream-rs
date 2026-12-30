//! Forcings: what happened to the world that can force the engine's hand.
//!
//! Two checks judge the engine's costly or lossy choices against what is in
//! effect here: [`crate::needless_snapshot`], an efficiency check (a snapshot
//! nothing forced is a needless full upload), and
//! [`crate::oracle::lost_restore_points`], a safety check (staged history given
//! up that nothing forced is history lost). Each [`Forcing`] is noted where it
//! happens: by an operation ([`noted_by_op`]), by a drawn run's own settings
//! ([`noted_by_opts`]), by a fault that hit, or by a change of the WAL's
//! header.
//!
//! The window. Each forcing is forgotten once the engine has moved past it
//! ([`Forcing::forgotten_at`]): one about the WAL or a power loss once a
//! level-0 file is staged after it, since the next boot or step compares the
//! WAL with that file; an unproven position once a staged file reaches the
//! WAL's committed end, since a step that stops short at the size cap proves
//! nothing (`docs/decisions/D283.md`); one about the replica or the staged files themselves
//! once an upload brings the replica up to the newest staged file, since an
//! upload's read or a listing is what finds a damaged staged file or a
//! divergence, and an upload that only repairs an older file proves nothing
//! about the rest, nor does one whose bytes were read before the damage (a
//! file read on one tick and published on a later one, damaged in between):
//! while a staged file is one the replica never took, has other bytes than
//! the replica's copy, or does not verify (damaged after the replica's copy is
//! gone, leaving nothing to compare), the fault that left it stays; a request once its
//! snapshot is staged. What a tick noted itself
//! (a fault that hit in it, staged files it gave up) outlives that tick's
//! own staging and uploads, whose order inside the tick is not known.
//!
//! A give-up the safety check counted is itself a forcing
//! ([`Forcing::StagedGivenUp`]): the newest staged file moved back, which can
//! force a snapshot after it.

use std::collections::BTreeSet;

use lsr_core::{FileKey, SnapshotCauseKind, SnapshotCounts};

use crate::generate::Op;
use crate::needless_snapshot::NeedlessSnapshot;
use crate::oracle::Violation;
use crate::oracle::lost_restore_points::LostRestorePoints;
use crate::reach::Reach;
use crate::store::RecorderEvent;

/// Something that happened to the world that can make a snapshot or a give-up
/// necessary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Forcing {
    /// The run began: nothing is staged and nothing replicated.
    RunStart,
    /// The machine lost power: unsynced WAL frames and staged files may be gone.
    PowerLoss,
    /// A power loss took or tore staged files.
    StagedLost,
    /// Another file was put at the database path: the staged files are the old one's.
    DatabaseReplaced,
    /// The staging directory was changed outside the engine.
    StagingEdited,
    /// A scheduled staging fault hit a call.
    StagingFault,
    /// A fault failed a step, a boot ran under a wal-index reset ahead of
    /// the WAL header, or a boot continued short of a commit it never staged,
    /// so the position proves no continuity until a step stages a file that
    /// reaches the WAL's committed end. A step stopped short by the size cap
    /// proves nothing: the boot's read transaction may sit on mark 0, which
    /// blocks no restart, and a restart then takes the frames past it.
    PositionUnproven,
    /// The engine deleted staged files the replica never took
    /// ([`crate::oracle::lost_restore_points`] counted the give-up).
    StagedGivenUp,
    /// The replica was changed outside the engine.
    RemoteEdited,
    /// A scheduled replica fault hit a call.
    RemoteFault,
    /// The WAL, the wal-index, the database file or our SQLite handles were
    /// damaged or failed outside SQLite's own rules.
    WalDamaged,
    /// The WAL's header names a new generation.
    WalRestarted,
    /// The WAL's header changed twice since the engine last read the committed end. A
    /// pinned position follows one change (a restart, `salt1 + 1`, or a new header over a
    /// generation with no frame), never two: a restart, a write that spilled into the new
    /// generation and rolled back, and a commit from a connection that never restarted, which
    /// writes a fresh header with random salts, lose nothing, but look to the position the same
    /// as a WAL replaced outside SQLite with its unbackfilled commits gone (docs/decisions/D578.md).
    /// A tick that only uploads reads no WAL and follows nothing (docs/decisions/D777.md).
    WalChangedTwice,
    /// The WAL file is gone or holds no whole header.
    WalEmptied,
    /// The WAL changed generation while our read transaction was not held.
    /// A change under a hold on read mark zero is no reason: the hold blocks
    /// every backfill, so no commit can go with the old generation and the
    /// engine follows it (`lsr_core::recover_traced`, rule 6). That holds for a position that reached the
    /// committed end in the hold; one still behind it is [`Self::PositionUnproven`].
    ReadLockLapsed,
    /// The operator asked for a snapshot.
    SnapshotRequested,
    /// The disk lies about the engine's own fsync of the WAL: a power loss
    /// can then take what was staged from it. The lie lasts the run.
    LyingDisk,
}

/// When a forcing stops counting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForgottenAt {
    /// Once a level-0 file is staged after it.
    Staging,
    /// Once a level-0 file staged after it reaches the WAL's committed end.
    StagedThrough,
    /// Once the replica takes a level-0 file that reaches the newest staged
    /// one: the replica holds everything staging does.
    Upload,
    /// Once an operator's snapshot is staged.
    RequestedSnapshot,
    /// Never: the condition lasts the run.
    Never,
}

impl Forcing {
    /// When this forcing stops counting; see the module docs.
    #[must_use]
    pub const fn forgotten_at(self) -> ForgottenAt {
        match self {
            Self::RemoteEdited
            | Self::RemoteFault
            | Self::StagedLost
            | Self::StagingEdited
            | Self::StagingFault => ForgottenAt::Upload,
            Self::SnapshotRequested => ForgottenAt::RequestedSnapshot,
            Self::LyingDisk => ForgottenAt::Never,
            Self::RunStart
            | Self::PowerLoss
            | Self::StagedGivenUp
            | Self::DatabaseReplaced
            | Self::WalDamaged
            | Self::WalRestarted
            | Self::WalChangedTwice
            | Self::WalEmptied
            | Self::ReadLockLapsed => ForgottenAt::Staging,
            Self::PositionUnproven => ForgottenAt::StagedThrough,
        }
    }
}

/// What an operation, applied, says by itself. Crashes, store faults that
/// hit and changes to the WAL's header are noted where they happen instead.
#[must_use]
pub const fn noted_by_op(op: &Op) -> &'static [Forcing] {
    match op {
        Op::Meta(_) | Op::StagingDamage(_) | Op::EnvFault(crate::EnvFault::WipeStaging) => {
            &[Forcing::StagingEdited]
        }
        Op::EnvFault(_) | Op::Wal(_) | Op::WalDamage { .. } => &[Forcing::WalDamaged],
        Op::Remote(_) | Op::SecondWriter { .. } => &[Forcing::RemoteEdited],
        // A provider fault on one request, noted as a store fault that hit is.
        Op::HttpFault(_) | Op::LandLate(_) => &[Forcing::RemoteFault],
        // A lasting fault, noted as it begins and again as it is lifted.
        Op::Hold { hold, .. } => match hold {
            crate::generate::Hold::StoreDown(_)
            | crate::generate::Hold::StoreDownAll
            | crate::generate::Hold::CredentialsRevoked
            | crate::generate::Hold::LyingReads => &[Forcing::RemoteFault],
            crate::generate::Hold::DiskFull => &[Forcing::StagingFault],
            crate::generate::Hold::Wal(_) => &[Forcing::WalDamaged],
            crate::generate::Hold::LyingDisk => &[Forcing::LyingDisk],
            crate::generate::Hold::ReadersHeld => &[],
            crate::generate::Hold::SecondWriter => &[Forcing::RemoteEdited],
            crate::generate::Hold::Hang(_) => &[Forcing::RemoteFault],
            // Slowness fails nothing: it forces nothing.
            crate::generate::Hold::SlowStaging(_) => &[],
        },
        Op::OurReader { begin: false } => &[Forcing::ReadLockLapsed],
        // The database goes back to an older image: nothing the engine staged vouches for it.
        Op::PutBackDatabase { .. } => &[Forcing::StagingEdited],
        Op::ReplaceDatabaseFile => &[Forcing::DatabaseReplaced],
        Op::RequestSnapshot => &[Forcing::SnapshotRequested],
        Op::LyingWalSync => &[Forcing::LyingDisk],
        Op::Commit { .. }
        | Op::CommitInTick { .. }
        | Op::OtherConnectionCommit { .. }
        | Op::AppInTick { .. }
        | Op::Spill
        | Op::Structured { .. }
        | Op::SaveDatabase
        | Op::Rollback
        | Op::Vacuum { .. }
        | Op::OtherProcessReader { .. }
        | Op::OtherProcessCheckpoint(_)
        | Op::Crash(_)
        | Op::StoreFault { .. }
        | Op::ClockJump(_)
        | Op::WallStep(_)
        | Op::Pause { .. }
        // When a part lands is the store's own traffic: it forces nothing.
        | Op::Parts(_)
        | Op::Tick
        | Op::Settle
        | Op::UntilPublished
        | Op::Shutdown
        | Op::ShutdownWithSnapshot
        | Op::ShutdownWithRetention
        | Op::Stop { .. }
        | Op::Restore
        | Op::Restart
        | Op::PowerLoss
        | Op::OurReader { begin: true }
        | Op::AppAutocheckpoint(_)
        | Op::Shrink { .. }
        | Op::Heal
        | Op::Verify
        // The operator's word lets a boot build above the replica; the
        // snapshot that follows is forced by what disturbed staging.
        | Op::TrustLocal => &[],
    }
}

/// What a drawn run's own settings make true from its first step, as [`noted_by_op`] says for an
/// operation. Every field is named, with no rest pattern, so a new setting does not compile
/// until it says here whether it is a fault the engine may have to answer (a disk lying from
/// the start once went unnoted and failed runs).
#[must_use]
pub const fn noted_by_opts(opts: &crate::run::Opts) -> &'static [Forcing] {
    let crate::run::Opts {
        // What the harness records, raises, judges or expects: no change to the world.
        plant: _,
        trace: _,
        record: _,
        allow_stop: _,
        judges: _,
        drawn: _,
        // The engine's own configuration.
        retention: _,
        switch_retention: _,
        // A law for what a power loss keeps acts only at a power loss, which notes
        // `PowerLoss`, and `StagedLost` for staged files it takes or brings back.
        block_crash_law: _,
        // The app's behaviour after a restart, and how the clock reads inside a tick.
        after_restart: _,
        clock_law: _,
        // An overlapping hold's crashes, power losses and store faults are noted as they
        // happen, as the same operations are outside a hold.
        overlap: _,
        error_domain: _,
        // Staging on the directory store: what its power losses take is noted with
        // `StagedLost`, as on `MemStore`; a file it took that it reported durable fails the run.
        staging_fs: _,
        // The engine's own configuration.
        truncate_pages: _,
        slice_bytes: _,
        // The database's size and the cost of I/O force nothing.
        first_db_pages: _,
        cost: _,
        // A latency tail only prices requests: it fails none.
        latency_tail: _,
        // The law's process crashes are noted as they happen, as a crash operation's are.
        kill_after_fault: _,
        // The replica on S3, in parts or not: its provider faults are noted as they are drawn.
        remote_s3: _,
        remote_parts: _,
        // Which SQLite the engine runs against: each backend's faults are drawn and noted
        // as the model's are.
        sqlite: _,
        // A store without conditional writes refuses the first create-only upload of each
        // process, which publishes nothing and is retried as a replace: no snapshot follows.
        no_create_only: _,
        // The write gate refuses the application's commits, which never reach the engine, and
        // keeps the engine's checkpoints waiting: neither is a fault that forces a snapshot.
        write_gate: _,
        // The engine's own configuration: a shorter schedule moves when jobs run, forces no fault.
        ladder: _,
        // Conditions of the permanent-fault tail, which runs after every judge of the history
        // and forces nothing the history's checks hear of.
        permanent: _,
        // A restore that only reads the replica between ticks.
        restore_polls: _,
        restore_script: _,
        // Which of the judges' checks run in full: they read the replica and write nothing.
        restore_budget: _,
        // Go's restore at the end of a run reads the replica and writes nothing to it.
        go: _,
        lying_wal_sync,
    } = opts;
    if *lying_wal_sync {
        &[Forcing::LyingDisk]
    } else {
        &[]
    }
}

/// The forcings in effect over one run, with the two checks judged against
/// them: [`NeedlessSnapshot`] and [`LostRestorePoints`].
#[derive(Clone, Debug)]
pub struct Forcings {
    window: BTreeSet<Forcing>,
    /// What the tick under way noted itself: kept past its own staging.
    in_tick: BTreeSet<Forcing>,
    /// Level-0 keys the replica took.
    uploaded: BTreeSet<FileKey>,
    staging_seen: usize,
    remote_seen: usize,

    /// The WAL header's salts when last looked at.
    wal: Option<(u32, u32)>,
    /// Whether our read transaction pinned the WAL when last looked at.
    pinned: bool,
    /// Changes of the WAL's header the engine did not make since the last tick in which it read
    /// the committed end. Such a tick follows what changed before it began; a second change
    /// before the next is one the engine never saw on its own ([`Forcing::WalChangedTwice`]).
    changes: u8,
    /// The application's operation inside the tick under way restarted the WAL, and no look at
    /// the header has counted that change yet.
    restarted_in_tick: bool,
    /// The efficiency check.
    snapshots: NeedlessSnapshot,
    /// The safety check.
    restore_points: LostRestorePoints,
}

impl Default for Forcings {
    fn default() -> Self {
        Self::new()
    }
}

impl Forcings {
    /// The state at the start of a run.
    #[must_use]
    pub fn new() -> Self {
        Self {
            window: BTreeSet::from([Forcing::RunStart]),
            in_tick: BTreeSet::new(),
            uploaded: BTreeSet::new(),
            staging_seen: 0,
            remote_seen: 0,

            wal: None,
            pinned: false,
            changes: 0,
            restarted_in_tick: false,
            snapshots: NeedlessSnapshot::default(),
            restore_points: LostRestorePoints::default(),
        }
    }

    /// Notes that `why` happened.
    pub fn note(&mut self, why: Forcing) {
        self.window.insert(why);
    }

    /// Notes that `why` happened inside the tick under way.
    pub fn note_in_tick(&mut self, why: Forcing) {
        self.window.insert(why);
        self.in_tick.insert(why);
    }

    /// Notes what `op` says by itself.
    pub fn note_op(&mut self, op: &Op) {
        for why in noted_by_op(op) {
            self.note(*why);
        }
    }

    /// Looks at the WAL's header (`crate::SimSqlite::wal_header_salts`) and
    /// whether our read transaction pins it
    /// (`crate::SimSqlite::our_reader_pins_wal`), and notes how the header
    /// changed since the last look: a restart while nothing pinned the WAL
    /// is one the engine could not follow.
    pub fn see_wal(&mut self, now: Option<(u32, u32)>, pinned: bool) {
        if !self.pinned && now.is_some() && now != self.wal {
            self.note(Forcing::ReadLockLapsed);
        }
        self.note_wal(self.wal, now);
        self.wal = now;
        self.pinned = pinned;
    }

    /// As [`Self::see_wal`], after a tick: its order against what the tick
    /// staged is not known, so the change outlives that staging. `met` says that the engine's
    /// last read of the committed end in the tick found this header and that the application
    /// committed nothing in it: a change is then the engine's own checkpoint's, not one it could
    /// have missed, unless an operation inside the tick restarted the WAL.
    pub fn see_wal_after_tick(&mut self, now: Option<(u32, u32)>, pinned: bool, met: bool) {
        let own = met && !self.restarted_in_tick;
        // Every forcing this look notes outlives the staging, also one already in the window
        // from before the tick: the same damage twice (a WAL emptied again) is a second change
        // the staging in this tick may predate.
        let before = std::mem::take(&mut self.window);
        self.see_wal(now, pinned);
        self.in_tick.extend(self.window.iter().copied());
        self.window.extend(before);
        if own {
            self.changes = 0;
        }
    }

    /// Notes a change of the WAL's header across a step.
    pub fn note_wal(&mut self, before: Option<(u32, u32)>, after: Option<(u32, u32)>) {
        match (before, after) {
            (Some(_), None) => self.note(Forcing::WalEmptied),
            (was, Some(now)) if was != Some(now) => {
                // The application's restart inside the tick, seen now: counted when it was noted.
                if !std::mem::take(&mut self.restarted_in_tick) {
                    self.count_change(Self::note);
                }
                self.note(Forcing::WalRestarted);
            }
            (None | Some(_), Some(_)) | (None, None) => {}
        }
    }

    /// Notes that the application's operation inside the tick under way restarted the WAL.
    pub fn note_restart_in_tick(&mut self) {
        self.count_change(Self::note_in_tick);
        self.restarted_in_tick = true;
        self.note_in_tick(Forcing::WalRestarted);
    }

    /// Counts a change of the WAL's header, noting the second since the engine last read the
    /// committed end through `note`.
    fn count_change(&mut self, note: fn(&mut Self, Forcing)) {
        self.changes = self.changes.saturating_add(1);
        if self.changes > 1 {
            note(self, Forcing::WalChangedTwice);
        }
    }

    /// A tick begins, after the look at the WAL before it.
    pub fn tick_begins(&mut self) {
        self.restarted_in_tick = false;
    }

    /// The engine read the committed end in the tick that just ran, so it could follow every
    /// change made before the tick: none of them counts any more, though the engine may not have
    /// acted on what it read (docs/decisions/D777.md). Told before anything is noted of the tick
    /// itself.
    pub fn committed_read(&mut self) {
        self.changes = 0;
    }

    /// A new engine: its counter starts again from zero.
    pub fn rebooted(&mut self) {
        self.snapshots.rebooted();
    }

    /// Judges a snapshot cause the engine announced
    /// ([`NeedlessSnapshot::judge`]).
    ///
    /// # Errors
    /// [`Violation::NeedlessSnapshot`] when nothing in effect forces it.
    pub fn judge(
        &mut self,
        cause: SnapshotCauseKind,
        at_boot: bool,
        reach: &mut Reach,
    ) -> Result<(), Violation> {
        self.snapshots.judge(cause, at_boot, &self.window, reach)
    }

    /// Takes in what a tick did to the stores and the engine's counter:
    /// counts restore points given up, checks the counter (when the tick
    /// ended rather than crashed), judges an operator's snapshot when it is
    /// staged, and moves the window past what was staged and uploaded.
    /// `world` answers what the stores hold now.
    ///
    /// # Errors
    /// [`Violation::NeedlessSnapshot`], [`Violation::UnforcedGiveUp`], or a
    /// `BugFault` when the counter disagrees with the staging store.
    pub fn after_tick(
        &mut self,
        stores: (&[RecorderEvent], &[RecorderEvent]),
        world: &dyn TickWorld,
        counts: SnapshotCounts,
        ended: bool,
        reach: &mut Reach,
    ) -> Result<(), Violation> {
        let (staging, remote) = stores;
        let newest_staged = world.newest_staged();
        let took = self.take_remote(remote);
        // A key the bucket refused because it already held it (a commit whose answer was
        // lost, confirmed by a read-back) leaves no put in the recorder: the replica holds it.
        self.uploaded.extend(
            world
                .replica_level_zero()
                .into_iter()
                .map(crate::store::staged_key_of),
        );
        // The replica holds everything staging does only once no staged file is one it never
        // took: a file left behind it (a backup put back, a file damaged in place) is still to be
        // dropped, and the fault that left it must be in the window when it is.
        let staged_keys = world.staged_level_zero();
        let left_behind = staged_keys.iter().any(|key| !self.uploaded.contains(key));
        // Nor while the newest staged file is gone from staging: an upload that reaches the
        // engine's newest file proves nothing about a staging directory wiped under its send
        // (its bytes were read before the wipe), and a boot over what is left finds no file to
        // continue from.
        let newest_kept = newest_staged.is_some_and(|newest| {
            staged_keys
                .iter()
                .any(|key| key.range().max().get() == newest)
        });
        // Nor while the replica holds a transaction past the newest staged one: a put that lands
        // after its file was deleted from staging (held on its way, or sent by an earlier
        // process) takes the replica past staging, which is what a boot answers with a snapshot
        // above the replica, and the edit or fault that left staging behind is its cause.
        let replica_within = world
            .replica_newest()
            .zip(newest_staged)
            .is_none_or(|(replica, newest)| replica <= newest);
        // Nor while a staged file has other bytes than the replica's copy of it: a file read on
        // one tick and published on a later one, damaged in between, is published as it was
        // read, and no read of that upload met the damage. The boot that finds it has the edit
        // for its cause. Asked last, and only of an upload that would otherwise have caught
        // up: it reads every staged file and its copy.
        let caught_up = !left_behind
            && newest_kept
            && took
                .zip(newest_staged)
                .is_some_and(|(took, newest)| took >= newest)
            && replica_within
            && !world.staged_differs_from_replica();
        let staged = self.take_staging(staging, world, reach)?;
        let grew = self.snapshots.take_counts(counts, &self.window, reach)?;
        let checkable = ended && !self.in_tick.contains(&Forcing::StagingFault);
        NeedlessSnapshot::check_counter(checkable, grew, staged.bare, staged.full)?;
        let staged_snapshots = staged.full.max(staged.bare);
        let requested = self.snapshots.settle(counts, ended, grew, staged_snapshots);
        let through = staged.any
            && self
                .window
                .iter()
                .any(|why| why.forgotten_at() == ForgottenAt::StagedThrough)
            && !world.staging_behind_commit();
        self.window.retain(|why| match why.forgotten_at() {
            ForgottenAt::Staging => !staged.any,
            ForgottenAt::StagedThrough => !through,
            ForgottenAt::Upload => !caught_up,
            ForgottenAt::RequestedSnapshot => requested == 0,
            ForgottenAt::Never => true,
        });
        self.window.append(&mut self.in_tick);
        Ok(())
    }

    /// The newest transaction of the uploaded transaction files the replica took, if any.
    fn take_remote(&mut self, remote: &[RecorderEvent]) -> Option<u64> {
        let mut took = None;
        for event in remote.iter().skip(self.remote_seen) {
            if let RecorderEvent::Put { key, .. } = event
                && crate::store::is_uploaded_tx(*key)
            {
                self.uploaded.insert(crate::store::staged_key_of(*key));
                took = took.max(Some(key.range().max().get()));
            }
        }
        self.remote_seen = remote.len();
        took
    }

    /// What the tick staged at level 0; judges the staged files deleted
    /// before the replica took them.
    fn take_staging(
        &mut self,
        staging: &[RecorderEvent],
        world: &dyn TickWorld,
        reach: &mut Reach,
    ) -> Result<Staged, Violation> {
        let mut staged = Staged::default();
        for event in staging.iter().skip(self.staging_seen) {
            match event {
                RecorderEvent::Put {
                    key,
                    header: Some(_),
                    origin,
                    ..
                } if key.level().get() == 0 => {
                    staged.any = true;
                    if origin.is_none_or(|origin| origin.size() == 0) {
                        staged.bare = staged.bare.saturating_add(1);
                    } else if world.full_image(key) {
                        staged.full = staged.full.saturating_add(1);
                    }
                }
                RecorderEvent::Put { .. } => {}
                RecorderEvent::Delete { keys, .. } => {
                    let lost = self.restore_points.deleted(keys, &self.uploaded, world);
                    self.given_up(lost, reach)?;
                }
            }
        }
        self.staging_seen = staging.len();
        Ok(staged)
    }

    /// A boot found the replica past the newest staged file and snapshots
    /// above it ([`LostRestorePoints::passed_by_replica`]).
    ///
    /// # Errors
    /// [`Violation::UnforcedGiveUp`] when nothing in effect forces it.
    pub fn passed_by_replica(
        &mut self,
        staged: &[FileKey],
        world: &dyn TickWorld,
        reach: &mut Reach,
    ) -> Result<(), Violation> {
        let lost = self
            .restore_points
            .passed_by_replica(staged, &self.uploaded, world);
        self.given_up(lost, reach)
    }

    /// Judges `lost` restore points given up ([`LostRestorePoints::judge`]);
    /// a give-up is a forcing for what follows.
    fn given_up(&mut self, lost: u64, reach: &mut Reach) -> Result<(), Violation> {
        if LostRestorePoints::judge(lost, &self.window, reach)? {
            self.note_in_tick(Forcing::StagedGivenUp);
        }
        Ok(())
    }
}

/// What the checks ask of the stores after a tick.
pub trait TickWorld {
    /// Whether the staged level-0 file `key` holds every page of its database.
    fn full_image(&self, key: &FileKey) -> bool;
    /// The newest staged transaction.
    fn newest_staged(&self) -> Option<u64>;
    /// The newest transaction the replica holds, at any level.
    fn replica_newest(&self) -> Option<u64>;
    /// The level-0 keys the replica holds now.
    fn replica_level_zero(&self) -> Vec<FileKey> {
        Vec::new()
    }
    /// Whether a file on the replica, at any level, ends at `txid`.
    fn replica_ends_at(&self, txid: u64) -> bool;
    /// The level-0 files in staging.
    fn staged_level_zero(&self) -> Vec<FileKey>;
    /// Whether a staged level-0 file has other bytes than the replica's object under its key,
    /// or does not verify whole: a file damaged in place after the replica's copy of it is gone
    /// leaves nothing to compare, and a boot that reads it still finds the damage.
    fn staged_differs_from_replica(&self) -> bool;
    /// Whether the local database holds a commit past the newest staged file's.
    fn staging_behind_commit(&self) -> bool;
}

impl TickWorld for crate::World {
    fn full_image(&self, key: &FileKey) -> bool {
        self.staged_is_full_image(key)
    }

    fn newest_staged(&self) -> Option<u64> {
        self.newest_staged_key()
            .ok()
            .flatten()
            .map(|key| key.range().max().get())
    }

    fn replica_newest(&self) -> Option<u64> {
        self.remote_newest()
    }

    fn replica_level_zero(&self) -> Vec<FileKey> {
        self.remote_level_zero()
            .map(|files| files.into_iter().map(|info| info.key).collect())
            .unwrap_or_default()
    }

    fn replica_ends_at(&self, txid: u64) -> bool {
        self.remote_ends_at(txid)
    }

    fn staged_level_zero(&self) -> Vec<FileKey> {
        crate::World::staged_level_zero(self)
    }

    fn staged_differs_from_replica(&self) -> bool {
        crate::World::staged_level_zero(self)
            .into_iter()
            .any(|key| {
                self.staging_departs_from_remote(key)
                    .is_ok_and(|departs| departs)
                    || self.staged_unverified(key).is_ok_and(|bad| bad)
            })
    }

    fn staging_behind_commit(&self) -> bool {
        self.staging_behind_newest_commit()
    }
}

/// The stores as the engine sees them: its newest staged transaction may be
/// one an outside edit removed from staging (a backup put back), and an
/// upload has caught up only when it reaches that one too.
#[derive(Debug)]
pub struct WithEngine<'a, W> {
    /// The stores.
    pub world: &'a W,
    /// The engine's newest staged transaction.
    pub staged: Option<u64>,
}

impl<W: TickWorld> TickWorld for WithEngine<'_, W> {
    fn full_image(&self, key: &FileKey) -> bool {
        self.world.full_image(key)
    }

    fn newest_staged(&self) -> Option<u64> {
        self.world.newest_staged().max(self.staged)
    }

    fn replica_newest(&self) -> Option<u64> {
        self.world.replica_newest()
    }

    fn replica_level_zero(&self) -> Vec<FileKey> {
        self.world.replica_level_zero()
    }

    fn replica_ends_at(&self, txid: u64) -> bool {
        self.world.replica_ends_at(txid)
    }

    fn staged_level_zero(&self) -> Vec<FileKey> {
        self.world.staged_level_zero()
    }

    fn staged_differs_from_replica(&self) -> bool {
        self.world.staged_differs_from_replica()
    }

    fn staging_behind_commit(&self) -> bool {
        self.world.staging_behind_commit()
    }
}

/// What one tick staged at level 0.
#[derive(Clone, Copy, Debug, Default)]
struct Staged {
    /// Any file.
    any: bool,
    /// Files with no WAL range: snapshots of a WAL that held nothing.
    bare: u64,
    /// Files with a WAL range that hold every page of their database.
    full: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A WAL emptied a second time in a tick keeps its forcing past that tick's staging, though
    /// the first emptying is still in the window.
    #[test]
    fn a_wal_emptied_again_in_a_tick_is_noted_for_after_the_staging() {
        let mut forcings = Forcings::default();
        forcings.see_wal(Some((1, 2)), true);
        forcings.note(Forcing::WalEmptied);
        forcings.see_wal_after_tick(None, true, false);
        assert!(forcings.in_tick.contains(&Forcing::WalEmptied));
        assert!(forcings.window.contains(&Forcing::WalEmptied));
    }

    /// The stores after a staging backup was put back: staging's newest is
    /// 25, the engine's own newest, 26, is gone from it.
    struct Restored;

    impl TickWorld for Restored {
        fn full_image(&self, _: &FileKey) -> bool {
            false
        }
        fn newest_staged(&self) -> Option<u64> {
            Some(25)
        }
        fn replica_newest(&self) -> Option<u64> {
            Some(25)
        }
        fn replica_ends_at(&self, _: u64) -> bool {
            false
        }

        fn staged_level_zero(&self) -> Vec<FileKey> {
            vec![key(24), key(25)]
        }
        fn staged_differs_from_replica(&self) -> bool {
            false
        }
        fn staging_behind_commit(&self) -> bool {
            false
        }
    }

    fn remote_put(txid: u64) -> RecorderEvent {
        let zero = lsr_ltx::Timestamp::from_unix_millis(0);
        RecorderEvent::Put {
            key: FileKey::new(
                lsr_core::Level::ZERO,
                lsr_ltx::TxidRange::single(lsr_ltx::Txid::new(txid).unwrap()),
            ),
            mode: lsr_core::WriteMode::New,
            header: None,
            origin: None,
            created_at: zero,
            size: 0,
            digest: 0,
            begun: zero,
            at: zero,
            high: zero,
        }
    }

    /// An upload that reaches staging's newest file has not caught up while
    /// the engine's own newest staged file is past it: the staging edit that
    /// removed that file stays in the window.
    #[test]
    fn an_upload_short_of_the_engines_newest_staged_file_keeps_a_staging_edit() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let remote = [remote_put(24), remote_put(25)];
        let engine = WithEngine {
            world: &Restored,
            staged: Some(26),
        };
        forcings
            .after_tick(
                (&[], &remote),
                &engine,
                SnapshotCounts::default(),
                false,
                &mut reach,
            )
            .unwrap();
        assert!(forcings.window.contains(&Forcing::StagingEdited));
        forcings.remote_seen = 0;
        let caught_up = WithEngine {
            world: &Restored,
            staged: Some(25),
        };
        forcings
            .after_tick(
                (&[], &remote),
                &caught_up,
                SnapshotCounts::default(),
                false,
                &mut reach,
            )
            .unwrap();
        assert!(!forcings.window.contains(&Forcing::StagingEdited));
    }

    /// Staging wiped under the send of the engine's newest file, 26: the replica takes it, and
    /// staging holds nothing. The upload reaches the engine's newest file but vouches for no
    /// staging left to continue from, so the wipe stays in the window for the boot that finds
    /// the empty directory and snapshots above the replica.
    #[test]
    fn an_upload_that_leaves_staging_empty_keeps_the_staging_edit() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let wiped = WithEngine {
            world: &Replica {
                newest: 26,
                ends: &[26],
            },
            staged: Some(26),
        };
        forcings
            .after_tick(
                (&[], &[remote_put(26)]),
                &wiped,
                SnapshotCounts::default(),
                false,
                &mut reach,
            )
            .unwrap();
        assert!(forcings.window.contains(&Forcing::StagingEdited));
        let judged = forcings.judge(SnapshotCauseKind::AheadOfReplica, true, &mut reach);
        assert!(judged.is_ok(), "{judged:?}");
    }

    fn key(txid: u64) -> FileKey {
        FileKey::new(
            lsr_core::Level::ZERO,
            lsr_ltx::TxidRange::single(lsr_ltx::Txid::new(txid).unwrap()),
        )
    }

    /// Staging after an edit, against a replica whose newest transaction is 43: an older file
    /// left behind (37, which the replica never took, beside 43, which it did), or staging
    /// short of the replica (42, after a put of 43 landed once its file was deleted).
    struct LeftBehind {
        staged: Vec<FileKey>,
        /// Whether a staged file has other bytes than the replica's copy.
        differs: bool,
    }

    impl TickWorld for LeftBehind {
        fn full_image(&self, _: &FileKey) -> bool {
            false
        }
        fn newest_staged(&self) -> Option<u64> {
            self.staged.iter().map(|key| key.range().max().get()).max()
        }
        fn replica_newest(&self) -> Option<u64> {
            Some(43)
        }
        fn replica_ends_at(&self, _: u64) -> bool {
            false
        }
        fn staged_level_zero(&self) -> Vec<FileKey> {
            self.staged.clone()
        }
        fn staged_differs_from_replica(&self) -> bool {
            self.differs
        }
        fn staging_behind_commit(&self) -> bool {
            false
        }
    }

    /// An upload that reaches the newest staged file has not caught up while staging still
    /// holds a file the replica never took: the edit that left it there stays in the window,
    /// so the prune that later drops it is justified.
    #[test]
    fn an_upload_past_a_file_left_behind_keeps_the_staging_edit() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let world = LeftBehind {
            staged: vec![key(37), key(43)],
            differs: false,
        };
        let none = SnapshotCounts::default();
        forcings
            .after_tick((&[], &[remote_put(43)]), &world, none, false, &mut reach)
            .unwrap();
        assert!(forcings.window.contains(&Forcing::StagingEdited));
        let zero = lsr_ltx::Timestamp::from_unix_millis(0);
        let prune = [RecorderEvent::Delete {
            keys: vec![key(37)],
            at: zero,
            high: zero,
        }];
        let world = LeftBehind {
            staged: vec![key(43)],
            differs: false,
        };
        forcings
            .after_tick((&prune, &[remote_put(43)]), &world, none, false, &mut reach)
            .unwrap();
        assert_eq!(reach.get("lost_restore_points.counted"), 1);
    }

    /// An upload that reaches the newest staged file has not caught up while a staged file
    /// has other bytes than the replica's copy of it: the file was damaged after its bytes
    /// were read for a send that a later tick published, so no read of the upload met the damage.
    /// The edit stays in the window until the damaged file is gone, so the boot that drops
    /// it and snapshots has its cause.
    #[test]
    fn an_upload_of_a_file_damaged_under_its_send_keeps_the_staging_edit() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let none = SnapshotCounts::default();
        let damaged = LeftBehind {
            staged: vec![key(43)],
            differs: true,
        };
        forcings
            .after_tick((&[], &[remote_put(43)]), &damaged, none, false, &mut reach)
            .unwrap();
        assert!(forcings.window.contains(&Forcing::StagingEdited));
        // The damaged file is dropped: the next upload that reaches the newest staged file
        // has caught up.
        let whole = LeftBehind {
            staged: vec![key(44)],
            differs: false,
        };
        let remote = [remote_put(43), remote_put(44)];
        forcings
            .after_tick((&[], &remote), &whole, none, false, &mut reach)
            .unwrap();
        assert!(!forcings.window.contains(&Forcing::StagingEdited));
    }

    /// A put that lands after its file was deleted from staging takes the replica past the newest
    /// staged file, 42: it reaches that file, but the replica now holds 43, which staging lost.
    /// The edit stays in the window, so the boot that finds the replica ahead and snapshots
    /// above it has its cause.
    #[test]
    fn an_upload_past_the_newest_staged_file_keeps_the_staging_edit() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let world = LeftBehind {
            staged: vec![key(42)],
            differs: false,
        };
        let remote = [remote_put(42), remote_put(43)];
        let none = SnapshotCounts::default();
        forcings
            .after_tick((&[], &remote), &world, none, false, &mut reach)
            .unwrap();
        assert!(forcings.window.contains(&Forcing::StagingEdited));
        let judged = forcings.judge(SnapshotCauseKind::BehindRemote, true, &mut reach);
        assert!(judged.is_ok(), "{judged:?}");
    }

    #[test]
    fn a_disk_lying_from_the_start_is_noted_and_nothing_else_is() {
        let lying = crate::run::Opts {
            lying_wal_sync: true,
            ..crate::run::Opts::default()
        };
        assert_eq!(noted_by_opts(&lying), [Forcing::LyingDisk]);
        let laws = crate::run::Opts {
            drawn: true,
            block_crash_law: true,
            ..crate::run::Opts::default()
        };
        assert!(noted_by_opts(&laws).is_empty());
    }

    /// A replica holding up to `newest`, with files ending at `ends`.
    struct Replica {
        newest: u64,
        ends: &'static [u64],
    }

    impl TickWorld for Replica {
        fn full_image(&self, _: &FileKey) -> bool {
            false
        }
        fn newest_staged(&self) -> Option<u64> {
            None
        }
        fn replica_newest(&self) -> Option<u64> {
            Some(self.newest)
        }
        fn replica_ends_at(&self, txid: u64) -> bool {
            self.ends.contains(&txid)
        }
        fn staged_level_zero(&self) -> Vec<FileKey> {
            Vec::new()
        }
        fn staged_differs_from_replica(&self) -> bool {
            false
        }
        fn staging_behind_commit(&self) -> bool {
            false
        }
    }

    fn staged_key(txid: u64) -> FileKey {
        let txid = lsr_ltx::Txid::new(txid).unwrap();
        FileKey::new(lsr_core::Level::ZERO, lsr_ltx::TxidRange::single(txid))
    }

    fn deleted(txid: u64) -> RecorderEvent {
        RecorderEvent::Delete {
            keys: vec![staged_key(txid)],
            at: lsr_ltx::Timestamp::from_unix_millis(0),
            high: lsr_ltx::Timestamp::from_unix_millis(0),
        }
    }

    /// Deleting a staged file the replica never took counts once, and not
    /// at all when a replica file ends at its transaction.
    #[test]
    fn a_restore_point_is_given_up_once_and_only_when_no_restore_reaches_it() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        let world = Replica {
            newest: 9,
            ends: &[4, 9],
        };
        forcings.window.clear();
        forcings.note(Forcing::StagingEdited);
        let events = [deleted(5)];
        forcings.take_staging(&events, &world, &mut reach).unwrap();
        assert_eq!(reach.get("lost_restore_points.counted"), 1);
        forcings.window.clear();
        forcings.staging_seen = 0;
        let events = [deleted(5), deleted(5), deleted(4)];
        forcings.take_staging(&events, &world, &mut reach).unwrap();
        assert_eq!(reach.get("lost_restore_points.counted"), 1);
        forcings.staging_seen = 0;
        forcings
            .take_staging(&[deleted(10)], &world, &mut reach)
            .unwrap_err();
    }

    /// A boot that snapshots above a replica that passed staging gives up
    /// the staged files the replica never took then, once, with its window;
    /// the prune that deletes them later loses nothing new.
    #[test]
    fn a_replica_that_passed_staging_gives_up_its_files_at_the_boot() {
        let mut forcings = Forcings::new();
        let mut reach = Reach::default();
        let world = Replica {
            newest: 8,
            ends: &[4, 8],
        };
        forcings.window.clear();
        forcings.note(Forcing::RemoteEdited);
        let staged = [staged_key(4), staged_key(5), staged_key(6), staged_key(9)];
        forcings
            .passed_by_replica(&staged, &world, &mut reach)
            .unwrap();
        assert_eq!(reach.get("lost_restore_points.counted"), 2);
        forcings.window.clear();
        let events = [deleted(5), deleted(6)];
        forcings.take_staging(&events, &world, &mut reach).unwrap();
        assert_eq!(reach.get("lost_restore_points.counted"), 2);
    }

    #[test]
    fn a_wal_header_change_is_noted() {
        let mut forcings = Forcings::new();
        forcings.window.clear();
        forcings.note_wal(Some((1, 2)), Some((1, 2)));
        assert!(forcings.window.is_empty());
        forcings.note_wal(Some((1, 2)), Some((2, 7)));
        forcings.note_wal(Some((2, 7)), None);
        assert_eq!(
            forcings.window,
            BTreeSet::from([Forcing::WalRestarted, Forcing::WalEmptied])
        );
    }

    /// What the check says of a running engine's `GenerationChanged` after the changes of the
    /// WAL's header `history` makes.
    fn generation_changed_after(history: fn(&mut Forcings)) -> Result<(), Violation> {
        let mut forcings = Forcings::new();
        forcings.see_wal(Some((1, 2)), true);
        forcings.window.clear();
        forcings.tick_begins();
        forcings.committed_read();
        history(&mut forcings);
        forcings.judge(
            SnapshotCauseKind::GenerationChanged,
            false,
            &mut Reach::default(),
        )
    }

    #[test]
    fn one_wal_header_change_forces_no_snapshot() {
        generation_changed_after(|forcings| forcings.see_wal(Some((2, 7)), true)).unwrap_err();
    }

    #[test]
    fn two_wal_header_changes_around_a_tick_that_read_the_wal_force_no_snapshot() {
        generation_changed_after(|forcings| {
            forcings.see_wal(Some((2, 7)), true);
            forcings.tick_begins();
            forcings.committed_read();
            forcings.see_wal_after_tick(Some((2, 7)), true, true);
            forcings.see_wal(Some((9, 3)), true);
        })
        .unwrap_err();
    }

    #[test]
    fn two_wal_header_changes_around_a_tick_that_read_nothing_force_a_snapshot() {
        generation_changed_after(|forcings| {
            forcings.see_wal(Some((2, 7)), true);
            forcings.tick_begins();
            forcings.see_wal_after_tick(Some((2, 7)), true, false);
            forcings.see_wal(Some((9, 3)), true);
        })
        .unwrap();
    }

    /// The engine's own checkpoint restarts the WAL, a tick only uploads, and the application
    /// restarts it once: one change the engine did not make, which it must follow.
    #[test]
    fn a_wal_header_change_the_engine_made_is_not_counted() {
        generation_changed_after(|forcings| {
            forcings.see_wal_after_tick(Some((2, 7)), true, true);
            forcings.tick_begins();
            forcings.see_wal_after_tick(Some((2, 7)), true, false);
            forcings.see_wal(Some((3, 5)), true);
        })
        .unwrap_err();
    }

    #[test]
    fn a_second_wal_header_change_before_the_wal_is_read_is_noted() {
        let twice = |forcings: &Forcings| forcings.window.contains(&Forcing::WalChangedTwice);
        let mut forcings = Forcings::new();
        forcings.window.clear();
        forcings.note_wal(Some((1, 2)), Some((2, 7)));
        assert!(!twice(&forcings));
        // A tick that read the WAL between the two changes followed the first.
        forcings.tick_begins();
        forcings.committed_read();
        forcings.note_wal(Some((2, 7)), Some((9, 3)));
        assert!(!twice(&forcings));
        forcings.note_wal(Some((9, 3)), Some((4, 4)));
        assert!(twice(&forcings));
        // A restart inside a tick, then seen by the look after it, is one change; a second
        // before the next read is the second. The application made it, so it counts though the
        // engine's last read met it: a checkpoint can read past a restart it does not follow.
        forcings.window.clear();
        forcings.tick_begins();
        forcings.committed_read();
        forcings.note_restart_in_tick();
        forcings.see_wal_after_tick(Some((5, 1)), true, true);
        assert!(!twice(&forcings));
        forcings.see_wal(Some((8, 8)), true);
        assert!(twice(&forcings));
    }
}
