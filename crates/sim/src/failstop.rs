//! The fail-stop judge: no false trip, over every run.
//!
//! It shares nothing with the engine's clock (`lsr_core::Lag`). Its truth is the simulator's:
//! when the app committed, and whether a restore of the raw replica's `Latest` is the model's
//! newest image. From those it keeps the time of the first commit since the replica last held
//! everything (on the engine's clock the earliest stamp among them, or the earliest reading of
//! the clock at a tick since then: after a step back the engine can date frames by a sighting
//! earlier than any commit's stamp), which is never later than the oldest commit truly off the replica: the age it
//! measures is an upper bound, so the judge can only be lenient, never raise a false alarm.
//! That leniency is the price of judging every run; the named scenarios
//! (`crates/sim/tests/sim/failstop.rs`) judge the other direction (P2, a missed trip; P3,
//! clearing; P5, a crash loop) where the run's truth is exact.
//!
//! Age is measured two ways and the larger is taken: on the clock the engine reads (a forward
//! step counts as time passing, which the engine cannot tell from a long pause), and on the
//! simulator's own time with every step taken out (a step back does not make a commit younger).
//! The clock the engine reads is its own time, not the wall clock: after a step back it holds
//! and then runs at half the wall's rate until the wall catches up (`lsr_core`'s engine clock),
//! so it can stand past the bound while the wall clock is still under it. The judge reads it as
//! the latest it can be ([`TickSeen::engine_at`]: the wall clock, or after a step back the time
//! held plus half the step). While the slew lasts that is lenient by up to the whole step: half
//! from the lead it allows, half from dating the clock's start on the wall clock, where the
//! engine's own dates may stand up to the lead later.
//!
//! A trip it accepted stands on the later ticks while its clock's start has not moved later and the
//! replica still lacks commits: the engine clears a trip when the start moves on, never when the
//! age falls under the bound (`lsr_core::failstop`, Clearing), so a clock stepped back that
//! leaves the age short of the bound is the same trip, not an early one. The same holds while
//! the engine's own clock still runs, though the replica holds every commit the simulator knows:
//! an accepted trip over frames the engine never read lasts until the engine lets go of them.
//!
//! What may trip, and what the judge asks of each:
//! - a stop: the run already judges every stop against what it expects;
//! - unreplicated too long: the age is at least the bound, and some attempt failed at or after
//!   the bound's instant (a store or staging fault fired, or the engine reported a retry or a
//!   degraded data-path task on that tick);
//! - refused at boot: a store refusal fired in this life, and this life has not booted.
//!
//! Five exemptions, each excused and counted on its own ([`Excused`]), so a generator change that
//! makes any of them common shows.
//!
//! **Committed WAL frames the engine never read.** The engine is judged on
//! what it can know (`docs/decisions.md` D81, amended). When the WAL holds committed frames, no
//! staged file waits for the replica (so the lag can only be those frames), and the engine has
//! read the WAL successfully at no point after the clock's start (no tick that booted, synced,
//! took a snapshot or checkpointed), it cannot tell whether those frames hold commits the
//! replica lacks, and an age trip is correct even if the simulator knows the
//! replica holds every commit (a vacuum that rewrote identical pages, say).
//!
//! **Reads of the replica that lie.** While `Hold::LyingReads` holds, every read the engine
//! makes of the replica returns a flipped byte, so it cannot confirm that its newest upload
//! landed: it dates that file from its stamp, and an age trip over a replica the simulator knows
//! is whole is correct while the lie lasts. Only an age trip. After the hold the belief stands
//! until the engine confirms what the replica held on the lie's last tick, not until reads are
//! honest: ticks that only retry or fail teach it nothing (`docs/decisions/D365.md`). So an age
//! trip dated no later than that tick is excused, and counted on its own, until then.
//!
//! **A staged file an earlier life left that the boot cannot place.** A restart forgets which
//! pending staged files hold no commit. The boot finds one again by comparing it with the staged
//! file before it, or, with none, by its WAL span ending where the replica's newest level-0
//! file's ends; a snapshot over a restarted WAL ends in another generation and stays counted
//! (`docs/decisions/D282.md`). Only an age trip dated at that file's header stamp, only while the
//! simulator knows the replica holds every commit, only for the first pending file, when this
//! life found it in staging at its start, no staged file stands before it, and its WAL salts are
//! not those of the replica's file at the replica's newest transaction (or there is none).
//!
//! **A snapshot taken for a rewind of the local database.** After a power loss took synced WAL
//! frames, the boot owes a snapshot (`LocalRewound`) and empties the page checksum table first:
//! the database may lack pages the table holds. With nothing to compare the snapshot's pages
//! with, the engine counts it as a commit dated by its stamp, though it may hold exactly what the
//! replica holds (the lost frames changed nothing) (`docs/decisions/D366.md`). Only an age trip
//! dated at that snapshot's header stamp, and only until the engine confirms the snapshot's
//! transaction on the replica.
//!
//! **An earlier life's bump frame met at boot.** A new process cannot tell the frame an earlier
//! process's own PASSIVE wrote (`bump_seq`) from a commit without staging it, so it dates the
//! frame from its first look, or from the stamp of the staged file that holds it, and trips when
//! the frame stays off the replica past the bound. The owner accepted that cost
//! (`docs/decisions/D462.md`, D483). Only an age trip dated no earlier than the tick that wrote
//! the oldest such frame no replica file holds yet (a file holding the frame's commit or a later
//! one holds the frame) and no later than this life's boot, and only while every commit the judge
//! knows off the replica is younger than the bound: one at or over it is judged as ever.

use std::time::Duration;

use lsr_core::{Task, Trip};
use lsr_ltx::Timestamp;

use crate::model::CommitId;
use crate::oracle::Violation;

/// The simulator's view of what is off the replica.
#[derive(Clone, Debug, Default)]
pub struct FailStopJudge {
    /// The run's first instant, on both clocks: the earliest any commit can date from.
    first: Option<(Timestamp, i64)>,
    /// The first commit since the replica last held everything: on the engine's clock, and on
    /// the simulator's time with the clock's steps taken out.
    since: Option<(Timestamp, i64)>,
    /// The digest of every image the database held since then, the one before the first
    /// commit included. When the newest appears twice (a commit that changed nothing, a vacuum
    /// at the same size), a restore that shows it cannot tell which commit the replica holds.
    images: Vec<lsr_history::Digest>,
    /// The latest tick on which an attempt failed, on both clocks.
    failed: Option<(Timestamp, i64)>,
    /// A store refusal fired since the last start.
    refused: bool,
    /// When the latest tick that read the WAL successfully began, on the engine's clock: its reads
    /// came before its look at the WAL's end, wherever the clock stood by then.
    wal_read: Option<Timestamp>,
    /// Age trips excused, by exemption.
    excused: Excused,
    /// How many ticks have passed since the replica was last seen whole: an accepted trip may
    /// take [`CLEAR_TICKS`] to clear after the catch-up (the engine learns of it at its next sync).
    cleared: Option<u32>,
    /// The clock's start of the last tick's age trip, when the judge accepted it. The engine
    /// holds a trip until its clock's start moves on, whatever the age does meanwhile, so the
    /// same trip over the same commits is accepted on the later ticks too.
    accepted: Option<Timestamp>,
    /// The start of the engine's own clock as of the last tick, while it runs. A trip accepted
    /// for frames the engine never read stands until the engine itself lets go of them, which
    /// it cannot do while it still dates them, whatever the replica holds (the engine cannot
    /// tell a vacuum that rewrote identical pages from a lost commit).
    engine_since: Option<Timestamp>,
    /// Whether the last tick ran while every read of the replica lied.
    lied_last: bool,
    /// The replica's newest transaction as the last tick under lying reads saw it, when the
    /// engine had not confirmed it, and that tick's time; kept until the engine confirms it. A
    /// boot under the lie finds the replica's newest file unreadable and takes the staged copy
    /// as not uploaded, dated by its stamp: that belief stands until an honest upload step
    /// confirms the file, not until the hold ends, and honest ticks that only retry, wait or
    /// fail teach the engine nothing.
    lie_hid: Option<(u64, Timestamp)>,
    /// The header stamp of a pending staged file an earlier life left that the boot cannot
    /// place against the replica (`Self::unplaced`).
    unplaced: Option<Timestamp>,
    /// An upload's answer could not be believed and no clean upload has landed since: the
    /// replica may hold what the engine cannot know it holds, so a restore that finds
    /// everything there does not count as caught up.
    doubt: bool,
    /// Where the engine stands with a snapshot owed for a rewind of the local database.
    rewind: Rewind,
    /// The newest commit the engine made itself, as last seen.
    engine_seen: Option<CommitId>,
    /// This life's bump frames the replica may still lack. A frame leaves once a replica file
    /// holds it, which bounds the list by the frames an outage keeps off the replica.
    bumped: Vec<Bump>,
    /// The bump frames earlier lives wrote that may still be off the replica: the frames a boot
    /// may meet and cannot place. The engine dates such a trip from the oldest one it meets.
    earlier_bumps: Vec<Bump>,
    /// When this life's boot tick ended its reads.
    booted_at: Option<Timestamp>,
}

/// A snapshot owed for a rewind of the local database (`LocalRewound`), as far as the judge
/// follows it: owed, then staged and not yet confirmed on the replica.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Rewind {
    /// None owed or waiting.
    #[default]
    None,
    /// The engine owes it.
    Owed,
    /// Staged as `txid`, stamped `stamp`; the engine has not confirmed `txid`.
    Staged { txid: u64, stamp: Timestamp },
}

/// A bump frame the engine wrote itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Bump {
    /// When the tick that wrote it began.
    at: Timestamp,
    /// The model's commit for it: a replica file that holds it or a later commit holds the frame.
    commit: CommitId,
}

/// Ticks an accepted age trip may take to clear once the replica is whole again: the engine
/// learns of the catch-up at its next upload or sync (P3, clearing, allows the same slack).
pub const CLEAR_TICKS: u32 = 4;

/// What one tick showed the judge.
#[derive(Clone, Copy, Debug)]
pub struct TickSeen {
    /// When it began, on the engine's clock.
    pub began: Timestamp,
    /// When its reads ended, on the engine's clock: its start, and what it stalled inside.
    pub at: Timestamp,
    /// The same instant with every clock step taken out.
    pub true_at: i64,
    /// The latest the engine's own time can be at that instant: `at`, or after a clock step
    /// back, while the engine's time has not rejoined the wall clock, the time it held plus the
    /// slew's lead. The engine dates its age and its failures on this time, so the judge reads
    /// both on it; never earlier than `at`.
    pub engine_at: Timestamp,
    /// A store or staging fault fired in it.
    pub fault_fired: bool,
    /// The engine reported a retry, or a data-path task degraded.
    pub reported_failure: bool,
    /// A store refusal fired in it.
    pub refusal_fired: bool,
    /// The engine read the WAL successfully in it: it booted, synced, took a snapshot or
    /// checkpointed.
    pub read_wal: bool,
    /// Every read of the replica lied in it (`Hold::LyingReads`).
    pub reads_lying: bool,
}

/// Age trips the judge excused, by exemption.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Excused {
    /// On committed WAL frames the engine never read.
    pub unread_wal: u64,
    /// While every read of the replica lied.
    pub lying_reads: u64,
    /// On the clock's start lying reads left the engine, held since with no honest look.
    pub lie_hid: u64,
    /// On a pending staged file an earlier life left that the boot could not place.
    pub unplaced_file: u64,
    /// On a snapshot staged for a rewind of the local database, not yet confirmed.
    pub rewind_snapshot: u64,
    /// On an earlier life's bump frame that this life met at boot.
    pub earlier_bump: u64,
}

impl FailStopJudge {
    /// A judge for a run whose database already holds content at `start`, on no replica yet.
    #[must_use]
    pub fn starting(start: Timestamp, image: lsr_history::Digest) -> Self {
        let first = Some((start, start.unix_millis()));
        Self {
            first,
            since: first,
            images: vec![image],
            ..Self::default()
        }
    }

    /// The app committed at `at` (`true_at` with steps taken out), taking the database from the
    /// image `before` to `after`. One call per commit: a batch folded into one call hides the
    /// commits whose pages rewrite an image the replica already holds, which the replica still
    /// lacks as transactions.
    pub fn committed(
        &mut self,
        at: Timestamp,
        true_at: i64,
        before: lsr_history::Digest,
        after: lsr_history::Digest,
    ) {
        if self.since.is_none() {
            self.images.clear();
        }
        // The image the replica may hold stands in the list whatever cleared it last: a reset
        // by [`Self::replica_changed_outside`] keeps the clock running and leaves no image, and
        // a commit that rewrites it would then be the only entry, an image seen once.
        if self.images.is_empty() {
            self.images.push(before);
        }
        // The engine dates each commit by its own clock's stamp and takes the oldest, so after a
        // step back a later commit can date earlier than the first: the wall date is the least
        // of them, which only lengthens the age the judge measures. The stepless date never goes
        // back, so the first commit's stays.
        let (wall, true_since) = self.since.unwrap_or((at, true_at));
        self.since = Some((wall.min(at), true_since));
        self.images.push(after);
        debug_assert!(
            self.images.len() >= 2,
            "a commit leaves its before and after images"
        );
    }

    /// Something outside the engine changed the replica (a rollback, an operator's delete,
    /// another writer): commits the judge counted as replicated may be gone, and it cannot tell
    /// which, so it dates what is off the replica from the run's start until it next sees the
    /// replica hold everything. Lenient, never strict.
    pub fn replica_changed_outside(&mut self) {
        self.since = self.first.or(self.since);
    }

    /// A restore of the replica's `Latest` is the model's newest image, `newest`. Ignored while
    /// an upload's answer is in doubt, and while that image is not one commit's alone.
    ///
    /// Not while the engine has something owed (`owed`): a snapshot for a finding of commits
    /// ([`finds_commits`]), or a staged file the replica lacks. The replica's image can equal
    /// the database's while the engine cannot tell whether those hold commits (a power loss took
    /// the commits of a staged file out of the database, so both images lack them), and its
    /// clock rightly runs until they land. An equal image does not say the engine owes nothing.
    pub fn caught_up(&mut self, newest: lsr_history::Digest, owed: bool) {
        let alone = self.images.iter().filter(|image| **image == newest).count() <= 1;
        if !self.doubt && alone && !owed {
            self.since = None;
            self.images.clear();
            self.cleared = Some(0);
        }
    }

    /// After a tick: whether an upload answer in it could not be believed, and whether the
    /// engine took an upload as landed. Only the engine's own believed upload ends a doubt: a
    /// file another writer puts tells the engine nothing.
    pub const fn put(&mut self, doubtful: bool, believed: bool) {
        if doubtful {
            self.doubt = true;
        } else if believed {
            self.doubt = false;
        }
    }

    /// Whether anything may be off the replica.
    #[must_use]
    pub const fn behind(&self) -> bool {
        self.since.is_some()
    }

    /// A process start: refusals seen before it are the last life's.
    pub fn started(&mut self) {
        self.refused = false;
        self.earlier_bumps.append(&mut self.bumped);
        self.booted_at = None;
    }

    /// After a tick that began at `began`: the newest commit the engine made itself (`engine`,
    /// the model's), and when the reads of the tick that booted this life ended, if it did.
    pub fn bumps_and_boot(
        &mut self,
        engine: Option<CommitId>,
        began: Timestamp,
        booted: Option<Timestamp>,
    ) {
        if engine != self.engine_seen {
            self.engine_seen = engine;
            self.bumped
                .extend(engine.map(|commit| Bump { at: began, commit }));
        }
        self.booted_at = self.booted_at.or(booted);
    }

    /// Whether a bump frame, of this life or an earlier one, may still be off the replica: the
    /// runner then reads the replica's newest commit for [`Self::replica_holds`].
    #[must_use]
    pub fn awaits_bump(&self) -> bool {
        !self.bumped.is_empty() || !self.earlier_bumps.is_empty()
    }

    /// The newest commit a replica file holds (`newest`, the model's): each bump frame whose
    /// commit it is or precedes is on the replica, and there is nothing to excuse on it.
    pub fn replica_holds(&mut self, newest: Option<CommitId>) {
        let off = |bump: &Bump| newest.is_none_or(|newest| newest < bump.commit);
        self.earlier_bumps.retain(off);
        self.bumped.retain(off);
    }

    /// After a power loss, which may take the earlier lives' bump frames out of the WAL: keeps
    /// only those the newest staged file that survived it holds (`staged`, its commit), so the
    /// excuse never opens at a frame the new process cannot meet.
    pub fn power_lost(&mut self, staged: Option<CommitId>) {
        // The restart before it moved this life's frames to the earlier ones.
        debug_assert!(self.bumped.is_empty());
        self.earlier_bumps
            .retain(|bump| staged.is_some_and(|staged| staged >= bump.commit));
    }

    /// Whether `trip` is an age trip dated by an earlier life's bump frame that this life met at
    /// boot, with every commit the judge knows off the replica younger than the bound: dated no
    /// earlier than the tick that wrote the oldest such frame and no later than the boot. The
    /// least tick time, not the first pushed, since the clock may step back.
    fn dated_by_earlier_bump(&self, trip: Option<Trip>, tick: TickSeen, bound: Duration) -> bool {
        let Some(Trip::UnreplicatedTooLong { since }) = trip else {
            return false;
        };
        let oldest = self.earlier_bumps.iter().map(|bump| bump.at).min();
        let (Some(oldest), Some(booted)) = (oldest, self.booted_at) else {
            return false;
        };
        oldest <= since && since <= booted && self.age(tick).is_none_or(|age| age < bound)
    }

    /// Takes in what a tick showed.
    pub fn saw(&mut self, tick: TickSeen) {
        self.lied_last = tick.reads_lying;
        self.cleared = self.cleared.map(|ticks| ticks.saturating_add(1));
        if tick.fault_fired || tick.reported_failure {
            self.failed = Some((tick.engine_at, tick.true_at));
        }
        self.refused |= tick.refusal_fired;
        // The engine dates WAL frames by the observation that first saw them, and after a clock
        // step back that reading is earlier than every later commit's stamp: the wall date is
        // also the least reading of the clock since the first commit.
        if let Some((wall, true_since)) = self.since {
            self.since = Some((wall.min(tick.at), true_since));
        }
        if tick.read_wal {
            self.wal_read = Some(tick.began);
        }
    }

    /// How many age trips were excused, by exemption.
    #[must_use]
    pub const fn excused(&self) -> Excused {
        self.excused
    }

    /// Whether `trip` is an age trip the engine could not have avoided: the WAL holds committed
    /// frames and nothing staged waits for the replica (`unstaged_only`), and the engine has
    /// read the WAL at no point after its clock began.
    fn unread_wal(&self, trip: Option<Trip>, unstaged_only: bool) -> bool {
        let Some(Trip::UnreplicatedTooLong { since }) = trip else {
            return false;
        };
        // A read in the tick that first saw the frames came before the sighting: the engine
        // reads during the tick and looks at the WAL's end after it.
        unstaged_only && self.wal_read.is_none_or(|read| read <= since)
    }

    /// Tells the judge the header stamp of the first pending staged file, when an earlier life
    /// left it with no staged file before it and its WAL span in another generation than the
    /// replica's newest level-0 file's (or that file is gone): the boot has nothing to compare
    /// it with and counts it as a commit (`lsr_core`'s `Seeded::place`).
    pub const fn unplaced(&mut self, stamp: Option<Timestamp>) {
        self.unplaced = stamp;
    }

    /// Whether `trip` is an age trip dated by the unplaced staged file, while the judge knows the
    /// replica holds every commit.
    fn unplaced_file(&self, trip: Option<Trip>) -> bool {
        let Some(Trip::UnreplicatedTooLong { since }) = trip else {
            return false;
        };
        self.since.is_none() && self.unplaced == Some(since)
    }

    /// The age of the first unreplicated commit at `tick`: the larger of the two clocks.
    fn age(&self, tick: TickSeen) -> Option<Duration> {
        let (wall, true_since) = self.since?;
        let on_wall = tick.engine_at.saturating_duration_since(wall);
        let elapsed = u64::try_from(tick.true_at.saturating_sub(true_since)).unwrap_or(0);
        Some(on_wall.max(Duration::from_millis(elapsed)))
    }

    /// Judges the engine's trip after `tick`, for a life that has (`booted`) or has not booted.
    /// `unstaged_only`: the WAL holds committed frames and no staged file waits for the replica.
    ///
    /// # Errors
    /// [`Violation::FalseTrip`] when nothing the simulator knows explains it.
    pub fn judge(
        &mut self,
        trip: Option<Trip>,
        tick: TickSeen,
        bound: Duration,
        booted: bool,
        unstaged_only: bool,
    ) -> Result<(), Violation> {
        let lingering = self.accepted.is_some()
            && self.since.is_none()
            && self.cleared.is_some_and(|ticks| ticks <= CLEAR_TICKS);
        let age_trip = matches!(trip, Some(Trip::UnreplicatedTooLong { .. }));
        let held = self.holds_accepted_trip(trip);
        let judged = if age_trip && (lingering || held) {
            Ok(())
        } else {
            match self.judge_now(trip, tick, bound, booted) {
                Err(_) if self.unread_wal(trip, unstaged_only) => {
                    self.excused.unread_wal = self.excused.unread_wal.saturating_add(1);
                    Ok(())
                }
                Err(_) if age_trip && tick.reads_lying => {
                    self.excused.lying_reads = self.excused.lying_reads.saturating_add(1);
                    Ok(())
                }
                Err(_) if self.dated_by_lying_reads(trip) => {
                    self.excused.lie_hid = self.excused.lie_hid.saturating_add(1);
                    Ok(())
                }
                Err(_) if self.unplaced_file(trip) => {
                    self.excused.unplaced_file = self.excused.unplaced_file.saturating_add(1);
                    Ok(())
                }
                Err(_) if self.dated_by_rewind_snapshot(trip) => {
                    self.excused.rewind_snapshot = self.excused.rewind_snapshot.saturating_add(1);
                    Ok(())
                }
                Err(_) if self.dated_by_earlier_bump(trip, tick, bound) => {
                    self.excused.earlier_bump = self.excused.earlier_bump.saturating_add(1);
                    Ok(())
                }
                verdict => verdict,
            }
        };
        self.accepted = match trip {
            Some(Trip::UnreplicatedTooLong { since }) if judged.is_ok() => Some(since),
            _ => None,
        };
        judged
    }

    /// Whether `trip` is an age trip that files the lie hid from the engine can explain
    /// (`Self::lie_hid`): the engine has not yet confirmed what the replica held when the lie
    /// last held, and the clock's start is no later than that, so a staged file it still counts
    /// as not uploaded can date it.
    fn dated_by_lying_reads(&self, trip: Option<Trip>) -> bool {
        matches!(
            (trip, self.lie_hid),
            (Some(Trip::UnreplicatedTooLong { since }), Some((_, lied))) if since <= lied
        )
    }

    /// After a tick: whether the engine owes a snapshot for a rewind of the local database
    /// (`owed`), the newest staged file's transaction and header stamp (`newest_staged`, asked
    /// only on the tick the owed snapshot stops being owed: that tick staged it), and the newest
    /// transaction the engine has confirmed on the replica.
    pub fn rewind(
        &mut self,
        owed: bool,
        newest_staged: impl FnOnce() -> Option<(u64, Timestamp)>,
        confirmed: Option<u64>,
    ) {
        self.rewind = if owed {
            Rewind::Owed
        } else {
            match self.rewind {
                Rewind::Owed => newest_staged()
                    .map_or(Rewind::None, |(txid, stamp)| Rewind::Staged { txid, stamp }),
                Rewind::Staged { txid, .. } if confirmed >= Some(txid) => Rewind::None,
                kept @ (Rewind::None | Rewind::Staged { .. }) => kept,
            }
        };
    }

    /// Whether `trip` is an age trip dated at the stamp of a snapshot staged for a rewind of the
    /// local database that the engine has not yet confirmed (`Self::rewind`).
    fn dated_by_rewind_snapshot(&self, trip: Option<Trip>) -> bool {
        matches!(
            (trip, self.rewind),
            (Some(Trip::UnreplicatedTooLong { since }), Rewind::Staged { stamp, .. }) if since == stamp
        )
    }

    /// Whether `trip` is the age trip the judge accepted on the last tick, still over commits
    /// that are off the replica: its clock's start has not moved later, which is what clears a
    /// trip in the engine (`lsr_core::failstop`, Clearing), so a clock stepped back that leaves
    /// the age under the bound does not make it a new, early trip.
    fn holds_accepted_trip(&self, trip: Option<Trip>) -> bool {
        let (Some(Trip::UnreplicatedTooLong { since }), Some(accepted)) = (trip, self.accepted)
        else {
            return false;
        };
        (self.since.is_some() || self.engine_since.is_some()) && since <= accepted
    }

    /// Tells the judge where the engine's own clock starts after a tick, when it runs.
    pub const fn engine_clock(&mut self, since: Option<Timestamp>) {
        self.engine_since = since;
    }

    /// After a tick at `at`: the replica's newest transaction (`replica`, read only on a tick
    /// whose reads lied) and the newest the engine has confirmed (`confirmed`).
    pub fn confirmed(&mut self, replica: Option<u64>, confirmed: Option<u64>, at: Timestamp) {
        let hid = if self.lied_last {
            replica.map(|newest| (newest, at))
        } else {
            self.lie_hid
        };
        self.lie_hid = hid.filter(|(newest, _)| confirmed < Some(*newest));
    }

    fn judge_now(
        &self,
        trip: Option<Trip>,
        tick: TickSeen,
        bound: Duration,
        booted: bool,
    ) -> Result<(), Violation> {
        let wrong = |detail: String| {
            Err(Violation::FalseTrip {
                trip: format!("{trip:?}"),
                detail,
            })
        };
        match trip {
            None | Some(Trip::Stopped(_)) => Ok(()),
            Some(Trip::RefusedAtStart(_)) if booted => {
                wrong("this life already listed the replica".to_owned())
            }
            Some(Trip::RefusedAtStart(_)) if !self.refused => {
                wrong("no store refusal fired in this life".to_owned())
            }
            Some(Trip::RefusedAtStart(_)) => Ok(()),
            Some(Trip::UnreplicatedTooLong { .. }) => {
                let Some(age) = self.age(tick) else {
                    return wrong("the replica holds every commit".to_owned());
                };
                if age < bound {
                    return wrong(format!("the oldest commit off the replica is {age:?} old"));
                }
                // On either clock: a failure at or after the bound's instant on that clock.
                let after = match (self.since, self.failed) {
                    (Some((wall, true_since)), Some((failed, true_failed))) => {
                        failed >= wall.saturating_add(bound)
                            || true_failed
                                >= true_since.saturating_add(
                                    i64::try_from(bound.as_millis()).unwrap_or(i64::MAX),
                                )
                    }
                    (None | Some(_), None) | (None, Some(_)) => false,
                };
                if after {
                    Ok(())
                } else {
                    wrong("no attempt failed at or after the bound's instant".to_owned())
                }
            }
        }
    }
}

/// Whether a snapshot the engine owes for `cause` is for a finding of commits the staged files
/// lack (the database's first copy, a replica ahead or behind, a rewind, staged files deleted), as
/// against a doubt about continuity alone, which says nothing about commits.
#[must_use]
pub const fn finds_commits(cause: lsr_core::SnapshotCause) -> bool {
    use lsr_core::SnapshotCause as C;
    match cause {
        C::FirstSync
        | C::BehindRemote { .. }
        | C::LocalRewound { .. }
        | C::StagedUnverified { .. }
        | C::AheadOfReplica { .. } => true,
        C::OperatorRequested
        | C::GenerationChanged
        | C::WalMissing
        | C::PrevFrameMismatch
        | C::LastPageMismatch
        | C::NewestStagedFileUnreadable => false,
    }
}

/// Whether a degraded task's failure can keep a commit off the replica.
#[must_use]
pub const fn data_path(task: Task) -> bool {
    match task {
        Task::Sync | Task::Upload => true,
        Task::Checkpoint | Task::Prune | Task::Maintenance => false,
    }
}

/// How often a store's scheduled faults have fired: in all, as a refusal, and as an answer that
/// cannot be believed (the object published and the commit reported failed or wrong).
#[must_use]
pub fn fired(handle: &crate::store::FaultHandle) -> Fired {
    handle
        .hits()
        .iter()
        .fold(Fired::default(), |was, (_, shape, hits)| {
            let hits = u64::from(*hits);
            let (denied, doubtful) = match shape {
                crate::store::FaultShape::Error(err)
                | crate::store::FaultShape::Rate { err, .. } => {
                    (matches!(err, lsr_core::StoreError::Denied { .. }), false)
                }
                // A timeout says nothing of whether the request landed.
                crate::store::FaultShape::Hang | crate::store::FaultShape::HangEvery => {
                    (false, false)
                }
                crate::store::FaultShape::ErrorAfterPublish(_)
                | crate::store::FaultShape::HangAfterPublish
                | crate::store::FaultShape::SizeMismatch
                | crate::store::FaultShape::ChecksumMismatch
                | crate::store::FaultShape::CorruptPublish => (false, true),
                // The sweep is best effort: its refusal never trips.
                crate::store::FaultShape::FlipByteOnRead { .. }
                | crate::store::FaultShape::Scratch(_) => (false, false),
            };
            let only = |yes: bool| if yes { hits } else { 0 };
            Fired {
                all: was.all.saturating_add(hits),
                refused: was.refused.saturating_add(only(denied)),
                doubtful: was.doubtful.saturating_add(only(doubtful)),
            }
        })
}

/// Fault fires, counted by [`fired`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fired {
    /// Every fire.
    pub all: u64,
    /// Fires that were a store refusal.
    pub refused: u64,
    /// Fires whose commit published the object and answered failed or wrong.
    pub doubtful: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUND: Duration = Duration::from_secs(600);

    fn ts(millis: i64) -> Timestamp {
        Timestamp::from_unix_millis(millis)
    }

    fn tick(at: i64, read_wal: bool) -> TickSeen {
        TickSeen {
            began: ts(at),
            at: ts(at),
            true_at: at,
            engine_at: ts(at),
            fault_fired: true,
            reported_failure: true,
            refusal_fired: false,
            read_wal,
            reads_lying: false,
        }
    }

    /// A commit made after the clock stepped back dates earlier than the first one, and the engine
    /// dates its lag by the oldest stamp: a failure a bound after that stamp, with more clock
    /// steps forward since, is a true trip on the engine's clock.
    #[test]
    fn a_commit_dated_earlier_by_a_clock_step_back_starts_the_engine_clock() {
        let mut judge = caught_up();
        let image = lsr_history::Digest::genesis();
        judge.committed(ts(100_000), 100_000, image, image);
        judge.committed(ts(40_000), 101_000, image, image);
        let failing = TickSeen {
            at: ts(640_000),
            true_at: 300_000,
            ..tick(640_000, true)
        };
        judge.saw(failing);
        judge
            .judge(age_trip(40_000), failing, BOUND, true, false)
            .unwrap();
    }

    /// The engine dates WAL frames by the observation that first saw them. After a clock step
    /// back that reading is earlier than the stamp of the next commit, so a trip a bound after
    /// the sighting is a true one, though it is under the bound from every commit's stamp.
    #[test]
    fn frames_seen_after_a_clock_step_back_date_from_the_sighting() {
        let mut judge = caught_up();
        let image = lsr_history::Digest::genesis();
        judge.committed(ts(100_000), 100_000, image, image);
        judge.saw(tick(40_000, true));
        judge.committed(ts(40_100), 100_200, image, image);
        let failing = TickSeen {
            at: ts(640_000),
            true_at: 650_000,
            ..tick(640_000, true)
        };
        judge.saw(failing);
        judge
            .judge(age_trip(40_000), failing, BOUND, true, false)
            .unwrap();
        // With no reading of the clock before the later commit, nothing dates from 40 s.
        let mut unseen = caught_up();
        unseen.committed(ts(100_000), 100_000, image, image);
        unseen.committed(ts(40_100), 100_200, image, image);
        unseen.saw(failing);
        let early = unseen.judge(age_trip(40_000), failing, BOUND, true, false);
        assert!(
            matches!(early, Err(Violation::FalseTrip { .. })),
            "{early:?}"
        );
    }

    /// After a clock step back the engine's own time holds and slews, so it can pass the bound
    /// while the wall clock is still under it: the age and the failure are read on the engine's
    /// time, and a trip reached there is on time; the same tick read on the wall alone is early.
    #[test]
    fn age_and_failures_are_read_on_the_engine_time_after_a_step_back() {
        let held = TickSeen {
            engine_at: ts(610_000),
            true_at: 300_000,
            ..tick(580_000, true)
        };
        let mut judge = FailStopJudge::starting(ts(0), lsr_history::Digest::genesis());
        judge.saw(held);
        judge.judge(age_trip(0), held, BOUND, true, false).unwrap();
        let wall_only = TickSeen {
            engine_at: ts(580_000),
            ..held
        };
        let mut judge = FailStopJudge::starting(ts(0), lsr_history::Digest::genesis());
        judge.saw(wall_only);
        let early = judge.judge(age_trip(0), wall_only, BOUND, true, false);
        assert!(
            matches!(early, Err(Violation::FalseTrip { .. })),
            "{early:?}"
        );
    }

    /// A trip the judge accepted stands while the commits it tripped on are off the replica,
    /// though a clock stepped back leaves the age under the bound; a trip that was never
    /// accepted, or one whose clock's start moved later, is judged afresh.
    #[test]
    fn an_accepted_trip_stands_after_a_step_back_but_a_new_one_is_judged() {
        let mut judge = FailStopJudge::starting(ts(0), lsr_history::Digest::genesis());
        judge.saw(tick(700_000, true));
        judge
            .judge(age_trip(0), tick(700_000, true), BOUND, true, false)
            .unwrap();
        let stepped_back = TickSeen {
            at: ts(500_000),
            true_at: 100_000,
            ..tick(500_000, true)
        };
        judge
            .judge(age_trip(0), stepped_back, BOUND, true, false)
            .unwrap();
        let moved_on = judge.judge(age_trip(50_000), stepped_back, BOUND, true, false);
        assert!(
            matches!(moved_on, Err(Violation::FalseTrip { .. })),
            "{moved_on:?}"
        );
        let mut fresh = FailStopJudge::starting(ts(0), lsr_history::Digest::genesis());
        let never_accepted = fresh.judge(age_trip(0), stepped_back, BOUND, true, false);
        assert!(
            matches!(never_accepted, Err(Violation::FalseTrip { .. })),
            "{never_accepted:?}"
        );
    }

    /// A trip accepted for frames the engine never read stands after the replica holds every
    /// commit the simulator knows, while the engine's own clock still runs; once it stops, a
    /// trip is judged afresh.
    #[test]
    fn an_accepted_trip_stands_while_the_engine_still_dates_the_frames() {
        let mut judge = FailStopJudge::starting(ts(0), lsr_history::Digest::genesis());
        judge.saw(tick(700_000, true));
        judge
            .judge(age_trip(0), tick(700_000, true), BOUND, true, true)
            .unwrap();
        judge.caught_up(lsr_history::Digest::genesis(), false);
        for _ in 0..=CLEAR_TICKS {
            judge.saw(tick(700_000, false));
            judge.engine_clock(Some(ts(0)));
            judge
                .judge(age_trip(0), tick(700_000, false), BOUND, true, false)
                .unwrap();
        }
        judge.saw(tick(700_000, false));
        judge.engine_clock(None);
        let later = judge.judge(age_trip(0), tick(700_000, false), BOUND, true, false);
        assert!(
            matches!(later, Err(Violation::FalseTrip { .. })),
            "{later:?}"
        );
    }

    /// A judge that has seen the replica hold every commit: any age trip is false to it.
    fn caught_up() -> FailStopJudge {
        let image = lsr_history::Digest::genesis();
        let mut judge = FailStopJudge::starting(ts(0), image);
        judge.caught_up(image, false);
        judge
    }

    fn age_trip(since: i64) -> Option<Trip> {
        Some(Trip::UnreplicatedTooLong { since: ts(since) })
    }

    /// Commits that rewrite the very image the replica holds still lack on the replica, and the
    /// engine counts their frames: an equal restored image after a reset of the judge's list does
    /// not say the replica holds them.
    #[test]
    fn commits_that_rewrite_the_replicas_image_keep_the_judge_behind() {
        let image = lsr_history::Digest::genesis();
        let mut judge = caught_up();
        judge.replica_changed_outside();
        judge.committed(ts(4_000), 4_000, image, image);
        judge.caught_up(image, false);
        assert!(judge.behind());
    }

    /// The counterpart: after a reset by an outside change, a commit that does change the image
    /// is still judged caught up when the replica shows that image, so a clock the engine keeps
    /// running is a false trip.
    #[test]
    fn a_commit_that_changes_the_image_clears_the_judge_once_the_replica_shows_it() {
        let before = lsr_history::Digest::genesis();
        let after = lsr_history::Digest::link(1, &before, b"changed");
        let mut judge = caught_up();
        judge.replica_changed_outside();
        judge.committed(ts(4_000), 4_000, before, after);
        assert!(judge.behind());
        judge.caught_up(after, false);
        assert!(!judge.behind());
    }

    /// An equal image does not clear the judge while a snapshot for a finding of commits is owed.
    #[test]
    fn an_equal_image_clears_nothing_while_a_snapshot_is_owed_for_commits() {
        let image = lsr_history::Digest::genesis();
        let mut owed = FailStopJudge::starting(ts(0), image);
        owed.caught_up(image, true);
        assert!(owed.behind(), "a snapshot owed holds the judge behind");
        let mut free = FailStopJudge::starting(ts(0), image);
        free.caught_up(image, false);
        assert!(!free.behind());
        assert!(finds_commits(lsr_core::SnapshotCause::FirstSync));
        assert!(!finds_commits(lsr_core::SnapshotCause::WalMissing));
    }

    /// Committed frames the engine never read, with nothing staged waiting: excused, counted.
    #[test]
    fn a_trip_on_frames_never_read_is_excused_and_counted() {
        let mut judge = caught_up();
        judge.saw(tick(1_000, false));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, true)
            .unwrap();
        assert_eq!(judge.excused().unread_wal, 1);
    }

    /// The clock moves inside a tick: a tick that began before the frames were first seen read
    /// the WAL before it saw them, though its reads ended after. A later tick's read saw them.
    #[test]
    fn a_read_dates_from_the_start_of_the_tick_that_saw_the_frames() {
        let mut judge = caught_up();
        judge.saw(TickSeen {
            began: ts(900),
            ..tick(1_100, true)
        });
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, true)
            .unwrap();
        assert_eq!(judge.excused().unread_wal, 1);
        let mut later = caught_up();
        later.saw(TickSeen {
            began: ts(1_200),
            ..tick(1_300, true)
        });
        let judged = later.judge(age_trip(1_000), tick(700_000, false), BOUND, true, true);
        assert!(
            matches!(judged, Err(Violation::FalseTrip { .. })),
            "{judged:?}"
        );
        assert_eq!(later.excused().unread_wal, 0);
    }

    /// A read in the tick that first saw the frames came before the sighting: still excused.
    #[test]
    fn a_read_in_the_sighting_tick_does_not_count() {
        let mut judge = caught_up();
        judge.saw(tick(1_000, true));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, true)
            .unwrap();
    }

    /// A read after the clock's start, or a staged file waiting for the replica: not excused.
    #[test]
    fn a_later_read_or_a_waiting_staged_file_is_not_excused() {
        let mut judge = caught_up();
        judge.saw(tick(2_000, true));
        let later = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, true);
        assert!(
            matches!(later, Err(Violation::FalseTrip { .. })),
            "{later:?}"
        );
        let mut judge = caught_up();
        let waiting = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(
            matches!(waiting, Err(Violation::FalseTrip { .. })),
            "{waiting:?}"
        );
        assert_eq!(judge.excused(), Excused::default());
    }

    /// An age trip after a boot that broke continuity is a false trip like any other: the boot
    /// no longer deletes staged files the WAL cannot vouch for, so its snapshot is no lag the
    /// engine cannot rule out.
    #[test]
    fn a_trip_after_a_boot_that_broke_continuity_is_not_excused() {
        let mut judge = caught_up();
        judge.saw(tick(1_000, true));
        let got = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(got, Err(Violation::FalseTrip { .. })), "{got:?}");
        assert_eq!(judge.excused(), Excused::default());
    }

    /// An age trip while every read of the replica lies, over a replica the judge knows is
    /// whole: excused and counted; the same trip with honest reads is a false trip.
    #[test]
    fn a_trip_while_reads_of_the_replica_lie_is_excused_and_counted() {
        let mut judge = caught_up();
        let lying = TickSeen {
            reads_lying: true,
            ..tick(700_000, false)
        };
        judge
            .judge(age_trip(1_000), lying, BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().lying_reads, 1);
        let mut judge = caught_up();
        assert!(
            judge
                .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
                .is_err()
        );
    }

    /// What a boot under lying reads could not confirm stands after the hold, on honest ticks
    /// that only retry or fail: an age trip dated no later than the lie's last tick is excused
    /// until the engine confirms the replica's newest transaction as of then. Once it has, or
    /// for a start after the lie, the trip is judged as usual.
    #[test]
    fn a_trip_on_a_file_lying_reads_hid_stands_until_the_engine_confirms_it() {
        let lied = |judge: &mut FailStopJudge| {
            judge.saw(TickSeen {
                reads_lying: true,
                ..tick(2_000, false)
            });
            judge.confirmed(Some(5), Some(4), ts(2_000));
        };
        let mut judge = caught_up();
        lied(&mut judge);
        for at in [3_000, 700_000] {
            judge.saw(tick(at, false));
            judge.confirmed(None, Some(4), ts(at));
        }
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().lie_hid, 1);

        let mut after = caught_up();
        lied(&mut after);
        after.saw(tick(3_000, false));
        after.confirmed(None, Some(4), ts(3_000));
        let later = after.judge(age_trip(2_500), tick(700_000, false), BOUND, true, false);
        assert!(
            matches!(later, Err(Violation::FalseTrip { .. })),
            "{later:?}"
        );

        let mut confirmed = caught_up();
        lied(&mut confirmed);
        confirmed.saw(tick(3_000, false));
        confirmed.confirmed(None, Some(5), ts(3_000));
        confirmed.saw(tick(700_000, false));
        confirmed.confirmed(None, Some(4), ts(700_000));
        let got = confirmed.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(got, Err(Violation::FalseTrip { .. })), "{got:?}");
        assert_eq!(confirmed.excused(), Excused::default());
    }

    /// A snapshot staged for a rewind of the local database is dated by its stamp until the engine
    /// confirms it: an age trip at that stamp is excused and counted. While the snapshot is only
    /// owed, at any other start, or once the engine has confirmed it, the trip is judged as usual.
    #[test]
    fn a_trip_on_a_snapshot_for_a_rewind_stands_until_the_engine_confirms_it() {
        let staged = || Some((7, ts(1_000)));
        let mut judge = caught_up();
        judge.rewind(true, || panic!("asked while owed"), Some(6));
        let owed = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(owed, Err(Violation::FalseTrip { .. })), "{owed:?}");
        judge.rewind(false, staged, Some(6));
        judge.rewind(false, || panic!("asked once staged"), Some(6));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().rewind_snapshot, 1);

        let mut other = caught_up();
        other.rewind(true, staged, Some(6));
        other.rewind(false, staged, Some(6));
        let later = other.judge(age_trip(2_000), tick(700_000, false), BOUND, true, false);
        assert!(
            matches!(later, Err(Violation::FalseTrip { .. })),
            "{later:?}"
        );

        let mut confirmed = caught_up();
        confirmed.rewind(true, staged, Some(6));
        confirmed.rewind(false, staged, Some(6));
        confirmed.rewind(false, staged, Some(7));
        let got = confirmed.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(got, Err(Violation::FalseTrip { .. })), "{got:?}");
        assert_eq!(confirmed.excused(), Excused::default());
    }

    /// An age trip dated by a pending staged file an earlier life left that the boot could not
    /// place, over a replica the judge knows is whole: excused and counted. Any other date, no
    /// such file, or commits the judge knows are off the replica: judged as usual.
    #[test]
    fn a_trip_on_an_unplaced_staged_file_is_excused_and_counted() {
        let mut judge = caught_up();
        judge.unplaced(Some(ts(1_000)));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().unplaced_file, 1);
        let mut judge = caught_up();
        judge.unplaced(Some(ts(1_000)));
        let other = judge.judge(age_trip(2_000), tick(700_000, false), BOUND, true, false);
        assert!(
            matches!(other, Err(Violation::FalseTrip { .. })),
            "{other:?}"
        );
        let mut judge = caught_up();
        let none = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(none, Err(Violation::FalseTrip { .. })), "{none:?}");
        let image = lsr_history::Digest::genesis();
        judge.committed(ts(5_000), 5_000, image, image);
        judge.unplaced(Some(ts(1_000)));
        let behind = judge.judge(age_trip(1_000), tick(500_000, false), BOUND, true, false);
        assert!(
            matches!(behind, Err(Violation::FalseTrip { .. })),
            "{behind:?}"
        );
        assert_eq!(judge.excused(), Excused::default());
    }

    /// The model's commit `n`.
    fn commit_id(n: u32) -> CommitId {
        CommitId::for_test(n)
    }

    /// A judge whose earlier life wrote a bump frame, commit 5, in the tick that began at 1 s,
    /// and whose current life booted at 2 s with the replica's newest file holding commit 4.
    fn after_an_earlier_bump() -> FailStopJudge {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
        judge.started();
        judge.bumps_and_boot(Some(commit_id(5)), ts(2_000), Some(ts(2_000)));
        judge.replica_holds(Some(commit_id(4)));
        judge
    }

    /// One tick stages commits 3 and 4, then writes the bump frame, commit 5. The replica holds
    /// the commits but not the bump when the next life boots: the frame is still off the replica,
    /// so a trip on it is excused. A judge that took the frame to land just past what was staged
    /// before that tick would read the replicated commit 4 as holding it.
    #[test]
    fn a_bump_after_commits_in_one_tick_stays_off_the_replica_until_a_file_holds_it() {
        let mut judge = after_an_earlier_bump();
        assert!(judge.awaits_bump());
        judge
            .judge(age_trip(2_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// One life bumps; a later one uploads past the frame; the next misdates a trip from that
    /// life's staged stamp with nothing off the replica. A replica file holding the frame's
    /// commit or a later one ends the excuse, at a boot or within a life.
    #[test]
    fn a_bump_frame_a_replica_file_holds_excuses_nothing() {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
        judge.started();
        judge.bumps_and_boot(Some(commit_id(5)), ts(2_000), Some(ts(2_000)));
        judge.replica_holds(Some(commit_id(7)));
        assert!(!judge.awaits_bump());
        judge.started();
        judge.bumps_and_boot(Some(commit_id(5)), ts(4_000), Some(ts(4_000)));
        let trip = judge.judge(age_trip(3_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        let mut judge = after_an_earlier_bump();
        judge.replica_holds(Some(commit_id(5)));
        let trip = judge.judge(age_trip(2_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        assert_eq!(judge.excused(), Excused::default());
    }

    /// A trip dated by an earlier life's bump frame, met at this life's boot, with every commit
    /// off the replica younger than the bound: excused and counted.
    #[test]
    fn a_trip_on_an_earlier_lifes_bump_frame_met_at_boot_is_excused_and_counted() {
        let image = lsr_history::Digest::genesis();
        let mut judge = after_an_earlier_bump();
        judge
            .judge(age_trip(2_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
        let mut judge = after_an_earlier_bump();
        judge.committed(ts(690_000), 690_000, image, image);
        judge
            .judge(age_trip(2_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// The excuse holds only for a date between the bump's tick and the boot, and only for a
    /// bump an earlier life wrote.
    #[test]
    fn a_trip_dated_outside_an_earlier_bump_and_its_boot_is_not_excused() {
        for since in [500, 3_000] {
            let mut judge = after_an_earlier_bump();
            let trip = judge.judge(age_trip(since), tick(700_000, false), BOUND, true, false);
            assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        }
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), Some(ts(2_000)));
        let trip = judge.judge(age_trip(2_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        assert_eq!(judge.excused(), Excused::default());
    }

    /// A commit of the application's at or over the bound behind the bump frame is judged as
    /// ever: with no attempt failing after the bound, the trip is a false one.
    #[test]
    fn an_old_commit_behind_an_earlier_lifes_bump_frame_is_not_excused() {
        let image = lsr_history::Digest::genesis();
        let mut judge = after_an_earlier_bump();
        judge.committed(ts(3_000), 3_000, image, image);
        let trip = judge.judge(age_trip(2_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        assert_eq!(judge.excused(), Excused::default());
    }
    /// An earlier life wrote two bump frames, both off the replica at this life's boot: a trip
    /// dated at the first is excused, since the engine dates from the oldest frame it meets.
    #[test]
    fn a_trip_on_the_first_of_two_earlier_bump_frames_is_excused() {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
        judge.bumps_and_boot(Some(commit_id(6)), ts(1_500), None);
        judge.started();
        judge.bumps_and_boot(Some(commit_id(6)), ts(2_000), Some(ts(2_000)));
        judge.replica_holds(Some(commit_id(4)));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// Once the replica holds the first of two bump frames, the excuse starts at the second: a
    /// trip dated before it is judged as ever.
    #[test]
    fn a_replicated_first_bump_frame_excuses_nothing_before_the_second() {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
        judge.bumps_and_boot(Some(commit_id(6)), ts(1_500), None);
        judge.started();
        judge.bumps_and_boot(Some(commit_id(6)), ts(2_000), Some(ts(2_000)));
        judge.replica_holds(Some(commit_id(5)));
        let trip = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        judge
            .judge(age_trip(1_500), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// A bump frame the replica held before its life ended excuses nothing in the next: the
    /// judge stops reading the replica for it once a file holds it.
    #[test]
    fn a_bump_frame_replicated_within_its_life_excuses_nothing_after() {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
        assert!(judge.awaits_bump());
        judge.replica_holds(Some(commit_id(5)));
        assert!(!judge.awaits_bump());
        judge.started();
        judge.bumps_and_boot(Some(commit_id(5)), ts(2_000), Some(ts(2_000)));
        assert!(!judge.awaits_bump());
        let trip = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
    }

    /// A power loss may take the earlier life's bump frames out of the WAL: one no surviving
    /// staged file holds excuses nothing after it.
    #[test]
    fn a_power_loss_drops_the_bump_frames_no_staged_file_holds() {
        for (staged, excused) in [(None, false), (Some(4), false), (Some(5), true)] {
            let mut judge = caught_up();
            judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
            judge.started();
            judge.power_lost(staged.map(commit_id));
            judge.bumps_and_boot(Some(commit_id(5)), ts(2_000), Some(ts(2_000)));
            judge.replica_holds(Some(commit_id(3)));
            let trip = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
            assert_eq!(trip.is_ok(), excused, "staged {staged:?}: {trip:?}");
        }
    }
    /// The excuse opens at the least tick time among the frames left, not the first written: a
    /// clock that stepped back between two bumps dates the second earlier.
    #[test]
    fn a_trip_on_a_bump_frame_written_after_the_clock_stepped_back_is_excused() {
        let mut judge = caught_up();
        judge.bumps_and_boot(Some(commit_id(5)), ts(1_500), None);
        judge.bumps_and_boot(Some(commit_id(6)), ts(1_000), None);
        judge.started();
        judge.bumps_and_boot(Some(commit_id(6)), ts(2_000), Some(ts(2_000)));
        judge.replica_holds(Some(commit_id(4)));
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// A replica the judge cannot read a commit from proves nothing held: the frames stay.
    #[test]
    fn an_unread_replica_keeps_the_bump_frames() {
        let mut judge = after_an_earlier_bump();
        judge.replica_holds(None);
        assert!(judge.awaits_bump());
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }

    /// Frames of two earlier lives both count: the oldest still off the replica opens the
    /// excuse, and once the replica holds it, the next one does.
    #[test]
    fn bump_frames_of_two_earlier_lives_open_the_excuse_at_the_oldest_left() {
        let third_life = || {
            let mut judge = caught_up();
            judge.bumps_and_boot(Some(commit_id(5)), ts(1_000), None);
            judge.started();
            judge.bumps_and_boot(Some(commit_id(5)), ts(1_200), Some(ts(1_200)));
            judge.replica_holds(Some(commit_id(4)));
            judge.bumps_and_boot(Some(commit_id(6)), ts(1_500), None);
            judge.started();
            judge.bumps_and_boot(Some(commit_id(6)), ts(2_000), Some(ts(2_000)));
            judge.replica_holds(Some(commit_id(4)));
            judge
        };
        let mut judge = third_life();
        judge
            .judge(age_trip(1_000), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
        let mut judge = third_life();
        judge.replica_holds(Some(commit_id(5)));
        let trip = judge.judge(age_trip(1_000), tick(700_000, false), BOUND, true, false);
        assert!(matches!(trip, Err(Violation::FalseTrip { .. })), "{trip:?}");
        judge
            .judge(age_trip(1_500), tick(700_000, false), BOUND, true, false)
            .unwrap();
        assert_eq!(judge.excused().earlier_bump, 1);
    }
}
