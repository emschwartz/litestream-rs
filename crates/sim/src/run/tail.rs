//! The cost of each tick, and the healthy tail every run ends with.
//!
//! Every tick is priced at [`Profile::DEFAULT`] from what the recorders counted
//! ([`crate::cost`]) and judged against the bound configuration fixes; with [`Opts::cost`]
//! set, the clock also moves on by the price, so a tick that does minutes of I/O takes minutes
//! of the engine's time.
//!
//! The tail is the liveness check. With every fault healed and the run's own judges passed,
//! the application commits [`TAIL_COMMITS`] times, [`TAIL_GAP`] apart, for long enough that
//! level-1 and level-2 compactions come due in it, and the clock is charged whatever the run
//! set. No file staged or on the replica before a commit holds it, so the replica holding a
//! transaction newer than the newest of those means the commit reached it: read from the bucket
//! and the staging directory themselves, never from the engine. A backlog the run left staged
//! goes up first, and its files say nothing of the commit. A staged file the engine could not
//! trust (its fsync failed) is no transaction: the engine writes it again under the same name
//! from the WAL as it stands, the commit among it, as Go keeps a transaction's number until its
//! sync succeeds. Once staging or the bucket holds other bytes at its name it stops counting
//! as before the commit ([`Before`]). Each must within [`Runner::lag_bound`] of simulated time,
//! plus what the each-read clock law added in the window's ticks ([`crate::SimClock::stepped`])
//! for at most the ticks the window is owed ([`Runner::stepped_ticks`], docs/decisions/D362.md):
//! time that passed only because the code read its clock, which one reading per tick never shows.
//! And the tail may hand no more bytes to uploads the store never takes than one file in
//! flight: a job that restarts from scratch with nothing failing wastes a slice each time. The
//! first upload a store without conditional writes refuses for the tail's process is how the
//! process finds out (D79) and is not counted (docs/decisions/D440.md), nor is one refused later
//! that was begun before that answer: the engine lets it go on (docs/decisions/D769.md).
//!
//! The WAL stays small through the tail ([`wal_bound`]): with no reader holding a snapshot, Go
//! checkpoints PASSIVE after a sync that leaves the minimum of synced frames, so the next commit
//! restarts the WAL from its start. Once a commit has reached the replica, the WAL holds at most
//! the minimum, one commit's frames and the engine's own bump frame. Nor does either engine
//! checkpoint while a snapshot reads the database (Go's `chkMu`, taken at `db.go:3489` and let
//! go by the `defer` at `3557` when the copy ends; a checkpoint skips, `3127-3136`): each commit
//! made then may add its own frames, and the first one after it may still find them. A snapshot
//! whose upload was handed the whole file reads nothing more, however long its commit waits, and
//! buys the WAL no room (`docs/decisions/D757.md`). Two level-9 uploads that read no database, a
//! first snapshot merged from level-0 files and the staged `[1, 1]` base, get the same room until
//! they are whole, though the engine holds no checkpoint back for them, so one that wrongly did
//! would be excused. An engine that stops checkpointing after a sync lets the WAL grow until the
//! interval or the truncate threshold.
//! A backlog the WAL held when the tail began is staged a file at a time, with the checkpoint
//! after the last, so the WAL is not judged while that backlog shrinks with each commit, until a
//! sync reaches the WAL's end (docs/decisions/D644.md).
//!
//! [`Opts::cost`]: crate::Opts::cost

use std::collections::BTreeMap;
use std::time::Duration;

use lsr_core::{DegradedCause, Did, Entropy, Event, FileKey, Level, Task, Tick};
use lsr_ltx::{Timestamp, Txid};

use super::{Runner, Step};
use crate::cost::{Allowance, Link, Profile, Spare};
use crate::oracle::{Bound, Violation, within};
use crate::resources::{SLICES_AHEAD, TickStats};
use crate::store::{
    CreateOnlyRefusal, RecorderCounts, RecorderEvent, is_uploaded_tx, staged_key_of,
};
use crate::world::TickEnd;

/// What ends a tail step, and how it is judged: the healthy tail's, or the permanent-fault
/// tail's under the conditions it imposes ([`super::permanent`]).
#[derive(Clone, Copy, Debug)]
pub(super) enum Rule {
    Healthy,
    Permanent(super::permanent::Imposed),
}

impl Rule {
    /// Ticks a commit may take to reach the replica, beyond those of its backlog. Under a rate of
    /// failing requests the number of attempts it needs is a matter of luck, so
    /// [`Self::counts_attempts`] judges it and the ticks are only a backstop for an engine that
    /// never attempts.
    const fn ticks(self) -> u32 {
        match self {
            Self::Permanent(imposed) if imposed.requests_fail => RATE_TAIL_TICKS,
            Self::Permanent(_) | Self::Healthy => TAIL_TICKS,
        }
    }

    /// Whether a commit's wait is judged in the engine's attempts rather than in ticks.
    const fn counts_attempts(self) -> bool {
        matches!(self, Self::Permanent(imposed) if imposed.requests_fail)
    }

    /// Simulated time between two commits: with deletes refused, long enough for the whole
    /// listing that decides a retention delete (up to 15 minutes, docs/decisions/D193.md) to
    /// come due inside the commits.
    fn gap(self) -> Duration {
        match self {
            Self::Permanent(imposed) if imposed.deletes_denied => DELETE_GAP,
            Self::Permanent(_) | Self::Healthy => TAIL_GAP,
        }
    }
}

/// Ticks the permanent-fault tail takes after each commit that reached the replica, so the
/// engine's maintenance has the turns the commit's own ticks leave it.
const PERMANENT_IDLE_TICKS: u32 = 6;

/// The gap between commits while deletes are refused: forty of them span twenty minutes.
const DELETE_GAP: Duration = Duration::from_secs(30);

/// The commits of the healthy tail.
pub const TAIL_COMMITS: u32 = 40;

/// Simulated time between two of the tail's commits: forty of them span over six minutes, so
/// a level-1 compaction (every 30 s) and a level-2 one (every 5 minutes) come due inside it.
pub const TAIL_GAP: Duration = Duration::from_secs(10);

const TAIL_COMMIT_PAGES: u8 = 2;

/// The most frames the WAL may hold once one of the tail's commits reached the replica, with
/// no reader holding a snapshot (module doc): Go's PASSIVE minimum, the commit's own frames, and
/// the bump frame the engine writes after a checkpoint.
#[must_use]
pub fn wal_bound() -> u32 {
    super::PASSIVE_PAGES
        .saturating_add(u32::from(TAIL_COMMIT_PAGES))
        .saturating_add(1)
}

/// The frames no staged or sent file held when the tail began, while a sync has yet to reach the
/// WAL's end and checkpoint (docs/decisions/D644.md). Each commit must leave fewer than the one
/// before, or the WAL is judged as it stands; once none are left the backlog is over for good.
#[derive(Debug)]
pub(super) struct WalBacklog(Option<u32>);

impl WalBacklog {
    pub(super) fn new(unstaged: u32) -> Self {
        Self((unstaged > 0).then_some(unstaged))
    }

    /// Whether a commit that reached the replica with `unstaged` frames left is not judged. The
    /// one that finds none left is not: its sync checkpointed, and the next commit restarts the
    /// WAL. Under a snapshot neither engine checkpoints, so the backlog outlasts it.
    pub(super) fn excuses(&mut self, unstaged: u32, snapshot: bool) -> bool {
        let Some(before) = self.0 else { return false };
        if unstaged == 0 {
            if !snapshot {
                self.0 = None;
            }
            return true;
        }
        let shrinks = unstaged < before;
        if shrinks {
            self.0 = Some(unstaged);
        }
        shrinks
    }
}

/// The frames past [`wal_bound`] the WAL may hold because commits were made while a snapshot was
/// part-way, when neither engine checkpoints (module doc).
#[derive(Debug, Default)]
struct UnderSnapshot(u32);

impl UnderSnapshot {
    /// A commit reached the replica; `snapshot` says whether one was part-way meanwhile.
    fn commit(&mut self, snapshot: bool) {
        if snapshot {
            self.0 = self.0.saturating_add(u32::from(TAIL_COMMIT_PAGES));
        }
    }

    fn bound(&self) -> u32 {
        wal_bound().saturating_add(self.0)
    }

    /// The commit was judged. With no snapshot part-way its sync checkpointed, so the next commit
    /// restarts the WAL and the allowance ends.
    fn judged(&mut self, snapshot: bool) {
        if !snapshot {
            self.0 = 0;
        }
    }
}

/// Ticks (one simulated second each) one of the tail's commits may take to reach the replica
/// before the run gives up on it, beyond those of the backlog ahead of it
/// ([`Runner::work_ticks`]): a backstop for an engine that ticks without making progress.
const TAIL_TICKS: u32 = 2_000;

/// Attempts a commit may need under a rate of failing requests before the run gives up on it.
/// Once a task stalls it tries every [`lsr_core::MAX_BACKOFF`] (300 s), and an attempt reaches the
/// replica only if every request in it succeeds: a listing of the ten levels, then a put
/// ([`crate::cost::REQUESTS_PER_PUT`] requests). At the worst rate the generator draws (a tenth
/// of requests) that is 0.9^14, about 1 in 4, so [`TAIL_TICKS`] allowed six attempts and a
/// correct engine missed them in about 1 run in 5 that had stalled. Sixty attempts miss in
/// about 1 in 10^7
/// (docs/decisions/D345.md).
const RATE_TAIL_ATTEMPTS: u32 = 60;

/// [`RATE_TAIL_ATTEMPTS`] attempts at the longest retry wait, in ticks.
const RATE_TAIL_TICKS: u32 = RATE_TAIL_ATTEMPTS * 300;

fn puts_since(events: &[RecorderEvent], from: usize) -> u64 {
    let puts = events
        .iter()
        .skip(from)
        .filter(|event| matches!(event, RecorderEvent::Put { .. }))
        .count();
    u64::try_from(puts).unwrap_or(u64::MAX)
}

/// What staging and the replica held before one of the tail's commits: no transaction in it is
/// the commit's (module doc).
#[derive(Debug)]
pub(super) struct Before {
    frontier: Option<Txid>,
    staged: Vec<(FileKey, u64)>,
}

impl Before {
    pub(super) const fn new(frontier: Option<Txid>, staged: Vec<(FileKey, u64)>) -> Self {
        Self { frontier, staged }
    }

    /// The newest transaction the commit is not in, given the digests staging and the bucket
    /// hold at a name now (`held`). A staged file whose name holds other bytes now was written
    /// again, the commit with it, and from then on says nothing of what came before. So does one
    /// held nowhere now that the replica (`replica`, its newest id) has not reached: a takeover
    /// deletes the staged files past the replica's tip and sends their pages again under lower
    /// ids, the commit among them. One held nowhere under the replica's newest id went up and was
    /// compacted away, and still counts.
    pub(super) fn newest(
        &mut self,
        held: impl Fn(&FileKey) -> Vec<u64>,
        replica: Option<Txid>,
    ) -> Option<Txid> {
        self.staged.retain(|(key, digest)| {
            let now = held(key);
            if now.is_empty() {
                // Sent and covered since (a compaction took its file off the bucket), or
                // deleted unsent.
                replica >= Some(key.range().max())
            } else {
                now.iter().all(|now| now == digest)
            }
        });
        self.staged
            .iter()
            .map(|(key, _)| key.range().max())
            .max()
            .max(self.frontier)
    }
}

/// The wait for what is staged to reach the replica, and the time it may take: the healthy
/// tail's for each commit, and a drain's for the backlog that outlasted its grace.
#[derive(Debug)]
pub(super) struct Pace {
    frontier: Option<Txid>,
    began: Timestamp,
    /// The most bytes seen staged past the frontier.
    pending: u64,
    /// What the each-read clock law added in the window's ticks so far, and in how many of
    /// them: counted into the bound for at most the ticks the window is owed.
    stepped: Duration,
    stepped_ticks: u64,
    /// What a boot inside the window may spend reading staging whole.
    boot: Duration,
}

/// One tick of a [`Pace`], as it began.
#[derive(Debug)]
pub(super) struct PaceTick {
    began: Timestamp,
    bound: Duration,
    owed_ticks: u64,
    stepped: u64,
}

impl Pace {
    const fn new(frontier: Option<Txid>, began: Timestamp) -> Self {
        Self {
            frontier,
            began,
            pending: 0,
            stepped: Duration::ZERO,
            stepped_ticks: 0,
            boot: Duration::ZERO,
        }
    }

    pub(super) fn tick(&mut self, run: &Runner) -> PaceTick {
        self.pending = self.pending.max(run.pending(self.frontier));
        PaceTick {
            began: run.now(),
            bound: run
                .lag_bound(self.pending)
                .saturating_add(self.stepped)
                .saturating_add(self.boot),
            owed_ticks: run.stepped_ticks(self.pending, self.frontier),
            stepped: run.w.sim_clock.stepped(),
        }
    }

    fn restart(&mut self, event: Option<&Event>, now: Timestamp) {
        self.began = window_start(self.began, event, now);
        (self.stepped, self.stepped_ticks) = (Duration::ZERO, 0);
    }

    /// To the end of the tick's I/O, not past the wait the engine asked for after it.
    fn waited(&self, tick: &PaceTick, stats: &TickStats) -> Duration {
        let before = tick
            .began
            .unix_millis()
            .saturating_sub(self.began.unix_millis());
        Duration::from_millis(u64::try_from(before).unwrap_or(0))
            .saturating_add(Profile::DEFAULT.tick(&stats.remote, &stats.staging))
    }

    /// The tick's own steps come after the instant [`Self::waited`] counts to; the next tick's
    /// wait holds them. A tick before the window opened (a retry wait still running) is not in
    /// it.
    fn ticked(&mut self, tick: &PaceTick, stepped: u64) {
        if tick.began >= self.began && self.stepped_ticks < tick.owed_ticks {
            let law = stepped.saturating_sub(tick.stepped);
            self.stepped = self.stepped.saturating_add(Duration::from_millis(law));
            self.stepped_ticks = self.stepped_ticks.saturating_add(1);
        }
    }
}

fn within_lag(waited: Duration, bound: Duration) -> Result<(), Violation> {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    within(Bound::CommitLagMillis, millis(waited), millis(bound))
}

impl Runner {
    /// Whether the run is in a wait judged in time, where every tick is charged.
    pub(super) const fn timed(&self) -> bool {
        self.tail || self.pacing
    }

    /// The wait a drain is asked again after: a process that just started sends the backlog that
    /// outlasted the grace. It is judged only once every fault has healed, at the rate the tail
    /// is: a tail that begins with nothing staged cannot see how fast a backlog goes up.
    pub(super) fn backlog_pace(&self) -> Option<Pace> {
        self.settling.then(|| Pace {
            boot: Duration::from_micros(self.boot_spare().take(u64::MAX)),
            ..Pace::new(self.replica_frontier(), self.now())
        })
    }

    /// One tick of [`Self::backlog_pace`]: the pace when the wait goes on, none when the backlog
    /// is sent or a step ends the judging.
    pub(super) fn judge_backlog(
        &mut self,
        mut pace: Pace,
        tick: &PaceTick,
        faulted: bool,
        (step, stats): (&Step, &TickStats),
    ) -> Result<Option<Pace>, Violation> {
        if faulted {
            pace.restart(stats.event.as_ref(), self.now());
            return Ok(Some(pace));
        }
        let span = self.w.taint.span(&self.w.remote_recorder);
        if span.is_some_and(crate::taint::Span::open)
            || matches!(step, Step::Crashed)
            || self.tail_ends(step, stats.event.as_ref(), Rule::Healthy)?
        {
            self.report.reach.bump("drain.backlog.unarmed");
            return Ok(None);
        }
        within_lag(pace.waited(tick, stats), tick.bound)?;
        if self.nothing_staged_waits() {
            if pace.pending > 0 {
                self.report.reach.bump("drain.backlog.judged");
            }
            return Ok(None);
        }
        pace.ticked(tick, self.w.sim_clock.stepped());
        Ok(Some(pace))
    }

    /// The prices the clock moves by: the run's, or none. A run with a latency tail is
    /// charged at the default prices.
    fn prices(&self) -> Option<Profile> {
        self.cost
            .or((self.timed() || self.latency.is_some()).then_some(Profile::DEFAULT))
    }

    /// The prices in force for the tick under way: the run's, with staging slowed while a
    /// slow disk holds (`Hold::SlowStaging`), which charges an uncharged run for its staging
    /// calls alone. A wait judged in time ([`Self::timed`]) is never slowed.
    pub(super) fn profile_in_force(&self) -> Option<Profile> {
        let base = self.prices();
        match self.slow_staging.filter(|_| !self.timed()) {
            Some(factor) => Some(Profile {
                remote: base.map_or(Link::FREE, |base| base.remote),
                staging: base
                    .unwrap_or(Profile::DEFAULT)
                    .staging
                    .slowed(u64::from(factor)),
            }),
            None => base,
        }
    }

    /// Moves the clock on by what the tick that just ran cost, when the run is charged: its
    /// calls at the prices in force, and with a latency tail, each replica request's draw from
    /// the tail past the profile's latency (`crate::cost::tail_factor`).
    pub(super) fn charge(&mut self, remote0: RecorderCounts, staging0: RecorderCounts) {
        let Some(profile) = self.profile_in_force() else {
            return;
        };
        let remote = crate::resources::delta(remote0, self.w.remote_recorder.counts());
        let staging = crate::resources::delta(staging0, self.w.staging_recorder.counts());
        let mut tenfold = 0_u64;
        let tail = match self.latency.as_ref().filter(|_| !self.timed()) {
            Some(stream) => (0..crate::cost::requests(&remote)).fold(0_u64, |sum, _| {
                let factor = crate::cost::tail_factor(stream.below(crate::cost::TAIL_DRAWS));
                tenfold = tenfold.saturating_add(u64::from(factor >= 10));
                sum.saturating_add(
                    factor
                        .saturating_sub(1)
                        .saturating_mul(profile.remote.latency_us),
                )
            }),
            None => 0,
        };
        if tenfold > 0 {
            self.report.reach.add("gray.latency.tenfold", tenfold);
        }
        self.w.clock.advance(
            profile
                .tick(&remote, &staging)
                .saturating_add(Duration::from_micros(tail)),
        );
    }

    fn allowance(&self) -> Allowance {
        let limits = self.limits();
        Allowance {
            slice: limits.slice_bytes,
            staged: limits.staged_bytes,
            part: self.parts.map(|parts| parts.part.get()),
        }
    }

    /// Judges the tick just taken in against its bound ([`crate::cost::judge`]).
    pub(super) fn judge_tick_cost(
        &mut self,
        stats: &TickStats,
        (remote_at, staging_at): (usize, usize),
    ) -> Result<(), Violation> {
        let remote_puts = puts_since(&self.w.remote_recorder.events(), remote_at);
        let staging_puts = puts_since(&self.w.staging_recorder.events(), staging_at);
        let allowance = self.allowance();
        crate::cost::judge(
            &Profile::DEFAULT,
            allowance,
            (&stats.remote, remote_puts),
            (&stats.staging, staging_puts),
            &mut self.spare,
        )?;
        self.report.reach.bump("tick_cost.judged");
        Ok(())
    }

    /// Judges what the tick held the write barrier across (`crate::barrier`): no replica
    /// request, a wait within one staged file's price for each barrier, and, when the tick ended without its
    /// process dying, no barrier still held.
    pub(super) fn judge_barrier(&mut self, ended: &TickEnd<Tick>) -> Result<(), Violation> {
        let held = self.barrier.take();
        let done = matches!(ended, TickEnd::Done(_));
        // A busy write lock at the barrier is the application writing: the tick that met it
        // must end as a deferred checkpoint, with nothing counted (docs/decisions/D225.md).
        if held.refused
            && let TickEnd::Done(tick) = ended
        {
            self.report.reach.bump("barrier.refusal_judged");
            if !matches!(
                tick,
                Tick::Ran {
                    event: Event::CheckpointDeferred { .. },
                    ..
                }
            ) {
                return Err(Violation::RefusedBarrierCounted {
                    tick: Box::new(tick.clone()),
                });
            }
        }
        // A tick that crashed inside a barrier is judged on what that barrier did so far.
        if held.holds > 0 || held.open {
            self.report.reach.bump("barrier.judged");
            within(Bound::BarrierRemoteRequests, held.remote_requests, 0)?;
            // Each barrier may stage one file, the WAL's tail since the sync, of at most what one
            // sync may stage; nothing else.
            let limit = Profile::DEFAULT.staging.micros(
                held.holds.saturating_mul(crate::cost::REQUESTS_PER_PUT),
                held.holds
                    .saturating_mul(self.allowance().written(crate::cost::Store::Staging)),
            );
            within(Bound::BarrierWaitMicros, held.wait_micros, limit)?;
            // Each barrier's PASSIVE may copy twice the run's passive threshold, and never under
            // 64 frames (docs/decisions/D307.md), plus the frames committed after the engine's
            // last read of the committed end and before the barrier, which no backlog it counted
            // could hold (docs/decisions/D353.md), as the backend recorded them. Only a read
            // since the tick's last staging write and the last barrier's release counts
            // (`crate::barrier`); never the backlog of a snapshot that held checkpoints back.
            // The bound is each barrier's, so the barrier that moved the read and copied nothing
            // lends none of it to the PASSIVE's (docs/decisions/D447.md).
            let per_barrier = crate::barrier::copy_bound().saturating_add(held.worst.unseen);
            within(Bound::BarrierCopiedFrames, held.worst.frames, per_barrier)?;
            // A tick runs at most one checkpoint, and a checkpoint takes at most two barriers:
            // one that moves the read past a backlog, and its PASSIVE's. More would be a backlog
            // copied in bounded pieces, each under its own barrier.
            within(
                Bound::BarriersPerTick,
                held.holds.saturating_add(u64::from(held.open)),
                2,
            )?;
            // Judged against the bound alone, and excused only by what was committed unseen.
            // `held.worst` is the barrier with the most frames past its allowance, not the most
            // frames, so `barrier.copy_near_bound` can undercount: the safe direction for a floor.
            for (key, count) in [
                ("barrier.copying", held.copying),
                ("barrier.copy_judged", held.past_unseen),
                ("barrier.copy_excused", held.excused),
                (
                    "barrier.copy_near_bound",
                    u64::from(held.worst.frames > crate::barrier::copy_bound() / 2),
                ),
            ] {
                for _ in 0..count {
                    self.report.reach.bump(key);
                }
            }
        }
        if done {
            within(Bound::BarrierHeldAfterTick, u64::from(held.open), 0)?;
        }
        Ok(())
    }

    /// A boot's spare ([`Spare`]) for its whole-file pass over staging and for its compare of the
    /// replica's newest level-0 file, from the two stores' own sizes.
    pub(super) fn boot_spare(&self) -> Spare {
        let staged = self.w.staged_files().unwrap_or_default();
        let bytes = staged
            .iter()
            .fold(0_u64, |sum, info| sum.saturating_add(info.size));
        let files = u64::try_from(staged.len()).unwrap_or(u64::MAX);
        let newest = self.w.replica_newest_unmatched().unwrap_or(0);
        Spare::boot(&Profile::DEFAULT, (files, bytes), newest)
    }

    pub(super) fn replica_frontier(&self) -> Option<Txid> {
        self.w
            .remote_raw
            .stored()
            .iter()
            .map(|info| info.key.range().max())
            .max()
    }

    /// The frames in the WAL past the newest commit that staging or the replica holds: all of
    /// them when that commit is unknown or of another WAL generation.
    fn unstaged_frames(&self) -> u32 {
        let frames = self.w.sqlite.mx_frame();
        let Some((_, Some((salts, end)))) = self.w.newest_commit_held() else {
            return frames;
        };
        if self.w.sqlite.wal_header_salts() != Some((salts.salt1, salts.salt2)) {
            return frames;
        }
        let size = u64::try_from(self.w.sqlite.page_size().bytes()).unwrap_or(u64::MAX);
        let held = end
            .saturating_sub(32)
            .checked_div(size.saturating_add(24))
            .unwrap_or(0);
        frames.saturating_sub(u32::try_from(held).unwrap_or(u32::MAX))
    }

    fn staged_digests(&self) -> Vec<(FileKey, u64)> {
        self.w
            .staged_files()
            .unwrap_or_default()
            .iter()
            .filter_map(|info| Some((info.key, self.w.staged_digest(&info.key)?)))
            .collect()
    }

    /// The digests staging and the bucket hold at `key`, each where it holds a file.
    fn held_at(&self, key: &FileKey) -> Vec<u64> {
        [self.w.staged_digest(key), (self.w.remote_raw.landed())(key)]
            .into_iter()
            .flatten()
            .collect()
    }

    /// The sizes of staged level-0 files newer than `frontier`: what must reach the replica
    /// before a commit staged after them can.
    fn pending_sizes(&self, frontier: Option<Txid>) -> Vec<u64> {
        self.w
            .staged_files()
            .unwrap_or_default()
            .iter()
            .filter(|info| info.key.level() == lsr_core::Level::ZERO)
            .filter(|info| frontier.is_none_or(|f| info.key.range().max() > f))
            .map(|info| info.size)
            .collect()
    }

    /// The bytes of [`Self::pending_sizes`].
    fn pending(&self, frontier: Option<Txid>) -> u64 {
        self.pending_sizes(frontier)
            .into_iter()
            .fold(0_u64, u64::saturating_add)
    }

    /// The ticks of a commit's window whose clock-law steps the lag bound counts, with
    /// `pending` bytes staged ahead of `frontier`: the ticks [`lag_bound`] prices, and for each
    /// of those files sent in parts, a tick for each round of parts its lanes take (the parts
    /// land at the engine's next question, `docs/decisions/D233.md`).
    fn stepped_ticks(&self, pending: u64, frontier: Option<Txid>) -> u64 {
        let rounds = self.parts.map_or(0, |parts| {
            let lanes = u64::try_from(parts.lanes.get()).unwrap_or(u64::MAX);
            self.pending_sizes(frontier)
                .into_iter()
                .map(|size| size.div_ceil(parts.part.get()).div_ceil(lanes))
                .fold(0_u64, u64::saturating_add)
        });
        priced_ticks(self.limits().slice_bytes, pending).saturating_add(rounds)
    }

    /// Simulated time one of the tail's commits may take to reach the replica with `pending`
    /// bytes staged ahead of it, the commit's own file among them: the ticks it may wait
    /// behind a job's slices ([`SLICES_AHEAD`]) and the two that sync and send it, and for
    /// each slice of what is pending the nine ticks a job leaves the send (eight of its slices
    /// and the send's own), each at a slice's price, and one second of the engine's waits.
    /// A job that holds the tick for longer than its slice is what this catches. One tick of
    /// the window may also open a job's inputs or boot, which the cost judge allows
    /// [`BASE_REQUESTS`] requests on each store for beyond its puts, so that is added once.
    pub(super) fn lag_bound(&self, pending: u64) -> Duration {
        lag_bound(self.limits().slice_bytes, pending)
    }

    pub(super) fn healthy_tail(&mut self) -> Result<(), Violation> {
        self.tail = true;
        // A level-9 snapshot goes up while the tail commits: every run's tail meets a job
        // many slices long, and its commits must get the turns they are owed.
        if self.cost.is_some() {
            self.forcings.note_op(&crate::Op::RequestSnapshot);
            self.actor.request_snapshot();
        }
        let remote0 = self.w.remote_recorder.counts();
        let written0 = self.w.remote_recorder.open_written();
        if !self.tail_commits(TAIL_COMMITS, Rule::Healthy)? {
            return Ok(());
        }
        let spent = crate::resources::delta(remote0, self.w.remote_recorder.counts());
        let refused = self.refusals_excused(remote0.create_only_refused, &written0);
        // An upload still open (the snapshot the tail asked for, part-way) wasted nothing yet,
        // and one the store refused for a key it holds from an earlier commit of the same
        // upload (one that landed and answered with an error) is how the engine finds out. Of an
        // upload still open, only what the tail sent to it is in `spent`.
        let open_in_tail = self
            .w
            .remote_recorder
            .open_written()
            .iter()
            .map(|(id, now)| now.saturating_sub(written0.get(id).copied().unwrap_or(0)))
            .fold(0_u64, u64::saturating_add);
        // An upload open before the tail that ended in it is counted whole as committed (or
        // refused for a key held), though `spent` holds only what the tail sent to it.
        let before_tail = written0
            .iter()
            .filter(|(id, _)| self.w.remote_recorder.counted_whole(**id))
            .map(|(_, bytes)| *bytes)
            .fold(0_u64, u64::saturating_add);
        let taken = spent
            .committed_bytes
            .saturating_add(spent.refused_held_bytes)
            .saturating_sub(before_tail);
        let wasted = spent
            .written_bytes
            .saturating_sub(taken)
            .saturating_sub(refused)
            .saturating_sub(open_in_tail);
        let open = self
            .limits()
            .slice_bytes
            .saturating_add(crate::budget::PER_FILE);
        within(Bound::WastedBytes, wasted, open)
    }

    /// `count` commits, each of which must reach the replica within the lag bound under
    /// `rule`; false when a step ended the tail unjudged.
    pub(super) fn tail_commits(&mut self, count: u32, rule: Rule) -> Result<bool, Violation> {
        let mut recovering = std::mem::take(&mut self.after_permanent);
        // The retry wait a task still serves when a commit begins: an upload that landed and
        // answered with an error waits out its backoff after the commit it belonged to reached
        // the replica, and holds the next commit's file for the rest of it. The first commit
        // starts from the wait the engine announced before the tail, if it is still running: a
        // fault the run's history dealt before the tail began, in a tick it fired in, holds that
        // commit as long, unless the task has succeeded since (docs/decisions/D461.md).
        let mut held = (self.announced.until()).unwrap_or(Timestamp::from_unix_millis(0));
        if held > self.now() {
            self.report.reach.bump("tail.first_commit_waits_announced");
        }
        let mut under_snapshot = UnderSnapshot::default();
        let mut wal_backlog = WalBacklog::new(self.unstaged_frames());
        for _ in 0..count {
            let frontier = self.replica_frontier();
            let mut before = Before::new(frontier, self.staged_digests());
            self.commit(TAIL_COMMIT_PAGES, false);
            // Staged files older than the commit upload before its own: the first file past
            // the frontier is then theirs, and the WAL has had no sync to checkpoint after.
            let backlog = self.pending(frontier) > 0;
            let mut pace = Pace::new(frontier, window_start(held, None, self.now()));
            let mut excused = false;
            let mut snapshot = self.w.remote_recorder.snapshot_part_way();
            // The engine's own attempts at the commit.
            let mut attempts = 0_u32;
            // The upload a clean attempt left open for its parts' answers: the attempt goes on.
            let mut sending = None;
            // Another writer's files at the tip, which a fresh process took for its own
            // (`docs/decisions/D321.md`, the misses the owner accepted), move the frontier the
            // bound counts from: the lag is not judged then, and counted apart.
            let tainted = self
                .w
                .taint
                .span(&self.w.remote_recorder)
                .is_some_and(crate::taint::Span::open);
            let lag = |waited: Duration, bound: Duration| {
                if tainted {
                    Ok(())
                } else {
                    within_lag(waited, bound)
                }
            };
            // An outage can leave a thousand files ahead of the commit, a tick or more each.
            let mut cap = super::idle::TickCap::new(self.work_ticks()?, rule.ticks());
            loop {
                cap.ask()?;
                let owed = self.pending(frontier);
                let tick = pace.tick(self);
                let bound = tick.bound;
                let faults0 = self.faults_fired_under(rule);
                let opened = self.w.remote_recorder.next_open();
                let (step, stats) = self.step(None)?;
                cap.count(stats.event.as_ref());
                snapshot |= self.w.remote_recorder.snapshot_part_way();
                if matches!(rule, Rule::Permanent(_)) {
                    self.note_permanent();
                }
                if rule.counts_attempts() {
                    let faulted = self.faults_fired_under(rule) != faults0;
                    // An attempt is a tick that listed the replica with a staged file waiting
                    // to go up, whichever task's: a failed one leaves no event of the upload
                    // task alone, so another task's attempts may be counted, never missed.
                    let counted = stats.remote.lists > 0
                        && owed > 0
                        && !matches!(stats.event, Some(Event::Maintained { .. }));
                    if counted {
                        attempts = attempts.saturating_add(1);
                        within(
                            Bound::DrainAttempts,
                            u64::from(attempts),
                            u64::from(RATE_TAIL_ATTEMPTS),
                        )?;
                    }
                    if faulted {
                        sending = None;
                    } else if counted || sending.is_some() {
                        let own = if counted {
                            self.w.remote_recorder.open_from(opened)
                        } else {
                            sending
                        };
                        let unforeseen = (stats.remote.create_only_refused == 1)
                            .then(|| self.newest_refusal_unforeseen())
                            .flatten();
                        sending =
                            self.judge_clean_attempt(stats.event.as_ref(), own, unforeseen)?;
                    }
                }
                if self.faults_fired_under(rule) != faults0 {
                    // Something the world still imposes fired: the window starts again after
                    // it, and after the retry wait the engine announced for it, if any (the
                    // fault is the world's record; the wait is the engine's own signal).
                    self.report.reach.bump("liveness.excused_by_fault");
                    excused = true;
                    pace.restart(stats.event.as_ref(), self.now());
                    continue;
                }
                if self.tail_ends(&step, stats.event.as_ref(), rule)? {
                    self.report.reach.bump("liveness.unarmed");
                    return Ok(false);
                }
                let waited = pace.waited(&tick, &stats);
                let replica = self.replica_frontier();
                if replica > before.newest(|key| self.held_at(key), replica) {
                    if tainted {
                        self.report.reach.bump("liveness.excused_by_taint");
                    } else {
                        self.report.reach.bump("liveness.judged");
                        if self.w.no_create_only {
                            self.report.reach.bump("liveness.judged.no_create_only");
                        }
                    }
                    lag(waited, bound)?;
                    // A fault in the window may have failed a checkpoint, a reader still open
                    // blocks the WAL's restart, and a backlog ahead of the commit means the file
                    // that arrived is not its own: the bound is for a healthy WAL.
                    let readers_held =
                        matches!(rule, Rule::Permanent(imposed) if imposed.readers_held);
                    under_snapshot.commit(snapshot);
                    // So does a backlog in the WAL: a sync stages it a file at a time and
                    // checkpoints after the last.
                    let behind = wal_backlog.excuses(self.unstaged_frames(), snapshot);
                    if behind {
                        self.report.reach.bump("wal_bound.behind_backlog");
                    }
                    if excused
                        || backlog
                        || behind
                        || !self.readers.is_empty()
                        || readers_held
                        || recovering
                    {
                        self.report.reach.bump("wal_bound.excused");
                    } else {
                        self.report.reach.bump("wal_bound.judged");
                        let frames = self.w.sqlite.mx_frame();
                        if frames > wal_bound() {
                            self.report.reach.bump("wal_bound.under_snapshot");
                        }
                        within(
                            Bound::WalFrames,
                            u64::from(frames),
                            u64::from(under_snapshot.bound()),
                        )?;
                        under_snapshot.judged(snapshot);
                    }
                    break;
                }
                lag(waited, bound)?;
                pace.ticked(&tick, self.w.sim_clock.stepped());
            }
            recovering = false;
            held = pace.began;
            if matches!(rule, Rule::Permanent(_)) {
                // The commit's own ticks leave the maintenance work (compactions, retention,
                // the deletes a refusal is about) no turn; these give it one.
                for _ in 0..PERMANENT_IDLE_TICKS {
                    let (step, _) = self.step(None)?;
                    self.note_permanent();
                    self.tail_ends(&step, None, rule)?;
                }
            }
            self.w.clock.advance(rule.gap());
        }
        Ok(true)
    }

    /// Every injected fault that has fired so far, counted from the fault layers and the
    /// SQLite side, never from the engine's reports.
    pub(super) fn faults_fired(&self) -> (u64, u64, u64, usize) {
        let (staging, remote) = self.fault_hits();
        let wire = self.remote_fired().all;
        let source = self.w.sqlite.taken_injections().len();
        (staging, remote, wire, source)
    }

    /// Whether a step ends the tail unjudged: a stop the run expects, or a task a persistent
    /// cause the world still imposes keeps degraded. A store without conditional writes does
    /// not: the engine replaces, as Go does, and goes on uploading while it reports the cause
    /// (docs/decisions.md D79), so every commit must still reach the replica.
    fn tail_ends(
        &self,
        step: &Step,
        _event: Option<&Event>,
        rule: Rule,
    ) -> Result<bool, Violation> {
        if let Rule::Permanent(imposed) = rule {
            return self.permanent_step(step, imposed).map(|()| false);
        }
        if let Step::Degraded(cause @ DegradedCause::ConditionalWritesUnsupported) = step {
            return self.degraded_expected(*cause).map(|()| false);
        }
        self.ends_idle(step)
    }

    /// One tick of an attempt in which no fault fired (`docs/decisions/D345.md`): it listed with a
    /// file staged, or it is a later tick of an attempt whose upload `own` was left open. The
    /// attempt must publish: ending on a listing, on nothing or on a fault of its own with no
    /// upload of its own open is an attempt that answered every request and published nothing,
    /// the livelock the attempts budget would otherwise take for bad luck. An upload still open
    /// at the end of the tick is a put whose parts are not yet answered (the S3 store sending in
    /// parts, `docs/decisions/D233.md`): the attempt goes on into the ticks that wait for them
    /// and is judged where the upload ends (`docs/decisions/D361.md`). A store without
    /// conditional writes refuses each process's first create-only put, which the engine reports
    /// and puts again as a replace on the next tick (D79, `docs/decisions/D394.md`), and a put
    /// begun before that answer all the same (`docs/decisions/D769.md`): an attempt that met such
    /// a refusal (`unforeseen`, from the recorder: the tick's one refusal is one of
    /// [`unforeseen`]'s, and whether it is the process's first) and ended on the cause it raises
    /// leaves the publish to the next attempt, which is judged as any
    /// (`docs/decisions/D450.md`). Returns the upload when it is still open.
    fn judge_clean_attempt(
        &mut self,
        event: Option<&Event>,
        own: Option<u64>,
        unforeseen: Option<bool>,
    ) -> Result<Option<u64>, Violation> {
        let published = matches!(
            event,
            Some(Event::Uploaded(
                Did::Put(_) | Did::AlreadyPut(_) | Did::Diverged { .. }
            ))
        );
        if published {
            self.report.reach.bump("liveness.clean_attempt_published");
            return Ok(None);
        }
        let refused = matches!(
            event,
            Some(Event::Degraded {
                task: Task::Upload,
                cause: DegradedCause::ConditionalWritesUnsupported,
                ..
            })
        );
        if let Some(first) = unforeseen.filter(|_| refused) {
            self.report.reach.bump(if first {
                "liveness.clean_attempt_create_only_refused"
            } else {
                "liveness.clean_attempt_create_only_refused_in_flight"
            });
            return Ok(None);
        }
        let open = own.filter(|id| self.w.remote_recorder.is_open(*id));
        if open.is_some() {
            self.report.reach.bump("liveness.clean_attempt_sending");
            return Ok(open);
        }
        let stuck = matches!(
            event,
            Some(
                Event::Uploaded(Did::Listed { .. } | Did::Nothing)
                    | Event::Idle
                    | Event::Retrying { .. }
                    | Event::Degraded { .. }
            )
        );
        within(Bound::CleanAttemptsUnpublished, u64::from(stuck), 0)?;
        Ok(None)
    }

    /// The bytes the tail sent to uploads the store refused that no engine could have begun
    /// otherwise ([`unforeseen`]), given the refusals counted before the tail (`tail_from`) and
    /// the bytes each upload open then held (`written0`). Any other refused upload is waste, and
    /// so is an aborted one, whatever its mode.
    fn refusals_excused(&mut self, tail_from: u64, written0: &BTreeMap<u64, u64>) -> u64 {
        let refusals = self.w.remote_recorder.create_only_refusals();
        let mut excused = 0_u64;
        for (first, refusal) in unforeseen(&refusals, self.create_only_refused_at_boot, tail_from) {
            self.report.reach.bump(if first {
                "tail.create_only_refusal_excused"
            } else {
                "tail.create_only_refusal_in_flight_excused"
            });
            let before = written0.get(&refusal.open).copied().unwrap_or(0);
            excused = excused.saturating_add(refusal.bytes.saturating_sub(before));
        }
        excused
    }

    /// When the newest create-only put the store refused is one of [`unforeseen`]'s, whether it is
    /// the process's first.
    fn newest_refusal_unforeseen(&self) -> Option<bool> {
        let refusals = self.w.remote_recorder.create_only_refusals();
        let before = self
            .w
            .remote_recorder
            .counts()
            .create_only_refused
            .saturating_sub(1);
        unforeseen(&refusals, self.create_only_refused_at_boot, before)
            .next()
            .map(|(first, _)| first)
    }

    /// [`Self::faults_fired`] for the faults that can delay a commit under `rule`: with
    /// deletes alone refused, a refused delete delays no upload, so it does not restart the
    /// window.
    fn faults_fired_under(&self, rule: Rule) -> (u64, u64, u64, usize) {
        let (staging, remote, wire, source) = self.faults_fired();
        match rule {
            Rule::Permanent(imposed) if imposed.deletes_denied && !imposed.requests_fail => {
                let deletes = self.denied_deletes();
                (staging, remote.saturating_sub(deletes), wire, source)
            }
            Rule::Permanent(_) | Rule::Healthy => (staging, remote, wire, source),
        }
    }
}

/// The `refusals` from the `from`th on that no engine could have foreseen when it began the upload,
/// for the process that started when `process` of them were counted, each with whether it is that
/// process's first. A store without conditional writes refuses a create-only upload once it is
/// sent whole, and the first such answer is how a process finds out (D79). So the first refusal
/// is unforeseen, and so is one of an upload begun before the first was answered: a merge's output
/// beside a level-0 file (docs/decisions/D440.md, docs/decisions/D769.md). The engine has one
/// place for each of the two, so one more upload can be in flight at that answer and no third
/// ([`in_flight_together`]). An upload begun create-only after the answer, or beyond those two, is
/// the engine's mistake.
fn unforeseen(
    refusals: &[CreateOnlyRefusal],
    process: u64,
    from: u64,
) -> impl Iterator<Item = (bool, &CreateOnlyRefusal)> {
    let at = |count: u64| usize::try_from(count).unwrap_or(usize::MAX);
    let (process, from) = (at(process), at(from));
    let mut own = refusals.iter().enumerate().skip(process);
    let first = own.next();
    let beside = first.and_then(|(_, first)| {
        own.find(|(_, other)| {
            other.begun_seq <= first.answered_seq && in_flight_together(first.key, other.key)
        })
    });
    let first = first.map(|(place, refusal)| (place, true, refusal));
    let beside = beside.map(|(place, refusal)| (place, false, refusal));
    first
        .into_iter()
        .chain(beside)
        .filter(move |(place, ..)| *place >= from)
        .map(|(_, is_first, refusal)| (is_first, refusal))
}

/// Whether the engine can have create-only uploads of both keys in flight at once: the upload task
/// sends one staged file at a time, and maintenance runs one merge at a time. The key of the
/// initial `[1, 1]` base may be either's, since a first snapshot is merged into the same level, but
/// never both's: a first snapshot is merged from files the replica holds, so the upload task is
/// past the base by then. The base beside a later staged file still passes for a merge's output
/// beside it, which the keys alone cannot tell apart.
fn in_flight_together(one: FileKey, other: FileKey) -> bool {
    let sent = is_uploaded_tx;
    let merged = |key: FileKey| key.level() != Level::ZERO;
    staged_key_of(one) != staged_key_of(other)
        && ((sent(one) && merged(other)) || (merged(one) && sent(other)))
}

/// Where the commit's window starts again after a tick in which a fault fired: at the later of the
/// wait the engine announced for it and the wait already running. Each task keeps its own
/// wait, so a fault of another task, with a shorter wait, announced after the upload's long
/// one (the doubling backoff of a store that keeps failing) does not bring the upload back
/// any sooner; the window ends only when the longest wait does.
fn window_start(began: Timestamp, event: Option<&Event>, now: Timestamp) -> Timestamp {
    let announced = match event {
        Some(Event::Retrying { until, .. } | Event::Degraded { until, .. }) => *until,
        _ => now,
    };
    announced.max(now).max(began)
}

/// The ticks [`lag_bound`] prices for slices of `slice` bytes and `pending` bytes staged ahead.
fn priced_ticks(slice: u64, pending: u64) -> u64 {
    let slices = pending.div_ceil(slice.max(1));
    SLICES_AHEAD
        .saturating_add(2)
        .saturating_add(slices.saturating_mul(SLICES_AHEAD.saturating_add(1)))
}

/// [`Runner::lag_bound`] for slices of `slice` bytes and `pending` bytes staged ahead.
fn lag_bound(slice: u64, pending: u64) -> Duration {
    let slice = slice.max(1);
    let profile = Profile::DEFAULT;
    let bytes = slice
        .saturating_mul(2)
        .saturating_add(crate::budget::PER_FILE);
    let per_slice = profile
        .remote
        .micros(crate::cost::REQUESTS_PER_PUT, bytes)
        .saturating_add(profile.staging.micros(crate::cost::REQUESTS_PER_PUT, bytes));
    let ticks = priced_ticks(slice, pending);
    let open = profile
        .remote
        .micros(crate::cost::BASE_REQUESTS, 0)
        .saturating_add(profile.staging.micros(crate::cost::BASE_REQUESTS, 0));
    Duration::from_micros(per_slice.saturating_mul(ticks).saturating_add(open))
        .saturating_add(Duration::from_secs(1))
}

#[cfg(test)]
mod tests {
    use lsr_core::conformance::block_on;
    use lsr_core::{ObjectStore, StoreError, Upload, WriteMode};

    use super::*;
    use crate::testkit::fkey;

    fn staged(txid: u64) -> FileKey {
        FileKey::staged(Txid::new(txid).unwrap())
    }

    /// A refused upload of `key`, begun and answered at these places.
    fn refusal(key: FileKey, open: u64, begun_seq: u64, answered_seq: u64) -> CreateOnlyRefusal {
        CreateOnlyRefusal {
            key,
            open,
            begun_seq,
            answered_seq,
            bytes: 100,
        }
    }

    /// Commits `upload`, which the store must refuse for its create-only condition.
    fn assert_refused(upload: impl Upload) {
        let refused = block_on(upload.commit()).unwrap_err();
        assert!(
            matches!(refused, StoreError::CreateOnlyUnsupported { .. }),
            "{refused:?}"
        );
    }

    /// The ids [`unforeseen`] gives, each with whether it is the process's first.
    fn excused(refusals: &[CreateOnlyRefusal], process: u64, from: u64) -> Vec<(bool, u64)> {
        unforeseen(refusals, process, from)
            .map(|(first, refusal)| (first, refusal.open))
            .collect()
    }

    /// The waste judge and the clean-attempt judge excuse the process's first refused upload and
    /// one begun before its answer, and nothing after: an upload begun create-only once the
    /// answer was in is refused for the engine's own mistake (docs/decisions/D769.md).
    #[test]
    fn only_a_refusal_no_engine_could_foresee_is_excused() {
        let (sent, merged) = (staged(3), fkey(1, 1, 2));
        // Uploads 1 and 2 were in flight when 1 was refused; 3 was begun after that answer.
        let refusals = [
            refusal(sent, 1, 10, 12),
            refusal(merged, 2, 11, 14),
            refusal(merged, 3, 13, 15),
        ];
        assert_eq!(excused(&refusals, 0, 0), [(true, 1), (false, 2)]);
        // The first refusal came before the tail: the one in flight then is still excused.
        assert_eq!(excused(&refusals, 0, 1), [(false, 2)]);
        assert!(excused(&refusals, 0, 2).is_empty());
        // An upload begun right after the answer, with nothing between them, is not excused.
        let next = [refusal(sent, 1, 10, 12), refusal(merged, 2, 13, 14)];
        assert_eq!(excused(&next, 0, 0), [(true, 1)]);
        // Each process asks again: a new one's first refusal is its own, and says nothing of
        // the refusals before it.
        assert_eq!(excused(&refusals, 2, 0), [(true, 3)]);
        assert!(excused(&refusals, 3, 0).is_empty());
    }

    /// The engine sends one staged file and one merge's output at a time, so of the uploads begun
    /// before the first answer one besides the first is excused, and only the other kind's: an
    /// engine that opened more than it may is failed for their bytes.
    #[test]
    fn a_third_upload_in_flight_at_the_first_refusal_is_not_excused() {
        let (sent, merged) = (staged(3), fkey(1, 1, 2));
        let three = |keys: [FileKey; 3]| {
            let [one, two, three] = keys;
            [
                refusal(one, 1, 10, 13),
                refusal(two, 2, 11, 14),
                refusal(three, 3, 12, 15),
            ]
        };
        let third_merged = three([sent, merged, fkey(2, 1, 2)]);
        assert_eq!(excused(&third_merged, 0, 0), [(true, 1), (false, 2)]);
        // The one place beside the first was taken before the tail, so the tail has none left.
        assert!(excused(&third_merged, 0, 2).is_empty());
        let third_sent = three([merged, sent, staged(4)]);
        assert_eq!(excused(&third_sent, 0, 0), [(true, 1), (false, 2)]);
        // Two of one kind are never both in flight, whichever was refused first.
        let two_sent = three([sent, staged(4), merged]);
        assert_eq!(excused(&two_sent, 0, 0), [(true, 1), (false, 3)]);
        let two_merged = three([merged, fkey(2, 1, 2), sent]);
        assert_eq!(excused(&two_merged, 0, 0), [(true, 1), (false, 3)]);
        // The initial base is a staged file sent to the snapshot level.
        let base = fkey(9, 1, 1);
        let beside_base = |key| [refusal(base, 1, 10, 12), refusal(key, 2, 11, 13)];
        assert_eq!(excused(&beside_base(merged), 0, 0), [(true, 1), (false, 2)]);
        // The same transaction's file twice is two sends of the upload task, at either level.
        for again in [base, staged(1)] {
            assert_eq!(excused(&beside_base(again), 0, 0), [(true, 1)], "{again:?}");
        }
    }

    /// On a store without conditional writes a level-0 file begun before a merge's output was
    /// refused is refused too, and the answered attempt that ends on it is excused, counted apart
    /// from the process's first. An upload begun after the first answer is not
    /// (docs/decisions/D769.md), nor is an attempt that ends on anything but the cause.
    #[test]
    fn a_clean_attempt_may_end_on_a_refusal_in_flight_at_the_first() {
        let opts = crate::Opts {
            no_create_only: true,
            ..crate::Opts::default()
        };
        let mut runner = Runner::configured(crate::Seed::new(1), &opts);
        let begin = |runner: &Runner, key: FileKey| {
            let at = Timestamp::from_unix_millis(5);
            block_on(runner.w.remote.begin_upload(&key, at, WriteMode::New)).unwrap()
        };
        let merged = begin(&runner, fkey(1, 1, 2));
        let sent = begin(&runner, staged(3));
        assert_refused(merged);
        assert_eq!(runner.newest_refusal_unforeseen(), Some(true));
        let after = begin(&runner, staged(4));
        assert_refused(sent);
        let in_flight = runner.newest_refusal_unforeseen();
        assert_eq!(in_flight, Some(false));
        assert_refused(after);
        let foreseen = runner.newest_refusal_unforeseen();
        assert_eq!(foreseen, None, "begun after the first answer");

        let at = runner.now();
        let ended = Event::Degraded {
            task: Task::Upload,
            cause: DegradedCause::ConditionalWritesUnsupported,
            since: at,
            until: at,
        };
        let counted = "liveness.clean_attempt_create_only_refused_in_flight";
        let judged = runner.judge_clean_attempt(Some(&ended), None, in_flight);
        assert!(matches!(judged, Ok(None)));
        assert_eq!(runner.report.reach.get(counted), 1);
        let first = "liveness.clean_attempt_create_only_refused";
        assert_eq!(runner.report.reach.get(first), 0);
        for (event, unforeseen) in [(&ended, foreseen), (&Event::Idle, in_flight)] {
            let judged = runner.judge_clean_attempt(Some(event), None, unforeseen);
            assert!(judged.is_err(), "{event:?}, {unforeseen:?}");
        }
        assert_eq!(runner.report.reach.get(counted), 1);
    }

    /// Six commits of two frames under one snapshot may add twelve frames to the WAL and no more.
    /// The first commit after the snapshot may still find them; the one after that may not.
    #[test]
    fn the_wal_may_grow_by_each_commit_under_a_snapshot_and_shrinks_after_it() {
        let mut under = UnderSnapshot::default();
        for commits in 1..=6 {
            under.commit(true);
            assert_eq!(under.bound(), wal_bound() + 2 * commits);
            under.judged(true);
        }
        under.commit(false);
        assert_eq!(under.bound(), wal_bound() + 12);
        under.judged(false);
        under.commit(false);
        assert_eq!(under.bound(), wal_bound());
    }

    /// A staged file that is held nowhere now, past the replica's newest id, was deleted without
    /// being sent (a takeover rebuilds the files past the replica's tip under lower ids), so its
    /// id says nothing of what came before a commit: one that stays, unchanged, or that the
    /// replica covers, still does.
    #[test]
    fn a_staged_file_held_nowhere_no_longer_counts_as_before() {
        let (kept, gone) = (staged(0x6e), staged(0x69));
        let mut before = Before::new(Txid::new(0x66), vec![(kept, 7), (gone, 8)]);
        let held = |key: &FileKey| if *key == kept { vec![7] } else { Vec::new() };
        assert_eq!(before.newest(held, Txid::new(0x68)), Txid::new(0x6e));
        let mut before = Before::new(Txid::new(0x66), vec![(gone, 8)]);
        assert_eq!(
            before.newest(|_| Vec::new(), Txid::new(0x68)),
            Txid::new(0x66)
        );
        let mut before = Before::new(Txid::new(0x66), vec![(gone, 8)]);
        assert_eq!(
            before.newest(|_| Vec::new(), Txid::new(0x69)),
            Txid::new(0x69)
        );
    }

    /// Two tasks fail in a row: the upload's second wait is its long doubling one, then the
    /// maintenance level's wait is short. The window starts again at the long one; counting
    /// from the short one judged a commit the engine was still owed 50 seconds for.
    #[test]
    fn a_later_fault_with_a_shorter_wait_leaves_the_window_at_the_longer_wait() {
        let at = |millis: i64| Timestamp::from_unix_millis(1_700_000_000_000 + millis);
        let retrying = |millis| Event::Retrying {
            waits: lsr_core::Waits::Task(lsr_core::Task::Upload),
            fault: lsr_core::Fault::StoreTransient,
            until: at(millis),
        };
        let now = at(1_000);
        let began = window_start(at(0), Some(&retrying(64_000)), now);
        assert_eq!(began, at(64_000));
        assert_eq!(
            window_start(began, Some(&retrying(10_000)), now),
            at(64_000)
        );
        assert_eq!(window_start(began, Some(&Event::Idle), now), at(64_000));
        // A wait that ended, or no wait: the window starts now, never earlier than it began.
        assert_eq!(window_start(at(0), Some(&retrying(500)), now), now);
        assert_eq!(window_start(at(0), None, now), now);
    }

    /// An upload that landed and answered with an error leaves the task in a 64 s backoff when
    /// the commit it belonged to has reached the replica. The next commit begins inside the wait:
    /// its window starts where the wait ends, and a commit after the wait starts at once.
    #[test]
    fn a_wait_left_by_one_commit_holds_the_window_of_the_next() {
        let at = |millis: i64| Timestamp::from_unix_millis(1_700_000_000_000 + millis);
        let retrying = Event::Retrying {
            waits: lsr_core::Waits::Task(lsr_core::Task::Upload),
            fault: lsr_core::Fault::StoreTransient,
            until: at(64_000),
        };
        let held = window_start(at(0), Some(&retrying), at(1_000));
        assert_eq!(window_start(held, None, at(18_000)), at(64_000));
        assert_eq!(window_start(held, None, at(70_000)), at(70_000));
    }

    /// The attempts budget of a rate-of-failures tail leaves a correct engine, retrying at the cap
    /// with every request of an attempt failing at the worst drawn rate, a miss of under one run
    /// in a million. The arithmetic of [`RATE_TAIL_ATTEMPTS`] rests on the retry cap and the
    /// ticks being a second each.
    #[test]
    fn the_rate_budget_leaves_a_correct_engine_a_negligible_miss() {
        assert_eq!(lsr_core::MAX_BACKOFF, Duration::from_secs(300));
        assert_eq!(RATE_TAIL_TICKS, RATE_TAIL_ATTEMPTS * 300);
        let requests = i32::try_from(lsr_core::Level::ALL.len())
            .unwrap_or(i32::MAX)
            .saturating_add(i32::try_from(crate::cost::REQUESTS_PER_PUT).unwrap_or(i32::MAX));
        let worst = f64::from(crate::generate::MAX_FAIL_PER_MILLE) / 1000.0;
        let success = (1.0 - worst).powi(requests);
        let miss = |attempts: u32| (1.0 - success).powi(i32::try_from(attempts).unwrap_or(0));
        assert!(
            miss(RATE_TAIL_ATTEMPTS) < 1e-6,
            "{}",
            miss(RATE_TAIL_ATTEMPTS)
        );
        assert!(miss(TAIL_TICKS / 300) > 0.1, "the old budget was too short");
    }

    /// A tick the cost judge allows (its base requests on each store, `cost::Allowance::requests`)
    /// must fit the lag bound whatever the slice: the tick that opens a job's inputs is one
    /// of the window's ticks. Without the term, a 256-byte slice's bound for a single 200-byte
    /// commit was 1,797 ms and a tick that opened 216 small inputs took 2,254 ms.
    #[test]
    fn the_lag_bound_covers_one_tick_at_its_base_allowance() {
        let profile = Profile::DEFAULT;
        let base = Duration::from_micros(
            profile
                .remote
                .micros(crate::cost::Allowance::requests(0, 0), 0)
                .saturating_add(
                    profile
                        .staging
                        .micros(crate::cost::Allowance::requests(0, 0), 0),
                ),
        );
        for slice in [1, 256, 64 << 10, 1 << 20] {
            assert!(lag_bound(slice, 200) >= base, "slice {slice}");
        }
    }
}
