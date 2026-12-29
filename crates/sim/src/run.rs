//! The run loop: one seed, one history, one verdict.
//!
//! [`run`] builds a [`World`] and an [`Actor`], applies each operation of the
//! seed's history in order, and judges the replica at every `Restore`, after
//! every drain and once at the end. The actor is driven the way an application would
//! drive it: each tick's future goes through [`World::run_tick`], the clock
//! follows the `Next` it returns, and a crash drops the actor and builds a new
//! one. A failure names the seed and the step; [`crate::shrink`] cuts it down to the
//! operations that matter.

use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use lsr_core::{
    Actor, ActorConfig, AppCheckpoints, CheckpointConfig, Clock, DegradedCause, Entropy, Env,
    Event, Fault, FileKey, MAX_BACKOFF, Maintenance, Next, RetentionMode, SeededEntropy, StopCause,
    SyncConfig, Task, Tick, UploadConfig,
};
use lsr_ltx::{PageNo, PageSize, Timestamp, Txid};
use lsr_wal::{Salts, WalOffset};

use crate::clock::ClockLaw;
use crate::crash_law::CrashLaw;
use crate::failstop::{FailStopJudge, Fired, fired};
use crate::forcing::Forcing;
use crate::generate::{
    AfterRestart, EnvFault, MetaOp, Op, RemoteOp, Target, WalOp, Weights, history,
};
use crate::oracle::{
    Bound, SecondReads, Violation, Windows, bug_fault, judge_level_put_own, judge_put,
    judge_rereads, within,
};
use crate::reach::{Reach, variant};
use crate::resources::{
    CheckpointTally, CountingCheckpointer, Limits, Rest, SendTurns, TickStats, delta, memory,
    per_tick,
};
use crate::scenario::{CauseKind, FaultKind};
use crate::seed::{Seed, replay_line};
use crate::sqlite::{AutoTally, CrashKind, InTickSite, ReaderId};
use crate::world::{CrashPlan, StagedCopy, StagedEditError, TickEnd, World};

/// Ticks a drain may take before it counts as stuck.
const DRAIN_TICKS: u32 = 10_000;

/// The most bytes LZ4 writes for a block of `bytes` it cannot compress: the input, one length
/// byte per 255 literals and the block's last sequence (the LZ4 block format's bound).
fn lz4_bytes_at_most(bytes: u64) -> u64 {
    bytes.saturating_add(bytes / 255).saturating_add(16)
}

/// The most bytes an LTX file of `pages` pages of `page` bytes takes: the header; per page its
/// six-byte header, a block length, LZ4's worst block and a page-index entry of three varints
/// (at most 5, 10 and 5 bytes); the end-of-pages marker, the index's terminator and its tail.
fn ltx_bytes_at_most(pages: u64, page: u64) -> u64 {
    let per_page = lz4_bytes_at_most(page).saturating_add(6 + 4 + 20);
    let fixed =
        u64::try_from(lsr_ltx::HEADER_LEN + 6 + 1 + lsr_ltx::INDEX_TAIL_LEN).unwrap_or(u64::MAX);
    pages.saturating_mul(per_page).saturating_add(fixed)
}

/// The slices a file of `bytes` takes: every slice but its last sends a full slice of bytes.
fn slices_of(bytes: u64, slice: u64) -> u64 {
    bytes.div_ceil(slice.max(1))
}

/// The most ticks one drain may spend sending new bytes, each a slice of a file: for each staged
/// file, one per slice of it and one more. On top come the WAL the drain still has to stage
/// (each frame's page at LZ4's worst, with room for its LTX header, and one more slice per frame,
/// as each frame may end a file), and a snapshot of the whole database, which a drain may have
/// to write.
fn slices_to_drain(slice: u64, page: u64, db_pages: u64, frames: u64, staged: &[u64]) -> u64 {
    let db = ltx_bytes_at_most(db_pages, page);
    let wal = frames.saturating_mul(lz4_bytes_at_most(page).saturating_add(64));
    staged
        .iter()
        .copied()
        .chain([db, wal])
        .map(|bytes| slices_of(bytes, slice).saturating_add(1))
        .fold(frames, u64::saturating_add)
}

/// The single-id level-0 key for `tip` in `stored`, the one a boot reads back (as the engine's
/// `listed_tail` picks it), when `damaged` names it and `torn` says its stored bytes do not
/// decode whole; `None` otherwise. The store's record alone is not enough: it keeps a key it
/// damaged once after a whole write over it and after the key is gone (docs/decisions/D478.md).
fn torn_tip(
    tip: Txid,
    stored: &[FileKey],
    damaged: &[FileKey],
    torn: impl Fn(&FileKey) -> bool,
) -> Option<FileKey> {
    let tail = if tip == Txid::MIN && !stored.contains(&FileKey::staged(tip)) {
        FileKey::snapshot(tip)
    } else {
        FileKey::staged(tip)
    };
    (stored.contains(&tail) && damaged.contains(&tail) && torn(&tail)).then_some(tail)
}

/// Times one drain may be asked again. Each restart boots and settles, so a drain that never
/// ends would take the tick limit far too long to reach.
const DRAIN_RESTARTS: u64 = 100;
/// What a tick that reports Idle but asks for another at once costs in virtual
/// time: the driver's loop is not free, and the retry waits it spins through
/// last seconds (a retry wait answers `Idle` with `Next::Now`).
const SPIN_STEP: Duration = Duration::from_millis(50);
/// What a tick that found its upload waiting for a part costs in virtual time: about what a
/// part's request takes, and far below every wait the engine keeps.
const PART_STEP: Duration = Duration::from_millis(1);
/// The WAL bytes a sync step stops at: small, so a step often splits a backlog.
const SYNC_CAP: u64 = 1 << 14;
/// How long a drain the run begins may take.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
/// Frames at which the engine truncates.
const TRUNCATE_PAGES: u32 = 32;
/// Frames at which the engine runs a passive checkpoint.
pub(crate) const PASSIVE_PAGES: u32 = 8;
/// The first page size of every run.
const FIRST_PAGE_SIZE: u32 = 512;
/// The first database size of every run, in pages.
const FIRST_DB_PAGES: u32 = 8;

/// A run that broke a property.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// The seed.
    pub seed: Seed,
    /// The operation being applied; the history's length for a failure in the
    /// final drain or check.
    pub step: u32,
    /// The history length that reproduces the failure: one past the failing
    /// step, or the whole history for a failure in the final drain or check.
    pub steps: u32,
    /// What broke.
    pub violation: Violation,
    /// The operations and ticks up to the failure, when the run was asked to
    /// trace.
    pub trace: Vec<String>,
}

impl Failure {
    /// The message a failing test prints: the failure, then how to replay it in
    /// `steps` operations.
    #[must_use]
    pub fn message(&self, steps: u32) -> String {
        self.told(&replay_line(self.seed, Some(steps)))
    }

    /// [`Self::message`] with `replay` as the line that replays it, for a run under another mix
    /// than a bare replay's.
    #[must_use]
    pub fn told(&self, replay: &str) -> String {
        format!(
            "seed 0x{} failed at step {}: {}\nreplay: {replay}",
            self.seed, self.step, self.violation
        )
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message(self.steps))
    }
}

/// What the engine or the oracle did that a scenario can expect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Seen {
    /// A tick's event.
    Event(Event),
    /// A tick that stopped the engine.
    Stop(StopCause),
    /// A task that was degraded is not any more: its work succeeded on the
    /// same engine, with no restart between.
    Recovered(Task),
    /// A snapshot file was staged, taking this transaction.
    Snapshot(Txid),
    /// The oracle judged the replica and found nothing wrong.
    Oracle,
    /// A tick ran: the clock when it began, and the calls it made to the
    /// replica. Recorded before the tick's own event.
    Tick {
        /// The clock when the tick began.
        at: Timestamp,
        /// List, read, begin, commit and delete calls to the replica.
        remote_calls: u64,
        /// How many of them were listings.
        remote_lists: u64,
    },
}

/// What a passing run did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunReport {
    /// Operations applied.
    pub steps: u32,
    /// Ticks the actor ran, crashed ones included.
    pub ticks: u32,
    /// Crashes of either kind.
    pub crashes: u32,
    /// Power losses among them.
    pub power_losses: u32,
    /// Drains the operator asked for.
    pub shutdowns: u32,
    /// How each drain asked to end with a level-9 snapshot (`Op::ShutdownWithSnapshot`)
    /// ended it, in order.
    pub final_snapshots: Vec<lsr_core::FinalSnapshot>,
    /// Each drain its deadline cut, in order.
    pub cut_drains: Vec<CutDrain>,
    /// How each drain asked to end with a retention pass (`Op::ShutdownWithRetention`) ended
    /// it, in order.
    pub final_retentions: Vec<lsr_core::FinalRetention>,
    /// Commits the app made inside a tick, before a checkpoint's barrier.
    pub commits_in_tick: u32,
    /// Oracle restores of the whole replica.
    pub checks: u32,
    /// The longest the WAL grew, in frames.
    pub max_wal_frames: u32,
    /// Idle ticks that asked to run again at once: a real driver would spin on
    /// them. Each costs the virtual clock `SPIN_STEP`.
    pub spins: u32,
    /// Each operation, when the run was asked to trace.
    pub trace: Vec<String>,
    /// Each event, stop and oracle verdict in order, when the run was asked to
    /// record them.
    pub seen: Vec<Seen>,
    /// Every commit and delete the replica accepted, when the run was asked to
    /// record.
    pub remote_events: Vec<crate::store::RecorderEvent>,
    /// The replica's call counts after each operation, when the run was asked to record:
    /// what one stretch of a history cost, for the request budgets Go's code fixes.
    pub remote_counts: Vec<crate::store::RecorderCounts>,
    /// Every commit and delete staging accepted, when the run was asked to
    /// record.
    pub staging_events: Vec<crate::store::RecorderEvent>,
    /// The replica's objects a corrupt publish changed, when the run was
    /// asked to record.
    pub remote_damaged: Vec<lsr_core::FileKey>,
    /// The replica's objects a commit published and then reported as failed
    /// or wrong (the engine may delete them as untrusted), when the run was
    /// asked to record.
    pub remote_rejected: Vec<lsr_core::FileKey>,
    /// What every engine of the run saw of the app's checkpoints.
    pub app_checkpoints: AppCheckpoints,
    /// The app's automatic checkpoints, as the model counted them.
    pub app_autocheckpoints: AutoTally,
    /// What the run reached, by name; see [`crate::reach`].
    pub reach: Reach,
    /// Each change of the engine's fail-stop trip, with the time of the tick that made it
    /// (`crate::failstop`).
    pub trips: Vec<(Timestamp, Option<lsr_core::Trip>)>,
    /// How many of [`Self::trips`] the history's own operations made, before the final drain:
    /// a drain that rebuilds the engine clears its clock whatever the clock would have done.
    pub trips_in_history: usize,
}

/// What a run may be told besides its seed.
#[derive(Clone, Debug, Default)]
pub struct Opts {
    /// A violation to raise just before this step, to test the shrinker.
    pub plant: Option<(u32, Violation)>,
    /// Record each operation in [`RunReport::trace`].
    pub trace: bool,
    /// Record what the engine and the oracle did in [`RunReport::seen`].
    pub record: bool,
    /// The scenario's persistent fault is expected: a stop for it ends the
    /// run's ticks, and a task it keeps degraded ends a drain or the idle
    /// check, without being a bug.
    pub allow_stop: bool,
    /// Whether the engine's retention deletes, from the first boot; the
    /// default enforces it, as Go does.
    pub retention: RetentionMode,
    /// Switches retention just before this step: on the running engine, as
    /// an operator would, and for every engine booted after it.
    pub switch_retention: Option<(u32, RetentionMode)>,
    /// The operations were drawn, not written: a step with nothing to act on
    /// is skipped, and the model is checked against SQLite's rules before
    /// every step.
    pub drawn: bool,
    /// With `drawn`, a power loss keeps the block law's draw instead of a
    /// drawn prefix ([`Weights::block_crash_law`]).
    pub block_crash_law: bool,
    /// With `drawn`, the disk lies about the engine's fsync of the WAL from
    /// the start ([`Weights::lying_wal_sync`]).
    pub lying_wal_sync: bool,
    /// What the app does after each restart ([`Weights::after_restart`]).
    pub after_restart: AfterRestart,
    /// How the clock moves between reads inside a tick
    /// ([`Weights::clock_law`]).
    pub clock_law: ClockLaw,
    /// Holds run a drawn sub-history and span restarts ([`Weights::overlap`]).
    pub overlap: bool,
    /// One-shot store faults drawn inside an overlapping hold come from the whole error domain
    /// ([`Weights::error_domain`]).
    pub error_domain: bool,
    /// Staging is the directory store on the in-memory filesystem ([`Weights::staging_fs`]).
    pub staging_fs: bool,
    /// The engine's TRUNCATE threshold, when not the usual ([`Weights::truncate_pages`]).
    pub truncate_pages: Option<NonZeroU32>,
    /// The bytes of staged files the engine sends in one tick, when not its own
    /// ([`Weights::slice_bytes`]).
    pub slice_bytes: Option<NonZeroU64>,
    /// The database's pages when the run begins, when not the usual eight: the large
    /// profile's tens of thousands, so a snapshot or a compaction input is many slices.
    pub first_db_pages: Option<NonZeroU32>,
    /// Each tick's I/O moves the clock on by what it costs at these prices
    /// ([`crate::cost`]); `None`, the default, leaves the clock to the engine's waits. Every
    /// tick is judged against the bound at [`crate::cost::Profile::DEFAULT`] either way, and
    /// the healthy tail at the end of every run is always charged.
    pub cost: Option<crate::cost::Profile>,
    /// The process dies right after every tick in which an injected fault fired
    /// ([`Weights::kill_after_fault`]).
    pub kill_after_fault: bool,
    /// The replica is the S3 store over its in-memory bucket ([`Weights::remote_s3`]).
    pub remote_s3: bool,
    /// With `remote_s3`, the store sends in parts ([`Weights::remote_parts`]).
    pub remote_parts: Option<crate::remote::Parts>,
    /// The replica's store has no conditional writes ([`Weights::no_create_only`]).
    pub no_create_only: bool,
    /// Which judges run: the oracle, the history judge, or both (the default).
    pub judges: Judges,
    /// Which SQLite the engine runs against: the rule model by default.
    pub sqlite: crate::side::SideMaker,
    /// Each replica request's latency is drawn from a heavy tail and the run is charged for its
    /// I/O ([`Weights::latency_tail`]).
    pub latency_tail: bool,
    /// The replicator holds the application's writes under this fail-stop setting
    /// (`run/write_gate.rs`); `None`, the default, runs no write gate.
    pub write_gate: Option<lsr_core::IfReplicationStops>,
    /// The maintenance schedule, when not Go's defaults ([`Weights::ladder`]).
    pub ladder: Option<crate::ladder::Ladder>,
    /// Conditions that never heal, held through the commits before the healthy tail and each
    /// held to its row of the table ([`Weights::permanent`]); empty, the default, runs none.
    pub permanent: Vec<Condition>,
    /// A restore is polled up to this many times before each tick, so it lives across the
    /// ticks that compact and delete under it ([`Weights::restore_polls`]); 0, the default,
    /// runs none.
    pub restore_polls: u8,
    /// How many files the run's restores may apply before its checks are thinned: until then every
    /// check judges every restore point, and after that one in [`FULL_ONE_IN`] does and the others
    /// judge `Latest` and a few instants. The checks that end a history are always full. `None`,
    /// the default, thins nothing (`docs/decisions/D697.md`).
    pub restore_budget: Option<std::num::NonZeroU64>,
    /// One restore the test places itself (start, target and polls), instead of the drawn ones;
    /// `None`, the default, places none.
    pub restore_script: Option<ScriptedRestore>,
    /// Pinned Go restores a dump of the replica at the end of the run, and its pages are judged
    /// ([`crate::go_judge`]); `None`, the default, runs no process.
    pub go: Option<crate::go_judge::GoJudge>,
}

/// Which judges a run consults. Both by default; one alone measures what it catches unaided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Judges {
    /// The oracle ([`crate::oracle`]): restores judged through the engine's WAL origins.
    pub oracle: bool,
    /// The history judge ([`crate::history`]): restores judged by content alone.
    pub history: bool,
}

impl Default for Judges {
    fn default() -> Self {
        Self {
            oracle: true,
            history: true,
        }
    }
}

/// The configuration every run gives the actor.
#[must_use]
pub fn actor_config() -> ActorConfig {
    ActorConfig {
        sync: SyncConfig {
            cap: NonZeroU64::new(SYNC_CAP),
        },
        checkpoint: CheckpointConfig {
            interval: Some(Duration::from_secs(60)),
            min_pages: NonZeroU32::new(PASSIVE_PAGES),
            truncate_pages: NonZeroU32::new(TRUNCATE_PAGES),
        },
        // The swarm ticks on its own schedule and wants every tick to stage what it finds.
        sync_interval: Duration::ZERO,
        upload: UploadConfig::default(),
        maintenance: Maintenance::go_default(),
        retry_interval: Duration::from_secs(1),
    }
}

fn windows(maintenance: &Maintenance) -> Windows {
    Windows {
        snapshots: maintenance.snapshot_retention(),
        level_zero: match maintenance.l0_retention() {
            lsr_core::L0Retention::After(window) => Some(window),
            lsr_core::L0Retention::Keep => None,
        },
    }
}

/// Delete calls to the replica that make a run on a compressed ladder one that lived its
/// retention: more than one pass, so the second works on what the first left.
const LIVED_RETENTION_PASSES: u64 = 3;

/// What one actor step came to.
#[derive(PartialEq, Eq)]
enum Step {
    Ran,
    /// A task kept trying a persistent fault.
    Degraded(DegradedCause),
    /// A drain finished, naming the newest transaction on the replica.
    Drained(Option<Txid>),
    Stopped(StopCause),
    Crashed,
}

struct Runner {
    w: World,
    actor: Actor,
    // The S3 replica's refusals judged so far: provider faults fired, delete keys refused, and
    // every other store fault fired (one may mask a refusal in the same tick).
    denials_seen: (usize, u64, u64),
    /// The replica's second reads of staged files that a tick has been judged for.
    rereads_judged: SecondReads,
    /// Whether the engine had not booted when the refusal judge last took its baseline:
    /// the phase in which the start-up sweep of open uploads runs.
    denials_unbooted: bool,
    /// A refusal of a part that was still in flight when its tick ended, with the file its upload
    /// was writing, which the engine learns of when the step that owns that file next polls it
    /// (`docs/decisions/D233.md`, D340, D464): owed a report, or overtaken by a stop or a crash.
    denial_in_flight: Vec<remote_s3::CarriedPart>,
    /// How many commits the replica's recorder had counted refused as create-only when the
    /// refusal judge's tick began: a store without conditional writes answering one in the tick
    /// is a failure the upload step may report before a carried refusal.
    create_only_seen: u64,
    /// The object-level fault hits of the replica's store and of staging when the refusal
    /// judge's tick began.
    fault_hits_seen: [Vec<(lsr_core::StoreOp, crate::store::FaultShape, u32)>; 2],
    /// How many requests the S3 wire had seen when the refusal judge's tick began.
    requests_seen: usize,
    // What each task stood degraded with when the refusal judge's tick began: a standing
    // degradation says nothing of a request refused after it.
    degraded_before: Vec<(lsr_core::Task, lsr_core::Degraded)>,
    // Every read of the replica lies: a [`Hold::LyingReads`] is in place.
    reads_lying: bool,
    rng: SeededEntropy,
    // The other writer's draws (`crate::go_writer`): its own stream, so a run without it draws
    // the same as before.
    go_rng: SeededEntropy,
    // What the running engine was told it put, for what another writer's put over it owes.
    engine_known: crate::go_writer::EngineKnown,
    // The replica recorder's count of level-0 uploads begun when the running process started:
    // the puts it sent are those after (`Runner::go_owed`).
    level_zero_begun_at_boot: usize,
    /// The input the last tick's merge could not take, as the engine named it
    /// (`Event::CorruptInput`).
    corrupt_input: Option<FileKey>,
    /// The file before it, when the engine said that the input does not continue that one.
    corrupt_previous: Option<FileKey>,
    /// The replica keys the engine read since its last maintenance event or boot: the inputs of
    /// a merge still under way among them.
    job_reads: std::collections::BTreeSet<FileKey>,
    /// The replica keys found damaged at the end of a tick, or whose reads lied in one, since the
    /// maintenance job under way began. A sliced merge reads an input some ticks before it
    /// decodes it and names it corrupt.
    job_damage: std::collections::BTreeSet<FileKey>,
    /// [`Self::job_reads`] as the tick that named [`Self::corrupt_input`] left them: the refused
    /// merge's inputs.
    corrupt_reads: std::collections::BTreeSet<FileKey>,
    /// Where the replica's recorder stood when a late put armed the history judge's excuse onto
    /// its content (`docs/decisions/D460.md`): any put or delete logged after it ends the excuse.
    excused_to_from: Option<usize>,
    /// The replica recorder's count of create-only refusals when the current process started:
    /// each process may meet one (`docs/decisions/D440.md`).
    create_only_refused_at_boot: u64,
    // The running engine was up when the other writer started, and has not booted since: each
    // of its whole listings owes the stop (`Runner::judge_go_owed`).
    go_watch: bool,
    // Where an in-tick commit lands under the each-read clock law.
    sites: SeededEntropy,
    // What each step of an overlapping hold does ([`Opts::overlap`]); its own stream, so the
    // runner's other draws are the same with or without it.
    overlap: Option<SeededEntropy>,
    // Whether the one-shot store faults of an overlapping hold draw from the whole domain.
    error_domain: bool,
    // The engine's TRUNCATE threshold, when the run sets one ([`Opts::truncate_pages`]).
    truncate_pages: Option<NonZeroU32>,
    // A tick's bytes of staged files, when the run sets them ([`Opts::slice_bytes`]).
    slice_bytes: Option<NonZeroU64>,
    // The prices each tick's I/O moves the clock by, when it does ([`Opts::cost`]).
    cost: Option<crate::cost::Profile>,
    // The maintenance schedule every boot runs and the retention oracle judges against
    // ([`Opts::ladder`]).
    maintenance: Maintenance,
    // What this boot may still spend past a tick's bound (`crate::cost::Spare`).
    spare: crate::cost::Spare,
    // Each replica request's latency factor is drawn from this stream, when the run has a
    // latency tail ([`Opts::latency_tail`]): its own, so the runner's other draws stay.
    latency: Option<SeededEntropy>,
    // How many times slower than its price the staging disk is, while a
    // [`crate::Hold::SlowStaging`] holds.
    slow_staging: Option<u16>,
    // What the write barrier was held across (`crate::barrier`).
    barrier: crate::barrier::BarrierWatch,
    // The WAL's end at the engine's last read of it in the last tick; `None` when it read none.
    wal_read: Option<crate::barrier::WalEnd>,
    // The healthy tail is running (`run::tail`): every tick is charged.
    tail: bool,
    // How the S3 replica sends in parts, when it does ([`Opts::remote_parts`]).
    parts: Option<crate::remote::Parts>,
    turns: SendTurns,
    spilled: Vec<(PageNo, Vec<u8>)>,
    /// A freshly started driver has not seen the WAL yet, so it ticks once more
    /// before it believes a wait on a WAL change.
    unwatched: bool,
    readers: Vec<ReaderId>,
    tally: CheckpointTally,
    last_polls: u32,
    staging_seen: usize,
    max_tx_pages: u64,
    report: RunReport,
    trace: bool,
    /// When the last tick asked to be called again.
    rest: Rest,
    record: bool,
    allow_stop: bool,
    /// The replica recorder's length at the last unguarded-replace judgment (`run::create_only`).
    unguarded_seen: usize,
    /// Each request kept to land late, oldest first, as the runner saw it sent
    /// (`run::create_only`).
    late_sent: Vec<create_only::LateSent>,
    /// The replica recorder's positions a late request filled, with what the runner saw when it
    /// was sent; kept until the puts there are judged.
    late_landed: Vec<(std::ops::Range<usize>, create_only::LateSent)>,
    /// How many processes the run has started; names the process that sent a late request.
    processes: u32,
    /// Each level-0 key a request an earlier process sent put when it landed late
    /// ([`Self::own_late_stop`]).
    own_late: Vec<create_only::OwnLate>,
    /// Each level-0 key whose staged copy an outside hand took (a deletion, a wipe, a backup put
    /// back) or the disk damaged, in order; never the engine's own delete
    /// (docs/decisions/D685.md, D697.md).
    copies_lost: Vec<FileKey>,
    /// The newest process that booted without staged copies of what earlier processes put: its
    /// boot cause says staging was empty, damaged, or held files the WAL could not vouch for.
    /// Kept across restarts: a later process that boots from the staging that process left holds
    /// no copies of what the processes before it put either (docs/decisions/D407.md).
    staging_lost_at: Option<u32>,
    /// Level-0 keys a late request put after this process booted, sent by a process older than
    /// the newest boot without staged copies (`Self::staging_lost_at`).
    /// Nothing this process can read tells such a file from another writer's
    /// (`run::create_only`, docs/decisions/D399.md).
    late_from_earlier: Vec<FileKey>,
    /// The same puts, kept across restarts for the page-size check ([`Self::late_first_file`]).
    late_unseen: Vec<create_only::LateUnseen>,
    /// The running process stopped for another writer while such a late file stood
    /// (`run::create_only`): the stop is right, and it stays right while the engine stays stopped.
    late_stop_excused: bool,
    /// Whether retention deletes, for the running engine and the next boot.
    retention: RetentionMode,
    /// Which tasks the current engine reported degraded after its last tick.
    degraded: [bool; 5],
    /// The latest time the current engine has been told: its retry waits are
    /// measured from it, since an earlier reading is clamped.
    latest: Option<Timestamp>,
    // After the clock stepped back, the engine's own time held for the reading and then ran on
    // at the clock's rate, so it stays ahead of the clock by the sum of the steps back: a retry
    // wait the engine sets from its own time is judged with that lead, for the life of the
    // engine.
    lead: u64,
    saved: Option<StagedCopy>,
    /// The takeover record an operator's `lsr trust-local` left in the meta
    /// directory ([`lsr_core::TakeoverRecord`]), handed to every new actor.
    takeover: Option<lsr_core::TakeoverRecord>,
    /// The takeover record saved with [`Runner::saved`].
    saved_takeover: Option<lsr_core::TakeoverRecord>,
    /// The newest id this process took as its own through a takeover record: kept for the
    /// process's life, whatever becomes of the record.
    taken_through: Option<lsr_ltx::Txid>,
    /// The newest replica transaction the engine was handed as its own, whoever put the files, as
    /// the run read the replica below the engine: at the operator's `lsr trust-local`, or at a
    /// boot ([`Self::note_boot_handed`]).
    handed_through: Option<lsr_ltx::Txid>,
    /// Staging was damaged, wiped or put back since the engine last had
    /// staged at least what it confirmed: until then, a boot may find the
    /// replica ahead of staging with no other writer, and refuse.
    staging_disturbed: bool,
    /// The largest staged file an outside edit removed while this engine ran, in bytes: the
    /// engine may hold it open part-way through a send, and a drain then sends the rest of a
    /// file that staging no longer lists. Zero from each boot, which starts with no send, and from
    /// each finished upload, which ends the one send there is.
    unstaged_open: u64,
    /// The tip of the running process's boot refusal ([`Actor::refused_through`]) once it was
    /// judged, in the tick that made it. A stopped engine reports the same refusal on every later
    /// tick while the replica moves on under it (its own put, answered as lost, lands over the
    /// other writer's file), so a refusal is judged against the replica that boot listed, once;
    /// a refusal at another tip is judged afresh.
    refusal_judged: Option<lsr_ltx::Txid>,
    /// Staged files a meta operation damaged (a flipped byte, a truncation), each with the
    /// digest it left: while staging still holds those bytes at the replica's newest key or past
    /// it, or as its newest file (a boot reads those, sent or not), the engine meets the damage in its own time (one read never condemns a file: it fails the
    /// attempt to read it again, docs/decisions/D207.md), and the wait it announces is the
    /// world's doing, as a fault's is.
    damaged_staged: Vec<(lsr_core::FileKey, u64)>,
    /// The newest staged transaction after the last tick: one lower after a
    /// tick means a newest staged file went (prune never deletes it).
    staged_high: Option<Txid>,
    /// How many of the recorder's keys sent again with other pages the judge has settled.
    sent_again_settled: usize,
    /// Each level-0 staged file an outside hand deleted while the replica held its key: the key,
    /// the replica's bytes then, and the recorder's and the read-flip log's lengths then
    /// ([`Runner::judge_torn_replaced`]).
    staged_gone: Vec<create_only::StagedGone>,
    /// How many of the replica recorder's events the torn-replace judge has read.
    torn_replaced_seen: usize,
    /// How many keys held by the send-time law (a put of them was answered with a failure that
    /// may still land) the judge has counted, apart from the excused ones.
    sent_again_judged: usize,
    /// How many of the recorder's keys above level 0 sent again, with their inputs, the judge has
    /// settled.
    sent_again_merged: usize,
    /// The commit each file in `saved` held when it was copied, noted again
    /// when the copy is put back.
    saved_notes: Vec<(Txid, Option<crate::model::WalEnd>, crate::CommitId)>,
    /// The app's automatic checkpoint threshold each engine is told.
    app_autocheckpoint: Option<NonZeroU32>,
    /// What engines replaced so far saw of the app's checkpoints.
    app_before: AppCheckpoints,
    /// Persistent causes an operation the history drew makes legitimate: a
    /// stop or a degraded task for one of them is not a bug.
    expected: Vec<DegradedCause>,
    /// A drawn step that has nothing to act on is skipped, not a failure.
    lenient: bool,
    // Parts the network delivered late to an upload that had ended. One sent after the end too
    // was counted when it was sent (`FakeS3::note_late`), and only its arrival is here.
    late_parts: u64,
    kill_after_fault: bool,
    /// A fault operation was applied since the last kill: the law kills once per operation, so
    /// a fault that keeps firing (a rate) does not keep the engine from ever running.
    kill_armed: bool,
    /// Page sizes the database had before a drawn resize: an engine that
    /// remembers one may stop on the change.
    expected_sizes: Vec<PageSize>,
    booted: bool,
    /// The fail-stop judge (`crate::failstop`).
    fail_stop: FailStopJudge,
    /// The replicator's write gate, when the run has one.
    write_gate: write_gate::WriteGate,
    /// A commit the write gate's judge saw land under a hold, raised after the operation.
    leaked: Option<Violation>,
    /// The sum of every clock step so far: the simulator's time with them taken out is the
    /// clock's reading less this.
    jumped: i64,
    /// The clock when the operation being applied began: what the judge dates its commits by.
    op_began: Timestamp,
    /// Replica recorder events already judged by [`judge_put`].
    puts_judged: usize,
    /// The staging recorder's length when a staging backup was last put
    /// back: staged files are the engine's only if it wrote them since.
    put_back: usize,
    /// The file backup of the database [`Op::SaveDatabase`] took.
    saved_database: Option<Vec<u8>>,
    /// [`Op::PutBackDatabase`] ran: the database is an older copy, so a refusal is not the
    /// operator's own database to trust but the stop the run expects.
    database_put_back: bool,
    /// A store fault fails calls at a rate and has not healed: a drain may
    /// end at its deadline.
    rate_active: bool,
    /// Boots that listed the replica and failed (each is tried again, and
    /// costs the replica a boot's reads).
    failed_boots: u32,
    /// The level-0 files pending a level-1 compaction, summed over every tick that began unbooted
    /// (`crate::budget::Spent::boot_inputs`).
    boot_inputs: u64,
    /// The read charge for retries of a compaction over a file the store damaged
    /// (`crate::budget::Spent::corrupt_reads`).
    corrupt: crate::budget::CorruptRetries,
    /// The replica keys read since maintenance's last job ended, as the store saw them
    /// (`RecorderLog::take_whole_reads`): one attempt's, over every tick it was sliced across.
    attempt_reads: crate::store::Reads,
    // How many replica reads had lied ([`crate::store::Faults::flipped`]) when the tick began.
    tick_flips: usize,
    /// The levels whose merge, as the store's record of the reads showed, failed over a damaged
    /// input in this process ([`Runner::judge_recovery_over_damage`]).
    damage_found: std::collections::BTreeMap<lsr_core::Level, FoundDamage>,
    /// The failing level's interval for this tick's `RemoteCorrupt` report, as
    /// [`Runner::charge_corrupt_retry`] found it: the longest wait [`capped`] allows it.
    corrupt_wait: Option<Duration>,
    /// Bucket rollbacks and removals of the newest file: each may cost the
    /// engine a relist once it learns of the loss.
    regressions: u32,
    /// Every injected store fault has healed and the run is judging
    /// liveness: a stall no longer imposed by the world ends nothing.
    settling: bool,
    /// A drain's wait for its backlog is being judged in time ([`Runner::timed`]).
    pacing: bool,
    /// The forcings in effect, and the needless-snapshot and lost-restore-point checks.
    forcings: crate::forcing::Forcings,
    judges: Judges,
    /// Go, asked about the replica at the end of the run.
    go: Option<crate::go_judge::GoJudge>,
    /// What the app does after a restart, and its own log of commits.
    app: after_restart::App,
    /// The WAL's committed end, in frames, as the current operation began.
    op_began_at: u32,
    marks: crate::marks::FaultMarks,
    /// The conditions of the permanent-fault tail ([`Opts::permanent`]).
    permanent: Vec<Condition>,
    /// What each task reported during the permanent-fault tail.
    permanent_seen: Vec<(Task, DegradedCause)>,
    /// The permanent-fault tail just ended: the healthy tail's first commit finds the WAL as the
    /// held conditions left it, so only it is spared the WAL bound.
    after_permanent: bool,
    /// The retry waits the sync and the upload tasks announced (`Event::Retrying`,
    /// `Event::Degraded`) in a tick a fault fired in, each kept until that task next succeeds,
    /// the engine boots or the process ends: a tail's first commit that begins inside one waits it out before
    /// its file can go up (`docs/decisions/D461.md`).
    announced: Announced,
    /// The waits announced in the tick under way, kept in [`Self::announced`] only if a fault
    /// fired in it.
    announcing: Announced,
    /// A restore polled between ticks ([`Opts::restore_polls`]), when the run draws one.
    restoring: Option<during_ticks::Restoring>,
    /// [`Opts::restore_budget`], and the checks that came due once it was spent.
    restore_budget: Option<std::num::NonZeroU64>,
    past_budget: u64,
}

/// Whether a step on the WAL undoes an earlier one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heal {
    /// It damages.
    No,
    /// It puts back what an earlier step changed.
    Yes,
}

fn below(rng: &SeededEntropy, upper: u64) -> u64 {
    rng.below(upper.max(1))
}

fn small(rng: &SeededEntropy, upper: u64) -> u32 {
    u32::try_from(below(rng, upper)).unwrap_or(u32::MAX)
}

/// Of the checks due after [`Opts::restore_budget`] is spent, the one in this many that is full.
const FULL_ONE_IN: u64 = 64;

/// Ticks a restarted engine gets to stop again for a recorded other writer:
/// the stop comes at its first tick unless a fault delays the listing.
const SETTLE_AFTER_RESTART: usize = 8;

impl Runner {
    /// A runner for `seed` set up as `opts` says, booted.
    fn configured(seed: Seed, opts: &Opts) -> Self {
        let first_pages = opts.first_db_pages.map_or(FIRST_DB_PAGES, NonZeroU32::get);
        let mut runner = Self::new(seed, &opts.sqlite, first_pages)
            .with_staging_fs(seed, opts)
            .with_remote_s3(opts);
        runner.lenient = opts.drawn;
        runner.kill_after_fault = opts.kill_after_fault;
        if opts.drawn {
            runner.draw_power_law(seed, opts);
            runner.draw_batch_widths(seed);
        }
        runner.trace = opts.trace;
        runner.record = opts.record;
        runner.allow_stop = opts.allow_stop;
        runner.retention = opts.retention;
        runner.judges = opts.judges;
        runner.go.clone_from(&opts.go);
        runner.app.set(opts.after_restart);
        runner.w.set_clock_law(opts.clock_law);
        runner.overlap = opts.overlap.then(|| SeededEntropy::new(seed.stream(21)));
        runner.error_domain = opts.error_domain;
        runner.truncate_pages = opts.truncate_pages;
        runner.slice_bytes = opts.slice_bytes;
        runner.cost = opts.cost;
        if let Some(ladder) = &opts.ladder {
            runner.maintenance = ladder.maintenance().clone();
            runner.report.reach.bump("ladder.runs");
        }
        runner.permanent.clone_from(&opts.permanent);
        runner.restoring =
            during_ticks::Restoring::new(seed, opts.restore_polls, opts.restore_script);
        runner.restore_budget = opts.restore_budget;
        runner.latency = opts
            .latency_tail
            .then(|| SeededEntropy::new(seed.stream(43)));
        runner.parts = opts.remote_parts.filter(|_| opts.remote_s3);
        runner.write_gate = write_gate::WriteGate::new(opts.write_gate);
        if opts.no_create_only {
            runner.refuse_create_only();
        }
        runner.reboot();
        runner
    }

    fn new(seed: Seed, sqlite: &crate::side::SideMaker, first_pages: u32) -> Self {
        let page_size = PageSize::new(FIRST_PAGE_SIZE).unwrap_or(PageSize::MIN);
        let mut w = World::over(seed, sqlite.make(seed, page_size, first_pages));
        w.start_driver();
        let start = w.clock.now();
        Self {
            w,
            actor: Actor::new(actor_config()),
            rng: SeededEntropy::new(seed.stream(11)),
            go_rng: SeededEntropy::new(seed.stream(27)),
            engine_known: crate::go_writer::EngineKnown::default(),
            level_zero_begun_at_boot: 0,
            corrupt_input: None,
            corrupt_previous: None,
            job_reads: std::collections::BTreeSet::new(),
            job_damage: std::collections::BTreeSet::new(),
            corrupt_reads: std::collections::BTreeSet::new(),
            excused_to_from: None,
            create_only_refused_at_boot: 0,
            go_watch: false,
            denials_seen: (0, 0, 0),
            rereads_judged: SecondReads::default(),
            denials_unbooted: true,
            denial_in_flight: Vec::new(),
            requests_seen: 0,
            create_only_seen: 0,
            fault_hits_seen: [Vec::new(), Vec::new()],
            degraded_before: Vec::new(),
            reads_lying: false,
            sites: SeededEntropy::new(seed.stream(19)),
            lead: 0,
            overlap: None,
            error_domain: false,
            truncate_pages: None,
            slice_bytes: None,
            cost: None,
            maintenance: Maintenance::go_default(),
            spare: crate::cost::Spare::default(),
            latency: None,
            slow_staging: None,
            barrier: crate::barrier::BarrierWatch::default(),
            wal_read: None,
            tail: false,
            parts: None,
            turns: SendTurns::default(),
            spilled: Vec::new(),
            unwatched: true,
            readers: Vec::new(),
            tally: CheckpointTally::default(),
            last_polls: 4,
            staging_seen: 0,
            max_tx_pages: 1,
            report: RunReport::default(),
            trace: false,
            rest: Rest::Working,
            record: false,
            allow_stop: false,
            unguarded_seen: 0,
            late_sent: Vec::new(),
            late_landed: Vec::new(),
            processes: 0,
            own_late: Vec::new(),
            copies_lost: Vec::new(),
            staging_lost_at: None,
            late_from_earlier: Vec::new(),
            late_unseen: Vec::new(),
            late_stop_excused: false,
            retention: RetentionMode::Enforce,
            degraded: [false; 5],
            latest: None,
            saved: None,
            saved_notes: Vec::new(),
            takeover: None,
            saved_takeover: None,
            taken_through: None,
            handed_through: None,
            staging_disturbed: false,
            unstaged_open: 0,
            refusal_judged: None,
            damaged_staged: Vec::new(),
            staged_high: None,
            sent_again_settled: 0,
            staged_gone: Vec::new(),
            torn_replaced_seen: 0,
            sent_again_judged: 0,
            sent_again_merged: 0,
            app_autocheckpoint: Some(lsr_core::SQLITE_AUTOCHECKPOINT),
            app_before: AppCheckpoints::NONE,
            expected: Vec::new(),
            lenient: false,
            late_parts: 0,
            kill_after_fault: false,
            kill_armed: false,
            expected_sizes: Vec::new(),
            booted: false,
            fail_stop: FailStopJudge::default(),
            write_gate: write_gate::WriteGate::default(),
            leaked: None,
            op_began: start,
            jumped: 0,
            permanent: Vec::new(),
            permanent_seen: Vec::new(),
            after_permanent: false,
            announced: Announced::default(),
            announcing: Announced::default(),
            restoring: None,
            restore_budget: None,
            past_budget: 0,
            puts_judged: 0,
            put_back: 0,
            saved_database: None,
            database_put_back: false,
            rate_active: false,
            failed_boots: 0,
            boot_inputs: 0,
            corrupt: crate::budget::CorruptRetries::default(),
            attempt_reads: crate::store::Reads::default(),
            tick_flips: 0,
            damage_found: std::collections::BTreeMap::new(),
            corrupt_wait: None,
            regressions: 0,
            settling: false,
            pacing: false,
            forcings: crate::forcing::Forcings::new(),
            judges: Judges::default(),
            go: None,
            app: after_restart::App::new(seed),
            op_began_at: 0,
            marks: crate::marks::FaultMarks::new(),
        }
    }

    fn now(&self) -> Timestamp {
        self.w.clock.now()
    }

    /// The clock the engine's timers run on: [`Self::now`] until the wall clock steps alone.
    fn timers_now(&self) -> Timestamp {
        let behind = self.w.sim_clock.timers_behind();
        Timestamp::from_unix_millis(self.now().unix_millis().saturating_sub(behind))
    }

    fn reboot(&mut self) {
        self.note_late_sent();
        self.processes = self.processes.saturating_add(1);
        self.w.remote_recorder.process_began();
        self.w.sim_clock.process_began();
        // The old process's in-flight upload dies with it, polled or not, and the new one knows
        // none of the old one's failures (docs/BEHAVIOR.md BOOT-21, UP-15; a drain cut by its
        // deadline aborts the send unpolled, RUN-24): a refusal still carried is lost with it,
        // and the new process meets a refusal that lasts afresh. An engine that answered the
        // refusal before the restart with another cause, a retry, or a publish over the part is
        // failed in that tick (`Runner::judge_carried_denial`).
        if !self.denial_in_flight.is_empty() {
            self.report.reach.bump("http_fault.denial_lost_at_restart");
        }
        self.denial_in_flight.clear();
        // Nor does it serve the old one's retry waits: a wait announced before the restart holds
        // no commit of the new process, which announces its own if its boot fails
        // (docs/decisions/D584.md). The new process's boot would clear them too, but the healthy
        // tail reads them when it begins, which can be before that boot.
        if self.announced.until().is_some() {
            self.report.reach.bump("restart.dropped_waits");
        }
        self.announced = Announced::default();
        self.announcing = Announced::default();
        self.engine_known.forget();
        self.late_from_earlier.clear();
        self.pin_late_unseen();
        self.late_stop_excused = false;
        self.level_zero_begun_at_boot = self.w.remote_recorder.level_zero_begun();
        self.create_only_refused_at_boot = self.w.remote_recorder.counts().create_only_refused;
        self.go_watch = false;
        self.barrier.process_died();
        self.fail_stop.started();
        // Go compacts at once when it starts, so a new process's first merge is Go's too.
        self.corrupt.process_started();
        self.attempt_reads = crate::store::Reads::default();
        self.job_damage.clear();
        self.damage_found.clear();
        self.booted = false;
        self.refusal_judged = None;
        // Replica calls from here on are the new process's engine's (`docs/decisions/D623.md`).
        self.w.remote_faults.begin_life();
        self.w.start_driver();
        let base = actor_config();
        self.app_before = self.app_seen();
        // The old process's parts land or are lost while it still holds its uploads; what it
        // remembered of uploads to abort goes with it (`crate::remote`).
        if let Some(s3) = &self.w.remote_s3 {
            s3.process_ending();
        }
        self.actor = Actor::new(ActorConfig {
            maintenance: self.maintenance.clone().with_retention(self.retention),
            checkpoint: CheckpointConfig {
                truncate_pages: self.truncate_pages.or(base.checkpoint.truncate_pages),
                ..base.checkpoint
            },
            upload: UploadConfig {
                bytes_per_tick: self.slice_bytes.unwrap_or(base.upload.bytes_per_tick),
                ..base.upload
            },
            ..base
        });
        if let Some(s3) = &self.w.remote_s3 {
            s3.process_ended();
        }
        self.actor.set_app_autocheckpoint(self.app_autocheckpoint);
        if let Some(record) = self.takeover {
            self.actor.remember_takeover(record);
        }
        self.taken_through = self.takeover.map(|record| record.txid());
        self.unwatched = true;
        self.degraded = [false; 5];
        self.latest = None;
        // A new process's engine starts its clock at the wall reading: no lead to allow for.
        self.lead = 0;
        self.forcings.rebooted();
        self.gate_restarted();
    }

    fn app_seen(&self) -> AppCheckpoints {
        self.app_before.then(self.actor.app_checkpoints())
    }

    fn limits(&self) -> Limits {
        let size = u64::try_from(self.w.sqlite.page_size().bytes()).unwrap_or(u64::MAX);
        let tx = self.max_tx_pages.saturating_mul(size.saturating_add(64));
        let db = u64::from(self.w.sqlite.db_size()).saturating_mul(size.saturating_add(64));
        let slice = self
            .slice_bytes
            .unwrap_or(UploadConfig::default().bytes_per_tick);
        Limits {
            staged_bytes: SYNC_CAP.saturating_add(tx).max(db).saturating_add(4096),
            slice_bytes: slice.get(),
            list_calls: crate::resources::LIST_CALLS_PER_TICK,
        }
    }

    fn run_one(&mut self, plan: Option<CrashPlan>) -> TickEnd<Tick> {
        let (side, watch) = (self.w.sqlite.clone(), self.barrier.clone());
        let read = std::rc::Rc::new(std::cell::Cell::new(None));
        let noted = std::rc::Rc::clone(&read);
        let staging = self.w.staging_recorder.clone();
        let mut wal = self
            .w
            .sqlite
            .source()
            .with_modified(self.w.modified())
            .on_committed_read(Box::new(move || {
                let end = (side.wal_header_salts(), side.mx_frame());
                noted.set(Some(end));
                watch.committed_read(end, staging.counts());
            }));
        let mut db = self.w.sqlite.pages();
        let sqlite = self.w.sqlite.clone();
        let backfilled = self.w.sqlite.clone();
        let mut ck = crate::barrier::Watching::new(
            CountingCheckpointer::new(self.w.sqlite.checkpointer(), self.tally.clone()),
            self.barrier.clone(),
            (
                self.w.remote_recorder.clone(),
                self.w.staging_recorder.clone(),
            ),
            crate::barrier::Model {
                backfilled: Box::new(move || backfilled.backfilled()),
                wal_end: Box::new(move || (sqlite.wal_header_salts(), sqlite.mx_frame())),
            },
        );
        let staging = self.w.staging.clone();
        let remote = self.w.remote.clone();
        let clock = std::sync::Arc::clone(&self.w.sim_clock);
        self.tick_flips = self.w.remote_faults.flipped().len();
        // The tick's own reading is the first of its clock reads.
        let now = clock.now();
        self.marks.ticked();
        let actor = &mut self.actor;
        let corrupt = std::cell::Cell::new(None);
        let fut = async {
            let env = Env {
                wal: &mut wal,
                db: &mut db,
                ck: &mut ck,
                staging: &staging,
                remote: &remote,
                clock: clock.as_ref(),
                notice: &mut |event| {
                    if let Event::CorruptInput { key, seam } = event {
                        corrupt.set(Some((*key, seam.map(|seam| seam.previous))));
                    }
                },
            };
            actor.tick(env, now).await
        };
        let ended = self.w.run_tick(fut, plan);
        self.corrupt_input = corrupt.get().map(|(key, _)| key);
        self.corrupt_previous = corrupt.get().and_then(|(_, previous)| previous);
        self.job_reads
            .extend(self.w.remote_recorder.take_read_keys());
        self.note_job_damage();
        self.corrupt_reads = if self.corrupt_input.is_some() {
            std::mem::take(&mut self.job_reads)
        } else {
            std::collections::BTreeSet::new()
        };
        self.w.sim_clock.settle();
        self.wal_read = read.get();
        if self.wal_read.is_some() {
            self.forcings.committed_read();
        }
        self.app_in_tick_seen();
        ended
    }

    /// Tells the model about each snapshot the tick staged: the database it was
    /// cut from is the newest commit as the tick began, since the app does nothing during
    /// a tick, unless the app committed inside it (`in_tick`, with the staging
    /// event it came before): from that event on, it is that commit.
    fn note_snapshots(
        &mut self,
        began: Option<crate::CommitId>,
        in_tick: Option<(crate::CommitId, usize)>,
        at: usize,
    ) {
        let raw = self.w.staging_recorder.events();
        for (index, event) in raw.iter().enumerate().skip(self.staging_seen) {
            let newest_commit = match in_tick {
                Some((commit, from)) if index >= from => Some(commit),
                Some(_) | None => began,
            };
            if let crate::RecorderEvent::Put {
                key,
                header: Some(_),
                origin: Some(origin),
                ..
            } = event
                && origin.size() > 0
                && key.level().get() == 0
            {
                let (salt1, salt2) = origin.salts();
                let end = origin.offset().saturating_add(origin.size());
                self.w
                    .model
                    .note_stage(key.range().max(), Salts { salt1, salt2 }, end, at);
            }
            if let crate::RecorderEvent::Put {
                key,
                header: Some(_),
                origin,
                digest,
                ..
            } = event
                && origin.is_none_or(|origin| origin.size() == 0)
                && key.level().get() == 0
                && let Some(commit) = newest_commit
            {
                let rewound = self.w.model.rewound();
                self.w
                    .model
                    .note_snapshot(key.range().max(), commit, rewound, *digest, at);
                if self.record {
                    self.report.seen.push(Seen::Snapshot(key.range().max()));
                }
            } else if self.record
                && let crate::RecorderEvent::Put {
                    key,
                    header: Some(_),
                    ..
                } = event
                && key.level().get() == 0
                && self.w.staged_is_full_image(key)
            {
                self.report.seen.push(Seen::Snapshot(key.range().max()));
            }
        }
        self.staging_seen = raw.len();
    }

    fn follow(&self, next: Next) {
        match next {
            Next::Now => {}
            Next::At(at) => {
                // The engine names a time on its timers' clock.
                let behind = self.w.sim_clock.timers_behind();
                let at = Timestamp::from_unix_millis(at.unix_millis().saturating_add(behind));
                // A real driver also wakes at its poll of the WAL (`lsr_replica`'s
                // `poll_interval`, 250 ms by default), so a commit a tick passed over waits no
                // longer than that. The tail judges each commit's lag as a real driver would see
                // it: there no wait outlasts the second an `OnWalChange` wait takes here.
                let at = if self.timed() {
                    at.min(self.now().saturating_add(Duration::from_secs(1)))
                } else {
                    at
                };
                if at > self.now() {
                    self.w.clock.set(at);
                }
            }
            Next::OnWalChange => self.w.clock.advance(Duration::from_secs(1)),
        }
    }

    fn crashed(&mut self, kind: CrashKind) {
        if kind == CrashKind::Power {
            self.forcings.note(Forcing::PowerLoss);
        }
        self.reboot();
        self.app.restarted(self.op_began_at);
        self.report.reach.bump(format!("crash.{}", variant(&kind)));
        self.report.crashes = self.report.crashes.saturating_add(1);
        if kind == CrashKind::Power {
            self.report.power_losses = self.report.power_losses.saturating_add(1);
            self.spilled.clear();
            self.readers.clear();
        }
    }

    /// Whether transactions `first` to `last` lie in the range another writer's put files or
    /// the taint ([`crate::taint`]) cover: only a hole there is not shown to be the engine's.
    fn foreign_range_holds(&self, first: u64, last: u64) -> bool {
        let hole = Txid::new(first)
            .zip(Txid::new(last))
            .and_then(|(min, max)| lsr_ltx::TxidRange::new(min, max));
        let Some(hole) = hole else {
            return false;
        };
        self.w
            .taint
            .span(&self.w.remote_recorder)
            .is_some_and(|span| span.touches(hole))
            || self
                .w
                .go
                .puts()
                .any(|(key, _)| key.range().max() >= hole.min() && key.range().min() <= hole.max())
    }

    /// Judges every put the replica took since the last call: a level-0 file is bytes an
    /// engine staged ([`judge_put`]), and a file at a level above leaves no hole the level
    /// below could have closed ([`judge_level_put`]).
    fn judge_puts(&mut self) -> Result<(), Violation> {
        let remote = self.w.remote_recorder.events();
        let staging = self.w.staging_recorder.events();
        let held = (remote.len() > self.puts_judged).then(|| self.w.remote_raw.stored());
        let held = held.as_deref().unwrap_or_default();
        for (position, put) in remote.iter().enumerate().skip(self.puts_judged) {
            let judged = judge_put(&staging, &self.w.remote_raw, put)?;
            self.report.reach.bump(format!("witness.{judged:?}"));
            let excuse = |first, last| self.foreign_range_holds(first, last);
            let sent = self
                .late_landed
                .iter()
                .find(|(at, _)| at.contains(&position));
            let level = match sent {
                // A request that landed late is judged against the replica its process saw
                // when it sent it: a level rebuilt since leaves a hole no plan made.
                Some((_, sent)) => {
                    let (events, files) = sent.as_planned(&remote, held, put);
                    let level = judge_level_put_own(events, &files, put, excuse)?;
                    self.report.reach.bump(format!("levels.late.{level:?}"));
                    level
                }
                None => judge_level_put_own(&remote, held, put, excuse)?,
            };
            self.report.reach.bump(format!("levels.{level:?}"));
        }
        self.puts_judged = remote.len();
        let judged = self.puts_judged;
        self.late_landed.retain(|(at, _)| at.end > judged);
        Ok(())
    }

    /// Every file this tick staged from the WAL holds frames that are durable: the
    /// engine's sync before staging, which a disk only fails to honour when it lies (that
    /// scenario says so) or after an earlier failed sync of the same generation. A file is
    /// staged where it is first written.
    fn judge_staged_durable(&mut self) -> Result<(), Violation> {
        let raw = self.w.staging_recorder.events();
        for event in raw.iter().skip(self.staging_seen) {
            if let crate::RecorderEvent::Put {
                key,
                header: Some(_),
                origin: Some(origin),
                ..
            } = event
                && origin.size() > 0
                && key.level().get() == 0
            {
                let (salt1, salt2) = origin.salts();
                let end = origin.offset().saturating_add(origin.size());
                if !self
                    .w
                    .sqlite
                    .wal_range_durable(Salts { salt1, salt2 }, origin.offset(), end)
                {
                    return Err(Violation::StagedNotDurable {
                        key: key.to_string(),
                    });
                }
            }
        }
        Ok(())
    }

    fn note_tick(&mut self, began: Timestamp, remote0: crate::store::RecorderCounts) {
        if !self.record {
            return;
        }
        let spent = |c: crate::store::RecorderCounts| {
            [c.lists, c.reads, c.begins, c.commits, c.deletes]
                .into_iter()
                .fold(0_u64, u64::saturating_add)
        };
        let now = self.w.remote_recorder.counts();
        self.report.seen.push(Seen::Tick {
            at: began,
            remote_calls: spent(now).saturating_sub(spent(remote0)),
            remote_lists: now.lists.saturating_sub(remote0.lists),
        });
    }

    /// After a tick that began unbooted: that the boot succeeded, or, for a boot that listed
    /// the replica whole and failed, one more failed boot for the budget.
    fn note_boot(&mut self, booting: bool, lists_before: u64) {
        if !booting {
            return;
        }
        if self.actor.booted() {
            self.booted = true;
            return;
        }
        if self.actor.staged().is_some() {
            // A position before any boot: the local course of a store outage.
            self.report.reach.bump("boot.local_course");
        }
        let levels = u64::try_from(lsr_core::Level::ALL.len()).unwrap_or(u64::MAX);
        let lists = self.w.remote_recorder.counts().lists;
        if lists.saturating_sub(lists_before) >= levels {
            self.failed_boots = self.failed_boots.saturating_add(1);
            // A boot that listed the replica and did not boot: a fault, a stop, or a tick that
            // decided nothing, each of which lists the replica again at the next boot.
            self.report.reach.bump("boot.listed_unbooted");
        }
    }

    fn step(&mut self, plan: Option<CrashPlan>) -> Result<(Step, TickStats), Violation> {
        self.restore_between()?;
        let at = self.w.remote_recorder.len();
        let staged_at = self.w.staging_recorder.len();
        let newest_commit = self.w.model.newest_commit();
        let remote0 = self.w.remote_recorder.counts();
        let staging0 = self.w.staging_recorder.counts();
        let passive0 = self.tally.count(lsr_core::CheckpointMode::Passive);
        let total0 = self.tally.total();
        let began = self.now();
        let hits0 = self.fault_hits();
        let hung0 = self.w.remote_faults.hung();
        let read_faults0 = self.remote_read_faults();
        let list_faults0 = op_faults(&self.w.remote_faults, lsr_core::StoreOp::List);
        let staging_lists0 = op_faults(&self.w.staging_faults, lsr_core::StoreOp::List);
        let booting = !self.actor.booted();
        if booting {
            // What this boot attempt finds staged now, files a store outage left in a local
            // course among them (`crate::cost::Spare`).
            self.spare = self.boot_spare();
            self.boot_inputs = self
                .boot_inputs
                .saturating_add(self.w.remote_level_zero_pending());
        } else {
            // A boot's spare is for its own tick: nothing after it may spend what is left.
            self.spare = crate::cost::Spare::default();
        }
        let held = self.holding_writes();
        self.forcings_before_tick();
        self.staging_moved()?;
        let fired0 = (self.remote_fired(), fired(&self.w.staging_faults));
        let taken0 = self.w.sqlite.taken_injections().len();
        let task_faults0 = self.task_faults();
        self.denials_baseline();
        drop(self.w.remote_recorder.take_listed());
        drop(self.w.remote_recorder.take_whole_reads());
        let ended = self.run_one(plan);
        // Before any judge: the tick a judge fails is the one a replay is read for.
        self.trace_tick(&ended);
        self.attempt_reads
            .extend(self.w.remote_recorder.take_whole_reads());
        let mut shown = self.w.remote_recorder.take_listed();
        // The fault layer fails a listing above the recorder, which then never sees it.
        shown.failed |= op_faults(&self.w.remote_faults, lsr_core::StoreOp::List) > list_faults0;
        let shown = (shown, at);
        self.charge(remote0, staging0);
        self.note_gray(hung0, began);
        self.judge_barrier(&ended)?;
        if matches!(ended, TickEnd::Done(_)) {
            self.keep_takeover();
        }
        self.watch_staging()?;
        self.note_boot(booting, remote0.lists);
        self.judge_stores()?;
        self.judge_unguarded()?;
        self.judge_torn_replaced();
        self.judge_sent_again()?;
        let crashed = matches!(ended, TickEnd::Crashed { .. });
        self.forcings_mid_tick(hits0, crashed)?;
        self.report.ticks = self.report.ticks.saturating_add(1);
        let in_tick = self.took_commit_in_tick();
        if !crashed {
            self.judge_gate_kept(held, in_tick.is_some())?;
            self.keep_writes();
        }
        self.note_snapshots(newest_commit, in_tick, at);
        self.judge_fail_stop(began, fired0)?;
        self.judge_denials(&ended)?;
        self.note_tick(began, remote0);
        let (step, event) = match ended {
            TickEnd::Done(Tick::Ran { event, next }) => {
                let step = self.ran(&event, next, began)?;
                (step, Some(event))
            }
            TickEnd::Done(Tick::Stopped(cause)) => (self.stopped(cause), None),
            TickEnd::Done(Tick::Drained { txid }) => (Step::Drained(txid), None),
            TickEnd::Done(Tick::DeadlineReached(left)) => {
                let failed = unfinished::FailedReads {
                    staging_list: op_faults(&self.w.staging_faults, lsr_core::StoreOp::List)
                        > staging_lists0,
                    wal_len: self.w.sqlite.wal_file().is_none()
                        || (self.w.sqlite.taken_injections().iter().skip(taken0))
                            .any(|(op, _)| *op == lsr_core::SourceOp::Len),
                };
                self.judge_cut_drain(left, failed)?;
                (self.stopped(StopCause::Shutdown), None)
            }
            TickEnd::Crashed {
                polls, kind, lost, ..
            } => {
                self.note_lost(&lost);
                self.last_polls = polls.max(1);
                self.crashed(kind);
                (Step::Crashed, None)
            }
        };
        self.forcings_after_tick(self.actor.snapshots(), true, !crashed)?;
        let stats = TickStats {
            event,
            remote: delta(remote0, self.w.remote_recorder.counts()),
            staging: delta(staging0, self.w.staging_recorder.counts()),
            passive: self
                .tally
                .count(lsr_core::CheckpointMode::Passive)
                .saturating_sub(passive0),
            checkpoints: self.tally.total().saturating_sub(total0),
        };
        let mut limits = self.limits();
        // Only a tick over the one-page bound pays for the listings that widen it.
        if stats.remote.lists > limits.list_calls {
            let peaks = self
                .w
                .remote_level_peaks(at)
                .map_err(|e| bug_fault(e.to_string()))?;
            limits.list_calls = crate::resources::list_calls(peaks);
        }
        per_tick(&stats, limits)?;
        self.judge_tick_cost(&stats, (at, staged_at))?;
        let replica_fired = self.remote_fired().all > fired0.0.all;
        let reach = &mut self.report.reach;
        // Every second read since the last tick was judged, the ones between ticks with it.
        let rereads = SecondReads::of(&self.w.remote_recorder.counts());
        let since = rereads.since(std::mem::replace(&mut self.rereads_judged, rereads));
        judge_rereads(since, stats.event.as_ref(), replica_fired, reach)?;
        self.turns.tick(stats.event.as_ref(), began, reach)?;
        // A commit that landed inside the tick waits for the WAL step unless the tick staged a
        // file after it (a checkpoint's seal stages the commit that lands before its barrier).
        if in_tick.is_some_and(|(_, from)| self.w.staging_recorder.len() <= from) {
            self.turns.committed();
        }
        let staging_fired = fired(&self.w.staging_faults).all > fired0.1.all;
        self.judge_go_owed(
            &step,
            &stats,
            &shown,
            read_faults0,
            (booting, staging_fired),
        )?;
        self.keep_announced(task_faults0, booting);
        let step = self.after_refusal(step)?;
        let step = self.own_late_stop(step)?;
        let step = self.course_stop(step)?;
        let step = self.kill_after_fault(step, fired0, taken0);
        self.report.max_wal_frames = self.report.max_wal_frames.max(self.w.sqlite.mx_frame());
        self.verify_ready()?;
        Ok((step, stats))
    }

    /// A takeover the engine asked for is made durable before the next tick,
    /// as the real driver writes it, and handed back; one it spent is deleted,
    /// as the real driver deletes it. A tick a crash cut short stored nothing,
    /// so the caller calls this only after one that ended.
    fn keep_takeover(&mut self) {
        if let Some(spent) = self.actor.takeover_spent() {
            self.report.reach.bump("takeover.spent");
            self.takeover = None;
            self.actor.forget_takeover(spent);
        }
        let Some(wanted) = self.actor.takeover_wanted() else {
            return;
        };
        self.report.reach.bump("takeover.wanted");
        self.taken_through = self.taken_through.max(Some(wanted.txid()));
        let held = self.takeover.filter(|held| held.txid() > wanted.txid());
        self.takeover = Some(held.unwrap_or(wanted));
        self.actor.remember_takeover(wanted);
    }

    /// Marks staging disturbed when something between two ticks (an
    /// operation: a crash, a power loss, a fault) took its newest file. The
    /// engine's own deletes inside a tick are not a disturbance: it records a
    /// takeover through what they vouched for first.
    fn staging_moved(&mut self) -> Result<(), Violation> {
        let staged = self
            .w
            .newest_staged()
            .map_err(|err| bug_fault(format!("listing staging failed: {err}")))?
            .map(|info| info.key.range().max());
        if staged < self.staged_high {
            self.staging_disturbed = true;
            self.w.remote_recorder.staging_lost();
        }
        Ok(())
    }

    /// Keeps [`Runner::staging_disturbed`] up to date after a tick: it notes
    /// where staging's newest file stands, and clears the mark once the
    /// staging directory holds again at least what the engine confirmed.
    fn watch_staging(&mut self) -> Result<(), Violation> {
        let staged = self
            .w
            .newest_staged()
            .map_err(|err| bug_fault(format!("listing staging failed: {err}")))?
            .map(|info| info.key.range().max());
        self.staged_high = staged;
        // While a listing is pending the engine confirms nothing, and any
        // staged file is "at least" that: the mark stays until a listing says
        // what the replica holds.
        if self.staging_disturbed
            && self.actor.booted()
            && staged.is_some()
            && self.actor.replicated().is_some()
            && staged >= self.actor.replicated()
        {
            self.staging_disturbed = false;
        }
        Ok(())
    }

    /// A boot refused replica files nothing vouched for
    /// ([`lsr_core::TakeoverRecord`]). With another writer's file still
    /// standing that is the stop the run expects. Otherwise the files are this
    /// database's own, which staging no longer showed and the WAL could not
    /// vouch for: the operator trusts the local database, as `lsr trust-local` does, and starts
    /// the engine again.
    fn after_refusal(&mut self, step: Step) -> Result<Step, Violation> {
        let refused = self.actor.refused_through();
        let Some(tip) = refused.filter(|_| step == Step::Stopped(StopCause::OtherWriter)) else {
            return Ok(step);
        };
        if self.refusal_judged.replace(tip) == Some(tip) {
            return Ok(step);
        }
        if self.foreign_stands()? {
            self.report.reach.bump("refusal.foreign");
            return Ok(step);
        }
        if self.database_put_back {
            self.report.reach.bump("refusal.older_copy");
            return Ok(step);
        }
        // With staging intact, everything this engine put on the replica is at
        // or below what staging holds, under the bytes staging holds: a
        // refusal then has no cause. A staged copy that differs from the
        // replica's object under the same key was damaged or put back, or its file at the
        // refused tip is gone (an operation), and the boot refuses that by design.
        let read =
            |err: lsr_core::StoreError| bug_fault(format!("reading the stores failed: {err}"));
        // The key that ends at the tip, which may hold more than one id when Go wrote it.
        let key = self
            .w
            .remote_level_zero()
            .map_err(read)?
            .iter()
            .map(|info| info.key)
            .find(|key| key.range().max() == tip)
            .unwrap_or_else(|| {
                lsr_core::FileKey::new(lsr_core::Level::ZERO, lsr_ltx::TxidRange::single(tip))
            });
        // A staged key below the tip is a cause only where the boot sees one
        // (`lsr_core`'s `staged_replaced`): a copy that verifies whole, at another length
        // than the replica's object. A put sent before staging lost its file can land over the
        // copy made again since (docs/decisions/D622.md); a copy torn on the local disk is
        // no cause.
        let mut diverged = self.w.staging_departs_from_remote(key).map_err(read)?;
        for below in self.w.staged_keys().map_err(read)? {
            if below.range().max() < tip {
                diverged = diverged || self.w.staged_copy_put_over(below).map_err(read)?;
            }
        }
        if !self.staging_disturbed && !diverged {
            return Err(bug_fault(format!(
                "a boot refused replica files through {tip} with staging intact and no other writer"
            )));
        }
        self.report.reach.bump("refusal.trust_local");
        self.takeover = Some(lsr_core::TakeoverRecord::through(tip));
        self.restart(CrashKind::Process);
        Ok(Step::Crashed)
    }

    /// Whether a file another writer put is still listed, at any level, at the length it put,
    /// or an object another writer put over a key the engine wrote is still listed at its size.
    fn foreign_stands(&self) -> Result<bool, Violation> {
        let held = lsr_core::conformance::block_on(lsr_core::Inventory::load(&self.w.remote_raw))
            .map_err(|err| bug_fault(format!("listing the replica failed: {err}")))?;
        let listed = held.files();
        let put_over = self.w.put_over.iter().any(|(key, size)| {
            listed
                .iter()
                .any(|info| info.key == *key && info.size == *size)
        });
        Ok(put_over
            || listed
                .iter()
                .any(|info| self.w.go.stands(&info.key, info.size)))
    }

    /// The operator runs `lsr trust-local`: a takeover record through the
    /// replica's newest transaction, for the next process.
    fn trust_local(&mut self) -> Result<(), Violation> {
        let held = self.replica_newest()?;
        let done = held.map(|tip| {
            self.takeover = Some(lsr_core::TakeoverRecord::through(tip));
            self.handed_through = self.handed_through.max(Some(tip));
        });
        self.scenario_bool("TrustLocal", done.is_some())
    }

    /// The replica's newest transaction at any level, read below the engine.
    fn replica_newest(&self) -> Result<Option<lsr_ltx::Txid>, Violation> {
        Ok(
            lsr_core::conformance::block_on(lsr_core::Inventory::load(&self.w.remote_raw))
                .map_err(|err| bug_fault(format!("listing the replica failed: {err}")))?
                .newest(),
        )
    }

    /// After a boot: what the replica held as it booted is the boot's to judge, never this
    /// deadline's (`Self::judge_go_owed`), whoever put it. Recovery's own judges hold a boot that
    /// took another writer's files (`Self::restart_while_stopped`, the restore oracles).
    fn note_boot_handed(&mut self) -> Result<(), Violation> {
        self.handed_through = self.handed_through.max(self.replica_newest()?);
        Ok(())
    }

    /// Notes a stop the engine chose: a stop that reports a loss is the engine's signal the
    /// history judge requires before a rewind explains going back.
    fn stopped(&mut self, cause: StopCause) -> Step {
        self.report.reach.bump(format!("stop.{}", variant(&cause)));
        if cause == StopCause::OtherWriter {
            // The one stop that reports a loss.
            self.w.history.signal();
            self.w.taint.signal();
            if !self.late_stop_excused && self.late_from_earlier_stands() {
                self.late_stop_excused = true;
                self.report
                    .reach
                    .bump("stop.other_writer.late_from_earlier");
            }
        }
        if self.record {
            self.report.seen.push(Seen::Stop(cause));
        }
        Step::Stopped(cause)
    }

    fn judge_stores(&mut self) -> Result<(), Violation> {
        self.judge_staging_kept()?;
        self.judge_puts()?;
        self.judge_parts()?;
        self.judge_staged_durable()
    }

    fn forcings_before_tick(&mut self) {
        self.forcings.see_wal(
            self.w.sqlite.wal_header_salts(),
            self.w.sqlite.our_reader_pins_wal(),
        );
        self.forcings.tick_begins();
    }

    /// Keeps a task's wait announced in the tick only when a request of that task failed in it,
    /// as the fault layers logged it: a wait with no failure of its own behind it is the engine's
    /// doing and excuses nothing (docs/decisions/D461.md). `before` is [`Self::task_faults`] at
    /// the tick's start. In a tick that began with the engine not booted (`booting`), a failed
    /// listing of either store is the boot attempt's and backs either task's wait: nothing goes
    /// up until a boot lists, and the boot waits on the sync task, or on the upload task while a
    /// local course holds the sync task for its steps (docs/decisions/D583.md).
    fn keep_announced(&mut self, before: (u64, u64, u64), booting: bool) {
        let announcing = std::mem::take(&mut self.announcing);
        let ((sync0, upload0, lists0), (sync, upload, lists)) = (before, self.task_faults());
        let boot_failed = booting && lists > lists0;
        self.announced.keep(Announced {
            sync: announcing.sync.filter(|_| boot_failed || sync > sync0),
            upload: announcing
                .upload
                .filter(|_| boot_failed || upload > upload0),
        });
    }

    /// Takes in a tick that ran: records it, checks its retry wait, and
    /// moves the clock as a driver would.
    /// Keeps [`Self::announced_wait`]: a boot starts with no wait, and only the tasks on a
    /// commit's way to the replica count.
    fn note_wait(&mut self, event: &Event) {
        // A finished or failed job, or a boot, ends what the next refusal's inputs can be.
        if matches!(event, Event::Maintained { .. } | Event::Booted { .. }) {
            self.job_reads.clear();
        }
        if matches!(event, Event::Booted { .. }) {
            self.announced = Announced::default();
            self.announcing = Announced::default();
        }
        // A task that succeeded serves no wait.
        for (task, ran) in [
            (Task::Sync, matches!(event, Event::Synced { .. })),
            (Task::Upload, matches!(event, Event::Uploaded(_))),
        ] {
            if ran {
                self.announced.succeeded(task);
                self.announcing.succeeded(task);
            }
        }
        if let Event::Retrying {
            waits: lsr_core::Waits::Task(task),
            until,
            ..
        }
        | Event::Degraded { task, until, .. } = event
        {
            self.announcing.note(*task, *until);
        }
    }

    fn ran(&mut self, event: &Event, next: Next, began: Timestamp) -> Result<Step, Violation> {
        if self.record {
            self.report.seen.push(Seen::Event(event.clone()));
        }
        self.note_event(event);
        if let Event::Degraded {
            task: Task::Maintenance,
            cause: DegradedCause::RemoteCorrupt,
            ..
        } = event
        {
            self.charge_corrupt_retry(began);
        }
        if let Event::Degraded {
            task,
            cause: DegradedCause::RemoteCorrupt,
            ..
        } = event
        {
            self.judge_corrupt_report(*task)?;
        }
        if ends_attempt(event) {
            self.attempt_reads = crate::store::Reads::default();
            self.job_damage.clear();
        }
        self.note_wait(event);
        // A boot makes the replica the engine's doing again: an excuse for a late put's older
        // content lapses (docs/decisions/D460.md), as it does at any write the recorder logs.
        if matches!(event, Event::Booted { .. } | Event::Uploaded(_)) {
            self.unstaged_open = 0;
        }
        if matches!(event, Event::Booted { .. }) {
            self.w.history.withdraw_excuse_to();
            self.excused_to_from = None;
            self.note_boot_handed()?;
        }
        self.judge_snapshot(event)?;
        let began = self.latest.map_or(began, |latest| latest.max(began));
        self.latest = Some(began);
        // A wait runs from the engine's own last reading, which under
        // `ClockLaw::EachRead` is later than the tick's first, and after a step
        // back is ahead of the clock by the step.
        capped(
            event,
            self.w.high.at_least(began),
            self.lead,
            self.corrupt_wait,
        )?;
        self.note_recovered()?;
        if let Event::Uploaded(did) = event {
            self.w.acked.on_did(did);
        }
        if let Event::Uploaded(lsr_core::Did::Put(info))
        | Event::Maintained {
            event: lsr_core::MaintainedEvent::Compacted(info),
            ..
        } = event
        {
            self.engine_known.put(info, self.w.remote_recorder.len());
        }
        if matches!(event, Event::Idle) && matches!(next, Next::Now) {
            self.report.spins = self.report.spins.saturating_add(1);
            self.w.clock.advance(SPIN_STEP);
        }
        // A send that waits for its parts has work the engine's wake says nothing of: the
        // store wakes a real driver when a part ends. Here the parts land at the engine's
        // next question (`crate::remote`), so the next tick comes a part's time later, not
        // at the wake.
        let awaits_parts = self.actor.awaits_parts();
        self.rest = match next {
            // Nor has a driver that has not seen the WAL yet waited for anything.
            _ if awaits_parts || self.unwatched => Rest::Working,
            Next::Now => Rest::Working,
            Next::At(_) => Rest::Until,
            Next::OnWalChange => Rest::WalChange,
        };
        if awaits_parts && !matches!(next, Next::Now) {
            self.report.reach.bump("parts.tick_waited");
            self.w.clock.advance(PART_STEP);
        } else if self.unwatched && !matches!(next, Next::Now) {
            self.unwatched = false;
        } else {
            self.follow(next);
        }
        match event {
            // A bug kept trying is still a bug, whatever the run expects.
            Event::Degraded {
                cause: DegradedCause::Bug,
                ..
            } => Err(bug_fault("the engine met a bug and rebuilt itself")),
            Event::Degraded { cause, .. } => Ok(Step::Degraded(*cause)),
            Event::Booted { .. }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::CheckpointDeferred { .. }
            | Event::Uploaded(_)
            | Event::Sending { .. }
            | Event::Maintained { .. }
            | Event::Idle
            | Event::Retrying { .. }
            | Event::WritesHeld { .. }
            | Event::Resnapshot(_)
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::Replaced { .. }
            | Event::CorruptInput { .. } => Ok(Step::Ran),
        }
    }

    /// Hands a snapshot the event announces to the forcing checks, and
    /// tells it when a fault failed a step.
    fn judge_snapshot(&mut self, event: &Event) -> Result<(), Violation> {
        // A boot or a step under a wal-index reset ahead of the WAL header
        // leaves a position in the header's generation that proves nothing:
        // the header the next commit writes is a change it cannot follow.
        if matches!(event, Event::Booted { .. } | Event::Synced { .. })
            && self.w.sqlite.index_reset_ahead()
        {
            self.forcings.note_in_tick(Forcing::PositionUnproven);
        }
        // A boot that continues short of the committed end (a commit it never staged) holds a
        // position no read transaction pinned, so a restart before a sync reaches the committed
        // end is a change it cannot follow.
        if matches!(event, Event::Booted { cause: None }) && self.w.staging_behind_newest_commit() {
            self.forcings.note_in_tick(Forcing::PositionUnproven);
        }
        let (cause, at_boot) = match event {
            Event::Booted { cause: Some(cause) } => (cause, true),
            Event::Resnapshot(cause) => (cause, false),
            // A busy answer from SQLite is no excuse for a later snapshot: a sync step it
            // fails moves nothing, and a PASSIVE keeps its position pinned through one
            // (`docs/decisions/D225.md`).
            Event::Retrying {
                fault: Fault::SqliteBusy,
                ..
            } => return Ok(()),
            Event::Degraded { .. } | Event::Retrying { .. } => {
                self.forcings.note_in_tick(Forcing::PositionUnproven);
                return Ok(());
            }
            Event::Booted { cause: None }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::CheckpointDeferred { .. }
            | Event::Uploaded(_)
            | Event::Sending { .. }
            | Event::Maintained { .. }
            | Event::Idle
            | Event::WritesHeld { .. }
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::Replaced { .. }
            | Event::CorruptInput { .. } => return Ok(()),
        };
        self.forcings
            .judge(CauseKind::from(cause), at_boot, &mut self.report.reach)?;
        if matches!(cause, lsr_core::SnapshotCause::BehindRemote { .. }) && at_boot {
            let staged = self.w.staged_level_zero();
            self.forcings
                .passed_by_replica(&staged, &self.w, &mut self.report.reach)?;
        }
        Ok(())
    }

    fn note_event(&mut self, event: &Event) {
        if let Event::Booted { cause } = event {
            use lsr_core::SnapshotCause::{
                FirstSync, NewestStagedFileUnreadable, StagedUnverified,
            };
            if matches!(
                cause,
                Some(FirstSync | NewestStagedFileUnreadable | StagedUnverified { .. })
            ) {
                self.staging_lost_at = Some(self.processes);
                self.w.remote_recorder.staging_lost();
            }
        }
        let reach = &mut self.report.reach;
        reach.bump(format!("event.{}", variant(event)));
        match event {
            Event::Retrying { fault, waits, .. } => {
                reach.bump(format!("retrying.{}", variant(&FaultKind::from(fault))));
                // Counted by the task that waits, for the health judge (`run/hold.rs`).
                match waits {
                    lsr_core::Waits::Task(task) => reach.bump(format!("failed.task.{task:?}")),
                    lsr_core::Waits::Level => reach.bump("retrying.level"),
                    lsr_core::Waits::AtOnce(_) => {}
                }
            }
            Event::Degraded { cause, task, .. } => {
                reach.bump(format!("degraded.{}", variant(cause)));
                reach.bump(format!("failed.task.{task:?}"));
                if persistent_reports_loss(*cause) {
                    self.w.history.signal();
                }
            }
            Event::Booted { cause: Some(cause) } | Event::Resnapshot(cause) => {
                reach.bump(format!("snapshot.{}", variant(&CauseKind::from(cause))));
                if snapshot_reports_loss(cause, self.w.remote_newest().is_some()) {
                    self.w.history.signal();
                }
            }
            Event::Booted { cause: None }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::CheckpointDeferred { .. }
            | Event::Uploaded(_)
            | Event::Sending { .. }
            | Event::Maintained { .. }
            | Event::Idle
            | Event::WritesHeld { .. }
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::Replaced { .. }
            | Event::CorruptInput { .. } => {}
        }
    }

    /// Tells the forcing checks what the tick that just ran did, before its
    /// end is taken in. A crashed tick has no event to judge, and ends with
    /// a new engine whose counter starts again: its stores are taken in
    /// first, then what the crash did to the WAL, which came after anything
    /// the tick staged.
    fn forcings_mid_tick(&mut self, hits0: (u64, u64), crashed: bool) -> Result<(), Violation> {
        self.note_tick_faults(hits0);
        self.forcings_after_tick(self.actor.snapshots(), !crashed, crashed)?;
        let (wal, pinned) = (
            self.w.sqlite.wal_header_salts(),
            self.w.sqlite.our_reader_pins_wal(),
        );
        if crashed {
            self.forcings.see_wal(wal, pinned);
        } else {
            let met = self.wal_read.is_some_and(|(header, _)| header == wal)
                && !self.w.committed_in_tick();
            self.forcings.see_wal_after_tick(wal, pinned, met);
        }
        Ok(())
    }

    /// Hands the forcing checks what the tick staged and uploaded, with the
    /// engine's snapshot counter as the tick left it, when `now`; `ended` is
    /// false for a tick that crashed.
    fn forcings_after_tick(
        &mut self,
        snapshots: lsr_core::SnapshotCounts,
        ended: bool,
        now: bool,
    ) -> Result<(), Violation> {
        if !now {
            return Ok(());
        }
        let raw = self.w.staging_recorder.events();
        let remote = self.w.remote_recorder.events();
        let world = crate::forcing::WithEngine {
            world: &self.w,
            staged: self.actor.staged().map(lsr_ltx::Txid::get),
        };
        self.forcings.after_tick(
            (&raw, &remote),
            &world,
            snapshots,
            ended,
            &mut self.report.reach,
        )
    }

    fn fault_hits(&self) -> (u64, u64) {
        let sum = |faults: &crate::FaultHandle| {
            faults.hits().iter().fold(0_u64, |sum, (_, _, hits)| {
                sum.saturating_add(u64::from(*hits))
            })
        };
        (sum(&self.w.staging_faults), sum(&self.w.remote_faults))
    }

    /// Notes for the forcing checks the faults that hit in the tick that just ran.
    fn note_tick_faults(&mut self, (staging0, remote0): (u64, u64)) {
        let (staging, remote) = self.fault_hits();
        if staging > staging0 {
            self.forcings.note_in_tick(Forcing::StagingFault);
        }
        if remote > remote0 {
            self.forcings.note_in_tick(Forcing::RemoteFault);
        }
    }

    fn note_lost(&mut self, lost: &[(lsr_core::FileKey, crate::store::Lost)]) {
        if !lost.is_empty() {
            self.forcings.note(Forcing::StagedLost);
            // A power loss inside a tick took a staged file the staging check, which looks
            // between ticks, never saw: a boot that refuses the replica's files afterwards
            // has a cause.
            self.staging_disturbed = true;
            self.w.remote_recorder.staging_lost();
        }
        for (_, how) in lost {
            self.report.reach.bump(format!("staged.{}", variant(how)));
        }
    }

    fn tick(&mut self) -> Result<(), Violation> {
        match self.step(None)?.0 {
            Step::Stopped(cause) if self.stop_expected(cause) => Ok(()),
            Step::Stopped(cause) => Err(bug_fault(format!("the engine stopped: {cause:?}"))),
            Step::Degraded(cause) => self.degraded_expected(cause),
            Step::Ran | Step::Drained(_) | Step::Crashed => Ok(()),
        }
    }

    /// Ticks until a tick's event is `until`'s ([`Op::Settle`], [`Op::UntilPublished`]), as
    /// many ticks as a drain may take at most. With a `pace`, what is staged must reach the
    /// replica within its bound. As in [`Self::drain`], a tick that sends a slice past the
    /// furthest byte of the file in flight moves the backlog on and does not count against the
    /// tick cap (docs/decisions/D284.md): a backlog that a long outage left (tens of megabytes
    /// of WAL, a thousand files) takes more slices than the tick cap and is no stuck engine.
    /// Such slices have a cap of their own ([`Self::work_cap`]).
    fn settle(
        &mut self,
        until: fn(&Self, &Event) -> bool,
        mut pace: Option<tail::Pace>,
    ) -> Result<(), Violation> {
        let (mut ticks, mut slices, mut reached) = (0_u32, 0_u64, 0_u64);
        let slice_cap = self.work_cap()?;
        while ticks < DRAIN_TICKS {
            let spins = self.report.spins;
            let faults0 = self.faults_fired();
            let damaged = self.staged_damage_stands();
            let booting = !self.actor.booted();
            self.pacing = pace.is_some();
            let tick = pace.as_mut().map(|pace| pace.tick(self));
            let stepped = self.step(None);
            self.pacing = false;
            let (step, stats) = stepped?;
            match stats.event {
                Some(Event::Sending { bytes }) if bytes > reached => {
                    (slices, reached) = (slices.saturating_add(1), bytes);
                    within(Bound::DrainSlices, slices, slice_cap)?;
                }
                Some(Event::Uploaded(lsr_core::Did::Put(_) | lsr_core::Did::AlreadyPut(_))) => {
                    (ticks, reached) = (ticks.saturating_add(1), 0);
                }
                _ => ticks = ticks.saturating_add(1),
            }
            if let Some((timed, tick)) = pace.take().zip(tick) {
                // A boot that finds staging's newest file unlike the WAL reads it again on its
                // next attempt before it snapshots (docs/decisions/D168.md), after the sync
                // task's backoff. When a power loss cut the file's commit, the world made that
                // disagreement, and the wait is backed as a fault's is (docs/decisions/D586.md).
                // Only a boot doubts; a booted engine's StagedLost is judged as before. Staging is
                // read after the tick: the boot may have moved a local course's files up to level
                // 0 first, the doubted one among them, and it leaves that file staged.
                let doubted = booting
                    && matches!(
                        stats.event,
                        Some(
                            Event::Retrying {
                                fault: lsr_core::Fault::StagedLost,
                                ..
                            } | Event::Degraded {
                                cause: DegradedCause::Stalled(lsr_core::Stall::StagedLost),
                                ..
                            }
                        )
                    )
                    && self.w.newest_staged_cut();
                let faulted = self.faults_fired() != faults0 || damaged || doubted;
                if damaged {
                    self.report
                        .reach
                        .bump("drain.backlog.excused_by_staged_damage");
                }
                if doubted {
                    self.report
                        .reach
                        .bump("drain.backlog.excused_by_cut_staged");
                }
                pace = self.judge_backlog(timed, &tick, faulted, (&step, &stats))?;
            }
            match step {
                Step::Stopped(cause) if self.stop_expected(cause) => return Ok(()),
                Step::Stopped(cause) => {
                    return Err(bug_fault(format!("the engine stopped: {cause:?}")));
                }
                Step::Degraded(cause) => self.degraded_expected(cause)?,
                Step::Ran | Step::Drained(_) | Step::Crashed => {}
            }
            if stats.event.as_ref().is_some_and(|event| until(self, event))
                && self.report.spins == spins
            {
                return Ok(());
            }
        }
        within(
            Bound::DrainTicks,
            u64::from(DRAIN_TICKS).saturating_add(1),
            u64::from(DRAIN_TICKS),
        )
    }

    /// A task degraded by a persistent fault the run does not expect is a
    /// bug, as a stop for it would be. `Bug` is never expected. A stall is a
    /// retried fault that kept failing: as expected as the retries were before
    /// they were reported as a stall.
    fn degraded_expected(&self, cause: DegradedCause) -> Result<(), Violation> {
        // A stall and a hole in the replica are states no scenario or draw has to declare.
        let expected = matches!(
            cause,
            DegradedCause::Stalled(_) | DegradedCause::ReplicaHole
        ) || self.cause_expected(cause)
            || self.foreign_input_refused(cause)
            || self.replaced_input_refused(cause)?;
        if cause != DegradedCause::Bug && expected {
            Ok(())
        } else {
            Err(Violation::UnexpectedDegraded { cause })
        }
    }

    fn note_recovered(&mut self) -> Result<(), Violation> {
        let mut recovered = Vec::new();
        for (was, task) in self.degraded.iter_mut().zip(Task::ALL) {
            let now = self.actor.degraded(task).is_some();
            if *was && !now {
                recovered.push(task);
            }
            *was = now;
        }
        for task in recovered {
            if self.record {
                self.report.seen.push(Seen::Recovered(task));
            }
            if task == Task::Maintenance {
                self.judge_recovery_over_damage()?;
            }
        }
        Ok(())
    }

    /// Maintenance recovered: no level whose merge the store's record showed failing over a
    /// damaged input this process may still take the input the engine found (the only damaged
    /// one its failing attempt read whole) as an input of its next merge. A second damaged input
    /// is the engine's to find on a later merge, not before (`docs/decisions/D458.md`).
    fn judge_recovery_over_damage(&mut self) -> Result<(), Violation> {
        let found: Vec<(lsr_core::Level, FileKey)> = std::mem::take(&mut self.damage_found)
            .into_iter()
            .filter_map(|(level, found)| found.key.map(|key| (level, key)))
            .collect();
        self.report.reach.bump(if found.is_empty() {
            "recovery_over_damage.skipped"
        } else {
            "recovery_over_damage.judged"
        });
        for (level, key) in found {
            if self.w.remote_merge_inputs(level).contains(&key) {
                return Err(Violation::RecoveredOverDamage {
                    level: level.get(),
                    key: key.to_string(),
                });
            }
        }
        Ok(())
    }

    fn hold_marked(&mut self, hold: crate::generate::Hold, ticks: u8) -> Result<(), Violation> {
        let held = self.hold(hold, ticks);
        if self.trace {
            self.report.trace.push("    hold ended".to_owned());
        }
        held
    }

    fn kill_after_fault(&mut self, step: Step, fired0: (Fired, Fired), taken0: usize) -> Step {
        let fired_now = (self.remote_fired(), fired(&self.w.staging_faults));
        let store = fired_now.0.all > fired0.0.all || fired_now.1.all > fired0.1.all;
        let source = self.w.sqlite.taken_injections().len() > taken0;
        let alive = matches!(step, Step::Ran | Step::Degraded(_) | Step::Stopped(_));
        if !(self.kill_after_fault && self.kill_armed && alive && (store || source)) {
            return step;
        }
        self.kill_armed = false;
        let lost = self.w.crash(CrashKind::Process);
        self.note_lost(&lost);
        if self.trace {
            self.report
                .trace
                .push(format!("    then killed after a fault, lost: {lost:?}"));
        }
        self.crashed(CrashKind::Process);
        Step::Crashed
    }

    fn crash_tick(&mut self, kind: CrashKind) -> Result<(), Violation> {
        let mut plan = self.w.pick_crash(self.last_polls);
        plan.kind = kind;
        if matches!(self.step(Some(plan))?.0, Step::Crashed) {
            return Ok(());
        }
        // The tick ended first: the machine fails right after it instead.
        let lost = self.w.crash(kind);
        self.note_lost(&lost);
        if self.trace {
            self.report
                .trace
                .push(format!("    then crashed: {kind:?}, lost: {lost:?}"));
        }
        self.crashed(kind);
        Ok(())
    }

    /// Whether the engine, after `event`, has sent every staged file, so that a drain asked again
    /// can end. The engine is idle for a tick while a part of an upload is on its way, and a
    /// drain asked then runs out of the same grace on the same file. Maintenance that the store
    /// denies, or that a damaged file on the replica keeps degraded, never comes to rest and a
    /// drain runs none of it, so its report will do as well.
    fn drainable(&self, event: &Event) -> bool {
        match event {
            Event::Idle
            | Event::CheckpointDeferred { .. }
            | Event::Degraded {
                task: Task::Maintenance,
                cause: DegradedCause::StoreDenied | DegradedCause::RemoteCorrupt,
                ..
            }
            // A reader keeps the TRUNCATE blocked, or holds its backlog copy back, and the
            // engine asks again in an interval.
            | Event::Checkpointed {
                mode: lsr_core::CheckpointMode::Truncate,
                busy: true,
            }
            | Event::CheckpointHeldBack {
                mode: lsr_core::CheckpointMode::Truncate,
            } => self.nothing_staged_waits(),
            // The newest file on the replica is damaged and no local copy is left to repair it, or a
            // higher file already holds it, so the copy may not go over it.
            Event::Degraded {
                task: Task::Sync | Task::Upload,
                cause: DegradedCause::RemoteCorrupt,
                ..
            } => self.tip_damaged() || self.tip_damaged_under_held_file(),
            // Nothing staged can go up until an operator acts, and the drain ends at its deadline.
            Event::Degraded {
                task: Task::Sync | Task::Upload,
                cause: DegradedCause::PageSizeChanged { .. },
                ..
            } => true,
            Event::Booted { .. }
            | Event::Synced { .. }
            | Event::Checkpointed { .. }
            | Event::CheckpointHeldBack { .. }
            | Event::Uploaded(_)
            | Event::Sending { .. }
            | Event::Maintained { .. }
            | Event::Resnapshot(_)
            | Event::Clamped(_)
            | Event::TakeoverWanted(_)
            | Event::CounterUncompared { .. }
            | Event::Replaced { .. } | Event::CorruptInput { .. }
            | Event::Retrying { .. }
            | Event::WritesHeld { .. }
            | Event::Degraded { .. } => false,
        }
    }

    /// Whether the replica's newest level-0 file, as a boot reads it back, is one the store itself
    /// damaged, whose stored bytes still do not decode whole ([`Self::damaged_tip_key`]), and
    /// staging has no whole copy of it to send again: none, or one a meta operation tore
    /// ([`Self::staged_copy_torn`]). Nothing the engine may do repairs that. Damage anywhere
    /// else, damage a whole write has since replaced, or a whole copy still staged, is no excuse:
    /// an upload that stays degraded then is stuck (docs/decisions/D478.md, D579).
    fn tip_damaged(&self) -> bool {
        self.damaged_tip_key().is_some_and(|key| {
            let staged = crate::store::staged_key_of(key);
            !self.w.staged_level_zero().contains(&staged) || self.staged_copy_torn(&staged)
        })
    }

    /// Whether staging's copy of `key` holds the very bytes a meta operation of the run left when
    /// it damaged the file ([`Runner::damaged_staged`]), and they do not decode whole. Such a
    /// copy can repair nothing, as one that is gone cannot. Read from the world's record and the
    /// staged bytes, never the engine's word: a staged file the engine itself left torn, or one
    /// written whole since, excuses nothing.
    fn staged_copy_torn(&self, key: &FileKey) -> bool {
        let digest = self.w.staged_digest(key);
        digest.is_some()
            && self
                .damaged_staged
                .iter()
                .any(|(damaged, left)| damaged == key && digest == Some(*left))
            && crate::world::read_all(&self.w.staging_raw, key)
                .is_ok_and(|bytes| crate::world::decoded(&bytes).is_none())
    }

    /// Whether the replica's newest level-0 file, as a boot reads it back, is one the store itself
    /// damaged, whose bytes are still damaged now ([`Self::damaged_tip_key`]), while a level 1 to
    /// 9 file on the replica already holds its newest transaction. The engine then never writes its
    /// staged copy over the damage: the transaction would have a second content beside the higher
    /// file, so it reports `RemoteCorrupt` until an operator acts (docs/decisions/D063.md, D477).
    /// Read from the store's own bytes, never the engine's word; a copy still staged changes
    /// nothing here, unlike [`Self::tip_damaged`].
    fn tip_damaged_under_held_file(&self) -> bool {
        self.damaged_tip_key().is_some_and(|key| {
            let tip = key.range().max();
            self.w.remote_raw.stored().iter().any(|info| {
                info.key != key
                    && info.key.level() != lsr_core::Level::ZERO
                    && info.key.range().contains(tip)
            })
        })
    }

    /// The replica's newest level-0 key as a boot reads it back (the single-id key at the
    /// replica's newest id), when the
    /// store damaged it and its stored bytes still do not decode whole; `None` otherwise. The
    /// store's record alone keeps a key it damaged once even after a whole write over it.
    fn damaged_tip_key(&self) -> Option<FileKey> {
        let tip = self.w.remote_newest().and_then(Txid::new)?;
        let stored: Vec<FileKey> = (self.w.remote_raw.stored().into_iter())
            .map(|info| info.key)
            .collect();
        torn_tip(tip, &stored, &self.w.remote_faults.damaged(), |key| {
            crate::world::read_all(&self.w.remote_raw, key)
                .is_ok_and(|bytes| crate::world::decoded(&bytes).is_none())
        })
    }

    /// The staged files past the replica's newest transaction, while that one is damaged for good
    /// ([`Self::tip_damaged`]); with the tip's own staged copy too when a higher file holds the
    /// tip ([`Self::tip_damaged_under_held_file`]), since the engine keeps that copy as well; empty
    /// otherwise.
    fn staged_past_damaged_tip(&self) -> Vec<FileKey> {
        let held = self.tip_damaged_under_held_file();
        if !self.tip_damaged() && !held {
            return Vec::new();
        }
        let tip = self.w.remote_newest();
        let mut staged = self.w.staged_level_zero();
        staged.retain(|key| {
            let max = Some(key.range().max().get());
            max > tip || (held && max == tip)
        });
        staged
    }

    /// The slices of new bytes one drain may send ([`slices_to_drain`]).
    /// The files it may send are those staging lists and the one an outside edit took from
    /// under a send ([`Self::unstaged_open`]).
    fn drain_slices(&self) -> Result<u64, Violation> {
        let staged = self
            .w
            .staged_files()
            .map_err(|err| bug_fault(format!("the drain could not list staging: {err}")))?;
        let open = (self.unstaged_open > 0).then_some(self.unstaged_open);
        let sizes: Vec<u64> = staged.iter().map(|file| file.size).chain(open).collect();
        Ok(slices_to_drain(
            self.limits().slice_bytes,
            self.page_len(),
            u64::from(self.w.sqlite.db_size()),
            u64::from(self.w.sqlite.mx_frame()),
            &sizes,
        ))
    }

    /// The page size in bytes.
    fn page_len(&self) -> u64 {
        u64::try_from(self.w.sqlite.page_size().bytes()).unwrap_or(u64::MAX)
    }

    /// Stops the engine and runs it until it says it is drained.
    ///
    /// A task the scenario's fault keeps degraded may outlast the grace: the
    /// drain then ends at its deadline, as a stop for that fault would end it.
    fn drain(&mut self) -> Result<(), Violation> {
        self.actor
            .begin_shutdown(self.timers_now().saturating_add(SHUTDOWN_GRACE));
        let (mut degraded, mut restarts) = (false, 0_u64);
        let mut owed: Vec<FileKey> = Vec::new();
        // A tick that sends a slice past the furthest byte of the file in flight moves the
        // backlog on, so it does not count against the tick cap, as in `Self::settle`
        // (docs/decisions/D284.md). Such slices have their own cap, set by what is staged. A
        // slice that sends bytes again (a retry from the start, or a tick that sent nothing)
        // counts as a tick, so an upload that never finishes still fails the run.
        let (mut ticks, mut slices, mut reached) = (0_u32, 0_u64, 0_u64);
        let mut slice_cap = self.drain_slices()?;
        while ticks < DRAIN_TICKS {
            let (step, stats) = self.step(None)?;
            match stats.event {
                Some(Event::Sending { bytes }) if bytes > reached => {
                    (slices, reached) = (slices.saturating_add(1), bytes);
                    within(Bound::DrainSlices, slices, slice_cap)?;
                }
                // Only a finished file starts the next; a listing is no progress through one.
                Some(Event::Uploaded(lsr_core::Did::Put(_) | lsr_core::Did::AlreadyPut(_))) => {
                    (ticks, reached) = (ticks.saturating_add(1), 0);
                }
                _ => ticks = ticks.saturating_add(1),
            }
            match step {
                Step::Drained(txid) => {
                    self.drained(txid)?;
                    // A drain that finished after every fault healed ran sync and
                    // upload to the end: a stall of either left now is one nothing
                    // causes. A drain runs no other task, so their stalls wait for
                    // the settle window.
                    if self.settling {
                        self.no_stall_left(&[Task::Sync, Task::Upload])?;
                    }
                    return self.judge_drained();
                }
                Step::Stopped(StopCause::Shutdown) if degraded || self.rate_active => {
                    // A drain excused for the damage keeps what it could not send.
                    let staged = self.w.staged_level_zero();
                    if let Some(gone) = owed.iter().find(|key| !staged.contains(key)) {
                        return Err(bug_fault(format!(
                            "a drain behind a damaged file dropped {gone:?} from staging"
                        )));
                    }
                    return Ok(());
                }
                // The grace ran out with work left: the operator starts the engine again, it
                // runs until it is idle, and the drain is asked again. Draining at once would
                // send the same backlog from its start each time and, once a backlog takes
                // longer than the grace to send, never end (seen once I/O cost time).
                // An app that holds the write lock (a spilled transaction) keeps the engine's
                // checkpoint deferred, which is as idle as the engine gets until it lets go.
                Step::Stopped(StopCause::Shutdown) => {
                    restarts = restarts.saturating_add(1);
                    within(Bound::DrainsAskedAgain, restarts, DRAIN_RESTARTS)?;
                    self.reboot();
                    let pace = self.backlog_pace();
                    self.settle(Self::drainable, pace)?;
                    // The new engine sends the backlog that is staged now from its start.
                    (slices, slice_cap, reached) = (0, self.drain_slices()?, 0);
                    owed = self.staged_past_damaged_tip();
                    if !owed.is_empty() {
                        self.report.reach.bump("drain.damaged_tip");
                    }
                    if (self.damaged_tip_key())
                        .is_some_and(|key| self.staged_copy_torn(&crate::store::staged_key_of(key)))
                    {
                        self.report.reach.bump("drain.damaged_tip_torn_copy");
                    }
                    if self.tip_damaged_under_held_file() {
                        self.report.reach.bump("drain.damaged_tip_held_above");
                    }
                    self.actor
                        .begin_shutdown(self.timers_now().saturating_add(SHUTDOWN_GRACE));
                }
                Step::Degraded(cause) => {
                    self.degraded_expected(cause)?;
                    degraded |= self.excused(cause);
                }
                Step::Stopped(cause) if self.stop_expected(cause) => return Ok(()),
                Step::Stopped(cause) => {
                    return Err(bug_fault(format!(
                        "the engine stopped in a drain: {cause:?}"
                    )));
                }
                // A restart (an operator's `lsr trust-local` after a refusal) brings
                // up an engine that was never asked to drain.
                Step::Crashed => {
                    self.actor
                        .begin_shutdown(self.timers_now().saturating_add(SHUTDOWN_GRACE));
                }
                Step::Ran => {}
            }
        }
        within(
            Bound::DrainTicks,
            u64::from(DRAIN_TICKS).saturating_add(1),
            u64::from(DRAIN_TICKS),
        )
    }

    /// The operator stops the engine with `grace_ms` to drain in; a fresh one boots later, even
    /// when the drain ran out of time ([`Op::Stop`]).
    fn stop_within(&mut self, grace_ms: u64) -> Result<(), Violation> {
        self.report.shutdowns = self.report.shutdowns.saturating_add(1);
        let grace = Duration::from_millis(grace_ms);
        self.actor
            .begin_shutdown(self.timers_now().saturating_add(grace));
        for _ in 0..DRAIN_TICKS {
            match self.step(None)?.0 {
                Step::Drained(txid) => {
                    self.drained(txid)?;
                    self.judge_drained()?;
                    self.reboot();
                    self.app.restarted(self.op_began_at);
                    return Ok(());
                }
                Step::Stopped(StopCause::Shutdown) => {
                    self.reboot();
                    self.app.restarted(self.op_began_at);
                    return Ok(());
                }
                Step::Stopped(cause) => {
                    return Err(bug_fault(format!(
                        "the engine stopped in a drain: {cause:?}"
                    )));
                }
                Step::Degraded(cause) => self.degraded_expected(cause)?,
                Step::Crashed | Step::Ran => {}
            }
        }
        within(
            Bound::DrainTicks,
            u64::from(DRAIN_TICKS).saturating_add(1),
            u64::from(DRAIN_TICKS),
        )
    }

    /// A drain that says it finished names a transaction that covers every
    /// staged level-0 file and that the replica's newest level-0 file of the engine's reaches:
    /// nothing staged was left behind.
    fn drained(&self, txid: Option<Txid>) -> Result<(), Violation> {
        // A staging backup put back under a running engine holds files it
        // never staged and does not upload.
        let staged = self
            .w
            .newest_engine_staged(self.put_back)
            .map_err(|e| bug_fault(e.to_string()))?;
        let staged = staged.map(|file| file.key.range().max());
        // Another writer's file past the drained transaction is not the engine's to have sent,
        // and the engine learns of it only at its next listing, which a drain does not make.
        let remote = self
            .w
            .remote_level_zero()
            .map_err(|e| bug_fault(e.to_string()))?
            .iter()
            .filter(|file| {
                let foreign = self.w.go.stands(&file.key, file.size);
                !(foreign && Some(file.key.range().max()) > txid)
            })
            .last()
            .map(|file| file.key.range().max());
        // A bucket rollback can take the drained file after the engine
        // confirmed it; the engine learns of it only at its next listing.
        let rolled_back = txid.is_some_and(|txid| self.w.lost.contains(&txid));
        if staged > txid || (remote != txid && !rolled_back) {
            return Err(bug_fault(format!(
                "a drain finished at {txid:?} with {staged:?} staged and {remote:?} on the replica"
            )));
        }
        Ok(())
    }

    /// The app's commit inside the tick that just ran, if it made one: the
    /// spilled pages went with it.
    fn took_commit_in_tick(&mut self) -> Option<(crate::CommitId, usize)> {
        let taken = self.w.take_commit_in_tick()?;
        self.report.commits_in_tick = self.report.commits_in_tick.saturating_add(1);
        self.spilled.clear();
        let n = u64::try_from(taken.pages).unwrap_or(u64::MAX);
        self.max_tx_pages = self.max_tx_pages.max(n);
        Some((taken.id, taken.staged_from))
    }

    /// One tick in which the app commits `count` pages right before a
    /// checkpoint takes its barrier, if the tick takes one; under
    /// [`ClockLaw::EachRead`], half the time right before the sync reads the
    /// committed end instead, drawn from a stream of its own.
    fn commit_in_tick(&mut self, count: u8) -> Result<(), Violation> {
        let size = self.w.sqlite.db_size();
        let mut all = self.spilled.clone();
        all.extend(self.pick_pages(u32::from(count), size));
        let site = match self.w.sim_clock.law() {
            ClockLaw::EachRead if self.sites.below(2) == 0 => InTickSite::BeforeCommittedRead,
            ClockLaw::EachRead | ClockLaw::PerTick => InTickSite::BeforeBarrier,
        };
        self.report
            .reach
            .bump(format!("in_tick.{}", variant(&site)));
        self.w.arm_commit_in_tick(all, size, site);
        self.tick()
    }

    /// The frames a commit of `all` (the spilled pages first) adds to the WAL past the
    /// committed end: the frames the spill already wrote there, which the commit does not
    /// reuse, and one for every page of the transaction (SQLite writes a page again that it
    /// spilled and then changed).
    fn page_bytes(&self, fill: u32, created_at: u64) -> Vec<u8> {
        let size = self.w.sqlite.page_size().bytes();
        let mut data = vec![u8::try_from(fill % 256).unwrap_or(0); size];
        for (slot, byte) in data.iter_mut().zip(created_at.to_be_bytes()) {
            *slot = byte;
        }
        data
    }

    fn pick_pages(&self, count: u32, upto: u32) -> Vec<(PageNo, Vec<u8>)> {
        let size = self.w.sqlite.page_size();
        let mut numbers: Vec<u32> = (0..count)
            .map(|_| small(&self.rng, u64::from(upto)).saturating_add(1))
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        numbers
            .into_iter()
            .filter_map(|n| {
                let page = PageNo::new(n, size)?;
                let created_at = u64::from(self.report.steps) << 16 | u64::from(n);
                Some((page, self.page_bytes(small(&self.rng, 256), created_at)))
            })
            .collect()
    }

    fn all_pages(&self, upto: u32) -> Vec<(PageNo, Vec<u8>)> {
        let size = self.w.sqlite.page_size();
        (1..=upto)
            .filter_map(|n| {
                let page = PageNo::new(n, size)?;
                let created_at = u64::from(self.report.steps) << 16 | u64::from(n);
                Some((page, self.page_bytes(small(&self.rng, 256), created_at)))
            })
            .collect()
    }

    fn app_commit(&mut self, mut pages: Vec<(PageNo, Vec<u8>)>, db_size: u32) {
        let mut all = std::mem::take(&mut self.spilled);
        all.append(&mut pages);
        let before = self.w.sqlite.db_size();
        let landed = self.w.app_commit(&all, db_size);
        self.judge_commit_landed(landed.is_some());
        if let Some(id) = landed {
            self.app
                .logged(id, &all, db_size, self.w.sqlite.page_size());
            if db_size < before {
                self.report.reach.bump("commit.shrinks");
            }
            let n = u64::try_from(all.len()).unwrap_or(u64::MAX);
            self.max_tx_pages = self.max_tx_pages.max(n);
        } else {
            self.spilled = all;
        }
    }

    fn structured(&mut self, seq: u32, data: u8) {
        let size = self.w.sqlite.page_size();
        let before = self.w.sqlite.db_size();
        let mut pages = vec![
            (1, crate::structured::schema_page(size)),
            (2, crate::structured::counter_page(size, seq)),
            (3, vec![data; size.bytes()]),
        ];
        for n in before.saturating_add(1).max(4)..=crate::structured::PAGES {
            pages.push((n, vec![u8::try_from(n).unwrap_or_default(); size.bytes()]));
        }
        let pages = pages
            .into_iter()
            .filter_map(|(n, bytes)| Some((PageNo::new(n, size)?, bytes)))
            .collect();
        self.app_commit(pages, before.max(crate::structured::PAGES));
    }

    fn commit(&mut self, count: u8, grow: bool) {
        let size = self.w.sqlite.db_size();
        let new_size = if grow {
            size.saturating_add(small(&self.rng, 3).saturating_add(1))
        } else {
            size
        };
        let mut pages = self.pick_pages(u32::from(count), size);
        if grow {
            let added: Vec<_> = self
                .all_pages(new_size)
                .into_iter()
                .filter(|(page, _)| page.get() > size)
                .collect();
            pages.extend(added);
        }
        self.app_commit(pages, new_size);
    }

    /// SQLite leaves WAL mode, which a page-size change needs, only with
    /// every connection closed, the engine's read lock among them
    /// (`sqlite_rules::our_reader_blocks_leaving_wal_mode`). So the operator stops
    /// the engine, the app ends its readers and vacuums, and the engine starts
    /// again; a write transaction the app holds refuses the vacuum.
    fn resize(&mut self, new: PageSize) {
        let old = self.w.sqlite.page_size();
        if self.lenient && !self.expected_sizes.contains(&old) {
            self.expected_sizes.push(old);
        }
        self.w.crash(CrashKind::Process);
        for id in std::mem::take(&mut self.readers) {
            self.w.sqlite.other_process_reader_end(id);
        }
        if self.w.app_vacuum(new).is_some() {
            self.spilled.clear();
        }
        self.crashed(CrashKind::Process);
    }

    /// The page sizes of every file staged or published: a replica prefix
    /// holds one, so a change the replica did not follow stops the engine
    /// before it stages anything. The exceptions are [`Self::late_first_file`] and
    /// [`Self::late_under_newer`].
    fn page_sizes(&self) -> Result<PageSizes, Violation> {
        let sizes = self.w.page_sizes(self.put_back).map_err(bug_fault)?;
        let Some((_, first)) = sizes.first() else {
            return Ok(PageSizes::NoFile);
        };
        if let Some((key, other)) = sizes.iter().find(|(_, size)| size != first) {
            if self.late_first_file(&sizes) {
                return Ok(PageSizes::LateFirstFile);
            }
            if self.late_under_newer(&sizes)? {
                return Ok(PageSizes::LateUnderNewer);
            }
            return Err(bug_fault(format!(
                "{key} has page size {other:?} where the replica has {first:?}"
            )));
        }
        Ok(PageSizes::One(*first))
    }

    /// Fails the run over files of two page sizes, and counts the two cases allowed. Every caller
    /// has judged the restores first.
    fn judge_page_sizes(&mut self) -> Result<(), Violation> {
        match self.page_sizes()? {
            PageSizes::NoFile | PageSizes::One(_) => {}
            PageSizes::LateFirstFile => self.report.reach.bump("check.late_put.first_file"),
            PageSizes::LateUnderNewer => self.report.reach.bump("check.late_put.under_newer"),
        }
        Ok(())
    }

    /// Whether a stop is one the run expects: another writer's, as its cause is, or a
    /// drain's deadline where the scenario's fault is expected.
    fn stop_expected(&self, cause: StopCause) -> bool {
        if cause == StopCause::OtherWriter {
            self.cause_expected(DegradedCause::OtherWriter)
        } else {
            self.allow_stop
        }
    }

    /// Whether a persistent cause is one the run expects: a scenario's, a drawn
    /// operation's, or a page-size change between the files staged or published and the
    /// database.
    fn cause_expected(&self, cause: DegradedCause) -> bool {
        if let DegradedCause::PageSizeChanged { was, now } = cause {
            // The files of the old size may all be gone (a bucket rollback, a
            // wiped staging directory) while the engine still remembers it.
            let remembered = self.expected_sizes.contains(&was);
            return now == self.w.sqlite.page_size()
                && (remembered
                    || matches!(self.page_sizes(), Ok(PageSizes::One(size)) if size == was));
        }
        // An object a size mismatch left short and a delete could not remove
        // is real damage in the replica, as a corrupted publish is.
        self.allow_stop
            || (cause == DegradedCause::RemoteCorrupt && self.remote_damage_stands())
            || (cause == DegradedCause::OtherWriter && self.late_stop_excused)
            || self
                .expected
                .iter()
                .any(|want| std::mem::discriminant(want) == std::mem::discriminant(&cause))
    }

    /// Notes what a maintenance job that has read from the replica may have met by the end of a
    /// tick ([`Self::job_damage`]).
    fn note_job_damage(&mut self) {
        if !self.job_reads.is_empty() {
            let faults = &self.w.remote_faults;
            self.job_damage.extend(faults.damaged());
            (self.job_damage).extend(faults.flipped().split_off(self.tick_flips));
        }
    }

    /// Holds a `RemoteCorrupt` report to the object it is about. Maintenance's is about the input
    /// it named (`Event::CorruptInput`; a report that names none is not judged here): the replica
    /// held it damaged or a read of it lied while the job ran ([`Self::job_damage`]), or the other
    /// writer's chain explains it ([`Self::foreign_compaction_refused`], or
    /// [`Self::refilled_by_another`] after a bucket rollback), or the file does not continue the
    /// one before it because one of the two was replaced ([`Self::replaced_input`]). The sync and
    /// upload tasks' is about the replica's newest transaction: that file is damaged, or a read of
    /// one ending there lied in this tick.
    /// Damage elsewhere on the replica, or a fault the run only expected, explains no refusal of
    /// a sound file.
    fn judge_corrupt_report(&mut self, task: Task) -> Result<(), Violation> {
        let faults = &self.w.remote_faults;
        let lied = faults.flipped().split_off(self.tick_flips);
        let explained = match task {
            Task::Maintenance => {
                let Some(key) = self.corrupt_input else {
                    return Ok(());
                };
                self.job_damage.contains(&key)
                    || self.foreign_compaction_refused(key)
                    || self.refilled_by_another(key)
                    || self.replaced_input(key)?
            }
            Task::Sync | Task::Upload => {
                let tip = self.w.remote_newest();
                self.damaged_tip_key().is_some()
                    || (lied.iter()).any(|key| Some(key.range().max().get()) == tip)
            }
            // Neither reads the replica.
            Task::Checkpoint | Task::Prune => false,
        };
        self.report
            .reach
            .bump(format!("corrupt_report.{task:?}.judged"));
        if explained {
            Ok(())
        } else {
            Err(Violation::UnexpectedDegraded {
                cause: DegradedCause::RemoteCorrupt,
            })
        }
    }

    /// Whether the merge that named the engine's level-0 file `key` refused a chain a bucket
    /// rollback let another writer into: the rollback took one of the engine's transactions, the
    /// other writer put a file of a smaller database under its id, and the engine's later files
    /// were built on the one that went (`docs/decisions/D730.md`). Proved from the store's bytes:
    /// some page of `key` is past the end of that file and within the newest input, no later
    /// input holds it, and no later file of the engine's owed a copy ([`Self::owes_no_copy`]).
    fn refilled_by_another(&self, key: FileKey) -> bool {
        let read = |key: &FileKey| crate::world::read_all(&self.w.remote_raw, key).ok();
        let foreign = |key: &FileKey| {
            read(key)
                .is_some_and(|bytes| self.w.go.holds(key, crate::store::content_digest(&bytes)))
        };
        let file = |key: &FileKey| read(key).as_deref().and_then(crate::world::decoded);
        if key.level() != lsr_core::Level::ZERO || foreign(&key) {
            return false;
        }
        let Some(named) = file(&key) else {
            return false;
        };
        // The merge's inputs after `key`: the files that follow on from it. The job may have read
        // others, for a listing or an upload.
        let mut later = Vec::new();
        let mut next = key.range().max().next();
        for input in (self.corrupt_reads.iter()).filter(|read| read.level() == key.level()) {
            if Some(input.range().min()) == next {
                let Some(file) = file(input) else {
                    return false;
                };
                later.push((*input, file, foreign(input)));
                next = input.range().max().next();
            }
        }
        let Some(end) = (later.iter().max_by_key(|(input, ..)| input.range().max()))
            .map(|(_, newest, _)| newest.fields.commit)
        else {
            return false;
        };
        let smallest = (later.iter())
            .filter(|(input, _, foreign)| *foreign && self.w.lost.contains(&input.range().max()))
            .map(|(_, theirs, _)| theirs.fields.commit)
            .min();
        named.pages.iter().map(|(page, _)| page.get()).any(|page| {
            smallest.is_some_and(|commit| commit < page)
                && page <= end
                && later.iter().all(|(input, file, foreign)| {
                    file.pages.iter().all(|(held, _)| held.get() != page)
                        && (*foreign || self.owes_no_copy(page, *input))
                })
        })
    }

    /// Whether an object the store left short or changed (a size mismatch on a replace, a
    /// corrupted publish) is still on the replica. The engine reads such a key only when
    /// maintenance merges across it, so its `RemoteCorrupt` then is a true report of damage the
    /// run itself made, however long after the fault, and not a bug. A damaged key that is gone
    /// from the replica excuses nothing.
    fn remote_damage_stands(&self) -> bool {
        // One rewritten since counts too: a report may name the damage it read before.
        let damaged = self.w.remote_faults.dealt();
        self.w
            .remote_raw
            .stored()
            .iter()
            .any(|info| damaged.contains(&info.key))
    }

    /// Whether `cause` is maintenance's `RemoteCorrupt` over a file the other writer put: the
    /// tick's merge named the input it could not take (`Event::CorruptInput`) and
    /// [`Self::foreign_compaction_refused`] proves the refusal true from the store's bytes.
    /// Another task's `RemoteCorrupt` excuses nothing. Each excuse is counted.
    fn foreign_input_refused(&self, cause: DegradedCause) -> bool {
        let maintenance = self
            .actor
            .degraded(Task::Maintenance)
            .is_some_and(|degraded| degraded.cause == DegradedCause::RemoteCorrupt);
        let judged = cause == DegradedCause::RemoteCorrupt && maintenance;
        let foreign = self
            .corrupt_input
            .is_some_and(|key| self.foreign_compaction_refused(key));
        if judged && self.corrupt_input.is_some() {
            self.w.taint.corrupt_judged();
        }
        let excused = judged && foreign;
        if excused {
            self.w.taint.corrupt_excused();
        }
        excused
    }

    /// Whether `cause` is maintenance's `RemoteCorrupt` over a file [`Self::replaced_input`]
    /// explains.
    fn replaced_input_refused(&self, cause: DegradedCause) -> Result<bool, Violation> {
        let maintenance = self.actor.degraded(Task::Maintenance);
        match self.corrupt_input {
            Some(key)
                if cause == DegradedCause::RemoteCorrupt
                    && maintenance.is_some_and(|d| d.cause == cause) =>
            {
                self.replaced_input(key)
            }
            Some(_) | None => Ok(false),
        }
    }

    /// Whether the engine said that the level-0 file `key` does not continue the one before it, the
    /// two headers show it, and one of the two holds the older of two contents sent under its key
    /// (`docs/decisions/D718.md`).
    fn replaced_input(&self, key: FileKey) -> Result<bool, Violation> {
        let follows = |previous: &FileKey| {
            crate::store::is_uploaded_tx(*previous)
                && previous.range().max().next() == Some(key.range().min())
        };
        let Some(previous) = self.corrupt_previous.filter(follows) else {
            return Ok(false);
        };
        let seam = [previous, key];
        let files = crate::oracle::replica_files(&self.w.remote_raw);
        if !(seam.iter()).all(|key| files.iter().any(|file| file.key == *key)) {
            return Ok(false);
        }
        let older = crate::oracle::older_held(&self.w.remote_raw, &files, &self.w.sent_twice())?;
        Ok(older.iter().any(|one| seam.contains(&one.key))
            && crate::oracle::out_of_line(&self.w.remote_raw, &files, seam)?)
    }

    /// Whether the merge that named `key` refused a file the other writer put, for a page its own
    /// chain dropped. At level 0 the file must sit at an id a bucket rollback took from the engine
    /// (`docs/decisions/D730.md`), or at ids a takeover record of this process
    /// covers, no further than the run's own record allows ([`Self::record_allows`]): the
    /// engine took the file as its own by that record and built on it, the limit of one
    /// replicator per path (`docs/decisions/D588.md`, D633). Never by what the engine staged or
    /// confirmed, its word about the very ids in question. Above level 0 it is a compaction of
    /// the other writer's (`docs/decisions/D530.md`).
    /// The other writer
    /// compacts level-0 files into level 1 with its own copies where it has them, so its level-1
    /// file can hold a commit the engine's files at the same ids never shrank to; a merge of it
    /// with a later input that regrew past a page and never rewrote it refuses
    /// `PageNotRewritten` naming the shrunk file: a true report of a chain no database was.
    /// Proved from the store's bytes, never the engine's word: `key` holds the object the other
    /// writer last put there, byte for byte, and some page above its commit and within the
    /// merge's newest input's commit is held by no input of the merge at `key`'s level. Each
    /// input of the engine's own, above `key` or below it, must owe no copy of that page
    /// (`Self::owes_no_copy`): one that left out a page its own commits changed is the engine's
    /// defect, not the other writer's, and one below that dropped it turns the refusal the
    /// engine's file would have drawn into one naming the other writer's.
    fn foreign_compaction_refused(&self, key: FileKey) -> bool {
        if key.level() == lsr_core::Level::ZERO
            && self.taken_through.min(self.record_allows()) < Some(key.range().max())
            && !self.w.lost.contains(&key.range().max())
        {
            return false;
        }
        let read = |key: &FileKey| crate::world::read_all(&self.w.remote_raw, key).ok();
        let Some(named) =
            read(&key).filter(|bytes| self.w.go.holds(&key, crate::store::content_digest(bytes)))
        else {
            return false;
        };
        let Some(named) = crate::world::decoded(&named) else {
            return false;
        };
        let mut inputs = Vec::new();
        for input in self
            .corrupt_reads
            .iter()
            .filter(|read| read.level() == key.level())
        {
            match read(input).as_deref().and_then(crate::world::decoded) {
                Some(file) => inputs.push((*input, file)),
                // An input that does not decode whole proves nothing of what the merge saw.
                None => return false,
            }
        }
        let Some((_, newest)) = inputs.iter().max_by_key(|(input, _)| input.range().max()) else {
            return false;
        };
        // The engine's own inputs, told by their bytes: a length the other writer also put is not
        // enough to let a file skip the check below.
        let engines: Vec<FileKey> = (inputs.iter())
            .map(|(input, _)| *input)
            .filter(|input| {
                read(input).is_none_or(|bytes| {
                    !self.w.go.holds(input, crate::store::content_digest(&bytes))
                })
            })
            .collect();
        let page_size = named.fields.page_size;
        (named.fields.commit.saturating_add(1)..=newest.fields.commit).any(|page| {
            // A page no file can hold (the lock page) is no page the chain dropped.
            lsr_ltx::PageNo::new(page, page_size).is_some()
                && !inputs
                    .iter()
                    .any(|(_, file)| file.pages.iter().any(|(pgno, _)| pgno.get() == page))
                && engines.iter().all(|input| self.owes_no_copy(page, *input))
        })
    }

    /// Whether the engine's file `key` owed no copy of `page`: the model's database holds it
    /// alike at the commit staged as that file and at the one staged under the id just below it,
    /// the engine's own even where the other writer's file took the id. A page the file's own
    /// commits changed belongs in it, and its absence is the engine's defect.
    fn owes_no_copy(&self, page: u32, key: FileKey) -> bool {
        let Ok(bytes) = crate::world::read_all(&self.w.remote_raw, &key) else {
            return false;
        };
        let before = (key.range().min().get().checked_sub(1))
            .and_then(|id| self.w.model.staged_as(Txid::new(id)?, usize::MAX))
            .and_then(|commit| self.w.model.rec(commit))
            .map(|rec| std::rc::Rc::clone(&rec.image));
        match (before, self.staged_image(key, &bytes)) {
            (Some(before), Some(after)) => before.page(page) == after.page(page),
            (None, _) | (_, None) => false,
        }
    }

    /// The database the model says the engine's level-0 file `key` was staged from: the model's
    /// own note of what was staged under the id, never the WAL lookup the header alone would
    /// allow, since the header is the engine's word.
    fn staged_image(
        &self,
        key: FileKey,
        bytes: &[u8],
    ) -> Option<std::rc::Rc<crate::model::PageImage>> {
        let txid = key.range().max();
        let staged = match crate::store::wal_end(bytes) {
            Some((salts, end)) => self.w.model.staged_from(txid, salts, end, usize::MAX),
            None => self.w.model.staged_as(txid, usize::MAX),
        };
        staged
            .and_then(|commit| self.w.model.rec(commit))
            .map(|rec| std::rc::Rc::clone(&rec.image))
    }

    fn expect(&mut self, cause: DegradedCause) {
        if !self.expected.contains(&cause) {
            self.expected.push(cause);
        }
    }

    fn vacuum(&mut self, to: Option<PageSize>) {
        match to {
            Some(new) => self.resize(new),
            None if self.spilled.is_empty() => {
                let size = self.w.sqlite.db_size();
                let smaller = size > 1 && below(&self.rng, 3) == 0;
                let new_size = if smaller {
                    size.saturating_sub(1)
                } else {
                    size
                };
                let pages = self.all_pages(new_size);
                self.app_commit(pages, new_size);
            }
            None => {}
        }
    }

    /// The app drops up to `pages` pages from the end of the database, when it
    /// holds no open transaction.
    fn shrink(&mut self, pages: u8) {
        let size = self.w.sqlite.db_size();
        if !self.spilled.is_empty() || size < 2 {
            return;
        }
        let to = size.saturating_sub(u32::from(pages)).max(1);
        if self.w.app_shrink(to).is_some() {
            self.report.reach.bump("commit.shrinks");
        }
    }

    /// The other writer ([`crate::go_writer`]) runs beside the engine for `ticks` ticks, then
    /// stops; an engine that stopped for it is restarted by a supervisor, then resolved by the
    /// operator (`lsr trust-local` and a restart). Its files stay: nothing removes what it
    /// put, and restores inside its range are held to [`crate::taint`].
    fn second_writer(&mut self, ticks: u8) -> Result<(), Violation> {
        self.second_writer_with(ticks, false)
    }

    /// [`Self::second_writer`], with the replica judged also as the other writer starts
    /// ([`crate::generate::Hold::SecondWriter`]).
    fn second_writer_judged(&mut self, ticks: u8) -> Result<(), Violation> {
        self.second_writer_with(ticks, true)
    }

    fn second_writer_with(&mut self, ticks: u8, judged: bool) -> Result<(), Violation> {
        self.replica_edited();
        self.w
            .go_start()
            .map_err(|err| bug_fault(format!("the second writer could not list: {err}")))?;
        self.report.reach.bump("remote.second_writer");
        self.expect(DegradedCause::OtherWriter);
        // Only an engine that was running when the writer started, and has not booted since,
        // owes the stop: a boot's listing is recovery's to judge.
        self.go_watch = self.actor.booted();
        let mut stopped_here = false;
        // Go syncs as it opens the database, so the first turn puts; after a put no listing can
        // tell from the engine's own, the next turn is one it can.
        let mut owe_put = true;
        for at in 0..ticks {
            if judged && at == 0 {
                self.judge_held(crate::generate::Hold::SecondWriter, None)?;
            }
            owe_put = self.go_turn(owe_put)?;
            let step = self.step(None)?.0;
            match step {
                Step::Stopped(StopCause::OtherWriter) => {
                    stopped_here = true;
                    break;
                }
                Step::Stopped(cause) if self.stop_expected(cause) => {}
                Step::Stopped(cause) => {
                    return Err(bug_fault(format!("the engine stopped: {cause:?}")));
                }
                Step::Degraded(cause) => self.degraded_expected(cause)?,
                Step::Ran | Step::Drained(_) | Step::Crashed => {}
            }
        }
        // Restores are judged while the other writer's files stand, every time.
        if judged {
            self.judge_held(crate::generate::Hold::SecondWriter, None)?;
        } else {
            self.check_restores()?;
        }
        if stopped_here && self.restart_while_stopped()? {
            self.resolve_other_writer()?;
        }
        Ok(())
    }

    /// One tick's turn of the other writer: half the ticks nothing (Go writes only when the
    /// database changed, and may be quiet for long stretches), else a put, now and then a
    /// compaction, and rarely a put over an engine file at its length. Returns whether the next
    /// turn owes a put.
    fn go_turn(&mut self, owe_put: bool) -> Result<bool, Violation> {
        let failed =
            |err: lsr_core::StoreError| bug_fault(format!("the second writer's put failed: {err}"));
        if !owe_put && self.go_rng.below(2) == 0 {
            self.report.reach.bump("second_writer.quiet");
            return Ok(false);
        }
        self.replica_edited();
        let draw = if owe_put { 2 } else { self.go_rng.below(8) };
        if draw == 0 && self.w.go_same_size().map_err(failed)? {
            self.report.reach.bump("second_writer.same_size_unseen");
            return Ok(true);
        }
        if draw == 1 && self.w.go_compact().map_err(failed)? {
            self.report.reach.bump("second_writer.compacted");
            return Ok(owe_put);
        }
        match self.w.go_put().map_err(failed)? {
            Some(_) => {
                self.report.reach.bump("second_writer.put");
                Ok(false)
            }
            None => Ok(owe_put),
        }
    }

    /// The deadline for the stop another writer owes: a running engine that was up when the
    /// other writer started and was shown, by a listing of any levels in this tick, a file of
    /// that writer's it can tell from its own, stopped in this tick. A boot's listing is
    /// recovery's to judge, a crashed tick's died with it, a tick one of whose listings failed
    /// owes only that it merged and deleted nothing (it may have seen part of the whole), and a tick that found files this engine confirmed gone relists before it plans
    /// anything. A staging fault may fail the tick's step before it judged what it listed: that
    /// tick owes only that it put nothing on the replica, and the next whole listing owes the
    /// stop.
    fn judge_go_owed(
        &mut self,
        step: &Step,
        stats: &TickStats,
        (shown, at): &(crate::store::Listed, usize),
        read_faults: u32,
        (booting, staging_fired): (bool, bool),
    ) -> Result<(), Violation> {
        let skipped = matches!(
            step,
            Step::Stopped(_) | Step::Crashed | Step::Degraded(DegradedCause::RemoteRegressed)
        );
        if !self.go_watch || booting || skipped || self.remote_read_faults() != read_faults {
            return Ok(());
        }
        let failed_locally = staging_fired && failed_on_disk(stats.event.as_ref());
        let wrote = stats.remote.begins > 0 || stats.remote.commits > 0;
        // An upload of the engine's own file may have gone up before the listing that failed.
        let maintained =
            self.w
                .remote_recorder
                .events()
                .iter()
                .skip(*at)
                .any(|event| match event {
                    crate::RecorderEvent::Put { key, .. } => !crate::store::is_uploaded_tx(*key),
                    crate::RecorderEvent::Delete { .. } => true,
                });
        let cut_short = shown.failed && !maintained;
        let uploaders = uploader_listed(stats.event.as_ref());
        match self.go_owed(&shown.shown, uploaders)? {
            Some(_) if cut_short => {
                self.report
                    .reach
                    .bump("second_writer.owed_after_cut_listing");
                Ok(())
            }
            Some(_) if failed_locally && !wrote => {
                self.report
                    .reach
                    .bump("second_writer.owed_after_local_fault");
                Ok(())
            }
            Some(key) => Err(Violation::OtherWriterMissed {
                key: key.to_string(),
            }),
            None => Ok(()),
        }
    }

    /// A file the other writer put that a listing in this tick showed (`shown`) and must have
    /// stopped the running engine for: one standing as it was put, either past everything the
    /// engine staged, confirmed or sent a put for (no writer identity tells it from the engine's
    /// own at an id the engine already holds, and a put whose answer was lost may hold its id on
    /// the replica after a drop has emptied staging below it: docs/decisions/D400.md), or over a
    /// key the engine remembers putting at another length, which the engine judges from its
    /// maintenance listings alone and not from the uploader's (`uploaders`,
    /// docs/decisions/D727.md). What this process sent is read at
    /// the store, below the engine; the confirmed tip, from the engine, no further than the
    /// run's own record allows (docs/decisions/D550.md).
    fn go_owed(
        &self,
        shown: &[(lsr_core::FileKey, u64)],
        uploaders: bool,
    ) -> Result<Option<lsr_core::FileKey>, Violation> {
        let held = lsr_core::conformance::block_on(lsr_core::Inventory::load(&self.w.remote_raw))
            .map_err(|err| bug_fault(format!("listing the replica failed: {err}")))?;
        let sent = self
            .w
            .remote_recorder
            .newest_level_zero_begun(self.level_zero_begun_at_boot);
        // The confirmed tip is the engine's word, the belief under test, so it excuses no
        // further than this run's own record allows: what any of the engine's processes began a
        // put of, or what it was handed (`Self::handed_through`). A drop that vouched further
        // would otherwise have the engine confirm, and the judge excuse, the file it should stop
        // for (docs/decisions/D550.md).
        let begun = self.w.remote_recorder.newest_level_zero_begun(0);
        let claimed = self.actor.replicated().min(begun.max(self.handed_through));
        let ours = self.actor.staged().max(sent).max(claimed);
        Ok(held.files().iter().find_map(|info| {
            if !self.w.go.stands(&info.key, info.size) || !shown.contains(&(info.key, info.size)) {
                return None;
            }
            let past =
                crate::store::is_uploaded_tx(info.key) && ours < Some(info.key.range().max());
            let over = !uploaders
                && self
                    .engine_known
                    .owes(&info.key, info.size, &self.w.remote_recorder);
            (past || over).then_some(info.key)
        }))
    }

    /// The furthest a takeover record, the engine's own word, may make an id the engine's for the
    /// merge-refusal excuse (`docs/decisions/D633.md`): two ids past what any of its processes
    /// began a put of, or what it was handed.
    fn record_allows(&self) -> Option<lsr_ltx::Txid> {
        let begun = self.w.remote_recorder.newest_level_zero_begun(0);
        two_past(begun.max(self.handed_through))
    }

    /// The operator resolves a stop for another writer: with that writer stopped, it runs
    /// `lsr trust-local` and starts the engine again, whose first snapshot ends the range the
    /// writer's files taint.
    fn resolve_other_writer(&mut self) -> Result<(), Violation> {
        self.trust_local()?;
        self.w.taint.resolve(self.w.remote_recorder.len());
        self.report.reach.bump("second_writer.resolved");
        self.restart(CrashKind::Process);
        Ok(())
    }

    /// Whether the engine stopped for another writer again.
    ///
    /// A supervisor restarts an engine that stopped for another writer while
    /// that writer's file still stands: the boot refuses replica files nothing
    /// vouches for, so it must stop again, never boot and snapshot above the
    /// file.
    fn restart_while_stopped(&mut self) -> Result<bool, Violation> {
        self.restart(CrashKind::Process);
        for _ in 0..SETTLE_AFTER_RESTART {
            // The simulator's own record of the folder this boot starts from: no staged file and
            // no takeover record is a new working folder.
            let new_folder = self.w.staged_level_zero().is_empty() && self.takeover.is_none();
            let (step, stats) = self.step(None)?;
            // A boot that took a level-0 file the other writer put past everything it staged
            // or confirmed as history built above another writer, unless the boot proved the
            // local database is the replica's state (`Runner::local_is_replica`).
            let ours = self.actor.staged().max(self.actor.replicated());
            let listed = self
                .w
                .remote_level_zero()
                .map_err(|err| bug_fault(format!("listing the replica failed: {err}")))?;
            let theirs = listed.iter().find(|info| {
                self.w.go.stands(&info.key, info.size) && ours < Some(info.key.range().max())
            });
            if let Some(info) = theirs.filter(|_| matches!(stats.event, Some(Event::Booted { .. })))
                && !self.local_is_replica(new_folder)?
            {
                return Err(Violation::OtherWriterMissed {
                    key: info.key.to_string(),
                });
            }
            match step {
                Step::Stopped(StopCause::OtherWriter) => {
                    self.report
                        .reach
                        .bump("remote.second_writer_restart_stopped");
                    return Ok(true);
                }
                Step::Stopped(cause) if self.stop_expected(cause) => return Ok(false),
                Step::Stopped(cause) => {
                    return Err(bug_fault(format!("the engine stopped: {cause:?}")));
                }
                Step::Degraded(cause) => self.degraded_expected(cause)?,
                Step::Ran | Step::Drained(_) | Step::Crashed => {}
            }
        }
        Ok(false)
    }

    /// Whether a boot with a brand-new meta directory may build above the replica's files with
    /// no stop owed: the database the app sees holds, page for page, what a restore of the
    /// replica's newest transaction builds (then the replica holds nothing the database did not
    /// write, `docs/decisions/D347.md`), or the boot's folder is new and its counter is at or above the counter in that
    /// restore, the case a new working folder carries on from with a snapshot and a warning
    /// (`docs/decisions/D609.md`). The counters are read from the pages the simulator holds,
    /// never from the engine's event or belief.
    fn local_is_replica(&mut self, new_folder: bool) -> Result<bool, Violation> {
        let Ok((built, replica)) =
            crate::restores::run(&self.w.remote_raw, lsr_core::RestoreTarget::Latest)?
        else {
            return Ok(false);
        };
        let image = self.w.sqlite.image();
        let size = self.w.sqlite.page_size().bytes();
        let page_size = u32::try_from(size).unwrap_or(u32::MAX);
        if built.digest == lsr_history::Digest::of_pages(page_size, image.chunks(size.max(1))) {
            return Ok(true);
        }
        let carries_on = counter_excuses(
            &image,
            size,
            replica.page(1).zip(replica.page(2)).as_ref(),
            new_folder,
        );
        if carries_on {
            self.report.reach.bump("other_writer.counter_at_or_above");
        }
        Ok(carries_on)
    }

    fn remote_read_faults(&self) -> u32 {
        op_faults(&self.w.remote_faults, lsr_core::StoreOp::Read)
            .saturating_add(self.http_read_faults())
    }

    /// Another application connection commits: its own pages, never growing the database, and
    /// not in the app's log (the app does not redo another process's writes).
    fn other_connection_commit(&mut self, count: u8) {
        let size = self.w.sqlite.db_size();
        let pages = self.pick_pages(u32::from(count), size);
        let landed = self.w.other_writer_commit(&pages, size).is_some();
        self.judge_commit_landed(landed);
        if landed {
            self.report.reach.bump("commit.other_connection");
        }
    }

    fn spill(&mut self) {
        let size = self.w.sqlite.db_size();
        let pages = self.pick_pages(small(&self.rng, 3).saturating_add(1), size);
        if self.w.sqlite.spill(&pages) {
            self.spilled.extend(pages);
        }
    }

    fn reader(&mut self, begin: bool) {
        if begin {
            self.readers
                .push(self.w.sqlite.other_process_reader_begin());
        } else if !self.readers.is_empty() {
            let id = self.readers.remove(0);
            self.w.sqlite.other_process_reader_end(id);
        }
    }

    fn store_fault(
        &mut self,
        target: Target,
        op: lsr_core::StoreOp,
        ahead: u16,
        shape: crate::FaultShape,
    ) {
        self.kill_armed = true;
        if target == Target::Remote
            && matches!(
                shape,
                crate::FaultShape::CorruptPublish
                    | crate::FaultShape::ChecksumMismatch
                    | crate::FaultShape::FlipByteOnRead { .. }
            )
        {
            self.expect(DegradedCause::RemoteCorrupt);
        }
        if matches!(
            shape,
            crate::FaultShape::Rate { .. } | crate::FaultShape::Scratch(_)
        ) {
            self.rate_active = true;
        }
        if let Some(stop) =
            shape_error(&shape).and_then(|err| crate::domain::store_stop(target, err))
        {
            self.expect(stop);
        }
        let faults = match target {
            Target::Staging => &self.w.staging_faults,
            Target::Remote => &self.w.remote_faults,
        };
        faults.push_in(op, u32::from(ahead), shape);
    }

    fn scenario_bool(&self, what: &str, done: bool) -> Result<(), Violation> {
        self.step_done(what, Ok(done))
    }

    /// A scenario step that had nothing to act on fails the scenario; in a
    /// drawn history it is skipped.
    fn step_done(&self, what: &str, done: Result<bool, StagedEditError>) -> Result<(), Violation> {
        match done {
            Ok(false) if self.lenient => {
                self.marks.skip();
                Ok(())
            }
            other => Self::scenario_step(what, other),
        }
    }

    fn remote(&mut self, op: RemoteOp) -> Result<(), Violation> {
        self.replica_edited();
        let mut rolled_from = None;
        let done = match op {
            RemoteOp::PutUnrecognized => self.w.remote_put_unrecognized(),
            RemoteOp::PutOverBelowNewest => self.w.remote_put_over_below_newest(),
            RemoteOp::GoStart => {
                self.w
                    .go_start()
                    .map_err(|err| bug_fault(format!("the second writer could not list: {err}")))?;
                self.report.reach.bump("remote.second_writer");
                self.expect(DegradedCause::OtherWriter);
                self.go_watch = self.actor.booted();
                Ok(true)
            }
            RemoteOp::GoPut => self.w.go_put().map(|key| key.is_some()),
            RemoteOp::RemoveUnrecognized => {
                let w = &self.w;
                w.remote_level_zero().and_then(|files| {
                    files
                        .iter()
                        .rfind(|info| info.key.level() == lsr_core::Level::ZERO)
                        .map_or(Ok(false), |newest| {
                            w.remote_delete(&[newest.key]).map(|()| true)
                        })
                })
            }
            RemoteOp::RollBack => self.w.remote_roll_back(self.booted).map(|from| {
                rolled_from = from;
                from.is_some()
            }),
            RemoteOp::DropCreatedAt => {
                // A file's listed time is now later than its header's, and a compaction of it is
                // stamped from the header: an `AsOf` fixed before the compaction legitimately
                // reaches further after it, so restores between ticks end here.
                self.restoring = None;
                self.w.remote_drop_created_at()
            }
            RemoteOp::RefuseCreateOnly => {
                self.refuse_create_only();
                Ok(true)
            }
        };
        if matches!(op, RemoteOp::RollBack | RemoteOp::RemoveUnrecognized) {
            // An operation that found nothing to take excuses nothing.
            if matches!(done, Ok(true)) {
                self.w.history.excuse_regression();
                self.regressions = self.regressions.saturating_add(1);
            }
        }
        if matches!(op, RemoteOp::RollBack) {
            self.forget_taken_damage();
            if let Some(from) = rolled_from {
                self.w.acked.forget_from(from);
                // The engine may upload past the hole before it lists again, so the replica's
                // chain has a gap until a snapshot: a restore of its newest confirmed state is
                // damage, truthfully.
                self.expect(DegradedCause::RemoteCorrupt);
            }
            self.expect(DegradedCause::RemoteRegressed);
        }
        self.step_done(&format!("{op:?}"), done.map_err(StagedEditError::from))
    }

    /// A bucket rollback took files: a damaged input a merge failed over that went with them is no
    /// longer in its way, and a file put again under its key is another object
    /// ([`Self::judge_recovery_over_damage`]).
    fn forget_taken_damage(&mut self) {
        let Self {
            damage_found, w, ..
        } = self;
        damage_found.retain(|level, found| {
            found
                .key
                .is_none_or(|key| w.remote_merge_inputs(*level).contains(&key))
        });
    }

    fn env_fault(&mut self, fault: EnvFault) -> Result<(), Violation> {
        self.kill_armed = true;
        match fault {
            EnvFault::DeleteWal => {
                if self.w.sqlite.delete_wal() {
                    self.w.model.on_checkpoint();
                }
            }
            EnvFault::WipeStaging => {
                self.staging_disturbed = true;
                self.w.remote_recorder.staging_lost();
                let gone = self.w.staged_level_zero();
                if self.w.wipe_staging().is_ok() {
                    self.copies_lost.extend(gone);
                    self.w.crash(CrashKind::Process);
                    self.crashed(CrashKind::Process);
                }
            }
            EnvFault::Source(op, err) => {
                if let Some(stop) = crate::domain::source_stop(err) {
                    self.expect(stop);
                }
                self.w.sqlite.inject(op, err);
            }
            EnvFault::ShmMidUpdate => {
                self.scenario_bool("ShmMidUpdate", self.w.sqlite.shm_mid_update())?;
            }
            EnvFault::ShmEndInsideTx => {
                self.scenario_bool("ShmEndInsideTx", self.w.sqlite.shm_end_inside_tx())?;
            }
            EnvFault::OverwriteLastFrame => {
                let frame = self.w.sqlite.mx_frame();
                let done = self.w.sqlite.overwrite_frame_between_scan_and_read(frame);
                self.scenario_bool("OverwriteLastFrame", done)?;
            }
            EnvFault::UnlinkWal => {
                let done = self.w.sqlite.unlink_wal();
                if done {
                    self.expect(DegradedCause::WalUnlinked);
                }
                self.scenario_bool("UnlinkWal", done)?;
            }
            EnvFault::EmptyDatabase => self.w.sqlite.empty_database_once(),
            EnvFault::TruncateFails => self.w.sqlite.fail_next_truncate(),
            EnvFault::DriverWritesNothing => self.w.sqlite.driver_writes_nothing_once(),
        }
        Ok(())
    }

    fn clock_jump(&mut self, millis: i64) {
        if millis < 0 {
            self.lead = self.lead.saturating_add(millis.unsigned_abs());
        }
        self.jumped = self.jumped.saturating_add(millis);
        let to = Timestamp::from_unix_millis(self.now().unix_millis().saturating_add(millis));
        self.w.clock.set(to);
        self.w.history.note_time(to);
    }

    /// Counts the gray weather the tick met: replica calls that hung, and the time the tick
    /// took past its start (its stalls and its charged I/O).
    fn note_gray(&mut self, hung0: u32, began: Timestamp) {
        let hung = self.w.remote_faults.hung().saturating_sub(hung0);
        if hung > 0 {
            self.report.reach.add("gray.hang.calls", u64::from(hung));
        }
        if self.slow_staging.is_some() {
            self.report.reach.bump("gray.slow_staging.ticks");
        }
        let took = self.now().unix_millis().saturating_sub(began.unix_millis());
        if took >= 60_000 {
            self.report.reach.bump("gray.tick.over_a_minute");
        }
    }

    /// The process stops for `millis` before the next tick's `read`th clock read, and that
    /// tick runs ([`Op::Pause`]): time the engine sees pass inside one of its ticks, between
    /// two reads, as a suspended process does. A tick with fewer reads ran unpaused: a drawn
    /// step with nothing to act on.
    fn pause(&mut self, read: u8, millis: u64) -> Result<(), Violation> {
        let paused = self.w.sim_clock.paused();
        self.w.sim_clock.pause_at(read, millis);
        self.tick()?;
        let fired = self.w.sim_clock.paused() > paused;
        if fired {
            self.report.reach.bump("gray.pause.fired");
            if millis >= crate::generate::MAX_PAUSE_MS / 2 {
                // Past the snapshot interval and the retention window, a day each.
                self.report.reach.bump("gray.pause.past_a_day");
            }
        }
        self.scenario_bool("Pause", fired)
    }

    /// Applies `op`, checks the model still follows SQLite's recovery, then judges the replica
    /// by content at random (see [`crate::history`]).
    fn apply_judged(&mut self, op: &Op) -> Result<(), Violation> {
        self.op_began_at = self.w.sqlite.mx_frame();
        self.op_began = self.now();
        self.apply(op)?;
        self.w.note_writes(self.op_began);
        if let Some(leaked) = self.leaked.take() {
            return Err(leaked);
        }
        self.after_restart();
        self.recovery_agrees()?;
        if self.judges.history && self.w.history.draw() {
            return self.judge_history(crate::history::Ask::default());
        }
        Ok(())
    }

    fn judge_history(&mut self, ask: crate::history::Ask) -> Result<(), Violation> {
        if !self.judges.history {
            return Ok(());
        }
        // Any put or delete the replica took since a late put armed the excuse onto its content,
        // answered or not, makes the replica another's doing than that put's: the excuse lapses
        // (docs/decisions/D460.md).
        if let Some(from) = self.excused_to_from {
            let events = self.w.remote_recorder.events();
            let wrote = events.get(from..).unwrap_or_default().iter().any(|event| {
                matches!(
                    event,
                    crate::RecorderEvent::Put { .. } | crate::RecorderEvent::Delete { .. }
                )
            });
            if wrote {
                self.w.history.withdraw_excuse_to();
                self.excused_to_from = None;
            }
        }
        self.marks.judged();
        let damaged = self.w.remote_faults.damaged();
        let now = self.now();
        let taint = self
            .w
            .taint
            .span(&self.w.remote_recorder)
            .map(|span| (&self.w.taint, span));
        let older = crate::oracle::older_held(
            &self.w.remote_raw,
            &crate::oracle::replica_files(&self.w.remote_raw),
            &self.w.sent_twice(),
        )?;
        self.w.history.older_held(older);
        self.w.history.judge(
            &self.w.restores,
            &self.w.remote_raw,
            now,
            &damaged,
            ask,
            taint,
        )
    }

    /// After a drain that finished: `Latest` is the local head, unless a bucket rollback
    /// took files the engine had already confirmed.
    /// The operator stops the engine, with the snapshot `-once -force-snapshot` ends with when
    /// `snapshot` and then the retention pass `-once -enforce-retention` ends with when
    /// `retention`; a fresh engine boots later. The history judge runs as the drain ends, after
    /// both; how each ended is the report's.
    fn shutdown(&mut self, snapshot: bool, retention: bool) -> Result<(), Violation> {
        self.report.shutdowns = self.report.shutdowns.saturating_add(1);
        if snapshot {
            self.actor.request_final_snapshot();
        }
        if retention {
            self.actor.request_final_retention();
        }
        self.drain()?;
        if snapshot {
            self.judge_final_snapshot()?;
            self.report
                .final_snapshots
                .push(self.actor.final_snapshot());
        }
        if retention {
            self.report
                .final_retentions
                .push(self.actor.final_retention());
        }
        self.reboot();
        self.app.restarted(self.op_began_at);
        Ok(())
    }

    /// A drain asked to end with a snapshot: a snapshot it reports written is on the replica,
    /// a level-9 file from transaction 1 to at least everything the drain confirmed. One it
    /// reports failed is the scenario's to expect; the history judge holds either way.
    fn judge_final_snapshot(&mut self) -> Result<(), Violation> {
        let lsr_core::FinalSnapshot::Written(info) = self.actor.final_snapshot() else {
            return Ok(());
        };
        let listed = lsr_core::conformance::block_on(lsr_core::Inventory::load(&self.w.remote_raw))
            .map_err(|e| bug_fault(format!("the replica does not list: {e:?}")))?;
        let held = listed
            .level(lsr_core::Level::SNAPSHOT)
            .iter()
            .any(|file| file.key == info.key);
        let from_one = info.key.range().min() == lsr_ltx::Txid::MIN;
        if held && from_one {
            Ok(())
        } else {
            Err(bug_fault(format!(
                "the final snapshot {info:?} is reported written but the replica does not hold it whole"
            )))
        }
    }

    fn judge_drained(&mut self) -> Result<(), Violation> {
        let drained = self.w.lost.is_empty();
        self.judge_history(crate::history::Ask {
            sweep: false,
            drained,
        })
    }

    /// A check inside the history: [`Self::restore_all`], or, once the run's restores have applied
    /// [`Opts::restore_budget`] files, that for one check in [`FULL_ONE_IN`] and the history
    /// judge's `Latest` and random instants for the others. Neither kind draws from a stream the
    /// other leaves alone or touches the engine, so a budget never changes the history it judges.
    /// What the oracle judges of puts and deletes covers the whole run so far at each full check,
    /// the last included; what a thinned check loses is the restores of the replica as it stood.
    /// A thinned check is not recorded as an oracle check ([`Seen::Oracle`]): it ran none. A run
    /// without the history judge has nothing to thin to, and every check is full.
    fn check_restores(&mut self) -> Result<(), Violation> {
        // Without the history judge a thinned check would judge nothing.
        if !self.judges.history
            || self
                .restore_budget
                .is_none_or(|budget| self.w.restores.files() < budget.get())
        {
            return self.restore_all();
        }
        self.past_budget = self.past_budget.saturating_add(1);
        if self.past_budget.is_multiple_of(FULL_ONE_IN) {
            self.report.reach.bump("check.past_budget");
            return self.restore_all();
        }
        self.report.reach.bump("check.thinned");
        self.report.checks = self.report.checks.saturating_add(1);
        self.judge_history(crate::history::Ask::default())?;
        self.judge_page_sizes()
    }

    /// Both judges over the whole replica; where one fails and the other passes, the
    /// disagreement is counted in reach, keyed by the failing judge and its violation.
    fn restore_all(&mut self) -> Result<(), Violation> {
        self.marks.judged();
        self.report.checks = self.report.checks.saturating_add(1);
        let oracle = self
            .judges
            .oracle
            .then(|| self.w.check(Some(windows(&self.maintenance))));
        let history = self.judge_history(crate::history::Ask {
            sweep: true,
            drained: false,
        });
        match (&oracle, &history) {
            (Some(Err(violation)), Ok(())) if self.judges.history => {
                let key = format!("history.disagree.oracle_only.{}", variant(violation));
                self.report.reach.bump(key);
            }
            (Some(Ok(_)), Err(violation)) => {
                let key = format!("history.disagree.history_only.{}", variant(violation));
                self.report.reach.bump(key);
            }
            (Some(_) | None, _) => {}
        }
        if let Some(checked) = oracle {
            checked?.tally(&mut self.report.reach);
        }
        history?;
        self.judge_page_sizes()?;
        if self.record {
            self.report.seen.push(Seen::Oracle);
        }
        Ok(())
    }

    /// The process ends, or the power goes, between two ticks. What a power loss took from
    /// staging is noted as it is for one inside a tick ([`Runner::crash_tick`]): the boot that
    /// finds the file gone or torn has that for a cause.
    fn restart(&mut self, kind: CrashKind) {
        let lost = self.w.crash(kind);
        self.note_lost(&lost);
        if self.trace && !lost.is_empty() {
            self.report
                .trace
                .push(format!("    {kind:?} loss between ticks, lost: {lost:?}"));
        }
        self.crashed(kind);
    }

    fn scenario_step(what: &str, done: Result<bool, StagedEditError>) -> Result<(), Violation> {
        match done {
            Ok(true) => Ok(()),
            Ok(false) => Err(bug_fault(format!(
                "the scenario step {what} had nothing to act on"
            ))),
            Err(err) => Err(bug_fault(format!("the scenario step {what} failed: {err}"))),
        }
    }

    fn meta(&mut self, op: MetaOp) -> Result<(), Violation> {
        if op != MetaOp::Save {
            self.staging_disturbed = true;
            self.w.remote_recorder.staging_lost();
        }
        let listed = |w: &World| {
            w.staged_files()
                .map_err(|err| bug_fault(format!("the run could not list staging: {err}")))
        };
        let before = listed(&self.w)?;
        let newest = match op {
            MetaOp::FlipNewestByte | MetaOp::TruncateNewest | MetaOp::DeleteNewest => {
                self.w.newest_staged()
            }
            MetaOp::Save | MetaOp::Restore | MetaOp::StripNewestOrigin | MetaOp::DeleteAll => {
                Ok(None)
            }
        }
        .ok()
        .flatten()
        .map(|info| info.key);
        let gone = match op {
            MetaOp::DeleteNewest => newest.into_iter().collect(),
            MetaOp::DeleteAll => self.w.staged_level_zero(),
            MetaOp::Save
            | MetaOp::Restore
            | MetaOp::FlipNewestByte
            | MetaOp::StripNewestOrigin
            | MetaOp::TruncateNewest => Vec::new(),
        };
        let w = &self.w;
        let done = match op {
            MetaOp::Save => w
                .copy_staging()
                .map(|copy| {
                    self.saved_notes = copy
                        .origins()
                        .into_iter()
                        .filter_map(|(key, origin)| {
                            let txid = key.range().max();
                            let commit = w.model.staged_commit(txid, origin)?;
                            Some((txid, origin, commit))
                        })
                        .collect();
                    self.saved = Some(copy);
                    self.saved_takeover = self.takeover;
                    true
                })
                .map_err(StagedEditError::from),
            MetaOp::Restore => {
                let done = match &self.saved {
                    Some(copy) => w.replace_staging(copy).map(|()| true),
                    None => Ok(false),
                };
                if matches!(done, Ok(true)) {
                    self.takeover = self.saved_takeover;
                    self.put_back = self.w.staging_recorder.len();
                    self.renote_saved();
                }
                done
            }
            MetaOp::DeleteNewest => w.delete_newest_staged().map_err(StagedEditError::from),
            MetaOp::FlipNewestByte => w.flip_newest_staged(),
            MetaOp::StripNewestOrigin => w.strip_newest_origin(),
            MetaOp::DeleteAll => {
                self.takeover = None;
                w.wipe_staging()
                    .map(|()| true)
                    .map_err(StagedEditError::from)
            }
            MetaOp::TruncateNewest => w.edit_newest_staged(|bytes| {
                let half = bytes.len() / 2;
                bytes.truncate(half);
            }),
        };
        // A file the edit took (or put back at another size) may be the one a send holds open.
        let after = listed(&self.w)?;
        // A key the edit took (a deletion, a wipe, a backup put back without it).
        self.copies_lost.extend(
            (before.iter())
                .filter(|file| file.key.level() == lsr_core::Level::ZERO)
                .filter(|file| !after.iter().any(|kept| kept.key == file.key))
                .map(|file| file.key),
        );
        let removed = (before.iter())
            .filter(|file| {
                !after
                    .iter()
                    .any(|kept| kept.key == file.key && kept.size == file.size)
            })
            .map(|file| file.size);
        self.unstaged_open = removed.fold(self.unstaged_open, u64::max);
        if op == MetaOp::DeleteNewest
            && matches!(done, Ok(true))
            && let Some(key) = newest
        {
            // Only a key whose put was sent and may still land is excused later: a deletion with
            // nothing in flight leaves no doubt to excuse (docs/decisions/D435.md).
            let doubted = self.w.remote_recorder.doubted();
            let first_l9 = FileKey::new(
                lsr_core::Level::SNAPSHOT,
                lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
            );
            let remote_key = if key
                == FileKey::new(
                    lsr_core::Level::ZERO,
                    lsr_ltx::TxidRange::single(lsr_ltx::Txid::MIN),
                )
                && !doubted.contains(&key)
                && doubted.contains(&first_l9)
            {
                first_l9
            } else {
                key
            };
            if doubted.contains(&remote_key) {
                self.w.staged_deleted.push(remote_key);
                self.report.reach.bump("outside_delete.in_doubt");
            } else {
                self.report.reach.bump("outside_delete.nothing_in_flight");
            }
        }
        if matches!(done, Ok(true)) {
            self.note_staged_gone(&gone);
        }
        if matches!(done, Ok(true))
            && let Some(key) = newest
            && let Some(digest) = self.w.staged_digest(&key)
        {
            self.damaged_staged.push((key, digest));
        }
        self.step_done(&format!("{op:?}"), done)
    }

    /// Whether staging still holds bytes a meta operation damaged at the replica's newest key or
    /// past it, or as its newest file ([`Runner::damaged_staged`]); forgets the rest.
    fn staged_damage_stands(&mut self) -> bool {
        let frontier = self.replica_frontier();
        let newest = self.w.newest_staged().ok().flatten().map(|info| info.key);
        let w = &self.w;
        self.damaged_staged.retain(|(key, digest)| {
            w.staged_digest(key) == Some(*digest)
                && (Some(key.range().max()) >= frontier || newest == Some(*key))
        });
        !self.damaged_staged.is_empty()
    }

    /// A restored backup holds the files it copied: the oracle maps each
    /// id to the commit its copy held, not to whatever was staged since.
    fn renote_saved(&mut self) {
        let at = self.w.remote_recorder.len();
        for (txid, origin, commit) in &self.saved_notes {
            self.w.model.note_restored(*txid, *origin, *commit, at);
        }
    }

    fn wal_damage(&mut self, op: WalOp) -> Result<(), Violation> {
        self.wal_damage_as(op, Heal::No)
    }

    /// [`Self::wal_damage`]; `heal` says whether this application of `op`
    /// undoes an earlier one (a flipped bit flipped back), which corrupts
    /// nothing.
    fn wal_damage_as(&mut self, op: WalOp, heal: Heal) -> Result<(), Violation> {
        let sqlite = &self.w.sqlite;
        let applied = match op {
            WalOp::TearHeader => sqlite.tear_wal_header(),
            WalOp::TruncateAtFrame(frames) => sqlite
                .truncate_wal_at(WalOffset::from_frame_index(frames, sqlite.page_size()).get()),
            WalOp::RewriteSameLength(seed) => sqlite.rewrite_same_length(seed),
            WalOp::RegrowSameSalts(seed) => sqlite.regrow_same_salts(seed),
            WalOp::RegrowWithoutCommitMarks(seed) => sqlite.regrow_without_commit_marks(seed),
            WalOp::FlipLastFrameBit => {
                // Ten bytes into the page, past the 24-byte frame header.
                let start = WalOffset::from_frame_index(
                    sqlite.mx_frame().saturating_sub(1),
                    sqlite.page_size(),
                );
                sqlite.flip_bit(start.get().saturating_add(34).saturating_mul(8))
            }
        };
        self.expect(DegradedCause::WalCorrupt);
        self.expect(DegradedCause::WalTruncated);
        self.step_done(&format!("{op:?}"), Ok(applied))?;
        match (op, heal) {
            // A flipped bit is no commit: the model follows it, and no restore may give it.
            (WalOp::FlipLastFrameBit, Heal::No) => self.w.adopt_corrupt_state(),
            (WalOp::FlipLastFrameBit, Heal::Yes) => self.w.adopt_local_state(),
            // A regrowth that kept its commit marks made a commit at each of them.
            (WalOp::RegrowSameSalts(_), _) => self.w.adopt_regrown(),
            (
                WalOp::TearHeader
                | WalOp::TruncateAtFrame(_)
                | WalOp::RewriteSameLength(_)
                | WalOp::RegrowWithoutCommitMarks(_),
                _,
            ) => self.w.adopt_local_state(),
        }
        Ok(())
    }

    /// The WAL is damaged, the engine runs `ticks` ticks, then the app heals
    /// it: a flipped bit back, then its connections let go, another process
    /// truncates, and it commits a page. The replica is judged while the damage
    /// holds, in the middle of the ticks and after them ([`hold`]).
    fn wal_damage_healed(&mut self, op: WalOp, ticks: u8) -> Result<(), Violation> {
        // A regrowth rewrites the generation from frame 1; frames a checkpoint
        // already copied would then differ from the database file, which
        // makes the database two things at once (SQLite's readers and its
        // next checkpoint would disagree), so it is drawn only before any copy.
        let regrows = matches!(
            op,
            WalOp::RegrowSameSalts(_) | WalOp::RegrowWithoutCommitMarks(_)
        );
        if regrows && self.w.sqlite.backfilled() > 0 {
            return Ok(());
        }
        // A cut below the committed end leaves the wal-index naming frames the
        // file no longer holds, which no SQLite reader can make sense of; a
        // drawn cut takes only frames past it (a rolled-back or spilled tail).
        let op = match op {
            WalOp::TruncateAtFrame(past) => {
                WalOp::TruncateAtFrame(self.w.sqlite.mx_frame().saturating_add(past % 4))
            }
            other @ (WalOp::TearHeader
            | WalOp::RewriteSameLength(_)
            | WalOp::RegrowSameSalts(_)
            | WalOp::RegrowWithoutCommitMarks(_)
            | WalOp::FlipLastFrameBit) => other,
        };
        self.wal_damage(op)?;
        self.report.reach.bump(format!("wal.{}", variant(&op)));
        for at in 0..ticks {
            self.tick()?;
            if at == ticks / 2 {
                self.judge_held(crate::generate::Hold::Wal(op), None)?;
            }
        }
        self.judge_held(crate::generate::Hold::Wal(op), None)?;
        if op == WalOp::FlipLastFrameBit {
            self.wal_damage_as(op, Heal::Yes)?;
        }
        self.app_lets_go();
        if self.w.sqlite.our_reader_end() {
            self.report.reach.bump("wal.our_reader_ended");
        }
        self.w
            .other_process_checkpoint(crate::sqlite::OtherProcessMode::Truncate);
        self.commit(1, false);
        Ok(())
    }

    /// Applies `op`, telling the forcing checks what it did by itself and
    /// how it left the WAL's header.
    fn apply(&mut self, op: &Op) -> Result<(), Violation> {
        self.forcings.note_op(op);
        self.forcings.see_wal(
            self.w.sqlite.wal_header_salts(),
            self.w.sqlite.our_reader_pins_wal(),
        );
        self.marks.begin(op);
        self.apply_op(op)?;
        self.marks.end(op);
        if self.record {
            self.report
                .remote_counts
                .push(self.w.remote_recorder.counts());
        }
        // An operation that runs ticks between its edits (another writer's
        // file put, then removed after the engine ran) edits again after them.
        self.forcings.note_op(op);
        self.forcings.see_wal(
            self.w.sqlite.wal_header_salts(),
            self.w.sqlite.our_reader_pins_wal(),
        );
        Ok(())
    }

    /// Every scheduled store fault heals.
    fn heal_faults(&mut self) {
        self.rate_active = false;
        self.w.remote_faults.heal();
        self.w.staging_faults.heal();
        self.w.remote_raw.allow_deletes();
    }

    fn apply_op(&mut self, op: &Op) -> Result<(), Violation> {
        match op {
            Op::Commit { pages, grow } => self.commit(*pages, *grow),
            Op::CommitInTick { pages } => self.commit_in_tick(*pages)?,
            Op::AppInTick { at, op } => self.app_in_tick(*at, *op)?,
            Op::Spill => self.spill(),
            Op::OtherConnectionCommit { pages } => self.other_connection_commit(*pages),
            Op::Rollback => {
                if self.w.sqlite.rollback() {
                    self.spilled.clear();
                }
            }
            Op::Vacuum { page_size } => self.vacuum(*page_size),
            Op::OtherProcessReader { begin } => self.reader(*begin),
            Op::OtherProcessCheckpoint(mode) => {
                self.w.other_process_checkpoint(*mode);
            }
            Op::Crash(kind) => self.crash_tick(*kind)?,
            Op::StoreFault {
                target,
                op,
                ahead,
                shape,
            } => self.store_fault(*target, *op, *ahead, shape.clone()),
            Op::EnvFault(fault) => self.env_fault(*fault)?,
            Op::ClockJump(millis) => self.clock_jump(*millis),
            Op::WallStep(millis) => {
                self.clock_jump(*millis);
                self.w.sim_clock.hold_timers(*millis);
            }
            Op::Pause { read, millis } => self.pause(*read, *millis)?,
            Op::Tick => self.tick()?,
            Op::Settle => self.settle(|_, event| matches!(event, Event::Idle), None)?,
            Op::UntilPublished => self.settle(
                |_, event| matches!(event, Event::Uploaded(lsr_core::Did::Put(_))),
                None,
            )?,
            Op::Shutdown => self.shutdown(false, false)?,
            Op::ShutdownWithSnapshot => self.shutdown(true, false)?,
            Op::ShutdownWithRetention => self.shutdown(false, true)?,
            Op::Stop { grace_ms } => self.stop_within(*grace_ms)?,
            Op::RequestSnapshot => self.actor.request_snapshot(),
            Op::Restore => self.check_restores()?,
            Op::Restart => self.restart(CrashKind::Process),
            Op::TrustLocal => self.trust_local()?,
            Op::PowerLoss => self.restart(CrashKind::Power),
            Op::LyingWalSync => self.w.sqlite.lie_on_our_sync(),
            Op::Meta(op) => self.meta(*op)?,
            Op::Wal(op) => self.wal_damage(*op)?,
            Op::Remote(op) => self.remote(*op)?,
            Op::HttpFault(fault) => self.http_fault(*fault)?,
            Op::LandLate(at) => {
                let ended = |w: &World| {
                    w.remote_raw
                        .wire()
                        .map_or(0, |wire| wire.inner().parts_after_the_end())
                };
                let before = ended(&self.w);
                let landed = self.land_late(usize::from(*at))?;
                let more = ended(&self.w).saturating_sub(before);
                self.late_parts = self.late_parts.saturating_add(more);
                self.report
                    .reach
                    .add("http_fault.landed_late", u64::from(landed));
                self.scenario_bool("LandLate", landed)?;
            }
            Op::Parts(op) => self.parts(*op)?,
            Op::AppAutocheckpoint(frames) => {
                self.w.sqlite.set_app_autocheckpoint(*frames);
                self.app_autocheckpoint = frames.and_then(NonZeroU32::new);
                self.actor.set_app_autocheckpoint(self.app_autocheckpoint);
            }
            Op::Shrink { pages } => self.shrink(*pages),
            Op::SecondWriter { ticks } => self.second_writer(*ticks)?,
            Op::StagingDamage(op) => {
                self.w.crash(CrashKind::Process);
                self.crashed(CrashKind::Process);
                let newest = self.w.staged_level_zero().last().copied();
                self.meta(*op)?;
                // A staged copy damaged on disk after its process ended is lost to the next boot
                // as a deleted one is: the boot that reads it deletes it (docs/decisions/D697.md).
                // Damage under a running engine is not counted: that engine drops the copy itself.
                if matches!(op, MetaOp::FlipNewestByte | MetaOp::TruncateNewest)
                    && let Some(key) = newest
                {
                    self.copies_lost.push(key);
                }
            }
            Op::WalDamage { op, ticks } => self.wal_damage_healed(*op, *ticks)?,
            Op::Hold { hold, ticks } => self.hold_marked(*hold, *ticks)?,
            Op::Verify => self.verify()?,
            Op::Heal => self.heal_faults(),
            Op::Structured { seq, data } => self.structured(*seq, *data),
            Op::SaveDatabase => self.saved_database = Some(self.w.sqlite.image()),
            Op::PutBackDatabase { adopt } => {
                let done = self
                    .saved_database
                    .as_deref()
                    .is_some_and(|image| self.w.sqlite.put_back_database(image));
                Self::scenario_step("PutBackDatabase", Ok(done))?;
                self.database_put_back = true;
                if *adopt {
                    self.w.adopt_local_state();
                }
            }
            Op::OurReader { begin } => {
                let done = if *begin {
                    self.w.sqlite.our_reader_begin()
                } else {
                    self.w.sqlite.our_reader_end()
                };
                Self::scenario_step(&format!("{op:?}"), Ok(done))?;
            }
        }
        Ok(())
    }

    /// The app does nothing: it rolls back what it spilled and closes every
    /// reader. A reader that holds the WAL makes a checkpoint every interval
    /// fail busy, and each attempt bumps a frame that is synced and uploaded,
    /// so the idle bounds are about an app that has let go.
    fn app_lets_go(&mut self) {
        if self.w.sqlite.rollback() {
            self.spilled.clear();
        }
        while !self.readers.is_empty() {
            self.reader(false);
        }
    }

    /// The bounds while the application only reads: once the engine has had time to settle, it
    /// stages nothing and puts nothing at level 0, and asks for a blocked TRUNCATE once an
    /// interval (docs/decisions/D391.md). Compactions and snapshots of what is there go on.
    fn held_idle(&mut self) -> Result<(), Violation> {
        if self.readers.is_empty() || !self.spilled.is_empty() {
            return Ok(());
        }
        self.reboot();
        // The engine asks again for the TRUNCATE the reader blocks, so it never comes to rest as
        // [`Self::come_to_rest`] means it: here it has when nothing staged waits after a tick
        // that asked for no other at once, and the checkpoint interval since the boot is over.
        let every = actor_config().checkpoint.interval;
        let mut timer = self.now().saturating_add(every.unwrap_or(Duration::ZERO));
        let (cap, mut ticks) = (self.work_cap()?, 0_u64);
        while ticks < idle::STILL_TICKS
            || self.now() <= timer
            || self.rest == Rest::Working
            || !self.nothing_staged_waits()
        {
            let (step, stats) = self.step(None)?;
            if self.ends_idle(&step)? {
                return Ok(());
            }
            if matches!(stats.event, Some(Event::Booted { .. })) {
                timer = self.now().saturating_add(every.unwrap_or(Duration::ZERO));
            }
            ticks = ticks.saturating_add(1);
            within(Bound::DrainTicks, ticks, cap)?;
        }
        let (from, staged0) = (self.now(), self.actor.staged());
        let (mut staged, mut truncates) = (0_u64, 0_u64);
        for _ in 0..idle::IDLE_TICKS {
            let (step, stats) = self.step(None)?;
            if self.ends_idle(&step)? {
                return Ok(());
            }
            staged = staged.saturating_add(stats.staging.commits);
            truncates = truncates.saturating_add(u64::from(matches!(
                stats.event,
                Some(Event::Checkpointed {
                    mode: lsr_core::CheckpointMode::Truncate,
                    ..
                })
            )));
        }
        self.report.reach.bump("held_idle.judged");
        self.report.reach.add("held_idle.truncates", truncates);
        within(Bound::IdleFiles, staged, 0)?;
        within(
            Bound::IdleFiles,
            u64::from(self.actor.staged() != staged0 || !self.nothing_staged_waits()),
            0,
        )?;
        let every = actor_config()
            .checkpoint
            .interval
            .map_or(u64::MAX, |every| {
                u64::try_from(every.as_millis()).unwrap_or(u64::MAX)
            });
        let spent = self.now().saturating_duration_since(from).as_millis();
        let spent = u64::try_from(spent).unwrap_or(u64::MAX);
        let asks = spent.checked_div(every).unwrap_or(0);
        within(Bound::IdleCheckpoints, truncates, asks.saturating_add(1))
    }

    /// The bounds that hold once the engine has drained and booted again: it comes to rest
    /// ([`idle`]), the WAL is short, and then it spends only what its schedule owes.
    fn idle(&mut self) -> Result<(), Violation> {
        // A spill or reader the app held pinned the WAL; the engine can only
        // truncate it after the app lets go, so the length bound is waived.
        let held = !self.readers.is_empty() || !self.spilled.is_empty();
        self.held_idle()?;
        self.app_lets_go();
        self.reboot();
        let limit = u64::from(TRUNCATE_PAGES)
            .saturating_add(self.max_tx_pages)
            .saturating_add(1);
        // Each fault still queued fires once, so few runs spend these.
        for _ in 0..DRAIN_RESTARTS {
            if !self.come_to_rest()? {
                return Ok(());
            }
            if !held {
                within(Bound::WalLength, u64::from(self.w.sqlite.mx_frame()), limit)?;
            }
            if self.rest_window()? {
                return Ok(());
            }
        }
        self.report.reach.bump("idle.unjudged");
        Ok(())
    }

    /// Whether a step ends the idle check: an expected stop, or a task the
    /// scenario's fault keeps degraded (an engine retrying is not idle).
    fn ends_idle(&self, step: &Step) -> Result<bool, Violation> {
        match step {
            Step::Stopped(cause) if self.stop_expected(*cause) => Ok(true),
            Step::Stopped(cause) => Err(bug_fault(format!(
                "the engine stopped while idle: {cause:?}"
            ))),
            Step::Degraded(cause) if self.excused(*cause) => {
                self.degraded_expected(*cause).map(|()| true)
            }
            // A stall the world no longer imposes must clear: keep ticking.
            Step::Degraded(_) | Step::Ran | Step::Drained(_) | Step::Crashed => Ok(false),
        }
    }

    /// Whether a degraded state may end a liveness check. Before the run
    /// settles any expected cause may; once every injected fault has healed,
    /// a stall (a retried fault that kept failing) may only while the world
    /// still imposes its fault ([`still_imposed`]): an engine still retrying
    /// a fault nothing causes any more is stuck, not degraded.
    fn excused(&self, cause: DegradedCause) -> bool {
        match cause {
            DegradedCause::Stalled(stall) if self.settling => still_imposed(stall),
            // A hole stands until the next snapshot, which may be a day away.
            DegradedCause::ReplicaHole => true,
            DegradedCause::Stalled(_)
            | DegradedCause::StoreDenied
            | DegradedCause::StoreRefused
            | DegradedCause::RemoteCorrupt
            | DegradedCause::RootRefused(_)
            | DegradedCause::OtherWriter
            | DegradedCause::RemoteRegressed
            | DegradedCause::WalCorrupt
            | DegradedCause::WalTruncated
            | DegradedCause::WalUnlinked
            | DegradedCause::WalSyncFailed
            | DegradedCause::PageSizeChanged { .. }
            | DegradedCause::ConditionalWritesUnsupported
            | DegradedCause::Bug => true,
        }
    }

    /// No task of `tasks`, each of which has had its chance to run since every
    /// fault healed, may still be stalled on a fault the world no longer imposes.
    fn no_stall_left(&self, tasks: &[Task]) -> Result<(), Violation> {
        for task in tasks.iter().copied() {
            if let Some(degraded) = self.actor.degraded(task)
                && let DegradedCause::Stalled(stall) = degraded.cause
                && !still_imposed(stall)
            {
                return Err(Violation::StuckRetrying {
                    task: format!("{task:?}"),
                    stall: format!("{stall:?}"),
                    retries: degraded.retries,
                });
            }
        }
        Ok(())
    }

    /// What a drawn run's power losses keep of the unsynced WAL writes: a
    /// drawn prefix, or the block law's draw; and whether the engine's own
    /// sync of the WAL keeps anything. What those settings make true for the
    /// forcing checks is [`crate::forcing::noted_by_opts`]'s to say.
    fn draw_power_law(&mut self, seed: Seed, opts: &Opts) {
        self.w.sqlite.tear_on_power_loss(seed.stream(14));
        if opts.block_crash_law {
            self.w.sqlite.crash_by_law(CrashLaw::drawn(seed.stream(17)));
            // The same disk holds the staging directory: its unsynced unlinks may come back.
            self.w.volatile.revert_unsynced_entries();
        }
        if opts.lying_wal_sync {
            self.w.sqlite.lie_on_our_sync();
        }
        for why in crate::forcing::noted_by_opts(opts) {
            self.forcings.note(*why);
        }
    }

    /// Every power loss so far was recovered alike by SQLite and by the
    /// engine's WAL parser, and the rules' image matched SQLite's.
    fn recovery_agrees(&self) -> Result<(), Violation> {
        match self.w.sqlite.recovery_disagreements().first() {
            Some(first) => Err(bug_fault(format!(
                "SQLite's recovery disagrees with the simulator: {first}"
            ))),
            None => Ok(()),
        }
    }

    /// Pinned Go's restore of the replica at the end of the run, when the run has one to ask.
    fn judge_go(&mut self) -> Result<(), Violation> {
        let Some(go) = &self.go else {
            return Ok(());
        };
        let mark = match crate::go_judge::judge(&self.w, go)? {
            crate::go_judge::Judged::Agreed(_) => crate::go_judge::JUDGED_MARK,
            crate::go_judge::Judged::AgreedTainted(_) => crate::go_judge::TAINTED_MARK,
            crate::go_judge::Judged::Unjudged(why) => why.mark(),
        };
        self.report.reach.bump(mark);
        Ok(())
    }

    fn model_diverged(&self) -> Violation {
        bug_fault(crate::oracle::MODEL_DIVERGED)
    }

    /// The end of a history: drain, judge the replica, check the resources.
    fn finish(&mut self) -> Result<(), Violation> {
        self.report.trips_in_history = self.report.trips.len();
        if self.lenient && !self.w.model_matches_sqlite() {
            return Err(self.model_diverged());
        }
        // Liveness is judged once every fault has cleared.
        self.rate_active = false;
        self.settling = true;

        self.w.remote_faults.heal();
        self.w.staging_faults.heal();
        // Provider faults not yet met, and a policy refusing deletes, heal too.
        self.w.remote_raw.allow_deletes();
        if let Some(wire) = self.w.remote_raw.wire() {
            wire.clear();
        }
        // Source failures injected and not yet met heal too: a queue of them
        // would otherwise keep a task failing, and its stall would be the
        // world's, not the engine's.
        self.w.sqlite.heal_injections();
        self.drain()?;
        self.denial_unresolved()?;
        self.restore_all()?;
        self.judge_go()?;
        memory(
            self.w.remote_recorder.counts(),
            self.w.staging_recorder.counts(),
        )?;
        let hits = |faults: &crate::store::FaultHandle| {
            faults
                .hits()
                .iter()
                .fold(0_u64, |sum, (_, _, n)| sum.saturating_add(u64::from(*n)))
        };
        let spent = crate::budget::Spent {
            boots: u64::from(self.report.crashes)
                .saturating_add(u64::from(self.report.shutdowns))
                .saturating_add(u64::from(self.report.checks))
                .saturating_add(u64::from(self.failed_boots))
                .saturating_add(u64::from(self.regressions)),
            fault_hits: hits(&self.w.remote_faults),
            degraded_retries: self.report.reach.get("event.Degraded"),
            boot_inputs: self.boot_inputs,
            corrupt_reads: self.corrupt.reads(),
        };
        crate::budget::check(
            &self.w.remote_recorder.events(),
            self.w.remote_recorder.counts(),
            spent,
            &self.w.lost,
            &self
                .w
                .remote_faults
                .rejected()
                .into_iter()
                .chain(self.w.remote_recorder.rejected())
                .collect(),
            &self.w.go.puts().collect::<Vec<_>>(),
        )?;
        self.idle()?;
        self.permanent_tail()?;
        self.healthy_tail()?;
        if self.judges.oracle {
            let judged = self.w.check_deletes(windows(&self.maintenance))?;
            self.report
                .reach
                .add("check.deletes.at_end", u64::from(judged.compacted));
            self.report
                .reach
                .add("check.deletes.at_send", u64::from(judged.at_send));
        }
        self.judge_page_sizes()
    }
}

/// The page sizes of the files staged and published ([`Runner::page_sizes`]).
enum PageSizes {
    /// There is no file.
    NoFile,
    /// Every file has this one.
    One(PageSize),
    /// The replica's only file has another than the staged ones, and is one the engine could not
    /// know of when it staged them ([`Runner::late_first_file`]).
    LateFirstFile,
    /// The replica's first file holds its older content, at another size than every file built on
    /// the newer one ([`Runner::late_under_newer`]).
    LateUnderNewer,
}

/// A level whose merge the store's record showed failing over a damaged input in this process
/// ([`Runner::judge_recovery_over_damage`]).
#[derive(Clone, Copy, Debug)]
struct FoundDamage {
    /// The damaged input the engine found: the only one the failing attempt read whole.
    key: Option<FileKey>,
}

impl Runner {
    /// Charges a `RemoteCorrupt` retry of maintenance to the read budget (`docs/decisions/D458.md`)
    /// when the store's record of the attempt's reads, over every tick since maintenance's last
    /// job ended, shows a merge: a pending input the store damaged, read whole, and either not
    /// its level's newest file or read beside another pending input of its level. That level's
    /// compaction merged its inputs again. Never from the engine's state. An attempt that shows
    /// no such merge, or that comes sooner than Go's once an interval, is charged nothing.
    fn charge_corrupt_retry(&mut self, began: Timestamp) {
        let damaged = self.w.remote_faults.damaged();
        let source = lsr_core::Level::ALL
            .into_iter()
            .filter(|level| level.get() < 8)
            .map(|level| (level, self.w.remote_merge_inputs(level)))
            .filter(|(_, pending)| crate::budget::merged(pending, &damaged, &self.attempt_reads))
            .map(|(level, pending)| {
                // The inputs the attempt read whole, no more than one merge takes.
                let read = pending
                    .iter()
                    .filter(|key| self.attempt_reads.whole.contains(key))
                    .count()
                    .min(lsr_core::MAX_INPUTS);
                (level, u64::try_from(read).unwrap_or(u64::MAX))
            })
            .last();
        // The one job the store's record cannot tell from a level-1 merge: the seed snapshot,
        // planned while the bucket holds no snapshot (`maintain::plan_snapshot`), whose retries
        // read level 0 whole too. It keeps the doubling wait and holds no level.
        let seed = source
            .map(|(source, _)| source)
            .or_else(|| self.corrupt_input.map(|key| key.level()))
            .is_some_and(|source| source.get() == 0)
            && self.w.remote_level_empty(lsr_core::Level::SNAPSHOT);
        if let Some((source, _)) = source.filter(|_| !seed) {
            let pending = self.w.remote_merge_inputs(source);
            let key = crate::budget::found(&pending, &damaged, &self.attempt_reads);
            self.damage_found.insert(source, FoundDamage { key });
        }
        // The wait the failing level may keep: its own interval, the level above the merge the
        // store's record shows, or else above the input the engine named this tick.
        let failing = source
            .map(|(source, _)| source)
            .or_else(|| self.corrupt_input.map(|key| key.level()))
            .and_then(|source| lsr_core::Level::new(source.get().saturating_add(1)));
        self.corrupt_wait = failing
            .and_then(|level| self.maintenance.interval(level))
            .map(lsr_core::Interval::as_duration)
            .map(|wait| if seed { wait.max(MAX_BACKOFF) } else { wait });
        let job = source.and_then(|(source, inputs)| {
            let destination = lsr_core::Level::new(source.get().saturating_add(1))?;
            // Go's interval for the level, from the configuration the driver gave the engine.
            let interval = self.maintenance.interval(destination)?.millis();
            Some((inputs, destination, interval))
        });
        let charged = job.is_some_and(|(inputs, destination, interval)| {
            let charged = self.corrupt.charge(destination, inputs, interval, began);
            if charged {
                self.report.reach.add("budget.corrupt_retry_inputs", inputs);
            }
            charged
        });
        self.report.reach.bump(if charged {
            "budget.corrupt_retry.charged"
        } else {
            "budget.corrupt_retry.uncharged"
        });
    }
}

impl Runner {
    /// Half the drawn runs let each kind of batch hold 2 to 8 items on both
    /// stores, from the seed's own stream, so callers take their batched
    /// paths.
    fn draw_batch_widths(&mut self, seed: Seed) {
        let rng = SeededEntropy::new(seed.stream(15));
        if rng.below(2) == 0 {
            return;
        }
        for kind in [
            lsr_core::BatchKind::Lists,
            lsr_core::BatchKind::ResolvedCreatedAt,
        ] {
            for faults in [&self.w.remote_faults, &self.w.staging_faults] {
                let width = usize::try_from(rng.below(7).saturating_add(2)).unwrap_or(2);
                if let Some(width) = std::num::NonZeroUsize::new(width) {
                    faults.set_batch_width(kind, width);
                }
            }
        }
        self.report.reach.bump("batch.wide");
    }

    /// Counts, at the end of a run, what the stores really did: puts per
    /// level, deletes, and every scheduled fault that hit a call.
    fn tally_stores(&mut self) {
        let unmet = u64::try_from(self.http_faults_pending()).unwrap_or(u64::MAX);
        let reach = &mut self.report.reach;
        reach.add("http_fault.unmet", unmet);
        let (kept, cut) = self.w.sqlite.torn_losses();
        reach.add("power.kept_unsynced_wal", u64::from(kept));
        reach.add("power.kept_cut_frame", u64::from(cut));
        let (kept, holes) = self.w.sqlite.block_losses();
        reach.add("power.block_kept_unsynced", u64::from(kept));
        reach.add("power.block_hole", u64::from(holes));
        reach.add(
            "power.db_unsynced_blocks",
            u64::from(self.w.sqlite.db_torn_losses()),
        );
        reach.add("power.resurrected_commit", u64::from(self.w.resurrected));

        reach.add(
            "batch.remote_calls",
            u64::from(self.w.remote_faults.batched()),
        );
        reach.add(
            "batch.staging_calls",
            u64::from(self.w.staging_faults.batched()),
        );
        // Under a compressed ladder, the compactions and retention deletes a run lived
        // (`crate::ladder`): the same events, counted again beside the run's own.
        let laddered = reach.get("ladder.runs") > 0;
        let mut deletes = 0_u64;
        for event in self.w.remote_recorder.events() {
            match event {
                crate::RecorderEvent::Put { key, .. } => {
                    reach.bump(format!("put.level.{}", key.level().get()));
                    if laddered {
                        reach.bump(format!("ladder.put.level.{}", key.level().get()));
                    }
                }
                crate::RecorderEvent::Delete { keys, .. } => {
                    reach.bump("delete.calls");
                    reach.add("delete.keys", u64::try_from(keys.len()).unwrap_or(u64::MAX));
                    deletes = deletes.saturating_add(1);
                }
            }
        }
        if laddered {
            reach.add("ladder.delete_calls", deletes);
            if deletes >= LIVED_RETENTION_PASSES {
                reach.bump("ladder.retention_lived");
            }
        }
        for (target, faults) in [
            ("staging", &self.w.staging_faults),
            ("remote", &self.w.remote_faults),
        ] {
            for (op, shape, hits) in faults.hits() {
                let name = format!("fault.{target}.{op:?}.{}", variant(&shape));
                reach.add(name, u64::from(hits));
            }
        }
        self.tally_marks();
    }
}

/// Whether `event` ends a maintenance job, so the next attempt's reads start from nothing: a
/// pass that maintained, or one that failed before or during its job, degraded or retried. A
/// failed slice aborts its merge
/// and the retry starts over (`docs/decisions/D259.md`), so the reads of a merge that failed on
/// a throttle are no part of the next attempt (`docs/decisions/D570.md`).
fn ends_attempt(event: &Event) -> bool {
    matches!(
        event,
        Event::Maintained { .. }
            | Event::Degraded {
                task: Task::Maintenance,
                ..
            }
            | Event::Retrying {
                waits: lsr_core::Waits::Level
                    | lsr_core::Waits::Task(Task::Maintenance)
                    | lsr_core::Waits::AtOnce(Task::Maintenance),
                ..
            }
    )
}

/// Every retry wait is capped: a persistent fault's at [`MAX_BACKOFF`], a
/// retried one's at the later of that and the wait the store named. A merge over a damaged
/// input waits its level's interval, as Go's runs again only at the next one
/// (`docs/decisions/D458.md`), so maintenance degraded `RemoteCorrupt` waits at most
/// `level_wait`, the failing level's interval as the driver configured it. Only the seed
/// snapshot, which the store's record cannot tell from a level-1 merge and which keeps the
/// doubling wait, comes with `level_wait` raised to the cap ([`Runner::charge_corrupt_retry`]).
/// When a held merge really runs again is judged in the scenarios.
fn capped(
    event: &Event,
    began: Timestamp,
    slack: u64,
    level_wait: Option<Duration>,
) -> Result<(), Violation> {
    let (until, named) = match event {
        Event::Degraded {
            task: Task::Maintenance,
            cause: DegradedCause::RemoteCorrupt,
            until,
            ..
        } => {
            // Exactly the failing level's interval, as Go's (docs/decisions/D458.md); the seed
            // snapshot's doubling wait comes here already raised to the cap.
            let cap = level_wait.unwrap_or(MAX_BACKOFF);
            return within(
                Bound::RetryWait,
                u64::try_from(until.unix_millis().saturating_sub(began.unix_millis())).unwrap_or(0),
                u64::try_from(cap.as_millis())
                    .unwrap_or(u64::MAX)
                    .saturating_add(slack),
            );
        }
        Event::Degraded { until, .. } => (*until, None),
        Event::Retrying {
            until,
            fault: Fault::StoreThrottled { retry_after },
            ..
        } => (*until, *retry_after),
        Event::Retrying { until, .. }
        | Event::WritesHeld { until }
        | Event::CheckpointDeferred { until } => (*until, None),
        Event::Booted { .. }
        | Event::Synced { .. }
        | Event::Checkpointed { .. }
        | Event::CheckpointHeldBack { .. }
        | Event::Uploaded(_)
        | Event::Sending { .. }
        | Event::Maintained { .. }
        | Event::Idle
        | Event::Resnapshot(_)
        | Event::Clamped(_)
        | Event::TakeoverWanted(_)
        | Event::CounterUncompared { .. }
        | Event::Replaced { .. }
        | Event::CorruptInput { .. } => return Ok(()),
    };
    let cap = named.map_or(MAX_BACKOFF, |named| named.max(MAX_BACKOFF));
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let wait = until.unix_millis().saturating_sub(began.unix_millis());
    within(
        Bound::RetryWait,
        u64::try_from(wait).unwrap_or(0),
        millis(cap).saturating_add(slack),
    )
}

/// The second id past `id`, the second id of all when `id` is `None`: how far past what the
/// engine began or was handed a takeover record may reach (`Runner::record_allows`,
/// docs/decisions/D633.md).
fn two_past(id: Option<lsr_ltx::Txid>) -> Option<lsr_ltx::Txid> {
    id.map_or(Some(lsr_ltx::Txid::MIN), lsr_ltx::Txid::next)
        .and_then(lsr_ltx::Txid::next)
}

/// Runs the history of `steps` operations that `seed` names.
///
/// # Errors
/// The first [`Failure`].
#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
pub fn run(seed: Seed, steps: u32, weights: &Weights) -> Result<RunReport, Failure> {
    run_with(seed, steps, weights, &Opts::default())
}

/// [`run`] with options.
///
/// # Errors
/// The first [`Failure`].
#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
pub fn run_with(
    seed: Seed,
    steps: u32,
    weights: &Weights,
    opts: &Opts,
) -> Result<RunReport, Failure> {
    run_ops(
        seed,
        &history(seed, steps, weights),
        &drawn_opts(weights, opts),
    )
}

/// `opts` with what drawn histories run under: the options a mix's weights carry, which
/// [`run_with`] sets and a shrunk history must keep to fail again.
#[must_use]
pub fn drawn_opts(weights: &Weights, opts: &Opts) -> Opts {
    Opts {
        drawn: true,
        block_crash_law: weights.block_crash_law,
        lying_wal_sync: weights.lying_wal_sync,
        after_restart: weights.after_restart,
        clock_law: weights.clock_law,
        overlap: weights.overlap,
        error_domain: weights.error_domain,
        staging_fs: weights.staging_fs,
        truncate_pages: weights.truncate_pages,
        slice_bytes: weights.slice_bytes,
        kill_after_fault: weights.kill_after_fault,
        remote_s3: weights.remote_s3,
        remote_parts: weights.remote_parts,
        no_create_only: weights.no_create_only,
        latency_tail: weights.latency_tail,
        ladder: weights.ladder.clone(),
        permanent: weights.permanent.clone(),
        restore_polls: weights.restore_polls,
        restore_budget: weights.restore_budget,
        ..opts.clone()
    }
}

/// Runs the given operations, then the final drain and judgment.
///
/// # Errors
/// The first [`Failure`].
#[expect(
    clippy::result_large_err,
    reason = "a failure is reported once, at the end of a run"
)]
pub fn run_ops(seed: Seed, ops: &[Op], opts: &Opts) -> Result<RunReport, Failure> {
    let steps = u32::try_from(ops.len()).unwrap_or(u32::MAX);
    let mut runner = Runner::configured(seed, opts);
    for (index, op) in ops.iter().enumerate() {
        let step = u32::try_from(index).unwrap_or(u32::MAX);
        let fail = |violation| Failure {
            seed,
            step,
            steps: step.saturating_add(1),
            violation,
            trace: Vec::new(),
        };
        if let Some((at, violation)) = &opts.plant
            && *at == step
        {
            return Err(fail(violation.clone()));
        }
        if let Some((at, retention)) = opts.switch_retention
            && at == step
        {
            runner.retention = retention;
            runner.actor.set_retention(retention);
        }
        if opts.trace {
            runner.report.trace.push(format!("{step}: {op:?}"));
        }
        if runner.lenient && !runner.w.model_matches_sqlite() {
            let diverged = runner.model_diverged();
            return Err(Failure {
                trace: runner.report.trace,
                ..fail(diverged)
            });
        }
        if let Err(violation) = runner.apply_judged(op) {
            return Err(Failure {
                trace: runner.report.trace,
                ..fail(violation)
            });
        }
        runner.report.steps = step.saturating_add(1);
    }
    runner.finish().map_err(|violation| Failure {
        seed,
        step: steps,
        steps,
        violation,
        trace: std::mem::take(&mut runner.report.trace),
    })?;
    runner.tally_stores();
    runner.tally_parts();
    crate::marks::tally_depth(&mut runner.report.reach, &runner.w.remote_recorder.events());
    runner.w.history.tally(&mut runner.report.reach);
    runner.w.restores.tally(&mut runner.report.reach);
    runner.w.taint.tally(&mut runner.report.reach);
    let go = &runner.w.go;
    let reach = &mut runner.report.reach;
    reach.add("second_writer.overwrote_own_id", go.overwrote_own_id);
    reach.add("second_writer.compacted_mixed", go.compacted_mixed);
    runner.report.app_checkpoints = runner.app_seen();
    runner.report.app_autocheckpoints = runner.w.sqlite.app_autocheckpoints();
    if opts.record {
        runner.report.remote_events = runner.w.remote_recorder.events();
        runner.report.staging_events = runner.w.staging_recorder.events();
        runner.report.remote_damaged = runner.w.remote_faults.dealt();
        runner.report.remote_rejected = runner.w.remote_faults.rejected();
        runner
            .report
            .remote_rejected
            .extend(runner.w.remote_recorder.rejected());
    }
    // Last, so the work the jump causes is in none of the tallies above (a required mark is
    // reached by the run, not by the check's own compactions).
    runner
        .later_windows_compact()
        .map_err(|violation| Failure {
            seed,
            step: steps,
            steps,
            violation,
            trace: std::mem::take(&mut runner.report.trace),
        })?;
    Ok(runner.report)
}

mod after_restart;
mod create_only;
mod during_ticks;
mod fail_stop;
mod hold;
mod idle;
mod in_tick;
mod later_windows;
mod marks;
mod permanent;
mod tail;
mod unfinished;

/// Every fault a store's fault layer has fired on `op` so far.
fn op_faults(faults: &crate::FaultHandle, op: lsr_core::StoreOp) -> u32 {
    faults
        .hits()
        .iter()
        .filter(|(hit, _, _)| *hit == op)
        .fold(0_u32, |sum, (_, _, hits)| sum.saturating_add(*hits))
}
mod verify;
mod write_gate;

pub use during_ticks::{DuringFault, ScriptedRestore};
pub use permanent::{Condition, Missed};
pub use unfinished::CutDrain;

/// Whether a snapshot with this cause is the engine saying the history it had replicated may
/// not continue: the database, its WAL or the staging directory went back or cannot be
/// followed. The history judge excuses a `Latest` that went back only after such a report.
/// A first sync over a replica that already holds files (`over_files`) is one: the engine
/// had no position to prove the database continues that history, and says so by starting
/// over (staging gone and a database a lying disk rewound, say: accepted limit L4).
const fn snapshot_reports_loss(cause: &lsr_core::SnapshotCause, over_files: bool) -> bool {
    use lsr_core::SnapshotCause as C;
    match cause {
        C::FirstSync => over_files,
        C::BehindRemote { .. }
        | C::NewestStagedFileUnreadable
        | C::WalMissing
        | C::GenerationChanged
        | C::PrevFrameMismatch
        | C::LastPageMismatch
        | C::LocalRewound { .. }
        | C::StagedUnverified { .. }
        // Taken for the replica's own database plus more on evidence, not proof: a database a
        // lying disk rewound reads the same way.
        | C::AheadOfReplica { .. } => true,
        C::OperatorRequested => false,
    }
}

/// Whether a degraded state reports that the replica or the local history went back; a stall
/// (a retried fault that kept failing) says nothing about history.
const fn persistent_reports_loss(cause: DegradedCause) -> bool {
    match cause {
        DegradedCause::RemoteRegressed
        | DegradedCause::OtherWriter
        | DegradedCause::WalCorrupt
        | DegradedCause::WalTruncated
        | DegradedCause::WalUnlinked
        | DegradedCause::WalSyncFailed
        | DegradedCause::ReplicaHole => true,
        DegradedCause::StoreDenied
        | DegradedCause::StoreRefused
        | DegradedCause::RemoteCorrupt
        | DegradedCause::RootRefused(_)
        | DegradedCause::PageSizeChanged { .. }
        | DegradedCause::ConditionalWritesUnsupported
        | DegradedCause::Bug
        | DegradedCause::Stalled(_) => false,
    }
}

/// The task whose request a call of `op` on `store` for `key` was, when a fault failed it:
/// a level-0 key is a commit's way to the replica (staged by sync, read back and put by upload);
/// any other key (a compaction's or a snapshot's output, a scratch snapshot) and a call with no
/// key are another task's, which no commit waits on (`docs/decisions/D461.md`). A replica read
/// of a level-0 key is the upload task's: it reads its own upload back when the answer could not
/// be trusted (`lsr_core`'s tail verdict), and a boot on a local course, which fails as the
/// upload task, reads the replica's level-0 files; a compaction that reads one as an input fails
/// as maintenance, announcing no wait of the upload task (`docs/decisions/D580.md`).
fn task_of_failure(
    store: crate::generate::Target,
    op: lsr_core::StoreOp,
    key: Option<FileKey>,
) -> Option<Task> {
    use crate::generate::Target;
    use lsr_core::{Level, StoreOp};
    let key = key?;
    match (store, op) {
        (Target::Staging, StoreOp::Upload) if key.level() == Level::ZERO => Some(Task::Sync),
        (Target::Staging, StoreOp::Read) if key.level() == Level::ZERO => Some(Task::Upload),
        (Target::Remote, StoreOp::Upload | StoreOp::Read) if crate::store::is_uploaded_tx(key) => {
            Some(Task::Upload)
        }
        (Target::Staging | Target::Remote, _) => None,
    }
}

/// The retry waits of the two tasks a commit's file passes through on its way up.
#[derive(Clone, Copy, Debug, Default)]
struct Announced {
    sync: Option<Timestamp>,
    upload: Option<Timestamp>,
}

impl Announced {
    /// `task` announced a wait until `until`; the other tasks hold no commit's file.
    fn note(&mut self, task: Task, until: Timestamp) {
        let slot = match task {
            Task::Sync => &mut self.sync,
            Task::Upload => &mut self.upload,
            Task::Checkpoint | Task::Prune | Task::Maintenance => return,
        };
        *slot = (*slot).max(Some(until));
    }

    /// `task` succeeded: it serves no wait.
    fn succeeded(&mut self, task: Task) {
        match task {
            Task::Sync => self.sync = None,
            Task::Upload => self.upload = None,
            Task::Checkpoint | Task::Prune | Task::Maintenance => {}
        }
    }

    /// Takes in the waits of `tick`, the later of each.
    fn keep(&mut self, tick: Self) {
        self.sync = self.sync.max(tick.sync);
        self.upload = self.upload.max(tick.upload);
    }

    /// The latest wait either task serves.
    fn until(self) -> Option<Timestamp> {
        self.sync.max(self.upload)
    }
}

/// Whether the world still imposes a retried fault once every injected
/// store fault has healed and the app has let go of its readers: the excuse
/// table for a stall at the end of a run. Every fault starts unexcused; a
/// variant becomes excused only with the condition that keeps causing it.
const fn still_imposed(stall: lsr_core::Stall) -> bool {
    use lsr_core::Stall as S;
    match stall {
        S::StoreTransient
        | S::StoreThrottled
        | S::RemoteObjectMissing
        | S::UploadAmbiguous
        | S::UploadChecksumMismatch
        | S::StagedLost
        | S::LocalDiskFull
        | S::LocalIo
        | S::LocalFsyncFailed
        | S::SqliteBusy
        | S::ReadersHeld
        | S::WalMoved
        | S::WalIndexInconsistent
        | S::WalChangedUnderRead
        | S::NothingToSnapshot
        | S::ReadTxLost => false,
    }
}

mod remote_s3;
mod staging_fs;
/// Whether a tick's listings were the uploader's: one task runs a tick, and this one's event is an
/// upload step that went through, or that listed and then failed on the file it sends next or
/// dropped it (`docs/decisions/D727.md`). A sync step snapshots again for other causes, and can
/// follow maintenance's own listing (a snapshot's proof). Pruning wants a takeover record too, and
/// lists nothing. A replica that lost files is reported on the upload task by maintenance's listing
/// as well, so that report is never taken for the uploader's.
const fn uploader_listed(event: Option<&Event>) -> bool {
    matches!(
        event,
        Some(
            Event::Uploaded(_)
                | Event::Resnapshot(lsr_core::SnapshotCause::NewestStagedFileUnreadable)
                | Event::TakeoverWanted(_)
                | Event::Retrying {
                    waits: lsr_core::Waits::Task(Task::Upload)
                        | lsr_core::Waits::AtOnce(Task::Upload),
                    ..
                }
        )
    ) || matches!(
        event,
        Some(Event::Degraded { task: Task::Upload, cause, .. })
            if !matches!(cause, DegradedCause::RemoteRegressed)
    )
}

/// Whether a tick's event is a step that failed on the disk staging is on: a failed read or
/// write, or no room left (`docs/decisions/D726.md`).
const fn failed_on_disk(event: Option<&Event>) -> bool {
    matches!(
        event,
        Some(Event::Retrying {
            fault: lsr_core::Fault::LocalIo | lsr_core::Fault::LocalDiskFull,
            ..
        })
    )
}

/// Whether D609 lets a boot carry on above the replica's files, so no stop is owed: only over a
/// new working folder, and then when the counter in the database image `local` (pages of `size`
/// bytes) is at or above the restored replica's, or the replica's cannot be read (nothing to
/// compare). A counter below, or no counter table in the database, stops. Both counters are
/// read from the pages' own bytes.
fn counter_excuses(
    local: &[u8],
    size: usize,
    replica: Option<&(Vec<u8>, Vec<u8>)>,
    new_folder: bool,
) -> bool {
    let mut pages = local.chunks(size.max(1));
    let local = pages
        .next()
        .zip(pages.next())
        .and_then(|(one, two)| crate::structured::counter_of(one, two));
    let remote = replica.and_then(|(one, two)| crate::structured::counter_of(one, two));
    new_folder && local.is_some_and(|local| remote.is_none_or(|remote| local >= remote))
}

#[cfg(test)]
mod tests;

/// The error a store fault's shape returns, if it returns one.
pub(crate) const fn shape_error(shape: &crate::FaultShape) -> Option<&lsr_core::StoreError> {
    match shape {
        crate::FaultShape::Error(err)
        | crate::FaultShape::ErrorAfterPublish(err)
        | crate::FaultShape::Rate { err, .. } => Some(err),
        // A timeout retries: no stop follows it.
        crate::FaultShape::Hang
        | crate::FaultShape::HangAfterPublish
        | crate::FaultShape::HangEvery => None,
        // The sweep is best effort: no stop follows, whatever its error.
        crate::FaultShape::Scratch(_)
        | crate::FaultShape::SizeMismatch
        | crate::FaultShape::ChecksumMismatch
        | crate::FaultShape::CorruptPublish
        | crate::FaultShape::FlipByteOnRead { .. } => None,
    }
}
