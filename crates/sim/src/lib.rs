//! The deterministic simulator's pieces.
//!
//! [`sqlite`] is SQLite in WAL mode as rules: the source, page source and checkpointer the sync
//! engine runs against in the simulator, checked against real SQLite by
//! `tests/sim/sqlite_rules.rs`. Its power losses follow [`crash_law`], the disk law it shares with
//! the real-SQLite fault VFS, and real SQLite recovers what they leave.
//!
//! The harness around it:
//! - [`store`] wraps a store with faults, crash points, a ground-truth recorder and power-loss
//!   bookkeeping; [`exec`] crashes a future.
//! - [`model`] and [`oracle`] hold what the database really was and judge the replica against
//!   it; [`history`] judges the same replica by content alone, sharing nothing with the engine.
//! - [`world`] builds all of it for one run; [`seed`] names a run; [`generate`] draws a history
//!   from a seed; [`resources`] holds the resource bounds.
//! - [`forcing`] notes what can force the engine's hand and [`needless_snapshot`] judges each
//!   snapshot against it.
//! - [`run`] applies a history to the actor and judges it; [`shrink`] cuts a failure down to the
//!   operations that matter.
//! - [`staging`] puts the real directory store (`lsr-store-fs`) under the staging wrappers in a
//!   share of runs, on [`memfs`], an in-memory filesystem under the same crash law, so a power
//!   loss acts on the store's own syncs.
//!
//! The actor (core's `actor`) plugs in through one seam, a future: [`run`] builds the actor from
//! [`World`]'s handles and passes each tick's future to [`World::run_tick`].

pub mod barrier;
pub mod budget;
pub mod clock;
pub mod contract;
pub mod cost;
pub mod crash_law;
pub mod domain;
pub mod exec;
pub mod failstop;
pub mod forcing;
pub mod generate;
pub mod go_judge;
pub mod go_writer;
pub mod history;
pub mod ladder;
pub mod marks;
pub mod memfs;
pub mod metamorph;
pub mod model;
pub mod needless_snapshot;
pub mod oracle;
pub mod reach;
pub mod record;
pub mod recovery;
pub mod remote;
pub mod resources;
pub mod restores;
pub mod run;
pub mod scenario;
pub mod seed;
pub mod shrink;
pub mod side;
pub mod slot;
pub mod sqlite;
pub mod staging;
pub mod store;
pub mod structured;
pub mod taint;
#[cfg(test)]
mod testkit;
pub mod world;

pub use clock::{ClockLaw, SimClock};
pub use exec::{Polls, RunEnd, count_polls, run_until};
pub use generate::{
    AfterRestart, AppAt, AppOp, EnvFault, Hold, Op, Origin, Target, Weights, history,
};
pub use go_judge::{GoAnswer, GoJudge};
pub use model::{CommitId, CommitRec, Model, PageImage, Recovery};
pub use oracle::{
    Acked, Bound, Checked, Ground, Violation, Windows, bug_fault, check, check_with, within,
};
pub use reach::Reach;
pub use run::{Failure, Judges, Opts, RunReport, run, run_with};
pub use seed::{
    FRESH_SEEDS_MAX, ParseDayError, ParseSeedError, ParseShaError, ParseShardError,
    SEEDS_PER_NIGHT, Seed, Shard, fresh_base, long_base, nightly_base, replay_line,
};
pub use shrink::{Class, MAX_RUNS, Shrunk, scenario_source, shrink, shrink_ops};
pub use sqlite::{
    AppCommit, AutoTally, CheckpointNumbers, CrashKind, CreatedAt, InTickAt, InTickCommit,
    InTickDone, InTickOp, InTickRan, InTickSite, OtherProcessMode, ReaderId, SimCheckpointer,
    SimPages, SimSource, SimSqlite, SimWal,
};
pub use store::{
    FaultHandle, FaultShape, Faults, HeldFault, HighWater, Lost, Recorder, RecorderCounts,
    RecorderEvent, RecorderLog, Volatile, VolatileHandle, YieldEachCall,
};
pub use world::{
    CommittedInTick, CrashPlan, RemoteStore, StagedEditError, StagingStore, TickEnd, World,
    pick_crash,
};
