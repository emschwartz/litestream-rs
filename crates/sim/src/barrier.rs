//! The application's wait on the engine's write barrier.
//!
//! A checkpoint takes the barrier (`BEGIN; INSERT INTO _litestream_lock`) so no commit lands
//! between the seal that stages the WAL's tail and the PASSIVE that copies it back: every
//! application writer waits for it. Go holds it for its `verifyAndSync` to the local level 0
//! and the checkpoint, local disk work only (`db.go` `checkpoint`). [`Watching`] wraps the
//! engine's checkpointer and, from the recorders' counts, prices what each tick did on each
//! store while it held the barrier at [`Profile::DEFAULT`]: the application's wait. The
//! runner judges it after every tick: no replica request under the barrier, the wait within
//! one staging tick's bound, and no barrier still held when a tick ends without a crash.
//!
//! The store calls are not all of the wait: the PASSIVE under the barrier copies frames into the
//! database file, and a WAL that a level-9 snapshot held back for its whole upload makes that
//! copy as long as the snapshot (a drill's writer waited 5.9 s on one). So the wrapper also
//! counts the frames the engine's own checkpoints copy while it holds the barrier, read from
//! the model's `nBackfill` around each call, and the runner bounds them per barrier. The
//! allowance past the bound is what was committed after the engine last read the committed end
//! and before the barrier, from the backend's `mxFrame` at each such read
//! ([`BarrierWatch::committed_read`]): a backlog the engine counted at that read could not hold
//! it. A tick takes at most two barriers (the move past a backlog and the PASSIVE), and a
//! tick that crashed inside one is judged on what it copied so far.
//!
//! A barrier SQLite refused because another connection held the write lock is the application
//! writing, not a failure (docs/decisions/D225.md). The wrapper notes when such a refusal was
//! the checkpointer's last call in a tick, and the runner then requires the engine's own report
//! of that tick to be a deferred checkpoint: a retry, a degraded task or a stop there is the
//! refusal counted as a failure.

use std::cell::RefCell;
use std::rc::Rc;

use lsr_core::{Barrier, CheckpointMode, CheckpointRun, Checkpointer, ReadLockHold, SourceError};

use crate::cost::Profile;
use crate::resources::delta;
use crate::store::{RecorderCounts, RecorderLog};

/// The most frames one barrier may copy of a backlog the engine counted: twice the run's PASSIVE
/// threshold, and never under 64 (docs/decisions/D307.md).
#[must_use]
pub fn copy_bound() -> u64 {
    u64::from(crate::run::PASSIVE_PAGES)
        .saturating_mul(2)
        .max(64)
}

/// Staging's write calls: uploads begun, chunks, commits and deletes. Its reads and listings
/// change nothing a later count could miss.
fn writes(counts: RecorderCounts) -> [u64; 4] {
    [counts.begins, counts.writes, counts.commits, counts.deletes]
}

/// What one barrier copied, against what it could not have counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Copied {
    /// Frames the engine's checkpoints copied into the database file while it was held.
    pub frames: u64,
    /// Frames committed between the engine's last read of the committed end and the barrier:
    /// a backlog it counted before them could not include them (docs/decisions/D353.md).
    pub unseen: u64,
}

impl Copied {
    /// What it copied past what it could not have counted.
    const fn past_unseen(self) -> u64 {
        self.frames.saturating_sub(self.unseen)
    }

    /// The worse of two, by what each copied past what it could not have counted.
    const fn worse(self, other: Self) -> Self {
        if other.past_unseen() > self.past_unseen() {
            other
        } else {
            self
        }
    }
}

/// What the barrier saw since the runner last took it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Held {
    /// Barriers released.
    pub holds: u64,
    /// Barriers released that copied at least one frame.
    pub copying: u64,
    /// Barriers released that copied more than what was committed since the engine's last
    /// fresh read: the copy check bites on these.
    pub past_unseen: u64,
    /// Barriers released that copied past [`copy_bound`] and stayed within it only for what
    /// was committed since the engine's last fresh read: the excused count.
    pub excused: u64,
    /// Replica requests made while one was held.
    pub remote_requests: u64,
    /// Microseconds of store calls made while one was held, at [`Profile::DEFAULT`].
    pub wait_micros: u64,
    /// The barrier that copied the most past what it could not have counted, the one held now
    /// included: the bound is per barrier, so one barrier that copied nothing must not lend its
    /// share to another.
    pub worst: Copied,
    /// A barrier is held now.
    pub open: bool,
    /// The last call was a barrier refused for a busy write lock: nothing came after it.
    pub refused: bool,
}

#[derive(Debug, Default)]
struct State {
    /// Both stores' counts when the barrier held now was taken.
    open: Option<(RecorderCounts, RecorderCounts)>,
    /// What the barrier held now has copied so far.
    copied: Copied,
    held: Held,
    /// The last call was a barrier refused with [`SourceError::Busy`].
    refused: bool,
    /// The committed end at the engine's last read of it, with staging's counts then. Cleared
    /// by a barrier's release, a tick's end and the process's death: only a read after all of
    /// those, and after the last staging write, earns an allowance.
    seen: Option<(WalEnd, RecorderCounts)>,
}

/// The record a run keeps across its ticks' checkpointers.
#[derive(Clone, Debug, Default)]
pub struct BarrierWatch(Rc<RefCell<State>>);

impl BarrierWatch {
    /// What was seen since the last call, which starts the count again; a barrier still held
    /// stays open.
    pub fn take(&self) -> Held {
        let mut state = self.0.borrow_mut();
        // A barrier still held has copied what it has so far: a tick that crashed inside it is
        // judged on that before the process's death clears the record.
        let open = state.open.is_some();
        let worst = if open {
            state.held.worst.worse(state.copied)
        } else {
            state.held.worst
        };
        let held = Held {
            open,
            refused: state.refused,
            worst,
            ..state.held
        };
        state.held = Held::default();
        state.refused = false;
        // A read in an earlier tick vouches for nothing in this one.
        state.seen = None;
        held
    }

    /// The engine read the committed end, which was `end` then, with staging's counts at
    /// `staging`.
    pub fn committed_read(&self, end: WalEnd, staging: RecorderCounts) {
        self.0.borrow_mut().seen = Some((end, staging));
    }

    /// The process died: whatever it held went with it. The runner judged the tick it died in
    /// first, the barrier it held included (`Runner::judge_barrier`).
    pub fn process_died(&self) {
        *self.0.borrow_mut() = State::default();
    }
}

/// Where the WAL's committed end is, as the backend tells it: the header's salts and
/// `mxFrame`.
pub type WalEnd = (Option<(u32, u32)>, u32);

/// What the watch reads from the backend: SQLite's own record, never the engine's.
#[expect(
    missing_debug_implementations,
    reason = "two closures over the backend; nothing to show"
)]
pub struct Model {
    /// `nBackfill` now.
    pub backfilled: Box<dyn Fn() -> u32>,
    /// The committed end now.
    pub wal_end: Box<dyn Fn() -> WalEnd>,
}

/// A checkpointer that records what each barrier it takes is held across.
pub struct Watching<C> {
    inner: C,
    watch: BarrierWatch,
    remote: RecorderLog,
    staging: RecorderLog,
    model: Model,
}

impl<C> std::fmt::Debug for Watching<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watching").finish_non_exhaustive()
    }
}

impl<C> Watching<C> {
    /// Wraps `inner`, recording into `watch` from the two stores' recorders and the model.
    #[must_use]
    pub fn new(
        inner: C,
        watch: BarrierWatch,
        (remote, staging): (RecorderLog, RecorderLog),
        model: Model,
    ) -> Self {
        Self {
            inner,
            watch,
            remote,
            staging,
            model,
        }
    }
}

impl<C: Checkpointer> Checkpointer for Watching<C> {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        let barrier = self.inner.begin_barrier();
        self.watch.0.borrow_mut().refused = barrier == Err(SourceError::Busy);
        let barrier = barrier?;
        // Read once the barrier is held: a commit that landed on the way in is in it. Only a
        // read of the committed end since the tick's last staging write (and since the last
        // barrier's release, which clears it) earns anything: an engine that counted its backlog
        // before staging, or not at all, could have counted nothing since. A new generation since
        // a fresh read is unseen whole.
        let (salts, mx) = (self.model.wal_end)();
        let staged = self.staging.counts();
        let mut state = self.watch.0.borrow_mut();
        let unseen = match state.seen {
            Some(((seen, at), then)) if writes(then) == writes(staged) && seen == salts => {
                mx.saturating_sub(at)
            }
            Some((_, then)) if writes(then) == writes(staged) => mx,
            Some(_) | None => 0,
        };
        let unseen = u64::from(unseen);
        state.open = Some((self.remote.counts(), self.staging.counts()));
        state.copied = Copied { frames: 0, unseen };
        Ok(barrier)
    }

    fn end_barrier(&mut self, barrier: Barrier) -> Result<(), SourceError> {
        self.watch.0.borrow_mut().refused = false;
        let open = self.watch.0.borrow_mut().open.take();
        if let Some((remote0, staging0)) = open {
            let remote = delta(remote0, self.remote.counts());
            let staging = delta(staging0, self.staging.counts());
            let mut state = self.watch.0.borrow_mut();
            // A read before this release vouches for nothing after it.
            state.seen = None;
            let copied = state.copied;
            let held = &mut state.held;
            held.holds = held.holds.saturating_add(1);
            if copied.frames > 0 {
                held.copying = held.copying.saturating_add(1);
            }
            if copied.frames > copied.unseen {
                held.past_unseen = held.past_unseen.saturating_add(1);
            }
            if copied.frames > copy_bound() && copied.past_unseen() <= copy_bound() {
                held.excused = held.excused.saturating_add(1);
            }
            held.worst = held.worst.worse(copied);
            held.remote_requests = held
                .remote_requests
                .saturating_add(crate::cost::requests(&remote));
            held.wait_micros = held.wait_micros.saturating_add(
                u64::try_from(Profile::DEFAULT.tick(&remote, &staging).as_micros())
                    .unwrap_or(u64::MAX),
            );
        }
        self.inner.end_barrier(barrier)
    }

    fn checkpoint(&mut self, mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        self.watch.0.borrow_mut().refused = false;
        if self.watch.0.borrow().open.is_none() {
            return self.inner.checkpoint(mode);
        }
        let before = (self.model.backfilled)();
        let run = self.inner.checkpoint(mode);
        // Nothing restarts the WAL under the barrier, so the count only grows.
        let copied = (self.model.backfilled)().saturating_sub(before);
        let mut state = self.watch.0.borrow_mut();
        state.copied.frames = state.copied.frames.saturating_add(u64::from(copied));
        run
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        self.watch.0.borrow_mut().refused = false;
        self.inner.renew_read()
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        self.watch.0.borrow_mut().refused = false;
        self.inner.bump_seq()
    }
}

#[cfg(test)]
mod tests;
