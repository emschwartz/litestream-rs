use super::*;

struct Grants;

impl Checkpointer for Grants {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        Ok(Barrier::new(1))
    }

    fn end_barrier(&mut self, _barrier: Barrier) -> Result<(), SourceError> {
        Ok(())
    }

    fn checkpoint(&mut self, _mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        Err(SourceError::Busy)
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        Ok(ReadLockHold::first())
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        Ok(())
    }
}

/// A model whose committed end never moves, with `backfilled` as its `nBackfill`.
fn model(backfilled: impl Fn() -> u32 + 'static) -> Model {
    Model {
        backfilled: Box::new(backfilled),
        wal_end: Box::new(|| (Some((1, 2)), 0)),
    }
}

fn watching(watch: &BarrierWatch) -> Watching<Grants> {
    Watching::new(
        Grants,
        watch.clone(),
        (RecorderLog::default(), RecorderLog::default()),
        model(|| 0),
    )
}

/// The checker can fail: a barrier the tick's checkpointer took and did not release is still
/// open when the next tick's checkpointer takes over.
#[test]
fn a_barrier_left_held_is_open_after_its_tick() {
    let watch = BarrierWatch::default();
    let barrier = watching(&watch).begin_barrier().unwrap();
    assert!(watch.take().open);
    watching(&watch).end_barrier(barrier).unwrap();
    let held = watch.take();
    assert_eq!((held.holds, held.open, held.remote_requests), (1, false, 0));
}

struct Refuses;

impl Checkpointer for Refuses {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        Err(SourceError::Busy)
    }

    fn end_barrier(&mut self, _barrier: Barrier) -> Result<(), SourceError> {
        Ok(())
    }

    fn checkpoint(&mut self, _mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        Err(SourceError::Busy)
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        Ok(ReadLockHold::first())
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        Ok(())
    }
}

/// A refused barrier is noted only while it is the last call: any call after it, a busy
/// checkpoint among them, means the tick went on past the refusal.
#[test]
fn a_refused_barrier_is_noted_until_another_call() {
    let watch = BarrierWatch::default();
    let mut refuses = Watching::new(
        Refuses,
        watch.clone(),
        (RecorderLog::default(), RecorderLog::default()),
        model(|| 0),
    );
    assert_eq!(refuses.begin_barrier(), Err(SourceError::Busy));
    let held = watch.take();
    assert!(held.refused && !held.open, "{held:?}");
    assert!(!watch.take().refused);
    assert_eq!(refuses.begin_barrier(), Err(SourceError::Busy));
    assert_eq!(
        refuses.checkpoint(CheckpointMode::Truncate).unwrap_err(),
        SourceError::Busy
    );
    assert!(!watch.take().refused);
}

/// Copies `next` frames at each checkpoint, by moving the model's backfill count.
struct Copies {
    backfilled: Rc<std::cell::Cell<u32>>,
    next: Rc<std::cell::Cell<u32>>,
}

impl Checkpointer for Copies {
    fn begin_barrier(&mut self) -> Result<Barrier, SourceError> {
        Ok(Barrier::new(1))
    }

    fn end_barrier(&mut self, _barrier: Barrier) -> Result<(), SourceError> {
        Ok(())
    }

    fn checkpoint(&mut self, _mode: CheckpointMode) -> Result<CheckpointRun, SourceError> {
        let at = self.backfilled.get();
        self.backfilled.set(at.saturating_add(self.next.get()));
        Err(SourceError::Busy)
    }

    fn renew_read(&mut self) -> Result<ReadLockHold, SourceError> {
        Ok(ReadLockHold::first())
    }

    fn bump_seq(&mut self) -> Result<(), SourceError> {
        Ok(())
    }
}

/// The checker can fail: of two barriers in one tick, the move's that copied nothing and a
/// PASSIVE's that copied 82 frames, the count is the 82 one barrier copied, not their sum
/// spread over both, and a copy with no barrier held counts nothing.
#[test]
fn the_most_one_barrier_copied_is_counted_not_the_sum() {
    let watch = BarrierWatch::default();
    let backfilled = Rc::new(std::cell::Cell::new(0));
    let next = Rc::new(std::cell::Cell::new(0));
    let reads = Rc::clone(&backfilled);
    let mut copies = Watching::new(
        Copies {
            backfilled,
            next: Rc::clone(&next),
        },
        watch.clone(),
        (RecorderLog::default(), RecorderLog::default()),
        model(move || reads.get()),
    );
    let barrier = copies.begin_barrier().unwrap();
    copies.end_barrier(barrier).unwrap();
    next.set(500);
    copies.checkpoint(CheckpointMode::Backlog).unwrap_err();
    next.set(82);
    let barrier = copies.begin_barrier().unwrap();
    copies.checkpoint(CheckpointMode::Passive).unwrap_err();
    let open = watch.take();
    assert_eq!(open.worst.frames, 82, "an open barrier counts");
    assert_eq!(
        open.copying, 0,
        "a barrier still held is not counted released"
    );
    copies.end_barrier(barrier).unwrap();
    let held = watch.take();
    // The earlier take counted the move's barrier and started the count again.
    assert_eq!(
        (held.holds, held.copying, held.worst.frames),
        (1, 1, 82),
        "{held:?}"
    );
}

/// Frames committed after the engine's last fresh read of the committed end are what a barrier
/// may copy past the bound: none for a commit before that read, all of a new generation since
/// it, and none at all without a fresh read: no read, a read the tick's staging write came after,
/// a read before the last barrier's release, a read in an earlier tick, or one by a process that
/// has since died.
#[test]
fn what_the_engine_could_not_have_counted_is_the_wal_past_its_last_fresh_read() {
    let end = Rc::new(std::cell::Cell::new((Some((1, 2)), 10)));
    let now = Rc::clone(&end);
    let backfilled = Rc::new(std::cell::Cell::new(0));
    let reads = Rc::clone(&backfilled);
    let watch = BarrierWatch::default();
    let mut watching = Watching::new(
        Copies {
            backfilled,
            next: Rc::new(std::cell::Cell::new(100)),
        },
        watch.clone(),
        (RecorderLog::default(), RecorderLog::default()),
        Model {
            backfilled: Box::new(move || reads.get()),
            wal_end: Box::new(move || now.get()),
        },
    );
    // Each barrier copies 100 frames, so it is the worst of the tick and shows its allowance.
    let unseen = |watching: &mut Watching<Copies>, take: bool| {
        let barrier = watching.begin_barrier().unwrap();
        watching.checkpoint(CheckpointMode::Passive).unwrap_err();
        watching.end_barrier(barrier).unwrap();
        if take { watch.take().worst.unseen } else { 0 }
    };
    let fresh = RecorderCounts::default();
    let read = |at| watch.committed_read(at, fresh);
    read(end.get());
    assert_eq!(unseen(&mut watching, true), 0, "nothing since the read");
    read(end.get());
    end.set((Some((1, 2)), 17));
    assert_eq!(unseen(&mut watching, true), 7, "a commit after the read");
    read(end.get());
    assert_eq!(unseen(&mut watching, true), 0, "a commit before the read");
    read(end.get());
    end.set((Some((2, 3)), 4));
    assert_eq!(unseen(&mut watching, true), 4, "a new generation, whole");

    end.set((Some((2, 3)), 30));
    assert_eq!(unseen(&mut watching, true), 0, "no read at all");
    watch.committed_read((Some((2, 3)), 4), RecorderCounts { writes: 1, ..fresh });
    assert_eq!(unseen(&mut watching, true), 0, "staged after the read");
    read((Some((2, 3)), 4));
    unseen(&mut watching, false);
    assert_eq!(unseen(&mut watching, true), 0, "read before a release");
    read((Some((2, 3)), 4));
    watch.take();
    assert_eq!(unseen(&mut watching, true), 0, "read in an earlier tick");
    read((Some((2, 3)), 4));
    watch.process_died();
    assert_eq!(
        unseen(&mut watching, true),
        0,
        "read by a process that died"
    );
}

#[test]
fn a_process_that_dies_takes_its_barrier_with_it() {
    let watch = BarrierWatch::default();
    let _died_with = watching(&watch).begin_barrier().unwrap();
    watch.process_died();
    assert_eq!(watch.take(), Held::default());
}
