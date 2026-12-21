//! The shared runtime the stores run on, and the blocking calls over it.
//!
//! All active replicators and blocking calls in a process share one Tokio runtime with one
//! worker thread (`runtime`), held through an `Arc` so stopping one replicator never tears it
//! down while others are running, and dropping the last holder shuts the worker down cleanly.
//! Each replicator's thread polls its own tick inside the runtime's `block_on`; the worker
//! drives the sockets and the timers, and runs what the store starts as tasks of their own
//! (the parts of an upload, the read-ahead of a restore's spans), so those go on between two
//! ticks while the thread waits in its `Park`. The scheduled verify thread polls its run on
//! the same runtime through a handle. A store that does no I/O of its own (the file store,
//! the in-memory bucket) is ready at once and never touches the runtime.
//!
//! A store may keep the waker past the call that showed it: the S3 store keeps the one its
//! upload was last asked about its parts with, and wakes it when a part's request ends on the
//! worker (`docs/decisions/D233.md`). By then the replicator is no longer inside the tick, it
//! waits in the runtime's `Park`, so the tick's waker ([`waking`]) ends that park as well.
//!
//! [`block_on`] is the same for a caller with no runtime of its own (the `lsr` commands,
//! restore and verify): it shares the same runtime, with the future polled on the caller's
//! thread.

use std::future::{Future, poll_fn};
use std::io;
use std::pin::pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Wake, Waker};

use crate::runtime::{Park, lock};

/// The process-wide Tokio runtime shared by all active replicators and blocking calls.
/// Stored as a `Weak` so it shuts down cleanly once the last holder drops.
static SHARED: Mutex<Weak<tokio::runtime::Runtime>> = Mutex::new(Weak::new());

/// The shared runtime of every active replicator and blocking call: one worker thread for the
/// sockets, the timers and the store's own tasks; each caller's thread polls its own future.
///
/// # Errors
/// The worker thread or the I/O driver cannot be made.
pub(crate) fn runtime() -> io::Result<Arc<tokio::runtime::Runtime>> {
    let mut slot = lock(&SHARED);
    if let Some(existing) = slot.upgrade() {
        return Ok(existing);
    }
    let built = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("lsr-io")
            .enable_all()
            .build()?,
    );
    *slot = Arc::downgrade(&built);
    Ok(built)
}

/// Runs `future` to completion on the calling thread, over a runtime of its own
/// (the module doc). Called from inside a runtime, which cannot block on another, it runs on
/// a thread of its own and this one waits.
///
/// # Errors
/// The runtime cannot be started: its worker thread or its I/O driver cannot be made.
pub fn block_on<F>(future: F) -> io::Result<F::Output>
where
    F: Future + Send,
    F::Output: Send,
{
    block_on_with(move || future)
}

/// [`block_on`] for a future built on the thread that runs it, so the future itself never crosses
/// threads and need not be `Send`; only the closure that builds it is. The restore, verify and
/// trust-local calls use it with a store borrowed for the call: proving the engine's generic
/// futures `Send` over a borrowed store trips a higher-ranked lifetime error in the nightly
/// compiler of 2026-12-17 (`just miri`, `just asan`, `just tsan`).
///
/// # Errors
/// As [`block_on`].
pub fn block_on_with<F, M>(make: M) -> io::Result<F::Output>
where
    M: FnOnce() -> F + Send,
    F: Future,
    F::Output: Send,
{
    if tokio::runtime::Handle::try_current().is_err() {
        return runtime().map(|runtime| runtime.block_on(make()));
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| runtime().map(|runtime| runtime.block_on(make())))
            .join()
            .unwrap_or_else(|_panicked| Err(io::ErrorKind::Other.into()))
    })
}

/// Wakes the task that polled, and ends the replicator's wait in its park.
struct Both {
    task: Waker,
    park: Arc<dyn Park>,
}

impl Wake for Both {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.park.unpark();
        self.task.wake_by_ref();
    }
}

/// `tick`, whose wakes also end the thread's next wait in `park`: a part that lands after
/// the tick returned starts the next one instead of waiting out the poll interval.
pub(crate) async fn waking<F: Future>(tick: F, park: &Arc<dyn Park>) -> F::Output {
    let mut tick = pin!(tick);
    poll_fn(|cx| {
        let waker = Waker::from(Arc::new(Both {
            task: cx.waker().clone(),
            park: Arc::clone(park),
        }));
        tick.as_mut().poll(&mut Context::from_waker(&waker))
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Mutex, PoisonError};
    use std::task::Poll;

    use super::*;

    /// A park that counts its unparks.
    #[derive(Default)]
    struct Counting(AtomicU32);

    impl Park for Counting {
        fn park(&self, _until: Option<lsr_ltx::Timestamp>) {}

        fn unpark(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Ready at once, leaving the waker it was polled with where the test can reach it: what
    /// an upload does with the waker of the tick that asked about its parts.
    struct KeepsItsWaker(Arc<Mutex<Option<Waker>>>);

    impl Future for KeepsItsWaker {
        type Output = ();

        fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(cx.waker().clone());
            Poll::Ready(())
        }
    }

    /// A part's request ends after the tick that started it returned. The replicator is then
    /// waiting in its park, not in the runtime, so the waker the tick was polled with must end
    /// that park: without it the next slice of the upload waits for the poll interval.
    #[test]
    fn a_wake_after_the_tick_returned_ends_the_threads_park() {
        let counting = Arc::new(Counting::default());
        let park: Arc<dyn Park> = Arc::<Counting>::clone(&counting);
        let kept = Arc::new(Mutex::new(None));
        let runtime = runtime().unwrap();
        runtime.block_on(waking(KeepsItsWaker(Arc::clone(&kept)), &park));
        assert_eq!(counting.0.load(Ordering::SeqCst), 0, "nothing woke yet");
        let waker = kept.lock().unwrap().take().unwrap();
        std::thread::spawn(move || waker.wake()).join().unwrap();
        assert_eq!(counting.0.load(Ordering::SeqCst), 1);
    }

    /// A future that needs the runtime's timer finishes: the worker drives it while the
    /// caller's thread waits.
    #[test]
    fn a_future_on_the_runtimes_timer_finishes() {
        let slept = block_on(async {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            7
        });
        assert_eq!(slept.unwrap(), 7);
    }

    /// A blocking call made from inside a runtime runs on a thread of its own rather than
    /// refusing to start a runtime within one.
    #[test]
    fn a_call_from_inside_a_runtime_runs_beside_it() {
        let outer = runtime().unwrap();
        let inner = outer.block_on(async { block_on(async { 5 }) });
        assert_eq!(inner.unwrap(), 5);
    }

    /// Multiple callers share one Tokio runtime, dropping one leaves the other working, and
    /// dropping all of them lets a later caller build a fresh one.
    #[test]
    fn multiple_callers_share_one_runtime() {
        let first = runtime().unwrap();
        let second = runtime().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.handle().id(), second.handle().id());
        drop(first);
        let value = second.block_on(async {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            42
        });
        assert_eq!(value, 42);
        drop(second);
        let third = runtime().unwrap();
        assert_eq!(third.block_on(async { 9 }), 9);
    }
}
