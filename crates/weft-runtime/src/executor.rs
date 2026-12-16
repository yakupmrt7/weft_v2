//! The single-threaded executor: [`Runtime`], [`block_on`] and [`spawn`].
//!
//! One turn of the event loop:
//!
//! 1. poll the `block_on` future if it was woken,
//! 2. run every task that was queued at the start of the turn,
//! 3. fire due timers,
//! 4. if nothing is runnable, park in `epoll_wait` until I/O, a timer or a
//!    cross-thread wake arrives.
//!
//! Wakers are `Send + Sync`, so a task may be woken from any thread. The
//! `parked` flag tells a remote waker whether it has to kick the eventfd.

use std::cell::RefCell;
use std::collections::{BinaryHeap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Instant;

use crate::reactor::Reactor;
use crate::task::{joinable, JoinHandle, Task};
use crate::time::{HeapItem, TimerEntry};

/// State shared between the executor thread and every waker.
#[derive(Debug)]
pub(crate) struct Shared {
    queue: Mutex<VecDeque<Arc<Task>>>,
    pub(crate) reactor: Reactor,
    timers: Mutex<BinaryHeap<HeapItem>>,
    timer_seq: AtomicU64,
    parked: AtomicBool,
}

impl Shared {
    pub(crate) fn schedule(&self, task: Arc<Task>) {
        self.queue.lock().unwrap().push_back(task);
        self.unpark();
    }

    fn unpark(&self) {
        // SeqCst pairs with the store/re-check in `park`: either the executor
        // sees our queued work, or we see `parked == true` and kick the eventfd.
        if self.parked.load(Ordering::SeqCst) {
            self.reactor.notify();
        }
    }

    pub(crate) fn add_timer(&self, entry: Arc<TimerEntry>) {
        let seq = self.timer_seq.fetch_add(1, Ordering::Relaxed);
        self.timers.lock().unwrap().push(HeapItem {
            deadline: entry.deadline,
            seq,
            entry,
        });
    }

    /// Fires every timer whose deadline has passed and returns the next
    /// pending deadline, if any.
    fn fire_timers(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut due = Vec::new();
        let next = {
            let mut heap = self.timers.lock().unwrap();
            while heap.peek().is_some_and(|t| t.deadline <= now) {
                due.push(heap.pop().unwrap().entry);
            }
            heap.peek().map(|t| t.deadline)
        };
        for entry in due {
            entry.fire();
        }
        next
    }

    fn pop_task(&self) -> Option<Arc<Task>> {
        self.queue.lock().unwrap().pop_front()
    }

    fn queue_len(&self) -> usize {
        self.queue.lock().unwrap().len()
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<Shared>>> = const { RefCell::new(None) };
}

/// Runs `f` with the runtime that is driving the current thread.
///
/// # Panics
///
/// Panics if no weft runtime is running on this thread.
pub(crate) fn with_current<R>(f: impl FnOnce(&Arc<Shared>) -> R) -> R {
    CURRENT.with(|cur| {
        let cur = cur.borrow();
        let shared = cur
            .as_ref()
            .expect("must be called from within a weft runtime (inside block_on)");
        f(shared)
    })
}

/// Restores the previous thread-local runtime when dropped.
struct EnterGuard(Option<Arc<Shared>>);

impl Drop for EnterGuard {
    fn drop(&mut self) {
        CURRENT.with(|cur| *cur.borrow_mut() = self.0.take());
    }
}

/// Waker for the future passed to `block_on`.
struct MainWaker {
    woken: AtomicBool,
    shared: Arc<Shared>,
}

impl Wake for MainWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::SeqCst);
        self.shared.unpark();
    }
}

/// A single-threaded async runtime.
#[derive(Debug)]
pub struct Runtime {
    shared: Arc<Shared>,
}

impl Runtime {
    /// Creates a runtime with its own epoll instance.
    pub fn new() -> io::Result<Self> {
        Ok(Runtime {
            shared: Arc::new(Shared {
                queue: Mutex::new(VecDeque::new()),
                reactor: Reactor::new()?,
                timers: Mutex::new(BinaryHeap::new()),
                timer_seq: AtomicU64::new(0),
                parked: AtomicBool::new(false),
            }),
        })
    }

    /// Drives `future` to completion on the current thread, running spawned
    /// tasks, I/O and timers along the way.
    ///
    /// Tasks still pending when `future` completes are left in the runtime and
    /// resume if `block_on` is called again.
    ///
    /// # Panics
    ///
    /// Panics if called from inside another `block_on` on the same thread.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let prev = CURRENT.with(|cur| {
            let mut cur = cur.borrow_mut();
            assert!(cur.is_none(), "cannot nest block_on calls on one thread");
            cur.replace(Arc::clone(&self.shared))
        });
        let _guard = EnterGuard(prev);

        let main_waker = Arc::new(MainWaker {
            woken: AtomicBool::new(true),
            shared: Arc::clone(&self.shared),
        });
        let waker = Waker::from(Arc::clone(&main_waker));
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        let shared = &self.shared;

        loop {
            if main_waker.woken.swap(false, Ordering::SeqCst) {
                if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                    return out;
                }
            }

            // Bound the batch to what was queued at the start of the turn so a
            // task that keeps re-waking itself cannot starve I/O and timers.
            for _ in 0..shared.queue_len() {
                match shared.pop_task() {
                    Some(task) => task.run(),
                    None => break,
                }
            }

            let next_deadline = shared.fire_timers();

            if main_waker.woken.load(Ordering::SeqCst) || shared.queue_len() > 0 {
                // Still have work: poll the reactor without blocking.
                shared
                    .reactor
                    .wait(Some(std::time::Duration::ZERO))
                    .expect("epoll_wait failed");
                continue;
            }

            shared.parked.store(true, Ordering::SeqCst);
            // Re-check after publishing `parked`; see `Shared::unpark`.
            if main_waker.woken.load(Ordering::SeqCst) || shared.queue_len() > 0 {
                shared.parked.store(false, Ordering::SeqCst);
                continue;
            }
            let timeout = next_deadline.map(|d| d.saturating_duration_since(Instant::now()));
            shared.reactor.wait(timeout).expect("epoll_wait failed");
            shared.parked.store(false, Ordering::SeqCst);
        }
    }

    /// Spawns a task onto this runtime. It starts running on the next
    /// `block_on` turn.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        spawn_on(&self.shared, future)
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Tasks and the runtime reference each other (task -> Shared -> queue /
        // timer heap / reactor wakers -> task). Break the cycle by taking every
        // collection out first and dropping its contents with no lock held,
        // since dropping a task's future may deregister sockets.
        let queued: Vec<_> = self.shared.queue.lock().unwrap().drain(..).collect();
        let timers = std::mem::take(&mut *self.shared.timers.lock().unwrap());
        let sources = self.shared.reactor.take_sources();
        drop(queued);
        drop(timers);
        drop(sources);
    }
}

fn spawn_on<F>(shared: &Arc<Shared>, future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (boxed, handle) = joinable(future);
    let task = Task::new(boxed, Arc::clone(shared));
    shared.schedule(task);
    handle
}

/// Spawns a task onto the runtime driving the current thread.
///
/// # Panics
///
/// Panics if called outside a weft runtime.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    with_current(|shared| spawn_on(shared, future))
}

/// Creates a fresh [`Runtime`] and drives `future` to completion on it.
///
/// # Panics
///
/// Panics if the runtime cannot be created (for example when the process is
/// out of file descriptors).
pub fn block_on<F: Future>(future: F) -> F::Output {
    Runtime::new()
        .expect("failed to create weft runtime")
        .block_on(future)
}

/// Yields once to the scheduler, letting other ready tasks run.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
