//! Timers: [`sleep`] and [`sleep_until`].
//!
//! Timers live in a binary heap owned by the runtime, ordered by deadline. The
//! executor fires every due timer on each turn and uses the earliest deadline
//! as the `epoll_wait` timeout.

use std::cmp::Ordering;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::executor;

#[derive(Debug)]
pub(crate) struct TimerEntry {
    pub(crate) deadline: Instant,
    waker: Mutex<Option<Waker>>,
}

impl TimerEntry {
    pub(crate) fn fire(&self) {
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }
}

/// Heap item: earliest deadline first, ties broken by registration order.
#[derive(Debug)]
pub(crate) struct HeapItem {
    pub(crate) deadline: Instant,
    pub(crate) seq: u64,
    pub(crate) entry: Arc<TimerEntry>,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed so std's max-heap behaves as a min-heap.
        other
            .deadline
            .cmp(&self.deadline)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

/// Future returned by [`sleep`] and [`sleep_until`].
#[derive(Debug)]
pub struct Sleep {
    deadline: Instant,
    entry: Option<Arc<TimerEntry>>,
}

impl Sleep {
    /// The instant at which this sleep completes.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(());
        }
        match &self.entry {
            Some(entry) => {
                *entry.waker.lock().unwrap() = Some(cx.waker().clone());
            }
            None => {
                let entry = Arc::new(TimerEntry {
                    deadline: self.deadline,
                    waker: Mutex::new(Some(cx.waker().clone())),
                });
                executor::with_current(|shared| shared.add_timer(Arc::clone(&entry)));
                self.entry = Some(entry);
            }
        }
        Poll::Pending
    }
}

/// Completes after `duration` has elapsed.
///
/// # Panics
///
/// Panics when polled outside a weft runtime.
pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(Instant::now() + duration)
}

/// Completes at `deadline`.
///
/// # Panics
///
/// Panics when polled outside a weft runtime.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        entry: None,
    }
}
