//! Tasks, wakers and [`JoinHandle`].
//!
//! A task owns a boxed future. Waking a task pushes it back onto its runtime's
//! run queue; a `queued` flag makes repeated wakes before the next poll cheap
//! and keeps a task from appearing in the queue twice.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use crate::executor::Shared;

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

pub(crate) struct Task {
    future: Mutex<Option<BoxFuture>>,
    shared: Arc<Shared>,
    queued: AtomicBool,
}

impl std::fmt::Debug for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Task")
            .field("queued", &self.queued.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Task {
    pub(crate) fn new(future: BoxFuture, shared: Arc<Shared>) -> Arc<Self> {
        Arc::new(Task {
            future: Mutex::new(Some(future)),
            shared,
            // Starts queued because `spawn` schedules it immediately.
            queued: AtomicBool::new(true),
        })
    }

    /// Polls the task once. Completed tasks drop their future.
    pub(crate) fn run(self: &Arc<Self>) {
        // Clear before polling: a wake that happens during the poll must
        // re-queue the task, otherwise the notification would be lost.
        self.queued.store(false, Ordering::SeqCst);

        let mut slot = self.future.lock().unwrap();
        let Some(fut) = slot.as_mut() else {
            return; // already finished; a stale wake can still schedule us
        };
        let waker = Waker::from(Arc::clone(self));
        let mut cx = Context::from_waker(&waker);
        if fut.as_mut().poll(&mut cx).is_ready() {
            *slot = None;
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::SeqCst) {
            self.shared.schedule(Arc::clone(self));
        }
    }
}

#[derive(Debug)]
struct JoinState<T> {
    output: Option<T>,
    waker: Option<Waker>,
}

/// An owned handle to a spawned task's result.
///
/// Awaiting it yields the task's output. Dropping it detaches the task: the
/// task keeps running and its output is discarded.
#[derive(Debug)]
pub struct JoinHandle<T> {
    state: Arc<Mutex<JoinState<T>>>,
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut st = self.state.lock().unwrap();
        if let Some(out) = st.output.take() {
            return Poll::Ready(out);
        }
        st.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Wraps `future` so its output is delivered to the returned [`JoinHandle`].
pub(crate) fn joinable<F>(future: F) -> (BoxFuture, JoinHandle<F::Output>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let state = Arc::new(Mutex::new(JoinState {
        output: None,
        waker: None,
    }));
    let handle = JoinHandle {
        state: Arc::clone(&state),
    };
    let wrapped = async move {
        let out = future.await;
        let waker = {
            let mut st = state.lock().unwrap();
            st.output = Some(out);
            st.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    };
    (Box::pin(wrapped), handle)
}
