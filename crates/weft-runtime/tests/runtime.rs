//! Executor, waker and timer tests.

use std::future::poll_fn;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use weft_runtime::time::sleep;
use weft_runtime::{block_on, spawn, yield_now, Runtime};

#[test]
fn block_on_returns_value() {
    assert_eq!(block_on(async { 1 + 1 }), 2);
}

#[test]
fn spawn_and_join() {
    let out = block_on(async {
        let h = spawn(async { 40 });
        h.await + 2
    });
    assert_eq!(out, 42);
}

#[test]
fn many_tasks_all_complete() {
    const N: usize = 100_000;
    let counter = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&counter);
    block_on(async move {
        let handles: Vec<_> = (0..N)
            .map(|i| {
                let c = Arc::clone(&c);
                spawn(async move {
                    yield_now().await;
                    c.fetch_add(1, Ordering::Relaxed);
                    i
                })
            })
            .collect();
        let mut sum = 0usize;
        for h in handles {
            sum += h.await;
        }
        assert_eq!(sum, N * (N - 1) / 2);
    });
    assert_eq!(counter.load(Ordering::Relaxed), N);
}

#[test]
fn detached_tasks_keep_running() {
    let hits = Arc::new(AtomicUsize::new(0));
    let h2 = Arc::clone(&hits);
    block_on(async move {
        for _ in 0..10 {
            let h = Arc::clone(&h2);
            drop(spawn(async move {
                h.fetch_add(1, Ordering::SeqCst);
            }));
        }
        sleep(Duration::from_millis(5)).await;
    });
    assert_eq!(hits.load(Ordering::SeqCst), 10);
}

/// A waker invoked from a different OS thread must wake a parked runtime.
#[test]
fn cross_thread_wake() {
    #[derive(Default)]
    struct Slot {
        done: bool,
        waker: Option<Waker>,
    }
    let slot = Arc::new(Mutex::new(Slot::default()));
    let remote = Arc::clone(&slot);

    let start = Instant::now();
    block_on(async move {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            let w = {
                let mut s = remote.lock().unwrap();
                s.done = true;
                s.waker.take()
            };
            if let Some(w) = w {
                w.wake();
            }
        });
        poll_fn(|cx| {
            let mut s = slot.lock().unwrap();
            if s.done {
                Poll::Ready(())
            } else {
                s.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    });
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(30));
    assert!(
        elapsed < Duration::from_secs(2),
        "runtime did not wake: {elapsed:?}"
    );
}

#[test]
fn sleep_waits_at_least_duration() {
    let start = Instant::now();
    block_on(sleep(Duration::from_millis(50)));
    assert!(start.elapsed() >= Duration::from_millis(50));
}

#[test]
fn timers_fire_in_deadline_order() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let o = Arc::clone(&order);
    block_on(async move {
        let handles: Vec<_> = [30u64, 10, 20, 0, 40]
            .into_iter()
            .map(|ms| {
                let o = Arc::clone(&o);
                spawn(async move {
                    sleep(Duration::from_millis(ms)).await;
                    o.lock().unwrap().push(ms);
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    });
    assert_eq!(*order.lock().unwrap(), vec![0, 10, 20, 30, 40]);
}

#[test]
fn concurrent_sleeps_overlap() {
    let start = Instant::now();
    block_on(async {
        let hs: Vec<_> = (0..1000)
            .map(|_| spawn(sleep(Duration::from_millis(50))))
            .collect();
        for h in hs {
            h.await;
        }
    });
    // 1000 sleeps of 50 ms run concurrently, not back to back.
    assert!(start.elapsed() < Duration::from_millis(1000));
}

#[test]
fn runtime_can_be_reused_and_dropped_with_pending_tasks() {
    let rt = Runtime::new().unwrap();
    let h = rt.spawn(async { 7 });
    assert_eq!(rt.block_on(h), 7);
    // Leave a task that never finishes; dropping the runtime must not hang.
    rt.spawn(std::future::pending::<()>());
    rt.block_on(yield_now());
    drop(rt);
}

#[test]
#[should_panic(expected = "within a weft runtime")]
fn spawn_outside_runtime_panics() {
    drop(spawn(async {}));
}
