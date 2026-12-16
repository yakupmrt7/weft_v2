# Design notes

## v0.1 decisions

**Tasks.** A task is an `Arc<Task>` holding `Mutex<Option<Pin<Box<dyn Future + Send>>>>` and a `queued` flag. `Wake` is implemented on `Task`, so the waker *is* the task. `queued` is cleared right before polling, which means a wake that happens during the poll re-queues the task instead of being lost.

**Futures must be `Send`** even though v0.1 runs on one thread. This keeps the public API the same once the multi-threaded scheduler lands.

**Edge-triggered epoll with readiness ticks.** Each registered fd has an `IoSource { tick, readable, writable, wakers }`. An operation records the tick it saw, tries the syscall, and on `WouldBlock` clears readiness only if the tick hasn't changed. Without the tick, an edge arriving between the failed syscall and the clear would be dropped and the task would hang forever.

**Optimistic vs. non-optimistic registration.** Accepted/wrapped sockets start marked ready (saves a round trip). An in-progress `connect` starts *not* ready and waits for the first `EPOLLOUT` edge; `EPOLL_CTL_ADD` reports pre-existing readiness, so nothing is missed.

**Parking.** The executor publishes `parked = true`, re-checks for work, then blocks in `epoll_wait` with the next timer deadline as the timeout. Remote wakers push work first and then check `parked` (both `SeqCst`), so either the executor sees the work or the waker sees `parked` and writes to the eventfd.

**Fairness.** Each turn runs only the tasks that were queued at the start of the turn, so a self-waking task can't starve I/O or timers. When work remains, the reactor is still polled with a zero timeout.

**Shutdown.** Tasks reference the runtime (`Arc<Shared>`), and the runtime references tasks through the run queue, timer heap and stored wakers. `Drop for Runtime` takes each collection out and drops it with no lock held, because dropping a task's future can deregister sockets.

## Known limitations (v0.1)

- One thread; no work stealing yet.
- `connect` resolves hostnames with the blocking system resolver.
- A panic inside a task unwinds through `block_on`.
- Timers are a binary heap; cancelled sleeps stay in the heap until their deadline.

## Open questions

- Multi-threaded design: one reactor thread vs. a reactor per worker.
- Task allocation: single allocation (header + future + output) vs. the current separate boxes.
- Timer structure: hierarchical timing wheel if profiling shows heap churn.
- Panic isolation: `catch_unwind` per task and surface it through `JoinHandle`.
