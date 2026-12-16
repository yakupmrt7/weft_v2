//! epoll-based I/O readiness driver.
//!
//! Every registered file descriptor gets an [`IoSource`] that tracks read and
//! write readiness. Registration is edge-triggered (`EPOLLET`), so readiness is
//! only cleared when an operation actually returns `WouldBlock`.
//!
//! To avoid losing an edge that arrives between "the syscall returned
//! WouldBlock" and "we clear the readiness flag", every readiness event bumps a
//! `tick`. Callers remember the tick they observed before the syscall and
//! [`IoSource::clear_ready`] only clears the flag if no newer event arrived.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

/// Token reserved for the eventfd used to wake a blocked `epoll_wait`.
const WAKE_TOKEN: u64 = u64::MAX;
const MAX_EVENTS: usize = 1024;

/// Which kind of readiness an operation waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interest {
    /// The fd can be read (or accepted from) without blocking.
    Read,
    /// The fd can be written without blocking.
    Write,
}

#[derive(Debug, Default)]
struct IoState {
    tick: u64,
    readable: bool,
    writable: bool,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

/// Readiness state for one registered file descriptor.
#[derive(Debug)]
pub struct IoSource {
    state: Mutex<IoState>,
}

impl IoSource {
    fn new(optimistic: bool) -> Self {
        // Optimistic sources try the first operation immediately and clear
        // readiness only once the kernel says WouldBlock. Non-optimistic ones
        // wait for the first edge; EPOLL_CTL_ADD reports any readiness that
        // already exists, so no edge is missed either way.
        IoSource {
            state: Mutex::new(IoState {
                readable: optimistic,
                writable: optimistic,
                ..IoState::default()
            }),
        }
    }

    /// Returns `Ready(tick)` if the source is ready for `interest`, otherwise
    /// stores the waker and returns `Pending`.
    pub fn poll_ready(&self, interest: Interest, cx: &mut Context<'_>) -> Poll<u64> {
        let mut st = self.state.lock().unwrap();
        let (ready, slot) = match interest {
            Interest::Read => (st.readable, &mut st.read_waker),
            Interest::Write => (st.writable, &mut st.write_waker),
        };
        if ready {
            return Poll::Ready(st.tick);
        }
        match slot {
            Some(w) if w.will_wake(cx.waker()) => {}
            _ => *slot = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    /// Clears readiness for `interest`, unless an event newer than `tick`
    /// arrived in the meantime.
    pub fn clear_ready(&self, interest: Interest, tick: u64) {
        let mut st = self.state.lock().unwrap();
        if st.tick != tick {
            return;
        }
        match interest {
            Interest::Read => st.readable = false,
            Interest::Write => st.writable = false,
        }
    }

    fn set_ready(&self, readable: bool, writable: bool) {
        let mut wakers: [Option<Waker>; 2] = [None, None];
        {
            let mut st = self.state.lock().unwrap();
            st.tick = st.tick.wrapping_add(1);
            if readable {
                st.readable = true;
                wakers[0] = st.read_waker.take();
            }
            if writable {
                st.writable = true;
                wakers[1] = st.write_waker.take();
            }
        }
        // Wake outside the lock so a woken task never contends with us.
        for w in wakers.into_iter().flatten() {
            w.wake();
        }
    }
}

/// The epoll instance plus the table of registered sources.
#[derive(Debug)]
pub struct Reactor {
    epoll: OwnedFd,
    wake_fd: OwnedFd,
    sources: Mutex<HashMap<u64, Arc<IoSource>>>,
    next_token: AtomicU64,
}

fn cvt(ret: libc::c_int) -> io::Result<libc::c_int> {
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret)
    }
}

impl Reactor {
    /// Creates the epoll instance and the eventfd used for cross-thread wakeups.
    pub fn new() -> io::Result<Self> {
        // SAFETY: plain syscall with a valid flag; the result is checked by `cvt`.
        let epfd = cvt(unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) })?;
        // SAFETY: `epfd` was just returned by the kernel and is owned by nobody else.
        let epoll = unsafe { OwnedFd::from_raw_fd(epfd) };

        // SAFETY: plain syscall with valid flags; the result is checked by `cvt`.
        let efd = cvt(unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) })?;
        // SAFETY: `efd` was just returned by the kernel and is owned by nobody else.
        let wake_fd = unsafe { OwnedFd::from_raw_fd(efd) };

        let mut ev = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: WAKE_TOKEN,
        };
        // SAFETY: both fds are valid and `ev` lives for the duration of the call.
        cvt(unsafe {
            libc::epoll_ctl(
                epoll.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                wake_fd.as_raw_fd(),
                &mut ev,
            )
        })?;

        Ok(Reactor {
            epoll,
            wake_fd,
            sources: Mutex::new(HashMap::new()),
            next_token: AtomicU64::new(0),
        })
    }

    /// Registers `fd` for edge-triggered read and write readiness.
    ///
    /// With `optimistic` the source starts out marked ready (saves a wakeup
    /// for sockets that are usually ready); otherwise it waits for the first
    /// event, which is what an in-progress `connect` needs.
    pub fn register(&self, fd: RawFd, optimistic: bool) -> io::Result<(u64, Arc<IoSource>)> {
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let source = Arc::new(IoSource::new(optimistic));
        self.sources
            .lock()
            .unwrap()
            .insert(token, Arc::clone(&source));

        let mut ev = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLOUT | libc::EPOLLRDHUP | libc::EPOLLET) as u32,
            u64: token,
        };
        // SAFETY: the caller guarantees `fd` is open; `ev` outlives the call.
        let res = cvt(unsafe {
            libc::epoll_ctl(self.epoll.as_raw_fd(), libc::EPOLL_CTL_ADD, fd, &mut ev)
        });
        if let Err(e) = res {
            self.sources.lock().unwrap().remove(&token);
            return Err(e);
        }
        Ok((token, source))
    }

    /// Removes `fd` from the epoll set and forgets its source.
    pub fn deregister(&self, token: u64, fd: RawFd) {
        // SAFETY: `fd` is still open (deregister runs before the fd is closed).
        // A null event pointer is allowed for EPOLL_CTL_DEL since Linux 2.6.9.
        unsafe {
            libc::epoll_ctl(
                self.epoll.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                fd,
                std::ptr::null_mut(),
            );
        }
        self.sources.lock().unwrap().remove(&token);
    }

    /// Removes and returns every registered source (used on runtime shutdown).
    pub(crate) fn take_sources(&self) -> HashMap<u64, Arc<IoSource>> {
        std::mem::take(&mut *self.sources.lock().unwrap())
    }

    /// Wakes a thread blocked in [`Reactor::wait`].
    pub fn notify(&self) {
        let one: u64 = 1;
        // SAFETY: writes 8 bytes from a valid u64 to an open eventfd. A full
        // counter (EAGAIN) still leaves the fd readable, which is all we need.
        unsafe {
            libc::write(
                self.wake_fd.as_raw_fd(),
                (&one as *const u64).cast(),
                std::mem::size_of::<u64>(),
            );
        }
    }

    /// Blocks until at least one event arrives or `timeout` elapses, then
    /// dispatches readiness to the registered sources.
    pub fn wait(&self, timeout: Option<Duration>) -> io::Result<()> {
        let timeout_ms: libc::c_int = match timeout {
            None => -1,
            // Round up so we never wake before a timer is actually due.
            Some(d) => d
                .as_nanos()
                .div_ceil(1_000_000)
                .min(libc::c_int::MAX as u128) as libc::c_int,
        };

        let mut events: Vec<libc::epoll_event> = Vec::with_capacity(MAX_EVENTS);
        // SAFETY: the buffer has capacity for MAX_EVENTS entries and the kernel
        // writes at most that many.
        let n = unsafe {
            libc::epoll_wait(
                self.epoll.as_raw_fd(),
                events.as_mut_ptr(),
                MAX_EVENTS as libc::c_int,
                timeout_ms,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(());
            }
            return Err(err);
        }
        // SAFETY: the kernel initialised exactly `n` entries.
        unsafe { events.set_len(n as usize) };

        for ev in &events {
            let token = ev.u64;
            let flags = ev.events as libc::c_int;
            if token == WAKE_TOKEN {
                self.drain_wake_fd();
                continue;
            }
            let source = self.sources.lock().unwrap().get(&token).cloned();
            if let Some(source) = source {
                let err_or_hup = flags & (libc::EPOLLERR | libc::EPOLLHUP) != 0;
                let readable = err_or_hup || flags & (libc::EPOLLIN | libc::EPOLLRDHUP) != 0;
                let writable = err_or_hup || flags & libc::EPOLLOUT != 0;
                source.set_ready(readable, writable);
            }
        }
        Ok(())
    }

    fn drain_wake_fd(&self) {
        let mut buf: u64 = 0;
        // SAFETY: reads at most 8 bytes into a valid u64 from an open eventfd.
        unsafe {
            libc::read(
                self.wake_fd.as_raw_fd(),
                (&mut buf as *mut u64).cast(),
                std::mem::size_of::<u64>(),
            );
        }
    }
}
