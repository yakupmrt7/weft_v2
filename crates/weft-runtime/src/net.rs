//! Non-blocking TCP: [`TcpListener`] and [`TcpStream`].
//!
//! Both wrap the `std::net` types in non-blocking mode and register their fd
//! with the reactor. Each operation follows the same pattern: wait until the
//! source is marked ready, try the syscall, and on `WouldBlock` clear the
//! readiness (if no newer event arrived) and wait again.

use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::sync::Arc;

use crate::executor::{self, Shared};
use crate::reactor::{Interest, IoSource};

/// Converts a std socket address into a C `sockaddr_storage` plus its length.
fn sockaddr_from(addr: SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: an all-zero sockaddr_storage is a valid (unspecified) address.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let len = match addr {
        SocketAddr::V4(a) => {
            let sin = libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: a.port().to_be(),
                sin_addr: libc::in_addr {
                    s_addr: u32::from_ne_bytes(a.ip().octets()),
                },
                sin_zero: [0; 8],
            };
            // SAFETY: sockaddr_storage is large and aligned enough for sockaddr_in.
            unsafe { std::ptr::write((&mut storage as *mut libc::sockaddr_storage).cast(), sin) };
            std::mem::size_of::<libc::sockaddr_in>()
        }
        SocketAddr::V6(a) => {
            let sin6 = libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: a.port().to_be(),
                sin6_flowinfo: a.flowinfo(),
                sin6_addr: libc::in6_addr {
                    s6_addr: a.ip().octets(),
                },
                sin6_scope_id: a.scope_id(),
            };
            // SAFETY: sockaddr_storage is large and aligned enough for sockaddr_in6.
            unsafe { std::ptr::write((&mut storage as *mut libc::sockaddr_storage).cast(), sin6) };
            std::mem::size_of::<libc::sockaddr_in6>()
        }
    };
    (storage, len as libc::socklen_t)
}

/// A file descriptor registered with the current runtime's reactor.
#[derive(Debug)]
struct Registration {
    token: u64,
    fd: i32,
    source: Arc<IoSource>,
    shared: Arc<Shared>,
}

impl Registration {
    fn new(fd: i32, optimistic: bool) -> io::Result<Self> {
        executor::with_current(|shared| {
            let (token, source) = shared.reactor.register(fd, optimistic)?;
            Ok(Registration {
                token,
                fd,
                source,
                shared: Arc::clone(shared),
            })
        })
    }

    /// Runs `op` until it stops returning `WouldBlock`.
    async fn io<R>(
        &self,
        interest: Interest,
        mut op: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        loop {
            let tick = poll_fn(|cx| self.source.poll_ready(interest, cx)).await;
            match op() {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.source.clear_ready(interest, tick);
                }
                res => return res,
            }
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        // Runs before the owning std socket is dropped (field order), so the
        // fd is still open here.
        self.shared.reactor.deregister(self.token, self.fd);
    }
}

/// An async TCP listener.
#[derive(Debug)]
pub struct TcpListener {
    // Field order matters: `io` must drop (deregister) before `inner` closes the fd.
    io: Registration,
    inner: std::net::TcpListener,
}

impl TcpListener {
    /// Binds to `addr` and registers the socket with the current runtime.
    ///
    /// # Panics
    ///
    /// Panics if called outside a weft runtime.
    pub fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        Self::from_std(std::net::TcpListener::bind(addr)?)
    }

    /// Wraps an existing std listener, switching it to non-blocking mode.
    pub fn from_std(inner: std::net::TcpListener) -> io::Result<Self> {
        inner.set_nonblocking(true)?;
        let io = Registration::new(inner.as_raw_fd(), true)?;
        Ok(TcpListener { io, inner })
    }

    /// Accepts a new connection.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, addr) = self.io.io(Interest::Read, || self.inner.accept()).await?;
        Ok((TcpStream::from_std(stream)?, addr))
    }

    /// The address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

/// An async TCP stream.
#[derive(Debug)]
pub struct TcpStream {
    // Field order matters: `io` must drop (deregister) before `inner` closes the fd.
    io: Registration,
    inner: std::net::TcpStream,
}

impl TcpStream {
    /// Connects to `addr` without blocking the runtime thread.
    ///
    /// Tries each resolved address in turn. Name resolution itself still uses
    /// the blocking system resolver, so prefer literal IP addresses.
    pub async fn connect<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        let mut last_err = None;
        for a in addr.to_socket_addrs()? {
            match Self::connect_addr(a).await {
                Ok(s) => return Ok(s),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "address resolved to nothing")
        }))
    }

    async fn connect_addr(addr: SocketAddr) -> io::Result<Self> {
        let domain = if addr.is_ipv4() {
            libc::AF_INET
        } else {
            libc::AF_INET6
        };
        // SAFETY: plain syscall; the result is checked below.
        let fd = unsafe {
            libc::socket(
                domain,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                0,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a freshly created socket that nobody else owns.
        let inner = unsafe { <std::net::TcpStream as std::os::fd::FromRawFd>::from_raw_fd(fd) };

        let (storage, len) = sockaddr_from(addr);
        // SAFETY: `storage` holds a valid sockaddr of `len` bytes for `domain`.
        let ret =
            unsafe { libc::connect(fd, (&storage as *const libc::sockaddr_storage).cast(), len) };
        let in_progress = if ret == 0 {
            false
        } else {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EINPROGRESS) {
                return Err(err);
            }
            true
        };

        inner.set_nodelay(true)?;
        let io = Registration::new(fd, !in_progress)?;
        if in_progress {
            // The socket becomes writable once the handshake finishes (or fails).
            poll_fn(|cx| io.source.poll_ready(Interest::Write, cx)).await;
            if let Some(err) = inner.take_error()? {
                return Err(err);
            }
        }
        Ok(TcpStream { io, inner })
    }

    /// Wraps an existing std stream, switching it to non-blocking mode.
    pub fn from_std(inner: std::net::TcpStream) -> io::Result<Self> {
        inner.set_nonblocking(true)?;
        inner.set_nodelay(true)?;
        let io = Registration::new(inner.as_raw_fd(), true)?;
        Ok(TcpStream { io, inner })
    }

    /// Reads into `buf`, returning the number of bytes read (0 means EOF).
    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io.io(Interest::Read, || (&self.inner).read(buf)).await
    }

    /// Writes some of `buf`, returning how many bytes were written.
    pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .io(Interest::Write, || (&self.inner).write(buf))
            .await
    }

    /// Writes all of `buf`.
    pub async fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.write(buf).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            buf = &buf[n..];
        }
        Ok(())
    }

    /// Shuts down the read, write or both halves of the connection.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.inner.shutdown(how)
    }

    /// The remote address of this connection.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// The local address of this connection.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}
