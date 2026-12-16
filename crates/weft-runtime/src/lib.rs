//! # weft-runtime
//!
//! An async runtime written from scratch on top of `std` and `libc`.
//!
//! v0.1 is single-threaded: one thread drives every task, the epoll reactor
//! and the timer heap. Wakers are `Send + Sync`, so tasks can be woken from
//! other threads.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! let answer = weft_runtime::block_on(async {
//!     let handle = weft_runtime::spawn(async {
//!         weft_runtime::time::sleep(Duration::from_millis(10)).await;
//!         40
//!     });
//!     handle.await + 2
//! });
//! assert_eq!(answer, 42);
//! ```
//!
//! Modules:
//!
//! - [`executor`] — [`Runtime`], [`block_on`], [`spawn`], [`yield_now`]
//! - [`task`] — the [`JoinHandle`] type
//! - [`reactor`] — the epoll readiness driver
//! - [`time`] — [`time::sleep`] and [`time::sleep_until`]
//! - [`net`] — [`net::TcpListener`] and [`net::TcpStream`]
//! - [`scheduler`] and [`sync`] — planned (multi-threaded scheduler, sync primitives)

#[cfg(not(target_os = "linux"))]
compile_error!("weft-runtime currently supports Linux only (it uses epoll and eventfd)");

pub mod executor;
pub mod net;
pub mod reactor;
pub mod scheduler;
pub mod sync;
pub mod task;
pub mod time;

pub use executor::{block_on, spawn, yield_now, Runtime};
pub use task::JoinHandle;
