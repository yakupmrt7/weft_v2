//! # weft-http
//!
//! HTTP server built on [`weft_runtime`].
//!
//! - [`http1`] — working HTTP/1.1 server with keep-alive and pipelining
//! - [`http2`] — planned (framing, HPACK, streams, flow control)

pub mod http1;
pub mod http2;

pub use http1::{serve, Request, Response};
