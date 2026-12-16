# weft

An async runtime for Rust written without tokio, async-std or any async crates (just `std` and `libc`), with an HTTP server built on top of it. The long-term goal is a production-style reverse proxy running on its own runtime.

## What works today (v0.1)

**`weft-runtime`**
- Single-threaded executor: `block_on`, `spawn`, `JoinHandle`, `yield_now`
- `Send + Sync` wakers: tasks can be woken from any thread (eventfd kicks a parked `epoll_wait`)
- Edge-triggered **epoll reactor** with per-source readiness ticks, so an edge that arrives between a `WouldBlock` and clearing readiness is never lost
- Timers: `sleep` / `sleep_until` on a min-heap that drives the `epoll_wait` timeout
- Non-blocking `TcpListener` / `TcpStream`, including a truly non-blocking `connect` (`EINPROGRESS` + `SO_ERROR`)
- Runtime shutdown breaks the task ↔ runtime reference cycle, so dropping a runtime with pending tasks doesn't leak

**`weft-http`**
- HTTP/1.1 server with keep-alive, pipelining (answered in order), HEAD, and HTTP/1.0 compatibility
- Async handlers (`Fn(Request) -> impl Future<Output = Response>`)
- Hardened parsing: header/body size limits (431/413), conflicting `Content-Length` rejected (smuggling), unknown versions (505), chunked request bodies (501, not yet supported)

```sh
cargo run --release -p weft-http --example hello_server
curl -i localhost:8080/
curl -i -d 'some data' localhost:8080/echo
curl -i 'localhost:8080/delay?ms=250'     # non-blocking: other clients keep being served
```

## Tests

```sh
cargo test --workspace --release
```

- 100k spawned tasks, cross-thread wakeups, timer ordering, 1000 overlapping sleeps
- TCP echo with 200 concurrent clients, a 16 MiB transfer that forces repeated `WouldBlock`/backpressure, EOF handling
- HTTP: 500 keep-alive requests on one connection, 50 pipelined requests, byte-at-a-time requests, `Connection: close`, malformed input, 100 concurrent slow handlers finishing in ~200 ms

## Roadmap

| # | Milestone | Status |
|---|-----------|--------|
| 0 | Workspace, CI, license | ✅ |
| 1 | Single-threaded executor, `Waker`, `JoinHandle` | ✅ |
| 2 | epoll reactor, non-blocking TCP, timers | ✅ |
| 3 | Multi-threaded work-stealing scheduler (Chase-Lev deque), per-worker reactors or a shared driver | ⬜ |
| 4 | Sync primitives (mutex, semaphore, oneshot, mpsc) + loom tests, Miri runs | ⬜ |
| 5 | HTTP/1.1 completeness: chunked bodies, streaming responses, idle/header timeouts, `Expect: 100-continue` | 🟡 basic server done |
| 6 | Load generator + benchmark harness vs tokio/hyper (req/s, p50/p99 at 1k/10k connections) | ⬜ |
| 7 | HTTP/2 framing and connection state machine (RFC 9113) | ⬜ |
| 8 | HPACK encoder/decoder + RFC 7541 test vectors | ⬜ |
| 9 | Stream multiplexing, flow control, h2 interop tests (Python `h2`/`httpx`) | ⬜ |
| 10 | Reverse proxy: routing, upstream connection pooling, load balancing, health checks | ⬜ |
| 11 | Proxy resilience: retries, timeouts, rate limiting, config hot-reload, graceful shutdown | ⬜ |
| 12 | Live metrics dashboard (local web UI), profiling and optimisation passes | ⬜ |

## Layout

```
crates/
  weft-runtime/   executor, task, reactor, time, net  (scheduler, sync: planned)
  weft-http/      http1 (working), http2 (planned), examples/hello_server.rs
  weft-bench/     load generator and baseline comparison (planned)
interop/          Python interop tests (httpx, h2)
docs/             design notes
```

Linux only (epoll + eventfd).

## License

MIT, see [LICENSE](LICENSE).
