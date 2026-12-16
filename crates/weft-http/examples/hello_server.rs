//! A small demo server.
//!
//! ```sh
//! cargo run --release -p weft-http --example hello_server
//! curl -i localhost:8080/
//! curl -i -d 'some data' localhost:8080/echo
//! curl -i 'localhost:8080/delay?ms=250'
//! ```

use std::time::Duration;

use weft_http::{serve, Request, Response};
use weft_runtime::net::TcpListener;
use weft_runtime::time::sleep;

async fn route(req: Request) -> Response {
    match (req.method.as_str(), req.path()) {
        ("GET" | "HEAD", "/") => Response::text("Hello from weft!\n"),
        ("POST", "/echo") => Response::new(200)
            .header("Content-Type", "application/octet-stream")
            .body(req.body),
        ("GET", "/delay") => {
            let ms = req
                .query_param("ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(100u64)
                .min(10_000);
            // Non-blocking: other connections keep being served meanwhile.
            sleep(Duration::from_millis(ms)).await;
            Response::text(format!("waited {ms} ms\n"))
        }
        (_, "/" | "/echo" | "/delay") => Response::new(405).body("Method Not Allowed\n"),
        _ => Response::new(404).body("Not Found\n"),
    }
}

fn main() -> std::io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());
    weft_runtime::block_on(async move {
        let listener = TcpListener::bind(&addr)?;
        println!("weft listening on http://{}", listener.local_addr()?);
        serve(listener, route).await
    })
}
