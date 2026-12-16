//! TCP tests driven by the reactor.

use std::time::Duration;

use weft_runtime::net::{TcpListener, TcpStream};
use weft_runtime::time::sleep;
use weft_runtime::{block_on, spawn};

async fn echo_server(listener: TcpListener) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                stream.write_all(&buf[..n]).await.unwrap();
            }
        });
    }
}

async fn read_exact(stream: &TcpStream, mut buf: &mut [u8]) {
    while !buf.is_empty() {
        let n = stream.read(buf).await.unwrap();
        assert!(n > 0, "unexpected EOF");
        buf = &mut buf[n..];
    }
}

#[test]
fn echo_roundtrip() {
    block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        spawn(echo_server(listener));

        let client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"hello weft").await.unwrap();
        let mut buf = [0u8; 10];
        read_exact(&client, &mut buf).await;
        assert_eq!(&buf, b"hello weft");
    });
}

#[test]
fn many_concurrent_connections() {
    const CLIENTS: usize = 200;
    block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        spawn(echo_server(listener));

        let hs: Vec<_> = (0..CLIENTS)
            .map(|i| {
                spawn(async move {
                    let c = TcpStream::connect(addr).await.unwrap();
                    let msg = format!("client-{i:04}");
                    for _ in 0..20 {
                        c.write_all(msg.as_bytes()).await.unwrap();
                        let mut buf = vec![0u8; msg.len()];
                        read_exact(&c, &mut buf).await;
                        assert_eq!(buf, msg.as_bytes());
                    }
                })
            })
            .collect();
        for h in hs {
            h.await;
        }
    });
}

/// A payload far larger than the socket buffers forces both sides through
/// WouldBlock and the edge-triggered readiness path many times.
#[test]
fn large_transfer_exercises_backpressure() {
    const SIZE: usize = 16 * 1024 * 1024;
    block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        spawn(echo_server(listener));

        let client = std::sync::Arc::new(TcpStream::connect(addr).await.unwrap());
        let payload: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
        let expected = payload.clone();

        let writer = {
            let c = std::sync::Arc::clone(&client);
            spawn(async move { c.write_all(&payload).await.unwrap() })
        };
        let mut got = vec![0u8; SIZE];
        read_exact(&client, &mut got).await;
        writer.await;
        assert!(got == expected, "payload corrupted");
    });
}

#[test]
fn read_returns_zero_on_peer_close() {
    block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            sleep(Duration::from_millis(20)).await;
            drop(s);
        });
        let c = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        assert_eq!(c.read(&mut buf).await.unwrap(), 0);
    });
}
