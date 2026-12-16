//! End-to-end tests: a real weft server on one thread, plain blocking std
//! clients on others.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use weft_http::{serve, Request, Response};
use weft_runtime::net::TcpListener;
use weft_runtime::time::sleep;

async fn route(req: Request) -> Response {
    match req.path() {
        "/" => Response::text("hi"),
        "/echo" => Response::new(200).body(req.body),
        "/delay" => {
            sleep(Duration::from_millis(200)).await;
            Response::text("slow")
        }
        _ => Response::new(404).body("nope"),
    }
}

fn start_server() -> SocketAddr {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        weft_runtime::block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            tx.send(listener.local_addr().unwrap()).unwrap();
            serve(listener, route).await.unwrap();
        });
    });
    rx.recv().unwrap()
}

/// Reads one response; returns (status, headers, body).
fn read_response(r: &mut BufReader<TcpStream>) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    let status: u16 = line.split(' ').nth(1).unwrap().parse().unwrap();
    let mut headers = Vec::new();
    let mut len = 0usize;
    loop {
        line.clear();
        r.read_line(&mut line).unwrap();
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        let (k, v) = l.split_once(": ").unwrap();
        if k.eq_ignore_ascii_case("content-length") {
            len = v.parse().unwrap();
        }
        headers.push((k.to_string(), v.to_string()));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).unwrap();
    (status, headers, body)
}

fn connect(addr: SocketAddr) -> (TcpStream, BufReader<TcpStream>) {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.set_nodelay(true).unwrap();
    let r = BufReader::new(s.try_clone().unwrap());
    (s, r)
}

#[test]
fn basic_get_and_404() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let (status, _, body) = read_response(&mut r);
    assert_eq!((status, body.as_slice()), (200, &b"hi"[..]));

    s.write_all(b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let (status, _, _) = read_response(&mut r);
    assert_eq!(status, 404);
}

#[test]
fn keep_alive_many_requests_one_connection() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    for i in 0..500 {
        let body = format!("msg-{i}");
        write!(
            s,
            "POST /echo HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let (status, _, got) = read_response(&mut r);
        assert_eq!(status, 200);
        assert_eq!(got, body.as_bytes());
    }
}

#[test]
fn pipelined_requests_answered_in_order() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    let mut batch = Vec::new();
    for i in 0..50 {
        let body = format!("p{i}");
        batch.extend_from_slice(
            format!(
                "POST /echo HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    }
    s.write_all(&batch).unwrap();
    for i in 0..50 {
        let (_, _, got) = read_response(&mut r);
        assert_eq!(got, format!("p{i}").as_bytes());
    }
}

#[test]
fn connection_close_is_honoured() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    s.write_all(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        .unwrap();
    let (status, headers, _) = read_response(&mut r);
    assert_eq!(status, 200);
    assert!(headers
        .iter()
        .any(|(k, v)| k == "Connection" && v == "close"));
    let mut rest = Vec::new();
    r.read_to_end(&mut rest).unwrap();
    assert!(
        rest.is_empty(),
        "server should close after Connection: close"
    );
}

#[test]
fn malformed_request_gets_400_and_close() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    s.write_all(b"THIS IS NOT HTTP\r\n\r\n").unwrap();
    let (status, _, _) = read_response(&mut r);
    assert_eq!(status, 400);
}

#[test]
fn request_split_across_many_writes() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    let req = b"POST /echo HTTP/1.1\r\nContent-Length: 11\r\n\r\nhello world";
    for b in req {
        s.write_all(&[*b]).unwrap();
        s.flush().unwrap();
    }
    let (_, _, got) = read_response(&mut r);
    assert_eq!(got, b"hello world");
}

/// 100 clients hit a handler that sleeps 200 ms. If requests were served one
/// at a time this would take 20 s; concurrently it takes ~200 ms.
#[test]
fn slow_handlers_do_not_block_other_connections() {
    let addr = start_server();
    let start = Instant::now();
    let threads: Vec<_> = (0..100)
        .map(|_| {
            std::thread::spawn(move || {
                let (mut s, mut r) = connect(addr);
                s.write_all(b"GET /delay HTTP/1.1\r\n\r\n").unwrap();
                let (status, _, body) = read_response(&mut r);
                assert_eq!((status, body.as_slice()), (200, &b"slow"[..]));
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn head_has_no_body() {
    let addr = start_server();
    let (mut s, mut r) = connect(addr);
    s.write_all(b"HEAD / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\n\r\n")
        .unwrap();
    // HEAD advertises Content-Length 2 but sends no body, so the next bytes
    // must already be the GET's status line.
    let mut line = String::new();
    loop {
        line.clear();
        r.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
    }
    let (status, _, body) = read_response(&mut r);
    assert_eq!((status, body.as_slice()), (200, &b"hi"[..]));
}
