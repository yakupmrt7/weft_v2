//! HTTP/1.1 server: request parsing, keep-alive and pipelining.
//!
//! v0.1 scope:
//!
//! - request line + headers, `Content-Length` bodies
//! - persistent connections (HTTP/1.1 default, HTTP/1.0 with `keep-alive`)
//! - pipelined requests, answered in order
//! - limits on header size and body size, with proper 4xx answers
//!
//! Not yet: chunked request bodies (answered with 501), `Expect: 100-continue`,
//! streaming responses, idle timeouts.

use std::fmt::Write as _;
use std::future::Future;
use std::io;
use std::sync::Arc;

use weft_runtime::net::{TcpListener, TcpStream};
use weft_runtime::spawn;

/// Maximum size of the request line plus headers.
pub const MAX_HEAD: usize = 64 * 1024;
/// Maximum accepted request body.
pub const MAX_BODY: usize = 8 * 1024 * 1024;
const MAX_HEADERS: usize = 100;

/// HTTP protocol version of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    /// HTTP/1.0
    Http10,
    /// HTTP/1.1
    Http11,
}

/// A parsed HTTP request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Method, e.g. `GET`.
    pub method: String,
    /// Request target as sent, including any query string.
    pub target: String,
    /// Protocol version.
    pub version: Version,
    /// Headers in the order received. Names keep their original case.
    pub headers: Vec<(String, String)>,
    /// Request body (empty when there is none).
    pub body: Vec<u8>,
}

impl Request {
    /// First header value with this name, compared case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// The path part of the target (everything before `?`).
    pub fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or("")
    }

    /// The query string (everything after `?`), if present.
    pub fn query(&self) -> Option<&str> {
        self.target.split_once('?').map(|(_, q)| q)
    }

    /// Value of a `key=value` pair in the query string.
    pub fn query_param(&self, key: &str) -> Option<&str> {
        self.query()?
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v)
    }

    fn wants_keep_alive(&self) -> bool {
        let conn = self.header("connection").map(str::to_ascii_lowercase);
        match self.version {
            Version::Http11 => conn.as_deref() != Some("close"),
            Version::Http10 => conn.as_deref() == Some("keep-alive"),
        }
    }
}

/// An HTTP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// Status code.
    pub status: u16,
    /// Extra headers. `Content-Length`, `Connection` and `Server` are added
    /// automatically.
    pub headers: Vec<(String, String)>,
    /// Response body.
    pub body: Vec<u8>,
}

impl Response {
    /// A response with the given status and an empty body.
    pub fn new(status: u16) -> Self {
        Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// `200 OK` with a `text/plain` body.
    pub fn text(body: impl Into<String>) -> Self {
        Response::new(200)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(body.into().into_bytes())
    }

    /// Adds a header.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sets the body.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// Sets the status code.
    pub fn status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }

    fn encode(&self, keep_alive: bool, head_only: bool, out: &mut Vec<u8>) {
        let mut head = String::with_capacity(128);
        let _ = write!(
            head,
            "HTTP/1.1 {} {}\r\n",
            self.status,
            reason_phrase(self.status)
        );
        for (k, v) in &self.headers {
            let _ = write!(head, "{k}: {v}\r\n");
        }
        let _ = write!(
            head,
            "Content-Length: {}\r\nConnection: {}\r\nServer: weft/0.1\r\n\r\n",
            self.body.len(),
            if keep_alive { "keep-alive" } else { "close" }
        );
        out.extend_from_slice(head.as_bytes());
        if !head_only {
            out.extend_from_slice(&self.body);
        }
    }
}

/// Standard reason phrase for common status codes.
pub fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        301 => "Moved Permanently",
        304 => "Not Modified",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        411 => "Length Required",
        413 => "Content Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "",
    }
}

/// Why a request could not be parsed. Each maps to the status the server
/// answers with before closing the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    /// Malformed request line or header (400).
    BadRequest,
    /// Head larger than [`MAX_HEAD`] or too many headers (431).
    HeadTooLarge,
    /// Body larger than [`MAX_BODY`] (413).
    BodyTooLarge,
    /// Unsupported feature such as chunked request bodies (501).
    NotImplemented,
    /// Unknown HTTP version (505).
    BadVersion,
}

impl ParseError {
    /// The status code sent for this error.
    pub fn status(self) -> u16 {
        match self {
            ParseError::BadRequest => 400,
            ParseError::HeadTooLarge => 431,
            ParseError::BodyTooLarge => 413,
            ParseError::NotImplemented => 501,
            ParseError::BadVersion => 505,
        }
    }
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// Tries to parse one complete request from the front of `buf`.
///
/// Returns `Ok(None)` if more bytes are needed, or the request and the number
/// of bytes it consumed.
pub fn parse_request(buf: &[u8]) -> Result<Option<(Request, usize)>, ParseError> {
    let Some(head_end) = find_head_end(buf) else {
        return if buf.len() > MAX_HEAD {
            Err(ParseError::HeadTooLarge)
        } else {
            Ok(None)
        };
    };
    if head_end > MAX_HEAD {
        return Err(ParseError::HeadTooLarge);
    }
    let head = std::str::from_utf8(&buf[..head_end]).map_err(|_| ParseError::BadRequest)?;
    let mut lines = head.split("\r\n");

    let request_line = lines.next().ok_or(ParseError::BadRequest)?;
    let mut parts = request_line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ParseError::BadRequest);
    };
    if method.is_empty() || !method.bytes().all(is_token_char) || target.is_empty() {
        return Err(ParseError::BadRequest);
    }
    let version = match version {
        "HTTP/1.1" => Version::Http11,
        "HTTP/1.0" => Version::Http10,
        v if v.starts_with("HTTP/") => return Err(ParseError::BadVersion),
        _ => return Err(ParseError::BadRequest),
    };

    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if headers.len() >= MAX_HEADERS {
            return Err(ParseError::HeadTooLarge);
        }
        let (name, value) = line.split_once(':').ok_or(ParseError::BadRequest)?;
        // RFC 9112 §5.1: no whitespace between the field name and the colon.
        if name.is_empty() || !name.bytes().all(is_token_char) {
            return Err(ParseError::BadRequest);
        }
        headers.push((name.to_string(), value.trim().to_string()));
    }

    let mut req = Request {
        method: method.to_string(),
        target: target.to_string(),
        version,
        headers,
        body: Vec::new(),
    };

    if req.header("transfer-encoding").is_some() {
        return Err(ParseError::NotImplemented);
    }
    let body_len = match content_length(&req)? {
        Some(n) if n > MAX_BODY => return Err(ParseError::BodyTooLarge),
        Some(n) => n,
        None => 0,
    };

    let body_start = head_end + 4;
    if buf.len() < body_start + body_len {
        return Ok(None);
    }
    req.body = buf[body_start..body_start + body_len].to_vec();
    Ok(Some((req, body_start + body_len)))
}

/// Parses `Content-Length`, rejecting duplicates that disagree (a request
/// smuggling vector, RFC 9112 §6.3).
fn content_length(req: &Request) -> Result<Option<usize>, ParseError> {
    let mut found: Option<usize> = None;
    for (k, v) in &req.headers {
        if !k.eq_ignore_ascii_case("content-length") {
            continue;
        }
        if v.is_empty() || !v.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ParseError::BadRequest);
        }
        let n: usize = v.parse().map_err(|_| ParseError::BodyTooLarge)?;
        match found {
            Some(prev) if prev != n => return Err(ParseError::BadRequest),
            _ => found = Some(n),
        }
    }
    Ok(found)
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Accepts connections forever, handling each on its own task.
///
/// `handler` is called once per request and its response is written back in
/// request order, so pipelined requests are answered correctly.
pub async fn serve<H, Fut>(listener: TcpListener, handler: H) -> io::Result<()>
where
    H: Fn(Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let handler = Arc::new(handler);
    loop {
        let (stream, _peer) = listener.accept().await?;
        let handler = Arc::clone(&handler);
        spawn(async move {
            // A failed connection only affects that client.
            let _ = handle_connection(stream, handler).await;
        });
    }
}

/// Serves requests on one connection until the client closes it, asks for
/// `Connection: close`, or sends something unparseable.
pub async fn handle_connection<H, Fut>(stream: TcpStream, handler: Arc<H>) -> io::Result<()>
where
    H: Fn(Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let mut buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut chunk = vec![0u8; 16 * 1024];

    loop {
        // Answer every complete request already buffered (pipelining), then
        // flush them in one write.
        loop {
            match parse_request(&buf) {
                Ok(Some((req, used))) => {
                    buf.drain(..used);
                    let keep_alive = req.wants_keep_alive();
                    let head_only = req.method == "HEAD";
                    let resp = handler(req).await;
                    resp.encode(keep_alive, head_only, &mut out);
                    if !keep_alive {
                        stream.write_all(&out).await?;
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    let resp = Response::new(e.status()).body(reason_phrase(e.status()));
                    resp.encode(false, false, &mut out);
                    stream.write_all(&out).await?;
                    return Ok(());
                }
            }
        }
        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }

        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(()); // client closed
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_simple_get() {
        let raw = b"GET /hello?x=1 HTTP/1.1\r\nHost: a\r\nX-Test:  v \r\n\r\n";
        let (req, used) = parse_request(raw).unwrap().unwrap();
        assert_eq!(used, raw.len());
        assert_eq!(req.method, "GET");
        assert_eq!(req.path(), "/hello");
        assert_eq!(req.query_param("x"), Some("1"));
        assert_eq!(req.header("x-test"), Some("v"));
        assert_eq!(req.version, Version::Http11);
    }

    #[test]
    fn incomplete_head_needs_more() {
        assert_eq!(parse_request(b"GET / HTTP/1.1\r\nHost: a\r\n"), Ok(None));
    }

    #[test]
    fn waits_for_full_body() {
        let raw = b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nab";
        assert_eq!(parse_request(raw), Ok(None));
        let raw = b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nabcdeGET";
        let (req, used) = parse_request(raw).unwrap().unwrap();
        assert_eq!(req.body, b"abcde");
        assert_eq!(&raw[used..], b"GET");
    }

    #[test]
    fn rejects_bad_input() {
        assert_eq!(parse_request(b"GET /\r\n\r\n"), Err(ParseError::BadRequest));
        assert_eq!(
            parse_request(b"GET / HTTP/2.0\r\n\r\n"),
            Err(ParseError::BadVersion)
        );
        assert_eq!(
            parse_request(b"GET / HTTP/1.1\r\nBad Header: x\r\n\r\n"),
            Err(ParseError::BadRequest)
        );
        assert_eq!(
            parse_request(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"),
            Err(ParseError::NotImplemented)
        );
    }

    #[test]
    fn rejects_conflicting_content_length() {
        let raw = b"POST / HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd";
        assert_eq!(parse_request(raw), Err(ParseError::BadRequest));
    }

    #[test]
    fn rejects_oversized_head_and_body() {
        let mut raw = b"GET / HTTP/1.1\r\nX: ".to_vec();
        raw.extend(std::iter::repeat_n(b'a', MAX_HEAD + 1));
        assert_eq!(parse_request(&raw), Err(ParseError::HeadTooLarge));

        let raw = format!(
            "POST / HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            MAX_BODY + 1
        );
        assert_eq!(parse_request(raw.as_bytes()), Err(ParseError::BodyTooLarge));
    }

    #[test]
    fn keep_alive_rules() {
        let parse = |s: &str| parse_request(s.as_bytes()).unwrap().unwrap().0;
        assert!(parse("GET / HTTP/1.1\r\n\r\n").wants_keep_alive());
        assert!(!parse("GET / HTTP/1.1\r\nConnection: close\r\n\r\n").wants_keep_alive());
        assert!(!parse("GET / HTTP/1.0\r\n\r\n").wants_keep_alive());
        assert!(parse("GET / HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n").wants_keep_alive());
    }
}
