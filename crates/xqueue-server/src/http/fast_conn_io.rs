//! Lossless `PrefixedIo` adapter, zero-alloc HTTP/1.1 header parser, and response writer
//! for the plain `POST /queues/:queue/jobs` fast-path.

use super::server::HttpState;
use bytes::{Buf, BytesMut};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use xqueue_core::validation::validate_queue_name;

pub(super) const MAX_FAST_HDR_BYTES: usize = 8 * 1024;
const MAX_FAST_BODY_BYTES: usize = 64 * 1024;
pub(super) const FAST_PREFIX: &[u8] = b"POST /queues/";

/// Losslessly replays already-read prefix bytes before delegating reads to `inner`.
pub(super) struct PrefixedIo<S> {
    pub(super) prefix: BytesMut,
    pub(super) inner: S,
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixedIo<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.prefix.is_empty() {
            let n = self.prefix.len().min(buf.remaining());
            buf.put_slice(&self.prefix[..n]);
            self.prefix.advance(n);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixedIo<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub(super) struct ParsedFastReq<'a> {
    pub(super) queue: &'a str,
    pub(super) content_length: usize,
    pub(super) connection_close: bool,
}

#[inline]
pub(super) fn find_crlfcrlf(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    let end = buf.len().saturating_sub(3);
    while i < end {
        let rel = buf[i..end].iter().position(|&b| b == b'\r')?;
        let p = i + rel;
        if buf[p + 1] == b'\n' && buf[p + 2] == b'\r' && buf[p + 3] == b'\n' {
            return Some(p);
        }
        i = p + 1;
    }
    None
}

#[inline]
fn verify_auth_header(raw: Option<&str>, state: &HttpState) -> bool {
    if !state.auth.is_enabled() {
        return true;
    }
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let tok = if raw.len() >= 7 && raw[..6].eq_ignore_ascii_case("bearer") {
        let rest = &raw[6..];
        if rest.starts_with(' ') || rest.starts_with('\t') {
            rest.trim_start_matches([' ', '\t'])
        } else {
            raw
        }
    } else {
        raw
    };
    let trimmed = tok.trim();
    !trimmed.is_empty() && state.auth.verify(trimmed)
}

/// SAFETY: Caller has verified `b.is_ascii()` so every byte is valid UTF-8.
#[inline]
unsafe fn ascii_str(b: &[u8]) -> &str {
    unsafe { std::str::from_utf8_unchecked(b) }
}

#[inline]
pub(super) fn parse_fast_headers<'a>(
    hdr_bytes: &'a [u8],
    state: &HttpState,
) -> Option<ParsedFastReq<'a>> {
    if !hdr_bytes.is_ascii() {
        return None;
    }
    let first_nl = hdr_bytes.iter().position(|&b| b == b'\n')?;
    if first_nl == 0 || hdr_bytes[first_nl - 1] != b'\r' {
        return None;
    }
    let req_line = unsafe { ascii_str(&hdr_bytes[..first_nl - 1]) };
    let rest = req_line.strip_prefix("POST /queues/")?;
    let path_end = rest.strip_suffix(" HTTP/1.1")?;
    let queue = path_end.strip_suffix("/jobs")?;
    if queue.is_empty() || queue.contains(['/', '?', '%', ' ']) || validate_queue_name(queue).is_err()
    {
        return None;
    }

    let mut content_length: Option<usize> = None;
    let mut content_type: Option<&str> = None;
    let mut host: Option<&str> = None;
    let mut origin: Option<&str> = None;
    let mut sec_fetch_site: Option<&str> = None;
    let mut authorization: Option<&str> = None;
    let mut connection_close = false;

    let mut rem = &hdr_bytes[first_nl + 1..];
    while !rem.is_empty() {
        let (raw_line, next_rem) = match rem.iter().position(|&b| b == b'\n') {
            Some(nl) => {
                if nl == 0 || rem[nl - 1] != b'\r' {
                    return None;
                }
                (&rem[..nl - 1], &rem[nl + 1..])
            }
            None => (rem, &[][..]),
        };
        rem = next_rem;
        let colon = raw_line.iter().position(|&b| b == b':')?;
        let name = unsafe { ascii_str(&raw_line[..colon]) };
        if name.is_empty() || name.bytes().any(|b| b.is_ascii_whitespace()) {
            return None;
        }
        let val = unsafe { ascii_str(&raw_line[colon + 1..]) }.trim();
        if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some() {
                return None;
            }
            let cl: usize = val.parse().ok()?;
            if cl == 0 || cl > MAX_FAST_BODY_BYTES {
                return None;
            }
            content_length = Some(cl);
        } else if name.eq_ignore_ascii_case("content-type") {
            if content_type.is_some() {
                return None;
            }
            content_type = Some(val);
        } else if name.eq_ignore_ascii_case("host") {
            if host.is_some() {
                return None;
            }
            host = Some(val);
        } else if name.eq_ignore_ascii_case("origin") {
            if origin.is_some() {
                return None;
            }
            origin = Some(val);
        } else if name.eq_ignore_ascii_case("sec-fetch-site") {
            if sec_fetch_site.is_some() {
                return None;
            }
            sec_fetch_site = Some(val);
        } else if name.eq_ignore_ascii_case("authorization") {
            if authorization.is_some() {
                return None;
            }
            authorization = Some(val);
        } else if name.eq_ignore_ascii_case("connection") {
            if val.split(',').any(|t| t.trim().eq_ignore_ascii_case("close")) {
                connection_close = true;
            }
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            || name.eq_ignore_ascii_case("expect")
            || name.eq_ignore_ascii_case("upgrade")
            || name.eq_ignore_ascii_case("referer")
        {
            return None;
        }
    }

    let cl = content_length?;
    let host = Some(host?);
    state
        .cors
        .check_browser_origin("POST", host, origin, sec_fetch_site, false)
        .ok()?;
    if !verify_auth_header(authorization, state) {
        return None;
    }
    if let Some(ct) = content_type {
        let mt = ct.split(';').next().unwrap_or("").trim();
        let mt_b = mt.as_bytes();
        let plus_json = mt_b.len() > 5 && mt_b[mt_b.len() - 5..].eq_ignore_ascii_case(b"+json");
        if !mt.is_empty() && !mt.eq_ignore_ascii_case("application/json") && !plus_json {
            return None;
        }
    }
    Some(ParsedFastReq {
        queue,
        content_length: cl,
        connection_close,
    })
}

#[inline]
fn push_usize_ascii(out: &mut Vec<u8>, mut n: usize) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[i..]);
}

#[inline]
pub(super) fn append_200_id(out: &mut Vec<u8>, id_str: &str, close: bool) {
    out.extend_from_slice(
        b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\naccess-control-allow-origin: *\r\ncontent-length: ",
    );
    push_usize_ascii(out, 19 + id_str.len());
    if close {
        out.extend_from_slice(b"\r\nconnection: close\r\n\r\n{\"ok\":true,\"id\":\"");
    } else {
        out.extend_from_slice(b"\r\n\r\n{\"ok\":true,\"id\":\"");
    }
    out.extend_from_slice(id_str.as_bytes());
    out.extend_from_slice(b"\"}");
}

const RATE_LIMIT_429_BODY: &[u8] = b"{\"ok\":false,\"error\":\"Rate limit exceeded\"}";
const _: () = assert!(RATE_LIMIT_429_BODY.len() == 42);

#[inline]
pub(super) fn append_429(out: &mut Vec<u8>, close: bool) {
    out.extend_from_slice(
        b"HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\naccess-control-allow-origin: *\r\ncontent-length: 42",
    );
    if close {
        out.extend_from_slice(b"\r\nconnection: close");
    }
    out.extend_from_slice(b"\r\n\r\n");
    out.extend_from_slice(RATE_LIMIT_429_BODY);
}

#[inline]
pub(super) fn append_400_json(out: &mut Vec<u8>, body: &[u8], close: bool) {
    out.extend_from_slice(
        b"HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\naccess-control-allow-origin: *\r\ncontent-length: ",
    );
    push_usize_ascii(out, body.len());
    if close {
        out.extend_from_slice(b"\r\nconnection: close");
    }
    out.extend_from_slice(b"\r\n\r\n");
    out.extend_from_slice(body);
}
