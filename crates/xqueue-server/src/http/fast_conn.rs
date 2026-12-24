//! Zero-allocation HTTP/1.1 keep-alive connection loop for plain `POST /queues/:queue/jobs`
//! with lossless `PrefixedIo` handoff to `hyper`/`axum` for every other route, header,
//! error, WebSocket, SSE, chunked body, or HTTP/2 connection.

use super::fast_conn_io::{
    FAST_PREFIX, MAX_FAST_HDR_BYTES, PrefixedIo, append_200_id, append_400_json, append_429,
    find_crlfcrlf, parse_fast_headers,
};
use super::fast_push::try_parse_plain_http_push;
use super::server::HttpState;
use axum::Router;
use axum::extract::ConnectInfo;
use bytes::{Buf, BytesMut};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use std::borrow::Cow;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tower::ServiceExt;
use xqueue_core::now_ms;

async fn handoff_to_hyper(stream: TcpStream, prefix: BytesMut, addr: SocketAddr, app: Router) {
    let svc = app.map_request(move |mut req: axum::http::Request<_>| {
        req.extensions_mut().insert(ConnectInfo(addr));
        req
    });
    let io = TokioIo::new(PrefixedIo { prefix, inner: stream });
    let hyper_svc = TowerToHyperService::new(svc);
    let _ = http1::Builder::new()
        .serve_connection(io, hyper_svc)
        .with_upgrades()
        .await;
}

#[inline]
async fn read_more(
    stream: &mut TcpStream,
    buf: &mut BytesMut,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    // Fast non-blocking kernel buffer drain avoids `tokio::select!` + `watch::changed()`
    // registration when keep-alive / pipelined bytes are already buffered.
    if buf.capacity() == buf.len() {
        buf.reserve(4096);
    }
    match stream.try_read_buf(buf) {
        Ok(0) => return false,
        Ok(_) => return !stop_rx.has_changed().unwrap_or(false),
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
        Err(_) => return false,
    }
    tokio::select! {
        _ = stop_rx.changed() => false,
        r = stream.read_buf(buf) => matches!(r, Ok(n) if n > 0),
    }
}

/// Serve a plain TCP HTTP connection using the zero-alloc `POST /queues/:q/jobs` fast-path,
/// transparently handing off to full `hyper`/`axum` on any non-fast request.
pub(super) async fn serve_tcp_http_conn(
    mut stream: TcpStream,
    addr: SocketAddr,
    state: HttpState,
    app: Router,
    mut stop_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    if state.trust_proxy || !state.cors.allow_all || !state.backend.supports_sync_fast_path() {
        handoff_to_hyper(stream, BytesMut::new(), addr, app).await;
        return;
    }

    let peer_ip: Cow<'static, str> = match addr.ip() {
        IpAddr::V4(Ipv4Addr::LOCALHOST) => Cow::Borrowed("127.0.0.1"),
        IpAddr::V6(Ipv6Addr::LOCALHOST) => Cow::Borrowed("::1"),
        ip => Cow::Owned(ip.to_string()),
    };
    let rl_shard = state.rate_limiter.shard_for_key(&peer_ip);
    let mut read_buf = BytesMut::with_capacity(4096);
    let mut write_buf = Vec::<u8>::with_capacity(512);

    loop {
        if read_buf.is_empty() && !read_more(&mut stream, &mut read_buf, &mut stop_rx).await {
            return;
        }

        write_buf.clear();
        let mut close_after_flush = false;
        let mut handoff = false;
        let now = now_ms();

        loop {
            if read_buf.is_empty() {
                break;
            }
            let cmp_len = read_buf.len().min(FAST_PREFIX.len());
            if read_buf[..cmp_len] != FAST_PREFIX[..cmp_len] {
                handoff = true;
                break;
            }

            let hdr_end = if write_buf.is_empty() {
                loop {
                    if let Some(pos) = find_crlfcrlf(&read_buf) {
                        break Some(pos);
                    }
                    if read_buf.len() >= MAX_FAST_HDR_BYTES {
                        break None;
                    }
                    if !read_more(&mut stream, &mut read_buf, &mut stop_rx).await {
                        return;
                    }
                }
            } else {
                find_crlfcrlf(&read_buf)
            };
            let Some(hdr_end) = hdr_end else {
                if write_buf.is_empty() {
                    handoff = true;
                }
                break;
            };

            let Some(parsed) = parse_fast_headers(&read_buf[..hdr_end], &state) else {
                handoff = true;
                break;
            };
            let total_len = hdr_end + 4 + parsed.content_length;
            let close = parsed.connection_close;
            let queue_start = FAST_PREFIX.len();
            let queue_end = queue_start + parsed.queue.len();

            if read_buf.len() < total_len {
                if !write_buf.is_empty() {
                    break;
                }
                while read_buf.len() < total_len {
                    if !read_more(&mut stream, &mut read_buf, &mut stop_rx).await {
                        return;
                    }
                }
            }

            let body = &read_buf[hdr_end + 4..total_len];
            let Some(input) = try_parse_plain_http_push(body) else {
                handoff = true;
                break;
            };

            if !state.rate_limiter.is_allowed_at(rl_shard, &peer_ip, now) {
                append_429(&mut write_buf, close);
            } else {
                let queue = unsafe { std::str::from_utf8_unchecked(&read_buf[queue_start..queue_end]) };
                match state.backend.try_push_plain_sync(queue, input) {
                    Some(Ok(id)) => id.with_str(|s| append_200_id(&mut write_buf, s, close)),
                    Some(Err(e)) => {
                        let body = serde_json::to_vec(
                            &crate::tcp_dispatch::error_reply(e, None).into_json(),
                        )
                        .unwrap_or_else(|_| {
                            b"{\"ok\":false,\"error\":\"Internal server error\"}".to_vec()
                        });
                        append_400_json(&mut write_buf, &body, close);
                    }
                    None => {
                        handoff = true;
                        break;
                    }
                }
            }
            read_buf.advance(total_len);
            if close {
                close_after_flush = true;
                break;
            }
        }

        if !write_buf.is_empty() && stream.write_all(&write_buf).await.is_err() {
            return;
        }
        if close_after_flush {
            let _ = stream.shutdown().await;
            return;
        }
        if handoff {
            handoff_to_hyper(stream, read_buf, addr, app).await;
            return;
        }
    }
}
