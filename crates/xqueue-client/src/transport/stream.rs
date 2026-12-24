//! Unified `ClientStream` (Plain TCP, verified `rustls` TLS, Unix socket) and sync handshake I/O.

use super::client::check_wire_error;
use super::options::ConnectionOptions;
use rustls_pki_types::ServerName;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use xqueue_core::codec::{
    decode_wire_value, encode_frame, encode_js_safe_value, json_to_rmpv, rmpv_to_json,
};
use xqueue_core::error::{XQueueError, XResult};

pub(super) enum ClientStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl AsyncRead for ClientStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match &mut *self {
            Self::Plain(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => std::pin::Pin::new(s).poll_flush(cx),
            Self::Tls(s) => std::pin::Pin::new(s).poll_flush(cx),
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub(super) async fn open_stream(opts: &ConnectionOptions) -> XResult<ClientStream> {
    if let Some(ref sp) = opts.socket_path {
        #[cfg(unix)]
        {
            let s = UnixStream::connect(sp)
                .await
                .map_err(|e| XQueueError::Internal(format!("Unix connect failed: {e}")))?;
            return Ok(ClientStream::Unix(s));
        }
        #[cfg(not(unix))]
        {
            let _ = sp;
            return Err(XQueueError::Validation(
                "Unix domain sockets are not supported on this platform".into(),
            ));
        }
    }
    let tcp = TcpStream::connect((opts.host.as_str(), opts.port))
        .await
        .map_err(|e| {
            XQueueError::Internal(format!("TCP connect {}:{} failed: {e}", opts.host, opts.port))
        })?;
    let _ = tcp.set_nodelay(true);

    if !opts.tls {
        return Ok(ClientStream::Plain(tcp));
    }

    // Build verified TLS client config (native roots + optional custom CA)
    let mut root_store = rustls::RootCertStore::empty();
    if let Some(ref ca_path) = opts.tls_ca_file {
        let f = std::fs::File::open(ca_path)
            .map_err(|e| XQueueError::Validation(format!("Failed to open CA file: {e}")))?;
        let mut r = std::io::BufReader::new(f);
        for cert in rustls_pemfile::certs(&mut r) {
            let c = cert.map_err(|e| XQueueError::Validation(format!("Invalid CA PEM: {e}")))?;
            let _ = root_store.add(c);
        }
    } else {
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = root_store.add(cert);
        }
    }

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| XQueueError::Internal(e.to_string()))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_cfg));
    let sni = opts
        .tls_server_name
        .as_deref()
        .unwrap_or(&opts.host)
        .to_string();
    let server_name = ServerName::try_from(sni)
        .map_err(|_| XQueueError::Validation("Invalid TLS server name".into()))?;
    let tls_stream = connector
        .connect(server_name, tcp)
        .await
        .map_err(|e| XQueueError::Internal(format!("TLS handshake failed: {e}")))?;
    Ok(ClientStream::Tls(Box::new(tls_stream)))
}

pub(super) async fn send_sync_frame(
    stream: &mut ClientStream,
    cmd: serde_json::Value,
) -> XResult<serde_json::Value> {
    let mp = encode_js_safe_value(&json_to_rmpv(&cmd))?;
    let frame = encode_frame(&mp)?;
    stream
        .write_all(&frame)
        .await
        .map_err(|e| XQueueError::Internal(e.to_string()))?;
    stream
        .flush()
        .await
        .map_err(|e| XQueueError::Internal(e.to_string()))?;
    let mut lb = [0u8; 4];
    stream
        .read_exact(&mut lb)
        .await
        .map_err(|e| XQueueError::Internal(e.to_string()))?;
    let len = u32::from_be_bytes(lb) as usize;
    if len == 0 {
        return Err(XQueueError::InvalidFrame("Empty wire frame".into()));
    }
    if len > xqueue_core::MAX_FRAME_SIZE {
        return Err(XQueueError::FrameTooLarge {
            requested: len,
            max: xqueue_core::MAX_FRAME_SIZE,
        });
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| XQueueError::Internal(e.to_string()))?;
    let v = decode_wire_value(&buf)?;
    check_wire_error(rmpv_to_json(&v))
}
