//! X.509 PEM certificate loader and SIGHUP zero-downtime hot-reloadable TLS acceptor.

use arc_swap::ArcSwap;
use rustls::ServerConfig as RustlsServerConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use xqueue_core::error::{XQueueError, XResult};

/// Load & validate PEM certificate chain + private key (including X.509 certificate parsing
/// and key-pair verification via rustls) and return a `TlsAcceptor`.
pub fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> XResult<TlsAcceptor> {
    let cert_file = File::open(cert_path).map_err(|e| {
        XQueueError::Validation(format!(
            "Failed to open TLS cert {}: {e}",
            cert_path.display()
        ))
    })?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| XQueueError::Validation(format!("Invalid TLS certificate PEM: {e}")))?;
    if certs.is_empty() {
        return Err(XQueueError::Validation(
            "TLS certificate file contains no certificates".into(),
        ));
    }

    // Validate leaf certificate X.509 structure & validity window via x509-parser
    if let Ok((_, parsed)) = x509_parser::parse_x509_certificate(certs[0].as_ref()) {
        if !parsed.validity().is_valid() {
            return Err(XQueueError::Validation(
                "TLS leaf certificate is expired or not yet valid".into(),
            ));
        }
    } else {
        return Err(XQueueError::Validation(
            "TLS leaf certificate failed X.509 parsing".into(),
        ));
    }

    let key_file = File::open(key_path).map_err(|e| {
        XQueueError::Validation(format!("Failed to open TLS key {}: {e}", key_path.display()))
    })?;
    let mut key_reader = BufReader::new(key_file);
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| XQueueError::Validation(format!("Invalid TLS private key PEM: {e}")))?
        .ok_or_else(|| XQueueError::Validation("TLS key file contains no private key".into()))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = RustlsServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| XQueueError::Validation(format!("TLS protocol version error: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| {
            XQueueError::Validation(format!("TLS cert/key mismatch or invalid config: {e}"))
        })?;
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

/// Zero-downtime SIGHUP-reloadable TLS acceptor backed by `ArcSwap`.
pub struct HotTlsAcceptor {
    cert_path: PathBuf,
    key_path: PathBuf,
    current: ArcSwap<TlsAcceptor>,
}

impl HotTlsAcceptor {
    pub fn new(cert_path: PathBuf, key_path: PathBuf) -> XResult<Arc<Self>> {
        let acceptor = load_tls_acceptor(&cert_path, &key_path)?;
        Ok(Arc::new(Self {
            cert_path,
            key_path,
            current: ArcSwap::from_pointee(acceptor),
        }))
    }

    pub fn acceptor(&self) -> Arc<TlsAcceptor> {
        self.current.load_full()
    }

    /// Re-read and validate cert + key from disk. On any error, retains the previous working acceptor!
    pub fn reload(&self) -> XResult<()> {
        let next = load_tls_acceptor(&self.cert_path, &self.key_path)?;
        self.current.store(Arc::new(next));
        Ok(())
    }
}
