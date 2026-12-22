//! Unified Client Transport supporting BOTH zero-copy `Embedded` (`Arc<dyn BrokerBackend>`)
//! and multiplexed Protocol v3 `Tcp` (TCP, Unix domain socket, and verified `rustls` TLS)
//! with `reqId` pipelining, auth barrier, automatic reconnect, and unsolicited push frame routing.

mod client;
mod loop_task;
mod options;
mod stream;

pub use client::TcpClient;
pub use options::{ConnectionOptions, UnsolicitedFrame};

use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_engine::backend::BrokerBackend;

/// Unified client transport: either in-process `Embedded` or network `Tcp`.
#[derive(Clone)]
pub enum ClientTransport {
    Embedded(Arc<dyn BrokerBackend>),
    Tcp(Arc<TcpClient>),
}

impl ClientTransport {
    pub fn embedded(backend: Arc<dyn BrokerBackend>) -> Self {
        Self::Embedded(backend)
    }

    pub async fn connect_tcp(options: ConnectionOptions) -> XResult<Self> {
        Ok(Self::Tcp(TcpClient::connect(options).await?))
    }

    pub fn close(&self) {
        if let Self::Tcp(c) = self {
            c.close();
        }
    }
}
