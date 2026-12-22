//! `xqueue-client`: Unified Rust SDK supporting Embedded (`BrokerBackend`) and
//! Protocol v3 TCP/TLS/Unix modes (`Queue`, `Worker`, `FlowProducer`, `QueueEvents`,
//! `RelayClient`, and edge `Forwarder`).

pub mod queue;
pub mod relay;
pub mod transport;
pub mod worker;

pub use queue::{AddJobOptions, FlowNode, FlowProducer, Queue, QueueEvents};
pub use relay::{Forwarder, RelayClient};
pub use transport::{ClientTransport, ConnectionOptions, TcpClient, UnsolicitedFrame};
pub use worker::{
    BackoffStrategyFn, BoxJobFuture, JobContext, LockRenewalFailedFn, Worker, WorkerError,
    WorkerOptions,
};
