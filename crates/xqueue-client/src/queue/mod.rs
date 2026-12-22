//! High-level `Queue`, `FlowProducer` (atomic `PUSHF`), `JobScheduler`, `QueueEvents`,
//! and `SimpleQueue` working identically over `Embedded` and `Tcp` transports.

mod admin;
mod dlq_limits;
mod events;
mod flow;
mod ops;
mod options;

pub use events::QueueEvents;
pub use flow::{FlowNode, FlowProducer};
pub use options::AddJobOptions;
pub(crate) use options::keep_jobs_to_json;

use crate::transport::ClientTransport;

/// Primary Queue producer & administration handle.
#[derive(Clone)]
pub struct Queue {
    name: String,
    transport: ClientTransport,
}

impl Queue {
    pub fn new(name: impl Into<String>, transport: ClientTransport) -> Self {
        Self {
            name: name.into(),
            transport,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn transport(&self) -> &ClientTransport {
        &self.transport
    }
}
