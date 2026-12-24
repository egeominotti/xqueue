//! Complete `axum 0.8` HTTP / REST / SSE / WebSocket Server with 100% xqueue parity.
//!
//! Covers:
//! - Health/Readiness/Liveness (`GET|HEAD /health`, `/healthz`, `/live`, `/ready`)
//! - Metrics & Debug (`/prometheus`, `/stats`, `/metrics`, `/gc`, `/heapstats`, `/ping`, `/storage`)
//! - Dashboard (`/dashboard`, `/dashboard/queues`, `/dashboard/queues/:queue`)
//! - Queues (`/queues`, `/queues/summary`, `/queues/:queue/*`)
//! - Jobs (`/jobs/*`, batch ack/heartbeat/extend-locks, `/jobs/:id/stream` JSON & SSE)
//! - Crons (`/crons*`), Webhooks (`/webhooks*`), Workers (`/workers*`)
//! - SSE (`/events`, `/events/queues/:queue` with `Last-Event-ID` replay, periodic snapshots, `:heartbeat`)
//! - WebSocket (`/ws`, `/ws/queues/:queue` bidirectional commands, `Subscribe`/`Unsubscribe`, snapshots)
//! - Full security pipeline: CORS, CSRF/CSWSH Origin + `Sec-Fetch-Site` + `Content-Type` guards,
//!   Bearer auth, sliding-window per-IP rate limit with settlement bypass, TLS & Unix socket support.

mod broadcast_snapshots;
mod fast_batch;
mod fast_batch_ack;
mod fast_conn;
mod fast_conn_io;
mod fast_push;
mod fast_push_json;
mod handler;
mod health;
mod helpers;
mod routes_dashboard;
mod routes_job_adv;
mod routes_job_ctrl;
mod routes_jobs;
mod routes_queue_cfg;
mod routes_queue_jobs;
mod routes_queues;
mod routes_resources;
mod server;
mod sse_events;
mod sse_stream;
mod ws;
mod ws_subs;

pub use server::{HttpServerConfig, HttpServerHandle, start_http_server};
