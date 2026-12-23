//! Security primitives: constant-time SHA-256 auth tokens, per-IP sliding-window rate limiter,
//! CSRF/CSWSH browser origin guard, Content-Type CSRF guard, CORS policy, and hot-reloadable TLS.

mod auth;
mod cors;
mod rate_limit;
mod tls;
mod x509_validity;

pub use auth::AuthValidator;
pub use cors::{CorsPolicy, check_json_content_type, resolve_client_ip};
pub use rate_limit::{
    ProtocolRateLimiter, is_http_settlement_route, is_settlement_command, is_ws_settlement_command,
};
pub use tls::{HotTlsAcceptor, load_tls_acceptor};
