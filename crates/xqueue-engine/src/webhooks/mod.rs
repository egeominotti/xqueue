//! Webhook registry and IP-pinned SSRF-safe HMAC-SHA256 HTTP delivery.

pub mod dispatch;
pub mod manager;
pub mod ssrf;

pub use manager::WebhookManager;
pub use ssrf::{
    is_blocked_ip, scrub_url_credentials, sign_hmac_sha256_hex, validate_ssrf_url,
};
