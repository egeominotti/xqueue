//! DNS-pinned SSRF-safe HTTP webhook delivery with retry backoff.

use crate::webhooks::ssrf::{is_blocked_ip, sign_hmac_sha256_hex, validate_ssrf_url};
use std::net::SocketAddr;
use std::time::Duration;
use xqueue_core::Webhook;

const DELIVERY_TIMEOUT_SECS: u64 = 10;

pub(crate) async fn deliver_webhook(
    wh: &Webhook,
    event: &str,
    ts: i64,
    body_bytes: &[u8],
    validate_urls: bool,
    max_retries: u32,
    retry_delay_ms: u64,
) -> bool {
    let parsed = match validate_ssrf_url(&wh.url, validate_urls) {
        Ok(u) => u,
        Err(_) => return false,
    };
    let host = match parsed.host_str() {
        Some(h) => h.to_string(),
        None => return false,
    };
    let port = parsed.port_or_known_default().unwrap_or(80);

    for attempt in 0..max_retries {
        // Resolve DNS fresh and validate EVERY returned IP (eliminates DNS rebinding TOCTOU).
        let addrs: Vec<SocketAddr> = match tokio::net::lookup_host((host.as_str(), port)).await {
            Ok(iter) => iter.collect(),
            Err(_) => {
                if attempt + 1 < max_retries && retry_delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(
                        retry_delay_ms.saturating_mul((attempt + 1) as u64),
                    ))
                    .await;
                }
                continue;
            }
        };
        if addrs.is_empty() || (validate_urls && addrs.iter().any(|a| is_blocked_ip(a.ip()))) {
            return false;
        }
        let pinned = addrs[0];
        let client = match reqwest::Client::builder()
            .timeout(Duration::from_secs(DELIVERY_TIMEOUT_SECS))
            .redirect(reqwest::redirect::Policy::none())
            .resolve(&host, pinned)
            .build()
        {
            Ok(c) => c,
            Err(_) => return false,
        };

        let mut req = client
            .post(wh.url.as_str())
            .header("Content-Type", "application/json")
            .header("X-Webhook-Event", event)
            .header("X-Webhook-Timestamp", ts.to_string());
        if let Some(ref sec) = wh.secret {
            req = req.header("X-Webhook-Signature", sign_hmac_sha256_hex(sec, body_bytes));
        }

        match req.body(body_bytes.to_vec()).send().await {
            Ok(resp) if resp.status().is_success() => return true,
            Ok(resp) if resp.status().is_redirection() => return false, // never retry 3xx
            _ => {
                if attempt + 1 < max_retries && retry_delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(
                        retry_delay_ms.saturating_mul((attempt + 1) as u64),
                    ))
                    .await;
                }
            }
        }
    }
    false
}
