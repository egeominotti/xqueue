//! Fail-closed SSRF validation, URL credential scrubbing, and HMAC-SHA256 payload signing.

use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use url::Url;
use xqueue_core::error::{XQueueError, XResult};

type HmacSha256 = Hmac<Sha256>;

const MAX_WEBHOOK_URL_LEN: usize = 2_048;

/// Check whether an IP address is private, loopback, link-local, CGNAT, multicast,
/// reserved, cloud metadata, or IPv6-embedded private IPv4 (fail-closed SSRF guard).
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

fn is_blocked_ipv4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || ip.is_unspecified()
        || (o[0] == 100 && (64..=127).contains(&o[1])) // CGNAT 100.64.0.0/10 + Alibaba metadata
        || (o[0] == 192 && o[1] == 0 && o[2] == 0) // IETF protocol assignments
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19)) // Benchmarking 198.18.0.0/15
        || o[0] >= 240 // Reserved
}

fn is_blocked_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_blocked_ipv4(v4);
    }
    let segs = ip.segments();
    // NAT64 well-known prefix 64:ff9b::/96
    if segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2..6].iter().all(|&s| s == 0) {
        let v4 = Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        );
        return is_blocked_ipv4(v4);
    }
    // 6to4 2002::/16
    if segs[0] == 0x2002 {
        let v4 = Ipv4Addr::new(
            (segs[1] >> 8) as u8,
            segs[1] as u8,
            (segs[2] >> 8) as u8,
            segs[2] as u8,
        );
        return is_blocked_ipv4(v4);
    }
    // Teredo 2001:0000::/32
    if segs[0] == 0x2001 && segs[1] == 0x0000 {
        return true;
    }
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (segs[0] & 0xfe00) == 0xfc00 // Unique local fc00::/7
        || (segs[0] & 0xffc0) == 0xfe80 // Link-local fe80::/10
        || (segs[0] & 0xffc0) == 0xfec0 // Site-local deprecated
}

/// Validate an outbound webhook/handler URL against SSRF policy.
pub fn validate_ssrf_url(raw_url: &str, block_private: bool) -> XResult<Url> {
    if raw_url.is_empty() || raw_url.len() > MAX_WEBHOOK_URL_LEN {
        return Err(XQueueError::validation(format!(
            "URL must be 1..={MAX_WEBHOOK_URL_LEN} characters"
        )));
    }
    let parsed = Url::parse(raw_url)
        .map_err(|e| XQueueError::validation(format!("Invalid webhook URL: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(XQueueError::validation(
            "Webhook URL must use http:// or https://",
        ));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| XQueueError::validation("Webhook URL missing host"))?;
    if !block_private {
        return Ok(parsed);
    }
    let lower = host.to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".internal")
        || lower == "metadata.google.internal"
    {
        return Err(XQueueError::validation(
            "Webhook URL cannot target localhost or internal hostnames",
        ));
    }
    let stripped = lower.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = stripped.parse::<IpAddr>()
        && is_blocked_ip(ip)
    {
        return Err(XQueueError::validation(
            "Webhook URL cannot target private, loopback, or reserved IP addresses",
        ));
    }
    Ok(parsed)
}

/// Scrub username/password credentials from URLs before logging or listing.
pub fn scrub_url_credentials(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(mut u) => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.to_string()
        }
        Err(_) => raw.to_string(),
    }
}

pub fn sign_hmac_sha256_hex(secret: &str, payload: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
    mac.update(payload);
    hex::encode(mac.finalize().into_bytes())
}
