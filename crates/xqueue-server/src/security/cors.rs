//! CORS origin policy, browser CSRF/CSWSH defense, Content-Type CSRF guard,
//! and trusted-proxy IP resolution matching `httpSecurity.ts` & `httpAuth.ts`.

use axum::http::header::{self, HeaderMap};
use std::collections::HashSet;

const MAX_CLIENT_IP_LENGTH: usize = 128;

/// Normalize an HTTP/HTTPS origin using URL parsing (lowercase scheme+host, strip default port).
/// Rejects empty strings, `"null"`, and non-http(s) schemes.
pub fn normalize_origin(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" {
        return None;
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return None;
    }
    let origin = parsed.origin().ascii_serialization();
    if origin == "null" {
        return None;
    }
    Some(origin.to_ascii_lowercase())
}

fn is_same_origin_with_host(normalized_origin: &str, host_header: Option<&str>) -> bool {
    let Some(host) = host_header.map(str::trim).filter(|h| !h.is_empty()) else {
        return false;
    };
    let Ok(parsed) = url::Url::parse(normalized_origin) else {
        return false;
    };
    let Some(origin_host) = parsed.host_str() else {
        return false;
    };
    let origin_authority = match parsed.port() {
        Some(p) => format!("{origin_host}:{p}"),
        None => origin_host.to_string(),
    };
    origin_authority.eq_ignore_ascii_case(host)
}

/// CORS origin policy & browser CSRF/CSWSH defense matching `httpSecurity.ts`.
#[derive(Debug, Clone)]
pub struct CorsPolicy {
    /// Whether `CORS_ALLOW_ORIGIN` was explicitly configured (controls wildcard CSRF opt-in).
    pub explicit: bool,
    /// Whether `*` is in the effective CORS origins set (true by default when unconfigured).
    pub allow_all: bool,
    /// Normalized allowed origins when specific origins are configured.
    pub origins: HashSet<String>,
}

impl CorsPolicy {
    pub fn new(configured: Option<&[String]>) -> Self {
        match configured {
            None => Self {
                explicit: false,
                allow_all: true,
                origins: HashSet::new(),
            },
            Some(list) => {
                let mut origins = HashSet::new();
                let mut allow_all = false;
                for o in list {
                    let t = o.trim();
                    if t == "*" {
                        allow_all = true;
                    } else if let Some(norm) = normalize_origin(t) {
                        origins.insert(norm);
                    }
                }
                Self {
                    explicit: true,
                    allow_all,
                    origins,
                }
            }
        }
    }

    /// Resolve `(Access-Control-Allow-Origin, vary_origin)` matching `resolveCorsHeaderValue`.
    pub fn resolve_header_value(&self, req_origin: Option<&str>) -> (Option<String>, bool) {
        if !self.allow_all && self.origins.is_empty() {
            return (None, false);
        }
        if self.allow_all {
            return (Some("*".to_string()), false);
        }
        let Some(orig) = req_origin.map(str::trim).filter(|s| !s.is_empty()) else {
            return (None, true);
        };
        if let Some(norm) = normalize_origin(orig) {
            if self.origins.contains(&norm) {
                return (Some(orig.to_string()), true);
            }
        }
        (None, true)
    }

    pub fn allow_origin_header(&self, req_origin: Option<&str>) -> Option<String> {
        self.resolve_header_value(req_origin).0
    }

    /// Reject cross-origin state-changing browser requests & CSWSH WebSocket upgrades unless
    /// Origin matches Host or is explicitly allowlisted via `CORS_ALLOW_ORIGIN`.
    /// Also enforces `Sec-Fetch-Site: cross-site` guard on origin-less mutations and WS upgrades.
    pub fn check_browser_origin(
        &self,
        method: &str,
        host_header: Option<&str>,
        origin_header: Option<&str>,
        sec_fetch_site: Option<&str>,
        is_ws_upgrade: bool,
    ) -> Result<(), &'static str> {
        let is_mutating = matches!(method, "POST" | "PUT" | "DELETE" | "PATCH");
        if !is_ws_upgrade && !is_mutating {
            return Ok(());
        }
        let explicit_wildcard = self.explicit && self.allow_all;

        let Some(raw_origin) = origin_header else {
            let is_cross_site = sec_fetch_site
                .map(|s| s.trim().eq_ignore_ascii_case("cross-site"))
                .unwrap_or(false);
            if is_cross_site && !explicit_wildcard {
                return Err("Forbidden: origin not allowed");
            }
            return Ok(());
        };

        let Some(normalized) = normalize_origin(raw_origin) else {
            return Err("Forbidden: origin not allowed");
        };
        if is_same_origin_with_host(&normalized, host_header) {
            return Ok(());
        }
        if explicit_wildcard || self.origins.contains(&normalized) {
            return Ok(());
        }
        Err("Forbidden: origin not allowed")
    }
}

/// Reject browser simple-request non-JSON `Content-Type` on non-empty JSON bodies (`httpSecurity.ts:103-126`).
pub fn check_json_content_type(headers: &HeaderMap, body_bytes: &[u8]) -> Result<(), &'static str> {
    if body_bytes.is_empty() || body_bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(());
    }
    let Some(raw_ct) = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()) else {
        return Ok(());
    };
    let media_type = raw_ct.split(';').next().unwrap_or("").trim();
    let mt_bytes = media_type.as_bytes();
    let is_plus_json =
        mt_bytes.len() > 5 && mt_bytes[mt_bytes.len() - 5..].eq_ignore_ascii_case(b"+json");
    if media_type.is_empty()
        || media_type.eq_ignore_ascii_case("application/json")
        || is_plus_json
    {
        return Ok(());
    }
    if media_type.eq_ignore_ascii_case("application/x-www-form-urlencoded")
        || media_type.eq_ignore_ascii_case("multipart/form-data")
    {
        return Err("Unsupported Media Type: expected application/json");
    }
    let has_browser_signal = headers.contains_key(header::ORIGIN)
        || headers.contains_key("sec-fetch-site")
        || headers.contains_key(header::REFERER);
    if has_browser_signal {
        return Err("Unsupported Media Type: expected application/json");
    }
    Ok(())
}

/// Resolve client IP honoring `TRUST_PROXY` and `TRUST_PROXY_HOPS` from the right (`httpAuth.ts:51-75`).
/// Refuses to fall back to client-spoofable `X-Real-IP` when a malformed `X-Forwarded-For` header is sent.
pub fn resolve_client_ip(
    peer_ip: &str,
    x_forwarded_for: Option<&str>,
    x_real_ip: Option<&str>,
    trust_proxy: bool,
    trust_proxy_hops: usize,
) -> String {
    let mut resolved = peer_ip.trim().to_string();
    if trust_proxy {
        match x_forwarded_for.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw_xff) => {
                let parts: Vec<&str> = raw_xff.split(',').map(str::trim).collect();
                if parts.iter().all(|seg| !seg.is_empty()) {
                    let hops = trust_proxy_hops.max(1);
                    let idx = parts.len().saturating_sub(hops);
                    resolved = parts[idx].to_string();
                }
                // Malformed XFF (empty/leading/trailing comma segment) falls back directly to peer_ip.
            }
            None => {
                if let Some(real) = x_real_ip.map(str::trim).filter(|s| !s.is_empty()) {
                    resolved = real.to_string();
                }
            }
        }
    }
    if resolved.is_empty() {
        resolved = "unknown".to_string();
    }
    if resolved.len() > MAX_CLIENT_IP_LENGTH {
        let mut end = MAX_CLIENT_IP_LENGTH;
        while end > 0 && !resolved.is_char_boundary(end) {
            end -= 1;
        }
        resolved.truncate(end);
    }
    resolved
}
