//! Streamable HTTP request guards matching `src/mcp/httpSecurity.ts` 1:1:
//! - DNS-rebinding protection (Host & Origin allowlist preserving ports, enforced on ALL hosts)
//! - Constant-time multi-token SHA-256 Bearer auth + `WWW-Authenticate`
//! - Standard JSON-RPC 2.0 HTTP error envelope helper

use crate::policy::is_loopback_host;
use axum::body::Body;
use axum::http::header::{self, HeaderMap};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use subtle::ConstantTimeEq;

const WILDCARD_HOSTS: [&str; 3] = ["0.0.0.0", "::", "0:0:0:0:0:0:0:0"];
const LOOPBACK_NAMES: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

/// Build a JSON-RPC 2.0 error response with optional extra HTTP headers.
pub(super) fn json_rpc_error(
    status: StatusCode,
    code: i32,
    message: &str,
    extra_headers: &[(&str, &str)],
) -> Response {
    let body = json!({
        "jsonrpc": "2.0",
        "error": { "code": code, "message": message },
        "id": null
    });
    let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json");
    for &(k, v) in extra_headers {
        builder = builder.header(k, v);
    }
    builder.body(Body::from(bytes)).unwrap()
}

fn sha256_digest(value: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(value.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&h.finalize());
    out
}

#[derive(Clone)]
pub(super) struct HttpTokenGuard {
    digests: Vec<[u8; 32]>,
}

impl HttpTokenGuard {
    pub(super) fn new(tokens: &[String]) -> Self {
        Self {
            digests: tokens.iter().map(|t| sha256_digest(t)).collect(),
        }
    }

    pub(super) fn check(&self, headers: &HeaderMap) -> Option<Response> {
        if self.digests.is_empty() {
            return None;
        }
        let raw = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        let token = raw.and_then(extract_bearer_token);
        let Some(tok) = token else {
            return Some(json_rpc_error(
                StatusCode::UNAUTHORIZED,
                -32001,
                "Unauthorized: bearer token required",
                &[("WWW-Authenticate", "Bearer realm=\"bunqueue-mcp\"")],
            ));
        };
        let presented = sha256_digest(tok);
        let mut ok = 0u8;
        for digest in &self.digests {
            ok |= presented.as_slice().ct_eq(digest.as_slice()).unwrap_u8();
        }
        if ok == 1 {
            None
        } else {
            Some(json_rpc_error(
                StatusCode::UNAUTHORIZED,
                -32001,
                "Unauthorized: invalid bearer token",
                &[(
                    "WWW-Authenticate",
                    "Bearer realm=\"bunqueue-mcp\", error=\"invalid_token\"",
                )],
            ))
        }
    }
}

fn extract_bearer_token(header_val: &str) -> Option<&str> {
    let (scheme, rest) = header_val.split_once([' ', '\t'])?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let tok = rest.trim_matches([' ', '\t']);
    if tok.is_empty() || tok.chars().any(char::is_whitespace) {
        return None;
    }
    Some(tok)
}

#[derive(Clone)]
pub(super) struct HttpHostGuard {
    hosts: HashSet<String>,
    any_port_hosts: HashSet<String>,
    origins: HashSet<String>,
}

impl HttpHostGuard {
    /// Derive exact Host and Origin allowlists for a bound interface + resolved port (`httpSecurity.ts:71`).
    pub(super) fn new(
        bound_host: &str,
        bound_port: u16,
        allowed_hosts: &[String],
        allowed_origins: &[String],
    ) -> Self {
        let bound = bound_host.trim().to_ascii_lowercase();
        let is_wildcard = WILDCARD_HOSTS.contains(&bound.as_str());
        let mut names = HashSet::new();
        if is_loopback_host(&bound) || is_wildcard {
            for name in LOOPBACK_NAMES {
                names.insert(name.to_string());
            }
        }
        if !is_wildcard {
            let formatted = if bound.contains(':') && !bound.starts_with('[') {
                format!("[{bound}]")
            } else {
                bound
            };
            names.insert(formatted);
        }

        let mut hosts: HashSet<String> = names
            .into_iter()
            .map(|name| format!("{name}:{bound_port}"))
            .collect();
        let mut any_port_hosts = HashSet::new();
        for entry in allowed_hosts {
            let low = entry.trim().to_ascii_lowercase();
            if has_explicit_port(&low) {
                hosts.insert(low);
            } else if !low.is_empty() {
                any_port_hosts.insert(low);
            }
        }

        let mut origins = HashSet::new();
        for h in &hosts {
            if let Ok(u) = url::Url::parse(&format!("http://{h}")) {
                origins.insert(u.origin().ascii_serialization().to_ascii_lowercase());
            }
        }
        for o in allowed_origins {
            let low = o.trim().to_ascii_lowercase();
            if !low.is_empty() {
                origins.insert(low);
            }
        }
        Self {
            hosts,
            any_port_hosts,
            origins,
        }
    }

    /// Enforce Host (required!) and Origin (when present) on ALL hosts (loopback and non-loopback).
    pub(super) fn check(&self, headers: &HeaderMap) -> Option<Response> {
        let Some(host_raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
            return Some(json_rpc_error(
                StatusCode::FORBIDDEN,
                -32000,
                "Forbidden: invalid Host header",
                &[],
            ));
        };
        let host_low = host_raw.trim().to_ascii_lowercase();
        let Some((name, port)) = parse_host_header(&host_low) else {
            return Some(json_rpc_error(
                StatusCode::FORBIDDEN,
                -32000,
                "Forbidden: invalid Host header",
                &[],
            ));
        };
        let key = format!("{name}:{port}");
        if !self.hosts.contains(&key) && !self.any_port_hosts.contains(name) {
            return Some(json_rpc_error(
                StatusCode::FORBIDDEN,
                -32000,
                "Forbidden: invalid Host header",
                &[],
            ));
        }
        if let Some(origin_raw) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
            let normalized = origin_raw.trim().to_ascii_lowercase();
            if !self.origins.contains(&normalized) {
                return Some(json_rpc_error(
                    StatusCode::FORBIDDEN,
                    -32000,
                    "Forbidden: invalid Origin header",
                    &[],
                ));
            }
        }
        None
    }
}

fn has_explicit_port(entry: &str) -> bool {
    if let Some(after) = entry.strip_prefix('[').and_then(|s| s.split_once(']')).map(|(_, a)| a) {
        after.strip_prefix(':').is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        entry
            .rsplit_once(':')
            .is_some_and(|(h, p)| !h.contains(':') && !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    }
}

/// Parse `Host` header preserving port (defaults to `"80"` when omitted).
fn parse_host_header(raw: &str) -> Option<(&str, &str)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('[') {
        let end = trimmed.find(']')?;
        let name = &trimmed[..=end];
        let rest = &trimmed[end + 1..];
        let port = if rest.is_empty() {
            "80"
        } else {
            let p = rest.strip_prefix(':')?;
            if p.is_empty() || p.len() > 5 || !p.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            p
        };
        Some((name, port))
    } else if let Some((name, port)) = trimmed.split_once(':') {
        if name.is_empty()
            || name.contains('[')
            || name.contains(']')
            || port.is_empty()
            || port.len() > 5
            || !port.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some((name, port))
    } else {
        if trimmed.contains('[') || trimmed.contains(']') {
            return None;
        }
        Some((trimmed, "80"))
    }
}
