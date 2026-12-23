//! Shared HTTP helpers: spec-compliant CORS headers, JSON replies, Bearer auth extraction,
//! strict query/body parsing with 415 CSRF Content-Type guard, and bridge calls into `tcp_dispatch`.

use super::server::{HttpState, MAX_HTTP_BODY_BYTES};
use crate::security::{AuthValidator, CorsPolicy, check_json_content_type};
use crate::tcp_dispatch::{DispatchContext, dispatch_command, json_command_to_entries};
use axum::body::Body;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Request, StatusCode, Uri};
use axum::response::Response;
use std::collections::HashMap;
use std::sync::Arc;
use xqueue_core::StorageHealthStatus;

/// Apply spec-compliant `Access-Control-Allow-Origin` and `Vary: Origin` headers on non-OPTIONS
/// responses (omits `Allow-Methods` / `Allow-Headers`, matching `httpSecurity.ts:143-163`).
pub(super) fn apply_cors_headers(
    mut res: Response,
    cors: &CorsPolicy,
    req_origin: Option<&str>,
) -> Response {
    if cors.allow_all {
        res.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
        return res;
    }
    let (allow_origin, vary_origin) = cors.resolve_header_value(req_origin);
    if let Some(allow) = allow_origin {
        if let Ok(val) = HeaderValue::from_str(&allow) {
            res.headers_mut()
                .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        }
    } else {
        res.headers_mut().remove(header::ACCESS_CONTROL_ALLOW_ORIGIN);
    }
    if vary_origin {
        match res
            .headers()
            .get(header::VARY)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string)
        {
            None => {
                res.headers_mut()
                    .insert(header::VARY, HeaderValue::from_static("Origin"));
            }
            Some(existing)
                if !existing
                    .split(',')
                    .any(|v| v.trim().eq_ignore_ascii_case("origin")) =>
            {
                if let Ok(val) = HeaderValue::from_str(&format!("{existing}, Origin")) {
                    res.headers_mut().insert(header::VARY, val);
                }
            }
            _ => {}
        }
    }
    res
}

/// CORS `OPTIONS` preflight response (`httpEndpoints.ts:47-55`).
pub(super) fn cors_preflight_response(cors: &CorsPolicy, req_origin: Option<&str>) -> Response {
    let (allow_origin, vary_origin) = cors.resolve_header_value(req_origin);
    let mut builder = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            "GET, POST, PUT, DELETE, OPTIONS",
        )
        .header(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            "Content-Type, Authorization, Last-Event-ID",
        )
        .header(header::ACCESS_CONTROL_MAX_AGE, "86400");
    if let Some(allow) = allow_origin {
        builder = builder.header(header::ACCESS_CONTROL_ALLOW_ORIGIN, allow);
    }
    if vary_origin {
        builder = builder.header(header::VARY, "Origin");
    }
    builder.body(Body::empty()).unwrap()
}

/// Project internal storage status into a client-safe copy (`storageHealth.ts:13-19`).
pub(super) fn client_storage_status(status: &StorageHealthStatus) -> StorageHealthStatus {
    StorageHealthStatus {
        disk_full: status.disk_full,
        error: match &status.error {
            None => None,
            Some(err) if status.disk_full => Some(err.clone()),
            Some(_) => Some("Internal server error".to_string()),
        },
        since: status.since,
    }
}

pub(super) fn json_resp(
    body: serde_json::Value,
    status: StatusCode,
    cors: &CorsPolicy,
    req_origin: Option<&str>,
) -> Response {
    let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    let res = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .unwrap();
    apply_cors_headers(res, cors, req_origin)
}

pub(super) fn err_resp(
    status: StatusCode,
    msg: impl Into<String>,
    cors: &CorsPolicy,
    req_origin: Option<&str>,
) -> Response {
    json_resp(
        serde_json::json!({ "ok": false, "error": msg.into() }),
        status,
        cors,
        req_origin,
    )
}

pub(super) fn cmd_json_resp(
    r: serde_json::Value,
    err_status: StatusCode,
    cors: &CorsPolicy,
    req_origin: Option<&str>,
) -> Response {
    let ok = r.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
    json_resp(
        r,
        if ok { StatusCode::OK } else { err_status },
        cors,
        req_origin,
    )
}

/// Extract token strictly from the `Authorization` header (`httpAuth.ts:31-42`).
/// Supports case-insensitive `Bearer[ \t]+` prefix; does NOT fall back to `?token=` query string.
pub(super) fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())?
        .trim();
    if raw.is_empty() {
        return None;
    }
    let token = if raw.len() >= 7 && raw[..6].eq_ignore_ascii_case("bearer") {
        let rest = &raw[6..];
        if rest.starts_with(' ') || rest.starts_with('\t') {
            rest.trim_start_matches([' ', '\t'])
        } else {
            raw
        }
    } else {
        raw
    };
    let trimmed = token.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub(super) fn check_auth(headers: &HeaderMap, auth: &AuthValidator) -> Result<(), &'static str> {
    if !auth.is_enabled() {
        return Ok(());
    }
    match extract_bearer_token(headers) {
        Some(tok) if auth.verify(&tok) => Ok(()),
        _ => Err("Unauthorized"),
    }
}

pub(super) fn parse_query_map(uri: &Uri) -> HashMap<String, String> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn parse_query_multi(uri: &Uri, key: &str) -> Vec<String> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .filter(|(k, _)| k == key)
                .map(|(_, v)| v.into_owned())
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn pct_decode_cow(s: &str) -> Result<std::borrow::Cow<'_, str>, &'static str> {
    if !s.as_bytes().contains(&b'%') {
        return Ok(std::borrow::Cow::Borrowed(s));
    }
    pct_decode(s).map(std::borrow::Cow::Owned)
}

pub(super) fn pct_decode(s: &str) -> Result<String, &'static str> {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("Malformed URL encoding");
            }
            let hex_s =
                std::str::from_utf8(&bytes[i + 1..i + 3]).map_err(|_| "Malformed URL encoding")?;
            let b = u8::from_str_radix(hex_s, 16).map_err(|_| "Malformed URL encoding")?;
            out.push(b);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "Malformed URL encoding")
}

/// Read raw HTTP request body bytes enforcing 16 MiB cap & 415 CSRF Content-Type guard
/// (`httpEndpoints.ts:24-44`, `httpSecurity.ts:103-126`).
pub(super) async fn read_json_body_bytes(
    req: Request<Body>,
    allow_empty: bool,
) -> Result<bytes::Bytes, (StatusCode, &'static str)> {
    let (parts, body) = req.into_parts();
    let bytes = axum::body::to_bytes(body, MAX_HTTP_BODY_BYTES)
        .await
        .map_err(|_| (StatusCode::PAYLOAD_TOO_LARGE, "Request body too large"))?;
    if let Err(msg) = check_json_content_type(&parts.headers, &bytes) {
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, msg));
    }
    if bytes.is_empty() || bytes.iter().all(|b| b.is_ascii_whitespace()) {
        if allow_empty {
            return Ok(bytes::Bytes::new());
        }
        return Err((StatusCode::BAD_REQUEST, "Invalid JSON body"));
    }
    Ok(bytes)
}

/// Strictly parse a JSON object request body with 16 MiB cap & 415 CSRF Content-Type guard.
pub(super) async fn read_json_body(
    req: Request<Body>,
    allow_empty: bool,
) -> Result<serde_json::Map<String, serde_json::Value>, (StatusCode, &'static str)> {
    let bytes = read_json_body_bytes(req, allow_empty).await?;
    if bytes.is_empty() {
        return Ok(serde_json::Map::new());
    }
    let val: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| (StatusCode::BAD_REQUEST, "Invalid JSON body"))?;
    match val {
        serde_json::Value::Object(map) => Ok(map),
        _ => Err((
            StatusCode::BAD_REQUEST,
            "Invalid JSON body (expected object)",
        )),
    }
}

pub(super) fn dispatch_ctx(state: &HttpState, client_id: Option<String>) -> DispatchContext {
    DispatchContext {
        backend: Arc::clone(&state.backend),
        client_id,
        counters: Arc::clone(&state.counters),
        draining: Arc::clone(&state.draining),
        backup_metrics: Arc::clone(&state.backup_metrics),
        conn_closed: None,
    }
}

pub(super) async fn run_cmd(state: &HttpState, cmd: serde_json::Value) -> serde_json::Value {
    let Some(entries) = json_command_to_entries(&cmd) else {
        return serde_json::json!({ "ok": false, "error": "Invalid command object" });
    };
    let ctx = dispatch_ctx(state, None);
    dispatch_command(&entries, None, &ctx).await.into_json()
}
