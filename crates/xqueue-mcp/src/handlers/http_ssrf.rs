//! SSRF URL/IP/header validation, credential scrubbing, and body templating for HTTP handlers.

use serde_json::Value;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use xqueue_core::error::{XQueueError, XResult};

const MAX_HANDLER_HEADERS: usize = 32;
const MAX_HANDLER_HEADER_VALUE_LEN: usize = 4096;
const FORBIDDEN_HEADERS: [&str; 8] = [
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "te",
    "upgrade",
    "proxy-connection",
    "keep-alive",
];

/// Validate handler URL (http/https scheme + SSRF blocklist unless `allow_private`).
pub fn validate_handler_url(raw: &str, allow_private: bool) -> XResult<url::Url> {
    if raw.is_empty() {
        return Err(XQueueError::Validation("Handler URL is required".into()));
    }
    if raw.len() > 2048 {
        return Err(XQueueError::Validation(
            "Handler URL too long (max 2048 characters)".into(),
        ));
    }
    let parsed = url::Url::parse(raw)
        .map_err(|_| XQueueError::Validation("Invalid URL format".into()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(XQueueError::Validation(
            "Handler URL must use http or https protocol".into(),
        ));
    }
    let host_raw = parsed
        .host_str()
        .ok_or_else(|| XQueueError::Validation("Handler URL must contain a host".into()))?;
    if allow_private {
        return Ok(parsed);
    }
    let host = host_raw.trim_end_matches('.').to_ascii_lowercase();
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if bare == "localhost" || bare.ends_with(".localhost") {
        return Err(XQueueError::Validation(
            "Handler URL cannot point to localhost".into(),
        ));
    }
    if is_cloud_metadata(bare) {
        return Err(XQueueError::Validation(
            "Handler URL cannot point to cloud metadata endpoints".into(),
        ));
    }
    if let Ok(ip) = bare.parse::<IpAddr>() {
        validate_ip(ip).map_err(|msg| XQueueError::Validation(msg.into()))?;
    }
    Ok(parsed)
}

fn is_cloud_metadata(host: &str) -> bool {
    host == "169.254.169.254"
        || host == "metadata.google.internal"
        || host == "metadata.goog"
        || host.ends_with(".internal")
}

/// Reject loopback, private, link-local, CGNAT, multicast, reserved, and embedded-IPv4 IPs.
pub fn validate_ip(ip: IpAddr) -> Result<(), &'static str> {
    match ip {
        IpAddr::V4(v4) => validate_ipv4(v4),
        IpAddr::V6(v6) => validate_ipv6(v6),
    }
}

fn validate_ipv4(v4: Ipv4Addr) -> Result<(), &'static str> {
    let [a, b, c, _] = v4.octets();
    if a == 0 {
        return Err("Handler URL cannot point to unspecified IP");
    }
    if a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) {
        return Err("Handler URL cannot point to private IP");
    }
    if a == 127 {
        return Err("Handler URL cannot point to loopback IP");
    }
    if a == 169 && b == 254 {
        return Err("Handler URL cannot point to link-local IP");
    }
    if a == 100 && (64..=127).contains(&b) {
        return Err("Handler URL cannot point to shared address space (CGNAT) IP");
    }
    if (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224
    {
        return Err("Handler URL cannot point to reserved or multicast IP");
    }
    Ok(())
}

fn validate_ipv6(v6: Ipv6Addr) -> Result<(), &'static str> {
    let h = v6.segments();
    if h.iter().all(|&x| x == 0) {
        return Err("Handler URL cannot point to unspecified IP");
    }
    let prefix5_zero = h[0] == 0 && h[1] == 0 && h[2] == 0 && h[3] == 0 && h[4] == 0;
    if prefix5_zero && h[5] == 0 && h[6] == 0 && h[7] == 1 {
        return Err("Handler URL cannot point to loopback IP");
    }
    // IPv4-mapped (::ffff:0:0/96) or IPv4-compatible (::/96)
    if prefix5_zero && (h[5] == 0xffff || h[5] == 0) {
        return validate_ipv4(hextets_to_v4(h[6], h[7]));
    }
    // IPv4-translated (::ffff:0:0:0/96)
    if h[0] == 0 && h[1] == 0 && h[2] == 0 && h[3] == 0 && h[4] == 0xffff && h[5] == 0 {
        return validate_ipv4(hextets_to_v4(h[6], h[7]));
    }
    // NAT64 well-known (64:ff9b::/96) and local-use (64:ff9b:1::/48)
    if h[0] == 0x0064 && h[1] == 0xff9b {
        if h[2] == 1 {
            return Err("Handler URL cannot point to local-use NAT64 IP");
        }
        if h[2] == 0 && h[3] == 0 && h[4] == 0 && h[5] == 0 {
            return validate_ipv4(hextets_to_v4(h[6], h[7]));
        }
    }
    // 6to4 (2002::/16) and Teredo (2001:0::/32)
    if h[0] == 0x2002 {
        return validate_ipv4(hextets_to_v4(h[1], h[2]));
    }
    if h[0] == 0x2001 && h[1] == 0x0000 {
        validate_ipv4(hextets_to_v4(h[2], h[3]))?;
        return validate_ipv4(hextets_to_v4(h[6] ^ 0xffff, h[7] ^ 0xffff));
    }
    if (h[0] == 0x0100 && h[1] == 0 && h[2] == 0 && (h[3] == 0 || h[3] == 1))
        || (h[0] == 0x2001 && h[1] == 0x0002 && h[2] == 0)
        || (h[0] == 0x2001 && (0x0010..=0x003f).contains(&h[1]))
        || (h[0] == 0x2001 && h[1] == 0x0db8)
        || (h[0] == 0x3fff && (h[1] & 0xf000) == 0)
        || h[0] == 0x5f00
        || (h[0] & 0xfe00) == 0xfc00
        || (h[0] & 0xffc0) == 0xfe80
        || (h[0] & 0xffc0) == 0xfec0
        || (h[0] & 0xff00) == 0xff00
    {
        return Err("Handler URL cannot point to private, link-local, multicast, or reserved IPv6");
    }
    Ok(())
}

fn hextets_to_v4(hi: u16, lo: u16) -> Ipv4Addr {
    Ipv4Addr::new((hi >> 8) as u8, (hi & 0xff) as u8, (lo >> 8) as u8, (lo & 0xff) as u8)
}

/// Validate custom HTTP headers against RFC7230 and hop-by-hop/injection rules.
pub fn validate_handler_headers(headers: &HashMap<String, String>) -> XResult<()> {
    if headers.len() > MAX_HANDLER_HEADERS {
        return Err(XQueueError::Validation(format!(
            "Too many custom headers (max {MAX_HANDLER_HEADERS})"
        )));
    }
    for (k, v) in headers {
        if k.is_empty() || k.len() > 256 || !k.bytes().all(is_rfc7230_tchar) {
            return Err(XQueueError::Validation(format!(
                "Invalid HTTP header name: {k}"
            )));
        }
        if FORBIDDEN_HEADERS.contains(&k.to_ascii_lowercase().as_str()) {
            return Err(XQueueError::Validation(format!(
                "Forbidden HTTP header name: {k}"
            )));
        }
        if v.len() > MAX_HANDLER_HEADER_VALUE_LEN || v.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0))
        {
            return Err(XQueueError::Validation(format!(
                "Invalid HTTP header value for \"{k}\""
            )));
        }
    }
    Ok(())
}

fn is_rfc7230_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
        )
}

/// Strip credentials, query, and fragment from a URL before returning/logging.
pub fn scrub_url_credentials(raw: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(raw) else {
        return "[invalid-url]".to_string();
    };
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.set_fragment(None);
    parsed.to_string()
}

/// Render optional JSON body template with `{{job.id}}`, `{{job.name}}`, `{{job.queue}}`, `{{job.data}}`.
pub fn render_body_template(
    template: &Value,
    job_id: &str,
    job_name: &str,
    queue: &str,
    job_data: &Value,
) -> Value {
    match template {
        Value::String(s) => {
            if s == "{{job.data}}" || s == "{{data}}" {
                return job_data.clone();
            }
            let data_str = serde_json::to_string(job_data).unwrap_or_else(|_| "null".into());
            let mut out = s
                .replace("{{job.id}}", job_id)
                .replace("{{jobId}}", job_id)
                .replace("{{job.name}}", job_name)
                .replace("{{name}}", job_name)
                .replace("{{job.queue}}", queue)
                .replace("{{queue}}", queue)
                .replace("{{job.data}}", &data_str)
                .replace("{{data}}", &data_str);
            if let Some(map) = job_data.as_object() {
                for (k, v) in map {
                    let needle = format!("{{{{data.{k}}}}}");
                    if out.contains(&needle) {
                        let repl = v.as_str().map(ToString::to_string).unwrap_or_else(|| v.to_string());
                        out = out.replace(&needle, &repl);
                    }
                }
            }
            Value::String(out)
        }
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|item| render_body_template(item, job_id, job_name, queue, job_data))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), render_body_template(v, job_id, job_name, queue, job_data)))
                .collect(),
        ),
        other => other.clone(),
    }
}
