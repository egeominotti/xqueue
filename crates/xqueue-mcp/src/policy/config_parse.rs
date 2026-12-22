//! Validation & parsing helpers for `McpConfig` (hosts, origins, paths, toolsets, integers).

use super::{ALL_TOOLSETS, McpConfig};
use std::collections::{HashMap, HashSet};
use xqueue_core::error::{XQueueError, XResult};

pub(super) fn get_trimmed<'a>(vars: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    vars.get(key).map(|s| s.trim()).filter(|s| !s.is_empty())
}

pub(super) fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

pub(super) fn parse_pos_usize(name: &str, raw: &str) -> XResult<usize> {
    raw.parse::<usize>().ok().filter(|&n| n >= 1).ok_or_else(|| {
        XQueueError::Validation(format!("{name} must be a positive integer (got \"{raw}\")"))
    })
}

pub(super) fn parse_pos_u64(name: &str, raw: &str) -> XResult<u64> {
    raw.parse::<u64>().ok().filter(|&n| n >= 1).ok_or_else(|| {
        XQueueError::Validation(format!("{name} must be a positive integer (got \"{raw}\")"))
    })
}

pub(super) fn parse_toolsets_env(raw: &str, cfg: &mut McpConfig) -> XResult<()> {
    let low = raw.trim().to_ascii_lowercase();
    if low.is_empty() || low == "all" {
        cfg.dynamic_toolsets = false;
        cfg.enabled_toolsets = ALL_TOOLSETS.iter().map(|(k, _)| (*k).to_string()).collect();
        return Ok(());
    }
    let valid: HashSet<&str> = ALL_TOOLSETS.iter().map(|(k, _)| *k).collect();
    let mut dynamic = false;
    let mut selected = HashSet::new();
    let mut unknown = Vec::new();
    for part in low.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if part == "dynamic" {
            dynamic = true;
        } else if valid.contains(part) {
            selected.insert(part.to_string());
        } else {
            unknown.push(part.to_string());
        }
    }
    if !unknown.is_empty() {
        return Err(XQueueError::Validation(format!(
            "Unknown BUNQUEUE_MCP_TOOLSETS value(s): {}",
            unknown.join(", ")
        )));
    }
    if !dynamic && selected.is_empty() {
        return Err(XQueueError::Validation(
            "BUNQUEUE_MCP_TOOLSETS lists no toolset".into(),
        ));
    }
    cfg.dynamic_toolsets = dynamic;
    cfg.enabled_toolsets = selected;
    Ok(())
}

pub(super) fn normalize_bind_host(raw: &str) -> XResult<String> {
    let host = raw.trim().trim_start_matches('[').trim_end_matches(']');
    let valid_chars = !host.is_empty()
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b':' | b'-'));
    if !valid_chars || host.split(':').count() == 2 {
        return Err(XQueueError::Validation(format!(
            "BUNQUEUE_MCP_HTTP_HOST must be a hostname or IP address (got \"{raw}\")"
        )));
    }
    Ok(host.to_string())
}

pub(super) fn normalize_path(raw: &str) -> XResult<String> {
    let p = raw.trim();
    if !p.starts_with('/') || p.chars().any(|c| c.is_whitespace() || c == '?' || c == '#') {
        return Err(XQueueError::Validation(format!(
            "BUNQUEUE_MCP_HTTP_PATH must start with \"/\" and contain no query or fragment (got \"{raw}\")"
        )));
    }
    if p.len() > 1 {
        let stripped = p.trim_end_matches('/');
        Ok(if stripped.is_empty() {
            "/".into()
        } else {
            stripped.into()
        })
    } else {
        Ok(p.to_string())
    }
}

pub fn normalize_host_entry(raw: &str) -> XResult<String> {
    let entry = raw.trim().to_ascii_lowercase();
    if entry.is_empty() || entry.contains("://") || entry.contains('/') {
        return Err(XQueueError::Validation(format!(
            "BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS entries must be host or host:port, not URLs (got \"{raw}\")"
        )));
    }
    let (host_part, port_part) = if let Some(rest) = entry.strip_prefix('[') {
        let Some((ip, after)) = rest.split_once(']') else {
            return Err(XQueueError::Validation(format!("Invalid allowed host \"{raw}\"")));
        };
        let port = after.strip_prefix(':');
        if !after.is_empty() && port.is_none() {
            return Err(XQueueError::Validation(format!("Invalid allowed host \"{raw}\"")));
        }
        (ip, port)
    } else if let Some((h, p)) = entry.rsplit_once(':') {
        (h, Some(p))
    } else {
        (entry.as_str(), None)
    };
    if host_part.is_empty()
        || !host_part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b':' | b'-'))
    {
        return Err(XQueueError::Validation(format!("Invalid allowed host \"{raw}\"")));
    }
    if let Some(p) = port_part
        && p.parse::<u16>().is_err()
    {
        return Err(XQueueError::Validation(format!(
            "Invalid port in allowed host \"{raw}\""
        )));
    }
    Ok(entry)
}

pub fn normalize_origin(raw: &str) -> XResult<String> {
    let url = url::Url::parse(raw.trim()).map_err(|_| {
        XQueueError::Validation(format!(
            "BUNQUEUE_MCP_HTTP_ALLOWED_ORIGINS entries must be origins such as https://app.example.com (got \"{raw}\")"
        ))
    })?;
    let bare = url.path() == "/" && url.query().is_none() && url.fragment().is_none();
    if !bare || !matches!(url.scheme(), "http" | "https") {
        return Err(XQueueError::Validation(format!(
            "BUNQUEUE_MCP_HTTP_ALLOWED_ORIGINS entries must be bare http(s) origins (got \"{raw}\")"
        )));
    }
    Ok(url.origin().ascii_serialization().to_ascii_lowercase())
}
