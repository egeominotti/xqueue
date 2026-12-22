//! MCP server runtime configuration, exact oracle env parsing (`BUNQUEUE_MCP_HTTP_*`,
//! `BUNQUEUE_MCP_PROFILE=agent`, `BUNQUEUE_MCP_TOOLSETS=dynamic`, `BUNQUEUE_MCP_CONFIRM`),
//! and fail-closed binding/allowlist validation.

use super::ALL_TOOLSETS;
use super::config_parse::{
    get_trimmed, normalize_bind_host, normalize_host_entry, normalize_origin, normalize_path,
    parse_pos_u64, parse_pos_usize, parse_toolsets_env, split_csv,
};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::path::PathBuf;
use xqueue_core::error::{XQueueError, XResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpTransport {
    Stdio,
    Http,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmMode {
    Off,
    Destructive,
}

#[derive(Debug, Clone)]
pub struct McpConfig {
    pub transport: McpTransport,
    pub host: String,
    pub port: u16,
    pub path: String,
    pub auth_token: Option<String>,
    pub auth_tokens: Vec<String>,
    pub allowed_hosts: Vec<String>,
    pub allowed_origins: Vec<String>,
    pub profile: Option<String>,
    pub enabled_toolsets: HashSet<String>,
    pub dynamic_toolsets: bool,
    pub confirm_mode: ConfirmMode,
    pub workflow_db: Option<PathBuf>,
    pub max_sessions: usize,
    pub session_ttl_ms: u64,
    pub max_body_bytes: usize,
    pub allow_private_handlers: bool,
    pub broker_host: String,
    pub broker_port: u16,
    pub broker_token: Option<String>,
    pub broker_socket: Option<PathBuf>,
}

impl Default for McpConfig {
    fn default() -> Self {
        let enabled_toolsets = ALL_TOOLSETS.iter().map(|(k, _)| (*k).to_string()).collect();
        Self {
            transport: McpTransport::Stdio,
            host: "127.0.0.1".to_string(),
            port: 6791,
            path: "/mcp".to_string(),
            auth_token: None,
            auth_tokens: Vec::new(),
            allowed_hosts: Vec::new(),
            allowed_origins: Vec::new(),
            profile: None,
            enabled_toolsets,
            dynamic_toolsets: false,
            confirm_mode: ConfirmMode::Off,
            workflow_db: None,
            max_sessions: 100,
            session_ttl_ms: 30 * 60 * 1000,
            max_body_bytes: 4 * 1024 * 1024,
            allow_private_handlers: false,
            broker_host: "127.0.0.1".to_string(),
            broker_port: 6789,
            broker_token: None,
            broker_socket: None,
        }
    }
}

impl McpConfig {
    pub fn from_env() -> XResult<Self> {
        let vars: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&vars)
    }

    pub fn from_env_map(vars: &HashMap<String, String>) -> XResult<Self> {
        let mut cfg = Self::default();
        let is_agent = match get_trimmed(vars, "BUNQUEUE_MCP_PROFILE") {
            Some(p) if p.eq_ignore_ascii_case("agent") => {
                cfg.profile = Some("agent".into());
                true
            }
            Some(_) => {
                return Err(XQueueError::Validation(
                    "BUNQUEUE_MCP_PROFILE must be \"agent\" when set".into(),
                ));
            }
            None => false,
        };

        if let Some(t) = get_trimmed(vars, "BUNQUEUE_MCP_TRANSPORT") {
            match t.to_ascii_lowercase().as_str() {
                "stdio" => cfg.transport = McpTransport::Stdio,
                "http" => cfg.transport = McpTransport::Http,
                other => {
                    return Err(XQueueError::Validation(format!(
                        "BUNQUEUE_MCP_TRANSPORT must be stdio or http (got \"{other}\")"
                    )));
                }
            }
        }
        Self::parse_http_env(vars, &mut cfg)?;

        let raw_toolsets = vars
            .get("BUNQUEUE_MCP_TOOLSETS")
            .map(String::as_str)
            .or(if is_agent { Some("dynamic") } else { None });
        if let Some(ts) = raw_toolsets {
            parse_toolsets_env(ts, &mut cfg)?;
        }
        if let Some(dyn_ts) = get_trimmed(vars, "BUNQUEUE_MCP_DYNAMIC_TOOLSETS") {
            cfg.dynamic_toolsets = matches!(dyn_ts, "true" | "1");
        }

        let raw_confirm = vars
            .get("BUNQUEUE_MCP_CONFIRM")
            .map(String::as_str)
            .or(if is_agent { Some("destructive") } else { None });
        if let Some(c) = raw_confirm {
            match c.trim().to_ascii_lowercase().as_str() {
                "" | "off" => cfg.confirm_mode = ConfirmMode::Off,
                "destructive" | "1" => cfg.confirm_mode = ConfirmMode::Destructive,
                other => {
                    return Err(XQueueError::Validation(format!(
                        "BUNQUEUE_MCP_CONFIRM must be \"destructive\" or \"off\" (got \"{other}\")"
                    )));
                }
            }
        }

        Self::parse_broker_env(vars, &mut cfg);
        cfg.validate()?;
        Ok(cfg)
    }

    fn parse_http_env(vars: &HashMap<String, String>, cfg: &mut Self) -> XResult<()> {
        if let Some(h) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_HOST")
            .or_else(|| get_trimmed(vars, "BUNQUEUE_MCP_HOST"))
        {
            cfg.host = normalize_bind_host(h)?;
        }
        if let Some(p) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_PORT")
            .or_else(|| get_trimmed(vars, "BUNQUEUE_MCP_PORT"))
        {
            cfg.port = p.parse::<u16>().map_err(|_| {
                XQueueError::Validation(format!(
                    "BUNQUEUE_MCP_HTTP_PORT must be an integer between 0 and 65535 (got \"{p}\")"
                ))
            })?;
        }
        if let Some(path) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_PATH")
            .or_else(|| get_trimmed(vars, "BUNQUEUE_MCP_PATH"))
        {
            cfg.path = normalize_path(path)?;
        }
        if let Some(raw_tok) = vars
            .get("BUNQUEUE_MCP_HTTP_TOKEN")
            .or_else(|| vars.get("BUNQUEUE_MCP_AUTH_TOKEN"))
            && !raw_tok.trim().is_empty()
        {
            let tokens = split_csv(raw_tok);
            if tokens.is_empty() {
                return Err(XQueueError::Validation(
                    "BUNQUEUE_MCP_HTTP_TOKEN is set but contains no token".into(),
                ));
            }
            cfg.auth_token = tokens.first().cloned();
            cfg.auth_tokens = tokens;
        }
        if let Some(v) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_MAX_SESSIONS") {
            cfg.max_sessions = parse_pos_usize("BUNQUEUE_MCP_HTTP_MAX_SESSIONS", v)?;
        }
        if let Some(v) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_SESSION_TTL_MS") {
            cfg.session_ttl_ms = parse_pos_u64("BUNQUEUE_MCP_HTTP_SESSION_TTL_MS", v)?;
        }
        if let Some(v) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS") {
            cfg.allowed_hosts = split_csv(v)
                .into_iter()
                .map(|s| normalize_host_entry(&s))
                .collect::<XResult<Vec<_>>>()?;
        }
        if let Some(v) = get_trimmed(vars, "BUNQUEUE_MCP_HTTP_ALLOWED_ORIGINS") {
            cfg.allowed_origins = split_csv(v)
                .into_iter()
                .map(|s| normalize_origin(&s))
                .collect::<XResult<Vec<_>>>()?;
        }
        Ok(())
    }

    fn parse_broker_env(vars: &HashMap<String, String>, cfg: &mut Self) {
        if let Some(wf) = get_trimmed(vars, "BUNQUEUE_MCP_WORKFLOW_DB") {
            cfg.workflow_db = Some(PathBuf::from(wf));
        }
        if let Some(allow) = get_trimmed(vars, "BUNQUEUE_MCP_ALLOW_PRIVATE_HANDLERS") {
            cfg.allow_private_handlers =
                matches!(allow.to_ascii_lowercase().as_str(), "1" | "true");
        }
        if let Some(h) =
            get_trimmed(vars, "BUNQUEUE_HOST").or_else(|| get_trimmed(vars, "XQUEUE_HOST"))
        {
            cfg.broker_host = h.to_string();
        }
        if let Some(p) = get_trimmed(vars, "BUNQUEUE_PORT")
            .or_else(|| get_trimmed(vars, "TCP_PORT"))
            .or_else(|| get_trimmed(vars, "XQUEUE_TCP_PORT"))
            && let Ok(port) = p.parse::<u16>()
        {
            cfg.broker_port = port;
        }
        if let Some(tok) = get_trimmed(vars, "BUNQUEUE_TOKEN")
            .or_else(|| get_trimmed(vars, "XQUEUE_TOKEN"))
            .or_else(|| get_trimmed(vars, "AUTH_TOKENS"))
            && let Some(first) = tok.split(',').map(str::trim).find(|s| !s.is_empty())
        {
            cfg.broker_token = Some(first.to_string());
        }
        if let Some(sp) = get_trimmed(vars, "TCP_SOCKET_PATH") {
            cfg.broker_socket = Some(PathBuf::from(sp));
        }
    }

    /// All configured Bearer tokens (merges `auth_tokens` and legacy single `auth_token`).
    pub fn effective_auth_tokens(&self) -> Vec<String> {
        let mut out = Vec::new();
        for t in &self.auth_tokens {
            let trimmed = t.trim();
            if !trimmed.is_empty() && !out.iter().any(|x| x == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        if let Some(ref single) = self.auth_token {
            let trimmed = single.trim();
            if !trimmed.is_empty() && !out.iter().any(|x| x == trimmed) {
                out.push(trimmed.to_string());
            }
        }
        out
    }

    /// Fail-closed validation matching `transportConfig.ts:80-115`.
    pub fn validate(&self) -> XResult<()> {
        if self.max_sessions == 0 {
            return Err(XQueueError::Validation(
                "BUNQUEUE_MCP_HTTP_MAX_SESSIONS must be a positive integer".into(),
            ));
        }
        if self.session_ttl_ms == 0 {
            return Err(XQueueError::Validation(
                "BUNQUEUE_MCP_HTTP_SESSION_TTL_MS must be a positive integer".into(),
            ));
        }
        let _ = normalize_path(&self.path)?;
        let tokens = self.effective_auth_tokens();
        for tok in &tokens {
            if tok.bytes().any(|b| b <= 0x20 || b == 0x7f) {
                return Err(XQueueError::Validation(
                    "BUNQUEUE_MCP_HTTP_TOKEN entries must not contain whitespace or control characters"
                        .into(),
                ));
            }
        }
        if self.transport == McpTransport::Http && !is_loopback_host(&self.host) && tokens.is_empty()
        {
            return Err(XQueueError::Validation(format!(
                "Refusing to serve MCP over HTTP on non-loopback host '{}' without authentication: set BUNQUEUE_MCP_HTTP_TOKEN, or bind 127.0.0.1",
                self.host
            )));
        }
        Ok(())
    }
}

pub fn is_loopback_host(host: &str) -> bool {
    let h = host.trim().trim_matches(|c| c == '[' || c == ']');
    if h.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match h.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4.is_loopback(),
        Ok(IpAddr::V6(v6)) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        Err(_) => false,
    }
}
