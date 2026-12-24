//! Background tokio HTTP worker loop with DNS-pinned SSRF-validated HTTP dispatch.

use super::http_handler::HttpHandlerSpec;
use super::http_ssrf::{render_body_template, validate_handler_url, validate_ip};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::watch;
use xqueue_client::ClientTransport;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::XResult;
use xqueue_core::{CompactJobId, PullOptions};

pub const MAX_HANDLER_RESPONSE_BYTES: usize = 1024 * 1024;

pub(super) async fn run_handler_loop(
    transport: ClientTransport,
    spec: HttpHandlerSpec,
    owner: String,
    allow_private: bool,
    mut stop_rx: watch::Receiver<bool>,
) {
    let lock_ttl = (spec.timeout_ms as i64).saturating_add(15_000).max(30_000);
    loop {
        if *stop_rx.borrow() {
            break;
        }
        let pulled = tokio::select! {
            _ = stop_rx.changed() => break,
            res = pull_one(&transport, &spec.queue, &owner, lock_ttl) => res,
        };
        let Ok(Some((job_id, job_name, job_data, token))) = pulled else {
            tokio::select! {
                _ = stop_rx.changed() => break,
                _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
            }
        };
        match dispatch_http(&spec, &job_id, &job_name, &job_data, allow_private).await {
            Ok(result) => {
                let _ = ack_one(&transport, &job_id, token.as_deref(), result).await;
            }
            Err(err) => {
                let _ = fail_one(&transport, &job_id, token.as_deref(), &err).await;
            }
        }
    }
}

async fn pull_one(
    transport: &ClientTransport,
    queue: &str,
    owner: &str,
    lock_ttl: i64,
) -> XResult<Option<(String, String, Value, Option<String>)>> {
    match transport {
        ClientTransport::Embedded(b) => {
            let opts = PullOptions {
                timeout_ms: 250,
                owner: Some(owner.to_string()),
                lock_ttl_ms: Some(lock_ttl),
                ..Default::default()
            };
            Ok(b.pull(queue, opts).await?.map(|(j, tok)| {
                (
                    j.id.to_string(),
                    j.name,
                    msgpack_bytes_to_json(&j.data_msgpack),
                    tok,
                )
            }))
        }
        ClientTransport::Tcp(c) => {
            let r = c
                .send(json!({
                    "cmd": "PULL",
                    "queue": queue,
                    "timeout": 250,
                    "owner": owner,
                    "lockTtl": lock_ttl,
                }))
                .await?;
            let Some(job) = r.get("job").filter(|v| !v.is_null()) else {
                return Ok(None);
            };
            let id = job.get("id").and_then(Value::as_str).unwrap_or("").to_string();
            let name = job
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("default")
                .to_string();
            let data = job.get("data").cloned().unwrap_or(Value::Null);
            let tok = r.get("token").and_then(Value::as_str).map(ToString::to_string);
            Ok(if id.is_empty() {
                None
            } else {
                Some((id, name, data, tok))
            })
        }
    }
}

async fn ack_one(
    transport: &ClientTransport,
    job_id: &str,
    token: Option<&str>,
    result: Value,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            let mp = encode_js_safe_value(&json_to_rmpv(&result))
                .ok()
                .map(Vec::into_boxed_slice);
            b.ack(&CompactJobId::from_str_smart(job_id), mp, token, None)
                .await?;
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = json!({ "cmd": "ACK", "id": job_id, "result": result });
            if let Some(t) = token {
                cmd["token"] = json!(t);
            }
            c.send(cmd).await?;
        }
    }
    Ok(())
}

async fn fail_one(
    transport: &ClientTransport,
    job_id: &str,
    token: Option<&str>,
    err: &str,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            b.fail(
                &CompactJobId::from_str_smart(job_id),
                Some(err.to_string()),
                token,
                false,
                None,
                None,
                None,
            )
            .await?;
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = json!({ "cmd": "FAIL", "id": job_id, "error": err });
            if let Some(t) = token {
                cmd["token"] = json!(t);
            }
            c.send(cmd).await?;
        }
    }
    Ok(())
}

async fn dispatch_http(
    spec: &HttpHandlerSpec,
    job_id: &str,
    job_name: &str,
    job_data: &Value,
    allow_private: bool,
) -> Result<Value, String> {
    let parsed = validate_handler_url(&spec.url, allow_private).map_err(|e| e.to_string())?;
    let host = parsed.host_str().ok_or_else(|| "Missing host".to_string())?;
    let bare_host = host.trim_start_matches('[').trim_end_matches(']');
    let port = parsed.port_or_known_default().unwrap_or(80);
    let literal_ip = bare_host.parse::<std::net::IpAddr>().ok();
    let addrs: Vec<SocketAddr> = match literal_ip {
        Some(ip) => vec![SocketAddr::new(ip, port)],
        None => tokio::net::lookup_host((bare_host, port))
            .await
            .map_err(|e| format!("DNS resolution failed for {bare_host}: {e}"))?
            .collect(),
    };
    if addrs.is_empty() {
        return Err(format!("DNS returned no addresses for {bare_host}"));
    }
    if !allow_private {
        for addr in &addrs {
            validate_ip(addr.ip()).map_err(|m| m.to_string())?;
        }
    }
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_millis(spec.timeout_ms));
    if literal_ip.is_none() {
        builder = builder.resolve(bare_host, addrs[0]);
    }
    let client = builder
        .build()
        .map_err(|e| format!("HTTP client build failed: {e}"))?;

    let method = reqwest::Method::from_bytes(spec.method.as_bytes()).map_err(|e| e.to_string())?;
    let mut req = client
        .request(method, spec.url.clone())
        .header("content-type", "application/json");
    for (k, v) in &spec.headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if spec.method != "GET" && spec.method != "DELETE" {
        let payload = match &spec.body {
            Some(tpl) => render_body_template(tpl, job_id, job_name, &spec.queue, job_data),
            None => job_data.clone(),
        };
        req = req.json(&payload);
    }

    let mut resp = req
        .send()
        .await
        .map_err(|e| format!("HTTP request failed: {e}"))?;
    let status = resp.status().as_u16();
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if resp.content_length().is_some_and(|n| n > MAX_HANDLER_RESPONSE_BYTES as u64) {
        return Err(format!(
            "HTTP response body exceeded {MAX_HANDLER_RESPONSE_BYTES} bytes"
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("Failed reading body: {e}"))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_HANDLER_RESPONSE_BYTES {
            return Err(format!(
                "HTTP response body exceeded {MAX_HANDLER_RESPONSE_BYTES} bytes"
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let res_body: Value = if ct.contains("json") && !text.is_empty() {
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    } else {
        Value::String(text)
    };
    if !(200..300).contains(&status) {
        let msg = res_body
            .as_str()
            .map(ToString::to_string)
            .unwrap_or_else(|| res_body.to_string());
        return Err(format!("HTTP {status}: {msg}"));
    }
    Ok(json!({ "status": status, "body": res_body }))
}
