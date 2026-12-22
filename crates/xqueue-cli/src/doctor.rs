//! `xqueue doctor [--deep] [--json]` operational self-diagnostics.

use xqueue_client::{AddJobOptions, ClientTransport, ConnectionOptions, Queue};
use xqueue_core::now_ms;

#[derive(Debug, Clone)]
pub struct DoctorOptions {
    pub host: String,
    pub tcp_port: u16,
    pub http_port: u16,
    pub token: Option<String>,
    pub socket: Option<std::path::PathBuf>,
    pub deep: bool,
    pub json: bool,
}

pub async fn run_doctor(opts: DoctorOptions) -> i32 {
    let start = now_ms();
    let mut checks = Vec::new();
    let mut all_ok = true;

    // 1. TCP v3 connectivity + Ping + Hello
    let tcp_res = ClientTransport::connect_tcp(ConnectionOptions {
        host: opts.host.clone(),
        port: opts.tcp_port,
        socket_path: opts.socket.clone(),
        token: opts.token.clone(),
        connect_timeout_ms: 3_000,
        command_timeout_ms: 3_000,
        auto_reconnect: false,
        ..Default::default()
    })
    .await;

    let mut transport_opt = None;
    match tcp_res {
        Ok(tr) => {
            let ping_ok = match &tr {
                ClientTransport::Tcp(c) => c.send(serde_json::json!({ "cmd": "Ping" })).await.is_ok(),
                ClientTransport::Embedded(_) => true,
            };
            checks.push(serde_json::json!({
                "name": "tcp_protocol_v3",
                "ok": ping_ok,
                "detail": format!("{}:{}", opts.host, opts.tcp_port),
            }));
            if !ping_ok {
                all_ok = false;
            }
            transport_opt = Some(tr);
        }
        Err(e) => {
            all_ok = false;
            checks.push(serde_json::json!({
                "name": "tcp_protocol_v3",
                "ok": false,
                "error": e.to_string(),
            }));
        }
    }

    // 2. HTTP /health endpoint
    let http_url = format!("http://{}:{}/health", opts.host, opts.http_port);
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match client.get(&http_url).send().await {
        Ok(r) if r.status().is_success() => {
            let body: serde_json::Value = r.json().await.unwrap_or_default();
            let healthy = body.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
            if !healthy {
                all_ok = false;
            }
            checks.push(serde_json::json!({
                "name": "http_health",
                "ok": healthy,
                "status": body.get("status"),
                "version": body.get("version"),
            }));
        }
        Ok(r) => {
            all_ok = false;
            checks.push(serde_json::json!({
                "name": "http_health",
                "ok": false,
                "status": r.status().as_u16(),
            }));
        }
        Err(e) => {
            all_ok = false;
            checks.push(serde_json::json!({
                "name": "http_health",
                "ok": false,
                "error": e.to_string(),
            }));
        }
    }

    // 3. StorageStatus check
    if let Some(ClientTransport::Tcp(ref c)) = transport_opt {
        match c.send(serde_json::json!({ "cmd": "StorageStatus" })).await {
            Ok(st) => {
                let degraded = st.pointer("/data/diskFull").and_then(|v| v.as_bool()).unwrap_or(false)
                    || st.pointer("/data/error").is_some_and(|v| !v.is_null());
                if degraded {
                    all_ok = false;
                }
                checks.push(serde_json::json!({
                    "name": "storage_status",
                    "ok": !degraded,
                    "detail": st.get("data"),
                }));
            }
            Err(e) => {
                all_ok = false;
                checks.push(serde_json::json!({
                    "name": "storage_status",
                    "ok": false,
                    "error": e.to_string(),
                }));
            }
        }
    }

    // 4. Deep synthetic round-trip check (`PUSH -> PULL -> ACK -> Obliterate`)
    if opts.deep {
        if let Some(ref tr) = transport_opt {
            let probe_q = format!("__xqueue_doctor_{}", &xqueue_core::generate_uuid_v7_string()[..8]);
            let q = Queue::new(&probe_q, tr.clone());
            let roundtrip_ok = async {
                let jid = q
                    .add("probe", serde_json::json!({ "ts": now_ms() }), AddJobOptions::default())
                    .await?;
                if let ClientTransport::Tcp(c) = tr {
                    let pulled = c
                        .send(serde_json::json!({
                            "cmd": "PULL",
                            "queue": probe_q,
                            "owner": "doctor",
                            "timeout": 1000
                        }))
                        .await?;
                    let tok = pulled.get("token").and_then(|v| v.as_str());
                    c.send(serde_json::json!({
                        "cmd": "ACK",
                        "id": jid,
                        "token": tok,
                        "result": { "ok": true }
                    }))
                    .await?;
                }
                q.obliterate(true).await?;
                Ok::<(), xqueue_core::XQueueError>(())
            }
            .await;
            match roundtrip_ok {
                Ok(()) => checks.push(serde_json::json!({
                    "name": "deep_roundtrip",
                    "ok": true,
                    "detail": "PUSH -> PULL -> ACK -> Obliterate verified",
                })),
                Err(e) => {
                    all_ok = false;
                    checks.push(serde_json::json!({
                        "name": "deep_roundtrip",
                        "ok": false,
                        "error": e.to_string(),
                    }));
                }
            }
        }
    }

    if let Some(tr) = transport_opt {
        tr.close();
    }

    let elapsed_ms = now_ms().saturating_sub(start);
    let report = serde_json::json!({
        "ok": all_ok,
        "elapsedMs": elapsed_ms,
        "checks": checks,
    });

    if opts.json {
        println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
    } else {
        println!(
            "xqueue doctor: {} ({elapsed_ms}ms)",
            if all_ok { "HEALTHY" } else { "ISSUES DETECTED" }
        );
        for c in report["checks"].as_array().into_iter().flatten() {
            let icon = if c["ok"].as_bool().unwrap_or(false) { "PASS" } else { "FAIL" };
            println!("  [{icon}] {}", c["name"].as_str().unwrap_or("check"));
        }
    }
    if all_ok { 0 } else { 1 }
}
