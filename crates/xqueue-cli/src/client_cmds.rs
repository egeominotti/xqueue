//! Network client CLI verbs (`healthcheck`, `health`, `push`, `pull`, `ack`, `fail`, `job`, `stats`, `metrics`, `ping`).

use crate::args::{Cli, resolve_client_opts, resolve_http_port};
use xqueue_client::ClientTransport;

pub struct PushParams<'a> {
    pub queue: &'a str,
    pub data: &'a str,
    pub name: &'a str,
    pub priority: f64,
    pub delay: i64,
    pub attempts: Option<u32>,
    pub job_id: Option<&'a str>,
    pub durable: bool,
}

pub async fn send_cli_cmd(cli: &Cli, cmd: serde_json::Value) -> i32 {
    let opts = resolve_client_opts(cli);
    let tr = match ClientTransport::connect_tcp(opts).await {
        Ok(t) => t,
        Err(e) => {
            eprintln!("Connection error: {e}");
            return 1;
        }
    };
    let res = match &tr {
        ClientTransport::Tcp(c) => c.send(cmd).await,
        ClientTransport::Embedded(_) => unreachable!(),
    };
    tr.close();
    match res {
        Ok(val) => {
            println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            0
        }
        Err(e) => {
            if cli.json {
                println!("{}", serde_json::json!({ "ok": false, "error": e.to_string() }));
            } else {
                eprintln!("Error: {e}");
            }
            1
        }
    }
}

pub async fn run_healthcheck(cli: &Cli) -> i32 {
    let raw_host = cli
        .host
        .clone()
        .or_else(|| std::env::var("XQUEUE_HOST").ok().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| "127.0.0.1".into());
    let bare = raw_host
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host.trim());
    let host_part = if bare.contains(':') {
        format!("[{bare}]")
    } else {
        bare.to_string()
    };
    let port = resolve_http_port(cli);
    let url = format!("http://{host_part}:{port}/health");
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Healthcheck client error: {e}");
            return 1;
        }
    };
    match client.get(&url).send().await {
        Ok(r) if r.status().is_success() => {
            if let Ok(txt) = r.text().await {
                println!("{txt}");
            }
            0
        }
        Ok(r) => {
            eprintln!("Unhealthy HTTP {}", r.status().as_u16());
            1
        }
        Err(e) => {
            eprintln!("Healthcheck failed: {e}");
            1
        }
    }
}

pub async fn run_push(cli: &Cli, params: PushParams<'_>) -> i32 {
    let payload: serde_json::Value =
        serde_json::from_str(params.data).unwrap_or_else(|_| serde_json::json!(params.data));
    let mut cmd = serde_json::json!({
        "cmd": "PUSH",
        "queue": params.queue,
        "name": params.name,
        "data": payload,
        "priority": params.priority,
        "delay": params.delay,
        "durable": params.durable,
    });
    if let Some(a) = params.attempts {
        cmd["maxAttempts"] = serde_json::json!(a);
    }
    if let Some(j) = params.job_id {
        cmd["jobId"] = serde_json::json!(j);
    }
    send_cli_cmd(cli, cmd).await
}

pub async fn run_pull(cli: &Cli, queue: &str, timeout: u64, owner: Option<&str>) -> i32 {
    let mut cmd = serde_json::json!({
        "cmd": "PULL",
        "queue": queue,
        "timeout": timeout,
        "detach": true,
    });
    if let Some(o) = owner {
        cmd["owner"] = serde_json::json!(o);
    }
    send_cli_cmd(cli, cmd).await
}

pub async fn run_ack(cli: &Cli, id: &str, result: Option<&str>, token: Option<&str>) -> i32 {
    let mut cmd = serde_json::json!({ "cmd": "ACK", "id": id });
    if let Some(r) = result {
        let v: serde_json::Value =
            serde_json::from_str(r).unwrap_or_else(|_| serde_json::json!(r));
        cmd["result"] = v;
    }
    if let Some(t) = token {
        cmd["token"] = serde_json::json!(t);
    }
    send_cli_cmd(cli, cmd).await
}

pub async fn run_fail(cli: &Cli, id: &str, error: Option<&str>, token: Option<&str>) -> i32 {
    let mut cmd = serde_json::json!({ "cmd": "FAIL", "id": id });
    if let Some(e) = error {
        cmd["error"] = serde_json::json!(e);
    }
    if let Some(t) = token {
        cmd["token"] = serde_json::json!(t);
    }
    send_cli_cmd(cli, cmd).await
}

pub async fn run_job(cli: &Cli, action: &str, id: &str, value: Option<&str>) -> i32 {
    let cmd = match action {
        "get" => serde_json::json!({ "cmd": "GetJob", "id": id }),
        "state" => serde_json::json!({ "cmd": "GetState", "id": id }),
        "result" => serde_json::json!({ "cmd": "GetResult", "id": id }),
        "cancel" => serde_json::json!({ "cmd": "Cancel", "id": id }),
        "promote" => serde_json::json!({ "cmd": "Promote", "id": id }),
        "discard" => serde_json::json!({ "cmd": "Discard", "id": id }),
        "logs" => serde_json::json!({ "cmd": "GetLogs", "id": id }),
        "wait" => serde_json::json!({ "cmd": "WaitJob", "id": id }),
        "priority" => serde_json::json!({
            "cmd": "ChangePriority",
            "id": id,
            "priority": value.and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0)
        }),
        other => {
            eprintln!("Unknown job action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}
