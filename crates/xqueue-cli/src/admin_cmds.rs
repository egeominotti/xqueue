//! Administrative CLI verbs (`queue`, `dlq`, `cron`, `worker`, `webhook`, `rate-limit`, `concurrency`).

use crate::args::Cli;
use crate::client_cmds::send_cli_cmd;

pub async fn run_queue(
    cli: &Cli,
    action: &str,
    queue: Option<&str>,
    state: Option<&str>,
    limit: Option<usize>,
) -> i32 {
    let q = queue.unwrap_or("");
    let cmd = match action {
        "list" => serde_json::json!({ "cmd": "ListQueues" }),
        "pause" => serde_json::json!({ "cmd": "Pause", "queue": q }),
        "resume" => serde_json::json!({ "cmd": "Resume", "queue": q }),
        "drain" => serde_json::json!({ "cmd": "Drain", "queue": q }),
        "obliterate" => serde_json::json!({ "cmd": "Obliterate", "queue": q, "force": true }),
        "count" => serde_json::json!({ "cmd": "Count", "queue": q }),
        "counts" => serde_json::json!({ "cmd": "GetJobCounts", "queue": q }),
        "jobs" => serde_json::json!({
            "cmd": "GetJobs",
            "queue": q,
            "state": state,
            "limit": limit.unwrap_or(50)
        }),
        "clean" => serde_json::json!({
            "cmd": "Clean",
            "queue": q,
            "grace": 0,
            "state": state,
            "limit": limit
        }),
        other => {
            eprintln!("Unknown queue action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}

pub async fn run_dlq(cli: &Cli, action: &str, queue: &str, job_id: Option<&str>) -> i32 {
    let cmd = match action {
        "list" => serde_json::json!({ "cmd": "Dlq", "queue": queue }),
        "stats" => serde_json::json!({ "cmd": "GetDlqStats", "queue": queue }),
        "retry" => serde_json::json!({ "cmd": "RetryDlq", "queue": queue, "jobId": job_id }),
        "purge" => serde_json::json!({ "cmd": "PurgeDlq", "queue": queue }),
        other => {
            eprintln!("Unknown dlq action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}

pub async fn run_cron(
    cli: &Cli,
    action: &str,
    name: Option<&str>,
    queue: Option<&str>,
    schedule: Option<&str>,
    every: Option<i64>,
) -> i32 {
    let cmd = match action {
        "list" => serde_json::json!({ "cmd": "CronList" }),
        "get" => serde_json::json!({ "cmd": "CronGet", "name": name }),
        "delete" => serde_json::json!({ "cmd": "CronDelete", "name": name }),
        "add" => serde_json::json!({
            "cmd": "Cron",
            "name": name,
            "queue": queue,
            "schedule": schedule,
            "repeatEvery": every,
            "data": {}
        }),
        other => {
            eprintln!("Unknown cron action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}

pub async fn run_worker(cli: &Cli, action: &str) -> i32 {
    if action == "list" {
        send_cli_cmd(cli, serde_json::json!({ "cmd": "ListWorkers" })).await
    } else {
        eprintln!("Unknown worker action '{action}'");
        2
    }
}

pub async fn run_webhook(cli: &Cli, action: &str, url: Option<&str>, id: Option<&str>) -> i32 {
    let cmd = match action {
        "list" => serde_json::json!({ "cmd": "ListWebhooks" }),
        "add" => serde_json::json!({
            "cmd": "AddWebhook",
            "url": url,
            "events": ["job.completed", "job.failed"]
        }),
        "remove" => serde_json::json!({ "cmd": "RemoveWebhook", "webhookId": id }),
        other => {
            eprintln!("Unknown webhook action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}

pub async fn run_rate_limit(
    cli: &Cli,
    action: &str,
    queue: &str,
    limit: Option<u64>,
    duration: Option<i64>,
) -> i32 {
    let cmd = match action {
        "set" => serde_json::json!({
            "cmd": "RateLimit",
            "queue": queue,
            "limit": limit.unwrap_or(100),
            "duration": duration
        }),
        "clear" => serde_json::json!({ "cmd": "RateLimitClear", "queue": queue }),
        other => {
            eprintln!("Unknown rate-limit action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}

pub async fn run_concurrency(cli: &Cli, action: &str, queue: &str, limit: Option<usize>) -> i32 {
    let cmd = match action {
        "set" => serde_json::json!({
            "cmd": "SetConcurrency",
            "queue": queue,
            "limit": limit.unwrap_or(10)
        }),
        "clear" => serde_json::json!({ "cmd": "ClearConcurrency", "queue": queue }),
        other => {
            eprintln!("Unknown concurrency action '{other}'");
            std::process::exit(2);
        }
    };
    send_cli_cmd(cli, cmd).await
}
