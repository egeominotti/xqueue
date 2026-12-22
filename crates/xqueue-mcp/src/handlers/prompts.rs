//! Live-data operational MCP prompts matching `src/mcp/prompts.ts`.

use super::{McpContext, arg_str};
use serde_json::{Map, Value, json};
use xqueue_client::Queue;
use xqueue_core::JobCounts;
use xqueue_core::error::{XQueueError, XResult};

const MAX_QUEUES_IN_REPORT: usize = 50;
const MAX_PROMPT_BYTES: usize = 65_536;

fn total_jobs(c: &JobCounts) -> u64 {
    c.waiting + c.prioritized + c.delayed + c.active + c.completed + c.failed + c.paused + c.waiting_children
}

fn pretty(v: &Value) -> String {
    serde_json::to_string_pretty(v).unwrap_or_default()
}

fn bound_prompt(text: String) -> String {
    if text.len() <= MAX_PROMPT_BYTES {
        return text;
    }
    let mut cut = MAX_PROMPT_BYTES - 256;
    while cut > 0 && !text.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}\n\n[truncated: prompt byte budget exceeded]", &text[..cut])
}

fn prompt_reply(description: impl Into<String>, text: String) -> Value {
    json!({
        "description": description.into(),
        "messages": [{ "role": "user", "content": { "type": "text", "text": bound_prompt(text) } }]
    })
}

impl McpContext {
    /// List all 3 operational prompts matching `src/mcp/prompts.ts`.
    pub fn list_prompts(&self) -> Vec<Value> {
        vec![
            json!({
                "name": "bunqueue_health_report",
                "description": "Generate a comprehensive health report for the bunqueue server with severity levels (OK/WARNING/CRITICAL).",
                "arguments": []
            }),
            json!({
                "name": "bunqueue_debug_queue",
                "description": "Deep diagnostic of a specific queue: job counts, pause status, DLQ entries, active jobs, and priority distribution.",
                "arguments": [{ "name": "queue", "description": "Queue name to debug", "required": true }]
            }),
            json!({
                "name": "bunqueue_incident_response",
                "description": "Incident response playbook: identifies backed-up queues, checks worker health, provides step-by-step triage for \"jobs not processing\".",
                "arguments": [{ "name": "queue", "description": "Specific queue to investigate (omit to check all)", "required": false }]
            }),
        ]
    }

    /// Fetch LIVE broker data for health, failure debugging, and incident response prompts.
    pub async fn get_prompt(&self, name: &str, args: &Map<String, Value>) -> XResult<Value> {
        match name {
            "bunqueue_health_report" | "bunqueue_health_check" => self.prompt_health_report().await,
            "bunqueue_debug_queue" | "bunqueue_debug_failures" => self.prompt_debug_queue(args).await,
            "bunqueue_incident_response" => self.prompt_incident_response(args).await,
            other => Err(XQueueError::NotFound(format!("Unknown prompt: '{other}'"))),
        }
    }

    async fn queue_limits_json(&self, q: &str) -> Value {
        let mut la = Map::new();
        la.insert("queue".into(), json!(q));
        self.dispatch_dlq_limits("bunqueue_get_queue_limits", &la)
            .await
            .and_then(Result::ok)
            .unwrap_or(Value::Null)
    }

    async fn prompt_health_report(&self) -> XResult<Value> {
        let stats = self.send_broker_cmd(json!({ "cmd": "Stats" })).await.unwrap_or_else(|e| json!({ "error": e.to_string() }));
        let storage = self.send_broker_cmd(json!({ "cmd": "StorageStatus" })).await.unwrap_or_else(|e| json!({ "error": e.to_string() }));
        let queues = self.list_queue_names().await.unwrap_or_default();
        let workers = self.send_broker_cmd(json!({ "cmd": "ListWorkers" })).await.unwrap_or_else(|_| json!({ "workers": [] }));
        let crons = self.send_broker_cmd(json!({ "cmd": "CronList" })).await.unwrap_or_else(|_| json!({ "crons": [] }));
        let memory = self
            .dispatch_monitoring("bunqueue_get_memory_stats", &Map::new(), &Default::default())
            .await
            .and_then(Result::ok)
            .unwrap_or(Value::Null);

        let mut details = Vec::new();
        for q in queues.iter().take(MAX_QUEUES_IN_REPORT) {
            let qh = Queue::new(q, self.transport.clone());
            let counts = qh.get_job_counts().await.unwrap_or_default();
            let paused = qh.is_paused().await.unwrap_or(false);
            let limits = self.queue_limits_json(q).await;
            details.push(json!({
                "name": q, "counts": counts, "total": total_jobs(&counts), "paused": paused, "limits": limits
            }));
        }
        let text = format!(
            "Analyze the following live bunqueue server health data (OK/WARNING/CRITICAL).\n\n\
            ## System Stats\n{}\n\n## Storage Status\n{}\n\n## Queue Details ({} of {} queues)\n{}\n\n\
            ## Workers\n{}\n\n## Cron Jobs\n{}\n\n## Memory Stats\n{}\n\n\
            ---\nProduce sections: 1. Overall Health, 2. Storage, 3. Queues, 4. Workers, 5. Memory, 6. Cron Jobs, 7. Recommendations.",
            pretty(&stats), pretty(&storage), details.len(), queues.len(),
            pretty(&Value::Array(details)), pretty(&workers), pretty(&crons), pretty(&memory),
        );
        Ok(prompt_reply("Comprehensive bunqueue server health report", text))
    }

    async fn prompt_debug_queue(&self, args: &Map<String, Value>) -> XResult<Value> {
        let Some(queue) = arg_str(args, "queue").filter(|s| !s.is_empty()) else {
            return self.prompt_debug_all_dlq().await;
        };
        let qh = Queue::new(queue, self.transport.clone());
        let counts = qh.get_job_counts().await.unwrap_or_default();
        let paused = qh.is_paused().await.unwrap_or(false);
        let dlq_stats = qh.get_dlq_stats().await.unwrap_or_default();
        let mut dlq_args = Map::new();
        dlq_args.insert("queue".into(), json!(queue));
        dlq_args.insert("limit".into(), json!(10));
        let dlq_page = self.handle_get_dlq(&dlq_args).await.unwrap_or_else(|_| json!({ "entries": [] }));

        let mut active_args = Map::new();
        active_args.insert("queue".into(), json!(queue));
        active_args.insert("state".into(), json!("active"));
        active_args.insert("limit".into(), json!(10));
        let active_page = self
            .dispatch_queues("bunqueue_list_jobs_page", &active_args)
            .await
            .and_then(Result::ok)
            .unwrap_or_else(|| json!({ "jobs": [], "count": 0 }));

        let mut q_args = Map::new();
        q_args.insert("queue".into(), json!(queue));
        let priorities = self
            .dispatch_queues("bunqueue_get_counts_per_priority", &q_args)
            .await
            .and_then(Result::ok)
            .unwrap_or(Value::Null);
        let limits = self.queue_limits_json(queue).await;

        let text = format!(
            "Analyze the following live diagnostic data for bunqueue queue \"{queue}\".\n\n\
            ## Job State Breakdown (total: {})\n{}\n\n## Queue Status\n- Paused: {paused}\n\n\
            ## Queue Limits\n{}\n\n## Active Jobs\n{}\n\n## Dead Letter Queue ({} entries)\n{}\n{}\n\n\
            ## Priority Distribution\n{}\n\n\
            ---\nAnalyze: 1. Queue Health, 2. Backlog, 3. Failures/DLQ, 4. Stuck Jobs, 5. Priorities, 6. Recommendations.",
            total_jobs(&counts), pretty(&serde_json::to_value(&counts).unwrap_or_default()),
            pretty(&limits), pretty(&active_page), dlq_stats.total,
            pretty(&serde_json::to_value(&dlq_stats).unwrap_or_default()), pretty(&dlq_page), pretty(&priorities),
        );
        Ok(prompt_reply(format!("Deep diagnostic for queue \"{queue}\""), text))
    }

    async fn prompt_debug_all_dlq(&self) -> XResult<Value> {
        let queues = self.list_queue_names().await.unwrap_or_default();
        let mut summaries = Vec::new();
        for q in queues.iter().take(MAX_QUEUES_IN_REPORT) {
            let dlq = Queue::new(q, self.transport.clone()).get_dlq_stats().await.unwrap_or_default();
            let mut dlq_args = Map::new();
            dlq_args.insert("queue".into(), json!(q));
            dlq_args.insert("limit".into(), json!(5));
            let sample = self.handle_get_dlq(&dlq_args).await.unwrap_or_else(|_| json!({ "entries": [] }));
            summaries.push(json!({ "queue": q, "dlqStats": dlq, "sample": sample }));
        }
        let text = format!(
            "Analyze live dead-letter queue failures across all bunqueue queues:\n\n{}\n\nIdentify failure patterns and recommend safe remediation.",
            pretty(&Value::Array(summaries))
        );
        Ok(prompt_reply("Failure & DLQ diagnostic across all queues", text))
    }

    async fn prompt_incident_response(&self, args: &Map<String, Value>) -> XResult<Value> {
        let scoped = arg_str(args, "queue").filter(|s| !s.is_empty());
        let all_queues = self.list_queue_names().await.unwrap_or_default();
        let workers = self.send_broker_cmd(json!({ "cmd": "ListWorkers" })).await.unwrap_or_else(|_| json!({ "workers": [] }));
        let stats = self.send_broker_cmd(json!({ "cmd": "Stats" })).await.unwrap_or_else(|e| json!({ "error": e.to_string() }));
        let targets: Vec<String> = match scoped {
            Some(q) => vec![q.to_string()],
            None => all_queues.iter().take(MAX_QUEUES_IN_REPORT).cloned().collect(),
        };
        let total = if scoped.is_some() { 1 } else { all_queues.len() };
        let mut diags = Vec::new();
        let mut flagged = Vec::new();
        for q in &targets {
            let qh = Queue::new(q, self.transport.clone());
            let counts = qh.get_job_counts().await.unwrap_or_default();
            let paused = qh.is_paused().await.unwrap_or(false);
            let dlq = qh.get_dlq_stats().await.unwrap_or_default();
            let limits = self.queue_limits_json(q).await;
            let is_bad = paused
                || limits.get("rateLimited").and_then(Value::as_bool).unwrap_or(false)
                || limits.get("concurrencyMaxed").and_then(Value::as_bool).unwrap_or(false)
                || dlq.total > 0
                || ((counts.waiting + counts.prioritized) > 0 && counts.active == 0);
            let entry = json!({
                "name": q, "counts": counts, "total": total_jobs(&counts),
                "paused": paused, "limits": limits, "dlqEntries": dlq.total, "dlqByReason": dlq.by_reason,
            });
            if is_bad {
                flagged.push(entry.clone());
            }
            diags.push(entry);
        }
        let desc = match scoped {
            Some(q) => format!("Incident response for queue \"{q}\""),
            None => "Incident response: jobs not processing".to_string(),
        };
        let text = format!(
            "INCIDENT: Jobs are not being processed. Scope: {} of {total}.\n\n\
            ## System Overview\n{}\n\n## Workers\n{}\n\n## Queue Diagnostics\n{}\n\n\
            ## Flagged Queues ({} problematic)\n{}\n\n\
            ---\nChecklist: 1. Worker Health, 2. Queue Status, 3. Throughput, 4. DLQ Analysis, 5. Root Cause & Resolution.",
            targets.len(), pretty(&stats), pretty(&workers),
            pretty(&Value::Array(diags)), flagged.len(), pretty(&Value::Array(flagged)),
        );
        Ok(prompt_reply(desc, text))
    }
}
