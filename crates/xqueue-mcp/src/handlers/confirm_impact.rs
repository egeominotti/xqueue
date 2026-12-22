//! Human-readable impact preview and confirmation refusal builder (`confirmGuard.ts` & `confirmImpact.ts`).

use super::{McpContext, arg_i64, arg_str, arg_u64};
use crate::policy::{ToolSpec, confirm_target_value};
use serde_json::{Map, Value, json};
use xqueue_client::Queue;
use xqueue_core::JobCounts;

fn counts_text(c: &JobCounts) -> String {
    let paused = if c.paused > 0 {
        format!(", {} paused", c.paused)
    } else {
        String::new()
    };
    let wc = if c.waiting_children > 0 {
        format!(", {} waiting for children", c.waiting_children)
    } else {
        String::new()
    };
    format!(
        "{} waiting, {} prioritized, {} delayed{paused}{wc}, {} active, {} completed, {} failed",
        c.waiting, c.prioritized, c.delayed, c.active, c.completed, c.failed
    )
}

impl McpContext {
    /// Build an oracle-compatible `isError: true` refusal asking the caller to repeat
    /// the exact target string in `confirm` (`confirmGuard.ts:127-136`).
    pub(super) async fn build_confirm_refusal(
        &self,
        spec: &ToolSpec,
        args: &Map<String, Value>,
    ) -> Value {
        let target = confirm_target_value(spec, args).unwrap_or("");
        let impact = self.describe_confirm_impact(spec.name, target, args).await;
        let kind = if spec.destructive {
            "a destructive operation"
        } else {
            "this operation"
        };
        let reason = format!("Confirmation required for {kind}.");
        let target_json = serde_json::to_string(target).unwrap_or_else(|_| "\"\"".into());
        let how = format!(
            "Show the impact to the user and ask for approval. Only after the user explicitly approves, call {} again with confirm: {target_json}.",
            spec.name
        );
        let payload = json!({
            "error": reason,
            "executed": false,
            "confirmationRequired": true,
            "tool": spec.name,
            "target": target,
            "impact": impact,
            "howToConfirm": how,
        });
        json!({
            "isError": true,
            "content": [{
                "type": "text",
                "text": serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into()),
            }],
            "structuredContent": payload,
        })
    }

    async fn describe_confirm_impact(
        &self,
        tool: &str,
        target: &str,
        args: &Map<String, Value>,
    ) -> String {
        match tool {
            "bunqueue_obliterate_queue" => {
                let q = Queue::new(target, self.transport.clone());
                match q.get_job_counts().await {
                    Ok(c) => format!(
                        "Permanently delete queue \"{target}\" and every job in it ({}), including results and logs.",
                        counts_text(&c)
                    ),
                    Err(_) => format!("Permanently delete queue \"{target}\" and every job in it."),
                }
            }
            "bunqueue_drain_queue" => {
                let q = Queue::new(target, self.transport.clone());
                match q.get_job_counts().await {
                    Ok(c) => format!(
                        "Remove every job still waiting to run in queue \"{target}\" ({} waiting, {} prioritized, {} delayed); active jobs keep running.",
                        c.waiting, c.prioritized, c.delayed
                    ),
                    Err(_) => format!("Remove every job still waiting to run in queue \"{target}\"."),
                }
            }
            "bunqueue_clean_queue" => {
                let state = arg_str(args, "state").unwrap_or("completed and failed");
                let grace = arg_i64(args, "graceMs")
                    .or_else(|| arg_i64(args, "grace"))
                    .unwrap_or(0);
                let lim = arg_u64(args, "limit")
                    .map(|l| format!(" (at most {l})"))
                    .unwrap_or_default();
                format!(
                    "Permanently remove {state} jobs older than {grace} ms from queue \"{target}\"{lim}."
                )
            }
            "bunqueue_purge_dlq" => {
                let q = Queue::new(target, self.transport.clone());
                let total = q.get_dlq_stats().await.map(|s| s.total).unwrap_or(0);
                format!(
                    "Permanently delete {total} dead letter entries of queue \"{target}\"; they can no longer be inspected or retried."
                )
            }
            "bunqueue_retry_completed" => {
                let q = Queue::new(target, self.transport.clone());
                let completed = q.get_job_counts().await.map(|c| c.completed).unwrap_or(0);
                format!(
                    "Re-run all {completed} completed jobs of queue \"{target}\"; whatever they do happens again."
                )
            }
            "bunqueue_cancel_job" => format!("Permanently remove job {target}."),
            "bunqueue_clear_job_logs" => {
                let keep = arg_u64(args, "keepLogs")
                    .map(|n| format!(", keeping the last {n}"))
                    .unwrap_or_default();
                format!("Delete the log entries of job {target}{keep}.")
            }
            "bunqueue_delete_cron" => {
                format!("Delete the recurring schedule \"{target}\"; it will not fire again.")
            }
            "bunqueue_remove_webhook" => {
                format!("Remove webhook {target}; it will stop receiving job events.")
            }
            "bunqueue_signal_workflow" => {
                let ev = arg_str(args, "event").unwrap_or("<event>");
                format!("Deliver irreversible signal \"{ev}\" to workflow execution \"{target}\".")
            }
            _ => format!("Run {tool} targeting \"{target}\"."),
        }
    }
}
