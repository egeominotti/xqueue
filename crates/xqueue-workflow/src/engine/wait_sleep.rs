//! Durable signal wait (`WaitFor`) with persistent deadline and timer (`Sleep`/`SleepUntil`)
//! execution matching bunqueue `waitFor.ts` and `sleepNode.ts`.

use super::{ExecFrame, NodeOutcome, RunState, WorkflowEngine, completed_step_record};
use crate::dsl::SleepUntilFn;
use crate::store::StepRecord;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

struct WaitTiming {
    now: i64,
    started_at: i64,
    wake_at: Option<i64>,
}

fn wait_step_record(
    key: String,
    step_name: String,
    occ: usize,
    status: &str,
    error: Option<String>,
    timing: WaitTiming,
) -> StepRecord {
    StepRecord {
        idempotency_key: key,
        step_name,
        occurrence: occ,
        direction: "wait".into(),
        status: status.into(),
        result: None,
        error,
        completed_at: timing.now,
        compensatable: false,
        child_execution_id: None,
        loop_item: None,
        loop_index: None,
        started_at: Some(timing.started_at),
        wake_at: timing.wake_at,
    }
}

impl WorkflowEngine {
    pub(super) async fn exec_wait_for(
        &self,
        name: &str,
        event_name: &str,
        timeout_ms: Option<u64>,
        state: &mut RunState<'_>,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let wait_name = format!("__waitFor:{event_name}");
        let key = format!("{}:{wait_name}#{occ}:wait", state.exec.id);
        if let Some(sig_val) = state.exec.signals.get(event_name).cloned() {
            state.exec.steps.insert(name.to_string(), sig_val.clone());
            state.exec.waiting_since = None;
            let rec = completed_step_record(key, wait_name, occ, "wait", sig_val, false);
            self.store.record_step(&state.exec.id, &rec).await?;
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
            return Ok(NodeOutcome::Continue);
        }

        let now = now_ms();
        let prev = self.store.get_step_by_key(&state.exec.id, &key).await?;
        let waiting_since = prev
            .as_ref()
            .and_then(|r| r.started_at)
            .or(state.exec.waiting_since)
            .unwrap_or(now);
        let deadline = timeout_ms.map(|t| waiting_since.saturating_add(t as i64));
        if prev.is_none() {
            let rec = wait_step_record(
                key.clone(),
                wait_name.clone(),
                occ,
                "running",
                None,
                WaitTiming {
                    now,
                    started_at: waiting_since,
                    wake_at: deadline,
                },
            );
            self.store.record_step(&state.exec.id, &rec).await?;
        }

        if let Some(tms) = timeout_ms {
            let elapsed = now.saturating_sub(waiting_since);
            if elapsed >= tms as i64 {
                let reason = format!("Signal \"{event_name}\" timed out after {tms}ms");
                let failed = wait_step_record(
                    key,
                    wait_name,
                    occ,
                    "failed",
                    Some(reason.clone()),
                    WaitTiming {
                        now,
                        started_at: waiting_since,
                        wake_at: deadline,
                    },
                );
                self.store.record_step(&state.exec.id, &failed).await?;
                state.exec.waiting_since = None;
                return Ok(NodeOutcome::Failed(reason));
            }
        }

        Ok(NodeOutcome::ParkedWaiting {
            signal: Some(event_name.to_string()),
            wake_at: deadline,
            waiting_since: Some(waiting_since),
        })
    }

    pub(super) async fn exec_sleep(
        &self,
        name: &str,
        duration_ms: u64,
        state: &mut RunState<'_>,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let key = format!("{}:{name}#{occ}:sleep", state.exec.id);
        let now = now_ms();
        let prev = self.store.get_step_by_key(&state.exec.id, &key).await?;
        if let Some(ref p) = prev {
            if p.status == "completed" {
                if let Some(ref val) = p.result {
                    state.exec.steps.insert(name.to_string(), val.clone());
                }
                return Ok(NodeOutcome::Continue);
            }
        }
        let started_at = prev.as_ref().and_then(|p| p.started_at).unwrap_or(now);
        let wake_at = prev
            .as_ref()
            .and_then(|p| p.wake_at)
            .unwrap_or_else(|| started_at.saturating_add(duration_ms as i64));
        self.finish_or_park_sleep(name, occ, key, started_at, wake_at, now, state)
            .await
    }

    pub(super) async fn exec_sleep_until(
        &self,
        name: &str,
        resolver: &SleepUntilFn,
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let key = format!("{}:{name}#{occ}:sleep_until", state.exec.id);
        let prev = self.store.get_step_by_key(&state.exec.id, &key).await?;
        if let Some(ref p) = prev {
            if p.status == "completed" {
                if let Some(ref val) = p.result {
                    state.exec.steps.insert(name.to_string(), val.clone());
                }
                return Ok(NodeOutcome::Continue);
            }
        }
        let dec_key = format!("sleepUntil:{name}#{occ}");
        let wake_at = if let Some(ts) = state.exec.decisions.get(&dec_key).and_then(|v| v.as_i64())
        {
            ts
        } else {
            let sctx = state.step_context(frame.iteration, frame.item.clone(), String::new());
            let ts = (resolver)(&sctx);
            state.exec.decisions.insert(dec_key, serde_json::json!(ts));
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
            ts
        };
        let now = now_ms();
        let started_at = prev.as_ref().and_then(|p| p.started_at).unwrap_or(now);
        self.finish_or_park_sleep(name, occ, key, started_at, wake_at, now, state)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_or_park_sleep(
        &self,
        name: &str,
        occ: usize,
        key: String,
        started_at: i64,
        wake_at: i64,
        now: i64,
        state: &mut RunState<'_>,
    ) -> XResult<NodeOutcome> {
        if now >= wake_at {
            let val = serde_json::json!({
                "sleptMs": now.saturating_sub(started_at).max(0),
                "wakeAt": wake_at,
            });
            let mut rec =
                completed_step_record(key, name.to_string(), occ, "wait", val.clone(), false);
            rec.started_at = Some(started_at);
            rec.wake_at = Some(wake_at);
            self.store.record_step(&state.exec.id, &rec).await?;
            state.exec.steps.insert(name.to_string(), val);
            state.exec.waiting_since = None;
            state.exec.updated_at = now;
            self.store.save_execution(state.exec).await?;
            return Ok(NodeOutcome::Continue);
        }
        let running = wait_step_record(
            key,
            name.to_string(),
            occ,
            "running",
            None,
            WaitTiming {
                now,
                started_at,
                wake_at: Some(wake_at),
            },
        );
        self.store.record_step(&state.exec.id, &running).await?;
        Ok(NodeOutcome::ParkedWaiting {
            signal: None,
            wake_at: Some(wake_at),
            waiting_since: Some(started_at),
        })
    }
}
