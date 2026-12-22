//! Step, pivot, parallel fan-out, and map node execution with deterministic replay,
//! exponential retry backoff, `retry_if`, and per-branch retry/timeout.

use super::{
    ExecFrame, NodeOutcome, RunState, WorkflowEngine, completed_step_record,
    retry_backoff_delay_ms,
};
use crate::dsl::{StepContext, StepHandlerFn, StepOptions};
use crate::store::StepRecord;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

async fn run_step_attempts(
    name: &str,
    handler: &StepHandlerFn,
    options: &StepOptions,
    base_ctx: StepContext,
) -> Result<serde_json::Value, String> {
    let max_tries = options.retry.saturating_add(1);
    let mut last_err = String::new();
    for attempt in 1..=max_tries {
        let fut = (handler)(base_ctx.clone());
        let res = match options.timeout_ms {
            Some(tms) if tms > 0 => {
                match tokio::time::timeout(std::time::Duration::from_millis(tms), fut).await {
                    Ok(r) => r,
                    Err(_) => Err(format!("Step '{name}' timed out after {tms}ms")),
                }
            }
            _ => fut.await,
        };
        match res {
            Ok(v) => return Ok(v),
            Err(e) => {
                last_err = e;
                if let Some(ref pred) = options.retry_if {
                    if !(pred)(&last_err, attempt) {
                        break;
                    }
                }
                if attempt < max_tries {
                    let delay = retry_backoff_delay_ms(attempt, options.backoff.as_ref());
                    if delay > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    }
                }
            }
        }
    }
    Err(last_err)
}

fn failed_step_record(
    key: String,
    step_name: String,
    occ: usize,
    err: String,
    compensatable: bool,
    frame: Option<&ExecFrame>,
    started_at: Option<i64>,
) -> StepRecord {
    StepRecord {
        idempotency_key: key,
        step_name,
        occurrence: occ,
        direction: "forward".into(),
        status: "failed".into(),
        result: None,
        error: Some(err),
        completed_at: now_ms(),
        compensatable,
        child_execution_id: None,
        loop_item: frame.and_then(|f| f.item.clone()),
        loop_index: frame.and_then(|f| f.item.as_ref().map(|_| f.iteration)),
        started_at,
        wake_at: None,
    }
}

impl WorkflowEngine {
    pub(super) async fn exec_pivot(
        &self,
        name: &str,
        state: &mut RunState<'_>,
    ) -> XResult<NodeOutcome> {
        let node_idx = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let key = format!("{}:{name}#{occ}:pivot", state.exec.id);
        if state.exec.committed_at.is_none() {
            state.exec.committed_at = Some(node_idx);
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
        }
        if self.store.get_step_by_key(&state.exec.id, &key).await?.is_none() {
            let rec = completed_step_record(
                key,
                name.to_string(),
                occ,
                "decision",
                serde_json::json!({ "pivot": true, "committedAt": state.exec.committed_at }),
                false,
            );
            self.store.record_step(&state.exec.id, &rec).await?;
        }
        Ok(NodeOutcome::Continue)
    }

    pub(super) async fn exec_step(
        &self,
        name: &str,
        handler: &StepHandlerFn,
        options: &StepOptions,
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let key = format!("{}:{name}#{occ}:forward", state.exec.id);
        if let Some(prev) = self.store.get_step_by_key(&state.exec.id, &key).await? {
            if prev.status == "completed" {
                let res = prev.result.unwrap_or(serde_json::Value::Null);
                state.exec.steps.insert(name.to_string(), res.clone());
                if frame.in_loop {
                    state.exec.steps.insert(format!("{name}:{}", occ.saturating_sub(1)), res);
                }
                return Ok(NodeOutcome::Continue);
            }
        }

        let sctx = state.step_context(frame.iteration, frame.item.clone(), key.clone());
        let loop_index = frame.item.as_ref().map(|_| frame.iteration);
        let compensatable = options.compensate.is_some();

        match run_step_attempts(name, handler, options, sctx).await {
            Ok(val) => {
                let mut rec = completed_step_record(
                    key,
                    name.to_string(),
                    occ,
                    "forward",
                    val.clone(),
                    compensatable,
                );
                rec.loop_item = frame.item.clone();
                rec.loop_index = loop_index;
                self.store.record_step(&state.exec.id, &rec).await?;
                state.exec.steps.insert(name.to_string(), val.clone());
                if frame.in_loop {
                    state.exec.steps.insert(format!("{name}:{}", occ.saturating_sub(1)), val);
                }
                state.exec.updated_at = now_ms();
                self.store.save_execution(state.exec).await?;
                Ok(NodeOutcome::Continue)
            }
            Err(err) => {
                let rec = failed_step_record(
                    key,
                    name.to_string(),
                    occ,
                    err.clone(),
                    compensatable,
                    Some(frame),
                    None,
                );
                self.store.record_step(&state.exec.id, &rec).await?;
                Ok(NodeOutcome::Failed(err))
            }
        }
    }

    pub(super) async fn exec_parallel(
        &self,
        name: &str,
        branches: &[(String, StepHandlerFn, StepOptions)],
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let loop_index = frame.item.as_ref().map(|_| frame.iteration);
        let mut futs = Vec::with_capacity(branches.len());
        let mut meta = Vec::with_capacity(branches.len());
        for (bname, handler, opts) in branches {
            let key = format!("{}:{name}.{bname}#{occ}:forward", state.exec.id);
            if let Some(prev) = self.store.get_step_by_key(&state.exec.id, &key).await? {
                if prev.status == "completed" {
                    let val = prev.result.unwrap_or(serde_json::Value::Null);
                    state.exec.steps.insert(bname.clone(), val);
                    continue;
                }
            }
            let sctx = state.step_context(frame.iteration, frame.item.clone(), key.clone());
            meta.push((bname.clone(), key, opts.compensate.is_some()));
            futs.push(run_step_attempts(bname, handler, opts, sctx));
        }

        let results = futures_util::future::join_all(futs).await;
        let mut errs: Vec<String> = Vec::new();
        for ((bname, key, compensatable), res) in meta.into_iter().zip(results) {
            match res {
                Ok(val) => {
                    let mut rec = completed_step_record(
                        key,
                        bname.clone(),
                        occ,
                        "forward",
                        val.clone(),
                        compensatable,
                    );
                    rec.loop_item = frame.item.clone();
                    rec.loop_index = loop_index;
                    self.store.record_step(&state.exec.id, &rec).await?;
                    state.exec.steps.insert(bname, val);
                }
                Err(e) => {
                    let rec = failed_step_record(
                        key,
                        bname,
                        occ,
                        e.clone(),
                        compensatable,
                        Some(frame),
                        None,
                    );
                    self.store.record_step(&state.exec.id, &rec).await?;
                    errs.push(e);
                }
            }
        }
        state.exec.updated_at = now_ms();
        self.store.save_execution(state.exec).await?;
        if !errs.is_empty() {
            let msg = if errs.len() == 1 {
                errs.remove(0)
            } else {
                format!("{} failures: {}", errs.len(), errs.join("; "))
            };
            return Ok(NodeOutcome::Failed(msg));
        }
        Ok(NodeOutcome::Continue)
    }

    pub(super) async fn exec_map(
        &self,
        name: &str,
        transform: &StepHandlerFn,
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let key = format!("{}:{name}#{occ}:forward", state.exec.id);
        if let Some(prev) = self.store.get_step_by_key(&state.exec.id, &key).await? {
            if prev.status == "completed" {
                state
                    .exec
                    .steps
                    .insert(name.to_string(), prev.result.unwrap_or(serde_json::Value::Null));
                return Ok(NodeOutcome::Continue);
            }
        }
        let started = now_ms();
        let sctx = state.step_context(frame.iteration, frame.item.clone(), key.clone());
        match (transform)(sctx).await {
            Ok(val) => {
                let mut rec =
                    completed_step_record(key, name.to_string(), occ, "forward", val.clone(), false);
                rec.started_at = Some(started);
                self.store.record_step(&state.exec.id, &rec).await?;
                state.exec.steps.insert(name.to_string(), val);
                state.exec.updated_at = now_ms();
                self.store.save_execution(state.exec).await?;
                Ok(NodeOutcome::Continue)
            }
            Err(err) => {
                let rec = failed_step_record(
                    key, name.to_string(), occ, err.clone(), false, None, Some(started),
                );
                self.store.record_step(&state.exec.id, &rec).await?;
                Ok(NodeOutcome::Failed(err))
            }
        }
    }
}
