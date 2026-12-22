//! Pure unwind record selection and action decisions matching bunqueue `compensationSupport.ts`
//! and `unwindPlan.ts`.

use super::DEFAULT_COMPENSATE_TIMEOUT_MS;
use crate::dsl::{CompensateFn, StepOptions, Workflow, WorkflowNode};
use crate::store::{StepRecord, WorkflowExecution};
use std::collections::HashMap;

/// Pure decision for one eligible forward record during a compensation pass.
pub(super) enum UnwindAction {
    Skip,
    Stop,
    HaltFailed,
    HaltVanished(String),
    UnwindChild,
    Compensate { comp_fn: CompensateFn, timeout_ms: u64 },
}

/// Select eligible forward records in reverse execution order (`compensationSupport.ts:13-29`).
///
/// - Once `exec.committed_at` (`pivot`) is reached, ALL backward compensation is disabled
///   (returns empty list; `rollback_status` becomes `NotApplicable`).
/// - Includes BOTH `completed` AND `failed` forward steps because external side effects may
///   have applied before failure was observed.
/// - Includes `sub:<name>` child sub-workflow records with a persisted `child_execution_id`.
pub(super) fn build_unwind_records(
    exec: &WorkflowExecution,
    all_steps: &[StepRecord],
    wf: &Workflow,
) -> Vec<StepRecord> {
    if exec.committed_at.is_some() {
        return Vec::new();
    }

    let comp_outcomes = index_comp_records(all_steps);
    all_steps
        .iter()
        .filter(|rec| {
            if rec.direction != "forward" {
                return false;
            }
            if rec.step_name.starts_with("__") {
                return false;
            }
            if rec.status != "completed" && rec.status != "failed" {
                return false;
            }
            if rec.step_name.starts_with("sub:") {
                return rec.child_execution_id.is_some();
            }
            if find_step_options(&wf.nodes, &rec.step_name).is_some() {
                return true;
            }
            // A removed/renamed step that owed compensation must halt rather than vanish.
            let comp_key = comp_record_key(&exec.id, &rec.step_name, rec.occurrence);
            rec.compensatable || comp_outcomes.contains_key(&comp_key)
        })
        .cloned()
        .rev()
        .collect()
}

pub(super) fn comp_record_key(exec_id: &str, step_name: &str, occurrence: usize) -> String {
    format!("{exec_id}:{step_name}#{occurrence}:compensate")
}

pub(super) fn index_comp_records(all_steps: &[StepRecord]) -> HashMap<String, StepRecord> {
    all_steps
        .iter()
        .filter(|r| r.direction == "compensate")
        .map(|r| (r.idempotency_key.clone(), r.clone()))
        .collect()
}

/// Decide what to do with one eligible forward record (`unwindPlan.ts:62-145`).
pub(super) fn decide_unwind_action(
    wf: &Workflow,
    rec: &StepRecord,
    existing_comp: Option<&StepRecord>,
    halted: bool,
    retry_failed: bool,
) -> UnwindAction {
    let is_child = rec.step_name.starts_with("sub:");
    let step_opts = if is_child {
        None
    } else {
        find_step_options(&wf.nodes, &rec.step_name)
    };
    let has_handler = step_opts
        .as_ref()
        .and_then(|o| o.compensate.as_ref())
        .is_some();

    // 1. Vanished before settled: a step removed/stripped of its handler that still owes rollback.
    if !is_child && !has_handler {
        let failed_before = existing_comp.is_some_and(|c| c.status == "compensation-failed");
        let owed_unreached = existing_comp.is_none() && rec.compensatable;
        if failed_before || owed_unreached {
            let msg = if step_opts.is_some() {
                format!(
                    "step \"{}\" in workflow \"{}\" no longer declares its compensation handler",
                    rec.step_name, wf.name
                )
            } else {
                format!(
                    "step \"{}\" is no longer declared by workflow \"{}\", so its rollback cannot run",
                    rec.step_name, wf.name
                )
            };
            return UnwindAction::HaltVanished(msg);
        }
    }

    // 2. Settled before halted ("never twice").
    if let Some(comp) = existing_comp {
        if comp.status == "compensation-failed" {
            if !retry_failed {
                return UnwindAction::HaltFailed;
            }
        } else if comp.status == "compensated" || comp.status == "compensation-skipped" {
            return UnwindAction::Skip;
        }
    }

    // 3. Stop after first definitive failure in this pass.
    if halted {
        return UnwindAction::Stop;
    }

    // 4. Child sub-workflow reversal.
    if is_child {
        return UnwindAction::UnwindChild;
    }

    // 5. No handler registered -> owes no compensation.
    let Some(opts) = step_opts else {
        return UnwindAction::Skip;
    };
    let Some(comp_fn) = opts.compensate else {
        return UnwindAction::Skip;
    };

    let timeout_ms = match opts.timeout_ms {
        Some(ms) if ms > 0 => ms,
        _ => DEFAULT_COMPENSATE_TIMEOUT_MS,
    };
    UnwindAction::Compensate {
        comp_fn,
        timeout_ms,
    }
}

pub(super) fn owes_outcome(
    wf: &Workflow,
    rec: &StepRecord,
    existing_comp: Option<&StepRecord>,
) -> bool {
    if rec.step_name.starts_with("sub:") {
        return true;
    }
    let has_handler = find_step_options(&wf.nodes, &rec.step_name)
        .and_then(|o| o.compensate)
        .is_some();
    has_handler || existing_comp.is_some() || rec.compensatable
}

pub(super) fn find_step_options(nodes: &[WorkflowNode], name: &str) -> Option<StepOptions> {
    for n in nodes {
        match n {
            WorkflowNode::Step {
                name: n_name,
                options,
                ..
            } if n_name == name => return Some(options.clone()),
            WorkflowNode::Parallel { branches, .. } => {
                for (bname, _, opts) in branches {
                    if bname == name {
                        return Some(opts.clone());
                    }
                }
            }
            WorkflowNode::Branch {
                paths,
                default_path,
                ..
            } => {
                for sub in paths.values() {
                    if let Some(found) = find_step_options(sub, name) {
                        return Some(found);
                    }
                }
                if let Some(def) = default_path {
                    if let Some(found) = find_step_options(def, name) {
                        return Some(found);
                    }
                }
            }
            WorkflowNode::DoUntil { body, .. }
            | WorkflowNode::DoWhile { body, .. }
            | WorkflowNode::ForEach { body, .. } => {
                if let Some(found) = find_step_options(body, name) {
                    return Some(found);
                }
            }
            _ => {}
        }
    }
    None
}
