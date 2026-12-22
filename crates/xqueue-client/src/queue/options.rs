//! Job enqueue options and wire/embedded conversion helpers.

use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::XResult;
use xqueue_core::{BackoffConfig, CompactJobId, DeduplicationPolicy, JobInput, KeepJobsPolicy};

/// Options for enqueueing a job via `Queue::add`.
#[derive(Debug, Clone, Default)]
pub struct AddJobOptions {
    pub priority: f64,
    pub delay: i64,
    pub attempts: Option<u32>,
    pub backoff: Option<f64>,
    pub backoff_config: Option<BackoffConfig>,
    pub ttl: Option<i64>,
    pub timeout: Option<i64>,
    pub job_id: Option<String>,
    pub unique_key: Option<String>,
    pub group_id: Option<String>,
    pub group_max_size: Option<usize>,
    pub depends_on: Vec<String>,
    pub tags: Vec<String>,
    pub weight: u32,
    pub lifo: bool,
    pub durable: bool,
    pub remove_on_complete: Option<KeepJobsPolicy>,
    pub remove_on_fail: Option<KeepJobsPolicy>,
    pub stall_timeout: Option<i64>,
    pub dedup: Option<DeduplicationPolicy>,
    pub fail_parent_on_failure: bool,
    pub remove_dependency_on_failure: bool,
    pub ignore_dependency_on_failure: bool,
    pub continue_parent_on_failure: bool,
}

impl AddJobOptions {
    pub(crate) fn to_job_input(&self, name: &str, data: &serde_json::Value) -> XResult<JobInput> {
        let data_mp = encode_js_safe_value(&json_to_rmpv(data))?.into_boxed_slice();
        Ok(JobInput {
            name: name.to_string(),
            data_msgpack: data_mp,
            priority: self.priority,
            delay: self.delay,
            max_attempts: self.attempts.unwrap_or(3),
            backoff: self.backoff.unwrap_or(1_000.0),
            backoff_config: self.backoff_config.clone(),
            ttl: self.ttl,
            timeout: self.timeout,
            unique_key: self.unique_key.clone(),
            custom_id: self.job_id.clone(),
            depends_on: self
                .depends_on
                .iter()
                .map(|s| CompactJobId::from_str_smart(s))
                .collect(),
            tags: self.tags.clone(),
            group_id: self.group_id.clone(),
            group_max_size: self.group_max_size,
            lifo: self.lifo,
            remove_on_complete: self
                .remove_on_complete
                .clone()
                .unwrap_or(KeepJobsPolicy::Bool(false)),
            remove_on_fail: self
                .remove_on_fail
                .clone()
                .unwrap_or(KeepJobsPolicy::Bool(false)),
            durable: self.durable,
            stall_timeout: self.stall_timeout,
            dedup: self.dedup.clone(),
            weight: u64::from(self.weight.max(1)),
            fail_parent_on_failure: self.fail_parent_on_failure,
            remove_dependency_on_failure: self.remove_dependency_on_failure,
            ignore_dependency_on_failure: self.ignore_dependency_on_failure,
            continue_parent_on_failure: self.continue_parent_on_failure,
            ..Default::default()
        })
    }

    pub(crate) fn to_wire_map(
        &self,
        name: &str,
        data: &serde_json::Value,
    ) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert("name".into(), serde_json::json!(name));
        m.insert("data".into(), data.clone());
        if self.priority != 0.0 {
            m.insert("priority".into(), serde_json::json!(self.priority));
        }
        if self.delay != 0 {
            m.insert("delay".into(), serde_json::json!(self.delay));
        }
        if let Some(a) = self.attempts {
            m.insert("maxAttempts".into(), serde_json::json!(a));
        }
        if let Some(ref bc) = self.backoff_config {
            m.insert("backoff".into(), serde_json::to_value(bc).unwrap_or_default());
        } else if let Some(b) = self.backoff {
            m.insert("backoff".into(), serde_json::json!(b));
        }
        if let Some(t) = self.ttl {
            m.insert("ttl".into(), serde_json::json!(t));
        }
        if let Some(t) = self.timeout {
            m.insert("timeout".into(), serde_json::json!(t));
        }
        if let Some(ref jid) = self.job_id {
            m.insert("jobId".into(), serde_json::json!(jid));
        }
        if let Some(ref uk) = self.unique_key {
            m.insert("uniqueKey".into(), serde_json::json!(uk));
        }
        if let Some(ref g) = self.group_id {
            m.insert("groupId".into(), serde_json::json!(g));
        }
        if let Some(ms) = self.group_max_size {
            m.insert("groupMaxSize".into(), serde_json::json!(ms));
        }
        if !self.depends_on.is_empty() {
            m.insert("dependsOn".into(), serde_json::json!(self.depends_on));
        }
        if !self.tags.is_empty() {
            m.insert("tags".into(), serde_json::json!(self.tags));
        }
        if self.weight > 1 {
            m.insert("weight".into(), serde_json::json!(self.weight));
        }
        if self.lifo {
            m.insert("lifo".into(), serde_json::json!(true));
        }
        if self.durable {
            m.insert("durable".into(), serde_json::json!(true));
        }
        if let Some(ref roc) = self.remove_on_complete {
            m.insert("removeOnComplete".into(), keep_jobs_to_json(roc));
        }
        if let Some(ref rof) = self.remove_on_fail {
            m.insert("removeOnFail".into(), keep_jobs_to_json(rof));
        }
        if let Some(st) = self.stall_timeout {
            m.insert("stallTimeout".into(), serde_json::json!(st));
        }
        if let Some(ref d) = self.dedup {
            m.insert("dedup".into(), serde_json::to_value(d).unwrap_or_default());
        }
        if self.fail_parent_on_failure {
            m.insert("failParentOnFailure".into(), serde_json::json!(true));
        }
        if self.remove_dependency_on_failure {
            m.insert("removeDependencyOnFailure".into(), serde_json::json!(true));
        }
        if self.ignore_dependency_on_failure {
            m.insert("ignoreDependencyOnFailure".into(), serde_json::json!(true));
        }
        if self.continue_parent_on_failure {
            m.insert("continueParentOnFailure".into(), serde_json::json!(true));
        }
        m
    }
}

pub(crate) fn keep_jobs_to_json(p: &KeepJobsPolicy) -> serde_json::Value {
    match p {
        KeepJobsPolicy::Bool(b) => serde_json::json!(b),
        KeepJobsPolicy::Count(c) => serde_json::json!(c),
        KeepJobsPolicy::Rule { age, count, limit } => {
            let mut m = serde_json::Map::new();
            if let Some(a) = age {
                m.insert("age".into(), serde_json::json!(a));
            }
            if let Some(c) = count {
                m.insert("count".into(), serde_json::json!(c));
            }
            if let Some(l) = limit {
                m.insert("limit".into(), serde_json::json!(l));
            }
            serde_json::Value::Object(m)
        }
    }
}
