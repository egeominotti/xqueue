//! Worker registration, heartbeat tracking, active/stale timeout classification,
//! and client-disconnect cleanup (`WORKER_TIMEOUT_MS = 30_000`).

use ahash::AHashMap;
use parking_lot::RwLock;
use xqueue_core::{WorkerInfo, generate_uuid_v7_string, now_ms};

pub const DEFAULT_WORKER_TIMEOUT_MS: i64 = 30_000;

#[derive(Debug, Clone)]
pub struct WorkerSummaryStats {
    pub total: usize,
    pub active: usize,
    pub total_processed: u64,
    pub total_failed: u64,
    pub active_jobs: u64,
    pub concurrency_slots: usize,
}

pub struct WorkerManager {
    workers: RwLock<AHashMap<String, WorkerInfo>>,
    pub worker_timeout_ms: i64,
}

impl Default for WorkerManager {
    fn default() -> Self {
        Self::new(DEFAULT_WORKER_TIMEOUT_MS)
    }
}

impl WorkerManager {
    pub fn new(worker_timeout_ms: i64) -> Self {
        Self {
            workers: RwLock::new(AHashMap::new()),
            worker_timeout_ms: worker_timeout_ms.max(1),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register(
        &self,
        worker_id: Option<String>,
        name: String,
        queues: Vec<String>,
        concurrency: usize,
        hostname: Option<String>,
        pid: Option<u32>,
        started_at: Option<i64>,
        client_id: Option<String>,
    ) -> WorkerInfo {
        let now = now_ms();
        let id = worker_id.unwrap_or_else(generate_uuid_v7_string);
        let info = WorkerInfo {
            id: id.clone(),
            name: name.trim().to_string(),
            queues,
            concurrency: concurrency.max(1),
            hostname: hostname.unwrap_or_else(|| "unknown".to_string()),
            pid: pid.unwrap_or(0),
            registered_at: started_at.unwrap_or(now),
            last_seen: now,
            active_jobs: 0,
            processed_jobs: 0,
            failed_jobs: 0,
            current_job: None,
            client_id,
        };
        self.workers.write().insert(id, info.clone());
        info
    }

    pub fn unregister(&self, worker_id: &str) -> bool {
        self.workers.write().remove(worker_id).is_some()
    }

    pub fn unregister_by_client(&self, client_id: &str) -> Vec<String> {
        let mut map = self.workers.write();
        let ids: Vec<String> = map
            .iter()
            .filter(|(_, w)| w.client_id.as_deref() == Some(client_id))
            .map(|(id, _)| id.clone())
            .collect();
        for id in &ids {
            map.remove(id);
        }
        ids
    }

    pub fn heartbeat(
        &self,
        worker_id: &str,
        active_jobs: Option<u64>,
        processed: Option<u64>,
        failed: Option<u64>,
    ) -> bool {
        let mut map = self.workers.write();
        let Some(w) = map.get_mut(worker_id) else {
            return false;
        };
        w.last_seen = now_ms();
        if let Some(a) = active_jobs {
            w.active_jobs = a;
        }
        if let Some(p) = processed {
            w.processed_jobs = p;
        }
        if let Some(f) = failed {
            w.failed_jobs = f;
        }
        true
    }

    pub fn get(&self, worker_id: &str) -> Option<WorkerInfo> {
        self.workers.read().get(worker_id).cloned()
    }

    pub fn name_for_owner(&self, owner: &str) -> Option<String> {
        self.workers.read().get(owner).map(|w| w.name.clone())
    }

    pub fn has_active_worker_for_queue(&self, queue: &str) -> bool {
        let now = now_ms();
        self.workers.read().values().any(|w| {
            now.saturating_sub(w.last_seen) < self.worker_timeout_ms
                && w.queues.iter().any(|q| q == queue)
        })
    }

    pub fn list(&self) -> Vec<(WorkerInfo, bool)> {
        let now = now_ms();
        self.workers
            .read()
            .values()
            .map(|w| {
                let active = now.saturating_sub(w.last_seen) < self.worker_timeout_ms;
                (w.clone(), active)
            })
            .collect()
    }

    pub fn list_for_queue(&self, queue: &str) -> Vec<WorkerInfo> {
        self.workers
            .read()
            .values()
            .filter(|w| w.queues.iter().any(|q| q == queue))
            .cloned()
            .collect()
    }

    pub fn stats(&self) -> WorkerSummaryStats {
        let now = now_ms();
        let map = self.workers.read();
        let mut active = 0usize;
        let mut total_processed = 0u64;
        let mut total_failed = 0u64;
        let mut active_jobs = 0u64;
        let mut concurrency_slots = 0usize;
        for w in map.values() {
            total_processed += w.processed_jobs;
            total_failed += w.failed_jobs;
            if now.saturating_sub(w.last_seen) < self.worker_timeout_ms {
                active += 1;
                active_jobs += w.active_jobs;
                concurrency_slots += w.concurrency;
            }
        }
        WorkerSummaryStats {
            total: map.len(),
            active,
            total_processed,
            total_failed,
            active_jobs,
            concurrency_slots,
        }
    }

    pub fn cleanup_stale(&self) -> usize {
        let now = now_ms();
        let cutoff = self.worker_timeout_ms.saturating_mul(3);
        let mut map = self.workers.write();
        let before = map.len();
        map.retain(|_, w| now.saturating_sub(w.last_seen) < cutoff);
        before - map.len()
    }
}
