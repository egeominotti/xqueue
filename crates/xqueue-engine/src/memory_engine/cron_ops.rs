//! Cron CRUD operations (`add_cron`, `get_cron`, `delete_cron`, `list_crons`) with immediate firing.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::helpers::build_cron_job_input;
use xqueue_core::error::XResult;
use xqueue_core::{CronJob, now_ms};

impl ShardedMemoryEngine {
    pub(crate) async fn add_cron_impl(&self, cron: CronJob, immediately: bool) -> XResult<CronJob> {
        xqueue_core::validation::validate_queue_name(&cron.queue)?;
        let (saved, fire_now) = self.crons.upsert(cron, immediately)?;
        self.persistence.save_cron(&saved)?;
        if fire_now {
            let now = now_ms();
            let inp = build_cron_job_input(&saved);
            let (updated_opt, removed) = self.crons.record_tick(&saved.name, true, now)?;
            if removed {
                let _ = self.persistence.delete_cron(&saved.name);
            } else if let Some(ref up) = updated_opt {
                let _ = self.persistence.save_cron(up);
            }
            let _ = self.push_impl(&saved.queue, inp).await;
            return Ok(updated_opt.unwrap_or(saved));
        }
        Ok(saved)
    }

    pub(crate) fn get_cron_impl(&self, name: &str) -> Option<CronJob> {
        self.crons.get(name)
    }

    pub(crate) fn delete_cron_impl(&self, name: &str) -> bool {
        let removed = self.crons.delete(name);
        if removed {
            let _ = self.persistence.delete_cron(name);
        }
        removed
    }

    pub(crate) fn list_crons_impl(&self) -> Vec<CronJob> {
        self.crons.list()
    }
}
