//! PostgreSQL job group listing, status inspection, deletion, metadata, and repair ops.

use super::PostgresEngine;
use super::codec::decode_pg_job;
use std::collections::HashMap;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    GroupMetaOptions, GroupStatus, GroupStatusCountEntry, GroupStatusEntry, GroupsCountByStatus,
    Job, JobState,
};

impl PostgresEngine {
    pub(crate) async fn get_groups_impl(
        &self,
        queue: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusEntry>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT DISTINCT g FROM (
                    SELECT group_id AS g FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id IS NOT NULL
                    UNION
                    SELECT group_id AS g FROM bunqueue_group_state WHERE namespace = $1 AND queue = $2
                 ) s ORDER BY g COLLATE \"C\" ASC",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let gid: String = r.get(0);
            let st = self
                .get_group_status_impl(queue, &gid)
                .await?
                .unwrap_or(GroupStatus::Waiting);
            entries.push(GroupStatusEntry {
                id: gid,
                status: st,
            });
        }
        Ok(xqueue_core::relay::slice_inclusive(&entries, start, end))
    }

    pub(crate) async fn get_groups_by_status_impl(
        &self,
        queue: &str,
        status: GroupStatus,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusCountEntry>> {
        let all = self.get_groups_impl(queue, 0, -1).await?;
        let mut out = Vec::new();
        for g in all {
            if g.status == status {
                let count = self.get_group_jobs_count_impl(queue, &g.id).await?;
                out.push(GroupStatusCountEntry { id: g.id, count });
            }
        }
        Ok(xqueue_core::relay::slice_inclusive(&out, start, end))
    }

    pub(crate) async fn get_groups_count_impl(&self, queue: &str) -> XResult<usize> {
        Ok(self.get_groups_impl(queue, 0, -1).await?.len())
    }

    pub(crate) async fn get_groups_count_by_status_impl(
        &self,
        queue: &str,
    ) -> XResult<GroupsCountByStatus> {
        let mut counts = GroupsCountByStatus::default();
        for g in self.get_groups_impl(queue, 0, -1).await? {
            match g.status {
                GroupStatus::Limited => counts.limited += 1,
                GroupStatus::Maxed => counts.maxed += 1,
                GroupStatus::Paused => counts.paused += 1,
                GroupStatus::Waiting => counts.waiting += 1,
            }
        }
        Ok(counts)
    }

    pub(crate) async fn get_group_status_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupStatus>> {
        if self.is_group_paused_impl(queue, group_id).await? {
            return Ok(Some(GroupStatus::Paused));
        }
        if self
            .get_group_rate_limit_ttl_impl(queue, group_id, None)
            .await?
            > 0
        {
            return Ok(Some(GroupStatus::Limited));
        }
        if let Some(conc) = self.get_group_concurrency_impl(queue, group_id).await?
            && self.get_group_active_count_impl(queue, group_id).await? >= conc
        {
            return Ok(Some(GroupStatus::Maxed));
        }
        if self.get_group_jobs_count_impl(queue, group_id).await? > 0
            || self.get_group_active_count_impl(queue, group_id).await? > 0
        {
            return Ok(Some(GroupStatus::Waiting));
        }
        Ok(None)
    }

    pub(crate) async fn get_group_jobs_impl(
        &self,
        queue: &str,
        group_id: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<Job>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT payload, state FROM bunqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND state IN ('waiting','prioritized','delayed')
                 ORDER BY priority ASC, run_at ASC, group_order ASC, id ASC",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut all = Vec::with_capacity(rows.len());
        for r in rows {
            let p: Vec<u8> = r.get(0);
            let s: String = r.get(1);
            let mut j = decode_pg_job(&p)?;
            j.state = JobState::from_str_opt(&s);
            all.push(j);
        }
        Ok(xqueue_core::relay::slice_inclusive(&all, start, end))
    }

    pub(crate) async fn get_counts_per_priority_for_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        priorities: Option<Vec<i64>>,
    ) -> XResult<HashMap<String, u64>> {
        let jobs = self.get_group_jobs_impl(queue, group_id, 0, -1).await?;
        let mut out = HashMap::new();
        if let Some(ref ps) = priorities {
            for p in ps {
                out.insert(p.to_string(), 0);
            }
        }
        for j in jobs {
            let p = j.priority as i64;
            if priorities.as_ref().is_none_or(|w| w.contains(&p)) {
                *out.entry(p.to_string()).or_insert(0) += 1;
            }
        }
        Ok(out)
    }

    pub(crate) async fn delete_group_impl(&self, queue: &str, group_id: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "DELETE FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND state IN ('waiting','prioritized','delayed')",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = client
            .execute(
                "DELETE FROM bunqueue_group_state WHERE namespace = $1 AND queue = $2 AND group_id = $3",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await;
        Ok(())
    }

    pub(crate) async fn delete_groups_impl(&self, queue: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "DELETE FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id IS NOT NULL AND state IN ('waiting','prioritized','delayed')",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = client
            .execute(
                "DELETE FROM bunqueue_group_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await;
        Ok(())
    }

    pub(crate) async fn get_group_meta_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupMetaOptions>> {
        let conc = self.get_group_concurrency_impl(queue, group_id).await?;
        let limit = self.get_group_rate_limit_impl(queue, group_id).await?;
        if conc.is_none() && limit.is_none() {
            Ok(None)
        } else {
            Ok(Some(GroupMetaOptions {
                concurrency: conc,
                limit,
            }))
        }
    }

    pub(crate) async fn remove_group_meta_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        let r1 = self.remove_group_concurrency_impl(queue, group_id).await?;
        let r2 = self.remove_group_rate_limit_impl(queue, group_id).await?;
        Ok(r1 || r2)
    }

    pub(crate) async fn remove_orphaned_jobs_impl(
        &self,
        _queue: &str,
        _count: Option<usize>,
        _limit: Option<usize>,
    ) -> XResult<usize> {
        Ok(0)
    }

    pub(crate) async fn repair_maxed_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: Option<usize>,
    ) -> XResult<()> {
        if let Some(c) = concurrency {
            self.set_group_concurrency_impl(queue, group_id, c, None)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn repair_stalled_key_impl(&self, _queue: &str) -> XResult<()> {
        Ok(())
    }
}
