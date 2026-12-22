//! SQLite startup recovery loader for active/pending jobs, DLQ, completions, and dependencies.

use super::codec::{SELECT_JOB_COLS, decode_json_blob, row_to_job};
use rusqlite::Connection;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqEntry};
use xqueue_engine::persistence::RecoverySnapshot;

pub(crate) fn load_recovery_jobs(
    conn: &Connection,
    max_completed_jobs: usize,
    snap: &mut RecoverySnapshot,
) -> XResult<()> {
    // Active jobs ordered by started_at ASC, id ASC
    {
        let sql = format!(
            "SELECT {SELECT_JOB_COLS} FROM jobs WHERE state = 'active' ORDER BY started_at ASC, id ASC"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], row_to_job)
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.active_jobs
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    // Pending jobs
    {
        let sql = format!(
            "SELECT {SELECT_JOB_COLS} FROM jobs WHERE state IN ('waiting','prioritized','delayed','waiting-children') ORDER BY created_at ASC, id ASC"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], row_to_job)
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.pending_jobs
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    // DLQ entries
    {
        let mut stmt = conn
            .prepare("SELECT queue, entry FROM dlq ORDER BY id ASC")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?)))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            let (q, blob) = r.map_err(|e| XQueueError::Storage(e.to_string()))?;
            if let Some(entry) = decode_json_blob::<DlqEntry>(Some(blob)) {
                snap.dlq_entries.push((q, entry));
            }
        }
    }

    // Completed IDs (hot cache cap) & trigger-maintained exact counts
    {
        let mut stmt = conn
            .prepare("SELECT id, queue FROM jobs WHERE state = 'completed' ORDER BY COALESCE(completed_at, created_at) DESC, id DESC LIMIT ?1")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([max_completed_jobs as i64], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            let (id, q) = r.map_err(|e| XQueueError::Storage(e.to_string()))?;
            snap.completed_ids
                .push((CompactJobId::from_str_smart(&id), q));
        }
    }
    {
        let mut stmt = conn
            .prepare("SELECT queue, count FROM completed_job_counts")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            let (q, c) = r.map_err(|e| XQueueError::Storage(e.to_string()))?;
            snap.completed_counts.push((q, c.max(0) as u64));
        }
    }

    // Dependency completions
    {
        let mut stmt = conn
            .prepare("SELECT job_id, pinned FROM dependency_completions ORDER BY sequence ASC")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            let (id, p) = r.map_err(|e| XQueueError::Storage(e.to_string()))?;
            snap.dependency_completions
                .push((CompactJobId::from_str_smart(&id), p != 0));
        }
    }

    Ok(())
}
