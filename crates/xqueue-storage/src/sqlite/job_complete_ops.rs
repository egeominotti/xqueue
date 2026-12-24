//! Batched & single SQLite job completion persistence with cached prepared statements.

use super::SqliteStore;
use rusqlite::params;
use xqueue_core::CompactJobId;
use xqueue_core::error::{XQueueError, XResult};

const DEL_JOB_SQL: &str = "DELETE FROM jobs WHERE id = ?1";
const DEL_RES_SQL: &str = "DELETE FROM job_results WHERE job_id = ?1";
const UPD_COMPLETED_SQL: &str =
    "UPDATE jobs SET state = 'completed', completed_at = ?1, checkpoint_result = NULL WHERE id = ?2";
const UPSERT_RES_SQL: &str = "\
INSERT INTO job_results(job_id, result, completed_at) VALUES (?1, ?2, ?3) \
ON CONFLICT(job_id) DO UPDATE SET result = excluded.result, completed_at = excluded.completed_at";
const UPSERT_DEP_COMP_SQL: &str = "\
INSERT INTO dependency_completions(job_id, queue, completed_at, pinned) VALUES (?1, ?2, ?3, ?4) \
ON CONFLICT(job_id) DO UPDATE SET pinned = MAX(pinned, excluded.pinned)";
const UPSERT_DEP_PIN_SQL: &str = "\
INSERT INTO dependency_completions(job_id, queue, completed_at, pinned) VALUES (?1, ?2, ?3, 1) \
ON CONFLICT(job_id) DO UPDATE SET pinned = 1";

impl SqliteStore {
    pub(crate) fn mark_completed_impl(
        &self,
        job_id: &CompactJobId,
        queue: &str,
        completed_at: i64,
        result_msgpack: Option<&[u8]>,
        remove_on_complete: bool,
        pin_dep_completion: bool,
    ) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let id_str = job_id.to_string_owned();
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            if remove_on_complete {
                tx.prepare_cached(DEL_JOB_SQL)?.execute([&id_str])?;
                tx.prepare_cached(DEL_RES_SQL)?.execute([&id_str])?;
                tx.prepare_cached(UPSERT_DEP_COMP_SQL)?.execute(params![
                    &id_str,
                    queue,
                    completed_at,
                    i64::from(pin_dep_completion)
                ])?;
            } else {
                tx.prepare_cached(UPD_COMPLETED_SQL)?
                    .execute(params![completed_at, &id_str])?;
                if let Some(res_bytes) = result_msgpack {
                    tx.prepare_cached(UPSERT_RES_SQL)?
                        .execute(params![&id_str, res_bytes, completed_at])?;
                }
                if pin_dep_completion {
                    tx.prepare_cached(UPSERT_DEP_PIN_SQL)?
                        .execute(params![&id_str, queue, completed_at])?;
                }
            }
            tx.commit()
        })();
        match res {
            Ok(()) => Ok(()),
            Err(e) => {
                self.record_error(&e);
                Err(XQueueError::Storage(e.to_string()))
            }
        }
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn mark_completed_batch_impl(
        &self,
        items: &[(CompactJobId, String, i64, Option<Box<[u8]>>, bool, bool)],
    ) -> XResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        let _ = self.flush_buffer_now();
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            {
                let mut upd_stmt = tx.prepare_cached(UPD_COMPLETED_SQL)?;
                let mut del_job_stmt = None;
                let mut del_res_stmt = None;
                let mut dep_comp_stmt = None;
                let mut res_stmt = None;
                let mut dep_pin_stmt = None;

                for (job_id, queue, completed_at, result_opt, remove_on_complete, pin_dep) in items
                {
                    let id_str = job_id.to_string_owned();
                    if *remove_on_complete {
                        let dj = match del_job_stmt.as_mut() {
                            Some(s) => s,
                            None => del_job_stmt.insert(tx.prepare_cached(DEL_JOB_SQL)?),
                        };
                        dj.execute([&id_str])?;
                        let dr = match del_res_stmt.as_mut() {
                            Some(s) => s,
                            None => del_res_stmt.insert(tx.prepare_cached(DEL_RES_SQL)?),
                        };
                        dr.execute([&id_str])?;
                        let dc = match dep_comp_stmt.as_mut() {
                            Some(s) => s,
                            None => dep_comp_stmt.insert(tx.prepare_cached(UPSERT_DEP_COMP_SQL)?),
                        };
                        dc.execute(params![
                            &id_str,
                            queue.as_str(),
                            *completed_at,
                            i64::from(*pin_dep)
                        ])?;
                    } else {
                        upd_stmt.execute(params![*completed_at, &id_str])?;
                        if let Some(res_bytes) = result_opt.as_deref() {
                            let rs = match res_stmt.as_mut() {
                                Some(s) => s,
                                None => res_stmt.insert(tx.prepare_cached(UPSERT_RES_SQL)?),
                            };
                            rs.execute(params![&id_str, res_bytes, *completed_at])?;
                        }
                        if *pin_dep {
                            let dp = match dep_pin_stmt.as_mut() {
                                Some(s) => s,
                                None => dep_pin_stmt.insert(tx.prepare_cached(UPSERT_DEP_PIN_SQL)?),
                            };
                            dp.execute(params![&id_str, queue.as_str(), *completed_at])?;
                        }
                    }
                }
            }
            tx.commit()
        })();
        match res {
            Ok(()) => Ok(()),
            Err(e) => {
                self.record_error(&e);
                Err(XQueueError::Storage(e.to_string()))
            }
        }
    }
}
