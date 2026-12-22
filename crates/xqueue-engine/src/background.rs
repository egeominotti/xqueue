//! Background maintenance loops for `ShardedMemoryEngine`:
//! - Timeout deadline checks (100 ms precision)
//! - Two-phase stall & lock expiry sweeper (5 s, configurable)
//! - Cron scheduler firing loop (250 ms)
//! - DLQ auto-retry & expiry purge (60 s)
//! - Cleanup, bounded cache eviction, delayed promotion & worker pruning (10 s)

use crate::memory_engine::ShardedMemoryEngine;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub struct BackgroundTasksHandle {
    shutdown_tx: watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
}

impl BackgroundTasksHandle {
    pub async fn stop(self) {
        let _ = self.shutdown_tx.send(true);
        for h in self.handles {
            let _ = h.await;
        }
    }
}

/// Start all background maintenance tasks for a `ShardedMemoryEngine`.
pub fn start_background_tasks(engine: Arc<ShardedMemoryEngine>) -> BackgroundTasksHandle {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut handles = Vec::new();

    // 1. Fast tick (100ms): delayed-job wakeup notifications + active job timeout deadlines
    {
        let eng = Arc::clone(&engine);
        let mut rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = interval.tick() => {
                        eng.tick_timeouts_and_delayed().await;
                    }
                }
            }
        }));
    }

    // 2. Cron tick (200ms): evaluate due cron jobs & push with persist-before-push
    {
        let eng = Arc::clone(&engine);
        let mut rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(200));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = interval.tick() => {
                        eng.tick_crons().await;
                    }
                }
            }
        }));
    }

    // 3. Stall & lock expiry sweep (1s cadence so expired leases reclaim promptly)
    {
        let eng = Arc::clone(&engine);
        let mut rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = interval.tick() => {
                        eng.tick_stall_and_locks().await;
                    }
                }
            }
        }));
    }

    // 4. Maintenance sweep (10s): DLQ auto-retry/purge, worker cleanup, removedResults expiry, unique key prune, relay sweep
    {
        let eng = Arc::clone(&engine);
        let mut rx = shutdown_rx;
        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = interval.tick() => {
                        eng.tick_maintenance().await;
                    }
                }
            }
        }));
    }

    BackgroundTasksHandle {
        shutdown_tx,
        handles,
    }
}
