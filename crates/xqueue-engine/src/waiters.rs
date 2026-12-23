//! Queue-scoped long-poll WaiterManager prioritizing unfiltered (`immediate`) waiters
//! before filtered (`deferred` — tags/minWaitMs/minWaiting/group.batch) waiters,
//! broadcasting surplus wakeups to all deferred waiters so heterogeneous capability pools never starve.

use ahash::AHashMap;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Default)]
struct QueueWaiters {
    immediate: VecDeque<Arc<Notify>>,
    deferred: Vec<Arc<Notify>>,
}

pub struct WaiterManager {
    queues: Mutex<AHashMap<String, QueueWaiters>>,
}

impl Default for WaiterManager {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII waiter registration that always unregisters on drop (timeout or disconnect cancel).
pub struct WaiterGuard<'a> {
    manager: &'a WaiterManager,
    queue: String,
    notify: Arc<Notify>,
    is_filtered: bool,
}

impl WaiterGuard<'_> {
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.manager
            .unregister(&self.queue, &self.notify, self.is_filtered);
    }
}

impl WaiterManager {
    pub fn new() -> Self {
        Self {
            queues: Mutex::new(AHashMap::new()),
        }
    }

    /// Register a waiter with an RAII drop guard so cancelled futures never leak.
    pub fn register_guard(&self, queue: &str, is_filtered: bool) -> WaiterGuard<'_> {
        let notify = self.register(queue, is_filtered);
        WaiterGuard {
            manager: self,
            queue: queue.to_string(),
            notify,
            is_filtered,
        }
    }

    /// Register a waiter for `queue` and return its `Notify` handle.
    pub fn register(&self, queue: &str, is_filtered: bool) -> Arc<Notify> {
        let notify = Arc::new(Notify::new());
        let mut map = self.queues.lock();
        let entry = map.entry(queue.to_string()).or_default();
        if is_filtered {
            entry.deferred.push(Arc::clone(&notify));
        } else {
            entry.immediate.push_back(Arc::clone(&notify));
        }
        notify
    }

    /// Remove a waiter handle on timeout or cancellation so disconnected sockets don't leak.
    pub fn unregister(&self, queue: &str, notify: &Arc<Notify>, is_filtered: bool) {
        let mut map = self.queues.lock();
        if let Some(entry) = map.get_mut(queue) {
            if is_filtered {
                entry.deferred.retain(|n| !Arc::ptr_eq(n, notify));
            } else {
                entry.immediate.retain(|n| !Arc::ptr_eq(n, notify));
            }
            if entry.immediate.is_empty() && entry.deferred.is_empty() {
                map.remove(queue);
            }
        }
    }

    /// Wake up to `count` unfiltered waiters first, then broadcast any surplus wakeup
    /// to ALL filtered (`deferred`) waiters so capability/tag/overflow pools never starve!
    pub fn notify(&self, queue: &str, mut count: usize) {
        if count == 0 {
            return;
        }
        let mut to_wake: Vec<Arc<Notify>> = Vec::new();
        {
            let mut map = self.queues.lock();
            if let Some(entry) = map.get_mut(queue) {
                while count > 0 {
                    if let Some(n) = entry.immediate.pop_front() {
                        to_wake.push(n);
                        count -= 1;
                    } else {
                        break;
                    }
                }
                if count > 0 && !entry.deferred.is_empty() {
                    to_wake.append(&mut entry.deferred);
                }
                if entry.immediate.is_empty() && entry.deferred.is_empty() {
                    map.remove(queue);
                }
            }
        }
        for n in to_wake {
            n.notify_one();
        }
    }

    /// Wake all waiters across all queues (used on graceful shutdown drain).
    pub fn notify_all(&self) {
        let mut all = Vec::new();
        {
            let mut map = self.queues.lock();
            for (_, mut entry) in map.drain() {
                all.extend(entry.immediate.drain(..));
                all.append(&mut entry.deferred);
            }
        }
        for n in all {
            n.notify_one();
        }
    }
}
