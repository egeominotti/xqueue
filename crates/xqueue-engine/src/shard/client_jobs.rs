//! Sharded active-client job ownership map eliminating single-lock contention across
//! concurrent `PULLB` and `ACKB` worker connections.

use ahash::{AHashMap, AHashSet};
use parking_lot::RwLock;
use xqueue_core::{CompactJobId, CompactStr, shard_index};

const CLIENT_SHARDS: usize = 16;

type ClientJobShard = RwLock<AHashMap<String, AHashSet<CompactJobId>>>;

pub struct ShardedClientJobs {
    shards: Box<[ClientJobShard; CLIENT_SHARDS]>,
}

impl Default for ShardedClientJobs {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardedClientJobs {
    pub fn new() -> Self {
        Self {
            shards: Box::new(std::array::from_fn(|_| RwLock::new(AHashMap::new()))),
        }
    }

    #[inline]
    fn idx(client_id: &str) -> usize {
        shard_index(client_id, CLIENT_SHARDS)
    }

    #[inline]
    pub fn insert_one(&self, client_id: String, job_id: CompactJobId) {
        let mut map = self.shards[Self::idx(&client_id)].write();
        map.entry(client_id).or_default().insert(job_id);
    }

    #[inline]
    pub fn insert_batch(&self, client_id: CompactStr, job_ids: Vec<CompactJobId>) {
        if job_ids.is_empty() {
            return;
        }
        let mut map = self.shards[Self::idx(client_id.as_str())].write();
        if let Some(set) = map.get_mut(client_id.as_str()) {
            for id in job_ids {
                set.insert(id);
            }
        } else {
            let set = map.entry(client_id.into_string()).or_default();
            for id in job_ids {
                set.insert(id);
            }
        }
    }

    #[inline]
    pub fn remove_job(&self, client_id: &str, job_id: &CompactJobId) {
        if let Some(set) = self.shards[Self::idx(client_id)].write().get_mut(client_id) {
            set.remove(job_id);
        }
    }

    pub fn remove_batch(&self, items: Vec<(CompactStr, CompactJobId)>) {
        if items.is_empty() {
            return;
        }
        // Fast single-client path (99.9% of ACKB batches come from 1 worker connection!).
        let first_cid = &items[0].0;
        if items.iter().all(|(c, _)| c == first_cid) {
            if let Some(set) = self.shards[Self::idx(first_cid.as_str())]
                .write()
                .get_mut(first_cid.as_str())
            {
                for (_, id) in items {
                    set.remove(&id);
                }
            }
            return;
        }
        for (cid, id) in items {
            self.remove_job(cid.as_str(), &id);
        }
    }

    pub fn remove_client(&self, client_id: &str) -> Option<AHashSet<CompactJobId>> {
        self.shards[Self::idx(client_id)].write().remove(client_id)
    }

    pub fn stats(&self) -> (usize, usize) {
        let (mut clients, mut total) = (0usize, 0usize);
        for s in self.shards.iter() {
            let g = s.read();
            clients += g.len();
            total += g.values().map(|s| s.len()).sum::<usize>();
        }
        (clients, total)
    }
}
