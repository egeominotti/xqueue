use super::record::JobRecord;
use crate::id::{QueueId, SlotKey};

/// Compact 16-byte global location descriptor in `job_index` (no heap allocations per transition!).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum JobLocationKind {
    Queue = 0,
    Processing = 1,
    Completed = 2,
    Dlq = 3,
    WaitingDeps = 4,
    WaitingChildren = 5,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobLocation {
    pub kind: JobLocationKind,
    pub shard_idx: u16,
    pub queue_id: QueueId,
    pub slot: SlotKey,
    pub delivery_gen: u32,
}

impl JobLocation {
    #[inline]
    pub const fn queue(shard_idx: usize, queue_id: QueueId, slot: SlotKey) -> Self {
        Self {
            kind: JobLocationKind::Queue,
            shard_idx: shard_idx as u16,
            queue_id,
            slot,
            delivery_gen: 0,
        }
    }

    #[inline]
    pub const fn processing(
        shard_idx: usize,
        queue_id: QueueId,
        slot: SlotKey,
        delivery_gen: u32,
    ) -> Self {
        Self {
            kind: JobLocationKind::Processing,
            shard_idx: shard_idx as u16,
            queue_id,
            slot,
            delivery_gen,
        }
    }

    #[inline]
    pub const fn completed(shard_idx: usize, queue_id: QueueId) -> Self {
        Self {
            kind: JobLocationKind::Completed,
            shard_idx: shard_idx as u16,
            queue_id,
            slot: SlotKey::NONE,
            delivery_gen: 0,
        }
    }

    #[inline]
    pub const fn dlq(shard_idx: usize, queue_id: QueueId) -> Self {
        Self {
            kind: JobLocationKind::Dlq,
            shard_idx: shard_idx as u16,
            queue_id,
            slot: SlotKey::NONE,
            delivery_gen: 0,
        }
    }

    #[inline]
    pub const fn waiting_deps(shard_idx: usize, queue_id: QueueId, slot: SlotKey) -> Self {
        Self {
            kind: JobLocationKind::WaitingDeps,
            shard_idx: shard_idx as u16,
            queue_id,
            slot,
            delivery_gen: 0,
        }
    }

    #[inline]
    pub const fn waiting_children(shard_idx: usize, queue_id: QueueId, slot: SlotKey) -> Self {
        Self {
            kind: JobLocationKind::WaitingChildren,
            shard_idx: shard_idx as u16,
            queue_id,
            slot,
            delivery_gen: 0,
        }
    }
}

/// Generational slab slot.
struct SlabSlot {
    generation: u32,
    record: Option<JobRecord>,
}

/// Generational arena storing live `JobRecord`s with O(1) insert/get/remove and memory shrinking.
#[derive(Default)]
pub struct JobSlab {
    slots: Vec<SlabSlot>,
    free_list: Vec<u32>,
    live: usize,
}

impl JobSlab {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.live
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.live == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let needed = additional.saturating_sub(self.free_list.len());
        if needed > 0 {
            self.slots.reserve(needed);
        }
    }

    #[inline]
    pub fn insert(&mut self, record: JobRecord) -> SlotKey {
        self.live += 1;
        if let Some(idx) = self.free_list.pop() {
            let slot = &mut self.slots[idx as usize];
            slot.record = Some(record);
            SlotKey::new(idx, slot.generation)
        } else {
            let idx = self.slots.len() as u32;
            self.slots.push(SlabSlot {
                generation: 1,
                record: Some(record),
            });
            SlotKey::new(idx, 1)
        }
    }

    #[inline]
    pub fn get(&self, key: SlotKey) -> Option<&JobRecord> {
        let slot = self.slots.get(key.index as usize)?;
        if slot.generation == key.generation {
            slot.record.as_ref()
        } else {
            None
        }
    }

    #[inline]
    pub fn get_mut(&mut self, key: SlotKey) -> Option<&mut JobRecord> {
        let slot = self.slots.get_mut(key.index as usize)?;
        if slot.generation == key.generation {
            slot.record.as_mut()
        } else {
            None
        }
    }

    #[inline]
    pub fn get_by_index(&self, index: u32) -> Option<&JobRecord> {
        self.slots.get(index as usize)?.record.as_ref()
    }

    #[inline]
    pub fn get_by_index_mut(&mut self, index: u32) -> Option<&mut JobRecord> {
        self.slots.get_mut(index as usize)?.record.as_mut()
    }

    #[inline]
    pub fn key_at(&self, index: u32) -> Option<SlotKey> {
        let slot = self.slots.get(index as usize)?;
        if slot.record.is_some() {
            Some(SlotKey::new(index, slot.generation))
        } else {
            None
        }
    }

    #[inline]
    pub fn remove(&mut self, key: SlotKey) -> Option<JobRecord> {
        let slot = self.slots.get_mut(key.index as usize)?;
        if slot.generation != key.generation {
            return None;
        }
        let rec = slot.record.take()?;
        slot.generation = slot.generation.wrapping_add(1).max(1);
        self.free_list.push(key.index);
        self.live -= 1;
        Some(rec)
    }

    /// Reclaim trailing free memory when a large queue drains completely!
    pub fn compact_if_empty(&mut self) {
        if self.live == 0 && self.slots.capacity() > 1024 {
            self.slots.clear();
            self.slots.shrink_to_fit();
            self.free_list.clear();
            self.free_list.shrink_to_fit();
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (SlotKey, &JobRecord)> {
        self.slots.iter().enumerate().filter_map(|(i, s)| {
            s.record
                .as_ref()
                .map(|r| (SlotKey::new(i as u32, s.generation), r))
        })
    }
}
