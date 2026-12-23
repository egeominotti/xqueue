//! Cache-line-padded wait-free bounded SPSC ring buffer for zero-mutex cross-core
//! message passing between pinned Linux `io_uring` workers.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

const SPSC_CAPACITY: usize = 128; // power of 2; L1/L2-resident (~768 KiB total for 8x8 mesh)
const SPSC_MASK: usize = SPSC_CAPACITY - 1;

#[repr(align(64))]
struct CachePadded<T>(T);

pub(super) struct SpscQueue<T> {
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

// SAFETY: Strict single-producer (`from` core) / single-consumer (`to` core) ownership
// synchronized via `Acquire`/`Release` on `head` and `tail`.
unsafe impl<T: Send> Sync for SpscQueue<T> {}
unsafe impl<T: Send> Send for SpscQueue<T> {}

impl<T> SpscQueue<T> {
    pub(super) fn new() -> Self {
        let mut slots = Vec::with_capacity(SPSC_CAPACITY);
        for _ in 0..SPSC_CAPACITY {
            slots.push(UnsafeCell::new(MaybeUninit::uninit()));
        }
        Self {
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
            slots: slots.into_boxed_slice(),
        }
    }

    #[inline]
    pub(super) fn try_push(&self, item: T) -> Result<(), T> {
        let tail = self.tail.0.load(Ordering::Relaxed);
        let next = tail.wrapping_add(1);
        let head = self.head.0.load(Ordering::Acquire);
        if next.wrapping_sub(head) > SPSC_CAPACITY {
            return Err(item);
        }
        unsafe {
            (*self.slots[tail & SPSC_MASK].get()).write(item);
        }
        self.tail.0.store(next, Ordering::Release);
        Ok(())
    }

    #[inline]
    pub(super) fn try_pop(&self) -> Option<T> {
        let head = self.head.0.load(Ordering::Relaxed);
        let tail = self.tail.0.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let item = unsafe { (*self.slots[head & SPSC_MASK].get()).assume_init_read() };
        self.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(item)
    }
}

impl<T> Drop for SpscQueue<T> {
    fn drop(&mut self) {
        while self.try_pop().is_some() {}
    }
}
