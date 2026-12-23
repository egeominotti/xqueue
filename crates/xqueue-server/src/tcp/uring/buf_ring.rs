//! Linux 5.19+ `io_uring` Registered Provided Buffer Ring (`IORING_REGISTER_PBUF_RING`)
//! for zero-rearm multishot socket reads (`opcode::RecvMulti`).

use io_uring::IoUring;
use io_uring::types::BufRingEntry;
use std::sync::atomic::{AtomicU16, Ordering};

const _: () = assert!(std::mem::size_of::<BufRingEntry>() == 16);

pub(super) const PBUF_BGID: u16 = 1;
const RING_ENTRIES: u16 = 64; // power of 2; 64 * 16 B = 1024 B (<= 1 page)
const RING_MASK: u16 = RING_ENTRIES - 1;
const BUF_SIZE: usize = 4 * 1024; // 4 KiB (1 page) -> 256 KiB/core (2 MiB total across 8 cores)

pub(super) struct ProvidedBufRing {
    ring_ptr: *mut BufRingEntry,
    buf_base: *mut u8,
    mmap_len: usize,
    tail: u16,
    registered: bool,
}

impl ProvidedBufRing {
    /// Allocate a single page-aligned anonymous `mmap` holding both the `io_uring_buf_ring`
    /// header and the `RING_ENTRIES * BUF_SIZE` receive buffers (zero `mimalloc` per-thread
    /// arena pages touched at idle; Linux demand-pages buffers only on first socket read).
    /// Returns `None` on Linux 5.10-5.18 or restricted kernels so caller falls back to `Recv`.
    pub(super) fn try_new(ring: &IoUring) -> Option<Self> {
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as usize;
        let ring_bytes = (RING_ENTRIES as usize) * std::mem::size_of::<BufRingEntry>();
        let ring_aligned = ring_bytes.div_ceil(page_size) * page_size;
        let buf_bytes = (RING_ENTRIES as usize) * BUF_SIZE;
        let mmap_len = ring_aligned + buf_bytes;

        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                mmap_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED || ptr.is_null() {
            return None;
        }

        let ring_ptr = ptr.cast::<BufRingEntry>();
        let buf_base = unsafe { ptr.cast::<u8>().add(ring_aligned) };
        let mut br = Self {
            ring_ptr,
            buf_base,
            mmap_len,
            tail: 0,
            registered: false,
        };

        let reg = unsafe {
            ring.submitter()
                .register_buf_ring_with_flags(ring_ptr as u64, RING_ENTRIES, PBUF_BGID, 0)
        };
        if reg.is_err() {
            return None;
        }
        br.registered = true;

        for bid in 0..RING_ENTRIES {
            br.push_entry(bid);
        }
        br.publish_tail();
        Some(br)
    }

    #[inline]
    pub(super) fn slice(&self, bid: u16, len: usize) -> Option<&[u8]> {
        if bid >= RING_ENTRIES || len > BUF_SIZE {
            return None;
        }
        let start = (bid as usize) * BUF_SIZE;
        Some(unsafe { std::slice::from_raw_parts(self.buf_base.add(start), len) })
    }

    #[inline]
    pub(super) fn recycle(&mut self, bid: u16) {
        if bid >= RING_ENTRIES {
            return;
        }
        self.push_entry(bid);
        self.publish_tail();
    }

    #[inline]
    fn push_entry(&mut self, bid: u16) {
        let idx = (self.tail & RING_MASK) as usize;
        let buf_addr = unsafe { self.buf_base.add((bid as usize) * BUF_SIZE) } as u64;
        unsafe {
            let entry = &mut *self.ring_ptr.add(idx);
            entry.set_addr(buf_addr);
            entry.set_len(BUF_SIZE as u32);
            entry.set_bid(bid);
        }
        self.tail = self.tail.wrapping_add(1);
    }

    #[inline]
    fn publish_tail(&self) {
        // Linux UAPI `struct io_uring_buf_ring` places `tail: u16` at byte offset 14 of entry 0.
        unsafe {
            let tail_ptr = self.ring_ptr.cast::<u8>().add(14).cast::<AtomicU16>();
            (*tail_ptr).store(self.tail, Ordering::Release);
        }
    }

    /// Unregister the buffer ring BEFORE `IoUring` is dropped so the kernel releases
    /// all references while `mmap` and `storage` remain valid.
    pub(super) fn unregister(&mut self, ring: &IoUring) {
        if self.registered {
            let _ = ring.submitter().unregister_buf_ring(PBUF_BGID);
            self.registered = false;
        }
    }
}

impl Drop for ProvidedBufRing {
    fn drop(&mut self) {
        if !self.ring_ptr.is_null() {
            unsafe {
                libc::munmap(self.ring_ptr.cast::<libc::c_void>(), self.mmap_len);
            }
            self.ring_ptr = std::ptr::null_mut();
        }
    }
}
