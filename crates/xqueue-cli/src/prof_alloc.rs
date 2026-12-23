//! Opt-in allocation counter wrapping `mimalloc::MiMalloc` (`--features prof-alloc`).
//! Zero runtime overhead on default builds; emits JSON allocation totals on exit when
//! `XQUEUE_PROF_ALLOC=1` (or writes to `XQUEUE_PROF_ALLOC_FILE`).

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicU64, Ordering};

static ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static DEALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static REALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicU64 = AtomicU64::new(0);
static PEAK_LIVE_BYTES: AtomicU64 = AtomicU64::new(0);

pub struct CountingMiMalloc;

#[inline]
fn record_add(bytes: u64) {
    ALLOC_BYTES.fetch_add(bytes, Ordering::Relaxed);
    let live = LIVE_BYTES.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK_LIVE_BYTES.fetch_max(live, Ordering::Relaxed);
}

#[inline]
fn record_sub(bytes: u64) {
    let mut cur = LIVE_BYTES.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(bytes);
        match LIVE_BYTES.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

unsafe impl GlobalAlloc for CountingMiMalloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { mimalloc::MiMalloc.alloc(layout) };
        if !ptr.is_null() {
            ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            record_add(layout.size() as u64);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { mimalloc::MiMalloc.alloc_zeroed(layout) };
        if !ptr.is_null() {
            ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            record_add(layout.size() as u64);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        DEALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        record_sub(layout.size() as u64);
        unsafe { mimalloc::MiMalloc.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let out = unsafe { mimalloc::MiMalloc.realloc(ptr, layout, new_size) };
        if !out.is_null() {
            REALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            let old = layout.size() as u64;
            let next = new_size as u64;
            if next >= old {
                record_add(next - old);
            } else {
                record_sub(old - next);
            }
        }
        out
    }
}

pub fn maybe_dump_report() {
    let file_path = std::env::var("XQUEUE_PROF_ALLOC_FILE").ok();
    let enabled = file_path.is_some() || std::env::var_os("XQUEUE_PROF_ALLOC").is_some();
    if !enabled {
        return;
    }
    let payload = format!(
        "{{\"allocs\":{},\"deallocs\":{},\"reallocs\":{},\"allocBytes\":{},\"liveBytes\":{},\"peakLiveBytes\":{}}}",
        ALLOC_CALLS.load(Ordering::Relaxed),
        DEALLOC_CALLS.load(Ordering::Relaxed),
        REALLOC_CALLS.load(Ordering::Relaxed),
        ALLOC_BYTES.load(Ordering::Relaxed),
        LIVE_BYTES.load(Ordering::Relaxed),
        PEAK_LIVE_BYTES.load(Ordering::Relaxed),
    );
    if let Some(path) = file_path {
        let _ = std::fs::write(path, format!("{payload}\n"));
    } else {
        eprintln!("XQUEUE_PROF_ALLOC_JSON={payload}");
    }
}
