use super::uuid_hex::{encode_canonical_lower_uuid, parse_canonical_lower_uuid};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::cmp::Ordering;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Current wall-clock epoch time in milliseconds.
#[inline]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// FNV-1a 32-bit hash matching xqueue's `fnv1a()` over UTF-8 bytes.
#[inline]
pub fn fnv1a_32(input: &str) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for b in input.as_bytes() {
        hash ^= *b as u32;
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// Default shard count: next power of 2 >= CPU cores, clamped to [4, 64].
pub fn shard_count() -> usize {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cpus.next_power_of_two().clamp(4, 64)
}

/// Deterministic shard index for a queue or job ID.
#[inline]
pub fn shard_index(key: &str, count: usize) -> usize {
    debug_assert!(count.is_power_of_two());
    (fnv1a_32(key) as usize) & (count - 1)
}

/// Monotonic UUIDv7 state to guarantee strict lexicographic ordering even within the same ms.
static LAST_UUID_TS_SEQ: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// Fast per-thread SplitMix64 PRNG seeded once from the OS CSPRNG (`rand::random()`)
    /// for UUIDv7 62-bit random tail (RFC 9562 Section 5.7).
    static UUID_RNG_STATE: std::cell::Cell<u64> = std::cell::Cell::new(rand::random());
}

#[inline]
fn next_uuid_rand64() -> u64 {
    UUID_RNG_STATE.with(|cell| {
        let mut z = cell.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        cell.set(z);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    })
}

/// Generate a strictly monotonic UUIDv7 as a 128-bit integer (zero heap allocation).
#[inline]
pub fn generate_uuid_v7_u128() -> u128 {
    generate_uuid_v7_u128_at(now_ms())
}

#[inline]
fn generate_uuid_v7_u128_at(now_ms_val: i64) -> u128 {
    let (ts, seq) = generate_uuid_v7_batch_u128(1, now_ms_val);
    let rand_tail: u64 = next_uuid_rand64();
    let ver_seq: u16 = 0x7000 | (seq as u16 & 0x0fff);
    let variant_rand: u64 = (0b10u64 << 62) | (rand_tail & 0x3fff_ffff_ffff_ffff);
    ((ts as u128) << 80) | ((ver_seq as u128) << 64) | (variant_rand as u128)
}

/// Reserve `count` consecutive monotonic UUIDv7 `(ts, seq)` slots with ONE single atomic CAS.
/// Returns `(start_ts, start_seq)` where item `i` uses slot `(start_ts << 12) + start_seq + i`.
#[inline]
pub fn generate_uuid_v7_batch_u128(count: usize, now_ms_val: i64) -> (u64, u64) {
    let n = count.max(1) as u64;
    let now = (now_ms_val.max(0) as u64) & 0x0000_ffff_ffff_ffff;
    let now_packed = now << 12;
    loop {
        let prev = LAST_UUID_TS_SEQ.load(AtomicOrdering::Relaxed);
        let start = if now_packed > prev { now_packed } else { prev + 1 };
        let end = start + n - 1;
        if LAST_UUID_TS_SEQ
            .compare_exchange_weak(prev, end, AtomicOrdering::Relaxed, AtomicOrdering::Relaxed)
            .is_ok()
        {
            return (start >> 12, start & 0x0fff);
        }
    }
}

/// Construct a shard-pinned RFC 9562 UUIDv7 `CompactJobId` from a reserved batch slot offset.
#[inline]
pub fn generate_job_id_from_ts_seq(start_ts: u64, start_seq: u64, offset: usize, shard: usize) -> CompactJobId {
    let packed = (start_ts << 12) + start_seq + (offset as u64);
    let ts = packed >> 12;
    let seq = packed & 0x0fff;
    let rand_tail = next_uuid_rand64();
    let ver_seq: u16 = 0x7000 | (seq as u16);
    let variant_rand: u64 = (0b10u64 << 62) | (rand_tail & 0x3fff_ffff_ffff_ffff);
    let mut bytes = (((ts as u128) << 80) | ((ver_seq as u128) << 64) | (variant_rand as u128)).to_be_bytes();
    bytes[15] = (bytes[15] & 0xc0) | ((shard as u8) & 0x3f);
    CompactJobId::UuidV7(bytes)
}

/// Generate a monotonic UUIDv7 job ID with zero heap allocation.
#[inline]
pub fn generate_job_id() -> CompactJobId {
    CompactJobId::UuidV7(generate_uuid_v7_u128().to_be_bytes())
}

/// Generate a monotonic UUIDv7 ID reusing a caller-supplied millisecond timestamp (zero alloc).
#[inline]
pub fn generate_job_id_at(now_ms_val: i64) -> CompactJobId {
    CompactJobId::UuidV7(generate_uuid_v7_u128_at(now_ms_val).to_be_bytes())
}

/// Generate a monotonic RFC 9562 UUIDv7 job ID carrying 6-bit shard affinity in byte 15
/// so `shards[sidx]` and `processing_shards[pidx]` co-locate on the exact same owner core.
#[inline]
pub fn generate_job_id_for_shard(shard: usize) -> CompactJobId {
    let mut bytes = generate_uuid_v7_u128().to_be_bytes();
    bytes[15] = (bytes[15] & 0xc0) | ((shard as u8) & 0x3f);
    CompactJobId::UuidV7(bytes)
}

/// Generate a monotonic UUIDv7 string (used for tokens, client IDs, cron/webhook IDs).
#[inline]
pub fn generate_uuid_v7_string() -> String {
    let bytes = generate_uuid_v7_u128().to_be_bytes();
    let mut buf = [0u8; 36];
    encode_canonical_lower_uuid(&bytes, &mut buf).to_owned()
}

/// Generate a monotonic UUIDv7 string reusing a caller-supplied millisecond timestamp
/// (avoids a redundant `clock_gettime` syscall on hot paths like `RelayStore::publish`).
#[inline]
pub fn generate_uuid_v7_string_at(now_ms_val: i64) -> String {
    let bytes = generate_uuid_v7_u128_at(now_ms_val).to_be_bytes();
    let mut buf = [0u8; 36];
    encode_canonical_lower_uuid(&bytes, &mut buf).to_owned()
}

/// Ultra-compact job identifier (24 bytes total via `[u8; 16]` alignment!):
/// - Generated UUIDv7 IDs occupy 16 inline bytes with ZERO heap allocation.
/// - Custom user IDs allocate a minimal `Box<str>` (exact fit, no String capacity slack).
#[derive(Clone, Eq)]
pub enum CompactJobId {
    UuidV7([u8; 16]),
    Custom(Box<str>),
}

impl CompactJobId {
    /// Parse an external wire/API string into a `CompactJobId`.
    /// Canonical lowercase hyphenated UUIDs are stored inline as `[u8; 16]`!
    #[inline]
    pub fn from_str_smart(s: &str) -> Self {
        if let Some(bytes) = parse_canonical_lower_uuid(s) {
            return Self::UuidV7(bytes);
        }
        Self::Custom(s.into())
    }

    #[inline]
    pub fn from_custom(s: impl Into<Box<str>>) -> Self { Self::from_str_smart(&s.into()) }

    #[inline]
    pub fn is_uuid(&self) -> bool { matches!(self, Self::UuidV7(_)) }

    /// Zero-allocation equality check against an arbitrary `&str`.
    #[inline]
    pub fn eq_str(&self, s: &str) -> bool {
        match self {
            Self::UuidV7(bytes) => parse_canonical_lower_uuid(s).is_some_and(|b| b == *bytes),
            Self::Custom(cur) => cur.as_ref() == s,
        }
    }

    /// Write canonical string representation into a stack buffer (no alloc for UUIDv7)
    /// or borrow the underlying `&str`.
    #[inline]
    pub fn with_str<R>(&self, f: impl FnOnce(&str) -> R) -> R {
        match self {
            Self::UuidV7(bytes) => {
                let mut buf = [0u8; 36];
                f(encode_canonical_lower_uuid(bytes, &mut buf))
            }
            Self::Custom(s) => f(s),
        }
    }

    #[inline]
    pub fn to_string_owned(&self) -> String {
        match self {
            Self::UuidV7(bytes) => {
                let mut buf = [0u8; 36];
                encode_canonical_lower_uuid(bytes, &mut buf).to_owned()
            }
            Self::Custom(s) => s.to_string(),
        }
    }

    #[inline]
    pub fn shard_for(&self, count: usize) -> usize {
        debug_assert!(count.is_power_of_two());
        match self {
            Self::UuidV7(b) => (b[15] as usize) & (count - 1),
            Self::Custom(s) => shard_index(s, count),
        }
    }
}

impl PartialEq for CompactJobId {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::UuidV7(a), Self::UuidV7(b)) => a == b,
            (Self::Custom(a), Self::Custom(b)) => a == b,
            _ => self.with_str(|a| other.with_str(|b| a == b)),
        }
    }
}

impl std::hash::Hash for CompactJobId {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::UuidV7(bytes) => state.write_u128(u128::from_ne_bytes(*bytes)),
            Self::Custom(s) => {
                state.write_u8(1);
                s.as_bytes().hash(state);
            }
        }
    }
}

impl Ord for CompactJobId {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            // Canonical lowercase hex UUIDv7 strings sort identically to big-endian bytes!
            (Self::UuidV7(a), Self::UuidV7(b)) => a.cmp(b),
            (Self::Custom(a), Self::Custom(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => self.with_str(|a| other.with_str(|b| a.as_bytes().cmp(b.as_bytes()))),
        }
    }
}

impl PartialOrd for CompactJobId {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for CompactJobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_str(|s| f.write_str(s))
    }
}

impl fmt::Debug for CompactJobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.with_str(|s| write!(f, "JobId({s})"))
    }
}

impl From<&str> for CompactJobId {
    #[inline]
    fn from(s: &str) -> Self { Self::from_str_smart(s) }
}
impl From<String> for CompactJobId {
    #[inline]
    fn from(s: String) -> Self { Self::from_str_smart(&s) }
}

impl Serialize for CompactJobId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.with_str(|s| serializer.serialize_str(s))
    }
}

impl<'de> Deserialize<'de> for CompactJobId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(Self::from_str_smart(&s))
    }
}
