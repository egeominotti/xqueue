use ahash::AHashMap;
use parking_lot::RwLock;

/// Generational arena key (8 bytes total: 32-bit slot index + 32-bit generation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SlotKey {
    pub index: u32,
    pub generation: u32,
}

impl SlotKey {
    pub const NONE: Self = Self {
        index: u32::MAX,
        generation: 0,
    };

    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    #[inline]
    pub const fn is_none(self) -> bool {
        self.index == u32::MAX
    }
}

/// Interned symbol IDs (4 bytes each, zero heap overhead per job!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueueId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NameId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TagId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GroupSym(pub u32);

/// Thread-safe bidirectional string interner for queues, job names, tags, and group IDs.
/// Keeps a single `Box<str>` copy per unique symbol across millions of live jobs.
pub struct SymbolInterner {
    inner: RwLock<InternerState>,
}

struct InternerState {
    to_id: AHashMap<Box<str>, u32>,
    to_str: Vec<Box<str>>,
}

impl Default for SymbolInterner {
    fn default() -> Self {
        Self::new()
    }
}

impl SymbolInterner {
    pub fn new() -> Self {
        let mut to_id = AHashMap::with_capacity(64);
        let mut to_str = Vec::with_capacity(64);
        // Reserve symbol 0 for "default" job name.
        let default_sym: Box<str> = "default".into();
        to_id.insert(default_sym.clone(), 0);
        to_str.push(default_sym);
        Self {
            inner: RwLock::new(InternerState { to_id, to_str }),
        }
    }

    pub const DEFAULT_NAME_ID: NameId = NameId(0);

    #[inline]
    pub fn intern(&self, s: &str) -> u32 {
        {
            let guard = self.inner.read();
            if let Some(&id) = guard.to_id.get(s) {
                return id;
            }
        }
        let mut guard = self.inner.write();
        if let Some(&id) = guard.to_id.get(s) {
            return id;
        }
        let id = guard.to_str.len() as u32;
        let boxed: Box<str> = s.into();
        guard.to_id.insert(boxed.clone(), id);
        guard.to_str.push(boxed);
        id
    }

    #[inline]
    pub fn lookup(&self, s: &str) -> Option<u32> {
        self.inner.read().to_id.get(s).copied()
    }

    #[inline]
    pub fn resolve(&self, id: u32) -> Option<String> {
        self.inner
            .read()
            .to_str
            .get(id as usize)
            .map(|s| s.to_string())
    }

    #[inline]
    pub fn with_resolved<R>(&self, id: u32, f: impl FnOnce(Option<&str>) -> R) -> R {
        let guard = self.inner.read();
        f(guard.to_str.get(id as usize).map(|b| b.as_ref()))
    }

    #[inline]
    pub fn with_resolved_tags<R>(&self, tags: &[TagId], f: impl FnOnce(&[&str]) -> R) -> R {
        let guard = self.inner.read();
        let mut resolved: smallvec::SmallVec<[&str; 4]> = smallvec::SmallVec::new();
        for t in tags {
            if let Some(b) = guard.to_str.get(t.0 as usize) {
                resolved.push(b.as_ref());
            }
        }
        f(&resolved)
    }

    #[inline]
    pub fn intern_queue(&self, s: &str) -> QueueId {
        QueueId(self.intern(s))
    }

    #[inline]
    pub fn intern_name(&self, s: &str) -> NameId {
        if s == "default" {
            Self::DEFAULT_NAME_ID
        } else {
            NameId(self.intern(s))
        }
    }

    #[inline]
    pub fn intern_tag(&self, s: &str) -> TagId {
        TagId(self.intern(s))
    }

    #[inline]
    pub fn intern_group(&self, s: &str) -> GroupSym {
        GroupSym(self.intern(s))
    }

    /// Single-lock batch interning for `(name, group_id, tags)` on `JobRecord::from_input`.
    /// Acquires `self.inner.read()` once on the warm hit path instead of `2 + tags.len()` locks.
    pub fn intern_job_symbols(
        &self,
        name: &str,
        group_id: Option<&str>,
        tags: &[String],
    ) -> (NameId, u32, smallvec::SmallVec<[TagId; 4]>) {
        let mut tag_ids: smallvec::SmallVec<[TagId; 4]> = smallvec::SmallVec::new();
        {
            let guard = self.inner.read();
            let nid = if name == "default" {
                Some(Self::DEFAULT_NAME_ID)
            } else {
                guard.to_id.get(name).copied().map(NameId)
            };
            let gsym = match group_id {
                None => Some(u32::MAX),
                Some(g) => guard.to_id.get(g).copied(),
            };
            if let (Some(n), Some(g)) = (nid, gsym) {
                let mut all_tags = true;
                for t in tags {
                    if let Some(&tid) = guard.to_id.get(t.as_str()) {
                        tag_ids.push(TagId(tid));
                    } else {
                        all_tags = false;
                        break;
                    }
                }
                if all_tags {
                    return (n, g, tag_ids);
                }
            }
        }
        tag_ids.clear();
        let mut guard = self.inner.write();
        let mut get_or_ins = |s: &str| -> u32 {
            if let Some(&id) = guard.to_id.get(s) {
                return id;
            }
            let id = guard.to_str.len() as u32;
            let boxed: Box<str> = s.into();
            guard.to_id.insert(boxed.clone(), id);
            guard.to_str.push(boxed);
            id
        };
        let n = if name == "default" {
            Self::DEFAULT_NAME_ID
        } else {
            NameId(get_or_ins(name))
        };
        let g = group_id.map(&mut get_or_ins).unwrap_or(u32::MAX);
        for t in tags {
            tag_ids.push(TagId(get_or_ins(t.as_str())));
        }
        (n, g, tag_ids)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.read().to_str.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
