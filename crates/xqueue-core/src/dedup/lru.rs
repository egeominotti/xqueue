use ahash::AHashMap;
use std::hash::Hash;

/// Compact O(1) bounded LRU map using an arena-indexed doubly-linked list (no raw pointers, no Arc).
pub struct LruMap<K, V> {
    map: AHashMap<K, usize>,
    nodes: Vec<Option<LruNode<K, V>>>,
    free: Vec<usize>,
    head: usize, // most recently used
    tail: usize, // least recently used
    max_size: usize,
}

struct LruNode<K, V> {
    key: K,
    val: V,
    prev: usize,
    next: usize,
}

const LRU_NONE: usize = usize::MAX;

impl<K: Eq + Hash + Clone, V> LruMap<K, V> {
    pub fn new(max_size: usize) -> Self {
        Self {
            map: AHashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: LRU_NONE,
            tail: LRU_NONE,
            max_size: max_size.max(1),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    pub fn peek(&self, key: &K) -> Option<&V> {
        let &idx = self.map.get(key)?;
        self.nodes[idx].as_ref().map(|n| &n.val)
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        let &idx = self.map.get(key)?;
        self.move_to_front(idx);
        self.nodes[idx].as_ref().map(|n| &n.val)
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let &idx = self.map.get(key)?;
        self.move_to_front(idx);
        self.nodes[idx].as_mut().map(|n| &mut n.val)
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let room = self.max_size.saturating_sub(self.map.len());
        let want = additional.min(room);
        if want > 0 {
            self.map.reserve(want);
            self.nodes.reserve(want.saturating_sub(self.free.len()));
        }
    }

    /// Insert or update; returns evicted `(K, V)` if capacity overflowed.
    pub fn insert(&mut self, key: K, val: V) -> Option<(K, V)> {
        if self.map.len() < self.max_size {
            match self.map.entry(key.clone()) {
                std::collections::hash_map::Entry::Occupied(occ) => {
                    let idx = *occ.get();
                    if let Some(node) = self.nodes[idx].as_mut() {
                        node.val = val;
                    }
                    self.move_to_front(idx);
                    return None;
                }
                std::collections::hash_map::Entry::Vacant(vac) => {
                    let idx = if let Some(f) = self.free.pop() {
                        self.nodes[f] = Some(LruNode {
                            key,
                            val,
                            prev: LRU_NONE,
                            next: self.head,
                        });
                        f
                    } else {
                        let f = self.nodes.len();
                        self.nodes.push(Some(LruNode {
                            key,
                            val,
                            prev: LRU_NONE,
                            next: self.head,
                        }));
                        f
                    };
                    if self.head != LRU_NONE
                        && let Some(h) = self.nodes[self.head].as_mut()
                    {
                        h.prev = idx;
                    }
                    self.head = idx;
                    if self.tail == LRU_NONE {
                        self.tail = idx;
                    }
                    vac.insert(idx);
                    return None;
                }
            }
        }
        if let Some(&idx) = self.map.get(&key) {
            if let Some(node) = self.nodes[idx].as_mut() {
                node.val = val;
            }
            self.move_to_front(idx);
            return None;
        }
        let evicted = self.pop_lru();
        let idx = if let Some(f) = self.free.pop() {
            self.nodes[f] = Some(LruNode {
                key: key.clone(),
                val,
                prev: LRU_NONE,
                next: self.head,
            });
            f
        } else {
            let f = self.nodes.len();
            self.nodes.push(Some(LruNode {
                key: key.clone(),
                val,
                prev: LRU_NONE,
                next: self.head,
            }));
            f
        };
        if self.head != LRU_NONE
            && let Some(h) = self.nodes[self.head].as_mut()
        {
            h.prev = idx;
        }
        self.head = idx;
        if self.tail == LRU_NONE {
            self.tail = idx;
        }
        self.map.insert(key, idx);
        evicted
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let idx = self.map.remove(key)?;
        self.unlink(idx);
        let node = self.nodes[idx].take()?;
        self.free.push(idx);
        Some(node.val)
    }

    pub fn pop_lru(&mut self) -> Option<(K, V)> {
        if self.tail == LRU_NONE {
            return None;
        }
        let idx = self.tail;
        self.unlink(idx);
        let node = self.nodes[idx].take()?;
        self.map.remove(&node.key);
        self.free.push(idx);
        Some((node.key, node.val))
    }

    pub fn clear(&mut self) {
        self.map.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = LRU_NONE;
        self.tail = LRU_NONE;
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.map.keys()
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match self.nodes[idx].as_ref() {
            Some(n) => (n.prev, n.next),
            None => return,
        };
        if prev != LRU_NONE {
            if let Some(p) = self.nodes[prev].as_mut() {
                p.next = next;
            }
        } else {
            self.head = next;
        }
        if next != LRU_NONE {
            if let Some(n) = self.nodes[next].as_mut() {
                n.prev = prev;
            }
        } else {
            self.tail = prev;
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == idx {
            return;
        }
        self.unlink(idx);
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = LRU_NONE;
            node.next = self.head;
        }
        if self.head != LRU_NONE
            && let Some(h) = self.nodes[self.head].as_mut()
        {
            h.prev = idx;
        }
        self.head = idx;
        if self.tail == LRU_NONE {
            self.tail = idx;
        }
    }
}
