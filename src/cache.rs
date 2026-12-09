//! Byte-budgeted least-recently-used cache used by the query and storage layers.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

/// Least-recently-used cache keyed by K and storing values of type V. Each insertion supplies its
/// estimated retained size in bytes.
pub struct Cache<K, V> {
    /// Key to (recency stamp, charged bytes, value).
    entries: HashMap<K, (u64, usize, V)>,
    /// Recency stamps ordered oldest first for eviction.
    by_use: BTreeMap<u64, K>,
    /// Monotonic stamp for insertions and hits.
    clock: u64,
    /// Sum of the byte charges of retained entries.
    used: usize,
    /// Maximum retained byte charge.
    limit: usize,
}

impl<K: Eq + Hash + Clone, V> Cache<K, V> {
    /// Creates an empty cache with a byte budget of `limit`. Zero disables retention.
    pub fn new(limit: usize) -> Self {
        Self {
            entries: HashMap::new(),
            by_use: BTreeMap::new(),
            clock: 0,
            used: 0,
            limit,
        }
    }

    /// Looks up `key` and promotes it to most recently used. Returns a borrowed value if present.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        let (tick, _, value) = self.entries.get_mut(key)?;
        self.by_use.remove(tick);
        self.clock += 1;
        *tick = self.clock;
        self.by_use.insert(*tick, key.clone());
        Some(value)
    }

    /// Removes `key` from both indexes and returns the owned value if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let (tick, bytes, value) = self.entries.remove(key)?;
        self.by_use.remove(&tick);
        self.used -= bytes;
        Some(value)
    }

    /// Replaces `key` with `value`, charged at `bytes` bytes. Evicts older entries as needed. An
    /// oversized value is dropped after removing any previous entry for the key.
    pub fn put(&mut self, key: K, value: V, bytes: usize) {
        self.remove(&key);
        if bytes > self.limit || self.limit == 0 {
            return;
        }
        // Keep the key and recency indexes in sync so each iteration frees
        // exactly the charge recorded for the evicted entry.
        while self.used > self.limit - bytes {
            let (_, oldest) = self
                .by_use
                .pop_first()
                .expect("cache usage without entries");
            let (_, size, _) = self
                .entries
                .remove(&oldest)
                .expect("cache index out of sync");
            self.used -= size;
        }
        self.clock += 1;
        self.used += bytes;
        self.by_use.insert(self.clock, key.clone());
        self.entries.insert(key, (self.clock, bytes, value));
    }

    /// Removes all cached values and resets the byte accounting.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.by_use.clear();
        self.used = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::Cache;

    /// Checks that hits affect eviction order and oversized replacements free the old allocation.
    #[test]
    fn promotes_hits_and_evicts_to_budget() {
        let mut cache = Cache::new(10);
        cache.put("a", 1, 4);
        cache.put("b", 2, 4);
        assert_eq!(cache.get(&"a"), Some(&1));
        cache.put("c", 3, 5);
        assert_eq!(cache.get(&"b"), None);
        assert_eq!(cache.get(&"a"), Some(&1));
        assert_eq!(cache.get(&"c"), Some(&3));
        cache.put("c", 4, 11);
        assert_eq!(cache.get(&"c"), None);
        assert_eq!(cache.used, 4);
    }
}
