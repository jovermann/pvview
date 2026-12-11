//! Byte-budgeted least-recently-used cache used by the query and storage layers.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

/// Activity since startup or the last explicit reset.
#[derive(Clone, Copy, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// Lookups satisfied by a current entry.
    pub hits: u64,
    /// Lookups without a usable entry, including stale entries.
    pub misses: u64,
    /// Entries removed to make room within the budget.
    pub evictions: u64,
    /// Insertions skipped because the entry exceeded the budget.
    pub skipped: u64,
}

impl Activity {
    /// Accumulates counters from another set of cache entries.
    pub fn add(&mut self, other: Self) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.evictions += other.evictions;
        self.skipped += other.skipped;
    }
}

/// Occupancy and activity for one file resolution or the summary cache.
#[derive(Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheRow {
    /// Resident file or summary count.
    pub entries: usize,
    /// Estimated retained bytes.
    pub used_bytes: usize,
    /// Oldest cached sample timestamp, if any.
    pub oldest_timestamp_ms: Option<i64>,
    /// Newest cached sample timestamp, if any.
    pub newest_timestamp_ms: Option<i64>,
    /// Earliest insertion timestamp among entries still in the cache.
    pub oldest_filled_at_ms: Option<i64>,
    /// Latest insertion timestamp among entries still in the cache.
    pub newest_filled_at_ms: Option<i64>,
    /// Lookup and insertion activity for this class.
    #[serde(flatten)]
    pub activity: Activity,
}

impl CacheRow {
    /// Accounts for one resident entry and its inclusive data bounds, when known.
    pub fn include(&mut self, info: EntryInfo, bounds: Option<(i64, i64)>) {
        self.entries += 1;
        self.used_bytes += info.bytes;
        let filled_at = info.filled_at_ms;
        self.oldest_filled_at_ms = Some(
            self.oldest_filled_at_ms
                .map_or(filled_at, |t| t.min(filled_at)),
        );
        self.newest_filled_at_ms = Some(
            self.newest_filled_at_ms
                .map_or(filled_at, |t| t.max(filled_at)),
        );
        if let Some((oldest, newest)) = bounds {
            self.oldest_timestamp_ms =
                Some(self.oldest_timestamp_ms.map_or(oldest, |t| t.min(oldest)));
            self.newest_timestamp_ms =
                Some(self.newest_timestamp_ms.map_or(newest, |t| t.max(newest)));
        }
    }
}

/// Accounting metadata for a resident cache entry.
#[derive(Clone, Copy)]
pub struct EntryInfo {
    /// Number of retained bytes charged to this value.
    pub bytes: usize,
    /// Activity and occupancy group.
    pub class: &'static str,
    /// UTC Unix milliseconds when this value was inserted or replaced.
    pub filled_at_ms: i64,
}

/// One resident value, together with the metadata needed to account for it.
struct Entry<V> {
    /// Index into the recency order.
    tick: u64,
    /// Accounting information independent of recency.
    info: EntryInfo,
    /// Cached payload.
    value: V,
}

/// Least-recently-used cache keyed by K and storing values of type V. Each insertion supplies its
/// estimated retained size in bytes.
pub struct Cache<K, V> {
    entries: HashMap<K, Entry<V>>,
    /// Recency stamps ordered oldest first for eviction.
    by_use: BTreeMap<u64, K>,
    /// Monotonic stamp for insertions and hits.
    clock: u64,
    /// Sum of the byte charges of retained entries.
    used: usize,
    /// Maximum retained byte charge.
    limit: usize,
    /// Version used to discard cache writes that started before a clear.
    generation: u64,
    /// Bounded by the fixed set of file-resolution labels.
    activity: HashMap<&'static str, Activity>,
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
            generation: 0,
            activity: HashMap::new(),
        }
    }

    /// Looks up `key`. Updates recency and counts a hit only when `valid` accepts its value.
    /// Misses are attributed to `class`, including stale entries left for the caller to remove.
    pub fn get(
        &mut self,
        key: &K,
        class: &'static str,
        valid: impl FnOnce(&V) -> bool,
    ) -> Option<&V> {
        let entry = self
            .entries
            .get_mut(key)
            .filter(|entry| valid(&entry.value));
        let activity = self.activity.entry(class).or_default();
        let Some(entry) = entry else {
            activity.misses += 1;
            return None;
        };
        activity.hits += 1;
        self.by_use.remove(&entry.tick);
        self.clock += 1;
        entry.tick = self.clock;
        self.by_use.insert(entry.tick, key.clone());
        Some(&entry.value)
    }

    /// Removes `key` from both indexes and returns the owned value if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let entry = self.entries.remove(key)?;
        self.by_use.remove(&entry.tick);
        self.used -= entry.info.bytes;
        Some(entry.value)
    }

    /// Replaces `key` with `value`, charged at `bytes` bytes in `class`.
    /// Evicts older entries as needed and skips values too large for the cache.
    pub fn put(&mut self, key: K, value: V, bytes: usize, class: &'static str) {
        self.remove(&key);
        if bytes > self.limit || self.limit == 0 {
            self.activity.entry(class).or_default().skipped += 1;
            return;
        }
        // Keep the key and recency indexes in sync so each iteration frees
        // exactly the charge recorded for the evicted entry.
        while self.used > self.limit - bytes {
            let (_, oldest) = self
                .by_use
                .pop_first()
                .expect("cache usage without entries");
            let entry = self
                .entries
                .remove(&oldest)
                .expect("cache index out of sync");
            self.used -= entry.info.bytes;
            self.activity.entry(entry.info.class).or_default().evictions += 1;
        }
        self.clock += 1;
        self.used += bytes;
        self.by_use.insert(self.clock, key.clone());
        self.entries.insert(
            key,
            Entry {
                tick: self.clock,
                info: EntryInfo {
                    bytes,
                    class,
                    filled_at_ms: chrono::Utc::now().timestamp_millis(),
                },
                value,
            },
        );
    }

    /// Snapshot of the cache generation before doing work outside the cache lock.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Configured memory budget in bytes.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Returns tracked counters for `class`, including for an empty class.
    pub fn activity(&self, class: &str) -> Activity {
        self.activity.get(class).copied().unwrap_or_default()
    }

    /// Lists resident keys, values, and accounting metadata without recording cache hits.
    pub fn entries(&self) -> impl Iterator<Item = (&K, &V, EntryInfo)> {
        self.entries
            .iter()
            .map(|(key, entry)| (key, &entry.value, entry.info))
    }

    /// Removes resident values and invalidates outstanding insertions. When
    /// `reset_activity` is set, also zeroes the activity counters.
    pub fn clear(&mut self, reset_activity: bool) {
        self.entries.clear();
        self.by_use.clear();
        self.used = 0;
        self.generation += 1;
        if reset_activity {
            self.entries.shrink_to_fit();
            self.activity.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Cache;

    /// Checks that hits affect eviction order and oversized replacements free the old allocation.
    #[test]
    fn promotes_hits_and_evicts_to_budget() {
        let mut cache = Cache::new(10);
        cache.put("a", 1, 4, "raw");
        cache.put("b", 2, 4, "raw");
        assert_eq!(cache.get(&"a", "raw", |_| true), Some(&1));
        cache.put("c", 3, 5, "raw");
        assert_eq!(cache.get(&"b", "raw", |_| true), None);
        assert_eq!(cache.get(&"a", "raw", |_| true), Some(&1));
        assert_eq!(cache.get(&"c", "raw", |_| true), Some(&3));
        cache.put("c", 4, 11, "raw");
        assert_eq!(cache.get(&"c", "raw", |_| true), None);
        assert_eq!(cache.used, 4);
        assert_eq!(cache.activity("raw").evictions, 1);
        assert_eq!(cache.activity("raw").skipped, 1);
        assert!(cache.get(&"a", "raw", |_| false).is_none());
        assert_eq!(cache.activity("raw").hits, 3);
        assert_eq!(cache.activity("raw").misses, 3);
        cache.clear(true);
        assert_eq!(cache.entries().count(), 0);
        assert_eq!(cache.activity("raw").hits, 0);
    }
}
