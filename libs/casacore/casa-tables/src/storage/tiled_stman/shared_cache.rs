// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct SharedTileKey {
    pub(super) manager_id: u64,
    pub(super) cube_idx: usize,
    pub(super) target_col_idx: usize,
    pub(super) tile_index: usize,
    /// A surviving handle can retain older metadata after a table at the
    /// same path is rewritten. Keying on `is_bool` and `tile_nelem` ensures
    /// a stale handle's cached bytes never alias a differently typed or
    /// differently sized tile.
    pub(super) is_bool: bool,
    pub(super) tile_nelem: usize,
}

#[derive(Clone)]
pub(super) struct SharedTileEntry {
    pub(super) data: Arc<[u8]>,
    pub(super) bytes: usize,
    pub(super) last_used: u64,
}

pub(super) struct SharedTileCacheState {
    pub(super) budget_bytes: usize,
    pub(super) bytes_used: usize,
    pub(super) clock: u64,
    pub(super) next_manager_id: u64,
    pub(super) manager_ids: std::collections::HashMap<PathBuf, std::collections::HashMap<u32, u64>>,
    pub(super) active_managers: std::collections::HashSet<u64>,
    pub(super) entries: std::collections::HashMap<SharedTileKey, SharedTileEntry>,
}

impl SharedTileCacheState {
    fn new() -> Self {
        Self {
            budget_bytes: DEFAULT_TABLE_CACHE_BYTES,
            bytes_used: 0,
            clock: 0,
            next_manager_id: 1,
            manager_ids: std::collections::HashMap::new(),
            active_managers: std::collections::HashSet::new(),
            entries: std::collections::HashMap::new(),
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.clock = self.clock.wrapping_add(1);
        self.clock
    }

    pub(super) fn get(&mut self, key: &SharedTileKey) -> Option<Arc<[u8]>> {
        let tick = self.next_tick();
        let entry = self.entries.get_mut(key)?;
        entry.last_used = tick;
        Some(entry.data.clone())
    }

    fn set_budget(&mut self, budget_bytes: usize) {
        self.budget_bytes = budget_bytes;
        self.evict_to_budget();
    }

    fn reset_for_tests(&mut self) {
        self.entries.clear();
        self.manager_ids.clear();
        self.active_managers.clear();
        self.bytes_used = 0;
        self.clock = 0;
        self.next_manager_id = 1;
        self.budget_bytes = DEFAULT_TABLE_CACHE_BYTES;
    }

    pub(super) fn manager_id(&mut self, table_path: &Path, sequence: u32) -> u64 {
        if let Some(id) = self
            .manager_ids
            .get(table_path)
            .and_then(|ids| ids.get(&sequence))
        {
            return *id;
        }
        let id = self.next_manager_id;
        self.next_manager_id = self.next_manager_id.wrapping_add(1).max(1);
        self.manager_ids
            .entry(table_path.to_path_buf())
            .or_default()
            .insert(sequence, id);
        self.active_managers.insert(id);
        id
    }

    fn retire(&mut self, retired: impl Fn(u64) -> bool) {
        let mut freed = 0usize;
        self.active_managers.retain(|id| !retired(*id));
        self.entries.retain(|key, entry| {
            let keep = !retired(key.manager_id);
            if !keep {
                freed = freed.saturating_add(entry.bytes);
            }
            keep
        });
        self.bytes_used = self.bytes_used.saturating_sub(freed);
        if self.entries.is_empty() {
            self.bytes_used = 0;
        }
    }

    pub(super) fn insert(&mut self, key: SharedTileKey, data: Arc<[u8]>) -> Arc<[u8]> {
        let bytes = data.len();
        if self.budget_bytes == 0
            || bytes > self.budget_bytes
            || !self.active_managers.contains(&key.manager_id)
        {
            return data;
        }
        let tick = self.next_tick();
        if let Some(previous) = self.entries.insert(
            key,
            SharedTileEntry {
                data: data.clone(),
                bytes,
                last_used: tick,
            },
        ) {
            self.bytes_used = self.bytes_used.saturating_sub(previous.bytes);
        }
        self.bytes_used = self.bytes_used.saturating_add(bytes);
        self.evict_to_budget();
        data
    }

    fn evict_to_budget(&mut self) {
        while self.bytes_used > self.budget_bytes {
            let Some((evict_key, evict_bytes)) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, entry)| (key.clone(), entry.bytes))
            else {
                self.bytes_used = 0;
                break;
            };
            self.entries.remove(&evict_key);
            self.bytes_used = self.bytes_used.saturating_sub(evict_bytes);
        }
        if self.entries.is_empty() {
            self.bytes_used = 0;
        }
        // Bound `manager_ids` growth in long-running processes that read many
        // ephemeral tables without ever writing/invalidating them.
        if self.manager_ids.len() > 256 {
            let live_ids: std::collections::HashSet<u64> =
                self.entries.keys().map(|k| k.manager_id).collect();
            self.manager_ids.retain(|_, seqs| {
                seqs.retain(|_, id| {
                    let keep = live_ids.contains(id);
                    if !keep {
                        self.active_managers.remove(id);
                    }
                    keep
                });
                !seqs.is_empty()
            });
        }
    }
}

pub(super) static SHARED_TILE_CACHE: LazyLock<Mutex<SharedTileCacheState>> =
    LazyLock::new(|| Mutex::new(SharedTileCacheState::new()));
pub(super) const TILE_READ_SESSION_RECENT_TILE_COUNT: usize = 8;

pub(super) fn tile_cache_table_path(table_path: &Path) -> PathBuf {
    table_path
        .canonicalize()
        .unwrap_or_else(|_| table_path.to_path_buf())
}

/// Returns the current process-wide shared table-read cache budget in bytes:
/// 64 MiB until [`set_table_cache_budget_bytes`] changes it.
pub fn table_cache_budget_bytes() -> usize {
    SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned")
        .budget_bytes
}

/// Overrides the process-wide shared table-read cache budget in bytes.
///
/// The budget holds for the remainder of the process; excess cached data is
/// evicted immediately.
pub fn set_table_cache_budget_bytes(budget_bytes: usize) {
    SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned")
        .set_budget(budget_bytes);
}

#[cfg(test)]
pub(crate) fn reset_table_cache_budget_for_tests() {
    SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned")
        .reset_for_tests();
}

#[cfg(test)]
pub(crate) fn shared_tile_cache_entry_count() -> usize {
    SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned")
        .entries
        .len()
}

#[cfg(test)]
pub(super) fn shared_tile_cache_entry_count_for_table(table_path: &Path) -> usize {
    let table_path = tile_cache_table_path(table_path);
    let cache = SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned");
    let Some(ids) = cache.manager_ids.get(&table_path) else {
        return 0;
    };
    cache
        .entries
        .keys()
        .filter(|key| ids.values().any(|id| *id == key.manager_id))
        .count()
}

// A bounded invalidation token for retained readers. A hash collision can
// cause a harmless header reopen, so there is no registry of live paths.
const INVALIDATION_SLOTS: usize = 256;
static INVALIDATIONS: [std::sync::atomic::AtomicU64; INVALIDATION_SLOTS] =
    [const { std::sync::atomic::AtomicU64::new(0) }; INVALIDATION_SLOTS];

fn invalidation_slot(table_path: &Path) -> Option<usize> {
    #[cfg(unix)]
    {
        use std::hash::{DefaultHasher, Hash, Hasher};
        use std::os::unix::fs::MetadataExt;

        let metadata = std::fs::metadata(table_path).ok()?;
        let mut hash = DefaultHasher::new();
        (metadata.dev(), metadata.ino()).hash(&mut hash);
        Some(hash.finish() as usize % INVALIDATION_SLOTS)
    }
    #[cfg(not(unix))]
    {
        let _ = table_path;
        None
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct TableCacheGeneration {
    slot: usize,
    captured: u64,
}

impl TableCacheGeneration {
    pub(super) fn capture(table_path: &Path) -> Option<Self> {
        let slot = invalidation_slot(table_path)?;
        let captured = INVALIDATIONS[slot].load(std::sync::atomic::Ordering::Acquire);
        Some(Self { slot, captured })
    }

    pub(super) fn is_current(self) -> bool {
        INVALIDATIONS[self.slot].load(std::sync::atomic::Ordering::Acquire) == self.captured
    }
}

pub(crate) fn advance_table_cache_write_generation(table_path: &Path) {
    crate::bump_write_epoch();
    if let Some(slot) = invalidation_slot(table_path) {
        INVALIDATIONS[slot].fetch_add(1, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) fn invalidate_shared_tile_cache_for_table(table_path: &Path) {
    advance_table_cache_write_generation(table_path);
    evict_shared_tile_cache_for_table(table_path);
}

/// A new handle reads current tile bytes without advancing the native write generation.
pub(crate) fn evict_shared_tile_cache_for_table(table_path: &Path) {
    {
        let cache = SHARED_TILE_CACHE
            .lock()
            .expect("shared tile cache lock poisoned");
        if cache.manager_ids.is_empty() {
            return;
        }
    }
    let table_path = tile_cache_table_path(table_path);
    let mut cache = SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned");
    let Some(ids) = cache.manager_ids.remove(&table_path) else {
        return;
    };
    cache.retire(|generation| ids.values().any(|id| *id == generation));
}

/// Retire a single manager's generation so a reader already decoding an
/// old tile cannot publish it under the key used by a fresh reader.
pub(crate) fn invalidate_shared_tile_cache_for_manager(table_path: &Path, sequence: u32) {
    {
        let cache = SHARED_TILE_CACHE
            .lock()
            .expect("shared tile cache lock poisoned");
        if cache.manager_ids.is_empty() {
            return;
        }
    }
    let table_path = tile_cache_table_path(table_path);
    let mut cache = SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned");
    let Some(ids) = cache.manager_ids.get_mut(&table_path) else {
        return;
    };
    let retired = ids.remove(&sequence);
    if ids.is_empty() {
        cache.manager_ids.remove(&table_path);
    }
    if let Some(retired) = retired {
        cache.retire(|generation| generation == retired);
    }
}
