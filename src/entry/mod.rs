use crate::util;
use std::hash::Hash;

/// A cache entry.
/// Stores the key, value, list neighbors, and the entries ttl.
#[derive(Debug)]
pub(crate) struct CacheEntry<K: Hash + Eq, V: Clone> {
    pub(crate) key: K,
    pub(crate) value: V,
    // First half of bits is next, back half is prev.
    list_neighbors: u64,
    pub(crate) expires: u64,
}

impl<K: Hash + Eq, V: Clone> CacheEntry<K, V> {
    pub(crate) fn new(key: K, value: V, expires: u64) -> CacheEntry<K, V> {
        CacheEntry {
            key,
            value,
            list_neighbors: util::pointer_idx::null_neighbors(),
            expires,
        }
    }

    #[inline]
    pub(crate) fn swap_key(&mut self, new_key: K) -> K {
        std::mem::replace(&mut self.key, new_key)
    }

    #[inline]
    pub(crate) fn swap_value(&mut self, new_value: V) -> V {
        std::mem::replace(&mut self.value, new_value)
    }

    #[inline]
    pub(crate) fn set_expires(&mut self, expires: u64) {
        self.expires = expires;
    }

    #[inline]
    pub(crate) fn is_live(&self) -> bool {
        !util::is_expired(self.expires)
    }

    // All list pointer bit math.
    #[inline]
    pub(crate) fn clear_neighbors(&mut self) {
        self.list_neighbors = util::pointer_idx::null_neighbors();
    }

    /// Set the value of the next list slab pointer.
    #[inline]
    pub(crate) fn set_next(&mut self, next: Option<u32>) {
        self.list_neighbors = util::pointer_idx::set_next_pointer(self.list_neighbors, next);
    }

    /// Set the value of the prev list slab pointer.
    #[inline]
    pub(crate) fn set_prev(&mut self, prev: Option<u32>) {
        self.list_neighbors = util::pointer_idx::set_prev_pointer(self.list_neighbors, prev);
    }

    /// Get the prev pointer slab pointer.
    #[inline]
    pub(crate) fn prev(&self) -> Option<u32> {
        util::pointer_idx::get_prev_pointer(self.list_neighbors)
    }

    /// Get the next pointer slab pointer.
    #[inline]
    pub(crate) fn next(&self) -> Option<u32> {
        util::pointer_idx::get_next_pointer(self.list_neighbors)
    }
}
