use crate::entry::CacheEntry;
use std::hash::Hash;

/// The core methods required to satisfy shard backend storage. This allows for single threaded and
/// concurrent [`crate::core::SlabShard`] contexts to be able to use either plain Vec<Entry> or
/// SharedVecRef<Entry>.
pub(crate) trait SlabBackend<K: Hash + Eq, V: Clone> {
    // Push an entry into the slab.
    fn push_entry(&mut self, entry: CacheEntry<K, V>);
    // Get a reference to an entry in the slab.
    fn get_entry(&self, idx: usize) -> &CacheEntry<K, V>;
    // Get an exclusive reference to an entry in the slab.
    fn get_entry_mut(&mut self, idx: usize) -> &mut CacheEntry<K, V>;
    // Remove and entry by swapping it to the end of the slab and popping it off.
    fn swap_remove_entry(&mut self, idx: usize) -> CacheEntry<K, V>;
    // Get entry size.
    fn len(&self) -> usize;
    // Clear the entry.
    fn clear(&mut self);
}

/// Container to ensure the slab is cleared safely even when user code panics.
/// Simply wraps the slab in a type wrapper and clears the slab when dropped.
pub(crate) struct SlabClear<'a, K, V, Sl>
where
    K: Hash + Eq,
    V: Clone,
    Sl: SlabBackend<K, V>,
{
    slab: &'a mut Sl,
    _key: std::marker::PhantomData<K>,
    _value: std::marker::PhantomData<V>,
}

impl<'a, K, V, Sl> SlabClear<'a, K, V, Sl>
where
    K: Hash + Eq,
    V: Clone,
    Sl: SlabBackend<K, V>,
{
    pub(crate) fn new(slab: &'a mut Sl) -> Self {
        Self {
            slab,
            _key: std::marker::PhantomData,
            _value: std::marker::PhantomData,
        }
    }
}

impl<'a, K: Hash + Eq, V: Clone, Sl: SlabBackend<K, V>> Drop for SlabClear<'a, K, V, Sl> {
    // Clear the slab when the wrapper is dropped to ensure the slab is safely cleared.
    fn drop(&mut self) {
        self.slab.clear();
    }
}
