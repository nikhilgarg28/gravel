//! FIFO of validated, decompressed immutable groups, local to one shard owner.
//! A table incarnation is unique across shards and reopens. Old snapshots
//! and in-flight reads can safely finish after compaction or FIFO retirement.
use bytes::Bytes;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) type Key = (u64, u32);
pub(crate) fn incarnation() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// v2/v3 row positions are recorded while validating a cache fill.
/// v7 retains a checked payload with its own directory and leaves starts unused. Only resident
/// groups pay for this directory. There is no change to the persisted index.
pub(crate) struct Block {
    pub data: Bytes,
    pub starts: [u32; 28],
}

#[derive(Default)]
struct Cache {
    capacity: usize,
    used: usize,
    entries: HashMap<Key, Block>,
    order: VecDeque<Key>,
}

impl Cache {
    fn insert(&mut self, key: Key, block: Block) {
        if block.data.len() > self.capacity || self.entries.contains_key(&key) {
            return;
        }
        while self.capacity - self.used < block.data.len() {
            let oldest = self.order.pop_front().unwrap();
            self.used -= self.entries.remove(&oldest).unwrap().data.len();
        }
        self.used += block.data.len();
        self.order.push_back(key);
        self.entries.insert(key, block);
    }
}

thread_local! {
    static CACHE:RefCell<Cache>=RefCell::default();
}

pub(crate) fn configure(capacity: usize) {
    CACHE.with(|c| {
        *c.borrow_mut() = Cache {
            capacity,
            ..Cache::default()
        }
    });
}

pub(crate) fn lookup<T>(key: Key, read: impl FnOnce(&Block) -> T) -> (usize, Option<T>) {
    CACHE.with(|c| {
        let cache = c.borrow();
        (cache.capacity, cache.entries.get(&key).map(read))
    })
}

pub(crate) fn insert(key: Key, block: Block) {
    CACHE.with(|c| c.borrow_mut().insert(key, block));
}

#[cfg(test)]
mod tests {
    use super::*;
    impl From<&'static str> for Block {
        fn from(s: &'static str) -> Self {
            Self {
                data: Bytes::from_static(s.as_bytes()),
                starts: [0; 28],
            }
        }
    }
    #[test]
    fn duplicates_and_oversized_blocks_do_not_evict_and_slices_survive_eviction() {
        let mut c = Cache {
            capacity: 6,
            ..Cache::default()
        };
        c.insert((1, 0), "one".into());
        let first = c.entries[&(1, 0)].data.slice(0..2);
        c.insert((2, 0), "two".into());
        c.insert((1, 0), "one".into());
        c.insert((3, 0), "oversized".into());
        assert_eq!(c.used, 6);
        assert_eq!(c.order.len(), 2);
        c.insert((3, 0), "ok".into());
        assert_eq!(c.used, 5);
        assert!(!c.entries.contains_key(&(1, 0)));
        assert_eq!(first, "on");
    }
}
