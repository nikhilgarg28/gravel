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

#[derive(Default)]
struct Cache {
    capacity: usize,
    used: usize,
    entries: HashMap<Key, Bytes>,
    order: VecDeque<Key>,
}

impl Cache {
    fn insert(&mut self, key: Key, block: Bytes) {
        if block.len() > self.capacity || self.entries.contains_key(&key) {
            return;
        }
        while self.capacity - self.used < block.len() {
            let oldest = self.order.pop_front().unwrap();
            self.used -= self.entries.remove(&oldest).unwrap().len();
        }
        self.used += block.len();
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

pub(crate) fn lookup(key: Key) -> (usize, Option<Bytes>) {
    CACHE.with(|c| {
        let cache = c.borrow();
        (cache.capacity, cache.entries.get(&key).cloned())
    })
}

pub(crate) fn insert(key: Key, block: Bytes) {
    CACHE.with(|c| c.borrow_mut().insert(key, block));
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn duplicates_and_oversized_blocks_do_not_evict_and_slices_survive_eviction() {
        let mut c = Cache {
            capacity: 6,
            ..Cache::default()
        };
        c.insert((1, 0), "one".into());
        let first = c.entries[&(1, 0)].slice(0..2);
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
