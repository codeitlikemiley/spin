use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until},
};

pub(super) struct StorePool<K, T> {
    slots: Arc<Semaphore>,
    idle: Mutex<Idle<K, T>>,
    retired: Notify,
    capacity: usize,
    pub(super) timeout: Duration,
}

pub(super) struct Slot<T> {
    // Field order matters: release Wasmtime resources before returning the permit.
    pub value: Option<T>,
    _permit: OwnedSemaphorePermit,
}

struct Entry<K, T> {
    handler: Arc<K>,
    slot: Slot<T>,
    since: Instant,
}

struct Idle<K, T> {
    entries: VecDeque<Entry<K, T>>,
    reaping: bool,
}

impl<K: Send + Sync + 'static, T: Send + 'static> StorePool<K, T> {
    pub fn new(limit: usize, capacity: usize, timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(limit)),
            retired: Notify::new(),
            idle: Mutex::new(Idle {
                entries: VecDeque::new(),
                reaping: false,
            }),
            capacity,
            timeout,
        })
    }

    pub async fn checkout(&self, handler: &Arc<K>) -> Slot<T> {
        loop {
            let retired = {
                let mut idle = self.idle.lock().unwrap();
                // Handler identity isolates components even across subscribers.
                let matching = idle
                    .entries
                    .iter()
                    .rposition(|e| Arc::ptr_eq(&e.handler, handler));
                if let Some(index) = matching {
                    let entry = idle.entries.remove(index).unwrap();
                    drop(idle);
                    let mut slot = entry.slot;
                    if entry.since.elapsed() >= self.timeout {
                        slot.value = None;
                    }
                    return slot;
                }
                // Subscribe before probing: retirement can finish concurrently.
                let retired = self.retired.notified();
                if let Ok(permit) = self.slots.clone().try_acquire_owned() {
                    return Slot {
                        value: None,
                        _permit: permit,
                    };
                }
                if let Some(mut oldest) = idle.entries.pop_front() {
                    drop(idle);
                    oldest.slot.value = None;
                    return oldest.slot;
                }
                // Dispatch concurrency never exceeds the slot limit. The only
                // missing slots are being destroyed outside this lock.
                retired
            };
            retired.await;
        }
    }

    pub fn checkin(self: &Arc<Self>, handler: Arc<K>, slot: Slot<T>) {
        let mut idle = self.idle.lock().unwrap();
        let evicted = if idle.entries.len() >= self.capacity {
            idle.entries.pop_front()
        } else {
            None
        };
        idle.entries.push_back(Entry {
            handler,
            slot,
            since: Instant::now(),
        });
        let start_reaper = !idle.reaping;
        idle.reaping = true;
        drop(idle);
        if let Some(entry) = evicted {
            self.retire(entry);
        }
        if start_reaper {
            let pool = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(pool) = pool.upgrade() {
                    let Some(deadline) = pool.reap() else { break };
                    drop(pool);
                    sleep_until(deadline).await;
                }
            });
        }
    }

    fn reap(&self) -> Option<Instant> {
        loop {
            let mut idle = self.idle.lock().unwrap();
            let deadline = idle
                .entries
                .front()
                .and_then(|e| e.since.checked_add(self.timeout));
            match deadline {
                None => {
                    idle.reaping = false;
                    return None;
                }
                Some(t) if t > Instant::now() => return Some(t),
                Some(_) => {
                    let entry = idle.entries.pop_front().unwrap();
                    drop(idle);
                    self.retire(entry);
                }
            }
        }
    }

    fn retire(&self, entry: Entry<K, T>) {
        drop(entry);
        self.retired.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::advance;

    #[tokio::test]
    async fn checkout_waits_for_retiring_store_to_release_its_slot() {
        let pool = StorePool::new(1, 1, Duration::from_secs(60));
        let handler = Arc::new("a");
        let mut slot = pool.checkout(&handler).await;
        slot.value = Some(42);
        pool.checkin(handler.clone(), slot);
        let retiring = pool.idle.lock().unwrap().entries.pop_front().unwrap();
        let mut checkout = std::pin::pin!(pool.checkout(&handler));
        assert!(futures::poll!(&mut checkout).is_pending());
        pool.retire(retiring);
        assert!(checkout.await.value.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn store_destruction_runs_outside_lock_before_permit_release() {
        struct Probe(std::sync::Weak<StorePool<u8, Probe>>);
        impl Drop for Probe {
            fn drop(&mut self) {
                let pool = self.0.upgrade().unwrap();
                assert!(pool.idle.try_lock().is_ok());
                assert_eq!(pool.slots.available_permits(), 0);
            }
        }
        let pool = StorePool::new(1, 1, Duration::from_secs(1));
        let handler = Arc::new(1);
        let mut slot = pool.checkout(&handler).await;
        slot.value = Some(Probe(Arc::downgrade(&pool)));
        pool.checkin(handler.clone(), slot);
        let mut next = pool.checkout(&Arc::new(2)).await;
        assert!(next.value.is_none());
        next.value = Some(Probe(Arc::downgrade(&pool)));
        pool.checkin(handler.clone(), next);
        advance(Duration::from_secs(2)).await;
        assert!(pool.checkout(&handler).await.value.is_none());
    }

    #[tokio::test]
    async fn alternating_handlers_reclaim_one_live_store_before_instantiation() {
        let pool = StorePool::new(1, 64, Duration::from_secs(60));
        let allocator = Arc::new(Semaphore::new(1));
        let a = Arc::new("a");
        let b = Arc::new("b");
        for handler in [&a, &b, &a, &b] {
            let mut slot = pool.checkout(handler).await;
            assert!(slot.value.is_none());
            slot.value = Some(allocator.clone().try_acquire_owned().unwrap());
            pool.checkin(handler.clone(), slot);
            assert_eq!(allocator.available_permits(), 0);
        }
        assert!(pool.checkout(&b).await.value.is_some());
        assert_eq!(allocator.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn expires_under_a_hot_entry_and_during_silence() {
        let pool = StorePool::new(3, 2, Duration::from_secs(60));
        let handler = Arc::new("a");
        let mut older = pool.checkout(&handler).await;
        let mut newer = pool.checkout(&handler).await;
        let extra = pool.checkout(&handler).await;
        pool.checkin(handler.clone(), extra);
        older.value = Some(1);
        newer.value = Some(2);
        pool.checkin(handler.clone(), older);
        advance(Duration::from_secs(30)).await;
        pool.checkin(handler.clone(), newer);
        assert_eq!(pool.slots.available_permits(), 1);
        for _ in 0..100 {
            let hot = pool.checkout(&handler).await;
            assert_eq!(hot.value, Some(2));
            pool.checkin(handler.clone(), hot);
        }
        advance(Duration::from_secs(31)).await;
        tokio::task::yield_now().await;
        assert_eq!(pool.slots.available_permits(), 2);
        advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        assert_eq!(pool.slots.available_permits(), 3);
    }
}
