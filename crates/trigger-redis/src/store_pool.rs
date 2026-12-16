use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep_until},
};

pub(super) struct StorePool<K, T> {
    slots: Arc<Semaphore>,
    idle: Mutex<Idle<K, T>>,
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
            idle: Mutex::new(Idle {
                entries: VecDeque::new(),
                reaping: false,
            }),
            capacity,
            timeout,
        })
    }

    pub async fn checkout(&self, handler: &Arc<K>) -> anyhow::Result<Slot<T>> {
        let mut idle = self.idle.lock().await;
        self.expire(&mut idle);
        // Handler identity isolates components even across different subscribers.
        if let Some(index) = idle
            .entries
            .iter()
            .rposition(|e| Arc::ptr_eq(&e.handler, handler))
        {
            return Ok(idle.entries.remove(index).unwrap().slot);
        }
        if let Ok(permit) = self.slots.clone().try_acquire_owned() {
            return Ok(Slot {
                value: None,
                _permit: permit,
            });
        }
        // Each checkout already owns a dispatch permit, and dispatch concurrency
        // never exceeds the store limit. At least one slot must therefore be idle.
        let mut oldest = idle
            .entries
            .pop_front()
            .ok_or_else(|| anyhow::anyhow!("Redis dispatch exceeded the live store budget"))?;
        oldest.slot.value = None;
        Ok(oldest.slot)
    }

    pub async fn checkin(self: &Arc<Self>, handler: Arc<K>, slot: Slot<T>) {
        let mut idle = self.idle.lock().await;
        if idle.entries.len() >= self.capacity {
            idle.entries.pop_front();
        }
        idle.entries.push_back(Entry {
            handler,
            slot,
            since: Instant::now(),
        });
        if !idle.reaping {
            idle.reaping = true;
            let pool = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(pool) = pool.upgrade() {
                    let mut idle = pool.idle.lock().await;
                    pool.expire(&mut idle);
                    let Some(oldest) = idle.entries.front() else {
                        idle.reaping = false;
                        break;
                    };
                    let Some(deadline) = oldest.since.checked_add(pool.timeout) else {
                        idle.reaping = false;
                        break;
                    };
                    drop(idle);
                    drop(pool);
                    sleep_until(deadline).await;
                }
            });
        }
    }

    fn expire(&self, idle: &mut Idle<K, T>) {
        while idle
            .entries
            .front()
            .is_some_and(|e| e.since.elapsed() >= self.timeout)
        {
            idle.entries.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::advance;

    #[tokio::test]
    async fn alternating_handlers_reclaim_one_live_store_before_instantiation() {
        let pool = StorePool::new(1, 64, Duration::from_secs(60));
        let allocator = Arc::new(Semaphore::new(1));
        let a = Arc::new("a");
        let b = Arc::new("b");
        for handler in [&a, &b, &a, &b] {
            let mut slot = pool.checkout(handler).await.unwrap();
            assert!(slot.value.is_none());
            slot.value = Some(allocator.clone().try_acquire_owned().unwrap());
            pool.checkin(handler.clone(), slot).await;
            assert_eq!(allocator.available_permits(), 0);
        }
        assert!(pool.checkout(&b).await.unwrap().value.is_some());
        assert_eq!(allocator.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn expires_under_a_hot_entry_and_during_silence() {
        let pool = StorePool::new(3, 2, Duration::from_secs(60));
        let handler = Arc::new("a");
        let mut older = pool.checkout(&handler).await.unwrap();
        let mut newer = pool.checkout(&handler).await.unwrap();
        let extra = pool.checkout(&handler).await.unwrap();
        pool.checkin(handler.clone(), extra).await;
        older.value = Some(1);
        newer.value = Some(2);
        pool.checkin(handler.clone(), older).await;
        advance(Duration::from_secs(30)).await;
        pool.checkin(handler.clone(), newer).await;
        assert_eq!(pool.slots.available_permits(), 1);
        for _ in 0..100 {
            let hot = pool.checkout(&handler).await.unwrap();
            assert_eq!(hot.value, Some(2));
            pool.checkin(handler.clone(), hot).await;
        }
        advance(Duration::from_secs(31)).await;
        tokio::task::yield_now().await;
        assert_eq!(pool.slots.available_permits(), 2);
        advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        assert_eq!(pool.slots.available_permits(), 3);
    }
}
