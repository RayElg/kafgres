//! Partitions whose recovered log could not be reconciled at start. Serving one would hand
//! `read_committed` consumers aborted records whose abort-index rows were never rebuilt, so
//! its reads and appends fail until the broker's retry succeeds. The rest of the node serves.

use pgrx::prelude::*;
use std::cell::Cell;
use std::sync::atomic::{AtomicU32, Ordering};

use super::{StoreError, StoreResult, TopicId};

/// More than this many failing at once and the broker serves nothing, as before fencing.
pub const MAX_FENCED: usize = 64;

#[derive(Clone, Copy)]
pub struct Fenced {
    len: usize,
    parts: [(TopicId, i32); MAX_FENCED],
}

impl Fenced {
    pub const EMPTY: Fenced = Fenced { len: 0, parts: [(0, 0); MAX_FENCED] };

    fn holds(&self, topic: TopicId, partition: i32) -> bool {
        self.parts[..self.len].contains(&(topic, partition))
    }
}

unsafe impl pgrx::PGRXSharedMemory for Fenced {}

pub static FENCED: pgrx::PgLwLock<Fenced> = unsafe { pgrx::PgLwLock::new(c"kafgres_fenced") };

/// `FENCED.len`, so the common case of none takes no lock.
pub static FENCED_COUNT: pgrx::PgAtomic<AtomicU32> =
    unsafe { pgrx::PgAtomic::new(c"kafgres_fenced_count") };

thread_local! {
    /// Set while the broker reconciles a fenced partition, which must read and append to it.
    static RECONCILING: Cell<bool> = const { Cell::new(false) };
}

pub fn init_shmem() {
    pgrx::pg_shmem_init!(FENCED = Fenced::EMPTY);
    pgrx::pg_shmem_init!(FENCED_COUNT);
}

/// `Err(PartitionOffline)` for a fenced partition, outside its reconcile.
pub fn check(topic: TopicId, partition: i32) -> StoreResult<()> {
    if FENCED_COUNT.get().load(Ordering::Acquire) == 0 || RECONCILING.with(|r| r.get()) {
        return Ok(());
    }
    if FENCED.share().holds(topic, partition) {
        return Err(StoreError::PartitionOffline);
    }
    Ok(())
}

pub fn is_fenced(topic: TopicId, partition: i32) -> bool {
    check(topic, partition).is_err()
}

/// Fence a partition; `false` when the table is full and it could not be.
pub fn fence(topic: TopicId, partition: i32) -> bool {
    let mut f = FENCED.exclusive();
    if f.holds(topic, partition) {
        return true;
    }
    if f.len == MAX_FENCED {
        return false;
    }
    let len = f.len;
    f.parts[len] = (topic, partition);
    f.len += 1;
    FENCED_COUNT.get().store(f.len as u32, Ordering::Release);
    true
}

pub fn lift(topic: TopicId, partition: i32) {
    crate::producer::unskip(topic, partition);
    let mut f = FENCED.exclusive();
    let len = f.len;
    if let Some(i) = f.parts[..len].iter().position(|&p| p == (topic, partition)) {
        f.parts.swap(i, len - 1);
        f.len -= 1;
        FENCED_COUNT.get().store(f.len as u32, Ordering::Release);
    }
}

pub fn fenced() -> Vec<(TopicId, i32)> {
    let f = FENCED.share();
    f.parts[..f.len].to_vec()
}

/// Run `f` with the fence lifted for this process: the reconcile itself.
pub fn reconciling<T>(f: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            RECONCILING.with(|r| r.set(false));
        }
    }
    RECONCILING.with(|r| r.set(true));
    let _reset = Reset;
    f()
}
