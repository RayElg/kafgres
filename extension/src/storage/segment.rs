//! Segment-file log storage: the only module permitted to do file I/O.

use crate::clock::now_millis;
use std::collections::HashMap;
use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use pgrx::prelude::*;

use kafgres_codec::records::{self, RecordBatch};

mod pending;

use super::pmeta;
use pending::PendingRing;
use super::{
    Claim, FetchSlice, IsolationLevel, LogStore, RawBatch, RetentionPolicy, StoreError, StoreResult,
    TopicId, TxnContext,
};

// Deferred physical partition drops for the current Postgres transaction.
// `(topic, partition, subxid)` so a rolled-back subtransaction only cancels its own drops.
thread_local! {
    static PENDING_DROPS: std::cell::RefCell<Option<Vec<(TopicId, i32, pg_sys::SubTransactionId)>>> =
        const { std::cell::RefCell::new(None) };
}

fn defer_partition_drop(topic: TopicId, partition: i32) {
    let subid = unsafe { pg_sys::GetCurrentSubTransactionId() };
    let first = PENDING_DROPS.with(|p| {
        let mut p = p.borrow_mut();
        let first = p.is_none();
        p.get_or_insert_with(Vec::new).push((topic, partition, subid));
        first
    });
    if first {
        pgrx::register_xact_callback(pgrx::PgXactCallbackEvent::Commit, || {
            let drops = PENDING_DROPS.with(|p| p.borrow_mut().take());
            if let Some(drops) = drops {
                for (t, part, _) in drops {
                    execute_partition_drop(t, part);
                }
            }
        });
        // The callbacks belong to this session, not to the prepared transaction: they would run
        // on its next commit, whatever became of the drop.
        pgrx::register_xact_callback(pgrx::PgXactCallbackEvent::PrePrepare, || {
            if PENDING_DROPS.with(|p| p.borrow().as_ref().is_some_and(|d| !d.is_empty())) {
                error!("a kafgres topic cannot be dropped in a prepared transaction");
            }
        });
        pgrx::register_xact_callback(pgrx::PgXactCallbackEvent::Abort, || {
            PENDING_DROPS.with(|p| p.borrow_mut().take());
        });
        pgrx::register_subxact_callback(pgrx::PgSubXactCallbackEvent::AbortSub, |aborted, _| {
            PENDING_DROPS.with(|p| {
                if let Some(list) = p.borrow_mut().as_mut() {
                    list.retain(|&(_, _, s)| s != aborted);
                }
            });
        });
        // A released subtransaction's drops become its parent's, so the parent's rollback cancels them.
        pgrx::register_subxact_callback(pgrx::PgSubXactCallbackEvent::CommitSub, |sub, parent| {
            PENDING_DROPS.with(|p| {
                if let Some(list) = p.borrow_mut().as_mut() {
                    for entry in list.iter_mut().filter(|e| e.2 == sub) {
                        entry.2 = parent;
                    }
                }
            });
        });
    }
}

fn execute_partition_drop(topic: TopicId, partition: i32) {
    let dir = data_path(&partition_dir(topic, partition));
    if let Err(e) = std::fs::remove_dir_all(&dir) {
        if e.kind() != std::io::ErrorKind::NotFound {
            log!("kafgres: failed to remove dropped partition {}: {e}", dir.display());
        }
    }
    let _ = std::fs::remove_dir(log_root().join(topic.to_string()));
    forget_position(topic, partition);
}

/// Drops what memory holds about a partition whose files are gone.
fn forget_position(topic: TopicId, partition: i32) {
    if let Some(plans) = PLANS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        plans.remove(&(topic, partition));
    }
    super::forget_cleaned(topic, partition);

    {
        let mut slots = SHARDS[shard_of(topic, partition)].exclusive();
        for slot in slots.iter_mut() {
            if slot.topic == topic && slot.partition == partition {
                *slot = Slot::default();
            }
        }
    }
    if let Some(map) = HINTS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        map.remove(&(topic, partition));
    }
    evict_active(topic, partition);
}

/// Under `$PGDATA` unless `kafgres.log_directory` says otherwise.
const LOG_DIR: &str = "kafgres";

/// In each partition directory: the database that created it. Topic ids are per database, so
/// the same id in two databases names the same directory.
const OWNER_MARKER: &str = ".database";

/// Kafka's own filename convention: base offset, zero-padded to 20 digits.
const OFFSET_DIGITS: usize = 20;

/// Whether any log exists on disk. Errors propagate: the negative answer is what lets the broker start.
pub fn log_presence() -> Result<Option<String>, String> {
    Ok(has_log_on_disk()?.then(|| format!("segment files under {}", log_root().display())))
}

fn has_log_on_disk() -> Result<bool, String> {
    any_segment(&log_root(), 2)
}

/// Whether a non-empty `.log` is in `dir` or up to `depth` directories below it.
fn any_segment(dir: &Path, depth: usize) -> Result<bool, String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("cannot read {}: {e}", dir.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
        let path = entry.path();
        let meta = entry
            .metadata()
            .map_err(|e| format!("cannot stat {}: {e}", path.display()))?;
        if meta.is_dir() {
            if depth > 0 && any_segment(&path, depth - 1)? {
                return Ok(true);
            }
        } else if meta.len() > 0 && path.extension().is_some_and(|x| x == "log") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Relative to the log root; `data_path` places it.
fn partition_dir(topic: TopicId, partition: i32) -> PathBuf {
    PathBuf::from(topic.to_string()).join(partition.to_string())
}

fn segment_path(topic: TopicId, partition: i32, base_offset: i64, ext: &str) -> PathBuf {
    partition_dir(topic, partition).join(format!("{base_offset:0OFFSET_DIGITS$}.{ext}"))
}

fn base_offset_of(name: &str, ext: &str) -> Option<i64> {
    let stem = name.strip_suffix(&format!(".{ext}"))?;
    if stem.len() != OFFSET_DIGITS || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse().ok()
}

/// Bytes an active segment reaches before rolling, from `kafgres.segment_bytes`.
/// TODO: make this a per-topic config alongside `retention.bytes`.
fn segment_bytes() -> u64 {
    crate::segment_bytes()
}

/// A partition's append position, in **shared memory**: more than one process appends,
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Slot {
    topic: u32,
    partition: i32,
    /// The next offset to assign; dense because appends serialise on the shard lock.
    next_offset: i64,
    active_base: i64,
    active_bytes: u64,
    /// First offset of each in-flight `kafgres_produce()` transaction, in ring `ring_index`.
    pending: PendingRing,
    ring_index: u32,
    active_since_ms: i64,
    /// Cached because the roll decision runs under the shard lock, where SPI is not allowed.
    segment_ms: i64,
    segment_bytes: i64,
    /// Bumped when a segment's byte layout changes: per-process seek hints name byte positions and must drop.
    layout_generation: u64,
    /// Start of the dirty section: the first offset no finished compaction plan has mapped.
    compact_cursor: i64,
    /// Cached here because epoch and `next_offset` must be decided in one critical section, and
    leader_epoch: i32,
    /// Max timestamp over **every** batch: an index entry `(ts, pos)` claims nothing before `pos`
    max_timestamp_so_far: i64,
    /// Last offset of the batch that set `max_timestamp_so_far`, or `-1`.
    max_timestamp_offset: i64,
    /// Timestamp of the active segment's last time-index entry; entries only grow.
    time_indexed_ts: i64,
}

impl Default for Slot {
    fn default() -> Self {
        Slot {
            topic: 0,
            partition: 0,
            next_offset: 0,
            active_base: 0,
            active_bytes: 0,
            pending: PendingRing::default(),
            ring_index: 0,
            active_since_ms: 0,
            segment_bytes: 0,
            segment_ms: 604_800_000,
            layout_generation: 0,
            compact_cursor: 0,
            leader_epoch: -1,
            max_timestamp_so_far: i64::MIN,
            max_timestamp_offset: -1,
            time_indexed_ts: i64::MIN,
        }
    }
}

impl Slot {
    /// Lowest offset an in-flight SQL transaction may still commit or abort, else `next_offset`.
    fn pending_floor(&self) -> i64 {
        match self.pending.floor() {
            Some(b) => b.min(self.next_offset),
            None => self.next_offset,
        }
    }

    /// The slot is shared memory and never rolls back; a `slot > seed` bump whose transaction has
    fn epoch_for_append(&mut self, seed: i32) -> StoreResult<i32> {
        if self.leader_epoch < 0 || seed > self.leader_epoch {
            self.leader_epoch = seed;
        }
        if self.leader_epoch > seed {
            return Err(StoreError::LeaderEpochUnsettled);
        }
        Ok(self.leader_epoch)
    }
}

unsafe impl pgrx::PGRXSharedMemory for Slot {}

/// Separate statics: `PgLwLock` couples the lock to the data it guards.
pub const LOCK_SHARDS: usize = 16;

pub const SLOTS_PER_SHARD: usize = 256;

pub const MAX_TRACKED_PARTITIONS: usize = LOCK_SHARDS * SLOTS_PER_SHARD;

macro_rules! shards {
    ($($name:ident => $lit:literal),* $(,)?) => {
        $(pub static $name: pgrx::PgLwLock<[Slot; SLOTS_PER_SHARD]> =
            unsafe { pgrx::PgLwLock::new($lit) };)*
        pub static SHARDS: [&pgrx::PgLwLock<[Slot; SLOTS_PER_SHARD]>; LOCK_SHARDS] =
            [$(&$name),*];
        pub fn init_shmem() {
            $(pgrx::pg_shmem_init!($name = [Slot::default(); SLOTS_PER_SHARD]);)*
            use pending::PENDING_REGION;
            pgrx::pg_shmem_init!(PENDING_REGION = ());
        }
    };
}

shards! {
    COUNTERS_00 => c"kafgres_seg_00", COUNTERS_01 => c"kafgres_seg_01",
    COUNTERS_02 => c"kafgres_seg_02", COUNTERS_03 => c"kafgres_seg_03",
    COUNTERS_04 => c"kafgres_seg_04", COUNTERS_05 => c"kafgres_seg_05",
    COUNTERS_06 => c"kafgres_seg_06", COUNTERS_07 => c"kafgres_seg_07",
    COUNTERS_08 => c"kafgres_seg_08", COUNTERS_09 => c"kafgres_seg_09",
    COUNTERS_10 => c"kafgres_seg_10", COUNTERS_11 => c"kafgres_seg_11",
    COUNTERS_12 => c"kafgres_seg_12", COUNTERS_13 => c"kafgres_seg_13",
    COUNTERS_14 => c"kafgres_seg_14", COUNTERS_15 => c"kafgres_seg_15",
}

/// Hash of `(topic, partition)`, used for both shard choice and slot probing.
fn partition_hash(topic: TopicId, partition: i32) -> u64 {
    let mut h = (topic as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (partition as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F);
    h ^= h >> 29;
    h
}

/// Capacity is `stripes * SLOTS_PER_SHARD`: placement and locking are one decision.
fn shard_of(topic: TopicId, partition: i32) -> usize {
    let stripes = crate::segment_lock_stripes().clamp(1, LOCK_SHARDS);
    (partition_hash(topic, partition) as usize) % stripes
}

/// Sparse seek hints, per process — deliberately not shared; a hint only moves the scan start.
type PartitionHints = (u64, HashMap<i64, Vec<(i64, u64)>>);
static HINTS: Mutex<Option<HashMap<(TopicId, i32), PartitionHints>>> = Mutex::new(None);

/// Bytes appended to the active segment between writeback hints; sized so the dirty backlog never approaches a segment.
const WRITEBACK_BYTES: u64 = 4 * 1024 * 1024;

/// The active segment's open descriptors, per partition, for this process.
/// `PathNameOpenFilePerm` hands back a virtual descriptor, so holding it costs no real fd
/// and it survives transaction end, which is what makes caching safe. Process-local.
struct ActiveSeg {
    generation: u64,
    base: i64,
    log: Vfd,
    /// Opened lazily: failing an append over an index file would reject a record the log can hold.
    index: Option<Vfd>,
    timeindex: Option<Vfd>,
    /// First byte of the log not yet handed to `FileWriteback`.
    writeback_from: u64,
    /// The partition directory was fsynced since this segment was opened.
    dir_synced: bool,
}

static ACTIVE: Mutex<Option<HashMap<(TopicId, i32), ActiveSeg>>> = Mutex::new(None);

impl ActiveSeg {
    /// Fsync every directory up to the log root's parent, once per segment: a new entry is
    /// durable only once its directory is.
    fn sync_dir(&mut self, topic: TopicId, partition: i32) -> StoreResult<()> {
        if !self.dir_synced {
            let root = log_root();
            let partition_dir = root.join(partition_dir(topic, partition));
            let mut dirs = vec![partition_dir.clone()];
            dirs.extend(partition_dir.parent().map(Path::to_path_buf));
            dirs.push(root.clone());
            dirs.extend(root.parent().map(Path::to_path_buf));
            for dir in dirs {
                sync_dir(&dir)?;
            }
            self.dir_synced = true;
        }
        Ok(())
    }
}

/// fsync a directory as Postgres's `fsync_fname` does: a directory that cannot be opened
/// (EISDIR, EACCES) or fsynced (EBADF, EINVAL) is skipped; another open failure is retried;
/// another fsync failure is a PANIC unless `data_sync_retry` is on.
fn sync_dir(path: &Path) -> StoreResult<()> {
    let dir = match std::fs::File::open(path) {
        Ok(d) => d,
        Err(e) if matches!(e.raw_os_error(), Some(libc::EISDIR | libc::EACCES)) => return Ok(()),
        Err(e) => return Err(StoreError::Io(format!("open of directory {}: {e}", path.display()))),
    };
    let Err(err) = dir.sync_all() else {
        return Ok(());
    };
    if matches!(err.raw_os_error(), Some(libc::EBADF | libc::EINVAL)) {
        return Ok(());
    }
    let retriable = err.raw_os_error() == Some(libc::ENOENT)
        || unsafe { pgrx::pg_sys::data_sync_elevel(pgrx::PgLogLevel::ERROR as i32) }
            < pgrx::PgLogLevel::PANIC as i32;
    if !retriable {
        pgrx::ereport!(
            pgrx::PgLogLevel::PANIC,
            pgrx::PgSqlErrorCode::ERRCODE_DATA_CORRUPTED,
            format!("kafgres: fsync failed on directory {}: {err}", path.display()),
            "Retrying fsync is not safe: the kernel may have already discarded the dirty \
             metadata, so a second call can report success having written nothing."
        );
    }
    Err(StoreError::Io(format!("fsync of directory {}: {err}", path.display())))
}

/// Drop this process's cached descriptors wherever the files underneath them can go.
/// Append one entry to a lazily-opened index file; failures are logged and swallowed, since
/// these files are hints and the log write this entry describes has already succeeded.
fn append_index_entry(slot: &mut Option<Vfd>, path: &Path, entry: &[u8], what: &str) {
    if slot.is_none() {
        match Vfd::open(path, true) {
            Ok(v) => *slot = Some(v),
            Err(e) => {
                log!("kafgres: could not open {what} file (harmless, costs a scan): {e}");
                return;
            }
        }
    }
    let Some(vfd) = slot.as_mut() else { return };
    // Over a partial entry left by a failed write, which would misalign every later one.
    let at = match vfd.size() {
        Ok(n) => n - n % entry.len() as u64,
        Err(e) => {
            log!("kafgres: could not size {what} file (harmless, costs a scan): {e}");
            return;
        }
    };
    if let Err(e) = vfd.write_all_at(entry, at) {
        log!("kafgres: could not write {what} entry (harmless, costs a scan): {e}");
        let _ = vfd.truncate(at);
    }
}

/// Forget open files, plans and hints of partitions another process dropped: the dropper
/// evicts only its own, and deleted segments held open keep their disk space.
pub fn forget_dropped() -> StoreResult<usize> {
    let mut held: Vec<(TopicId, i32)> = Vec::new();
    if let Some(map) = ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        held.extend(map.keys().copied());
    }
    if let Some(map) = PLANS.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        held.extend(map.keys().copied());
    }
    if let Some(map) = HINTS.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        held.extend(map.keys().copied());
    }
    held.sort_unstable();
    held.dedup();
    if held.is_empty() {
        return Ok(0);
    }
    let topics: Vec<i32> = held.iter().map(|(t, _)| *t as i32).collect();
    let live: std::collections::HashSet<(TopicId, i32)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT topic_id::int, partition FROM kafgres_partitions
              WHERE topic_id = ANY($1::int[]::oid[])",
            None,
            &[topics.into()],
        )?;
        let mut out = std::collections::HashSet::new();
        for r in rows {
            if let (Some(t), Some(p)) = (r.get::<i32>(1)?, r.get::<i32>(2)?) {
                out.insert((t as TopicId, p));
            }
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| StoreError::Io(e.to_string()))?;
    let gone: Vec<(TopicId, i32)> = held.into_iter().filter(|k| !live.contains(k)).collect();
    for &(topic, partition) in &gone {
        evict_active(topic, partition);
        if let Some(plans) = PLANS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            plans.remove(&(topic, partition));
        }
        if let Some(map) = HINTS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            map.remove(&(topic, partition));
        }
    }
    Ok(gone.len())
}

fn evict_active(topic: TopicId, partition: i32) {
    if let Some(map) = ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        map.remove(&(topic, partition));
    }
}

/// Run `f` against the open descriptors for `base`, opening them if stale. Lock order is
/// SHARD -> HINTS -> ACTIVE, and this is the only place ACTIVE is taken while another is held.
fn with_active<T>(
    topic: TopicId,
    partition: i32,
    base: i64,
    generation: u64,
    f: impl FnOnce(&mut ActiveSeg) -> StoreResult<T>,
) -> StoreResult<T> {
    let mut guard = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
    let map = guard.get_or_insert_with(HashMap::new);
    let stale = match map.get(&(topic, partition)) {
        Some(a) => a.base != base || a.generation != generation,
        None => true,
    };
    if stale {
        map.remove(&(topic, partition));
        // Only here, not per append: walking the directory per write is a syscall per component.
        ensure_partition_dir(topic, partition)?;
        let log = Vfd::open(&data_path(&segment_path(topic, partition, base, "log")), true)?;
        // Whatever is on disk was written earlier; starting at zero would hand a whole
        // recovered segment to writeback on first append.
        let writeback_from = log.size()?;
        map.insert(
            (topic, partition),
            ActiveSeg {
                generation,
                base,
                log,
                index: None,
                timeindex: None,
                writeback_from,
                dir_synced: false,
            },
        );
    }
    let seg = map
        .get_mut(&(topic, partition))
        .expect("inserted directly above when absent");
    f(seg)
}

/// Recovers from disk if no process has touched the slot since postmaster start; holds the shard lock.
fn slot_for(slots: &mut [Slot; SLOTS_PER_SHARD], topic: TopicId, partition: i32)
    -> StoreResult<usize>
{
    // Linear probe from the hash start: a full scan per append is cache traffic.
    let start = (partition_hash(topic, partition) as usize) % SLOTS_PER_SHARD;

    let mut free: Option<usize> = None;
    for probe in 0..SLOTS_PER_SHARD {
        let i = (start + probe) % SLOTS_PER_SHARD;
        if slots[i].topic == topic && slots[i].partition == partition {
            return Ok(i);
        }
        // Not the end of the search: a dropped partition leaves a hole, and a second slot
        // would start without the open reservations the first one holds.
        if slots[i].topic == 0 && free.is_none() {
            free = Some(i);
        }
    }

    let i = free.ok_or_else(|| {
        StoreError::Io(format!(
            "kafgres: lock shard full at {SLOTS_PER_SHARD} actively written partitions; \
             raise SLOTS_PER_SHARD (or kafgres.segment_lock_stripes, which narrows \
             capacity as well as concurrency) and restart"
        ))
    })?;

    let recovered = SegmentStore::recover(topic, partition)?;
    slots[i] = Slot {
        topic,
        partition,
        next_offset: recovered.next_offset,
        active_base: recovered.active_base,
        active_bytes: recovered.active_bytes,
        pending: PendingRing::default(),
        ring_index: (shard_of(topic, partition) * SLOTS_PER_SHARD + i) as u32,
        active_since_ms: 0,
        segment_ms: 604_800_000,
        segment_bytes: 0,
        // A fresh generation makes every process drop seek hints for the freed-and-recreated partition.
        layout_generation: 0,
        compact_cursor: 0,
        leader_epoch: -1,
        // From the recovery just scanned: `i64::MIN` would claim an empty-timestamp segment.
        max_timestamp_so_far: recovered.max_timestamp.0,
        max_timestamp_offset: recovered.max_timestamp.1,
        time_indexed_ts: recovered.time_indexed_ts,
    };
    HINTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_or_insert_with(HashMap::new)
        .insert((topic, partition), (0, recovered.index));
    Ok(i)
}

struct Recovered {
    next_offset: i64,
    active_base: i64,
    active_bytes: u64,
    index: HashMap<i64, Vec<(i64, u64)>>,
    /// The active segment's max timestamp and the last offset of the batch holding it.
    max_timestamp: (i64, i64),
    time_indexed_ts: i64,
}

/// One `FileWrite`, returning bytes written or -1. Signature differs by version:
/// `char *`/`int` through 15, `void *`/`size_t` in 16, `FileWriteV` (iovec) from 17.
#[cfg(any(feature = "pg13", feature = "pg14", feature = "pg15"))]
unsafe fn file_write(file: pgrx::pg_sys::File, buf: &[u8], offset: u64, wait: u32) -> isize {
    let len = buf.len().min(i32::MAX as usize) as i32;
    pgrx::pg_sys::FileWrite(
        file,
        buf.as_ptr() as *mut core::ffi::c_char,
        len,
        offset as pgrx::pg_sys::off_t,
        wait,
    ) as isize
}

#[cfg(feature = "pg16")]
unsafe fn file_write(file: pgrx::pg_sys::File, buf: &[u8], offset: u64, wait: u32) -> isize {
    pgrx::pg_sys::FileWrite(
        file,
        buf.as_ptr() as *const core::ffi::c_void,
        buf.len(),
        offset as pgrx::pg_sys::off_t,
        wait,
    ) as isize
}

#[cfg(any(feature = "pg17", feature = "pg18"))]
unsafe fn file_write(file: pgrx::pg_sys::File, buf: &[u8], offset: u64, wait: u32) -> isize {
    let iov = pgrx::pg_sys::iovec {
        iov_base: buf.as_ptr() as *mut core::ffi::c_void,
        iov_len: buf.len(),
    };
    pgrx::pg_sys::FileWriteV(file, &iov, 1, offset as pgrx::pg_sys::off_t, wait)
}

/// One `FileRead`, returning bytes read, 0 at EOF, or -1. Same version split as `file_write`.
#[cfg(any(feature = "pg13", feature = "pg14", feature = "pg15"))]
unsafe fn file_read(file: pgrx::pg_sys::File, buf: &mut [u8], offset: u64, wait: u32) -> isize {
    let len = buf.len().min(i32::MAX as usize) as i32;
    pgrx::pg_sys::FileRead(
        file,
        buf.as_mut_ptr() as *mut core::ffi::c_char,
        len,
        offset as pgrx::pg_sys::off_t,
        wait,
    ) as isize
}

#[cfg(feature = "pg16")]
unsafe fn file_read(file: pgrx::pg_sys::File, buf: &mut [u8], offset: u64, wait: u32) -> isize {
    pgrx::pg_sys::FileRead(
        file,
        buf.as_mut_ptr() as *mut core::ffi::c_void,
        buf.len(),
        offset as pgrx::pg_sys::off_t,
        wait,
    ) as isize
}

#[cfg(any(feature = "pg17", feature = "pg18"))]
unsafe fn file_read(file: pgrx::pg_sys::File, buf: &mut [u8], offset: u64, wait: u32) -> isize {
    let iov = pgrx::pg_sys::iovec {
        iov_base: buf.as_mut_ptr() as *mut core::ffi::c_void,
        iov_len: buf.len(),
    };
    pgrx::pg_sys::FileReadV(file, &iov, 1, offset as pgrx::pg_sys::off_t, wait)
}

/// A file opened through Postgres's VFD layer — never raw `open()`: `max_files_per_process`
struct Vfd {
    file: pgrx::pg_sys::File,
    path: PathBuf,
}

impl Vfd {
    fn open(path: &Path, create: bool) -> StoreResult<Vfd> {
        let c = CString::new(path.as_os_str().as_encoded_bytes())
            .map_err(|_| StoreError::Io(format!("path is not a C string: {}", path.display())))?;
        let mut flags = libc::O_RDWR;
        if create {
            flags |= libc::O_CREAT;
        }
        // 0600: the log is as sensitive as the heap, and lives beside it.
        let file = unsafe { pgrx::pg_sys::PathNameOpenFilePerm(c.as_ptr(), flags, 0o600) };
        if file < 0 {
            return Err(StoreError::Io(format!(
                "cannot open {}: {}",
                path.display(),
                std::io::Error::last_os_error()
            )));
        }
        Ok(Vfd { file, path: path.to_path_buf() })
    }

    fn size(&self) -> StoreResult<u64> {
        let n = unsafe { pgrx::pg_sys::FileSize(self.file) };
        if n < 0 {
            return Err(self.io_err("FileSize"));
        }
        Ok(n as u64)
    }

    fn write_all_at(&mut self, mut buf: &[u8], mut offset: u64) -> StoreResult<()> {
        while !buf.is_empty() {
            let n = unsafe {
                file_write(
                    self.file,
                    buf,
                    offset,
                    pgrx::pg_sys::WaitEventIO::WAIT_EVENT_DATA_FILE_WRITE as u32,
                )
            };
            if n <= 0 {
                return Err(self.io_err("FileWrite"));
            }
            buf = &buf[n as usize..];
            offset += n as u64;
        }
        Ok(())
    }

    /// A short read means end of file — a normal condition for a tail scan.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> StoreResult<usize> {
        let mut total = 0;
        while total < buf.len() {
            let n = unsafe {
                file_read(
                    self.file,
                    &mut buf[total..],
                    offset + total as u64,
                    pgrx::pg_sys::WaitEventIO::WAIT_EVENT_DATA_FILE_READ as u32,
                )
            };
            if n < 0 {
                return Err(self.io_err("FileRead"));
            }
            if n == 0 {
                break;
            }
            total += n as usize;
        }
        Ok(total)
    }

    fn truncate(&self, len: u64) -> StoreResult<()> {
        let rc = unsafe {
            pgrx::pg_sys::FileTruncate(
                self.file,
                len as pgrx::pg_sys::off_t,
                pgrx::pg_sys::WaitEventIO::WAIT_EVENT_DATA_FILE_WRITE as u32,
            )
        };
        if rc < 0 {
            return Err(self.io_err("FileTruncate"));
        }
        Ok(())
    }

    /// PANIC on fsync failure, deliberately — do not soften into a retry: Linux drops the dirty
    /// pages, so a second call can report success having written nothing. Two cases instead
    /// get an ordinary error, matching Postgres's own `sync.c:ProcessSyncRequests` policy:
    ///
    /// - `ENOENT`: the reopen `FileSync` does on an LRU-closed VFD failed. A segment
    ///   unlinked under a cached handle is a storage error, not a kernel that lost data.
    /// - `data_sync_retry = on`: the operator says their kernel keeps dirty pages across a
    ///   failed fsync, so `data_sync_elevel` returns ERROR rather than PANIC.
    fn sync(&self) -> StoreResult<()> {
        let rc = unsafe {
            pgrx::pg_sys::FileSync(
                self.file,
                pgrx::pg_sys::WaitEventIO::WAIT_EVENT_DATA_FILE_SYNC as u32,
            )
        };
        if rc >= 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        let retriable = err.raw_os_error() == Some(libc::ENOENT)
            || unsafe { pgrx::pg_sys::data_sync_elevel(pgrx::PgLogLevel::ERROR as i32) }
                < pgrx::PgLogLevel::PANIC as i32;
        if !retriable {
            pgrx::ereport!(
                pgrx::PgLogLevel::PANIC,
                pgrx::PgSqlErrorCode::ERRCODE_DATA_CORRUPTED,
                format!("kafgres: fsync failed on {}: {err}", self.path.display()),
                "Retrying fsync is not safe: the kernel may have already discarded the \
                 dirty pages, so a second call can report success having written nothing."
            );
        }
        Err(StoreError::Io(format!(
            "FileSync on {}: {err}",
            self.path.display()
        )))
    }

    /// Hand a written range to the kernel for writeback without waiting for it.
    /// `FileWriteback` makes no durability promise; the `sync` above is still the only thing
    /// that does. It keeps the dirty-page backlog small so `sync` at roll finds little to write.
    fn writeback(&self, offset: u64, nbytes: u64) {
        if nbytes == 0 {
            return;
        }
        unsafe {
            pgrx::pg_sys::FileWriteback(
                self.file,
                offset as pgrx::pg_sys::off_t,
                nbytes as pgrx::pg_sys::off_t,
                pgrx::pg_sys::WaitEventIO::WAIT_EVENT_DATA_FILE_FLUSH as u32,
            )
        };
    }

    fn io_err(&self, what: &str) -> StoreError {
        StoreError::Io(format!(
            "{what} on {}: {}",
            self.path.display(),
            std::io::Error::last_os_error()
        ))
    }
}

impl Drop for Vfd {
    fn drop(&mut self) {
        // Never fsyncs: durability is the caller's explicit `sync`, and a silent flush here would make the policy untestable.
        unsafe { pgrx::pg_sys::FileClose(self.file) };
    }
}

fn ensure_dir(path: &Path) -> StoreResult<()> {
    let mut acc = PathBuf::new();
    for part in path.components() {
        acc.push(part);
        let c = CString::new(acc.as_os_str().as_encoded_bytes())
            .map_err(|_| StoreError::Io(format!("path is not a C string: {}", acc.display())))?;
        let rc = unsafe { pgrx::pg_sys::MakePGDirectory(c.as_ptr()) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(StoreError::Io(format!(
                    "cannot create {}: {err}",
                    acc.display()
                )));
            }
        }
    }
    Ok(())
}

fn database_identity() -> String {
    unsafe { format!("{}/{}", pg_sys::GetSystemIdentifier(), pg_sys::MyDatabaseId.to_u32()) }
}

/// The database a partition directory is marked with; `None` when it has no mark.
fn marked_owner(dir: &Path) -> StoreResult<Option<String>> {
    match std::fs::read(dir.join(OWNER_MARKER)) {
        Ok(owner) => Ok(Some(String::from_utf8_lossy(&owner).into_owned())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(StoreError::Io(format!("reading the owner of {}: {e}", dir.display()))),
    }
}

fn mark_as_ours(dir: &Path) -> StoreResult<()> {
    std::fs::write(dir.join(OWNER_MARKER), database_identity())
        .map_err(|e| StoreError::Io(format!("cannot mark {}: {e}", dir.display())))
}

/// Creates and marks a partition's directory; false when it already exists, whose mark is
/// left alone because it may be another database's.
fn ensure_partition_dir(topic: TopicId, partition: i32) -> StoreResult<bool> {
    let dir = data_path(&partition_dir(topic, partition));
    if dir.is_dir() {
        return Ok(false);
    }
    if let Some(parent) = dir.parent() {
        ensure_dir(parent)?;
    }
    let c = CString::new(dir.as_os_str().as_encoded_bytes())
        .map_err(|_| StoreError::Io(format!("path is not a C string: {}", dir.display())))?;
    // Its own step, so that of two databases creating one directory only one gets it.
    if unsafe { pg_sys::MakePGDirectory(c.as_ptr()) } != 0 {
        let e = std::io::Error::last_os_error();
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            return Ok(false);
        }
        return Err(StoreError::Io(format!("cannot create {}: {e}", dir.display())));
    }
    if let Err(e) = mark_as_ours(&dir) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(e);
    }
    Ok(true)
}

/// The oid of the other database of this cluster a partition's files are marked with. A mark
/// from another cluster was carried here by pg_upgrade or a restore, and is nobody's.
fn marked_for_another(topic: TopicId, partition: i32) -> StoreResult<Option<i64>> {
    let owner = marked_owner(&data_path(&partition_dir(topic, partition)))?;
    let system = unsafe { pg_sys::GetSystemIdentifier() }.to_string();
    Ok(owner
        .filter(|o| *o != database_identity())
        .as_deref()
        .and_then(|o| o.split_once('/'))
        .filter(|(s, _)| *s == system)
        .and_then(|(_, oid)| oid.parse().ok()))
}

thread_local! {
    /// Partitions this process has checked: topic ids are never reused, so once is enough.
    static CHECKED_OWNER: std::cell::RefCell<std::collections::HashSet<(TopicId, i32)>> =
        Default::default();
}

/// Call before changing a partition's files. Whether the other database still exists does not
/// matter: only a broker start takes its files over (`claim_partition`), since it also raises
/// the epoch and reconciles the log (I5).
fn refuse_another_databases(topic: TopicId, partition: i32) -> StoreResult<()> {
    if CHECKED_OWNER.with(|c| c.borrow().contains(&(topic, partition))) {
        return Ok(());
    }
    if let Some(oid) = marked_for_another(topic, partition)? {
        return Err(StoreError::Io(format!(
            "{} belongs to another database (oid {oid}). If that one was dropped, restart to \
             take the files over",
            data_path(&partition_dir(topic, partition)).display()
        )));
    }
    CHECKED_OWNER.with(|c| c.borrow_mut().insert((topic, partition)));
    Ok(())
}

#[derive(Debug, Default)]
pub struct SegmentStore {
    _private: (),
}

impl SegmentStore {
    pub fn new() -> Self {
        SegmentStore { _private: () }
    }
}

const INDEX_INTERVAL_BYTES: u64 = 4096;

const TIME_INDEX_ENTRY: usize = 12;

const MAX_SEGMENT_UNLINKS: usize = 32;

#[derive(Clone)]
struct SegInfo {
    base: i64,
    bytes: u64,
    /// Retention judges age on it; restores without `-Ft`/`cp -p` reset mtimes.
    mtime_ms: i64,
}

pub struct RolledSegment {
    pub base: i64,
    pub bytes: u64,
    pub path: String,
    /// The name the archive should store it under, for `%f` — **not the filename**: segments
    pub name: String,
}

/// The offset the log on disk actually ends at, ignoring the shared-memory counter — for
pub fn on_disk_log_end(topic: TopicId, partition: i32) -> StoreResult<i64> {
    let mut bases = SegmentStore::segment_bases(topic, partition)?;
    bases.sort_unstable();
    match bases.last() {
        None => Ok(0),
        Some(base) => {
            SegmentStore::read_segment(topic, partition, *base).map(|(_, _, next, _)| next)
        }
    }
}

/// Every segment base on disk, sealed and active alike — after a restore the newest segment
pub fn segment_bases_on_disk(topic: TopicId, partition: i32) -> StoreResult<Vec<i64>> {
    SegmentStore::segment_bases(topic, partition)
}

/// Sealed segments for a partition — archiving a file that is still growing would record a
pub fn rolled_segments(topic: TopicId, partition: i32) -> StoreResult<Vec<RolledSegment>> {
    let infos = SegmentStore::segment_infos(topic, partition)?;
    Ok(infos
        .iter()
        .take(infos.len().saturating_sub(1))
        .map(|i| RolledSegment {
            base: i.base,
            bytes: i.bytes,
            path: data_path(&segment_path(topic, partition, i.base, "log"))
                .to_string_lossy()
                .into_owned(),
            name: format!("{topic}-{partition}-{:0OFFSET_DIGITS$}.log", i.base),
        })
        .collect())
}

impl SegmentStore {
    fn segment_infos(topic: TopicId, partition: i32) -> StoreResult<Vec<SegInfo>> {
        let mut out = Vec::new();
        for base in Self::segment_bases(topic, partition)? {
            let path = data_path(&segment_path(topic, partition, base, "log"));
            let meta = match std::fs::metadata(&path) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(StoreError::Io(format!("stat {}: {e}", path.display()))),
            };
            let mtime_ms = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            out.push(SegInfo { base, bytes: meta.len(), mtime_ms });
        }
        Ok(out)
    }

    /// The offset below which segments may be reclaimed; the next segment's base is an exact
    fn retention_cutoff(infos: &[SegInfo], policy: &RetentionPolicy) -> i64 {
        // The active segment is never expendable, so only the boundaries between sealed
        if infos.len() < 2 {
            return 0;
        }
        let mut cutoff = 0i64;

        if let Some(ms) = policy.retention_ms {
            let horizon = now_millis().saturating_sub(ms);
            for i in 0..infos.len() - 1 {
                if infos[i].mtime_ms <= horizon {
                    cutoff = cutoff.max(infos[i + 1].base);
                } else {
                    break; // Ordered by offset, so the rest are newer.
                }
            }
        }

        if let Some(budget) = policy.retention_bytes {
            // The whole partition, active segment included: excluding the live end would let a topic
            let live: i64 = infos.iter().map(|s| s.bytes as i64).sum();
            let mut over = live - budget;
            for i in 0..infos.len() - 1 {
                if over <= 0 {
                    break;
                }
                over -= infos[i].bytes as i64;
                cutoff = cutoff.max(infos[i + 1].base);
            }
        }

        cutoff
    }
}

/// Keys one offset map holds, about 50 MiB.
const MAX_COMPACT_KEYS: usize = 1 << 20;

/// A compaction in progress: an offset map over the dirty section, then a rewrite of every
/// cleanable segment up to the map's end. Kept between passes; valid while the layout
/// generation is unchanged.
struct CleanPlan {
    map: kafgres_codec::compaction::OffsetMap,
    /// The cursor this plan started from.
    dirty_from: i64,
    /// Where mapping resumes, as (segment base, byte position); `None` once it is done.
    mapping_at: Option<(i64, u64)>,
    /// Next segment base to rewrite.
    rewrite_from: i64,
    /// The segment being rewritten, when a pass ran out of budget inside it.
    rewriting: Option<Rewrite>,
    generation: u64,
    /// A rewrite did not land: keep tombstones for the rest of the plan (the value one
    /// deletes may still be on disk) and leave the cursor where it was.
    abandoned: bool,
    /// The sweep rotation a pass last advanced it in.
    touched: u64,
}

/// One segment's rewrite, resumable at any batch: a scan for the first batch that loses a
/// record, then the write of the replacement. Both are charged to the pass budget.
struct Rewrite {
    info: SegInfo,
    pos: u64,
    written: u64,
    removed: u64,
    /// Base offsets of batches the rewrite drops whole.
    dropped: Vec<i64>,
    writing: bool,
    /// This process's replacement file, removed when the rewrite is dropped unfinished.
    tmp: PathBuf,
}

impl Drop for Rewrite {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.tmp);
    }
}

static PLANS: Mutex<Option<HashMap<(TopicId, i32), CleanPlan>>> = Mutex::new(None);

enum Cleaned {
    Unchanged,
    /// Records removed, and the new layout generation.
    Swapped(u64, u64),
    Abandoned,
}

/// A sealed segment read one batch at a time.
struct BatchReader {
    vfd: Vfd,
    size: u64,
    pos: u64,
}

impl BatchReader {
    /// `None` when the segment was reclaimed since it was listed.
    fn open(topic: TopicId, partition: i32, base: i64, pos: u64) -> StoreResult<Option<BatchReader>> {
        let path = data_path(&segment_path(topic, partition, base, "log"));
        let Ok(vfd) = Vfd::open(&path, false) else {
            return Ok(None);
        };
        let size = vfd.size()?;
        Ok(Some(BatchReader { vfd, size, pos }))
    }

    /// The next batch and its position. A sealed segment was fsynced at roll, so a partial
    /// batch is corruption.
    fn next(&mut self) -> StoreResult<Option<(u64, RecordBatch)>> {
        if self.pos >= self.size {
            return Ok(None);
        }
        let head = records::LENGTH_OFFSET + 4;
        let mut prefix = [0u8; records::LENGTH_OFFSET + 4];
        if self.pos + head as u64 > self.size || self.vfd.read_at(&mut prefix, self.pos)? != head {
            return Err(self.corrupt("a batch header runs past the end"));
        }
        let length = i32::from_be_bytes(
            prefix[records::LENGTH_OFFSET..head].try_into().expect("4 bytes"),
        );
        let total = head as u64 + length.max(0) as u64;
        if length <= 0 || self.pos + total > self.size {
            return Err(self.corrupt("a batch length runs past the end"));
        }
        let mut whole = vec![0u8; total as usize];
        if self.vfd.read_at(&mut whole, self.pos)? != whole.len() {
            return Err(self.corrupt("a short read"));
        }
        let view = RecordBatch::new(kafgres_codec::bytes::Bytes::from(whole))
            .map_err(|e| self.corrupt(&format!("{e:?}")))?;
        let at = self.pos;
        self.pos += total;
        Ok(Some((at, view)))
    }

    fn corrupt(&self, what: &str) -> StoreError {
        self.corrupt_at(self.pos, what)
    }

    fn corrupt_at(&self, at: u64, what: &str) -> StoreError {
        StoreError::Io(format!("{} at {at}: {what}", self.vfd.path.display()))
    }
}

impl SegmentStore {
    /// Continue `rw` until the segment is done, or `None` when `budget` runs out.
    fn clean_step(
        topic: TopicId,
        partition: i32,
        rw: &mut Rewrite,
        map: &kafgres_codec::compaction::OffsetMap,
        judge: &super::Judge,
        generation: u64,
        budget: &mut i64,
    ) -> StoreResult<Option<Cleaned>> {
        use kafgres_codec::compaction::{rebuild_batch, KeptRecord};

        // What survives of a batch, `None` for all of it; an aborted batch goes whole.
        let judge_batch = |reader: &BatchReader,
                           at: u64,
                           view: &RecordBatch|
         -> StoreResult<Option<Vec<KeptRecord>>> {
            if view.base_offset() > map.end {
                return Ok(None);
            }
            if !judge.committed(view)? {
                return Ok(Some(Vec::new()));
            }
            let goes = |o: i64| judge.tombstone_goes(o);
            super::clean_or_keep(view, map, &goes, topic, partition)
                .map_err(|e| reader.corrupt_at(at, &e.to_string()))
        };

        let tmp_path = compacting_path(topic, partition, rw.info.base);
        let Some(mut reader) = BatchReader::open(topic, partition, rw.info.base, rw.pos)? else {
            let _ = std::fs::remove_file(&tmp_path);
            return Ok(Some(Cleaned::Unchanged));
        };

        if !rw.writing {
            loop {
                if *budget <= 0 {
                    rw.pos = reader.pos;
                    return Ok(None);
                }
                let Some((at, view)) = reader.next()? else {
                    return Ok(Some(Cleaned::Unchanged));
                };
                *budget -= view.len() as i64;
                if view.base_offset() > map.end {
                    return Ok(Some(Cleaned::Unchanged));
                }
                if judge_batch(&reader, at, &view)?.is_some() {
                    break;
                }
            }
            rw.writing = true;
            rw.pos = 0;
            let tmp = Vfd::open(&tmp_path, true)?;
            tmp.truncate(0)?;
            reader = match BatchReader::open(topic, partition, rw.info.base, 0)? {
                Some(r) => r,
                None => return Ok(Some(Cleaned::Unchanged)),
            };
        }

        let mut out = Vfd::open(&tmp_path, false)?;
        let written_from = rw.written;
        loop {
            if *budget <= 0 {
                rw.pos = reader.pos;
                // Start writeback now so the final fsync has little left.
                out.writeback(written_from, rw.written - written_from);
                return Ok(None);
            }
            let Some((at, view)) = reader.next()? else {
                break;
            };
            *budget -= view.len() as i64;
            match judge_batch(&reader, at, &view)? {
                None => {
                    out.write_all_at(view.as_bytes(), rw.written)?;
                    rw.written += view.len() as u64;
                }
                Some(kept) => {
                    rw.removed +=
                        (view.record_count().max(0) as u64).saturating_sub(kept.len() as u64);
                    if let Some(bytes) = rebuild_batch(&view, &kept) {
                        out.write_all_at(&bytes, rw.written)?;
                        rw.written += bytes.len() as u64;
                    } else {
                        rw.dropped.push(view.base_offset());
                    }
                }
            }
        }
        out.sync()?;
        drop(out);
        Ok(Some(
            match Self::swap_segment(topic, partition, &rw.info, rw.written == 0, generation)? {
                Some(generation) => {
                    if let Err(e) = pmeta::forget_markers(topic, partition, &rw.dropped) {
                        pgrx::log!("kafgres: could not drop the commit markers compaction removed: {e}");
                    }
                    Cleaned::Swapped(rw.removed, generation)
                }
                None => Cleaned::Abandoned,
            },
        ))
    }

    /// Under the shard lock, replace the segment with the rewrite, or remove it when
    /// `empty`. Refused (`None`) if the segment or the layout generation moved.
    fn swap_segment(
        topic: TopicId,
        partition: i32,
        info: &SegInfo,
        empty: bool,
        generation: u64,
    ) -> StoreResult<Option<u64>> {
        let final_path = data_path(&segment_path(topic, partition, info.base, "log"));
        let tmp_path = compacting_path(topic, partition, info.base);

        let swapped = Self::with_slot(topic, partition, |st, hints| {
            // Any other layout change, a truncation included, voids the map.
            if st.layout_generation != generation {
                return Ok(None);
            }
            let current = match std::fs::metadata(&final_path) {
                Ok(m) => m,
                // Reclaimed while we were rebuilding it; that is the better outcome.
                Err(_) => return Ok(None),
            };
            let mtime = current
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            if current.len() != info.bytes || mtime != info.mtime_ms {
                return Ok(None);
            }
            // Never the active segment, which a roll since the listing can make it.
            if st.active_base == info.base {
                return Ok(None);
            }

            // Indexes first, as in Kafka: a crash must not leave old positions by the new log.
            // A stale index left beside the shorter rewrite would read as a lost tail.
            for ext in ["index", "timeindex"] {
                let path = data_path(&segment_path(topic, partition, info.base, ext));
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        let _ = std::fs::remove_file(&tmp_path);
                        return Err(StoreError::Io(format!("removing {}: {e}", path.display())));
                    }
                }
            }
            if empty {
                let _ = std::fs::remove_file(&final_path);
            } else {
                // Keep the mtime: retention and the lag gate read it as the records' age.
                let original = std::time::UNIX_EPOCH
                    + std::time::Duration::from_millis(info.mtime_ms.max(0) as u64);
                if let Ok(f) = std::fs::File::options().write(true).open(&tmp_path) {
                    let _ = f.set_times(std::fs::FileTimes::new().set_modified(original));
                }
                std::fs::rename(&tmp_path, &final_path).map_err(|e| {
                    StoreError::Io(format!("swapping {}: {e}", final_path.display()))
                })?;
            }
            hints.remove(&info.base);
            // And the cross-process half: every other backend drops its hints for this
            // partition when it next sees the generation move.
            st.layout_generation = st.layout_generation.wrapping_add(1);
            // One directory fsync for the unlinks and the rename, as `durable_rename` does.
            if let Some(dir) = final_path.parent() {
                if let Err(e) = sync_dir(dir) {
                    pgrx::log!("kafgres: {e}");
                }
            }
            Ok(Some(st.layout_generation))
        })?;

        if swapped.is_none() || empty {
            let _ = std::fs::remove_file(&tmp_path);
        }
        if swapped.is_some() {
            // The archived row vouches for pre-compaction bytes; drop it so the archiver re-ships.
            if let Err(e) = crate::archive::forget_segment(topic, partition, info.base) {
                pgrx::log!("kafgres: could not clear the archive row after compaction: {e}");
            }
        }
        Ok(swapped)
    }

    /// One bounded pass of this partition's plan, starting one if warranted. Nothing at or
    /// above `stable_end` (the LSO) is mapped. Returns records removed.
    fn compact_pass(topic: TopicId, partition: i32, stable_end: i64) -> StoreResult<u64> {
        refuse_another_databases(topic, partition)?;
        let limits = crate::config::compaction_limits(topic);
        let now = now_millis();
        let lag_cutoff = now - limits.min_compaction_lag_ms;

        // Cleanable: sealed and past the lag, paired with the next segment's base.
        let infos = Self::segment_infos(topic, partition)?;
        let sealed = infos.len().saturating_sub(1);
        let cleanable: Vec<(SegInfo, i64)> = (0..sealed)
            .take_while(|&i| infos[i].mtime_ms <= lag_cutoff)
            .map(|i| (infos[i].clone(), infos[i + 1].base))
            .collect();
        if cleanable.is_empty() {
            return Ok(0);
        }

        let (generation, cursor, log_end) = Self::with_slot(topic, partition, |st, _| {
            Ok((st.layout_generation, st.compact_cursor, st.next_offset))
        })?;
        // A truncation can leave the cursor above the log end.
        let dirty_from = if cursor > log_end { 0 } else { cursor };

        let mut plans = PLANS.lock().unwrap_or_else(|e| e.into_inner());
        let plans = plans.get_or_insert_with(HashMap::new);
        let mut plan = match plans.remove(&(topic, partition)) {
            Some(p) if p.generation == generation => p,
            _ => {
                // Kafka's default `min.cleanable.dirty.ratio` of 0.5, fixed: a plan reads the
                // whole cleanable log up to its map's end.
                let (clean, dirty) = cleanable.iter().fold((0u64, 0u64), |(c, d), (s, end)| {
                    if *end <= dirty_from { (c + s.bytes, d) } else { (c, d + s.bytes) }
                });
                if dirty == 0 || dirty < clean || !super::compaction_budget_left() {
                    return Ok(0);
                }
                if plans.len() >= super::MAX_PLANS {
                    let idle = plans
                        .iter()
                        .filter(|(_, p)| super::plan_is_idle(p.touched))
                        .min_by_key(|(_, p)| p.touched)
                        .map(|(k, _)| *k);
                    match idle {
                        Some(k) => drop(plans.remove(&k)),
                        None => return Ok(0),
                    }
                }
                let first = cleanable
                    .iter()
                    .find(|(_, end)| *end > dirty_from)
                    .map(|(s, _)| (s.base, 0));
                CleanPlan {
                    map: Default::default(),
                    dirty_from,
                    mapping_at: first,
                    rewrite_from: i64::MIN,
                    rewriting: None,
                    generation,
                    abandoned: false,
                    touched: super::rotation(),
                }
            }
        };
        let mut judge = super::Judge::new(topic, partition, plan.dirty_from, limits.delete_retention_ms)?;

        let mut budget = super::compaction_budget();
        let mut removed = 0u64;

        if let Some((from, pos)) = plan.mapping_at {
            let mut resume = None;
            'segments: for (seg, _) in cleanable.iter().filter(|(s, _)| s.base >= from) {
                let start = if seg.base == from { pos } else { 0 };
                let Some(mut reader) = BatchReader::open(topic, partition, seg.base, start)? else {
                    continue;
                };
                loop {
                    if budget <= 0 {
                        resume = Some((seg.base, reader.pos));
                        break 'segments;
                    }
                    let (at, view) = match reader.next() {
                        Ok(Some(found)) => found,
                        Ok(None) => break,
                        Err(e) => {
                            // Keep what was mapped; the cursor stays.
                            pgrx::log!("kafgres: compaction stopped mapping: {e}");
                            plan.abandoned = true;
                            break 'segments;
                        }
                    };
                    budget -= view.len() as i64;
                    if view.last_offset() < plan.dirty_from {
                        continue;
                    }
                    if view.last_offset() >= stable_end {
                        break 'segments;
                    }
                    if !judge.committed(&view)? {
                        plan.map.end = plan.map.end.max(view.last_offset());
                        continue;
                    }
                    match super::map_batch(&mut plan.map, &view, MAX_COMPACT_KEYS, topic, partition) {
                        Ok(true) => {}
                        Ok(false) => break 'segments,
                        Err(e) => {
                            pgrx::log!(
                                "kafgres: compaction stopped mapping: {}",
                                reader.corrupt_at(at, &e.to_string())
                            );
                            plan.abandoned = true;
                            break 'segments;
                        }
                    }
                }
            }
            plan.mapping_at = resume;
        }

        if plan.mapping_at.is_none() {
            let finished = loop {
                if plan.rewriting.is_none() {
                    let (from, end) = (plan.rewrite_from, plan.map.end);
                    match cleanable.iter().find(|(s, _)| s.base >= from && s.base <= end) {
                        None => break true,
                        Some((s, _)) => {
                            plan.rewriting = Some(Rewrite {
                                info: s.clone(),
                                pos: 0,
                                written: 0,
                                removed: 0,
                                dropped: Vec::new(),
                                writing: false,
                                tmp: compacting_path(topic, partition, s.base),
                            })
                        }
                    }
                }
                if budget <= 0 {
                    break false;
                }
                judge.keep_tombstones = plan.abandoned;
                let rw = plan.rewriting.as_mut().expect("set above");
                let step = Self::clean_step(
                    topic, partition, rw, &plan.map, &judge, plan.generation, &mut budget,
                );
                let base = rw.info.base;
                match step {
                    Ok(None) => break false,
                    Ok(Some(Cleaned::Unchanged)) => {}
                    Ok(Some(Cleaned::Swapped(n, generation))) => {
                        removed += n;
                        plan.generation = generation;
                    }
                    Ok(Some(Cleaned::Abandoned)) => plan.abandoned = true,
                    Err(e) => {
                        pgrx::log!("kafgres: compaction skipped segment {base}: {e}");
                        plan.abandoned = true;
                    }
                }
                plan.rewriting = None;
                plan.rewrite_from = base + 1;
            };
            if finished {
                if !plan.abandoned && plan.map.end >= 0 {
                    let (from, to) = (plan.dirty_from, plan.map.end + 1);
                    let moved = Self::with_slot(topic, partition, |st, _| {
                        // Only if nothing else moved it since the plan started.
                        if st.compact_cursor == from || st.compact_cursor > st.next_offset {
                            st.compact_cursor = to;
                            return Ok(true);
                        }
                        Ok(false)
                    })?;
                    if moved {
                        super::record_cleaned(topic, partition, plan.map.end, now_millis());
                    }
                }
                super::spend_compaction_budget(budget);
                return Ok(removed);
            }
        }

        super::spend_compaction_budget(budget);
        plan.touched = super::rotation();
        plans.insert((topic, partition), plan);
        Ok(removed)
    }
}

static ROLL_BOUNDS: Mutex<Option<HashMap<TopicId, (i64, i64, i64)>>> = Mutex::new(None);
const ROLL_BOUNDS_TTL: i64 = 30_000;

fn roll_bounds_cached(topic: TopicId) -> (i64, i64) {
    let now = now_millis();
    let mut guard = ROLL_BOUNDS.lock().unwrap_or_else(|e| e.into_inner());
    let map = guard.get_or_insert_with(HashMap::new);
    if let Some((ms, bytes, read_at)) = map.get(&topic) {
        if now - *read_at < ROLL_BOUNDS_TTL {
            return (*ms, *bytes);
        }
    }
    let ms = crate::config::segment_ms(topic);
    let bytes = crate::config::segment_bytes(topic);
    map.insert(topic, (ms, bytes, now));
    (ms, bytes)
}

/// One on-disk index entry: relative offset and file position, big-endian. Relative to the
const INDEX_ENTRY: usize = 8;

impl SegmentStore {
    /// Where to start scanning for the first batch at or after `timestamp`. Entries are
    /// Kafka's `(max timestamp so far, relative offset)`: nothing up to the last entry below
    /// `timestamp` can match, and the offset index gives that offset's position.
    fn time_index_seek(
        topic: TopicId,
        partition: i32,
        base: i64,
        timestamp: i64,
        index: Option<&Vec<(i64, u64)>>,
    ) -> u64 {
        let path = data_path(&segment_path(topic, partition, base, "timeindex"));
        let vfd = match Vfd::open(&path, false) {
            Ok(v) => v,
            Err(_) => return 0,
        };
        let size = vfd.size().unwrap_or(0);
        let mut below: Option<i64> = None;
        let mut buf = [0u8; TIME_INDEX_ENTRY];
        let mut at = 0u64;
        while at + TIME_INDEX_ENTRY as u64 <= size {
            if vfd.read_at(&mut buf, at).unwrap_or(0) != TIME_INDEX_ENTRY {
                break;
            }
            let ts = i64::from_be_bytes(buf[..8].try_into().expect("8 bytes"));
            if ts >= timestamp {
                break;
            }
            below = Some(base + u32::from_be_bytes(buf[8..].try_into().expect("4 bytes")) as i64);
            at += TIME_INDEX_ENTRY as u64;
        }
        let (Some(offset), Some(index)) = (below, index) else {
            return 0;
        };
        index
            .iter()
            .take_while(|(o, _)| *o <= offset)
            .last()
            .map_or(0, |(_, pos)| *pos)
    }

    /// Drop time-index entries at or past `next_offset`. Returns the last kept timestamp.
    fn truncate_time_index(topic: TopicId, partition: i32, base: i64, next_offset: i64) -> i64 {
        let path = data_path(&segment_path(topic, partition, base, "timeindex"));
        let Ok(vfd) = Vfd::open(&path, false) else {
            return i64::MIN;
        };
        let size = vfd.size().unwrap_or(0);
        let mut buf = [0u8; TIME_INDEX_ENTRY];
        let mut at = 0u64;
        let mut last = i64::MIN;
        while at + TIME_INDEX_ENTRY as u64 <= size {
            if vfd.read_at(&mut buf, at).unwrap_or(0) != TIME_INDEX_ENTRY {
                break;
            }
            let offset = base + u32::from_be_bytes(buf[8..].try_into().expect("4 bytes")) as i64;
            if offset >= next_offset {
                break;
            }
            last = i64::from_be_bytes(buf[..8].try_into().expect("8 bytes"));
            at += TIME_INDEX_ENTRY as u64;
        }
        if at < size {
            let _ = vfd.truncate(at);
        }
        last
    }

    /// Truncate `.index` so no entry points at or past `valid_end` (or is out of order).
    /// Called whenever recovery truncates the active `.log`.
    fn truncate_index(topic: TopicId, partition: i32, base: i64, valid_end: u64) {
        let path = data_path(&segment_path(topic, partition, base, "index"));
        let Ok(vfd) = Vfd::open(&path, false) else {
            return;
        };
        let size = vfd.size().unwrap_or(0);
        let mut buf = [0u8; INDEX_ENTRY];
        let mut at = 0u64;
        let mut prev: Option<(i64, u64)> = None;
        while at + INDEX_ENTRY as u64 <= size {
            if vfd.read_at(&mut buf, at).unwrap_or(0) != INDEX_ENTRY {
                break;
            }
            let rel = u32::from_be_bytes(buf[..4].try_into().expect("4 bytes")) as i64;
            let pos = u32::from_be_bytes(buf[4..].try_into().expect("4 bytes")) as u64;
            if pos >= valid_end {
                break;
            }
            if let Some((pr, pp)) = prev {
                if rel <= pr || pos <= pp {
                    break;
                }
            }
            prev = Some((rel, pos));
            at += INDEX_ENTRY as u64;
        }
        if at < size {
            let _ = vfd.truncate(at);
        }
    }

    fn read_index(
        topic: TopicId,
        partition: i32,
        base: i64,
        data_end: u64,
    ) -> Vec<(i64, u64)> {
        let path = data_path(&segment_path(topic, partition, base, "index"));
        let vfd = match Vfd::open(&path, false) {
            Ok(v) => v,
            Err(_) => return Vec::new(),
        };
        let size = vfd.size().unwrap_or(0);
        let mut out = Vec::new();
        let mut buf = [0u8; INDEX_ENTRY];
        let mut at = 0u64;
        let mut prev: Option<(i64, u64)> = None;
        while at + INDEX_ENTRY as u64 <= size {
            if vfd.read_at(&mut buf, at).unwrap_or(0) != INDEX_ENTRY {
                break;
            }
            let rel = u32::from_be_bytes(buf[..4].try_into().expect("4 bytes")) as i64;
            let pos = u32::from_be_bytes(buf[4..].try_into().expect("4 bytes")) as u64;
            if pos >= data_end {
                break;
            }
            if let Some((pr, pp)) = prev {
                if rel <= pr || pos <= pp {
                    break;
                }
            }
            prev = Some((rel, pos));
            out.push((base + rel, pos));
            at += INDEX_ENTRY as u64;
        }
        out
    }
}

impl SegmentStore {
    /// The base of the first batch ending at or after `from` and starting below `ceiling`.
    /// A compacted log is sparse, so it can be far past `from`; markers in between are moot.
    fn next_batch_base(
        topic: TopicId,
        partition: i32,
        from: i64,
        ceiling: i64,
        bases_on_disk: &[i64],
    ) -> StoreResult<Option<i64>> {
        let mut bases = bases_on_disk.to_vec();
        bases.sort_unstable();
        Self::with_slot(topic, partition, |st, hints| {
            for (bi, base) in bases.iter().enumerate() {
                if bases.get(bi + 1).is_some_and(|next_base| *next_base <= from) {
                    continue;
                }
                let path = data_path(&segment_path(topic, partition, *base, "log"));
                let Ok(vfd) = Vfd::open(&path, false) else {
                    continue; // reclaimed while we looked
                };
                let data_end = if *base == st.active_base {
                    st.active_bytes
                } else {
                    vfd.size()?
                };
                let hint = hints
                    .get(base)
                    .and_then(|entries| entries.iter().rev().find(|(b, _)| *b <= from).copied())
                    .filter(|(_, p)| *p > 0);
                let mut pos = hint.map_or(0, |(_, p)| p);
                let mut hinted_base = hint.map(|(b, _)| b);
                let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                while pos + header.len() as u64 <= data_end {
                    if vfd.read_at(&mut header, pos)? != header.len() {
                        break;
                    }
                    let span = batch_span(&header, pos, data_end)
                        .filter(|s| hinted_base.is_none_or(|b| b == s.base));
                    let Some(BatchSpan { total, base: batch_base, last: batch_last }) = span else {
                        if hinted_base.take().is_some() {
                            pos = 0;
                            continue;
                        }
                        break;
                    };
                    hinted_base = None;
                    if batch_base >= ceiling {
                        return Ok(None);
                    }
                    if batch_last >= from {
                        return Ok(Some(batch_base));
                    }
                    pos += total;
                }
                if *base != st.active_base && pos + header.len() as u64 > data_end {
                    sealed_end_intact(topic, partition, *base, pos, data_end, &path)?;
                }
            }
            Ok(None)
        })
    }

    fn segment_bases(topic: TopicId, partition: i32) -> StoreResult<Vec<i64>> {
        let dir = partition_dir(topic, partition);
        let entries = match std::fs::read_dir(data_path(&dir)) {
            Ok(e) => e,
            // Never appended to: an empty log rather than an error.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(StoreError::Io(format!("read_dir {}: {e}", dir.display()))),
        };
        let mut bases: Vec<i64> = entries
            .filter_map(|e| e.ok())
            .filter_map(|e| base_offset_of(&e.file_name().to_string_lossy(), "log"))
            .collect();
        bases.sort_unstable();
        Ok(bases)
    }

    /// Scan a segment, validating each batch header, and return its index plus the first byte
    fn read_segment(
        topic: TopicId,
        partition: i32,
        base: i64,
    ) -> StoreResult<(Vec<(i64, u64)>, u64, i64, (i64, i64))> {
        let path = data_path(&segment_path(topic, partition, base, "log"));
        let vfd = Vfd::open(&path, false)?;
        let size = vfd.size()?;

        let mut max_timestamp = (i64::MIN, -1i64);
        let mut index = Vec::new();
        let mut pos = 0u64;
        let mut next_offset = base;
        let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];

        while pos + header.len() as u64 <= size {
            if vfd.read_at(&mut header, pos)? != header.len() {
                break;
            }
            // `length` counts the bytes *after* itself, per the Kafka batch header.
            let length = i32::from_be_bytes(
                header[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4]
                    .try_into()
                    .expect("4 bytes"),
            );
            if length <= 0 {
                break;
            }
            let total = records::LENGTH_OFFSET as u64 + 4 + length as u64;
            if pos + total > size {
                // A torn tail: the batch was not fully written before the crash.
                break;
            }

            let mut whole = vec![0u8; total as usize];
            if vfd.read_at(&mut whole, pos)? != whole.len() {
                break;
            }
            // The CRC is the boundary check. An invalid one means everything from here
            let validated =
                match RecordBatch::validated(kafgres_codec::bytes::Bytes::from(whole.clone())) {
                    Ok(v) => v,
                    Err(_) => break,
                };
            let batch_base = i64::from_be_bytes(
                whole[records::BASE_OFFSET_OFFSET..records::BASE_OFFSET_OFFSET + 8]
                    .try_into()
                    .expect("8 bytes"),
            );
            let last_delta = i32::from_be_bytes(
                whole[records::LAST_OFFSET_DELTA_OFFSET..records::LAST_OFFSET_DELTA_OFFSET + 4]
                    .try_into()
                    .expect("4 bytes"),
            );
            drop(validated);

            let indexable = match index.last() {
                None => true,
                Some((_, last_pos)) => pos.saturating_sub(*last_pos) >= INDEX_INTERVAL_BYTES,
            };
            if indexable {
                index.push((batch_base, pos));
            }
            if let Some(ts) = max_timestamp_of(&whole) {
                if ts > max_timestamp.0 {
                    max_timestamp = (ts, batch_base + last_delta as i64);
                }
            }
            next_offset = batch_base + last_delta as i64 + 1;
            pos += total;
        }

        Ok((index, pos, next_offset, max_timestamp))
    }

    /// `read_segment`, plus the repair that makes recovery idempotent. **Callers must hold the
    fn scan_segment(
        topic: TopicId,
        partition: i32,
        base: i64,
    ) -> StoreResult<(Vec<(i64, u64)>, u64, i64, (i64, i64))> {
        let (index, pos, next_offset, max_timestamp) = Self::read_segment(topic, partition, base)?;
        let path = data_path(&segment_path(topic, partition, base, "log"));
        let vfd = Vfd::open(&path, false)?;
        if pos < vfd.size()? {
            // Truncate rather than leave the partial batch; the next append would write past garbage.
            log!(
                "kafgres: truncating {} at {pos}: tail is not a complete batch",
                path.display()
            );
            vfd.truncate(pos)?;
        }
        // Keep `.index` consistent with the recovered `.log` length so stale entries cannot
        // survive past the cut and misdirect Fetch after the segment rolls.
        Self::truncate_index(topic, partition, base, pos);
        Ok((index, pos, next_offset, max_timestamp))
    }

    fn recover(topic: TopicId, partition: i32) -> StoreResult<Recovered> {
        let bases = Self::segment_bases(topic, partition)?;
        let mut index = HashMap::new();
        let mut next_offset = 0i64;
        let mut active_base = 0i64;
        let mut active_bytes = 0u64;
        let mut max_timestamp = (i64::MIN, -1i64);
        let mut time_indexed_ts = i64::MIN;

        // Only the active segment is scanned: rolled segments are immutable and indexed.
        for (i, base) in bases.iter().enumerate() {
            let last = i == bases.len() - 1;
            if !last {
                let path = data_path(&segment_path(topic, partition, *base, "log"));
                let size = Vfd::open(&path, false).and_then(|v| v.size()).unwrap_or(0);
                index.insert(*base, Self::read_index(topic, partition, *base, size));
                continue;
            }
            let (idx, end, next, max_ts) = Self::scan_segment(topic, partition, *base)?;
            index.insert(*base, idx);
            active_base = *base;
            active_bytes = end;
            next_offset = next;
            max_timestamp = max_ts;
            time_indexed_ts = Self::truncate_time_index(topic, partition, *base, next);
        }
        Ok(Recovered {
            next_offset,
            active_base,
            active_bytes,
            index,
            max_timestamp,
            time_indexed_ts,
        })
    }

    /// Place already-stamped bytes: roll if needed, write, index. Does not stamp or advance the
    fn write_raw(
        topic: TopicId,
        partition: i32,
        st: &mut Slot,
        hints: &mut HashMap<i64, Vec<(i64, u64)>>,
        bytes: &[u8],
        base_offset: i64,
    ) -> StoreResult<()> {
        let generation = st.layout_generation;
        let aged_out = st.active_since_ms > 0
            && now_millis() - st.active_since_ms >= st.segment_ms
            && st.active_bytes > 0;
        let roll_at = if st.segment_bytes > 0 {
            st.segment_bytes as u64
        } else {
            segment_bytes()
        };
        if st.active_bytes > 0 && (aged_out || st.active_bytes + bytes.len() as u64 > roll_at) {
            // Flush what the pacing below has not already started, then fsync the segment we
            // are leaving; it now finds most of the file already on the device.
            let closing_base = st.active_base;
            let closing_bytes = st.active_bytes;
            with_active(topic, partition, closing_base, generation, |a| {
                // Trim any trailing garbage from a previous failed write (e.g. ENOSPC)
                // before sealing the segment so compaction and readers see clean EOF.
                let _ = a.log.truncate(closing_bytes);
                a.log
                    .writeback(a.writeback_from, closing_bytes.saturating_sub(a.writeback_from));
                a.log.sync()?;
                a.sync_dir(topic, partition)
            })?;
            evict_active(topic, partition);
            st.active_base = base_offset;
            st.active_bytes = 0;
            // A new segment is empty: carrying the previous maximum forward would poison its
            // first time-index entry.
            st.max_timestamp_so_far = i64::MIN;
            st.max_timestamp_offset = -1;
            st.time_indexed_ts = i64::MIN;
            st.active_since_ms = now_millis();
            hints.insert(base_offset, Vec::new());
        }
        if st.active_since_ms == 0 {
            st.active_since_ms = now_millis();
        }

        let pos = st.active_bytes;
        let active_base = st.active_base;
        // Kafka's entry is written after the batch, with the maximum including it.
        let (max_ts, max_offset) = match max_timestamp_of(bytes) {
            Some(ts) if ts > st.max_timestamp_so_far => (ts, base_offset + last_offset_delta_of(bytes)),
            _ => (st.max_timestamp_so_far, st.max_timestamp_offset),
        };
        let time_entry = (max_ts > st.time_indexed_ts && max_offset >= active_base)
            .then_some((max_ts, max_offset));

        let entries = hints.entry(active_base).or_default();
        let indexable = match entries.last() {
            None => true,
            Some((_, last_pos)) => pos.saturating_sub(*last_pos) >= INDEX_INTERVAL_BYTES,
        };

        with_active(topic, partition, active_base, generation, |a| {
            if let Err(e) = a.log.write_all_at(bytes, pos) {
                // Trim any partial bytes written before ENOSPC/EIO so the active segment
                // does not carry trailing garbage past `st.active_bytes`.
                let _ = a.log.truncate(pos);
                return Err(e);
            }
            let end = pos + bytes.len() as u64;
            if end.saturating_sub(a.writeback_from) >= WRITEBACK_BYTES {
                a.log.writeback(a.writeback_from, end - a.writeback_from);
                a.writeback_from = end;
            }

            if indexable {
                // Both index writes stay non-fatal: a missing entry costs a scan. The write
                // position is re-read from the file because the worker and a user backend
                // appending in different processes would otherwise number entries independently.
                let mut entry = [0u8; INDEX_ENTRY];
                entry[..4].copy_from_slice(&((base_offset - active_base) as u32).to_be_bytes());
                entry[4..].copy_from_slice(&(pos as u32).to_be_bytes());
                append_index_entry(
                    &mut a.index,
                    &data_path(&segment_path(topic, partition, active_base, "index")),
                    &entry,
                    "index",
                );
                if let Some((ts, offset)) = time_entry {
                    let mut tentry = [0u8; TIME_INDEX_ENTRY];
                    tentry[..8].copy_from_slice(&ts.to_be_bytes());
                    tentry[8..].copy_from_slice(&((offset - active_base) as u32).to_be_bytes());
                    append_index_entry(
                        &mut a.timeindex,
                        &data_path(&segment_path(topic, partition, active_base, "timeindex")),
                        &tentry,
                        "time index",
                    );
                }
            }
            Ok(())
        })?;

        // Only once the bytes are down: a hint for a failed write would survive the retry
        // that lands the batch at the same position, and the index entry for it — skipped
        // because the hint claims the interval is already covered — would not.
        if indexable {
            entries.push((base_offset, pos));
        }

        // Every batch, not only indexed ones, from the batch header.
        st.max_timestamp_so_far = max_ts;
        st.max_timestamp_offset = max_offset;
        if indexable {
            if let Some((ts, _)) = time_entry {
                st.time_indexed_ts = ts;
            }
        }
        st.active_bytes += bytes.len() as u64;
        Ok(())
    }

    fn write_batch(
        topic: TopicId,
        partition: i32,
        st: &mut Slot,
        hints: &mut HashMap<i64, Vec<(i64, u64)>>,
        batch: RawBatch,
        epoch: i32,
        base_offset: i64,
    ) -> StoreResult<()> {
        let last_offset = base_offset + batch.last_offset_delta as i64;

        // Validated and stamped, never re-encoded: the CRC fields stay outside the stamp.
        let stamped = RecordBatch::validated(kafgres_codec::bytes::Bytes::from(batch.bytes))
            .map_err(|_| StoreError::CorruptBatch)?
            .stamp(base_offset, epoch);
        let bytes = stamped.into_bytes();

        Self::write_raw(topic, partition, st, hints, &bytes, base_offset)?;
        st.next_offset = last_offset + 1;
        Ok(())
    }

    fn reclaim(&mut self, topic: TopicId, partition: i32, offset: i64) -> StoreResult<u64> {
        refuse_another_databases(topic, partition)?;
        let start = pmeta::log_start_offset(topic, partition)?;
        let target = offset.max(start);

        let infos = Self::segment_infos(topic, partition)?;

        // The archive gates the unlink, and only the unlink: a failing command stops reclaiming
        let archived = if crate::archive::enabled() {
            let lowest = infos.first().map(|i| i.base).unwrap_or(0);
            Some(
                crate::archive::archived_bases(topic, partition, lowest, target)
                    .map_err(StoreError::Io)?,
            )
        } else {
            None
        };

        let mut unlinked = 0u64;
        for i in 0..infos.len().saturating_sub(1) {
            if unlinked as usize >= MAX_SEGMENT_UNLINKS {
                break;
            }
            if infos[i + 1].base > target {
                break; // Ordered, so nothing later qualifies either.
            }
            if let Some(done) = &archived {
                if !done.contains(&infos[i].base) {
                    break;
                }
            }
            let path = data_path(&segment_path(topic, partition, infos[i].base, "log"));
            match std::fs::remove_file(&path) {
                Ok(()) => unlinked += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(StoreError::Io(format!("unlink {}: {e}", path.display()))),
            }
            for ext in ["index", "timeindex"] {
                let _ = std::fs::remove_file(data_path(&segment_path(
                    topic,
                    partition,
                    infos[i].base,
                    ext,
                )));
            }
            if let Some(map) = HINTS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                if let Some((_, hint)) = map.get_mut(&(topic, partition)) {
                    hint.remove(&infos[i].base);
                }
            }
            evict_active(topic, partition);
        }

        pmeta::advance_log_start(topic, partition, target)?;
        Ok(unlinked)
    }

    /// The partition's active segment, its layout generation and committed extent, from an
    /// existing slot only: `None` if no process holds one, without recovering it. The whole
    /// shard is probed, as `last_stable_offset_if_tracked` does: a dropped partition leaves
    /// a hole in the probe chain, so an empty slot does not end the search.
    fn slot_snapshot(topic: TopicId, partition: i32) -> Option<(i64, u64, u64)> {
        let slots = SHARDS[shard_of(topic, partition)].share();
        let start = (partition_hash(topic, partition) as usize) % SLOTS_PER_SHARD;
        for probe in 0..SLOTS_PER_SHARD {
            let i = (start + probe) % SLOTS_PER_SHARD;
            if slots[i].topic == topic && slots[i].partition == partition {
                let st = &slots[i];
                return Some((st.active_base, st.layout_generation, st.active_bytes));
            }
        }
        None
    }

    /// Run `f` against the partition's shared append position and this process's seek hints,
    fn with_slot<T>(
        topic: TopicId,
        partition: i32,
        f: impl FnOnce(&mut Slot, &mut HashMap<i64, Vec<(i64, u64)>>) -> StoreResult<T>,
    ) -> StoreResult<T> {
        let mut slots = SHARDS[shard_of(topic, partition)].exclusive();
        let i = slot_for(&mut slots, topic, partition)?;
        let generation = slots[i].layout_generation;
        let mut hints = HINTS.lock().unwrap_or_else(|e| e.into_inner());
        let map = hints.get_or_insert_with(HashMap::new);
        let entry = map
            .entry((topic, partition))
            .or_insert_with(|| (generation, HashMap::new()));
        // The cross-process check, where hints are handed out: a rewrite in any process bumps the
        if entry.0 != generation {
            entry.1.clear();
            entry.0 = generation;
        }
        f(&mut slots[i], &mut entry.1)
    }

}

impl SegmentStore {
    /// `following`: on behalf of a follower, so refused once this node has been promoted.
    fn truncate_log(
        topic: TopicId,
        partition: i32,
        offset: i64,
        following: bool,
    ) -> StoreResult<i64> {
        if let Some(plans) = PLANS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            plans.remove(&(topic, partition));
        }
        super::forget_cleaned(topic, partition);
        let bases = Self::segment_bases(topic, partition)?;
        let removed = Self::with_slot(topic, partition, |st, hints| {
            // Under the shard lock, as in `append_replicated`: a promoted node's appends take
            // it too, so none can land between this check and the cut.
            if following && !unsafe { pg_sys::RecoveryInProgress() } {
                return Err(StoreError::Io(
                    "cannot truncate to match the leader: node is no longer in recovery"
                        .to_string(),
                ));
            }
            if offset >= st.next_offset {
                return Ok(0); // Nothing above it; not divergence.
            }
            let removed = st.next_offset - offset;

            // Whether any segment survived far enough to be cut in place.
            let mut truncated_in_place = false;

            for base in bases.iter().rev() {
                if *base >= offset {
                    let p = data_path(&segment_path(topic, partition, *base, "log"));
                    let _ = std::fs::remove_file(&p);
                    let _ = std::fs::remove_file(
                        data_path(&segment_path(topic, partition, *base, "index")),
                    );
                    let _ = std::fs::remove_file(
                        data_path(&segment_path(topic, partition, *base, "timeindex")),
                    );
                    hints.remove(base);
                    continue;
                }

                let path = data_path(&segment_path(topic, partition, *base, "log"));
                let vfd = Vfd::open(&path, false)?;
                let size = vfd.size()?;
                let mut pos = 0u64;
                let mut cut = size;
                let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                while pos + header.len() as u64 <= size {
                    if vfd.read_at(&mut header, pos)? != header.len() {
                        break;
                    }
                    let length = i32::from_be_bytes(
                        header[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4]
                            .try_into()
                            .expect("4 bytes"),
                    );
                    if length <= 0 {
                        break;
                    }
                    let batch_base = i64::from_be_bytes(
                        header[records::BASE_OFFSET_OFFSET..records::BASE_OFFSET_OFFSET + 8]
                            .try_into()
                            .expect("8 bytes"),
                    );
                    if batch_base >= offset {
                        cut = pos;
                        break;
                    }
                    pos += records::LENGTH_OFFSET as u64 + 4 + length as u64;
                }
                vfd.truncate(cut)?;
                // The retained prefix's max, recomputed: a stale value would poison the next index entry's
                st.max_timestamp_so_far = i64::MIN;
                st.max_timestamp_offset = -1;
                st.time_indexed_ts = i64::MIN;
                let mut scan = 0u64;
                let mut hdr = [0u8; records::RECORD_BATCH_OVERHEAD];
                while scan + hdr.len() as u64 <= cut {
                    if vfd.read_at(&mut hdr, scan)? != hdr.len() {
                        break;
                    }
                    let len = i32::from_be_bytes(
                        hdr[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4]
                            .try_into()
                            .expect("4 bytes"),
                    );
                    if len <= 0 {
                        break;
                    }
                    if let Some(ts) = max_timestamp_of(&hdr) {
                        if ts > st.max_timestamp_so_far {
                            let first = i64::from_be_bytes(
                                hdr[records::BASE_OFFSET_OFFSET..records::BASE_OFFSET_OFFSET + 8]
                                    .try_into()
                                    .expect("8 bytes"),
                            );
                            st.max_timestamp_so_far = ts;
                            st.max_timestamp_offset = first + last_offset_delta_of(&hdr);
                        }
                    }
                    scan += records::LENGTH_OFFSET as u64 + 4 + len as u64;
                }
                // Both indexes may name positions beyond the cut; the segment refills with different
                let _ = std::fs::remove_file(
                    data_path(&segment_path(topic, partition, *base, "index")),
                );
                let _ = std::fs::remove_file(
                    data_path(&segment_path(topic, partition, *base, "timeindex")),
                );
                hints.remove(base);
                st.active_base = *base;
                st.active_bytes = cut;
                // A truncation is a byte-layout change, so it takes the same generation bump a
                // compaction rewrite takes: other processes hold hints past the cut, and this
                // process holds open descriptors for the index files removed just above.
                st.layout_generation = st.layout_generation.wrapping_add(1);
                truncated_in_place = true;
                break;
            }

            if !truncated_in_place {
                // Every base was at or above the cut, so the loop unlinked all of them. Without
                // this the next append writes into a zero-filled prefix the first scan stops
                // on, or into the unlinked inode this process still holds open.
                st.active_base = offset;
                st.active_bytes = 0;
                st.max_timestamp_so_far = i64::MIN;
                st.max_timestamp_offset = -1;
                st.time_indexed_ts = i64::MIN;
                st.layout_generation = st.layout_generation.wrapping_add(1);
            }

            st.next_offset = offset;
            // Everything is dirty again.
            st.compact_cursor = 0;
            log!(
                "kafgres: truncated {topic}/{partition} to offset {offset}, discarding \
                 {removed} record slot(s) this node held and the leader did not"
            );
            Ok(removed)
        })?;

        // The archive's record is now false: a row saying base N was archived vouches for bytes.
        // Not on a follower: the primary owns the archive table, and a standby cannot write it.
        if !following {
            crate::archive::forget_from(topic, partition, offset).map_err(StoreError::Io)?;
        }
        Ok(removed)
    }
}

/// A compaction rewrite in progress, named per process.
fn compacting_path(topic: TopicId, partition: i32, base: i64) -> PathBuf {
    let ext = format!("log.compacting.{}", std::process::id());
    data_path(&segment_path(topic, partition, base, &ext))
}

/// Remove rewrites left by processes that no longer exist: a crash, or a backend cancelled
/// mid-compaction. Returns the number removed.
pub fn remove_stale_compactions() -> usize {
    let mut removed = 0;
    let Ok(topics) = std::fs::read_dir(log_root()) else {
        return 0;
    };
    for topic in topics.flatten() {
        let Ok(partitions) = std::fs::read_dir(topic.path()) else {
            continue;
        };
        for partition in partitions.flatten() {
            let Ok(files) = std::fs::read_dir(partition.path()) else {
                continue;
            };
            for file in files.flatten() {
                let name = file.file_name();
                let Some(pid) = name
                    .to_str()
                    .and_then(|n| n.split_once(".log.compacting."))
                    .and_then(|(_, pid)| pid.parse::<libc::pid_t>().ok())
                else {
                    continue;
                };
                let alive = unsafe { libc::kill(pid, 0) } == 0
                    || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
                if !alive && std::fs::remove_file(file.path()).is_ok() {
                    removed += 1;
                }
            }
        }
    }
    removed
}

/// Marks a log root whose `.timeindex` files are in Kafka's entry format.
const TIME_INDEX_FORMAT_MARKER: &str = ".timeindex-kafka-format";

/// Delete every pre-0.3.0 `.timeindex`, whose `(timestamp, byte position)` entries read as
/// Kafka's format would seek past matches. A missing index costs a scan. Once per log root,
/// before the broker serves; returns the number of files removed.
pub fn migrate_time_indexes() -> std::io::Result<usize> {
    let root = log_root();
    let marker = root.join(TIME_INDEX_FORMAT_MARKER);
    if marker.exists() {
        return Ok(0);
    }
    let mut removed = 0;
    if let Ok(topics) = std::fs::read_dir(&root) {
        for topic in topics.flatten() {
            let Ok(partitions) = std::fs::read_dir(topic.path()) else {
                continue;
            };
            for partition in partitions.flatten() {
                let Ok(files) = std::fs::read_dir(partition.path()) else {
                    continue;
                };
                for file in files.flatten() {
                    let path = file.path();
                    if path.extension().is_some_and(|e| e == "timeindex") {
                        std::fs::remove_file(&path)?;
                        removed += 1;
                    }
                }
            }
        }
    }
    std::fs::create_dir_all(&root)?;
    std::fs::write(&marker, b"")?;
    Ok(removed)
}

/// A sealed segment was fsynced whole at roll and compaction swaps in a whole rewrite with
/// its index removed, so a scan that ends short of the file, or before a position its own
/// index names, has lost its tail. Truncation within the last index interval and on a batch
/// boundary looks like a compacted tail and goes unseen. An index that is not whole entries
/// was misaligned by a partial write, so its last bytes name no position.
fn sealed_end_intact(
    topic: TopicId,
    partition: i32,
    base: i64,
    end: u64,
    data_end: u64,
    path: &Path,
) -> StoreResult<()> {
    let indexed_past_end = || -> Option<u64> {
        let index = Vfd::open(&data_path(&segment_path(topic, partition, base, "index")), false).ok()?;
        let size = index.size().ok()?;
        if size % INDEX_ENTRY as u64 != 0 {
            return None;
        }
        let last = size.checked_sub(INDEX_ENTRY as u64)?;
        let mut entry = [0u8; INDEX_ENTRY];
        if index.read_at(&mut entry, last).ok()? != INDEX_ENTRY {
            return None;
        }
        let pos = u32::from_be_bytes(entry[4..].try_into().ok()?) as u64;
        (pos >= data_end).then_some(pos)
    };
    let why = if end != data_end {
        format!("its scan ended at byte {end} of {data_end}, not on a batch boundary at its end")
    } else if let Some(pos) = indexed_past_end() {
        format!("its index names position {pos}, past its {data_end} bytes")
    } else {
        return Ok(());
    };
    log!("kafgres: sealed segment {} has lost its tail: {why}", path.display());
    Err(StoreError::CorruptBatch)
}

/// A batch's byte length and the offsets it spans.
struct BatchSpan {
    total: u64,
    base: i64,
    last: i64,
}

/// From a batch's fixed header at `pos`; `None` when the header is corrupt or the batch runs
/// past `data_end`.
fn batch_span(header: &[u8], pos: u64, data_end: u64) -> Option<BatchSpan> {
    let length = i32::from_be_bytes(
        header[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4].try_into().ok()?,
    );
    if length <= 0 {
        return None;
    }
    let total = records::LENGTH_OFFSET as u64 + 4 + length as u64;
    if pos + total > data_end {
        return None;
    }
    let base = i64::from_be_bytes(
        header[records::BASE_OFFSET_OFFSET..records::BASE_OFFSET_OFFSET + 8].try_into().ok()?,
    );
    let last_delta = i32::from_be_bytes(
        header[records::LAST_OFFSET_DELTA_OFFSET..records::LAST_OFFSET_DELTA_OFFSET + 4]
            .try_into()
            .ok()?,
    );
    Some(BatchSpan { total, base, last: base + last_delta as i64 })
}

/// Whether a transactional batch came from `kafgres_produce()`, which stamps producer epoch
/// -1. From the header alone: the producer table forgets idle producers, and a SQL xid can
/// equal a Kafka producer id.
pub(super) fn is_marker_backed(header: &[u8]) -> bool {
    header
        .get(records::PRODUCER_EPOCH_OFFSET..records::PRODUCER_EPOCH_OFFSET + 2)
        .and_then(|b| b.try_into().ok())
        .is_some_and(|b| i16::from_be_bytes(b) < 0)
}

fn last_offset_delta_of(bytes: &[u8]) -> i64 {
    bytes
        .get(records::LAST_OFFSET_DELTA_OFFSET..records::LAST_OFFSET_DELTA_OFFSET + 4)
        .and_then(|b| b.try_into().ok())
        .map_or(0, |b| i32::from_be_bytes(b) as i64)
}

fn max_timestamp_of(bytes: &[u8]) -> Option<i64> {
    if bytes.len() < records::RECORD_BATCH_OVERHEAD {
        return None;
    }
    Some(i64::from_be_bytes(
        bytes[records::MAX_TIMESTAMP_OFFSET..records::MAX_TIMESTAMP_OFFSET + 8]
            .try_into()
            .ok()?,
    ))
}

/// The log root: `kafgres.log_directory`, resolved under `$PGDATA` when relative, else
/// `$PGDATA/kafgres`. A root outside `$PGDATA` is not carried by `pg_basebackup`.
fn log_root() -> PathBuf {
    match crate::log_directory() {
        Some(dir) => {
            let p = PathBuf::from(dir);
            if p.is_absolute() { p } else { PathBuf::from(data_directory()).join(p) }
        }
        None => PathBuf::from(data_directory()).join(LOG_DIR),
    }
}

fn data_path(relative: &Path) -> PathBuf {
    log_root().join(relative)
}

fn data_directory() -> String {
    unsafe {
        std::ffi::CStr::from_ptr(pgrx::pg_sys::DataDir)
            .to_string_lossy()
            .into_owned()
    }
}

const PHASE_7: &str = "SegmentStore (phase 7)";

impl LogStore for SegmentStore {
    fn append(
        &mut self,
        topic: TopicId,
        partition: i32,
        batch: RawBatch,
        _txn: Option<&TxnContext>,
    ) -> StoreResult<i64> {
        super::fence::check(topic, partition)?;
        refuse_another_databases(topic, partition)?;
        // The epoch is taken from the slot under the same lock that hands out the offset, so the
        let seed = self.leader_epoch(topic, partition)?;
        // Read before the lock (SPI is not allowed under it) and cached: a roll threshold need not
        let (seg_ms, seg_bytes) = roll_bounds_cached(topic);
        Self::with_slot(topic, partition, |st, hints| {
            st.segment_ms = seg_ms;
            st.segment_bytes = seg_bytes;
            let epoch = st.epoch_for_append(seed)?;
            let base_offset = st.next_offset;
            Self::write_batch(topic, partition, st, hints, batch, epoch, base_offset)?;
            Ok(base_offset)
        })
    }

    /// Whole batches only, byte-capped before allocation, and always at least one so a consumer
    fn read(
        &self,
        topic: TopicId,
        partition: i32,
        offset: i64,
        max_bytes: usize,
        isolation: IsolationLevel,
    ) -> StoreResult<FetchSlice> {
        super::fence::check(topic, partition)?;
        let log_start = self.log_start_offset(topic, partition)?;
        let high_watermark = self.high_watermark(topic, partition)?;
        let lso = self.last_stable_offset_impl(topic, partition)?;
        // A `read_committed` consumer must not pass the LSO: past it lies a transaction
        let ceiling = match isolation {
            IsolationLevel::ReadCommitted => lso,
            IsolationLevel::ReadUncommitted => high_watermark,
        };

        if offset < log_start || offset > high_watermark {
            return Err(StoreError::OffsetOutOfRange);
        }

        let mut out: Vec<u8> = Vec::new();
        let mut next = offset;
        let mut aborted: Vec<super::AbortedTxn> = Vec::new();
        let mut aborted_cut_at = None;

        let mut offset = offset;
        if offset < ceiling {
            // Enumerate from disk, not the hint map: hints are per-process, so a partition appended by
            // TODO: cache the per-Fetch `read_dir`; the list changes only on roll/reclaim.
            let bases_on_disk = Self::segment_bases(topic, partition)?;
            loop {
                // The marker load can lower the ceiling: past its cap, reading beyond it would
                // judge a batch committed on missing evidence.
                let (committed, limit) = match isolation {
                    IsolationLevel::ReadCommitted => {
                        let (set, capped) =
                            pmeta::committed_markers(topic, partition, offset, ceiling)?;
                        (Some(set), capped)
                    }
                    IsolationLevel::ReadUncommitted => (None, ceiling),
                };
                let scanned = Self::with_slot(topic, partition, |st, hints| {
                    let mut bases = bases_on_disk.clone();
                    bases.sort_unstable();
                    let mut reclaimed: Vec<i64> = Vec::new();

                    for (bi, base) in bases.iter().enumerate() {
                        if let Some(next_base) = bases.get(bi + 1) {
                            if *next_base <= offset {
                                continue;
                            }
                        }

                        let path = data_path(&segment_path(topic, partition, *base, "log"));
                        let vfd = match Vfd::open(&path, false) {
                            Ok(v) => v,
                            // Reclaimed underneath us: retention runs from user backends too, and a missing file is
                            Err(_) if bases.get(bi + 1).is_some_and(|nb| *nb <= log_start) => {
                                reclaimed.push(*base);
                                continue;
                            }
                            Err(e) => return Err(e),
                        };

                        let data_end = if *base == st.active_base {
                            st.active_bytes
                        } else {
                            vfd.size()?
                        };

                        let hint = hints
                            .get(base)
                            .and_then(|entries| entries.iter().rev().find(|(b, _)| *b <= next).copied())
                            .filter(|(_, p)| *p > 0);
                        let mut pos = hint.map_or(0, |(_, p)| p);
                        // A hint names the batch it points at: one pointing at a later valid
                        // batch would otherwise skip the batches between.
                        let mut hinted_base = hint.map(|(b, _)| b);

                        let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                        while pos + header.len() as u64 <= data_end {
                            if vfd.read_at(&mut header, pos)? != header.len() {
                                break;
                            }
                            let span = batch_span(&header, pos, data_end)
                                .filter(|s| hinted_base.is_none_or(|b| b == s.base));
                            let Some(BatchSpan { total, base: batch_base, last: batch_last }) = span
                            else {
                                if hinted_base.take().is_some() {
                                    // A stale or misaligned index hint must not skip the segment;
                                    // fall back to a linear scan from offset 0.
                                    log!(
                                        "kafgres: ignoring bad index hint at pos {pos} in {}; \
                                         falling back to linear scan",
                                        path.display()
                                    );
                                    pos = 0;
                                    continue;
                                }
                                if *base != st.active_base {
                                    log!(
                                        "kafgres: corrupt batch header at pos {pos} in sealed segment {}",
                                        path.display()
                                    );
                                    return Err(StoreError::CorruptBatch);
                                }
                                break;
                            };
                            hinted_base = None;

                            // Wholly below the request; the batch containing `offset` is kept whole (the consumer
                            if batch_last < offset {
                                pos += total;
                                continue;
                            }
                            // Stop at the ceiling rather than truncating the batch: batches
                            if batch_base >= limit {
                                break;
                            }

                            // A marker-backed batch with no committed marker is an orphan: a rolled-back
                            if let Some(committed) = &committed {
                                let attributes = i16::from_be_bytes(
                                    header[records::ATTRIBUTES_OFFSET
                                        ..records::ATTRIBUTES_OFFSET + 2]
                                        .try_into()
                                        .expect("2 bytes"),
                                );
                                let producer_id = i64::from_be_bytes(
                                    header[records::PRODUCER_ID_OFFSET
                                        ..records::PRODUCER_ID_OFFSET + 8]
                                        .try_into()
                                        .expect("8 bytes"),
                                );
                                let is_txn = attributes & records::TRANSACTIONAL_FLAG != 0;
                                let is_control =
                                    attributes & records::CONTROL_BATCH_FLAG != 0;

                                if is_txn
                                    && !is_control
                                    && is_marker_backed(&header)
                                    && !committed.contains(&batch_base)
                                {
                                    aborted.push(super::AbortedTxn {
                                        producer_id,
                                        first_offset: batch_base,
                                    });
                                }
                            }

                            if !out.is_empty() && out.len() + total as usize > max_bytes {
                                for b in reclaimed {
                                    hints.remove(&b);
                                }
                                return Ok(());
                            }

                            let mut buf = vec![0u8; total as usize];
                            if vfd.read_at(&mut buf, pos)? != buf.len() {
                                break;
                            }
                            out.extend_from_slice(&buf);
                            next = batch_last + 1;
                            pos += total;

                            if out.len() >= max_bytes {
                                for b in reclaimed {
                                    hints.remove(&b);
                                }
                                return Ok(());
                            }
                        }
                        // Read to the end of a sealed segment: the records after `next` must
                        // be in the next one, not lost from this one's tail.
                        if *base != st.active_base && pos + header.len() as u64 > data_end {
                            sealed_end_intact(topic, partition, *base, pos, data_end, &path)?;
                        }
                    }
                    for b in reclaimed {
                        hints.remove(&b);
                    }
                    Ok(())
                });
                // Damage past what was already read is the next fetch's error, which starts at
                // it: failing this one would withhold the good batches before it.
                if let Err(e) = scanned {
                    if out.is_empty() {
                        return Err(e);
                    }
                }
                // Nothing below the lowered ceiling (a compacted log is sparse): resume at the
                // next batch, not the next window of markers, which may all be stale.
                if out.is_empty() && limit < ceiling {
                    match Self::next_batch_base(topic, partition, limit, ceiling, &bases_on_disk)? {
                        Some(base) => {
                            offset = base;
                            next = base;
                            continue;
                        }
                        None => {
                            next = ceiling;
                            break;
                        }
                    }
                }
                break;
            }

            // Kafka's aborts, scoped to what this response returned: bounding by the ceiling rather
            if matches!(isolation, IsolationLevel::ReadCommitted) {
                let first_last = super::first_batch_last_offset(&out).unwrap_or(offset).max(offset);
                let (listed, cut) =
                    pmeta::aborted_txns(topic, partition, offset, next.max(offset + 1), first_last)?;
                aborted.extend(listed);
                aborted_cut_at = cut;
                if let Some(cut) = aborted_cut_at {
                    next = super::truncate_batches_at(&mut out, cut).unwrap_or(next);
                }
            }
        }

        Ok(FetchSlice {
            bytes: out,
            next_offset: next,
            high_watermark,
            log_start_offset: log_start,
            last_stable_offset: lso,
            aborted,
            aborted_cut_at,
        })
    }

    fn offset_for_timestamp(
        &self,
        topic: TopicId,
        partition: i32,
        timestamp: i64,
    ) -> StoreResult<Option<(i64, i64)>> {
        // -1 latest, -2 earliest: the sentinels ListOffsets uses.
        match timestamp {
            -1 => return self.high_watermark(topic, partition).map(|o| Some((o, -1))),
            -2 => return self.log_start_offset(topic, partition).map(|o| Some((o, -1))),
            _ => {}
        }

        // The earliest offset whose timestamp is at or after `timestamp` — what `offsetsForTimes`
        let log_start = self.log_start_offset(topic, partition)?;
        let bases_on_disk = Self::segment_bases(topic, partition)?;
        Self::with_slot(topic, partition, |st, hints| {
            let mut bases = bases_on_disk;
            bases.sort_unstable();
            for base in bases {
                let path = data_path(&segment_path(topic, partition, base, "log"));
                let vfd = match Vfd::open(&path, false) {
                    Ok(v) => v,
                    Err(_) => continue, // reclaimed while we looked
                };
                let data_end = if base == st.active_base {
                    st.active_bytes
                } else {
                    vfd.size()?
                };
                // Start where the time index says the answer cannot be behind us.
                let mut pos =
                    Self::time_index_seek(topic, partition, base, timestamp, hints.get(&base))
                        .min(data_end);
                let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                while pos + header.len() as u64 <= data_end {
                    if vfd.read_at(&mut header, pos)? != header.len() {
                        break;
                    }
                    let length = i32::from_be_bytes(
                        header[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4]
                            .try_into()
                            .expect("4 bytes"),
                    );
                    // A length past the data is a corrupt header.
                    if length <= 0
                        || pos + (records::LENGTH_OFFSET + 4) as u64 + length as u64 > data_end
                    {
                        break;
                    }
                    let batch_base = i64::from_be_bytes(
                        header[records::BASE_OFFSET_OFFSET..records::BASE_OFFSET_OFFSET + 8]
                            .try_into()
                            .expect("8 bytes"),
                    );
                    let batch_last = batch_base + last_offset_delta_of(&header);
                    if batch_last < log_start {
                        pos += records::LENGTH_OFFSET as u64 + 4 + length as u64;
                        continue;
                    }
                    let max_ts = i64::from_be_bytes(
                        header[records::MAX_TIMESTAMP_OFFSET..records::MAX_TIMESTAMP_OFFSET + 8]
                            .try_into()
                            .expect("8 bytes"),
                    );
                    if max_ts >= timestamp {
                        let mut body = vec![0u8; records::LENGTH_OFFSET + 4 + length as usize];
                        if vfd.read_at(&mut body, pos)? != body.len() {
                            return Err(StoreError::Io(format!(
                                "short read of the batch at {pos} in {}",
                                path.display()
                            )));
                        }
                        if let Some(found) = super::first_at_or_after(
                            kafgres_codec::bytes::Bytes::from(body),
                            timestamp,
                            log_start,
                        ) {
                            return Ok(Some(found));
                        }
                    }
                    pos += records::LENGTH_OFFSET as u64 + 4 + length as u64;
                }
            }
            // Nothing at or after it. `None` is "no offset found", which is what a client
            Ok(None)
        })
    }

    fn max_timestamp_offset(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<(i64, i64)>> {
        // The greatest timestamp can sit in any batch, so walk headers and read only the winner.
        // That walk covers every segment with no index to shorten it, so it runs outside the
        // shard lock: only the committed extent of the active segment needs the lock, and
        // holding it for a whole-partition scan would stall every appender in the shard,
        // including a `kafgres_produce()` inside a business transaction. The snapshot is a
        // point-in-time answer: a segment rolled after it is not read, and a file reclaimed
        // meanwhile is skipped, as elsewhere.
        let bases_on_disk = Self::segment_bases(topic, partition)?;
        let (active_base, active_bytes) =
            Self::with_slot(topic, partition, |st, _| Ok((st.active_base, st.active_bytes)))?;
        {
            let mut bases = bases_on_disk;
            bases.sort_unstable();

            // Pass one: find the winning batch from headers alone, without reading bodies.
            struct Winner {
                max_ts: i64,
                seg_base: i64,
                pos: u64,
                len: u64,
            }
            let mut best: Option<Winner> = None;

            for base in bases {
                if base > active_base {
                    break;
                }
                let path = data_path(&segment_path(topic, partition, base, "log"));
                let vfd = match Vfd::open(&path, false) {
                    Ok(v) => v,
                    Err(_) => continue, // reclaimed while we looked
                };
                let data_end = if base == active_base {
                    active_bytes
                } else {
                    vfd.size()?
                };
                let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                let mut pos = 0u64;
                while pos + header.len() as u64 <= data_end {
                    if vfd.read_at(&mut header, pos)? != header.len() {
                        break;
                    }
                    let length = i32::from_be_bytes(
                        header[records::LENGTH_OFFSET..records::LENGTH_OFFSET + 4]
                            .try_into()
                            .expect("4 bytes"),
                    );
                    if length <= 0 {
                        break;
                    }
                    let total = records::LENGTH_OFFSET as u64 + 4 + length as u64;
                    // `total` comes from the file and pass two allocates exactly this size; a
                    // torn page yields a garbled length, so requiring the batch to fit the
                    // committed region bounds the allocation.
                    if pos + total > data_end {
                        break;
                    }
                    let max_ts = i64::from_be_bytes(
                        header[records::MAX_TIMESTAMP_OFFSET..records::MAX_TIMESTAMP_OFFSET + 8]
                            .try_into()
                            .expect("8 bytes"),
                    );
                    // Strictly greater: a tie keeps the earlier batch, matching Kafka.
                    let better = match &best {
                        Some(w) => max_ts > w.max_ts,
                        None => true,
                    };
                    if better {
                        best = Some(Winner {
                            max_ts,
                            seg_base: base,
                            pos,
                            len: total,
                        });
                    }
                    pos += total;
                }
            }

            // Pass two: read just that batch and find which record carried the timestamp.
            let Some(w) = best else { return Ok(None) };
            let path = data_path(&segment_path(topic, partition, w.seg_base, "log"));

            // Pass one proved the partition is not empty, so `Ok(None)` here would report an
            // empty log; only an unlinked file is benign, the winner having been reclaimed.
            let vfd = match Vfd::open(&path, false) {
                Ok(v) => v,
                Err(_) if !path.exists() => return Ok(None),
                Err(e) => return Err(e),
            };
            let mut body = vec![0u8; w.len as usize];
            if vfd.read_at(&mut body, w.pos)? != body.len() {
                return Err(StoreError::Io(format!(
                    "short read of the max-timestamp batch at {}+{} in {}",
                    w.pos,
                    w.len,
                    path.display()
                )));
            }
            Ok(super::offset_of_max_timestamp(kafgres_codec::bytes::Bytes::from(body)))
        }
    }

    fn high_watermark(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        Self::with_slot(topic, partition, |st, _| Ok(st.next_offset))
    }

    fn last_stable_offset_if_tracked(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<i64>> {
        let slots = SHARDS[shard_of(topic, partition)].share();
        let start = (partition_hash(topic, partition) as usize) % SLOTS_PER_SHARD;
        for probe in 0..SLOTS_PER_SHARD {
            let i = (start + probe) % SLOTS_PER_SHARD;
            if slots[i].topic == topic && slots[i].partition == partition {
                return Ok(Some(slots[i].pending_floor()));
            }
        }
        Ok(None)
    }

    fn high_watermark_if_tracked(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<i64>> {
        let slots = SHARDS[shard_of(topic, partition)].share();
        let start = (partition_hash(topic, partition) as usize) % SLOTS_PER_SHARD;
        for probe in 0..SLOTS_PER_SHARD {
            let i = (start + probe) % SLOTS_PER_SHARD;
            if slots[i].topic == topic && slots[i].partition == partition {
                return Ok(Some(slots[i].next_offset));
            }
        }
        Ok(None)
    }

    fn log_start_offset(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        // Metadata, so Postgres holds it in both engines — retention moves it, and a
        pmeta::log_start_offset(topic, partition)
    }

    fn partition_bytes(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        let infos = match Self::segment_infos(topic, partition) {
            Ok(v) => v,
            Err(StoreError::Io(_)) => return Ok(0),
            Err(e) => return Err(e),
        };
        Ok(infos.iter().map(|i| i.bytes as i64).sum())
    }

    fn log_dir(&self) -> String {
        log_root().to_string_lossy().into_owned()
    }

    /// `unlink`, never a record-by-record delete: whole sealed segments only, never the active
    fn truncate_below(&mut self, topic: TopicId, partition: i32, offset: i64) -> StoreResult<()> {
        self.reclaim(topic, partition, offset).map(|_| ())
    }

    /// One compaction pass over a partition's **sealed** segments.
    fn compact(&mut self, topic: TopicId, partition: i32) -> StoreResult<u64> {
        let stable_end = self.last_stable_offset(topic, partition)?;
        Self::compact_pass(topic, partition, stable_end)
    }

    fn enforce_retention(
        &mut self,
        topic: TopicId,
        policy: &RetentionPolicy,
    ) -> StoreResult<u64> {
        if policy.retention_ms.is_none() && policy.retention_bytes.is_none() {
            return Ok(0);
        }
        let mut dropped = 0;
        for partition in pmeta::partitions(topic)? {
            // Not an error, which would keep the topic's other partitions from being reclaimed.
            if marked_for_another(topic, partition)?.is_some() {
                continue;
            }
            let infos = Self::segment_infos(topic, partition)?;
            let cutoff = Self::retention_cutoff(&infos, policy);
            dropped += self.reclaim(topic, partition, cutoff)?;
        }
        Ok(dropped)
    }

    fn create_partition(&mut self, topic: TopicId, partition: i32, epoch: i32) -> StoreResult<()> {
        pmeta::create_partition(topic, partition, epoch)?;
        if ensure_partition_dir(topic, partition)? {
            // Another database's topic of this id may have left its position behind.
            forget_position(topic, partition);
            return Ok(());
        }
        // Topic ids are per database, so an existing directory may hold another's log.
        let dir = data_path(&partition_dir(topic, partition));
        let ours = |dir: &Path| {
            marked_owner(dir).map(|o| o.as_deref() == Some(&database_identity()))
        };
        if ours(&dir)? {
            return Ok(());
        }
        // An empty one beside a partition of ours is left from an addition that rolled back.
        if partition > 0
            && ours(&data_path(&partition_dir(topic, 0)))?
            && marked_for_another(topic, partition)?.is_none()
            && !any_segment(&dir, 0).map_err(StoreError::Io)?
        {
            return mark_as_ours(&dir);
        }
        Err(StoreError::Io(format!(
            "{} already exists and is not recorded as this database's. Check \
             kafgres.database: one log directory serves one database. If the files are left \
             over, move them away",
            dir.display()
        )))
    }

    fn claim_partition(&mut self, topic: TopicId, partition: i32) -> StoreResult<Claim> {
        let dir = data_path(&partition_dir(topic, partition));
        // Created if missing, so that no other database can take the name first.
        match ensure_partition_dir(topic, partition).and_then(|_| marked_owner(&dir)) {
            Ok(owner) if owner.as_deref() == Some(&database_identity()) => return Ok(Claim::Held),
            Ok(_) => {}
            // A full or failing disk must not keep the node from serving its other partitions.
            Err(e) => {
                log!("kafgres: WARNING: could not check the owner of {}: {e}", dir.display());
                return Ok(Claim::Held);
            }
        }
        if let Some(oid) = marked_for_another(topic, partition)? {
            let exists = crate::fresh::one::<bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE oid::bigint = $1)",
                &[oid.into()],
            )
            .map_err(|e| StoreError::Io(e.to_string()))?;
            if exists != Some(false) {
                return Ok(Claim::Another);
            }
        }
        if let Err(e) = mark_as_ours(&dir) {
            log!("kafgres: WARNING: {e}");
            return Ok(Claim::Held);
        }
        Ok(Claim::Taken)
    }

    fn drop_partition(&mut self, topic: TopicId, partition: i32) -> StoreResult<()> {
        pmeta::drop_partition(topic, partition)?;
        if marked_for_another(topic, partition)?.is_some() {
            log!(
                "kafgres: WARNING: kept {}, which belongs to another database",
                data_path(&partition_dir(topic, partition)).display()
            );
            return Ok(());
        }
        // Defer filesystem removal and shared-memory eviction until the surrounding Postgres
        // transaction commits. If the transaction rolls back (e.g. a lock timeout on
        // DeleteTopics), the partition directory and shared-memory slot stay intact.
        defer_partition_drop(topic, partition);
        Ok(())
    }

    fn sync_partition(&mut self, topic: TopicId, partition: i32) -> StoreResult<()> {
        // The slot is read under the shard lock and released before the fsync: holding it
        // across a device flush would stall every other appender, including a
        // `kafgres_produce()` in a business transaction.
        //
        // Read, never allocated: this runs after retention and topic deletion in the same
        // pass, and a partition appended to and then dropped has no slot. Taking one through
        // `with_slot` would recover it from an empty directory, and `with_active` would then
        // recreate the directory and an empty segment, leaving a partition that holds a slot
        // nothing frees. A slot never appended to has nothing to sync either; the segment
        // before it was synced when it rolled.
        let Some((base, generation, bytes)) = Self::slot_snapshot(topic, partition) else {
            return Ok(());
        };
        if bytes == 0 {
            return Ok(());
        }
        with_active(topic, partition, base, generation, |a| {
            // Hand the tail to writeback first, as the roll path does.
            a.log
                .writeback(a.writeback_from, bytes.saturating_sub(a.writeback_from));
            a.log.sync()?;
            a.writeback_from = bytes;
            a.sync_dir(topic, partition)
        })
    }

    fn leader_epoch(&self, topic: TopicId, partition: i32) -> StoreResult<i32> {
        pmeta::leader_epoch(topic, partition)
    }

    fn set_leader_epoch(
        &mut self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<bool> {
        if epoch <= self.leader_epoch(topic, partition)? {
            return Ok(false);
        }
        // One critical section: the offset the epoch starts at and the epoch itself are decided
        let start = Self::with_slot(topic, partition, |st, _| {
            st.leader_epoch = epoch;
            Ok(st.next_offset)
        })?;

        // After the slot, and the order is forced: on an abort the slot stays ahead of committed
        pmeta::record_epoch(topic, partition, epoch, start)?;
        Ok(true)
    }

    fn epoch_end_offset(
        &self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<super::EpochEnd> {
        pmeta::epoch_end_offset(topic, partition, epoch, || {
            self.high_watermark(topic, partition)
        })
    }

    fn epoch_start_offset(
        &self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<Option<i64>> {
        pmeta::epoch_start_offset(topic, partition, epoch)
    }

    fn append_pending(
        &mut self,
        topic: TopicId,
        partition: i32,
        batch: RawBatch,
        reserve: bool,
    ) -> StoreResult<(i64, i64)> {
        super::fence::check(topic, partition)?;
        self.append_pending_impl(topic, partition, batch, reserve)
    }

    /// The only place committed records are deliberately destroyed: a leader's
    fn truncate_to(&mut self, topic: TopicId, partition: i32, offset: i64) -> StoreResult<i64> {
        Self::truncate_log(topic, partition, offset, true)
    }

    fn append_replicated(
        &mut self,
        topic: TopicId,
        partition: i32,
        bytes: &[u8],
        expected_base: i64,
    ) -> StoreResult<i64> {
        let view = RecordBatch::validated(kafgres_codec::bytes::Bytes::from(bytes.to_vec()))
            .map_err(|_| StoreError::CorruptBatch)?;
        let batch_base = view.base_offset();
        let last_offset = view.last_offset();
        let epoch = view.partition_leader_epoch();
        drop(view);

        Self::with_slot(topic, partition, |st, hints| {
            // Re-check recovery state under the shard lock so a late in-flight follower reply
            // cannot splice old-epoch batches into a newly promoted primary's log.
            if !unsafe { pgrx::pg_sys::RecoveryInProgress() } {
                return Err(StoreError::Io(
                    "cannot apply replicated batch: node is no longer in recovery".to_string(),
                ));
            }
            if st.next_offset != expected_base {
                return Err(StoreError::Io(format!(
                    "replication position moved: caller expected log end {expected_base}, \
                     partition is at {}",
                    st.next_offset
                )));
            }
            if batch_base != st.next_offset {
                return Err(StoreError::Io(format!(
                    "replicated batch starts at {batch_base} but the log ends at {}: a gap \
                     or overlap, not something to write through",
                    st.next_offset
                )));
            }

            Self::write_raw(topic, partition, st, hints, bytes, batch_base)?;
            st.next_offset = last_offset + 1;
            let _ = epoch;
            Ok(batch_base)
        })
    }

    /// Only what was last changed before the server started: a topic being created now has
    /// its directory before its catalog row commits. And only what this database
    /// created: after a wrong `kafgres.database`, the catalog lists none of the real topics.
    fn sweep_orphans(&mut self) -> StoreResult<usize> {
        if unsafe { pg_sys::RecoveryInProgress() } {
            return Ok(0);
        }
        let started_ms: i64 = Spi::get_one(
            "SELECT (extract(epoch FROM pg_postmaster_start_time()) * 1000)::bigint",
        )
        .map_err(|e| StoreError::Io(e.to_string()))?
        .unwrap_or(0);
        let known: std::collections::HashSet<(i64, i64)> = Spi::connect(|client| {
            let mut out = std::collections::HashSet::new();
            for row in client.select(
                "SELECT t.topic_id::bigint, p.partition::bigint
                   FROM kafgres_topics t LEFT JOIN kafgres_partitions p USING (topic_id)",
                None,
                &[],
            )? {
                let topic = row.get::<i64>(1)?.unwrap_or(-1);
                out.insert((topic, -1));
                if let Some(p) = row.get::<i64>(2)? {
                    out.insert((topic, p));
                }
            }
            Ok::<_, pgrx::spi::Error>(out)
        })
        .map_err(|e| StoreError::Io(e.to_string()))?;

        let before_start = |path: &Path| {
            std::fs::metadata(path)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .is_some_and(|d| (d.as_millis() as i64) < started_ms)
        };
        let numbered = |root: &Path| -> Vec<(i64, PathBuf)> {
            std::fs::read_dir(root)
                .map(|entries| {
                    entries
                        .filter_map(|e| e.ok())
                        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                        .filter_map(|e| Some((e.file_name().to_str()?.parse::<i64>().ok()?, e.path())))
                        .collect()
                })
                .unwrap_or_default()
        };

        let me = database_identity();
        let (mut removed, mut kept) = (0, 0);
        for (topic, topic_dir) in numbered(&log_root()) {
            for (partition, dir) in numbered(&topic_dir) {
                if known.contains(&(topic, partition)) || !before_start(&dir) {
                    continue;
                }
                if std::fs::read_to_string(dir.join(OWNER_MARKER)).ok().as_deref() != Some(&me) {
                    kept += 1;
                    continue;
                }
                log!("kafgres: removing {}, a partition the catalog no longer has", dir.display());
                std::fs::remove_dir_all(&dir)
                    .map_err(|e| StoreError::Io(format!("removing {}: {e}", dir.display())))?;
                removed += 1;
            }
            if !known.contains(&(topic, -1)) {
                let _ = std::fs::remove_dir(&topic_dir);
            }
        }
        if kept > 0 {
            log!(
                "kafgres: WARNING: kept {kept} partition directories under {} that this database \
                 neither lists nor is recorded as having created. Check kafgres.database. If it \
                 is right, they are left from topics dropped before 0.4.0 or another database's",
                log_root().display()
            );
        }
        Ok(removed)
    }

    fn last_batch_epoch(&self, topic: TopicId, partition: i32) -> StoreResult<Option<i32>> {
        let bases = Self::segment_bases(topic, partition)?;
        if bases.is_empty() {
            return Ok(None);
        }
        Self::with_slot(topic, partition, |st, _| {
            for base in bases.iter().rev() {
                let path = data_path(&segment_path(topic, partition, *base, "log"));
                let vfd = match Vfd::open(&path, false) {
                    Ok(vfd) => vfd,
                    // Reclaimed since the listing.
                    Err(_) if !path.exists() => continue,
                    Err(e) => return Err(e),
                };
                let data_end = if *base == st.active_base {
                    st.active_bytes
                } else {
                    vfd.size()?
                };
                if data_end == 0 {
                    continue;
                }
                let scan_from = |start: u64| -> StoreResult<Option<i32>> {
                    let mut pos = start;
                    let mut last_epoch = None;
                    let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                    while pos + header.len() as u64 <= data_end {
                        if vfd.read_at(&mut header, pos)? != header.len() {
                            break;
                        }
                        let Some(BatchSpan { total, .. }) = batch_span(&header, pos, data_end) else {
                            break;
                        };
                        let ep = i32::from_be_bytes(
                            header[records::PARTITION_LEADER_EPOCH_OFFSET
                                ..records::PARTITION_LEADER_EPOCH_OFFSET + 4]
                                .try_into()
                                .expect("4 bytes"),
                        );
                        if ep >= 0 {
                            last_epoch = Some(ep);
                        }
                        pos += total;
                    }
                    Ok(last_epoch)
                };
                // Start from the last .index entry when valid so large active segments only scan
                // the final index interval instead of from byte 0 under shard + hints locks.
                let hint_pos = (|| -> Option<u64> {
                    let idx_path = data_path(&segment_path(topic, partition, *base, "index"));
                    let index = Vfd::open(&idx_path, false).ok()?;
                    let size = index.size().ok()?;
                    let last = (size / INDEX_ENTRY as u64).checked_sub(1)? * INDEX_ENTRY as u64;
                    let mut entry = [0u8; INDEX_ENTRY];
                    if index.read_at(&mut entry, last).ok()? != INDEX_ENTRY {
                        return None;
                    }
                    let rel = u32::from_be_bytes(entry[..4].try_into().ok()?) as i64;
                    let pos = u32::from_be_bytes(entry[4..].try_into().ok()?) as u64;
                    if pos == 0 || pos + records::RECORD_BATCH_OVERHEAD as u64 > data_end {
                        return None;
                    }
                    let mut header = [0u8; records::RECORD_BATCH_OVERHEAD];
                    if vfd.read_at(&mut header, pos).ok()? != header.len() {
                        return None;
                    }
                    let span = batch_span(&header, pos, data_end)?;
                    (span.base == *base + rel).then_some(pos)
                })();
                if let Some(pos) = hint_pos {
                    if let Some(ep) = scan_from(pos)? {
                        return Ok(Some(ep));
                    }
                }
                if let Some(ep) = scan_from(0)? {
                    return Ok(Some(ep));
                }
            }
            Ok(None)
        })
    }

    fn last_stable_offset(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        self.last_stable_offset_impl(topic, partition)
    }
}

impl SegmentStore {
    /// Append `batch` for an uncommitted transaction. `reserve` holds the LSO at its base until
    /// `release_pending`; without it, the transaction's earlier reservation here must cover it.
    fn append_pending_impl(
        &mut self,
        topic: TopicId,
        partition: i32,
        batch: RawBatch,
        reserve: bool,
    ) -> StoreResult<(i64, i64)> {
        refuse_another_databases(topic, partition)?;
        let seed = self.leader_epoch(topic, partition)?;
        let (seg_ms, seg_bytes) = roll_bounds_cached(topic);
        Self::with_slot(topic, partition, |st, hints| {
            st.segment_ms = seg_ms;
            st.segment_bytes = seg_bytes;
            let epoch = st.epoch_for_append(seed)?;
            let base_offset = st.next_offset;
            let last_offset = base_offset + batch.last_offset_delta as i64;
            // SAFETY: `with_slot` holds this slot's shard exclusively.
            let ring = unsafe { pending::ring_mut(st.ring_index as usize) };
            // Refused before the append, so no record is left unreserved.
            if reserve && st.pending.len() >= ring.len() {
                return Err(StoreError::Io(format!(
                    "the reservation ring of topic {topic} partition {partition} is full \
                     ({} of {} entries; its size is MaxBackends at startup)",
                    st.pending.len(),
                    ring.len()
                )));
            }
            Self::write_batch(topic, partition, st, hints, batch, epoch, base_offset)?;

            // In the append's critical section, so no reader sees these offsets unreserved.
            if reserve {
                st.pending.reserve(ring, base_offset);
            }
            Ok((base_offset, last_offset))
        })
    }

    /// Release the reservation made at `base`, on both commit and abort: missing it on the abort
    pub fn release_pending(topic: TopicId, partition: i32, base: i64) {
        // Runs in a commit or abort callback, where a panic is a PANIC: no indexing.
        let Some(shard) = SHARDS.get(shard_of(topic, partition)) else {
            pgrx::warning!("kafgres: no lock shard for topic {topic} partition {partition}; reservation not released");
            return;
        };
        let mut slots = shard.exclusive();
        for slot in slots.iter_mut() {
            if slot.topic == topic && slot.partition == partition {
                // SAFETY: the shard is held exclusively.
                let ring = unsafe { pending::ring_mut(slot.ring_index as usize) };
                slot.pending.release(ring, base);
                return;
            }
        }
    }

    /// The Last Stable Offset: the first offset a `read_committed` consumer must not pass.
    fn last_stable_offset_impl(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        // Two mechanisms hold this back and both must be consulted: `pending_*` covers
        let pending = Self::with_slot(topic, partition, |st, _| Ok(st.pending_floor()))?;
        match pmeta::kafka_txn_lso(topic, partition)? {
            Some(kafka) if kafka >= 0 => Ok(pending.min(kafka)),
            _ => Ok(pending),
        }
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    // The name is load-bearing: `#[pg_schema]` makes it a SQL schema and pgrx calls each test
    // as `tests.<fn>()`, so the plain unit tests above are `slot_tests`. It also cannot start
    // with `pg_`, which Postgres reserves: `CREATE EXTENSION kafgres` then fails (42939)
    // and every `#[pg_test]` in the crate fails in the harness.
    use pgrx::prelude::*;
    use super::{append_index_entry, data_path, log_root, Path, SegmentStore, INDEX_ENTRY};

    use crate::storage::RawBatch;
    use kafgres_codec::records::{build_batch, NewRecord};

    fn raw(value: &[u8]) -> RawBatch {
        let bytes = build_batch(&[NewRecord {
            key: None,
            value: Some(value.to_vec()),
            timestamp: 0,
        }]);
        RawBatch {
            bytes: bytes.to_vec(),
            record_count: 1,
            last_offset_delta: 0,
            max_timestamp: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            is_transactional: false,
            is_control: false,
        }
    }

    /// Truncating to at or below the partition's first base removes every segment, so the loop
    /// never reaches the in-place branch that resets the slot; its only caller is the follower worker.
    #[pg_test]
    fn pg_a_full_truncation_leaves_the_partition_writable() {
        crate::ensure_tables_exist();
        let created = crate::meta::create_topic("trunc-regression", 1, &[])
            .expect("topic creation failed");
        let topic = created.topic_id;

        let mut store = crate::storage::open();
        store.append(topic, 0, raw(b"before"), None).expect("first append failed");

        // Everything this node holds is divergent: the cut is at the partition's first base.
        SegmentStore::truncate_log(topic, 0, 0, false).expect("truncation failed");

        let base = store
            .append(topic, 0, raw(b"after"), None)
            .expect("append after a full truncation failed");
        assert_eq!(base, 0, "the refilled partition must restart at the cut");

        let slice = store
            .read(topic, 0, 0, 1 << 20, crate::storage::IsolationLevel::ReadUncommitted)
            .expect("read failed");
        assert!(
            !slice.bytes.is_empty(),
            "the partition read back empty after a full truncation and a re-append. The \
             slot still described the segment the truncation deleted, so the append either \
             wrote past a zero-filled hole that the first scan stops on, or into the \
             unlinked inode this process still held open."
        );
        assert_eq!(
            slice.next_offset, 1,
            "one record was appended after the cut, so the next offset is 1"
        );
    }

    /// A drop empties a slot others may have probed past.
    #[pg_test]
    fn pg_a_slot_is_found_past_the_hole_a_drop_leaves() {
        use super::{forget_position, partition_hash, shard_of, SLOTS_PER_SHARD};
        const TOPIC: u32 = 1_900_000_002;
        let place = |p: i32| (shard_of(TOPIC, p), partition_hash(TOPIC, p) as usize % SLOTS_PER_SHARD);
        let (first, second) = (1..2000)
            .find_map(|b| (0..b).find(|a| place(*a) == place(b)).map(|a| (a, b)))
            .expect("two partitions probing from one slot");
        for p in [first, second] {
            SegmentStore::with_slot(TOPIC, p, |st, _| Ok(st.active_since_ms = 42)).expect("slot");
        }
        forget_position(TOPIC, first);
        let store = crate::storage::open();
        assert!(store.high_watermark_if_tracked(TOPIC, second).expect("lookup").is_some());
        let kept = SegmentStore::with_slot(TOPIC, second, |st, _| Ok(st.active_since_ms));
        forget_position(TOPIC, second);
        assert_eq!(kept.expect("slot"), 42, "a second slot was recovered for it");
    }

    /// A leader's late answer must not cut a log this node now owns.
    #[pg_test]
    fn pg_a_primary_refuses_a_followers_truncation() {
        crate::ensure_tables_exist();
        let topic = crate::meta::create_topic("trunc-promoted", 1, &[])
            .expect("topic creation failed")
            .topic_id;
        let mut store = crate::storage::open();
        store.append(topic, 0, raw(b"kept"), None).expect("append failed");
        // Not a fixed number: a rolled-back test frees its topic id but leaves its log.
        let end = store.high_watermark(topic, 0).expect("log end");
        assert!(store.truncate_to(topic, 0, 0).is_err());
        assert_eq!(store.high_watermark(topic, 0).expect("log end"), end);
    }

    #[pg_test]
    fn pg_an_index_append_overwrites_a_partial_entry() {
        let path = data_path(Path::new("partial-entry.index"));
        std::fs::create_dir_all(log_root()).expect("log root");
        std::fs::write(&path, [1u8, 1, 1, 1, 1, 1, 1, 1, 9, 9, 9]).expect("seed the index");
        append_index_entry(&mut None, &path, &[2u8; INDEX_ENTRY], "index");
        let got = std::fs::read(&path).expect("read back");
        std::fs::remove_file(&path).expect("clean up");
        assert_eq!(got, [[1u8; INDEX_ENTRY], [2u8; INDEX_ENTRY]].concat());
    }

    /// Only a produce v12+ append at the current epoch may begin a transaction.
    #[pg_test]
    fn pg_only_a_verified_append_joins_a_transaction() {
        use crate::handlers::txn::{
            begin_or_continue, forget_held, hold_for_produce, verify_held_produce, ProduceTxn,
        };
        use kafgres_codec::errors::ErrorCode;

        crate::ensure_tables_exist();
        let created = crate::meta::create_topic("txn-register", 1, &[])
            .expect("topic creation failed");
        let topic = created.topic_id;
        let id = Some("pg-register");

        Spi::run(
            "INSERT INTO kafgres_producers (producer_id, producer_epoch, transactional_id)
             VALUES (424242, 1, 'pg-register')",
        )
        .expect("producer insert failed");
        Spi::run(
            "INSERT INTO kafgres_txns
                    (producer_id, producer_epoch, transactional_id, state, started_at)
             VALUES (424242, 1, 'pg-register', 'empty', 1)",
        )
        .expect("txn insert failed");
        let state = || -> String {
            Spi::get_one("SELECT (SELECT state FROM kafgres_txns WHERE producer_id = 424242)")
                .expect("state query failed")
                .expect("txn row missing")
        };
        // As `produce::handle` does: lock the producer, then check it under the locks.
        forget_held();
        let verify_as = |txn_id: Option<&str>, pid: i64, epoch: i16, version: i16| {
            hold_for_produce(txn_id.unwrap_or("pg-register"), pid).expect("hold failed");
            verify_held_produce(txn_id, pid, epoch, topic, 0, version).expect("verify failed")
        };
        let verify = |epoch: i16, version: i16| verify_as(id, 424242, epoch, version);

        for version in [3, 10, 11, 12] {
            assert_eq!(verify(0, version), ProduceTxn::Refused(ErrorCode::InvalidProducerEpoch));
        }
        assert_eq!(verify(2, 12), ProduceTxn::Refused(ErrorCode::InvalidProducerEpoch));
        assert_eq!(
            verify_as(Some("other-id"), 424242, 1, 12),
            ProduceTxn::Refused(ErrorCode::InvalidProducerIdMapping)
        );
        assert_eq!(
            verify_as(id, 434343, 1, 12),
            ProduceTxn::Refused(ErrorCode::InvalidProducerIdMapping)
        );
        assert_eq!(
            verify_as(None, 424242, 1, 12),
            ProduceTxn::Refused(ErrorCode::TransactionalIdAuthorizationFailed)
        );

        assert_eq!(verify(1, 10), ProduceTxn::Refused(ErrorCode::InvalidTxnState));
        assert_eq!(verify(1, 11), ProduceTxn::Refused(ErrorCode::TransactionAbortable));
        let begin = || match verify(1, 12) {
            ProduceTxn::AddsPartition(admitted) => {
                begin_or_continue(admitted, "pg-register").expect("begin failed")
            }
            other => panic!("v12 at the current epoch: {other:?}"),
        };
        assert_eq!(state(), "empty", "verification alone must not begin a transaction");

        begin();
        crate::storage::pmeta::register_txn_partition(424242, topic, 0, 7)
            .expect("register failed");
        assert_eq!(state(), "ongoing", "the v12 append begins the transaction");
        assert_eq!(verify(1, 3), ProduceTxn::Added);
        assert_eq!(verify(0, 3), ProduceTxn::Refused(ErrorCode::InvalidProducerEpoch));

        // A later batch in the same transaction keeps the first batch's offset.
        crate::storage::pmeta::register_txn_partition(424242, topic, 0, 9)
            .expect("second register failed");
        let first: i64 = Spi::get_one(
            "SELECT (SELECT first_offset FROM kafgres_txn_partitions
                      WHERE producer_id = 424242)",
        )
        .expect("first offset query failed")
        .expect("partition row missing");
        assert_eq!(first, 7);

        // A finished transaction's partitions no longer count as added.
        Spi::run("UPDATE kafgres_txns SET state = 'committed' WHERE producer_id = 424242")
            .expect("state update failed");
        assert_eq!(verify(1, 10), ProduceTxn::Refused(ErrorCode::InvalidTxnState));
        begin();
        crate::storage::pmeta::register_txn_partition(424242, topic, 0, 11)
            .expect("third register failed");
        assert_eq!(state(), "ongoing");
        let first: i64 = Spi::get_one(
            "SELECT (SELECT first_offset FROM kafgres_txn_partitions
                      WHERE producer_id = 424242)",
        )
        .expect("first offset query failed")
        .expect("partition row missing");
        assert_eq!(first, 11);
    }
}

#[cfg(test)]
mod slot_tests {
    use super::*;

    /// A seed read before a promotion must never override the epoch that promotion published
    #[test]
    fn a_stale_seed_never_lowers_a_published_epoch() {
        let mut slot = Slot::default();
        assert_eq!(slot.leader_epoch, -1, "a fresh slot has not learned its epoch");

        assert_eq!(slot.epoch_for_append(4).unwrap(), 4);

        slot.leader_epoch = 5;
        assert_eq!(
            slot.epoch_for_append(5).unwrap(),
            5,
            "the appender stamped an epoch the promotion had already replaced"
        );
    }

    /// The slot may be raised before its transaction commits, and that transaction can abort;
    #[test]
    fn an_uncommitted_bump_refuses_the_append() {
        let mut slot = Slot::default();
        slot.leader_epoch = 5;

        match slot.epoch_for_append(4) {
            Err(StoreError::LeaderEpochUnsettled) => {}
            other => panic!(
                "an append during an uncommitted epoch bump was allowed: {other:?}. \
                 Stamping 5 writes records the committed history cannot explain; stamping \
                 4 writes the old epoch at offsets the new one is about to claim."
            ),
        }
        assert_eq!(slot.leader_epoch, 5, "the refusal must not disturb the slot");

        assert_eq!(slot.epoch_for_append(5).unwrap(), 5);
    }

    /// A slot and a ring of `cap` entries standing in for its shared-memory one.
    struct Held {
        slot: Slot,
        ring: Vec<i64>,
    }

    impl Held {
        fn new(next_offset: i64, cap: usize) -> Held {
            Held { slot: Slot { next_offset, ..Slot::default() }, ring: vec![0; cap] }
        }
        fn reserve(&mut self, base: i64) -> bool {
            self.slot.pending.reserve(&mut self.ring, base)
        }
        fn release(&mut self, base: i64) {
            self.slot.pending.release(&mut self.ring, base);
        }
        fn floor(&self) -> i64 {
            self.slot.pending_floor()
        }
    }

    #[test]
    fn a_committed_transaction_stops_holding_the_lso_while_later_ones_are_open() {
        let mut h = Held::new(0, 4);
        assert_eq!(h.floor(), 0);
        for base in 0..2 {
            h.reserve(base);
            h.slot.next_offset = base + 1;
        }
        assert_eq!(h.floor(), 0);
        h.release(0);
        assert_eq!(h.floor(), 1, "T1 committed; only T2 is open");
        h.reserve(2);
        h.slot.next_offset = 3;
        h.release(1);
        assert_eq!(h.floor(), 2, "T3 is open");
        h.release(2);
        assert_eq!(h.floor(), 3);
    }

    #[test]
    fn a_later_commit_does_not_raise_the_lso_past_an_earlier_open_transaction() {
        let mut h = Held::new(10, 4);
        h.reserve(10);
        h.reserve(11);
        h.slot.next_offset = 12;
        h.release(11);
        assert_eq!(h.floor(), 10);
        h.release(10);
        assert_eq!(h.floor(), 12);
    }

    #[test]
    fn many_open_transactions_hold_the_lso_only_at_the_oldest() {
        let n = 64;
        let mut h = Held::new(0, n);
        for base in 0..n as i64 {
            assert!(h.reserve(base));
        }
        h.slot.next_offset = n as i64;
        h.release(0);
        assert_eq!(h.floor(), 1);
        for base in (2..n as i64).rev() {
            h.release(base);
            assert_eq!(h.floor(), 1, "transaction 1 is still open");
        }
        h.release(1);
        assert_eq!(h.floor(), n as i64);
    }

    /// A release with nothing held, e.g. after the partition was dropped and recreated.
    #[test]
    fn a_stray_release_changes_nothing() {
        let mut h = Held::new(5, 4);
        h.release(3);
        assert_eq!(h.floor(), 5);
        h.reserve(5);
        h.slot.next_offset = 6;
        h.release(3);
        assert_eq!(h.floor(), 5);
    }

    #[test]
    fn a_default_slot_holds_nothing() {
        let slot = Slot::default();
        assert_eq!(slot.pending.floor(), None);
        assert_eq!(slot.pending_floor(), 0);
    }

    /// A postmaster crash-restart wipes shared memory. The slot relearns from Postgres, and
    #[test]
    fn a_reset_slot_relearns_the_committed_epoch() {
        let mut slot = Slot::default();
        assert_eq!(slot.epoch_for_append(0).unwrap(), 0, "epoch 0 is real, not 'unknown'");

        slot = Slot::default();
        assert_eq!(slot.epoch_for_append(7).unwrap(), 7);
    }
}
