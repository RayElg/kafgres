//! Table-backed log storage: the only file permitted to run SQL against the log table

use crate::clock::now_millis;
use std::collections::HashMap;
use std::sync::Mutex;

use pgrx::prelude::*;

use kafgres_codec::records::RecordBatch;

use super::{
    pmeta, AbortedTxn, EpochEnd, FetchSlice, IsolationLevel, LogStore, RawBatch,
    RetentionPolicy, StoreError, StoreResult, TopicId, TxnContext,
};

/// Startup engine-mismatch check. `EXISTS`, not `count(*)`: on a mismatch the worker
pub fn log_presence() -> Result<Option<String>, String> {
    let any = Spi::get_one::<bool>("SELECT EXISTS (SELECT 1 FROM kafgres_log)")
        .map(|v| v.unwrap_or(false))
        .map_err(|e| format!("cannot read this engine's log: {e}"))?;
    Ok(any.then(|| "rows in kafgres_log".to_string()))
}

pub const SEGMENT_OFFSETS: i64 = 1_000_000;

fn producer_id_of(view: &kafgres_codec::records::RecordBatch) -> Option<i64> {
    let id = view.producer_id();
    (id >= 0).then_some(id)
}

fn producer_epoch_of(view: &kafgres_codec::records::RecordBatch) -> Option<i16> {
    let e = view.producer_epoch();
    (e >= 0).then_some(e)
}

fn base_seq_of(view: &kafgres_codec::records::RecordBatch) -> Option<i32> {
    let s = view.base_sequence();
    (s >= 0).then_some(s)
}

/// Per-pass cap: the pass runs on the broker's single worker, so its duration freezes every connection.
const MAX_COMPACT_BATCHES: usize = 1_000;

fn segment_offsets() -> i64 {
    crate::segment_offsets()
}

const MAX_SEGMENT_DROPS: i64 = 32;

/// Kafka requires a Fetch to make progress: a first batch larger than the byte cap is
const ALWAYS_RETURN_FIRST_BATCH: bool = true;

#[derive(Debug, Default)]
pub struct TableStore {
    _private: (),
}

impl TableStore {
    pub fn new() -> Self {
        TableStore { _private: () }
    }

    /// Segments entirely below `target`. `max_last_offset`, not `end_offset`: a straddling
    fn doomed(
        &self,
        topic: TopicId,
        partition: i32,
        target: i64,
    ) -> StoreResult<Vec<(i64, String)>> {
        Spi::connect(|client| {
            let rows = client.select(
                "SELECT base_offset, table_name FROM kafgres_log_segments
                  WHERE topic_id = $1::oid AND partition = $2
                    AND max_last_offset < $3
                    AND end_offset <= (SELECT next_offset FROM kafgres_partitions
                                        WHERE topic_id = $1::oid AND partition = $2)
                  ORDER BY base_offset LIMIT $4",
                None,
                &[
                    (topic as i32).into(),
                    partition.into(),
                    target.into(),
                    MAX_SEGMENT_DROPS.into(),
                ],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let (Some(base), Some(name)) = (row.get::<i64>(1)?, row.get::<String>(2)?) {
                    out.push((base, name));
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(spi_err)
    }

    /// Check before locking: the partition row lock is held until the SQL caller's
    fn reclaim(&mut self, topic: TopicId, partition: i32, offset: i64) -> StoreResult<u64> {
        let start = self.read_log_start(topic, partition, false)?;
        if offset <= start && self.doomed(topic, partition, start)?.is_empty() {
            return Ok(0);
        }

        let start = self.read_log_start(topic, partition, true)?;
        // Never move the watermark backwards; an earlier call may have left segments at its budget.
        let target = offset.max(start);
        let doomed = self.doomed(topic, partition, target)?;

        for (base, table) in &doomed {
            // The table name comes from our own catalogue row, never client input.
            Spi::run(&format!("DROP TABLE IF EXISTS {table}")).map_err(spi_err)?;
            Spi::run_with_args(
                "DELETE FROM kafgres_log_segments
                  WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3",
                &[(topic as i32).into(), partition.into(), (*base).into()],
            )
            .map_err(spi_err)?;
        }

        // Advance even with nothing reclaimable: DeleteRecords promises unreadability, not disk shrink.
        Spi::run_with_args(
            "UPDATE kafgres_partitions SET log_start_offset = $3
              WHERE topic_id = $1::oid AND partition = $2",
            &[(topic as i32).into(), partition.into(), target.into()],
        )
        .map_err(spi_err)?;
        pmeta::forget_aborted_below(topic, partition, target)?;
        Ok(doomed.len() as u64)
    }

    fn read_log_start(&self, topic: TopicId, partition: i32, lock: bool) -> StoreResult<i64> {
        let sql = if lock {
            "SELECT (SELECT log_start_offset FROM kafgres_partitions
                      WHERE topic_id = $1::oid AND partition = $2 FOR UPDATE)"
        } else {
            "SELECT (SELECT log_start_offset FROM kafgres_partitions
                      WHERE topic_id = $1::oid AND partition = $2)"
        };
        Spi::get_one_with_args(sql, &[(topic as i32).into(), partition.into()])
            .map_err(spi_err)?
            .ok_or(StoreError::UnknownTopicOrPartition)
    }

    fn retention_cutoff(
        &self,
        topic: TopicId,
        partition: i32,
        policy: &RetentionPolicy,
    ) -> StoreResult<i64> {
        let next: i64 = Spi::get_one_with_args(
            "SELECT (SELECT next_offset FROM kafgres_partitions
                      WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .unwrap_or(0);

        let segments: Vec<(i64, i64, i64, i64)> = Spi::connect(|client| {
            let rows = client.select(
                "SELECT base_offset, max_last_offset, max_append_ts, bytes
                   FROM kafgres_log_segments
                  WHERE topic_id = $1::oid AND partition = $2 AND end_offset <= $3
                  ORDER BY base_offset",
                None,
                &[(topic as i32).into(), partition.into(), next.into()],
            )?;
            let mut out = Vec::new();
            for row in rows {
                out.push((
                    row.get::<i64>(1)?.unwrap_or(0),
                    row.get::<i64>(2)?.unwrap_or(-1),
                    row.get::<i64>(3)?.unwrap_or(0),
                    row.get::<i64>(4)?.unwrap_or(0),
                ));
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(spi_err)?;

        if segments.is_empty() {
            return Ok(0);
        }

        let past = |max_last: i64| max_last + 1;
        let mut cutoff = 0i64;

        if let Some(ms) = policy.retention_ms {
            let horizon = now_millis().saturating_sub(ms);
            for (_, max_last, newest, _) in &segments {
                if *newest <= horizon {
                    cutoff = cutoff.max(past(*max_last));
                } else {
                    break; // Segments are offset-ordered, so the rest are newer.
                }
            }
        }

        if let Some(budget) = policy.retention_bytes {
            let live: i64 = Spi::get_one_with_args(
                "SELECT (SELECT COALESCE(SUM(bytes), 0)::bigint
                           FROM kafgres_log_segments
                          WHERE topic_id = $1::oid AND partition = $2)",
                &[(topic as i32).into(), partition.into()],
            )
            .map_err(spi_err)?
            .unwrap_or(0);

            let mut over = live - budget;
            for (_, max_last, _, bytes) in &segments {
                if over <= 0 {
                    break;
                }
                over -= bytes;
                cutoff = cutoff.max(past(*max_last));
            }
        }

        Ok(cutoff)
    }
}

/// Includes the partitioned parent, which `CREATE TABLE ... PARTITION OF` and `DROP TABLE` contend on.
pub fn lock_for_read() -> Result<(), pgrx::spi::Error> {
    crate::dbtx::lock_tables("kafgres_log, kafgres_log_segments")
}

/// The read_committed ceiling: the oldest open Kafka transaction's start, capped at the HWM.
fn stable_bound(topic: TopicId, partition: i32, high_watermark: i64) -> StoreResult<i64> {
    Ok(pmeta::kafka_txn_lso(topic, partition)?
        .filter(|o| *o >= 0)
        .map_or(high_watermark, |o| o.min(high_watermark)))
}

/// A batch column copied out in SPI's own context. pgrx's `get::<Vec<u8>>` detoasts into the
/// transaction's context, so a long statement would hold every batch it read.
fn bytea_column(row: &pgrx::spi::SpiHeapTupleData<'_>, ordinal: usize) -> Result<Option<Vec<u8>>, spi::Error> {
    let Some(RawBytea(datum)) = row.get::<RawBytea>(ordinal)? else {
        return Ok(None);
    };
    // SAFETY: a non-null bytea from the row; the detoasted copy is in SPI's current context,
    // freed at SPI_finish, and is copied out before then.
    unsafe {
        let plain = pg_sys::pg_detoast_datum_packed(datum.cast_mut_ptr());
        let len = pgrx::varlena::varsize_any_exhdr(plain);
        let data = pgrx::varlena::vardata_any(plain) as *const u8;
        Ok(Some(std::slice::from_raw_parts(data, len).to_vec()))
    }
}

/// A `bytea` datum as SPI holds it, neither detoasted nor copied.
struct RawBytea(pg_sys::Datum);

impl FromDatum for RawBytea {
    unsafe fn from_polymorphic_datum(datum: pg_sys::Datum, is_null: bool, _: pg_sys::Oid) -> Option<Self> {
        (!is_null).then_some(RawBytea(datum))
    }
}

impl IntoDatum for RawBytea {
    fn into_datum(self) -> Option<pg_sys::Datum> {
        Some(self.0)
    }

    fn type_oid() -> pg_sys::Oid {
        pg_sys::BYTEAOID
    }
}

fn spi_err(e: impl std::fmt::Display) -> StoreError {
    StoreError::Io(e.to_string())
}

fn topic_table(topic: TopicId) -> String {
    format!("kafgres_log_t{topic}")
}

fn segment_table(topic: TopicId, partition: i32, seg: i64) -> String {
    format!("kafgres_log_t{topic}_p{partition}_s{seg}")
}

fn segment_index_of(offset: i64, size: i64) -> i64 {
    offset.div_euclid(size)
}

fn segment_index(offset: i64) -> i64 {
    segment_index_of(offset, segment_offsets())
}

// TODO: pre-create segments ahead of the write path from the retention worker.
fn ensure_segment(topic: TopicId, partition: i32, offset: i64) -> StoreResult<()> {
    let size = segment_offsets();
    let seg = segment_index_of(offset, size);
    let lo = seg * size;
    let hi = lo + size;
    let name = segment_table(topic, partition, seg);

    // EXISTS: pgrx's get_one errors on a zero-row result, so scalar queries here must return exactly one row.
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM kafgres_log_segments
          WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3)",
        &[(topic as i32).into(), partition.into(), lo.into()],
    )
    .map_err(spi_err)?
    .unwrap_or(false);
    if exists {
        return Ok(());
    }

    Spi::run(&format!(
        "CREATE TABLE IF NOT EXISTS {name}
           PARTITION OF {parent}
           FOR VALUES FROM ({partition}, {lo}) TO ({partition}, {hi})",
        parent = topic_table(topic)
    ))
    .map_err(spi_err)?;

    Spi::run_with_args(
        "INSERT INTO kafgres_log_segments (topic_id, partition, base_offset, end_offset, table_name)
         VALUES ($1::oid, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        &[
            (topic as i32).into(),
            partition.into(),
            lo.into(),
            hi.into(),
            name.into(),
        ],
    )
    .map_err(spi_err)?;
    Ok(())
}

impl LogStore for TableStore {
    /// Offsets are assigned in commit order: producers serialise on the partition row's `FOR UPDATE`.
    fn append(
        &mut self,
        topic: TopicId,
        partition: i32,
        batch: RawBatch,
        _txn: Option<&TxnContext>,
    ) -> StoreResult<i64> {
        super::fence::check(topic, partition)?;
        // FOR UPDATE inside a scalar subquery so an unknown partition yields one NULL row, not zero.
        let next: i64 = Spi::get_one_with_args(
            "SELECT (SELECT next_offset FROM kafgres_partitions
              WHERE topic_id = $1::oid AND partition = $2
              FOR UPDATE)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .ok_or(StoreError::UnknownTopicOrPartition)?;

        let epoch: i32 = Spi::get_one_with_args(
            "SELECT (SELECT leader_epoch FROM kafgres_partitions
              WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .unwrap_or(0);

        let base_offset = next;
        let last_offset = base_offset + batch.last_offset_delta as i64;

        // Stamp under the row lock: a consumer reads baseOffset from the batch header, not the row.
        let stamped = RecordBatch::validated(kafgres_codec::bytes::Bytes::from(batch.bytes))
            .map_err(|_| StoreError::CorruptBatch)?
            .stamp(base_offset, epoch);
        let stored: Vec<u8> = stamped.into_bytes().to_vec();
        let stored_len = stored.len();

        ensure_segment(topic, partition, base_offset)?;
        if segment_index(last_offset) != segment_index(base_offset) {
            ensure_segment(topic, partition, last_offset)?;
        }

        Spi::run_with_args(
            "INSERT INTO kafgres_log
               (topic_id, partition, base_offset, last_offset, batch, append_ts,
                max_timestamp, record_count, producer_id, producer_epoch, base_seq,
                leader_epoch, is_txn, is_control)
             VALUES ($1::oid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
            &[
                (topic as i32).into(),
                partition.into(),
                base_offset.into(),
                last_offset.into(),
                stored.into(),
                now_millis().into(),
                batch.max_timestamp.into(),
                batch.record_count.into(),
                batch.producer_id.into(),
                (batch.producer_epoch as i32).into(),
                batch.base_sequence.into(),
                epoch.into(),
                batch.is_transactional.into(),
                batch.is_control.into(),
            ],
        )
        .map_err(spi_err)?;

        Spi::run_with_args(
            "UPDATE kafgres_log_segments
                SET max_last_offset = GREATEST(max_last_offset, $4),
                    max_append_ts   = GREATEST(max_append_ts, $5),
                    bytes           = bytes + $6
              WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3",
            &[
                (topic as i32).into(),
                partition.into(),
                (segment_index_of(base_offset, segment_offsets()) * segment_offsets()).into(),
                last_offset.into(),
                now_millis().into(),
                (stored_len as i64).into(),
            ],
        )
        .map_err(spi_err)?;

        Spi::run_with_args(
            "UPDATE kafgres_partitions SET next_offset = $3
              WHERE topic_id = $1::oid AND partition = $2",
            &[
                (topic as i32).into(),
                partition.into(),
                (last_offset + 1).into(),
            ],
        )
        .map_err(spi_err)?;

        Ok(base_offset)
    }

    fn read(
        &self,
        topic: TopicId,
        partition: i32,
        offset: i64,
        max_bytes: usize,
        isolation: IsolationLevel,
    ) -> StoreResult<FetchSlice> {
        super::fence::check(topic, partition)?;
        let high_watermark = self.high_watermark(topic, partition)?;
        let log_start = self.log_start_offset(topic, partition)?;
        let lso = stable_bound(topic, partition, high_watermark)?;
        let ceiling = match isolation {
            IsolationLevel::ReadCommitted => lso,
            IsolationLevel::ReadUncommitted => high_watermark,
        };

        if offset < log_start || offset > high_watermark {
            return Err(StoreError::OffsetOutOfRange);
        }

        let mut bytes: Vec<u8> = Vec::new();
        let mut next_offset = offset;
        let mut aborted: Vec<AbortedTxn> = Vec::new();
        let mut aborted_cut_at = None;

        if offset < ceiling {

            // Start at the batch *containing* `offset`, not the first at or past it: resume
            crate::fresh::rows(
                "SELECT base_offset, last_offset, batch
                   FROM kafgres_log
                  WHERE topic_id = $1::oid AND partition = $2
                    AND base_offset >= COALESCE(
                        (SELECT MAX(base_offset) FROM kafgres_log
                          WHERE topic_id = $1::oid AND partition = $2
                            AND base_offset <= $3 AND last_offset >= $3),
                        $3)
                    AND base_offset < $4
                  ORDER BY base_offset
                  LIMIT 1000",
                &[
                    (topic as i32).into(),
                    partition.into(),
                    offset.into(),
                    ceiling.into(),
                ],
                |rows| {
                    for row in rows {
                        let last: i64 = row.get(2)?.unwrap_or(0);
                        let Some(blob) = row.get::<Vec<u8>>(3)? else {
                            continue;
                        };
                        if !bytes.is_empty() && bytes.len() + blob.len() > max_bytes {
                            break;
                        }
                        bytes.extend_from_slice(&blob);
                        next_offset = last + 1;
                        if bytes.len() >= max_bytes && ALWAYS_RETURN_FIRST_BATCH {
                            break;
                        }
                    }
                    Ok(())
                },
            )
            .map_err(spi_err)?;

            // Aborted txns from the index, not the batches in hand: a txn spanning fetches reads as committed.
            if matches!(isolation, IsolationLevel::ReadCommitted) {
                let first_last = super::first_batch_last_offset(&bytes).unwrap_or(offset).max(offset);
                (aborted, aborted_cut_at) = pmeta::aborted_txns(
                    topic,
                    partition,
                    offset,
                    next_offset.max(offset + 1),
                    first_last,
                )?;
                if let Some(cut) = aborted_cut_at {
                    next_offset = super::truncate_batches_at(&mut bytes, cut).unwrap_or(next_offset);
                }
            }
        }

        Ok(FetchSlice {
            bytes,
            next_offset,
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
        let log_start = self.log_start_offset(topic, partition)?;
        crate::fresh::rows(
            "SELECT batch FROM kafgres_log
              WHERE topic_id = $1::oid AND partition = $2
                AND last_offset >= $4 AND max_timestamp >= $3
              ORDER BY base_offset
              LIMIT 2",
            &[
                (topic as i32).into(),
                partition.into(),
                timestamp.into(),
                log_start.into(),
            ],
            |rows| {
                for row in rows {
                    let Some(blob) = row.get::<Vec<u8>>(1)? else {
                        continue;
                    };
                    if let Some(found) = super::first_at_or_after(
                        kafgres_codec::bytes::Bytes::from(blob),
                        timestamp,
                        log_start,
                    ) {
                        return Ok(Some(found));
                    }
                }
                Ok(None)
            },
        )
        .map_err(spi_err)
    }

    fn max_timestamp_offset(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<(i64, i64)>> {
        // Ties on max_timestamp go to the earlier batch, matching Kafka's own tracking.
        let blob = Spi::connect(|client| {
            let rows = client.select(
                "SELECT batch FROM kafgres_log
                  WHERE topic_id = $1::oid AND partition = $2
                  ORDER BY max_timestamp DESC, base_offset ASC
                  LIMIT 1",
                None,
                &[(topic as i32).into(), partition.into()],
            )?;
            let mut found: Option<Vec<u8>> = None;
            for row in rows {
                found = bytea_column(&row, 1)?;
            }
            Ok::<_, spi::Error>(found)
        })
        .map_err(spi_err)?;

        Ok(blob.and_then(|b| super::offset_of_max_timestamp(kafgres_codec::bytes::Bytes::from(b))))
    }

    fn high_watermark(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        crate::fresh::one::<i64>(
            "SELECT (SELECT next_offset FROM kafgres_partitions
              WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .ok_or(StoreError::UnknownTopicOrPartition)
    }

    /// The start of the oldest open Kafka transaction, else the high watermark.
    fn last_stable_offset(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        stable_bound(topic, partition, self.high_watermark(topic, partition)?)
    }

    fn last_stable_offset_if_tracked(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<i64>> {
        self.last_stable_offset(topic, partition).map(Some)
    }

    fn high_watermark_if_tracked(
        &self,
        topic: TopicId,
        partition: i32,
    ) -> StoreResult<Option<i64>> {
        self.high_watermark(topic, partition).map(Some)
    }

    fn log_start_offset(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        crate::fresh::one::<i64>(
            "SELECT (SELECT log_start_offset FROM kafgres_partitions
              WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .ok_or(StoreError::UnknownTopicOrPartition)
    }

    fn partition_bytes(&self, topic: TopicId, partition: i32) -> StoreResult<i64> {
        Spi::get_one_with_args::<i64>(
            "SELECT (SELECT COALESCE(SUM(bytes), 0)::bigint FROM kafgres_log_segments
                      WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .ok_or(StoreError::UnknownTopicOrPartition)
    }

    fn log_dir(&self) -> String {
        unsafe {
            std::ffi::CStr::from_ptr(pgrx::pg_sys::DataDir)
                .to_string_lossy()
                .into_owned()
        }
    }

    /// `DROP TABLE` on whole segments, never `DELETE` — dead tuples would outrun autovacuum.
    fn truncate_below(&mut self, topic: TopicId, partition: i32, offset: i64) -> StoreResult<()> {
        self.reclaim(topic, partition, offset).map(|_| ())
    }

    /// One bounded pass of a compaction plan, as on the segment engine. A pass is one
    /// transaction; the plan spans passes, which is safe because only compaction rewrites
    /// a batch below the log end on this engine.
    fn compact(&mut self, topic: TopicId, partition: i32) -> StoreResult<u64> {
        // Active region = a whole segment of offset headroom, not one batch: one batch is
        // all a partition written by one idempotent producer ever has.
        let high_watermark = self.high_watermark(topic, partition)?;
        let offset_ceiling = high_watermark - segment_offsets();

        let limits = crate::config::compaction_limits(topic);
        let now = now_millis();
        // Separate bounds, not a min: a short lag must not widen the region.
        let lag_cutoff = now - limits.min_compaction_lag_ms;
        let age_ceiling = now - crate::config::segment_ms(topic);
        // Nothing an open transaction wrote is mapped: it may yet abort.
        let stable_end = self.last_stable_offset(topic, partition)?;

        // Byte arm measured over batches, not the segments table: a small topic's single segment never triggers.
        // A newest batch over `segment.bytes` is the active region alone, as in Kafka.
        let seg_bytes = crate::config::segment_bytes(topic);
        let byte_ceiling: i64 = Spi::get_one_with_args(
            "SELECT (
                SELECT COALESCE(MIN(base_offset) FILTER (WHERE behind <= $3), MAX(base_offset), 0)
                  FROM (
                    SELECT base_offset,
                           SUM(length(batch)) OVER (ORDER BY base_offset DESC) AS behind
                      FROM (SELECT base_offset, batch FROM kafgres_log
                             WHERE topic_id = $1::oid AND partition = $2
                             ORDER BY base_offset DESC
                             LIMIT $4) newest_first
                ) t)",
            &[
                (topic as i32).into(),
                partition.into(),
                seg_bytes.into(),
                (MAX_COMPACT_BATCHES as i64).into(),
            ],
        )
        .map_err(spi_err)?
        .unwrap_or(0);

        let newest: i64 = Spi::get_one_with_args(
            "SELECT (SELECT COALESCE(MAX(base_offset), -1) FROM kafgres_log
                      WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .unwrap_or(-1);
        if newest <= 0 {
            return Ok(0);
        }

        let region = Cleanable {
            topic,
            partition,
            offset_ceiling,
            age_ceiling,
            byte_ceiling,
            lag_cutoff,
            // Never the newest batch: an appender may be about to extend it.
            newest,
        };

        // Out of the map for the pass and back in only on success.
        let key = (topic, partition);
        let mut cleaner = CLEANERS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashMap::new)
            .remove(&key)
            .unwrap_or_default();
        // Forgotten on abort, or a rolled-back rewrite could later let a tombstone go.
        pgrx::register_xact_callback(pgrx::PgXactCallbackEvent::Abort, move || {
            forget_cleaner(key);
        });
        // Likewise a rolled-back savepoint in a committed transaction, as the broker's sweep
        // is. Ids are assigned in order, so an abort at or below the pass's is its own or an
        // enclosing subtransaction.
        let pass_subid = unsafe { pgrx::pg_sys::GetCurrentSubTransactionId() };
        pgrx::register_subxact_callback(pgrx::PgSubXactCallbackEvent::AbortSub, move |aborted, _| {
            if aborted <= pass_subid {
                forget_cleaner(key);
            }
        });

        // A new plan needs a free slot, taken back from an idle plan if need be. Asked only
        // once the partition is dirty enough, so a clean one evicts nothing.
        let may_start = || {
            let mut cleaners = CLEANERS.lock().unwrap_or_else(|e| e.into_inner());
            let cleaners = cleaners.get_or_insert_with(HashMap::new);
            let busy = cleaners.values().filter(|c| c.plan.is_some()).count();
            busy < super::MAX_PLANS || {
                let idle = cleaners
                    .iter()
                    .filter_map(|(k, c)| c.plan.as_ref().map(|p| (*k, p.touched)))
                    .filter(|(_, t)| super::plan_is_idle(*t))
                    .min_by_key(|(_, t)| *t)
                    .map(|(k, _)| k);
                idle.and_then(|k| cleaners.get_mut(&k)).map(|c| c.plan = None).is_some()
            }
        };

        let removed = Self::compact_pass(
            &region,
            &mut cleaner,
            stable_end,
            limits.delete_retention_ms,
            may_start,
        )?;

        CLEANERS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashMap::new)
            .insert(key, cleaner);
        Ok(removed)
    }

    fn enforce_retention(
        &mut self,
        topic: TopicId,
        policy: &RetentionPolicy,
    ) -> StoreResult<u64> {
        if policy.retention_ms.is_none() && policy.retention_bytes.is_none() {
            return Ok(0);
        }

        let partitions: Vec<i32> = Spi::connect(|client| {
            let rows = client.select(
                "SELECT partition FROM kafgres_partitions WHERE topic_id = $1::oid",
                None,
                &[(topic as i32).into()],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let Some(p) = row.get::<i32>(1)? {
                    out.push(p);
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(spi_err)?;

        let mut dropped = 0;
        for partition in partitions {
            let cutoff = self.retention_cutoff(topic, partition, policy)?;
            dropped += self.reclaim(topic, partition, cutoff)?;
        }
        Ok(dropped)
    }

    /// Refused: a SQL caller holds the partition row lock until its own transaction ends, serialising producers.
    fn append_replicated(
        &mut self,
        _topic: TopicId,
        _partition: i32,
        _bytes: &[u8],
        _expected_base: i64,
    ) -> StoreResult<i64> {
        Err(StoreError::NotImplemented(
            "log replication on the table engine (its log is already replicated by Postgres WAL)",
        ))
    }

    fn append_pending(
        &mut self,
        _topic: TopicId,
        _partition: i32,
        _batch: RawBatch,
        _reserve: bool,
    ) -> StoreResult<(i64, i64)> {
        Err(StoreError::NotImplemented(
            "transactional produce on the table engine (set kafgres.storage_engine = 'segment')",
        ))
    }

    fn create_partition(&mut self, topic: TopicId, partition: i32, epoch: i32) -> StoreResult<()> {
        Spi::run(&format!(
            "CREATE TABLE IF NOT EXISTS {child}
               PARTITION OF kafgres_log FOR VALUES IN ({topic})
               PARTITION BY RANGE (partition, base_offset)",
            child = topic_table(topic)
        ))
        .map_err(spi_err)?;

        Spi::run_with_args(
            "INSERT INTO kafgres_partitions (topic_id, partition, leader_epoch)
             VALUES ($1::oid, $2, $3)
             ON CONFLICT (topic_id, partition) DO NOTHING",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)?;

        // Recorded here, not left to the worker-start backfill: a skip-if-recorded
        Spi::run_with_args(
            "INSERT INTO kafgres_leader_epochs
                    (topic_id, partition, leader_epoch, start_offset)
             VALUES ($1::oid, $2, $3, 0)
             ON CONFLICT DO NOTHING",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)?;

        ensure_segment(topic, partition, 0)
    }

    fn drop_partition(&mut self, topic: TopicId, partition: i32) -> StoreResult<()> {
        // Clears txn markers, the abort index, partition registration and leader-epoch
        pmeta::drop_partition(topic, partition)?;
        // Topic ids are reused; a new topic must not inherit this one's plan.
        forget_cleaner((topic, partition));

        let segments: Vec<String> = Spi::connect(|client| {
            let rows = client.select(
                "SELECT table_name FROM kafgres_log_segments
                  WHERE topic_id = $1::oid AND partition = $2",
                None,
                &[(topic as i32).into(), partition.into()],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let Some(n) = row.get::<String>(1)? {
                    out.push(n);
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(spi_err)?;

        for name in segments {
            Spi::run(&format!("DROP TABLE IF EXISTS {name}")).map_err(spi_err)?;
        }
        Spi::run_with_args(
            "DELETE FROM kafgres_log_segments WHERE topic_id = $1::oid AND partition = $2",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?;
        Spi::run_with_args(
            "DELETE FROM kafgres_partitions WHERE topic_id = $1::oid AND partition = $2",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?;

        let remaining: i64 = Spi::get_one_with_args(
            "SELECT count(*) FROM kafgres_partitions WHERE topic_id = $1::oid",
            &[(topic as i32).into()],
        )
        .map_err(spi_err)?
        .unwrap_or(0);
        if remaining == 0 {
            Spi::run(&format!(
                "DROP TABLE IF EXISTS {}",
                topic_table(topic)
            ))
            .map_err(spi_err)?;
        }
        Ok(())
    }

    fn leader_epoch(&self, topic: TopicId, partition: i32) -> StoreResult<i32> {
        Spi::get_one_with_args::<i32>(
            "SELECT (SELECT leader_epoch FROM kafgres_partitions
              WHERE topic_id = $1::oid AND partition = $2)",
            &[(topic as i32).into(), partition.into()],
        )
        .map_err(spi_err)?
        .ok_or(StoreError::UnknownTopicOrPartition)
    }

    /// A promotion must record the new epoch's start offset, or `epoch_end_offset` has no answer.
    fn set_leader_epoch(
        &mut self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<bool> {
        let current = self.leader_epoch(topic, partition)?;
        if epoch <= current {
            return Ok(false);
        }

        Spi::run_with_args(
            "UPDATE kafgres_partitions
                SET leader_epoch = $3, epoch_start_offset = next_offset
              WHERE topic_id = $1::oid AND partition = $2",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)?;

        // Kafka's LeaderEpochFileCache.assign collapse rule: an epoch starting where the previous one did replaces it.
        Spi::run_with_args(
            "WITH here AS (
                 SELECT next_offset AS start FROM kafgres_partitions
                  WHERE topic_id = $1::oid AND partition = $2),
                  collapsed AS (
                 DELETE FROM kafgres_leader_epochs
                  WHERE topic_id = $1::oid AND partition = $2
                    AND start_offset >= (SELECT start FROM here)
                    AND leader_epoch < $3)
             INSERT INTO kafgres_leader_epochs
                    (topic_id, partition, leader_epoch, start_offset)
             SELECT $1::oid, $2, $3, start FROM here
             ON CONFLICT (topic_id, partition, leader_epoch)
             DO UPDATE SET start_offset = EXCLUDED.start_offset",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)?;

        Ok(true)
    }

    fn epoch_start_offset(
        &self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<Option<i64>> {
        // From durable history, never the log: retention drops log rows and the answer would creep forward.
        Spi::get_one_with_args::<i64>(
            "SELECT (SELECT start_offset FROM kafgres_leader_epochs
                      WHERE topic_id = $1::oid AND partition = $2 AND leader_epoch = $3)",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)
    }

    fn epoch_end_offset(
        &self,
        topic: TopicId,
        partition: i32,
        epoch: i32,
    ) -> StoreResult<EpochEnd> {
        let current = self.leader_epoch(topic, partition)?;

        if epoch == current {
            return Ok(EpochEnd {
                leader_epoch: current,
                end_offset: self.high_watermark(topic, partition)?,
            });
        }

        // An epoch above ours: the client read from a diverged leader; `-1/-1` sends it to offset reset.
        if epoch > current {
            return Ok(EpochEnd {
                leader_epoch: -1,
                end_offset: -1,
            });
        }

        let matched: Option<i32> = Spi::get_one_with_args(
            "SELECT (SELECT max(leader_epoch) FROM kafgres_leader_epochs
                      WHERE topic_id = $1::oid AND partition = $2 AND leader_epoch <= $3)",
            &[(topic as i32).into(), partition.into(), epoch.into()],
        )
        .map_err(spi_err)?;

        let matched = match matched {
            Some(e) => e,
            None => {
                let next_start: Option<i64> = Spi::get_one_with_args(
                    "SELECT (SELECT min(start_offset) FROM kafgres_leader_epochs
                              WHERE topic_id = $1::oid AND partition = $2 AND leader_epoch > $3)",
                    &[(topic as i32).into(), partition.into(), epoch.into()],
                )
                .map_err(spi_err)?;
                return match next_start {
                    Some(s) => Ok(EpochEnd {
                        leader_epoch: epoch,
                        end_offset: s,
                    }),
                    None => Ok(EpochEnd {
                        leader_epoch: -1,
                        end_offset: self.log_start_offset(topic, partition)?,
                    }),
                };
            }
        };

        // An epoch ends where the next one begins — correct even where the collapse rule left no entry.
        let end: Option<i64> = Spi::get_one_with_args(
            "SELECT (SELECT start_offset FROM kafgres_leader_epochs
                      WHERE topic_id = $1::oid AND partition = $2 AND leader_epoch > $3
                      ORDER BY leader_epoch LIMIT 1)",
            &[(topic as i32).into(), partition.into(), matched.into()],
        )
        .map_err(spi_err)?;

        Ok(EpochEnd {
            leader_epoch: matched,
            end_offset: match end {
                Some(o) => o,
                None => self.high_watermark(topic, partition)?,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segments_are_indexed_by_offset_range() {
        // `segment_index` reads a GUC, which pgrx refuses off the main thread — test the two-arg form.
        assert_eq!(segment_index_of(0, SEGMENT_OFFSETS), 0);
        assert_eq!(segment_index_of(SEGMENT_OFFSETS - 1, SEGMENT_OFFSETS), 0);
        assert_eq!(segment_index_of(SEGMENT_OFFSETS, SEGMENT_OFFSETS), 1);
        assert_eq!(segment_index_of(SEGMENT_OFFSETS * 3 + 7, SEGMENT_OFFSETS), 3);
        assert_eq!(segment_index_of(0, 10), 0);
        assert_eq!(segment_index_of(9, 10), 0);
        assert_eq!(segment_index_of(10, 10), 1);
    }

    #[test]
    fn segment_names_are_unique_per_topic_partition_and_range() {
        assert_eq!(segment_table(42, 0, 0), "kafgres_log_t42_p0_s0");
        assert_ne!(segment_table(42, 0, 0), segment_table(42, 1, 0));
        assert_ne!(segment_table(42, 0, 0), segment_table(43, 0, 0));
        assert_ne!(segment_table(42, 0, 0), segment_table(42, 0, 1));
    }
}

/// Batches read per query in a compaction pass; a batch can be a megabyte.
const COMPACT_PAGE: i64 = 32;
/// Keys one offset map holds, about 50 MiB.
const MAX_COMPACT_KEYS: usize = 1 << 20;

/// Batches outside the active region and past the compaction lag.
const CLEANABLE: &str = "topic_id = $1::oid AND partition = $2
    AND (base_offset < $3 OR append_ts <= $4 OR base_offset < $5)
    AND append_ts <= $6 AND base_offset < $7";

struct Cleanable {
    topic: TopicId,
    partition: i32,
    offset_ceiling: i64,
    age_ceiling: i64,
    byte_ceiling: i64,
    lag_cutoff: i64,
    newest: i64,
}

impl Cleanable {
    fn args(&self) -> Vec<pgrx::datum::DatumWithOid<'static>> {
        vec![
            (self.topic as i32).into(),
            self.partition.into(),
            self.offset_ceiling.into(),
            self.age_ceiling.into(),
            self.byte_ceiling.into(),
            self.lag_cutoff.into(),
            self.newest.into(),
        ]
    }

    /// Cleanable `(base_offset, batch, append_ts)` in offset order, narrowed by `extra`
    /// over `$8` and `$9`.
    fn page(&self, extra: &str, a: i64, b: i64) -> StoreResult<Vec<(i64, Vec<u8>, i64)>> {
        let sql = format!(
            "SELECT base_offset, batch, append_ts FROM kafgres_log
              WHERE {CLEANABLE} {extra}
              ORDER BY base_offset LIMIT $10"
        );
        let mut args = self.args();
        args.extend([a.into(), b.into(), COMPACT_PAGE.into()]);
        Spi::connect(|client| {
            let rows = client.select(&sql, None, &args)?;
            let mut out = Vec::new();
            for row in rows {
                if let (Some(base), Some(blob), Some(ts)) =
                    (row.get::<i64>(1)?, bytea_column(&row, 2)?, row.get::<i64>(3)?)
                {
                    out.push((base, blob, ts));
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(spi_err)
    }
}

/// A compaction plan in progress on one partition.
struct TablePlan {
    map: kafgres_codec::compaction::OffsetMap,
    dirty_from: i64,
    /// Last base offset mapped; `None` once mapping is done.
    mapping_after: Option<i64>,
    /// Last base offset rewritten.
    rewrite_after: i64,
    /// Bytes behind the rewrite, for the next plan's dirty-ratio gate.
    clean_bytes: i64,
    /// The sweep rotation a pass last advanced it in.
    touched: u64,
}

#[derive(Default)]
struct Cleaner {
    plan: Option<TablePlan>,
    /// Start of the dirty section. Process-local: a fresh process starts at 0.
    dirty_from: i64,
    clean_bytes: i64,
}

static CLEANERS: Mutex<Option<HashMap<(TopicId, i32), Cleaner>>> = Mutex::new(None);

/// Drop a partition's compaction state and clean-time history.
fn forget_cleaner(key: (TopicId, i32)) {
    if let Some(c) = CLEANERS.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        c.remove(&key);
    }
    super::forget_cleaned(key.0, key.1);
}

fn decode(blob: &[u8]) -> StoreResult<RecordBatch> {
    RecordBatch::new(kafgres_codec::bytes::Bytes::copy_from_slice(blob)).map_err(decode_err)
}

fn decode_err(e: kafgres_codec::records::BatchError) -> StoreError {
    StoreError::Io(format!("compaction decode: {e:?}"))
}

fn corrupt_row(base: i64, e: kafgres_codec::records::BatchError) -> StoreError {
    StoreError::Io(format!("compaction: batch at offset {base}: {e}"))
}

impl TableStore {
    fn compact_pass(
        region: &Cleanable,
        cleaner: &mut Cleaner,
        stable_end: i64,
        delete_retention_ms: i64,
        may_start: impl FnOnce() -> bool,
    ) -> StoreResult<u64> {
        use kafgres_codec::compaction::{rebuild_batch, OffsetMap};

        let mut plan = match cleaner.plan.take() {
            Some(p) => p,
            None => {
                // Kafka's default `min.cleanable.dirty.ratio` of 0.5, fixed.
                let mut args = region.args();
                args.push(cleaner.dirty_from.into());
                let dirty: i64 = Spi::get_one_with_args(
                    &format!(
                        "SELECT COALESCE(SUM(octet_length(batch)), 0)::bigint FROM kafgres_log
                          WHERE {CLEANABLE} AND base_offset >= $8"
                    ),
                    &args,
                )
                .map_err(spi_err)?
                .unwrap_or(0);
                if dirty == 0
                    || dirty < cleaner.clean_bytes
                    || !super::compaction_budget_left()
                    || !may_start()
                {
                    return Ok(0);
                }
                TablePlan {
                    map: OffsetMap::default(),
                    dirty_from: cleaner.dirty_from,
                    mapping_after: Some(i64::MIN),
                    rewrite_after: i64::MIN,
                    clean_bytes: 0,
                    touched: super::rotation(),
                }
            }
        };

        let judge = super::Judge::new(
            region.topic,
            region.partition,
            plan.dirty_from,
            delete_retention_ms,
        )?;
        let mut budget = super::compaction_budget();
        let mut removed = 0u64;

        while let Some(after) = plan.mapping_after {
            if budget <= 0 {
                break;
            }
            let page =
                region.page("AND base_offset > $8 AND last_offset >= $9", after, plan.dirty_from)?;
            if page.is_empty() {
                plan.mapping_after = None;
                break;
            }
            for (base, blob, _) in &page {
                budget -= blob.len() as i64;
                let view = decode(blob)?;
                if view.last_offset() >= stable_end {
                    plan.mapping_after = None;
                    break;
                }
                if !judge.committed(&view)? {
                    plan.map.end = plan.map.end.max(view.last_offset());
                } else if !super::map_batch(
                    &mut plan.map,
                    &view,
                    MAX_COMPACT_KEYS,
                    region.topic,
                    region.partition,
                )
                .map_err(|e| corrupt_row(*base, e))?
                {
                    plan.mapping_after = None;
                    break;
                }
                plan.mapping_after = Some(*base);
            }
        }

        if plan.mapping_after.is_none() {
            let mut finished = false;
            while budget > 0 {
                let page = region.page(
                    "AND base_offset > $8 AND base_offset <= $9",
                    plan.rewrite_after,
                    plan.map.end,
                )?;
                if page.is_empty() {
                    finished = true;
                    break;
                }
                for (base, blob, append_ts) in &page {
                    budget -= blob.len() as i64;
                    let view = decode(blob)?;
                    // Past the last offset: a rewritten batch starts at its first survivor.
                    plan.rewrite_after = view.last_offset();
                    // An aborted batch goes whole, as Kafka's cleaner drops aborted data.
                    let kept = if judge.committed(&view)? {
                        let goes = |o: i64| judge.tombstone_goes(o);
                        super::clean_or_keep(&view, &plan.map, &goes, region.topic, region.partition)
                            .map_err(|e| corrupt_row(*base, e))?
                    } else {
                        Some(Vec::new())
                    };
                    let Some(kept) = kept else {
                        plan.clean_bytes += blob.len() as i64;
                        continue;
                    };
                    removed +=
                        (view.record_count().max(0) as u64).saturating_sub(kept.len() as u64);
                    let rebuilt = rebuild_batch(&view, &kept);
                    plan.clean_bytes += rebuilt.as_ref().map_or(0, |b| b.len() as i64);
                    replace_batch(region.topic, region.partition, *base, &view, rebuilt, *append_ts)?;
                }
            }
            if finished {
                if plan.map.end >= 0 {
                    cleaner.dirty_from = plan.map.end + 1;
                    super::record_cleaned(region.topic, region.partition, plan.map.end, now_millis());
                }
                cleaner.clean_bytes = plan.clean_bytes;
                super::spend_compaction_budget(budget);
                return Ok(removed);
            }
        }

        super::spend_compaction_budget(budget);
        plan.touched = super::rotation();
        cleaner.plan = Some(plan);
        Ok(removed)
    }
}

/// Replace the batch at `base` with its rewrite, or drop it. DELETE then INSERT: the new
/// base offset is the partition key. `append_ts` is kept as the records' age.
fn replace_batch(
    topic: TopicId,
    partition: i32,
    base: i64,
    old: &RecordBatch,
    rebuilt: Option<kafgres_codec::bytes::Bytes>,
    append_ts: i64,
) -> StoreResult<()> {
    Spi::run_with_args(
        "DELETE FROM kafgres_log
          WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3",
        &[(topic as i32).into(), partition.into(), base.into()],
    )
    .map_err(spi_err)?;

    let segment_base = segment_index_of(base, segment_offsets()) * segment_offsets();
    Spi::run_with_args(
        "UPDATE kafgres_log_segments SET bytes = GREATEST(bytes - $4, 0)
          WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3",
        &[
            (topic as i32).into(),
            partition.into(),
            segment_base.into(),
            (old.as_bytes().len() as i64).into(),
        ],
    )
    .map_err(spi_err)?;

    let Some(rebuilt) = rebuilt else {
        return Ok(());
    };
    let view = RecordBatch::new(rebuilt.clone())
        .map_err(|e| StoreError::Io(format!("compaction rebuild: {e}")))?;
    let new_base = view.base_offset();
    let last = new_base + view.last_offset_delta() as i64;
    // The first survivor can fall in an offset range no append ever created.
    ensure_segment(topic, partition, new_base)?;
    Spi::run_with_args(
        "INSERT INTO kafgres_log (topic_id, partition, base_offset, last_offset,
                                  batch, append_ts, max_timestamp, record_count,
                                  leader_epoch, producer_id, producer_epoch,
                                  base_seq, is_txn)
         VALUES ($1::oid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        &[
            (topic as i32).into(),
            partition.into(),
            new_base.into(),
            last.into(),
            rebuilt.to_vec().into(),
            append_ts.into(),
            view.max_timestamp().into(),
            (view.record_count()).into(),
            view.partition_leader_epoch().into(),
            producer_id_of(&view).into(),
            producer_epoch_of(&view).into(),
            base_seq_of(&view).into(),
            view.is_transactional().into(),
        ],
    )
    .map_err(spi_err)?;

    let new_segment = segment_index_of(new_base, segment_offsets()) * segment_offsets();
    Spi::run_with_args(
        "UPDATE kafgres_log_segments
            SET bytes = bytes + $4,
                max_last_offset = GREATEST(max_last_offset, $5),
                max_append_ts = GREATEST(max_append_ts, $6)
          WHERE topic_id = $1::oid AND partition = $2 AND base_offset = $3",
        &[
            (topic as i32).into(),
            partition.into(),
            new_segment.into(),
            (rebuilt.len() as i64).into(),
            last.into(),
            append_ts.into(),
        ],
    )
    .map_err(spi_err)?;
    Ok(())
}
