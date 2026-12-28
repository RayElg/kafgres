//! CDC mappings: table → topic, defined in SQL. Enrichment subqueries run at render time

use pgrx::prelude::*;
use std::collections::HashMap;

/// One slot for every mapping: N slots would pin WAL for the slowest and decode changes N times.
pub const SLOT: &str = "kafgres_cdc";

const SLOT_CREATE_LOCK_KEY: i64 = 0x7047_4B41_0000_0002u64 as i64;
/// Held for a whole drain: two drains peek the same changes and fight over the slot advance.
const DRAIN_LOCK_KEY: i64 = 0x7047_4B41_0000_0003u64 as i64;

/// Net of batch framing and varints, so a record at the limit still forms a within-limit batch.
const MAX_RECORD_BYTES: usize =
    kafgres_codec::framing::DEFAULT_MAX_REQUEST_BYTES - kafgres_codec::records::RECORD_BATCH_OVERHEAD - 64;

/// The per-record cap does not bound a drain: every record renders before any single one looks large.
const MAX_DRAIN_BYTES: usize = 256 * 1024 * 1024;

pub const TRANSACTION_SOURCE: &str = "kafgres.transaction";

fn valid_source(source: &str) -> bool {
    !source.is_empty()
        && source.len() <= 128
        && source
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        && !source.starts_with('.')
        && !source.ends_with('.')
        && source.matches('.').count() <= 1
}

#[pg_extern]
#[search_path(pg_catalog, @extschema@, pg_temp)]
fn kafgres_add_mapping(
    mapping_name: &str,
    source_table: &str,
    topic: &str,
    value_expr: &str,
    key_expr: Option<&str>,
    filter_expr: Option<&str>,
) -> bool {
    if !valid_source(source_table) {
        error!("kafgres: {source_table:?} is not a plain schema-qualified table name");
    }
    // Checked with reads that assign no xid, so the slot can still be created below.
    let topic_exists = read_one::<i32>(
        "SELECT (SELECT topic_id::int FROM kafgres_topics WHERE name = $1)",
        &[topic.into()],
    )
    .unwrap_or_else(|e| error!("kafgres: {e}"))
    .is_some();
    if !topic_exists {
        error!("kafgres: no such topic {topic:?}; create it before mapping to it");
    }

    let caller_oid = unsafe { pg_sys::GetUserId() };
    let caller_is_super = unsafe { pg_sys::superuser() };
    let owner = {
        let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
        if caller_is_super {
            // A superuser edits another role's mapping without taking it over, which would
            // make it render as a superuser. One whose owner is unset or dropped is adopted.
            existing_owner(mapping_name).unwrap_or(caller_oid)
        } else {
            refuse_unless_owner(mapping_name, caller_oid);
            caller_oid
        }
    };

    // Checked as the role it will render as.
    {
        if let Err(e) = refuse_row_security(owner, source_table) {
            error!("kafgres: {e}");
        }
        let _as_owner = (owner != caller_oid).then(|| AsRole::enter(owner));
        render_check(source_table, value_expr, key_expr, filter_expr);
        // The CDC worker renders on the server and checks "localhost" in `render_phase`, so
        // check with the same host here rather than the defining client's address.
        let role = current_role_name().unwrap_or_else(|e| error!("kafgres: {e}"));
        crate::acl::sql_require(crate::acl::Operation::Write, &role, "localhost", topic);
    }

    // Created here, before this transaction writes, unless that would wait on a long
    // transaction. Otherwise the worker creates it once the mapping commits; not an error,
    // but changes before the slot is ready are not captured.
    if !slot_exists() {
        let late = slot_preconditions().err().or_else(|| {
            if !running_transactions_finish(std::time::Duration::from_secs(1)) {
                Some("a running transaction would hold the slot's creation".to_string())
            } else {
                create_slot().err()
            }
        });
        if let Some(why) = late {
            warning!(
                "kafgres: {why}; the mapping is saved, but changes before its slot is ready are \
                 not captured (kafgres_slot_ready() waits for it)"
            );
        }
    }

    // Write under the bootstrap superuser so callers only need EXECUTE on this function
    // (not direct DML on kafgres_cdc_mappings), while recording `owner`. The owner is matched
    // again on the row itself: another session may have created the mapping since the check.
    let saved = {
        let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
        rows_changed(
            "INSERT INTO kafgres_cdc_mappings AS m
                    (mapping_name, source_table, topic, key_expr, value_expr, filter_expr, owner)
             VALUES ($1, $2, $3, $4, $5, $6, $7::regrole)
             ON CONFLICT (mapping_name) DO UPDATE SET
                source_table = EXCLUDED.source_table,
                topic = EXCLUDED.topic,
                key_expr = EXCLUDED.key_expr,
                value_expr = EXCLUDED.value_expr,
                filter_expr = EXCLUDED.filter_expr,
                owner = EXCLUDED.owner,
                -- A new definition renders whatever the slot replays, not only what follows it.
                delivered_lsn = NULL,
                delivered_seq = NULL
              WHERE m.owner = $7
                 OR ($8 AND NOT EXISTS (SELECT 1 FROM pg_roles r WHERE r.oid = m.owner))
             RETURNING 1",
            &[
                mapping_name.into(),
                source_table.into(),
                topic.into(),
                key_expr.into(),
                value_expr.into(),
                filter_expr.into(),
                owner.into(),
                caller_is_super.into(),
            ],
        )
    };
    if saved == 0 {
        refuse_changed_owner(mapping_name);
    }
    true
}

/// Runs a statement ending in `RETURNING` and counts the rows it wrote.
fn rows_changed(sql: &str, args: &[pgrx::datum::DatumWithOid<'_>]) -> usize {
    Spi::connect_mut(|client| client.update(sql, None, args).map(|rows| rows.len()))
        .unwrap_or_else(|e| error!("kafgres: {e}"))
}

fn refuse_changed_owner(mapping_name: &str) -> ! {
    pgrx::ereport!(
        pgrx::PgLogLevel::ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE,
        format!(
            "kafgres: another session created, removed or reassigned mapping {mapping_name:?} \
             meanwhile; nothing was changed"
        )
    );
    unreachable!()
}

/// The mapping's owner, if it has one whose role still exists.
fn existing_owner(mapping_name: &str) -> Option<pg_sys::Oid> {
    read_one::<pg_sys::Oid>(
        "SELECT (SELECT r.oid FROM kafgres_cdc_mappings m JOIN pg_roles r ON r.oid = m.owner
                  WHERE m.mapping_name = $1)",
        &[mapping_name.into()],
    )
    .unwrap_or_else(|e| error!("kafgres: {e}"))
}

#[pg_extern]
#[search_path(pg_catalog, @extschema@, pg_temp)]
fn kafgres_remove_mapping(mapping_name: &str) -> bool {
    let caller_oid = unsafe { pg_sys::GetUserId() };
    let caller_is_super = unsafe { pg_sys::superuser() };
    let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
    if !caller_is_super {
        refuse_unless_owner(mapping_name, caller_oid);
    }
    // The owner again: another role may have created the mapping since the check.
    Spi::run_with_args(
        "DELETE FROM kafgres_cdc_mappings WHERE mapping_name = $1 AND ($2 OR owner = $3)",
        &[mapping_name.into(), caller_is_super.into(), caller_oid.into()],
    )
    .unwrap_or_else(|e| error!("kafgres: {e}"));
    true
}

/// For a non-superuser: an existing mapping must be the caller's. One with no owner (made
/// before owners were recorded) is left to a superuser, who knows whose it was.
fn refuse_unless_owner(mapping_name: &str, caller_oid: pg_sys::Oid) {
    let existing: Option<(pg_sys::Oid, String)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT COALESCE(owner::oid, 0::oid), COALESCE(owner::text, '')
               FROM kafgres_cdc_mappings WHERE mapping_name = $1",
            Some(1),
            &[mapping_name.into()],
        )?;
        for r in rows {
            let oid = r.get::<pg_sys::Oid>(1)?.unwrap_or(pg_sys::InvalidOid);
            let name = utf8(r.get::<Utf8Text>(2)?).unwrap_or_default();
            return Ok::<_, pgrx::spi::Error>(Some((oid, name)));
        }
        Ok(None)
    })
    .unwrap_or_else(|e| error!("kafgres: {e}"));
    let denied = match existing {
        None => return,
        Some((oid, _)) if oid == caller_oid => return,
        Some((oid, _)) if oid == pg_sys::InvalidOid => {
            format!("kafgres: permission denied: mapping {mapping_name:?} has no owner")
        }
        Some((_, owner)) => {
            format!("kafgres: permission denied: mapping {mapping_name:?} is owned by {owner:?}")
        }
    };
    pgrx::ereport!(
        pgrx::PgLogLevel::ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
        denied
    );
}

fn mapping_query(
    source: &str,
    value_expr: &str,
    key_expr: Option<&str>,
    filter_expr: Option<&str>,
    op: &str,
    predicate: &str,
) -> String {
    let key = key_expr.unwrap_or("NULL");
    let filter = filter_expr.unwrap_or("true");
    if source == TRANSACTION_SOURCE {
        return format!(
            "SELECT ({key})::text AS k, ({value_expr})::text AS v
               FROM (SELECT 1) AS _one,
                    LATERAL (SELECT 'T'::text) AS o(op),
                    LATERAL (SELECT '0/0'::pg_lsn) AS l(lsn),
                    LATERAL (SELECT NULL::bigint) AS x(xid),
                    LATERAL (SELECT NULL::timestamptz) AS c(commit_ts),
                    LATERAL (SELECT NULL::bigint) AS ec(event_count),
                    LATERAL (SELECT NULL::jsonb) AS dc(data_collections)
              WHERE ({filter}) AND ({predicate})"
        );
    }

    // An unqualified source is in `public`, and case is kept, as when changes are matched to it.
    let source = qualified(source);
    // Placeholders; the names must be in scope so the check matches what the renderer provides.
    format!(
        "SELECT ({key})::text AS k, ({value_expr})::text AS v
           FROM {source} AS new
           LEFT JOIN LATERAL (SELECT new.*) AS old ON true,
                LATERAL (SELECT '{op}'::text) AS o(op),
                LATERAL (SELECT '{{}}'::text[]) AS tu(toast_unchanged),
                LATERAL (SELECT '0/0'::pg_lsn) AS l(lsn),
                LATERAL (SELECT NULL::bigint) AS x(xid),
                LATERAL (SELECT NULL::timestamptz) AS c(commit_ts),
                LATERAL (SELECT NULL::bigint) AS ec(event_count),
                LATERAL (SELECT NULL::jsonb) AS dc(data_collections)
          WHERE ({filter}) AND ({predicate})"
    )
}

fn render_check(source: &str, value_expr: &str, key_expr: Option<&str>, filter_expr: Option<&str>) {
    let sql = mapping_query(source, value_expr, key_expr, filter_expr, "I", "false");
    with_worker_search_path(|| {
        Spi::connect(|client| client.select(&sql, Some(1), &[]).map(|_| ()))
            .map_err(|e| e.to_string())
    })
    .unwrap_or_else(|e| error!("kafgres: {e}"));
}

/// The `search_path` a background worker starts with: the bootstrap superuser's in this
/// database. Not this session's default, which may come from its own role or connection.
fn worker_search_path() -> Result<String, String> {
    // `pg_file_settings` is for superusers.
    let _ctx = crate::acl::AsBootstrapSuperuser::enter();
    read_one::<String>(
        "SELECT COALESCE(
             (SELECT substr(c, length('search_path=') + 1)
                FROM pg_catalog.pg_db_role_setting s, pg_catalog.unnest(s.setconfig) c
               WHERE c LIKE 'search\\_path=%'
                 AND s.setrole IN (0, $1::oid)
                 AND s.setdatabase IN (0, (SELECT oid FROM pg_catalog.pg_database
                                            WHERE datname = pg_catalog.current_database()))
               ORDER BY s.setrole <> 0 DESC, s.setdatabase <> 0 DESC LIMIT 1),
             (SELECT setting FROM pg_catalog.pg_file_settings
               WHERE name = 'search_path' AND error IS NULL ORDER BY seqno DESC LIMIT 1),
             (SELECT boot_val FROM pg_catalog.pg_settings WHERE name = 'search_path'))",
        &[pg_sys::Oid::from(pg_sys::BOOTSTRAP_SUPERUSERID).into()],
    )
    .map(Option::unwrap_or_default)
}

/// Runs `f` under the CDC worker's `search_path` rather than the calling function's pinned
/// one, so unqualified names in a mapping resolve as they will there. Only for SQL that runs
/// as the role that wrote it.
fn with_worker_search_path<T>(f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    let worker = worker_search_path()?;
    settings_contained(|| {
        read_one::<String>(
            "SELECT pg_catalog.set_config('search_path', $1, true)",
            &[worker.as_str().into()],
        )?;
        f()
    })
}

/// Runs `f`, then undoes every setting changed in it. For SQL a mapping's owner wrote: its
/// `set_config('search_path', ..., false)` would otherwise stay for the superuser statements
/// that follow in this session, and resolve their names to the owner's objects.
fn settings_contained<T>(f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    // SAFETY: in a transaction. An ERROR in `f` skips the second call, and the abort of the
    // enclosing (sub)transaction then undoes the nested level with its own.
    let level = unsafe { pg_sys::NewGUCNestLevel() };
    let out = f();
    unsafe { pg_sys::AtEOXact_GUC(false, level) };
    out
}

/// Renders as the mapping's owner, as the worker does: the expressions are the owner's code, and
/// run as the caller they would have a superuser's rights. The predicate is the caller's code,
/// so only the owner or a superuser may supply one.
#[pg_extern]
#[search_path(pg_catalog, @extschema@, pg_temp)]
fn kafgres_preview_mapping(
    mapping_name: &str,
    predicate: &str,
) -> TableIterator<'static, (name!(key, Option<Utf8Text>), name!(value, Option<Utf8Text>))> {
    let caller_oid = unsafe { pg_sys::GetUserId() };
    let caller_is_super = unsafe { pg_sys::superuser() };
    let m = {
        let _ctx = crate::acl::AsBootstrapSuperuser::enter();
        if !caller_is_super {
            refuse_unless_owner(mapping_name, caller_oid);
        }
        load_mapping(mapping_name)
            .unwrap_or_else(|e| error!("kafgres: {e}"))
            .unwrap_or_else(|| error!("kafgres: no mapping named {mapping_name:?}"))
    };
    let (owner_oid, _, _) = owner_role(&m).unwrap_or_else(|e| error!("kafgres: {e}"));
    if let Err(e) = refuse_row_security(owner_oid, &m.source) {
        error!("kafgres: {e}");
    }

    let sql = mapping_query(
        &m.source,
        &m.value_expr,
        m.key_expr.as_deref(),
        m.filter_expr.as_deref(),
        "I",
        predicate,
    );
    let out: Vec<(Option<Utf8Text>, Option<Utf8Text>)> = with_worker_search_path(|| {
        let _as_owner = AsRole::enter(owner_oid);
        Spi::connect(|client| {
            let rows = client.select(&sql, None, &[])?;
            let mut out = Vec::new();
            for r in rows {
                out.push((r.get::<Utf8Text>(1)?, r.get::<Utf8Text>(2)?));
            }
            Ok::<_, pgrx::spi::Error>(out)
        })
        .map_err(|e| e.to_string())
    })
    .unwrap_or_else(|e| error!("kafgres: rendering {mapping_name:?}: {e}"));

    TableIterator::new(out)
}

fn render_query(
    columns: &[(String, String)],
    value_expr: &str,
    key_expr: Option<&str>,
    filter_expr: Option<&str>,
) -> String {
    let key = key_expr.unwrap_or("NULL");
    let filter = filter_expr.unwrap_or("true");

    // Project through the shape the change was captured under, not the table's current rowtype.
    let project = |src: &str| -> String {
        if columns.is_empty() {
            return "SELECT NULL::text AS __kafgres_no_columns".to_string();
        }
        let cols: Vec<String> = columns
            .iter()
            .map(|(name, ty)| format!("({src}->>{})::{ty} AS {}", sql_literal(name), quote_ident(name)))
            .collect();
        format!("SELECT {}", cols.join(", "))
    };

    format!(
        "SELECT ({key})::text AS k, ({value_expr})::text AS v
           FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS b(e, ord),
                -- `new` falls back to the before-image on DELETE, so the obvious mapping
                -- (`key_expr => new.id::text`) does not render a NULL key for every delete
                -- and send tombstones to partition 0. `op` distinguishes them.
                LATERAL (SELECT CASE WHEN b.e->'ch'->>'op' = 'D'
                                     THEN b.e->'ch'->'old' ELSE b.e->'ch'->'new' END) AS nj(j),
                LATERAL ({new_projection}) AS new,
                LATERAL (SELECT coalesce(nullif(b.e->'ch'->'old', 'null'::jsonb),
                                         '{{}}'::jsonb)) AS oj(j),
                LATERAL ({old_projection}) AS old,
                LATERAL (SELECT b.e->'ch'->>'op') AS o(op),
                -- Columns the WAL did not carry: an unchanged TOASTed value on an UPDATE
                -- without REPLICA IDENTITY FULL. `new` reads NULL there; this says why.
                LATERAL (SELECT ARRAY(SELECT n FROM unnest({names}::text[]) AS u(n)
                                       WHERE jsonb_typeof(b.e->'ch'->'new') = 'object'
                                         AND NOT (b.e->'ch'->'new') ? n)) AS tu(toast_unchanged),
                -- The transaction's identity, which is what a Debezium-shaped envelope is
                -- mostly made of. `lsn` orders changes globally; `xid` groups the ones that
                -- shared a commit; `commit_ts` is when that commit happened.
                --
                -- All three are NULL on a snapshot row rather than faked, because a
                -- snapshot row belongs to no transaction and had no commit — `op` is `R`,
                -- and a mapping that wants a timestamp there should say `now()` itself
                -- rather than be handed one that looks like a commit time and is not.
                LATERAL (SELECT (b.e->>'lsn')::pg_lsn) AS l(lsn),
                LATERAL (SELECT (b.e->'ch'->>'xid')::bigint) AS x(xid),
                -- Postgres microseconds since 2000-01-01, which is what the plugin emits.
                -- NULL when the change carried no usable commit time (a snapshot row has
                -- none), rather than a bogus pre-epoch value.
                -- Transaction metadata: how many changes that commit carried, and how
                -- they were spread across tables. NULL on an ordinary change, which is a
                -- row *within* a transaction and cannot know either.
                LATERAL (SELECT (b.e->'ch'->>'events')::bigint) AS ec(event_count),
                LATERAL (SELECT b.e->'ch'->'tables') AS dc(data_collections),
                LATERAL (SELECT CASE WHEN (b.e->'ch'->>'ts')::bigint > 0
                                     THEN 'epoch'::timestamptz + '946684800 seconds'::interval
                                          -- Seconds and remainder separately: PG 13 and 14 reject
                                          -- a single interval field this large as text input.
                                          + ((b.e->'ch'->>'ts')::bigint / 1000000) * interval '1 second'
                                          + ((b.e->'ch'->>'ts')::bigint % 1000000) * interval '1 microsecond'
                                END) AS c(commit_ts)
          WHERE ({filter})
          ORDER BY b.ord",
        new_projection = project("nj.j"),
        old_projection = project("oj.j"),
        names = format!(
            "ARRAY[{}]",
            columns.iter().map(|(n, _)| sql_literal(n)).collect::<Vec<_>>().join(", ")
        ),
    )
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Unlike pgrx's `Spi::get_one`, this assigns no xid: slot creation needs an unwritten transaction.
fn read_one<T: pgrx::datum::FromDatum + pgrx::datum::IntoDatum>(
    sql: &str,
    args: &[pgrx::datum::DatumWithOid<'_>],
) -> Result<Option<T>, String> {
    Spi::connect(|client| client.select(sql, Some(1), args)?.first().get_one::<T>())
        .map_err(|e| e.to_string())
}

fn slot_exists() -> bool {
    read_one::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
        &[SLOT.into()],
    )
    .ok()
    .flatten()
    .unwrap_or(false)
}

/// Exists and has its snapshot, so it captures from here on.
fn slot_built() -> bool {
    read_one::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_replication_slots
                        WHERE slot_name = $1 AND confirmed_flush_lsn IS NOT NULL)",
        &[SLOT.into()],
    )
    .ok()
    .flatten()
    .unwrap_or(false)
}

/// Checked, not attempted: a failed creation leaves an undroppable half-built slot behind.
fn slot_preconditions() -> Result<(), String> {
    let wal_level = read_one::<String>("SELECT current_setting('wal_level')", &[])?
        .unwrap_or_default();
    if wal_level != "logical" {
        return Err(format!(
            "CDC needs wal_level = 'logical', not {wal_level:?}; it requires a restart"
        ));
    }

    // `pg_settings`, not `current_setting`, which raises for a role that may not read it.
    if let Some(libs) = read_one::<String>(
        "SELECT (SELECT setting FROM pg_settings WHERE name = 'output_plugin_libraries')",
        &[],
    )? {
        if !libs.split(',').any(|l| l.trim() == "kafgres") {
            return Err(format!(
                "CDC needs 'kafgres' in output_plugin_libraries, which is {libs:?}"
            ));
        }
    }

    if !read_one::<bool>(
        "SELECT (SELECT rolsuper OR rolreplication FROM pg_roles WHERE rolname = current_user)",
        &[],
    )?
    .unwrap_or(false)
    {
        return Err(
            "cannot create the CDC slot: this role needs the REPLICATION attribute or superuser"
                .to_string(),
        );
    }

    if has_xid()? {
        return Err(
            "cannot create the CDC slot: this transaction has already been assigned an xid"
                .to_string(),
        );
    }
    Ok(())
}

/// The current transaction has written, so a slot cannot be created in it or wait on it.
fn has_xid() -> Result<bool, String> {
    Ok(read_one::<i64>("SELECT pg_current_xact_id_if_assigned()::text::bigint", &[])?.is_some())
}

/// Whether `done` turns true within `within`, asking every `every`.
fn poll(within: std::time::Duration, every: std::time::Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + within;
    loop {
        if done() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        pgrx::check_for_interrupts();
        std::thread::sleep(every);
    }
}

/// Slot creation waits for the transactions holding an xid. If the ones running now finish
/// within `within`, those it waits on are likely as short. Assigns no xid.
fn running_transactions_finish(within: std::time::Duration) -> bool {
    let Ok(Some(running)) =
        with_latest_snapshot(|| read_one::<String>("SELECT pg_current_snapshot()::text", &[]))
    else {
        return false;
    };
    poll(within, std::time::Duration::from_millis(20), || {
        read_one::<bool>(
            "SELECT NOT EXISTS(SELECT 1 FROM pg_snapshot_xip($1::pg_snapshot) x
                                WHERE pg_xact_status(x) = 'in progress')",
            &[running.as_str().into()],
        )
        .ok()
        .flatten()
        .unwrap_or(false)
    })
}

fn enabled_mappings_exist() -> bool {
    let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
    read_one::<bool>(
        "SELECT EXISTS(SELECT 1 FROM kafgres_cdc_mappings WHERE enabled)",
        &[],
    )
    .ok()
    .flatten()
    .unwrap_or(false)
}

pub fn ensure_slot() -> Result<bool, String> {
    if slot_exists() {
        return Ok(true);
    }
    if !enabled_mappings_exist() {
        return Ok(false);
    }
    create_slot()?;
    Ok(true)
}

/// Refused in a transaction that has written.
fn create_slot() -> Result<(), String> {
    slot_preconditions()?;

    // Serialise, then re-check: the worker and the SQL entry point race. An advisory lock assigns no xid.
    Spi::connect(|client| {
        client
            .select(
                &format!("SELECT pg_advisory_xact_lock({SLOT_CREATE_LOCK_KEY})"),
                Some(1),
                &[],
            )
            .map(|_| ())
    })
    .map_err(|e| format!("could not lock for CDC slot creation: {e}"))?;
    if slot_exists() {
        return Ok(());
    }

    // `client.select`, not `Spi::run`: the latter assigns the xid that disqualifies creation.
    Spi::connect(|client| {
        client
            .select(
                "SELECT pg_create_logical_replication_slot($1, 'kafgres')",
                Some(1),
                &[SLOT.into()],
            )
            .map(|_| ())
    })
    .map_err(|e| format!("could not create the CDC slot: {e}"))?;

    // Positions belong to the slot they were delivered from; a new slot starts afresh. Every
    // role's mappings, which only a superuser may update.
    let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
    Spi::run("UPDATE kafgres_cdc_mappings SET delivered_lsn = NULL, delivered_seq = NULL")
        .map_err(|e| format!("could not reset CDC delivery positions: {e}"))?;

    log!("kafgres: created logical replication slot {SLOT:?} for CDC");
    Ok(())
}

/// Peek, not `get_changes`: advancing only after producing costs duplicates on a crash, not losses.
/// Holdable, so the rows outlive the decoding transaction in a tuplestore that spills to
/// disk. Text columns only, so materialising the rest at commit cannot fail.
const CURSOR: &str = "kafgres_cdc_peek";

/// Rows per `SPI_cursor_fetch`; a fetch pass stops once it holds a chunk's worth of bytes.
const FETCH_ROWS: libc::c_long = 64;
const FETCH_MAX_ROWS: usize = 4096;

fn close_cursor() -> Result<(), String> {
    Spi::connect(|client| {
        if let Ok(cursor) = client.find_cursor(CURSOR) {
            drop(cursor);
        }
        Ok::<_, pgrx::spi::Error>(())
    })
    .map_err(|e| e.to_string())
}

/// The decode itself runs here, at the first fetch, inside the caller's error handling.
fn open_cursor(max_changes: i32) -> Result<(), String> {
    close_cursor()?;
    // Rows in the function's output order, which is the order Postgres committed them in.
    Spi::run(&format!(
        "DECLARE {CURSOR} NO SCROLL CURSOR WITH HOLD FOR
           SELECT lsn::text, data
             FROM pg_logical_slot_peek_changes({}, NULL, {max_changes})",
        sql_literal(SLOT)
    ))
    .map_err(|e| format!("peeking {SLOT:?}: {e}"))
}

/// Copied out of SPI's tuple table by hand: pgrx's `get` decodes into the transaction's
/// context, and `kafgres_cdc_drain()` runs every fetch in one transaction.
fn fetch_peeked(budget: usize) -> Result<Vec<(String, String)>, String> {
    Spi::connect(|_client| unsafe {
        let name = std::ffi::CString::new(CURSOR).unwrap_or_default();
        let portal = pg_sys::SPI_cursor_find(name.as_ptr());
        if portal.is_null() {
            return Err(format!("the cursor over {SLOT:?} is gone"));
        }
        let mut out = Vec::new();
        let mut bytes = 0usize;
        while bytes < budget && out.len() < FETCH_MAX_ROWS {
            pg_sys::SPI_cursor_fetch(portal, true, FETCH_ROWS);
            let table = pg_sys::SPI_tuptable;
            let n = pg_sys::SPI_processed as usize;
            if table.is_null() {
                break;
            }
            for i in 0..n {
                let tuple = *(*table).vals.add(i);
                let lsn = text_column(tuple, (*table).tupdesc, 1).unwrap_or_default();
                let data = text_column(tuple, (*table).tupdesc, 2).unwrap_or_default();
                bytes += data.len();
                out.push((lsn, data));
            }
            pg_sys::SPI_freetuptable(table);
            if n == 0 {
                break;
            }
        }
        Ok(out)
    })
}

unsafe fn text_column(
    tuple: pg_sys::HeapTuple,
    desc: pg_sys::TupleDesc,
    column: i32,
) -> Option<String> {
    let mut is_null = false;
    let datum = pg_sys::SPI_getbinval(tuple, desc, column, &mut is_null);
    if is_null {
        return None;
    }
    Some(varlena_text(datum.cast_mut_ptr()))
}

unsafe fn varlena_text(raw: *mut pg_sys::varlena) -> String {
    let flat = pg_sys::pg_detoast_datum_packed(raw);
    let text = from_server(pgrx::varlena::varlena_to_byte_slice(flat));
    if flat != raw {
        pg_sys::pfree(flat.cast());
    }
    text
}

/// UTF-8 and SQL_ASCII text is passed through as bytes; any other server encoding is converted.
fn encoding_passthrough() -> bool {
    let enc = unsafe { pg_sys::GetDatabaseEncoding() } as u32;
    enc == pg_sys::pg_enc::PG_UTF8 as u32 || enc == pg_sys::pg_enc::PG_SQL_ASCII as u32
}

unsafe fn from_server(bytes: &[u8]) -> String {
    if bytes.is_ascii() || encoding_passthrough() {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let src = bytes.as_ptr().cast::<std::ffi::c_char>();
    let converted = pg_sys::pg_server_to_any(src, bytes.len() as _, pg_sys::pg_enc::PG_UTF8 as _);
    if converted.cast_const() == src {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let text = String::from_utf8_lossy(std::ffi::CStr::from_ptr(converted).to_bytes()).into_owned();
    pg_sys::pfree(converted.cast());
    text
}

unsafe fn to_server(s: &str) -> pg_sys::Datum {
    let src = s.as_ptr().cast::<std::ffi::c_char>();
    let converted = if s.is_ascii() || encoding_passthrough() {
        src.cast_mut()
    } else {
        pg_sys::pg_any_to_server(src, s.len() as _, pg_sys::pg_enc::PG_UTF8 as _)
    };
    let text = if converted.cast_const() == src {
        pg_sys::cstring_to_text_with_len(src, s.len() as _)
    } else {
        let t = pg_sys::cstring_to_text(converted);
        pg_sys::pfree(converted.cast());
        t
    };
    pg_sys::Datum::from(text)
}

use pgrx::pgrx_sql_entity_graph::metadata::{ArgumentError, ReturnsRef, ReturnsError, SqlMappingRef, SqlTranslatable, TypeOrigin};

/// SQL `text` read into UTF-8: pgrx's `String` passes server-encoded bytes through unconverted.
struct Utf8Text(String);

impl pgrx::datum::FromDatum for Utf8Text {
    unsafe fn from_polymorphic_datum(datum: pg_sys::Datum, is_null: bool, _: pg_sys::Oid) -> Option<Self> {
        if is_null || datum.is_null() {
            return None;
        }
        Some(Utf8Text(varlena_text(datum.cast_mut_ptr())))
    }
}

impl pgrx::datum::IntoDatum for Utf8Text {
    fn into_datum(self) -> Option<pg_sys::Datum> {
        ServerText(&self.0).into_datum()
    }
    fn type_oid() -> pg_sys::Oid {
        pg_sys::TEXTOID
    }
}

// So a function can return what `Utf8Text` read.
unsafe impl SqlTranslatable for Utf8Text {
    const TYPE_IDENT: &'static str = pgrx::pgrx_resolved_type!(Utf8Text);
    const TYPE_ORIGIN: TypeOrigin = TypeOrigin::External;
    const ARGUMENT_SQL: Result<SqlMappingRef, ArgumentError> = Ok(SqlMappingRef::literal("text"));
    const RETURN_SQL: Result<ReturnsRef, ReturnsError> = Ok(ReturnsRef::One(SqlMappingRef::literal("text")));
}

unsafe impl pgrx::callconv::BoxRet for Utf8Text {
    unsafe fn box_into<'fcx>(self, fcinfo: &mut pgrx::callconv::FcInfo<'fcx>) -> pgrx::datum::Datum<'fcx> {
        match pgrx::datum::IntoDatum::into_datum(self) {
            Some(datum) => unsafe { fcinfo.return_raw_datum(datum) },
            None => fcinfo.return_null(),
        }
    }
}

/// UTF-8 passed to SQL as `text` in the server encoding.
struct ServerText<'a>(&'a str);

impl pgrx::datum::IntoDatum for ServerText<'_> {
    fn into_datum(self) -> Option<pg_sys::Datum> {
        Some(unsafe { to_server(self.0) })
    }
    fn type_oid() -> pg_sys::Oid {
        pg_sys::TEXTOID
    }
}

fn utf8(v: Option<Utf8Text>) -> Option<String> {
    v.map(|t| t.0)
}

/// The fields of a plugin row the drain routes on; `new` and `old` are skipped unparsed.
#[derive(serde::Deserialize)]
struct Head<'a> {
    #[serde(borrow)]
    op: std::borrow::Cow<'a, str>,
    #[serde(default)]
    xid: Option<i64>,
    #[serde(default)]
    ts: Option<i64>,
    #[serde(default)]
    end: Option<u64>,
    #[serde(default, borrow)]
    schema: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    table: Option<std::borrow::Cow<'a, str>>,
    /// Still names the table after a rename.
    #[serde(default)]
    relid: Option<u32>,
    /// Kept as text: runs compare shapes by it, and only a rendered run parses it.
    #[serde(default, borrow)]
    cols: Option<&'a serde_json::value::RawValue>,
}

pub fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

/// Where a change sits in the stream: its transaction's commit end LSN, then its place in
/// that transaction. Stable across peeks, unlike the peek's own row numbers.
type Pos = (u64, i64);

/// A transaction summary sorts after every change of its transaction.
const SUMMARY_SEQ: i64 = i64::MAX;

struct Txn {
    end: u64,
    /// The end of the transaction before it in this peek: advancing the slot there keeps this one.
    prev: Option<u64>,
    seq: i64,
    xid: Option<i64>,
    ts: Option<i64>,
    lsn: Option<u64>,
    events: i64,
    /// Changes per schema, then table; counted only when a summary mapping exists.
    tables: std::collections::BTreeMap<String, std::collections::BTreeMap<String, i64>>,
}

/// One mapping's changes being collected into a chunk: consecutive, one table and shape,
/// bounded bytes.
struct Run {
    cols: String,
    relid: Option<u32>,
    body: String,
    hold: Option<u64>,
    last: Pos,
    /// Per transaction: last position, the slot position that keeps it, end offset in `body`.
    ends: Vec<(Pos, Option<u64>, usize)>,
}

type Appended = std::collections::BTreeSet<(u32, i32)>;

struct Lane<'a> {
    m: &'a Mapping,
    delivered: Option<Pos>,
    moved: bool,
    run: Option<Run>,
    /// Where the slot must stay for this mapping, and why; `Some(None)` holds it where it is.
    stopped: Option<(Option<u64>, String)>,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// The CDC worker: every step its own transaction, so no append's lock spans a render.
    Worker,
    /// `kafgres_cdc_drain()`: every step a subtransaction of the caller's.
    Sql,
}

fn step<T>(mode: Mode, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    match mode {
        Mode::Sql => crate::dbtx::atomically(f, |caught| caught.to_string()),
        Mode::Worker => pgrx::bgworkers::BackgroundWorker::transaction(
            std::panic::AssertUnwindSafe(|| crate::dbtx::atomically(f, |caught| caught.to_string())),
        ),
    }
}

enum Failed {
    /// Nothing was appended.
    Render(String),
    Persist(String),
}

impl Failed {
    fn message(self) -> String {
        match self {
            Failed::Render(e) | Failed::Persist(e) => e,
        }
    }
}

/// The last transaction of a run that ended at or before `hold`.
fn deliverable(ends: &[(Pos, Option<u64>, usize)], hold: Option<u64>) -> Option<(Pos, Option<u64>, usize)> {
    ends.iter().take_while(|(pos, _, _)| hold.is_some_and(|h| pos.0 <= h)).last().copied()
}

/// A run's transactions in order, each as its hold, last position and JSON array of elements.
/// `body` has no closing bracket.
fn transactions(run: &Run) -> Vec<(Option<u64>, Pos, String)> {
    let mut start = 1;
    run.ends
        .iter()
        .map(|&(last, hold, end)| {
            let part = format!("[{}]", &run.body[start..end]);
            start = end + 1;
            (hold, last, part)
        })
        .collect()
}

pub struct Drained {
    pub produced: usize,
    /// One line per mapping that stopped, the slot held for it.
    pub stalled: Vec<String>,
}

struct Drain<'a> {
    mode: Mode,
    /// One budget for the runs of every mapping together.
    chunk_bytes: usize,
    buffered: usize,
    lanes: Vec<Lane<'a>>,
    appended: Appended,
    produced: usize,
    /// While the peek is read, a flush also syncs its partitions and records its position.
    streaming: bool,
}

impl Drain<'_> {
    fn offer(
        &mut self,
        lane: usize,
        pos: Pos,
        hold: Option<u64>,
        (relid, cols): (Option<u32>, &str),
        element: &str,
    ) {
        let l = &self.lanes[lane];
        if l.stopped.is_some() || l.delivered.is_some_and(|d| pos <= d) {
            return;
        }
        // I1: rows arrive in commit order and runs flush in that order. A shape change closes
        // the run for good, since a recurring shape must not merge two runs apart in time.
        if l.run.as_ref().is_some_and(|r| r.cols != cols || r.relid != relid) {
            self.flush(lane);
        }
        while self.buffered > 0 && self.buffered + element.len() + 2 > self.chunk_bytes {
            let largest = (0..self.lanes.len())
                .max_by_key(|&i| self.lanes[i].run.as_ref().map_or(0, |r| r.body.len()))
                .unwrap_or(lane);
            if self.lanes[largest].run.is_none() {
                break;
            }
            self.flush(largest);
        }
        if self.lanes[lane].stopped.is_some() {
            return;
        }
        let run = self.lanes[lane].run.get_or_insert_with(|| Run {
            cols: cols.to_string(),
            relid,
            body: String::from("["),
            hold,
            last: pos,
            ends: Vec::new(),
        });
        let before = run.body.len();
        if before > 1 {
            run.body.push(',');
        }
        run.body.push_str(element);
        run.last = pos;
        match run.ends.last_mut() {
            Some(e) if e.0 .0 == pos.0 => {
                e.0 = pos;
                e.2 = run.body.len();
            }
            _ => run.ends.push((pos, hold, run.body.len())),
        }
        self.buffered += run.body.len() - before + usize::from(before == 1);
    }

    fn flush(&mut self, lane: usize) {
        // For a summary run: where the stopped table mappings hold the slot.
        let mut held = None;
        if self.lanes[lane].m.source == TRANSACTION_SOURCE {
            held = self.changes_first(lane);
        }
        let Some(mut run) = self.lanes[lane].run.take() else {
            return;
        };
        self.buffered -= run.body.len();
        if let Some((hold, reason)) = &held {
            // Summaries past the earliest stopped transaction wait for it.
            let Some((pos, _, len)) = deliverable(&run.ends, *hold) else {
                self.lanes[lane].stopped = Some((run.hold, reason.clone()));
                return;
            };
            run.body.truncate(len);
            run.ends.retain(|e| e.0 .0 <= pos.0);
            run.last = pos;
        }
        let m = self.lanes[lane].m;
        let cols = match serde_json::from_str::<Vec<(String, String)>>(&run.cols) {
            Ok(cols) => cols,
            Err(e) => {
                let why = format!("unreadable change shape {:?}: {e}", run.cols);
                self.lanes[lane].stopped =
                    Some((run.hold, format!("mapping {:?} stopped the CDC slot: {why}", m.name)));
                return;
            }
        };

        let mut failed: Option<(Option<u64>, String)> = None;
        match self.produce(lane, (run.relid, &cols[..]), &format!("{}]", run.body), run.last) {
            Ok(()) => {}
            // Nothing was appended, so retry one transaction at a time and hold the slot at
            // the one that fails.
            Err(Failed::Render(e)) if m.on_error == "stall" && run.ends.len() > 1 => {
                failed = Some((run.hold, e));
                for (hold, last, body) in transactions(&run) {
                    match self.produce(lane, (run.relid, &cols[..]), &body, last) {
                        Ok(()) => failed = None,
                        Err(f) => {
                            failed = Some((hold, f.message()));
                            break;
                        }
                    }
                }
            }
            Err(f) => failed = Some((run.hold, f.message())),
        }
        if let Some((hold, why)) = failed {
            self.lanes[lane].stopped = Some((hold, format!("mapping {:?} stopped the CDC slot: {why}", m.name)));
        } else if held.is_some() {
            self.lanes[lane].stopped = held;
        }
    }

    /// Render and append one run; on success `last` becomes the lane's delivered position.
    fn produce(
        &mut self,
        lane: usize,
        (relid, cols): (Option<u32>, &[(String, String)]),
        body: &str,
        last: Pos,
    ) -> Result<(), Failed> {
        let m = self.lanes[lane].m;
        let mode = self.mode;
        let (n, partitions) = step(mode, || render_and_produce(m, relid, cols, body)).map_err(Failed::Render)?;
        self.produced += n;
        // Recorded now (even with nothing appended, to avoid a second dead letter), so a
        // failure later in the peek does not replay it.
        let persisted = self.streaming;
        if persisted {
            if let Err(e) = self.persist(m, last, &partitions) {
                self.appended.extend(partitions);
                return Err(Failed::Persist(e));
            }
        } else {
            self.appended.extend(partitions);
        }
        let l = &mut self.lanes[lane];
        l.delivered = Some(last);
        l.moved = !persisted;
        Ok(())
    }

    fn persist(&self, m: &Mapping, last: Pos, partitions: &Appended) -> Result<(), String> {
        let mode = self.mode;
        sync_all(mode, partitions)?;
        step(mode, || save_positions(&[(m, last)]))
    }

    /// A summary follows its transaction's changes on every mapping. While a table mapping is
    /// stopped its changes are still to come: returns where the earliest stopped one holds
    /// the slot, and why.
    fn changes_first(&mut self, lane: usize) -> Option<(Option<u64>, String)> {
        for other in 0..self.lanes.len() {
            if self.lanes[other].m.source != TRANSACTION_SOURCE {
                self.flush(other);
            }
        }
        let blockers: Vec<(Option<u64>, &str)> = self
            .lanes
            .iter()
            .filter(|l| l.m.source != TRANSACTION_SOURCE)
            .filter_map(|l| l.stopped.as_ref().map(|s| (s.0, l.m.name.as_str())))
            .collect();
        let first = blockers.first()?.1;
        let hold = advance_target(None, &blockers.iter().map(|b| b.0).collect::<Vec<_>>());
        let reason = format!(
            "mapping {:?} waits for stopped mapping {first:?}, so no summary precedes its changes",
            self.lanes[lane].m.name
        );
        Some((hold, reason))
    }
}

/// Past everything peeked, or to just before the earliest transaction a stopped mapping holds.
fn advance_target(high: Option<u64>, holds: &[Option<u64>]) -> Option<u64> {
    if holds.is_empty() {
        return high;
    }
    holds.iter().copied().try_fold(u64::MAX, |acc, h| h.map(|h| acc.min(h)))
}

/// All of them in one transaction: a sync needs none of its own, and each costs a commit.
fn sync_all(mode: Mode, appended: &Appended) -> Result<(), String> {
    if appended.is_empty() {
        return Ok(());
    }
    step(mode, || {
        sync_then(
            appended,
            |topic, partition| crate::storage::open().sync_partition(topic, partition).map_err(|e| e.to_string()),
            || Ok(()),
        )
    })
}

/// Every partition appended to is made durable before anything records the changes as
/// delivered; a failure leaves both alone, so the batch replays (at-least-once).
fn sync_then<T>(
    appended: &Appended,
    mut sync: impl FnMut(u32, i32) -> Result<(), String>,
    then: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    for &(topic, partition) in appended {
        sync(topic, partition)
            .map_err(|e| format!("could not make topic {topic} partition {partition} durable: {e}"))?;
    }
    then()
}

/// One drain at a time, whoever starts it. The SQL entry point waits (its lock ends with the
/// transaction); the worker is not made to wait, and skips the tick instead. The worker's lock
/// outlives its transactions, so it is released inside the last one a drain runs rather than in
/// a transaction of its own; `drain` releases it only when no such step ran (a failure, or a
/// slot held where it is).
struct DrainLock {
    mode: Mode,
    held: std::cell::Cell<bool>,
}

impl DrainLock {
    /// In a step. False when another drain holds it.
    fn take(&self) -> Result<bool, String> {
        match self.mode {
            Mode::Sql => Spi::run(&format!("SELECT pg_advisory_xact_lock({DRAIN_LOCK_KEY})"))
                .map(|_| true)
                .map_err(|e| format!("waiting for another CDC drain: {e}")),
            Mode::Worker => {
                let got = Spi::get_one::<bool>(&format!("SELECT pg_try_advisory_lock({DRAIN_LOCK_KEY})"))
                    .map_err(|e| format!("locking the CDC drain: {e}"))?
                    == Some(true);
                self.held.set(got);
                Ok(got)
            }
        }
    }

    /// In a step.
    fn release(&self) -> Result<(), String> {
        if self.held.get() {
            Spi::run(&format!("SELECT pg_advisory_unlock({DRAIN_LOCK_KEY})")).map_err(|e| e.to_string())?;
            self.held.set(false);
        }
        Ok(())
    }
}

fn drain(max_changes: i32, mode: Mode) -> Result<Drained, String> {
    let lock = DrainLock { mode, held: std::cell::Cell::new(false) };
    let drained = drain_locked(max_changes, mode, &lock);
    if lock.held.get() {
        if let Err(e) = step(mode, || lock.release()) {
            log!("kafgres: could not release the CDC drain lock: {e}");
        }
    }
    drained
}

fn drain_locked(max_changes: i32, mode: Mode, lock: &DrainLock) -> Result<Drained, String> {
    let opened = step(mode, || {
        if !lock.take()? {
            return Ok(None);
        }
        if !slot_exists() {
            lock.release()?;
            return Ok(None);
        }
        let mappings = load_mappings()?;
        open_cursor(max_changes)?;
        let first = fetch_peeked(chunk_bytes())?;
        // The first fetch decodes the WAL. A mapping that committed since the load may own
        // changes just decoded, and this drain has no lane for them; leave them for the next.
        if !same_definitions(&mappings, &with_latest_snapshot(load_mappings)?) {
            close_cursor()?;
            lock.release()?;
            return Ok(None);
        }
        Ok(Some((mappings, first)))
    })?;
    let Some((mappings, first)) = opened else {
        return Ok(Drained { produced: 0, stalled: Vec::new() });
    };

    let drained = stream(&mappings, first, mode);
    // Nothing is left to do after the cursor closes unless changes were peeked.
    let over = !matches!(&drained, Ok((_, Some(_))));
    let closed = step(mode, || {
        close_cursor()?;
        if over {
            lock.release()?;
        }
        Ok(())
    });
    let (mut d, high) = drained?;
    closed?;
    let Some(high) = high else {
        return Ok(Drained { produced: 0, stalled: Vec::new() });
    };

    let holds: Vec<Option<u64>> = d.lanes.iter().filter_map(|l| l.stopped.as_ref().map(|s| s.0)).collect();
    let appended = std::mem::take(&mut d.appended);
    // Even with nothing appended: a dead letter has already committed, and a replay repeats it.
    let moved: Vec<(&Mapping, Pos)> =
        d.lanes.iter().filter(|l| l.moved).filter_map(|l| l.delivered.map(|p| (l.m, p))).collect();
    let stalled: Vec<String> = d.lanes.iter_mut().filter_map(|l| l.stopped.take().map(|s| s.1)).collect();

    sync_all(mode, &appended)?;
    // Recorded before the slot moves: a crash between the two replays nothing twice.
    if !moved.is_empty() {
        step(mode, || save_positions(&moved))?;
    }
    if let Some(target) = advance_target(Some(high), &holds) {
        step(mode, || {
            advance(&format_lsn(target))?;
            lock.release()
        })?;
    }
    Ok(Drained { produced: d.produced, stalled })
}

fn stream<'a>(
    mappings: &'a [Mapping],
    first: Vec<(String, String)>,
    mode: Mode,
) -> Result<(Drain<'a>, Option<u64>), String> {
    let mut d = Drain {
        mode,
        chunk_bytes: chunk_bytes(),
        buffered: 0,
        lanes: mappings
            .iter()
            .map(|m| Lane {
                m,
                delivered: m.delivered,
                moved: false,
                run: None,
                // The worker drains past a snapshot only when it cannot proceed; its own
                // changes wait for it.
                stopped: (mode == Mode::Worker && m.snapshotting).then(|| {
                    (None, format!("mapping {:?} holds the CDC slot until its snapshot can run", m.name))
                }),
            })
            .collect(),
        appended: Default::default(),
        produced: 0,
        streaming: true,
    };
    let summary_lanes: Vec<usize> =
        (0..mappings.len()).filter(|&i| mappings[i].source == TRANSACTION_SOURCE).collect();
    let mut by_table: HashMap<String, HashMap<String, Vec<usize>>> = HashMap::new();
    for (i, m) in mappings.iter().enumerate().filter(|(_, m)| m.source != TRANSACTION_SOURCE) {
        let (schema, table) = split_source(&m.source);
        by_table.entry(schema).or_default().entry(table).or_default().push(i);
    }

    let mut high: Option<u64> = None;
    let mut last_end: Option<u64> = None;
    let mut txn: Option<Txn> = None;
    let mut rows = first;
    while !rows.is_empty() {
        for (lsn_text, data) in rows {
            let lsn = parse_lsn(&lsn_text).ok_or_else(|| format!("unreadable LSN {lsn_text:?}"))?;
            high = Some(high.map_or(lsn, |h| h.max(lsn)));
            let head: Head = serde_json::from_str(&data)
                .map_err(|e| format!("unreadable change at {lsn_text}: {e}"))?;
            match &*head.op {
                "B" => {
                    let end = head.end.ok_or_else(|| format!("transaction at {lsn_text} has no end LSN"))?;
                    txn = Some(Txn {
                        end,
                        prev: last_end,
                        seq: 0,
                        xid: head.xid,
                        ts: None,
                        lsn: None,
                        events: 0,
                        tables: Default::default(),
                    });
                }
                "C" => {
                    if let Some(t) = txn.take().filter(|t| t.events > 0) {
                        let element = summary_element(&t);
                        for &lane in &summary_lanes {
                            d.offer(lane, (t.end, SUMMARY_SEQ), t.prev, (None, "[]"), &element);
                        }
                    }
                    last_end = Some(lsn);
                }
                "I" | "U" | "D" => {
                    let t = txn
                        .as_mut()
                        .ok_or_else(|| format!("change at {lsn_text} outside a transaction"))?;
                    t.seq += 1;
                    t.events += 1;
                    t.ts = t.ts.max(head.ts);
                    t.lsn = t.lsn.max(Some(lsn));
                    let (schema, table) = (head.schema.unwrap_or_default(), head.table.unwrap_or_default());
                    if let Some(lanes) = by_table.get(&*schema).and_then(|s| s.get(&*table)) {
                        let (pos, hold) = ((t.end, t.seq), t.prev);
                        let cols = head.cols.map_or("[]", |c| c.get());
                        let element = format!(r#"{{"lsn":"{lsn_text}","ch":{data}}}"#);
                        for &lane in lanes {
                            d.offer(lane, pos, hold, (head.relid, cols), &element);
                        }
                    }
                    if !summary_lanes.is_empty() {
                        match t.tables.get_mut(&*schema).and_then(|s| s.get_mut(&*table)) {
                            Some(n) => *n += 1,
                            None => {
                                t.tables.entry(schema.into_owned()).or_default().insert(table.into_owned(), 1);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let budget = d.chunk_bytes;
        rows = step(mode, || fetch_peeked(budget))?;
    }
    d.streaming = false;
    for lane in (0..d.lanes.len()).filter(|i| !summary_lanes.contains(i)) {
        d.flush(lane);
    }
    for &lane in &summary_lanes {
        d.flush(lane);
    }
    Ok((d, high))
}

fn summary_element(t: &Txn) -> String {
    let tables: Vec<String> = t
        .tables
        .iter()
        .flat_map(|(s, tables)| {
            tables.iter().map(move |(table, n)| {
                format!("{}:{n}", crate::decoding::json_string(&format!("{s}.{table}")))
            })
        })
        .collect();
    let opt = |v: Option<i64>| v.map_or("null".to_string(), |v| v.to_string());
    format!(
        r#"{{"lsn":"{}","ch":{{"op":"T","xid":{},"ts":{},"events":{},"tables":{{{}}}}}}}"#,
        format_lsn(t.lsn.unwrap_or(0)),
        opt(t.xid),
        opt(t.ts),
        t.events,
        tables.join(","),
    )
}

/// Only while the row still has the definition the drain rendered with: a redefinition
/// mid-drain has cleared the position, and keeping it cleared is what makes it replay.
fn save_positions(moved: &[(&Mapping, Pos)]) -> Result<(), String> {
    for (m, (end, seq)) in moved {
        Spi::run_with_args(
            "UPDATE kafgres_cdc_mappings SET delivered_lsn = $2::pg_lsn, delivered_seq = $3
              WHERE mapping_name = $1 AND source_table = $4 AND topic = $5
                AND value_expr = $6 AND key_expr IS NOT DISTINCT FROM $7
                AND filter_expr IS NOT DISTINCT FROM $8",
            &[
                ServerText(&m.name).into(),
                format_lsn(*end).into(),
                (*seq).into(),
                ServerText(&m.source).into(),
                ServerText(&m.topic).into(),
                ServerText(&m.value_expr).into(),
                m.key_expr.as_deref().map(ServerText).into(),
                m.filter_expr.as_deref().map(ServerText).into(),
            ],
        )
        .map_err(|e| format!("recording what mapping {:?} delivered: {e}", m.name))?;
    }
    Ok(())
}

fn chunk_bytes() -> usize {
    crate::cdc_chunk_bytes()
}

/// Drain the slot once: peek, render, produce, advance. A stopped mapping holds the slot and
/// is reported as a WARNING, not an ERROR: an error would roll back what the healthy ones
/// delivered while their appends stay in the log.
pub fn drain_once(max_changes: i32) -> Result<usize, String> {
    let d = drain(max_changes, Mode::Sql)?;
    for line in &d.stalled {
        warning!("kafgres: {line}");
    }
    Ok(d.produced)
}

pub fn drain_worker(max_changes: i32) -> Result<usize, String> {
    let d = drain(max_changes, Mode::Worker)?;
    for line in &d.stalled {
        log!("kafgres: CDC drain: {line}");
    }
    Ok(d.produced)
}

fn advance(high: &str) -> Result<(), String> {
    Spi::run_with_args(
        "SELECT pg_replication_slot_advance($1, $2::pg_lsn)",
        &[SLOT.into(), high.into()],
    )
    .map_err(|e| format!("advancing {SLOT:?} to {high}: {e}"))
}

struct Mapping {
    name: String,
    source: String,
    topic: String,
    value_expr: String,
    key_expr: Option<String>,
    filter_expr: Option<String>,
    on_error: String,
    /// None for a mapping made before owners were recorded: see [`owner_role`].
    owner: Option<pg_sys::Oid>,
    /// The last change this mapping rendered, so a replay held for another mapping skips it.
    delivered: Option<Pos>,
    /// A snapshot is pending or running.
    snapshotting: bool,
}

fn same_definitions(a: &[Mapping], b: &[Mapping]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            (&x.name, &x.source, &x.topic, &x.value_expr, &x.key_expr, &x.filter_expr, &x.on_error, &x.owner)
                == (&y.name, &y.source, &y.topic, &y.value_expr, &y.key_expr, &y.filter_expr, &y.on_error, &y.owner)
        })
}

/// Switches the current user to a mapping's owner in a security-restricted context.
struct AsRole {
    user: pg_sys::Oid,
    context: std::os::raw::c_int,
}

impl AsRole {
    fn enter(role_oid: pg_sys::Oid) -> Self {
        let mut user = pg_sys::InvalidOid;
        let mut context = 0;
        unsafe {
            pg_sys::GetUserIdAndSecContext(&mut user, &mut context);
            pg_sys::SetUserIdAndSecContext(
                role_oid,
                context
                    | pg_sys::SECURITY_LOCAL_USERID_CHANGE as std::os::raw::c_int
                    | pg_sys::SECURITY_RESTRICTED_OPERATION as std::os::raw::c_int,
            );
        }
        AsRole { user, context }
    }
}

impl Drop for AsRole {
    fn drop(&mut self) {
        unsafe { pg_sys::SetUserIdAndSecContext(self.user, self.context) };
    }
}

fn current_role_name() -> Result<String, String> {
    read_one::<String>("SELECT current_user::text", &[])?
        .ok_or_else(|| "could not determine current_user".to_string())
}

/// The role a mapping renders as: its oid, current name, and whether it is a superuser.
///
/// A mapping with no owner predates owners and renders as the bootstrap superuser, as it did
/// then, so an upgrade does not stop it. Only a superuser can make or change one: see
/// `refuse_unless_owner` and the owner guard trigger.
fn owner_role(m: &Mapping) -> Result<(pg_sys::Oid, String, bool), String> {
    let owner_oid = m.owner.unwrap_or(pg_sys::Oid::from(pg_sys::BOOTSTRAP_SUPERUSERID));
    let found: Option<(String, bool)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT rolname::text, rolsuper FROM pg_catalog.pg_roles WHERE oid = $1",
            Some(1),
            &[owner_oid.into()],
        )?;
        for r in rows {
            if let Some(name) = utf8(r.get::<Utf8Text>(1)?) {
                return Ok::<_, pgrx::spi::Error>(Some((name, r.get::<bool>(2)?.unwrap_or(false))));
            }
        }
        Ok(None)
    })
    .map_err(|e| e.to_string())?;
    found
        .map(|(name, is_super)| (owner_oid, name, is_super))
        .ok_or_else(|| format!("mapping owner role (oid {}) does not exist", owner_oid.to_u32()))
}

/// A read-only SPI query uses the active snapshot, which in a worker step predates commits
/// since the step began; this makes it see them.
fn with_latest_snapshot<T>(f: impl FnOnce() -> T) -> T {
    unsafe { pg_sys::PushActiveSnapshot(pg_sys::GetLatestSnapshot()) };
    let out = f();
    unsafe { pg_sys::PopActiveSnapshot() };
    out
}

/// Names each enabled mapping that has no owner, for a superuser to give it one.
pub fn warn_ownerless() -> Result<(), String> {
    for m in load_mappings()?.iter().filter(|m| m.owner.is_none()) {
        warning!(
            "kafgres: CDC mapping {:?} has no owner, so it renders as a superuser; set one with \
             UPDATE kafgres_cdc_mappings SET owner = '<role>' WHERE mapping_name = '{}'",
            m.name,
            m.name.replace('\'', "''")
        );
    }
    Ok(())
}

fn load_mappings() -> Result<Vec<Mapping>, String> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT mapping_name, source_table, topic, value_expr, key_expr, filter_expr,
                    on_error, owner::oid, delivered_lsn::text, delivered_seq,
                    snapshot IN ('pending', 'running')
               FROM kafgres_cdc_mappings WHERE enabled ORDER BY mapping_name",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(Mapping {
                name: utf8(r.get::<Utf8Text>(1)?).unwrap_or_default(),
                source: utf8(r.get::<Utf8Text>(2)?).unwrap_or_default(),
                topic: utf8(r.get::<Utf8Text>(3)?).unwrap_or_default(),
                value_expr: utf8(r.get::<Utf8Text>(4)?).unwrap_or_default(),
                key_expr: utf8(r.get::<Utf8Text>(5)?),
                filter_expr: utf8(r.get::<Utf8Text>(6)?),
                on_error: utf8(r.get::<Utf8Text>(7)?).unwrap_or_else(|| "skip".into()),
                owner: r.get::<pg_sys::Oid>(8)?,
                delivered: match (r.get::<String>(9)?, r.get::<i64>(10)?) {
                    (Some(lsn), Some(seq)) => parse_lsn(&lsn).map(|end| (end, seq)),
                    _ => None,
                },
                snapshotting: r.get::<bool>(11)?.unwrap_or(false),
            });
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| e.to_string())
}

fn split_source(source: &str) -> (String, String) {
    match source.split_once('.') {
        Some((s, t)) => (s.to_string(), t.to_string()),
        None => ("public".to_string(), source.to_string()),
    }
}

fn qualified(source: &str) -> String {
    let (schema, table) = split_source(source);
    format!("{}.{}", quote_ident(&schema), quote_ident(&table))
}

/// Whether `role` may read every column of a table, by a grant on it or on each column, and
/// use its schema; `None` when the table no longer exists.
fn may_select(role: pg_sys::Oid, relid: pg_sys::Oid) -> Result<Option<bool>, String> {
    read_one::<bool>(
        "SELECT (SELECT pg_catalog.has_schema_privilege($1::oid, c.relnamespace, 'USAGE')
                    AND (pg_catalog.has_table_privilege($1::oid, c.oid, 'SELECT')
                     OR (pg_catalog.has_any_column_privilege($1::oid, c.oid, 'SELECT')
                         AND NOT EXISTS (
                             SELECT 1 FROM pg_catalog.pg_attribute a
                              WHERE a.attrelid = c.oid AND a.attnum > 0
                                AND NOT a.attisdropped
                                AND NOT pg_catalog.has_column_privilege(
                                        $1::oid, c.oid, a.attnum, 'SELECT'))))
                   FROM pg_catalog.pg_class c WHERE c.oid = $2::oid)",
        &[role.into(), relid.into()],
    )
}

/// Why changes to a table may not be rendered for `role`, if they may not. A dropped table is
/// not refused: it has no grants left to check, and holding back its last changes loses them.
fn source_refused(
    role: pg_sys::Oid,
    relid: pg_sys::Oid,
    source: &str,
) -> Result<Option<String>, String> {
    if may_select(role, relid)? == Some(false) {
        return Ok(Some(format!("permission denied for table {source}")));
    }
    // The function answers for the current user only.
    let _as_role = AsRole::enter(role);
    let filtered =
        read_one::<bool>("SELECT pg_catalog.row_security_active($1::oid)", &[relid.into()])?;
    Ok((filtered == Some(true)).then(|| {
        format!(
            "row-level security on table {source} applies to the mapping's owner, and changes \
             are read from the WAL, where its policies cannot filter them; the owner must be \
             the table's owner or have BYPASSRLS"
        )
    }))
}

/// The row-level security half of [`source_refused`] by name, for a mapping being defined or
/// previewed: the query run next checks the grants itself. `Err` is the refusal.
fn refuse_row_security(role: pg_sys::Oid, source: &str) -> Result<(), String> {
    if source == TRANSACTION_SOURCE {
        return Ok(());
    }
    let _as_role = AsRole::enter(role);
    // Not `to_regclass`, which raises when the role may not use the schema.
    let (schema, table) = split_source(source);
    let relid = read_one::<pg_sys::Oid>(
        "SELECT (SELECT c.oid FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1 AND c.relname = $2)",
        &[ServerText(&schema).into(), ServerText(&table).into()],
    )?;
    let Some(relid) = relid else { return Ok(()) };
    if may_select(role, relid)? == Some(false) {
        return Ok(());
    }
    match source_refused(role, relid, source)? {
        Some(why) => Err(why),
        None => Ok(()),
    }
}

/// `relid` is the changes' table. `None` for a snapshot page, which was read as the owner,
/// and for transaction summaries, which have no table.
fn render(
    m: &Mapping,
    relid: Option<u32>,
    columns: &[(String, String)],
    changes: &str,
) -> Result<Vec<(Option<String>, Option<String>)>, String> {
    // The statement text is sent as UTF-8, which another server encoding reads as other characters.
    let sql_text = columns.iter().flat_map(|(n, t)| [n, t]).chain([&m.value_expr])
        .chain(m.key_expr.iter()).chain(m.filter_expr.iter());
    if !encoding_passthrough() && sql_text.into_iter().any(|t| !t.is_ascii()) {
        return Err(format!(
            "mapping {:?} or its table has non-ASCII names or expressions, which cannot be \
             rendered on a database whose encoding is not UTF-8",
            m.name
        ));
    }
    let sql = render_query(
        columns,
        &m.value_expr,
        m.key_expr.as_deref(),
        m.filter_expr.as_deref(),
    );
    let (owner_oid, _, _) = owner_role(m)?;

    // Save/restore user & security context around `atomically` because a Postgres ERROR
    // longjmp inside the savepoint skips Rust Drop and subtransaction rollback does not
    // restore SetUserIdAndSecContext.
    let mut saved_user = pg_sys::InvalidOid;
    let mut saved_ctx = 0;
    unsafe { pg_sys::GetUserIdAndSecContext(&mut saved_user, &mut saved_ctx) };

    // In a savepoint: uncontained, one bad row aborts the whole worker transaction.
    let rendered = crate::dbtx::atomically(
        || {
            Spi::run("SET LOCAL statement_timeout = '30s'").map_err(|e| e.to_string())?;
            // The query reads the change, not the table, so Postgres checks nothing. All
            // columns, as `render_check` needs: the change carries every one of them. By OID,
            // since a change outlives its table's name.
            if let Some(relid) = relid {
                if let Some(why) = source_refused(owner_oid, relid.into(), &m.source)? {
                    return Err(why);
                }
            }
            settings_contained(|| {
                let _as_owner = AsRole::enter(owner_oid);
                Spi::connect(|client| {
                    let rows = client.select(&sql, None, &[ServerText(changes).into()])?;
                    let mut out = Vec::new();
                    for r in rows {
                        out.push((utf8(r.get::<Utf8Text>(1)?), utf8(r.get::<Utf8Text>(2)?)));
                    }
                    Ok::<_, pgrx::spi::Error>(out)
                })
                .map_err(|e| e.to_string())
            })
        },
        |caught| caught.to_string(),
    );
    unsafe { pg_sys::SetUserIdAndSecContext(saved_user, saved_ctx) };
    let rendered = rendered?;

    // Checked here, so an oversize record fails as a render and takes the per-change retry.
    let mut total = 0usize;
    for (key, value) in &rendered {
        let size = key.as_ref().map_or(0, |k| k.len()) + value.as_ref().map_or(0, |v| v.len());
        if size > MAX_RECORD_BYTES {
            return Err(format!(
                "rendered record is {size} bytes, over the {MAX_RECORD_BYTES}-byte limit"
            ));
        }
        total += size;
        if total > MAX_DRAIN_BYTES {
            return Err(format!(
                "this batch renders more than the {MAX_DRAIN_BYTES}-byte drain limit"
            ));
        }
    }
    Ok(rendered)
}

/// Render all, then append all: an append holds its partition lock until commit and must not span renders.
fn render_and_produce(
    m: &Mapping,
    relid: Option<u32>,
    columns: &[(String, String)],
    changes: &str,
) -> Result<(usize, Appended), String> {
    let Some((target, rendered)) = render_phase(m, relid, columns, changes)? else {
        return Ok((0, Appended::new()));
    };

    if let Err(e) = Spi::run("SET LOCAL lock_timeout = '2s'") {
        return Err(e.to_string());
    }

    // Checked before the first append: a failure after it would dead-letter the batch and
    // duplicate records on replay. The mapping waits here until the partition is served again.
    for (key, _) in &rendered {
        let p = partition_for(&target, key.as_deref());
        crate::storage::fence::check(target.topic_id, p)
            .map_err(|e| format!("{} partition {p}: {e}", m.topic))?;
    }

    let mut n = 0;
    let mut partitions = Appended::new();
    for (key, value) in rendered {
        match produce_rendered(&target, key.as_deref(), value.as_deref()) {
            Ok(p) => {
                partitions.insert((target.topic_id, p));
                n += 1;
            }
            Err(e) if n == 0 => return Err(e),
            Err(e) => {
                log!(
                    "kafgres: WARNING: CDC mapping {:?} appended {n} of its rendered record(s)                  and then failed: {e}. The slot advances past this batch and every change                  in it goes to kafgres_cdc_errors — on the segment engine the {n} already                  appended cannot be withdrawn, so replaying the dead letters duplicates them.",
                    m.name
                );
                for one in split_changes(changes)? {
                    dead_letter(m, &one, &format!("partial append after {n} record(s): {e}"));
                }
                return Ok((n, partitions));
            }
        }
    }
    Ok((n, partitions))
}

/// Render without appending; `None` means the changes were dead-lettered and the drain carries on.
fn render_phase(
    m: &Mapping,
    relid: Option<u32>,
    columns: &[(String, String)],
    changes: &str,
) -> Result<Option<(Target, Vec<(Option<String>, Option<String>)>)>, String> {
    let resolved = owner_role(m).and_then(|(_, owner_name, owner_is_super)| {
        resolve_topic(&m.topic).and_then(|t| {
            // Checked on every render, so revoking the owner's WRITE stops the mapping as it
            // would stop the owner's own produce.
            match crate::acl::role_may(crate::acl::Operation::Write, &owner_name, owner_is_super, "localhost", &m.topic) {
                Ok(true) => Ok(t),
                Ok(false) => Err(format!("User:{owner_name} is not allowed to write topic {:?}", m.topic)),
                Err(e) => Err(format!("could not read kafgres_acls: {e}")),
            }
        })
    });
    let target = match resolved {
        Ok(t) => t,
        Err(e) => {
            if m.on_error == "stall" {
                return Err(e);
            }
            log!("kafgres: CDC mapping {:?}: {e}", m.name);
            for one in split_changes(changes)? {
                dead_letter(m, &one, &e);
            }
            return Ok(None);
        }
    };

    let rendered = match render(m, relid, columns, changes) {
        Ok(rendered) => rendered,
        // One set-based query cannot say which change raised; retry one at a time to divert only the offender.
        Err(batch_err) => {
            if m.on_error == "stall" {
                return Err(batch_err);
            }
            let mut out: Vec<(Option<String>, Option<String>)> = Vec::new();
            let mut held = 0usize;
            for one in split_changes(changes)? {
                match render(m, relid, columns, &one) {
                    Ok(rows) => {
                        held += rows
                            .iter()
                            .map(|(k, v)| {
                                k.as_ref().map_or(0, |k| k.len())
                                    + v.as_ref().map_or(0, |v| v.len())
                            })
                            .sum::<usize>();
                        if held > MAX_DRAIN_BYTES {
                            return Err(format!(
                                "this batch renders more than the {MAX_DRAIN_BYTES}-byte \
                                 drain limit even one change at a time"
                            ));
                        }
                        out.extend(rows);
                    }
                    Err(e) => {
                        log!("kafgres: CDC mapping {:?}: {e}", m.name);
                        dead_letter(m, &one, &e);
                    }
                }
            }
            out
        }
    };

    Ok(Some((target, rendered)))
}

struct Target {
    topic: String,
    topic_id: u32,
    partitions: i32,
}

fn resolve_topic(topic: &str) -> Result<Target, String> {
    let topic_id: i32 = read_one(
        "SELECT (SELECT topic_id::int FROM kafgres_topics WHERE name = $1)",
        &[ServerText(topic).into()],
    )?
    .ok_or_else(|| format!("no such topic {topic:?}"))?;

    let partitions: i32 = read_one(
        "SELECT (SELECT count(*)::int FROM kafgres_partitions WHERE topic_id = $1::oid)",
        &[topic_id.into()],
    )?
    .unwrap_or(0);
    if partitions <= 0 {
        return Err(format!("topic {topic:?} has no partitions"));
    }

    Ok(Target {
        topic: topic.to_string(),
        topic_id: topic_id as u32,
        partitions,
    })
}

fn split_changes(changes: &str) -> Result<Vec<String>, String> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT jsonb_build_array(e)::text FROM jsonb_array_elements($1::jsonb) AS e",
            None,
            &[ServerText(changes).into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let Some(v) = utf8(r.get::<Utf8Text>(1)?) {
                out.push(v);
            }
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| e.to_string())
}

fn dead_letter(m: &Mapping, one: &str, err: &str) {
    let stored = Spi::run_with_args(
        "INSERT INTO kafgres_cdc_errors (mapping_name, lsn, change, error)
         SELECT $1, (e->>'lsn')::pg_lsn, e->'ch', $3
           FROM jsonb_array_elements($2::jsonb) AS e",
        &[ServerText(&m.name).into(), ServerText(one).into(), ServerText(err).into()],
    );
    if let Err(e) = stored {
        log!("kafgres: could not dead-letter a change for mapping {:?}: {e}", m.name);
    }
}

/// Same murmur2 as `kafgres_produce()`, so a key lands on one partition on either write path.
fn partition_for(target: &Target, key: Option<&str>) -> i32 {
    match key {
        Some(k) => (crate::produce_sql::murmur2(k.as_bytes()) & 0x7fff_ffff) % target.partitions,
        None => 0,
    }
}

/// Plain `append`, not the pending+marker path: there is no caller transaction to tie visibility to.
fn produce_rendered(target: &Target, key: Option<&str>, value: Option<&str>) -> Result<i32, String> {
    use crate::storage::RawBatch;
    use kafgres_codec::records::{build_batch, NewRecord, RecordBatch};

    let partition = partition_for(target, key);

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let bytes = build_batch(&[NewRecord {
        key: key.map(|k| k.as_bytes().to_vec()),
        value: value.map(|v| v.as_bytes().to_vec()),
        timestamp: now,
    }]);
    let view =
        RecordBatch::new(bytes.clone()).map_err(|e| format!("built an invalid batch: {e:?}"))?;
    let raw = RawBatch {
        bytes: bytes.to_vec(),
        record_count: view.record_count(),
        last_offset_delta: view.last_offset_delta(),
        max_timestamp: view.max_timestamp(),
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        is_transactional: false,
        is_control: false,
    };

    let mut store = crate::storage::open();
    store
        .append(target.topic_id, partition, raw, None)
        .map_err(|e| format!("appending to {:?}/{partition}: {e}", target.topic))?;
    Ok(partition)
}

/// Call as the first statement of a transaction: slot creation is refused in one that has written.
#[pg_extern]
#[search_path(pg_catalog, @extschema@, pg_temp)]
fn kafgres_cdc_create_slot() -> bool {
    match ensure_slot() {
        Ok(created) => created,
        Err(e) => error!("kafgres: {e}"),
    }
}

/// Wait until the slot is ready to capture: "slot ready", or "slot not ready" once
/// `timeout_ms` passes. The slot is created by `kafgres_add_mapping`, or by the worker once
/// the transactions it waits on finish. Creates nothing itself.
#[pg_extern]
fn kafgres_slot_ready(timeout_ms: default!(i32, 120000)) -> &'static str {
    // The slot waits for this transaction, and its mapping is not visible to the worker yet.
    if has_xid().unwrap_or_else(|e| error!("kafgres: {e}")) && !slot_built() {
        warning!(
            "kafgres: the slot cannot be ready before this transaction ends, since it has \
             written; call kafgres_slot_ready() after it commits"
        );
        return "slot not ready";
    }
    let within = std::time::Duration::from_millis(timeout_ms.max(0) as u64);
    if poll(within, std::time::Duration::from_millis(100), slot_built) {
        "slot ready"
    } else {
        "slot not ready"
    }
}

/// If an enabled mapping remains, the worker recreates the slot; changes in between are not replayed.
#[pg_extern]
fn kafgres_cdc_drop_slot() -> bool {
    if !slot_exists() {
        return false;
    }
    Spi::run_with_args("SELECT pg_drop_replication_slot($1)", &[SLOT.into()])
        .unwrap_or_else(|e| error!("kafgres: {e}"));
    true
}

/// Do not call in a transaction you might roll back: the slot advance is not transactional,
#[pg_extern]
fn kafgres_cdc_drain(max_changes: default!(i32, 10000)) -> i64 {
    // Before the slot is read: an ERROR later would come after changes were consumed.
    crate::server::wait_for_epochs();
    match drain_once(max_changes) {
        Ok(n) => n as i64,
        Err(e) => error!("kafgres: {e}"),
    }
}

#[pg_extern]
fn kafgres_cdc_status() -> TableIterator<
    'static,
    (
        name!(slot, Option<String>),
        name!(active, Option<bool>),
        name!(confirmed_flush_lsn, Option<String>),
        name!(retained_bytes, Option<i64>),
        name!(mappings, Option<i64>),
        name!(dead_lettered, Option<i64>),
    ),
> {
    let row = Spi::connect(|client| {
        let rows = client.select(
            "SELECT s.slot_name::text, s.active, s.confirmed_flush_lsn::text,
                    CASE WHEN pg_is_in_recovery() THEN NULL
                         ELSE pg_wal_lsn_diff(pg_current_wal_lsn(),
                                              s.confirmed_flush_lsn)::bigint END,
                    (SELECT count(*) FROM kafgres_cdc_mappings WHERE enabled),
                    (SELECT count(*) FROM kafgres_cdc_errors)
               FROM pg_replication_slots s WHERE s.slot_name = $1",
            Some(1),
            &[SLOT.into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<String>(1)?,
                r.get::<bool>(2)?,
                r.get::<String>(3)?,
                r.get::<i64>(4)?,
                r.get::<i64>(5)?,
                r.get::<i64>(6)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .unwrap_or_else(|e| error!("kafgres: {e}"));
    TableIterator::new(row)
}

// Snapshot rows are synthesised into the plugin's shape (`op` of `R`) and rendered like live changes.
fn snapshot_batch_rows() -> i32 {
    crate::cdc_snapshot_batch_rows()
}

struct SnapshotState {
    name: String,
    source: String,
    cursor: Option<String>,
}

fn pending_snapshots() -> Result<Vec<SnapshotState>, String> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT mapping_name, source_table, snapshot_cursor::text
               FROM kafgres_cdc_mappings
              WHERE enabled AND snapshot IN ('pending', 'running')
              ORDER BY mapping_name",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(SnapshotState {
                name: utf8(r.get::<Utf8Text>(1)?).unwrap_or_default(),
                source: utf8(r.get::<Utf8Text>(2)?).unwrap_or_default(),
                cursor: utf8(r.get::<Utf8Text>(3)?),
            });
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| e.to_string())
}

fn primary_key_of(source: &str) -> Result<Vec<(String, String)>, String> {
    if source == TRANSACTION_SOURCE {
        return Err(format!(
            "{TRANSACTION_SOURCE} is a stream of commits, not a table — there is no prior \
             state to snapshot, and the transactions that already happened are not \
             reconstructable from anything this broker keeps"
        ));
    }
    let qualified = qualified(source);
    let cols: Vec<(String, String)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod)
               FROM pg_index i
               JOIN pg_attribute a
                 ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
              WHERE i.indrelid = $1::regclass AND i.indisprimary
              ORDER BY array_position(i.indkey::int2[], a.attnum)",
            None,
            &[ServerText(&qualified).into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let (Some(n), Some(t)) = (utf8(r.get::<Utf8Text>(1)?), utf8(r.get::<Utf8Text>(2)?)) {
                out.push((n, t));
            }
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| e.to_string())?;
    if cols.is_empty() {
        return Err(format!(
            "{source} has no primary key, so a snapshot has no stable order to resume from; \
             add one, or leave this mapping to stream changes only"
        ));
    }
    Ok(cols)
}

fn shape_of(source: &str) -> Result<Vec<(String, String)>, String> {
    let qualified = qualified(source);
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT attname::text, format_type(atttypid, atttypmod)
               FROM pg_attribute
              WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped
              ORDER BY attnum",
            None,
            &[ServerText(&qualified).into()],
        )?;
        let mut out = Vec::new();
        for r in rows {
            if let (Some(n), Some(t)) = (utf8(r.get::<Utf8Text>(1)?), utf8(r.get::<Utf8Text>(2)?)) {
                out.push((n, t));
            }
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .map_err(|e| e.to_string())
}

/// Values are each column's text output, like the plugin emits; `to_jsonb(t)` would lose `numeric` digits.
fn snapshot_page(
    source: &str,
    pk: &[(String, String)],
    shape: &[(String, String)],
    cursor: Option<&str>,
    limit: i32,
) -> Result<(String, Option<String>, i64), String> {
    let qualified = qualified(source);

    let order: Vec<String> = pk.iter().map(|(n, _)| quote_ident(n)).collect();
    let order_asc = order.join(", ");
    let order_desc: Vec<String> = order.iter().map(|c| format!("{c} DESC")).collect();

    let after = match cursor {
        None => String::new(),
        Some(_) => {
            let lhs = order_asc.clone();
            let rhs: Vec<String> = pk
                .iter()
                .enumerate()
                .map(|(i, (_, ty))| format!("($1::jsonb ->> {i})::{ty}"))
                .collect();
            format!("WHERE ({lhs}) > ({})", rhs.join(", "))
        }
    };

    let text_pairs: Vec<String> = shape
        .iter()
        .map(|(n, _)| format!("{}, {}::text", sql_literal(n), quote_ident(n)))
        .collect();
    let pk_text: Vec<String> = pk.iter().map(|(n, _)| format!("{}::text", quote_ident(n))).collect();

    let sql = format!(
        "WITH page AS (SELECT * FROM {qualified} {after} ORDER BY {order_asc} LIMIT {limit})
         SELECT
           (SELECT coalesce(jsonb_agg(e ORDER BY ord), '[]'::jsonb)::text
              FROM (SELECT row_number() OVER (ORDER BY {order_asc}) AS ord,
                           jsonb_build_object(
                             'lsn', '0/0',
                             'ch', jsonb_build_object(
                                     'op', 'R',
                                     -- No transaction and no commit: a snapshot row is a
                                     -- read, not a change. Absent rather than zeroed, so a
                                     -- mapping that groups by `xid` groups nothing here
                                     -- instead of putting every snapshot row in one
                                     -- fictitious transaction 0.
                                     'xid', NULL,
                                     'ts', NULL,
                                     'new', jsonb_build_object({pairs}),
                                     'old', NULL)) AS e
                      FROM page) s),
           (SELECT jsonb_build_array({pk_text})::text
              FROM page ORDER BY {desc} LIMIT 1),
           (SELECT count(*) FROM page)",
        pairs = text_pairs.join(", "),
        pk_text = pk_text.join(", "),
        desc = order_desc.join(", "),
    );

    Spi::connect(|client| {
        let rows = if cursor.is_some() {
            client.select(&sql, None, &[cursor.map(ServerText).into()])?
        } else {
            client.select(&sql, None, &[])?
        };
        for r in rows {
            return Ok::<_, pgrx::spi::Error>((
                utf8(r.get::<Utf8Text>(1)?).unwrap_or_else(|| "[]".into()),
                utf8(r.get::<Utf8Text>(2)?),
                r.get::<i64>(3)?.unwrap_or(0),
            ));
        }
        Ok(("[]".to_string(), None, 0))
    })
    .map_err(|e| e.to_string())
}

enum Step {
    More,
    Done,
    /// The mapping skips errors and its snapshot cannot be read; holds the reason.
    Abandoned(String),
}

/// Why a snapshot cannot run until someone steps in, as opposed to a failure worth retrying.
fn snapshot_refused(m: &Mapping) -> Result<Option<String>, String> {
    let owner = match owner_role(m) {
        Ok((oid, _, _)) => oid,
        Err(e) => return Ok(Some(e)),
    };
    let table = qualified(&m.source);
    let Some(relid) = read_one::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regclass($1)::oid",
        &[ServerText(&table).into()],
    )?
    else {
        return Ok(Some(format!("table {} does not exist", m.source)));
    };
    if let Some(why) = source_refused(owner, relid, &m.source)? {
        return Ok(Some(why));
    }
    Ok(primary_key_of(&m.source).err())
}

fn abandon_snapshot(m: &Mapping, why: &str) -> Result<(), String> {
    dead_letter(m, r#"[{"lsn":"0/0","ch":{"op":"R"}}]"#, &format!("snapshot abandoned: {why}"));
    Spi::run_with_args(
        "UPDATE kafgres_cdc_mappings SET snapshot = 'failed', snapshot_finished_at = now()
          WHERE mapping_name = $1",
        &[ServerText(&m.name).into()],
    )
    .map_err(|e| e.to_string())
}

fn snapshot_step(st: &SnapshotState, limit: i32) -> Result<Step, String> {
    let m = load_mapping(&st.name)?
        .ok_or_else(|| format!("mapping {:?} disappeared mid-snapshot", st.name))?;
    if let Some(why) = snapshot_refused(&m)? {
        if m.on_error == "stall" {
            return Err(why);
        }
        abandon_snapshot(&m, &why)?;
        return Ok(Step::Abandoned(why));
    }
    let (owner_oid, _, _) = owner_role(&m)?;
    let pk = primary_key_of(&st.source)?;
    let shape = shape_of(&st.source)?;
    let mut saved_user = pg_sys::InvalidOid;
    let mut saved_ctx = 0;
    unsafe { pg_sys::GetUserIdAndSecContext(&mut saved_user, &mut saved_ctx) };
    let page = crate::dbtx::atomically(
        || {
            settings_contained(|| {
                let _as_owner = AsRole::enter(owner_oid);
                snapshot_page(&st.source, &pk, &shape, st.cursor.as_deref(), limit)
            })
        },
        |caught| caught.to_string(),
    );
    unsafe { pg_sys::SetUserIdAndSecContext(saved_user, saved_ctx) };
    let (changes, last, n) = page?;

    let appended = if n > 0 { render_and_produce(&m, None, &shape, &changes)?.1 } else { Appended::new() };

    // Short page means end of table: a full page ending at the last row looks like one with more behind it.
    let done = n < limit as i64;
    let mut store = crate::storage::open();
    // Durable before the snapshot cursor moves past these rows.
    sync_then(
        &appended,
        |topic, partition| store.sync_partition(topic, partition).map_err(|e| e.to_string()),
        || {
            Spi::run_with_args(
                "UPDATE kafgres_cdc_mappings
                    SET snapshot = CASE WHEN $3 THEN 'done' ELSE 'running' END,
                        snapshot_cursor = COALESCE($2::jsonb, snapshot_cursor),
                        snapshot_rows = snapshot_rows + $4,
                        snapshot_started_at = COALESCE(snapshot_started_at, now()),
                        snapshot_finished_at = CASE WHEN $3 THEN now() ELSE NULL END
                  WHERE mapping_name = $1",
                &[ServerText(&st.name).into(), last.as_deref().map(ServerText).into(), done.into(), n.into()],
            )
            .map_err(|e| e.to_string())?;
            Ok(if done { Step::Done } else { Step::More })
        },
    )
}

fn load_mapping(name: &str) -> Result<Option<Mapping>, String> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT mapping_name, source_table, topic, value_expr, key_expr, filter_expr, on_error, owner::oid
               FROM kafgres_cdc_mappings WHERE mapping_name = $1",
            Some(1),
            &[ServerText(name).into()],
        )?;
        for r in rows {
            return Ok::<_, pgrx::spi::Error>(Some(Mapping {
                name: utf8(r.get::<Utf8Text>(1)?).unwrap_or_default(),
                source: utf8(r.get::<Utf8Text>(2)?).unwrap_or_default(),
                topic: utf8(r.get::<Utf8Text>(3)?).unwrap_or_default(),
                value_expr: utf8(r.get::<Utf8Text>(4)?).unwrap_or_default(),
                key_expr: utf8(r.get::<Utf8Text>(5)?),
                filter_expr: utf8(r.get::<Utf8Text>(6)?),
                on_error: utf8(r.get::<Utf8Text>(7)?).unwrap_or_else(|| "skip".into()),
                owner: r.get::<pg_sys::Oid>(8)?,
                delivered: None,
                snapshotting: false,
            }));
        }
        Ok(None)
    })
    .map_err(|e| e.to_string())
}

/// The drain is held while a snapshot makes progress, so a change cannot land before that key's older snapshot row.
pub fn snapshot_outstanding() -> bool {
    Spi::get_one::<i64>(
        "SELECT (SELECT count(*) FROM kafgres_cdc_mappings
                  WHERE enabled AND snapshot IN ('pending', 'running'))",
    )
    .ok()
    .flatten()
    .unwrap_or(0)
        > 0
}

/// One step of the first snapshot that can take one. False when none can, and the drain may
/// run: it holds back only the mappings still waiting for theirs.
pub fn snapshot_worker() -> Result<bool, String> {
    use pgrx::bgworkers::BackgroundWorker;

    let pending = BackgroundWorker::transaction(std::panic::AssertUnwindSafe(|| {
        crate::dbtx::atomically(pending_snapshots, |caught| caught.to_string())
    }))?;
    let limit = snapshot_batch_rows();
    for st in pending {
        let name = st.name.clone();
        let stepped = BackgroundWorker::transaction(std::panic::AssertUnwindSafe(|| {
            crate::dbtx::atomically(|| snapshot_step(&st, limit), |caught| caught.to_string())
        }));
        match stepped {
            Ok(Step::Done) => log!("kafgres: CDC snapshot of mapping {name:?} complete"),
            Ok(Step::More) => {}
            Ok(Step::Abandoned(why)) => log!(
                "kafgres: WARNING: CDC snapshot of mapping {name:?} abandoned: {why}. Once that \
                 is fixed, start it again with kafgres_snapshot_mapping()"
            ),
            Err(e) => {
                log!("kafgres: CDC snapshot of mapping {name:?} paused: {e}");
                continue;
            }
        }
        return Ok(true);
    }
    Ok(false)
}

#[pg_extern]
#[search_path(pg_catalog, @extschema@, pg_temp)]
fn kafgres_snapshot_mapping(mapping_name: &str) -> bool {
    let caller_oid = unsafe { pg_sys::GetUserId() };
    let caller_is_super = unsafe { pg_sys::superuser() };
    let _owner_ctx = crate::acl::AsBootstrapSuperuser::enter();
    let Some(m) = load_mapping(mapping_name).unwrap_or_else(|e| error!("kafgres: {e}")) else {
        error!("kafgres: no such mapping {mapping_name:?}");
    };
    if !caller_is_super {
        refuse_unless_owner(mapping_name, caller_oid);
    }
    primary_key_of(&m.source).unwrap_or_else(|e| error!("kafgres: {e}"));

    let marked = rows_changed(
        "UPDATE kafgres_cdc_mappings
            SET snapshot = 'pending', snapshot_cursor = NULL, snapshot_rows = 0,
                snapshot_started_at = NULL, snapshot_finished_at = NULL
          WHERE mapping_name = $1 AND ($2 OR owner = $3)
         RETURNING 1",
        &[mapping_name.into(), caller_is_super.into(), caller_oid.into()],
    );
    if marked == 0 {
        refuse_changed_owner(mapping_name);
    }
    true
}

#[pg_extern]
fn kafgres_cdc_snapshots() -> TableIterator<
    'static,
    (
        name!(mapping_name, Option<Utf8Text>),
        name!(source_table, Option<Utf8Text>),
        name!(state, Option<Utf8Text>),
        name!(rows_emitted, Option<i64>),
        name!(cursor, Option<Utf8Text>),
        name!(started_at, Option<pgrx::datum::TimestampWithTimeZone>),
        name!(finished_at, Option<pgrx::datum::TimestampWithTimeZone>),
    ),
> {
    let rows = Spi::connect(|client| {
        let rows = client.select(
            "SELECT mapping_name, source_table, snapshot, snapshot_rows,
                    snapshot_cursor::text, snapshot_started_at, snapshot_finished_at
               FROM kafgres_cdc_mappings
              WHERE snapshot <> 'none'
              ORDER BY mapping_name",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<Utf8Text>(1)?,
                r.get::<Utf8Text>(2)?,
                r.get::<Utf8Text>(3)?,
                r.get::<i64>(4)?,
                r.get::<Utf8Text>(5)?,
                r.get::<pgrx::datum::TimestampWithTimeZone>(6)?,
                r.get::<pgrx::datum::TimestampWithTimeZone>(7)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })
    .unwrap_or_else(|e| error!("kafgres: {e}"));
    TableIterator::new(rows)
}

#[pg_extern]
fn kafgres_cdc_snapshot(max_batches: default!(i32, 10_000)) -> i64 {
    crate::server::wait_for_epochs();
    let limit = snapshot_batch_rows();
    let mut total = 0i64;
    for _ in 0..max_batches.max(1) {
        let pending = pending_snapshots().unwrap_or_else(|e| error!("kafgres: {e}"));
        let Some(st) = pending.into_iter().next() else { break };
        let before = Spi::get_one_with_args::<i64>(
            "SELECT (SELECT snapshot_rows FROM kafgres_cdc_mappings WHERE mapping_name = $1)",
            &[ServerText(&st.name).into()],
        )
        .ok()
        .flatten()
        .unwrap_or(0);
        let step = snapshot_step(&st, limit).unwrap_or_else(|e| error!("kafgres: {e}"));
        let after = Spi::get_one_with_args::<i64>(
            "SELECT (SELECT snapshot_rows FROM kafgres_cdc_mappings WHERE mapping_name = $1)",
            &[ServerText(&st.name).into()],
        )
        .ok()
        .flatten()
        .unwrap_or(0);
        total += after - before;
        match step {
            Step::More => {}
            Step::Done => break,
            Step::Abandoned(why) => {
                warning!("kafgres: snapshot of mapping {:?} abandoned: {why}", st.name);
                break;
            }
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_lsn_round_trips_through_its_text_form() {
        for lsn in [0u64, 0x162B350, 0x1_0000_0000, 0xABCD_0000_0012_3456] {
            assert_eq!(parse_lsn(&format_lsn(lsn)), Some(lsn));
        }
        assert_eq!(parse_lsn("0/162B350"), Some(0x162B350));
        assert_eq!(parse_lsn("not an lsn"), None);
    }

    #[test]
    fn every_partition_is_synced_before_the_slot_may_move() {
        let appended: std::collections::BTreeSet<(u32, i32)> = [(2, 0), (2, 1), (5, 0)].into();
        let events = std::cell::RefCell::new(Vec::new());
        let done = sync_then(
            &appended,
            |t, p| {
                events.borrow_mut().push(format!("sync {t}/{p}"));
                Ok(())
            },
            || {
                events.borrow_mut().push("advance".to_string());
                Ok(())
            },
        );
        assert!(done.is_ok());
        assert_eq!(*events.borrow(), ["sync 2/0", "sync 2/1", "sync 5/0", "advance"]);
    }

    #[test]
    fn a_failed_sync_does_not_advance() {
        let appended: std::collections::BTreeSet<(u32, i32)> = [(2, 0), (2, 1)].into();
        let advanced = std::cell::Cell::new(false);
        let done = sync_then(
            &appended,
            |_, p| if p == 0 { Err("EIO".to_string()) } else { Ok(()) },
            || {
                advanced.set(true);
                Ok(())
            },
        );
        assert!(done.unwrap_err().contains("EIO"));
        assert!(!advanced.get(), "the slot advanced past records that are not durable");
    }

    #[test]
    fn a_stopped_mapping_holds_the_slot_before_its_transaction() {
        assert_eq!(advance_target(Some(900), &[]), Some(900));
        assert_eq!(advance_target(Some(900), &[Some(400), Some(300)]), Some(300));
        assert_eq!(advance_target(Some(900), &[Some(400), None]), None);
    }

    fn run_of(body: &str, ends: Vec<(Pos, Option<u64>, usize)>) -> Run {
        Run { cols: "[]".into(), relid: None, body: body.into(), hold: None, last: ends.last().unwrap().0, ends }
    }

    #[test]
    fn a_run_splits_into_its_transactions() {
        let run = run_of(
            r#"[{"a":1},{"a":2},{"a":3}"#,
            vec![((10, 2), None, 16), ((30, 1), Some(10), 24)],
        );
        let parts = transactions(&run);
        assert_eq!(parts[0], (None, (10, 2), r#"[{"a":1},{"a":2}]"#.to_string()));
        assert_eq!(parts[1], (Some(10), (30, 1), r#"[{"a":3}]"#.to_string()));
    }

    #[test]
    fn a_summary_run_is_cut_at_the_earliest_stopped_transaction() {
        let ends = vec![((10, 0), None, 5), ((20, 0), Some(10), 9), ((30, 0), Some(20), 13)];
        // Stopped at the third transaction, the slot is held at the second's end.
        assert_eq!(deliverable(&ends, Some(20)).map(|e| e.0), Some((20, 0)));
        // Stopped at the first: nothing precedes it.
        assert_eq!(deliverable(&ends, None), None);
        // Held before the first transaction's end.
        assert_eq!(deliverable(&ends, Some(5)), None);
    }

    #[test]
    fn a_plugin_row_yields_its_routing_fields() {
        let h: Head = serde_json::from_str(
            r#"{"v":3,"op":"U","xid":7,"ts":5,"schema":"public","table":"t\"x","relid":16400,
                "cols":[["id","integer"],["b","text"]],"new":{"id":"1"},"old":null}"#,
        )
        .unwrap();
        assert_eq!(h.op, "U");
        assert_eq!(h.table.as_deref(), Some("t\"x"));
        assert_eq!(h.relid, Some(16400));
        let cols: Vec<(String, String)> = serde_json::from_str(h.cols.unwrap().get()).unwrap();
        assert_eq!(cols[1], ("b".to_string(), "text".to_string()));
        let b: Head = serde_json::from_str(r#"{"v":2,"op":"B","xid":7,"end":4294967296}"#).unwrap();
        assert_eq!(b.end, Some(1 << 32));
    }
}
