# Producing records

There are three ways to get a record into a topic. They are not interchangeable, and
choosing between them is the main design decision when wiring an application to
kafgres.

| Path | Who writes it | Event shape | Commit-path cost |
|---|---|---|---|
| Wire Produce (API key 0) | a Kafka client | whatever the client sends | none |
| `kafgres_produce()` | application SQL, in its own transaction | application-authored | one marker row, one fsync per partition |
| CDC mapping | derived from the WAL | defined by a SQL mapping | none |

## `kafgres_produce()`

```sql
BEGIN;
  INSERT INTO orders (id, customer_id, total) VALUES (...);
  SELECT kafgres_produce('order-events', 'OrderCreated',
                         jsonb_build_object(...)::text);
COMMIT;
```

`kafgres_produce(topic text, key text, value text)` returns `bigint`, the offset the
record was assigned. `key` and `value` are `text`, so a `jsonb` payload is passed as
`jsonb_build_object(...)::text`; either may be `NULL`.

The record is visible to `read_committed` consumers exactly when the transaction
commits, and never if it rolls back. This is the only produce path that can promise the
event reflects what the transaction saw, because it runs inside the transaction.

Consume with `isolation.level=read_committed`. Most clients, the Java client and
`kafka-console-consumer` included, default to `read_uncommitted`, which also returns
records whose transaction rolled back, as it does for an aborted Kafka transaction.

Before the transaction commits, the partitions it produced to are fsynced, whatever
`kafgres.fsync_before_ack` says, so a commit that survives a power cut keeps its record.
That costs one fsync per partition per transaction; if it fails, the transaction fails.
A transaction that produced cannot be prepared (`PREPARE TRANSACTION`), since the fsync
would not precede its commit; on the segment engine neither can one that dropped a topic.
Right after a server start or crash, a call waits up to 30 seconds for the broker to
recover the log and take its new leader epoch, then fails.

Mechanically, `kafgres_produce()` appends the payload to the log and writes a commit
marker row inside the caller's transaction. Visibility to `read_committed` consumers is
computed from committed markers. Three properties of that mechanism are worth knowing:

- A rolled-back produce leaves its bytes in the log, as Kafka's own aborted transactions
  do. The Fetch response carries an `aborted_transactions` list, and `read_committed`
  clients discard matching records and advance past them. The broker does not withhold
  the batches: Fetch has no way to tell a client to advance past a withheld batch, and a
  client that re-requests the same offset forever looks like a hung consumer.
- Each transaction produces under its own producer id, taken from the transaction's xid.
  Kafka clients drop everything from a producer id at or after an aborted first offset,
  so a shared producer id would let one rollback discard later committed records. The id
  also carries a flag that keeps it apart from the ids Kafka clients are assigned, and the
  number of the server start that produced it, so a transaction id that Postgres hands out
  again after a crash does not share an id with the batch an earlier, lost transaction
  left in the log. For the same reason, when a savepoint that produced is rolled back, the
  rest of the transaction produces under a new producer id derived from the same xid. A
  transaction that rolls back more than 1023 such savepoints (for example a loop of
  `EXCEPTION` blocks that produce and fail) gets an error from further calls. Commit in
  smaller batches instead of rolling back that many times in one transaction.
- The last stable offset is the first offset of the oldest transaction still in flight on
  the partition, so `read_committed` consumers never see records that may yet commit or
  abort. A commit becomes visible once every transaction that produced to the partition
  before it has ended. This holds at any concurrency: the broker reserves room in shared
  memory for one in-flight transaction per Postgres process (`MaxBackends`) on every
  tracked partition, 8 bytes each, so about 4 MB at the default `max_connections` of
  100 and about 33 MB at 1000. `kafgres_produce()` cannot be used in a prepared
  transaction, so prepared transactions need no room.

### Who may produce

A role needs `SELECT` on `kafgres_topics` and `kafgres_partitions` and `INSERT` on
`kafgres_markers`. `kafgres_produce()` checks all of these before it writes anything to the log.
With `kafgres.acls_enabled` on, it also applies `kafgres_acls` to the calling role as
`User:<role>`, with the client's address as the host (`localhost` over a Unix socket).
The role needs `WRITE` on the topic, as a Kafka client would. A Postgres superuser is
not checked against `kafgres_acls`.

```sql
GRANT SELECT ON kafgres_topics, kafgres_partitions TO order_service;
GRANT INSERT ON kafgres_markers TO order_service;
SELECT kafgres_add_acl('User:order_service', 'WRITE', 'TOPIC', 'order-events');
```

Every other kafgres function is administrative and not executable by `PUBLIC` (topic
creation and deletion, ACLs, CDC mappings and slots, retention, archiving, restore
checks, replication), so each needs an explicit `GRANT EXECUTE`. The exceptions are
`kafgres_produce()` itself and the read-only reports: `kafgres_version()`,
`kafgres_kafka_version()`, `kafgres_partition_offsets()`, `kafgres_archive_status()`,
`kafgres_cdc_status()`, `kafgres_cdc_snapshots()`, `kafgres_share_state()` and
`kafgres_follower_lag()`. On an install upgraded from 0.2.0 this takes effect at
`ALTER EXTENSION kafgres UPDATE`.

`kafgres_add_mapping` validates the expressions with the caller's privileges and records
the caller as the mapping's owner. The CDC worker renders each mapping (and any snapshot
of it) under that owner's privileges in a security-restricted context, so revoking
`SELECT` on a source or enrichment table, or `USAGE` on the source's schema, stops
rendering via `on_error`. A mapping writes
to its topic as its owner: with `kafgres.acls_enabled` on, defining one needs `WRITE` on
the topic for `User:<role>` at host `localhost`, as `kafgres_produce()` does, and the worker
checks it again at `localhost` on every render, so revoking it stops the mapping via
`on_error`. Only a mapping's owner or a
superuser can redefine, remove or snapshot it. A superuser who redefines another role's
mapping leaves its owner in place, and the new definition is checked with that owner's
privileges; to change the owner, `UPDATE` the `owner` column. (Redefining a mapping whose
owner is unset or dropped makes the superuser its owner.)

The owner needs `SELECT` on the whole source table, or on every one of its columns. With
column grants, a column added later stops the mapping via `on_error` until it is granted
too.

A mapping is refused, and an existing one stops via `on_error`, when row-level security on
the source table applies to its owner: changes are read from the WAL, which carries every
row whatever the policies say. The owner must be exempt from the policies: the table's owner
(unless the table has `FORCE ROW LEVEL SECURITY`), a role with `BYPASSRLS`, or a superuser.

An unqualified `source_table` is in `public`, and its case is significant. Unqualified names
in the expressions resolve through the database's default `search_path`, not one set for the
role or session that calls `kafgres_add_mapping`, so schema-qualify anything outside it.

Do not grant direct `INSERT`, `UPDATE`, or
`DELETE` on `kafgres_cdc_mappings`; `kafgres_add_mapping` and `kafgres_remove_mapping`
manage the table on the caller's behalf.

A mapping made before owners were recorded (an install upgraded from 0.3.x) has no owner.
It keeps rendering as the bootstrap superuser, as it did before the upgrade, so its
expressions, and any function they call, run with a superuser's rights. The log names each
one when the CDC worker starts, and only a superuser can redefine, remove, snapshot or
preview it. Its expressions do run in the security-restricted context, so one that creates
a temporary table or changes role now fails via `on_error`. Assign the role each should
render as:

```sql
SELECT mapping_name FROM kafgres_cdc_mappings WHERE owner IS NULL;
UPDATE kafgres_cdc_mappings SET owner = 'cdc_admin' WHERE mapping_name = 'orders';
```

Ownership is stored by role OID (`regrole`), so `ALTER ROLE ... RENAME` keeps the mapping
working (with `kafgres.acls_enabled` on, also update `kafgres_acls`, which matches by role
name). Dropping the owner role leaves the mapping with a nonexistent owner, so rendering stops
via `on_error` (dead-lettering to `kafgres_cdc_errors` under `'skip'` so the slot keeps
advancing, or holding the slot under `'stall'`) until a superuser reassigns `owner` with
`UPDATE kafgres_cdc_mappings SET owner = '<role>' WHERE mapping_name = '<name>';` or removes
the mapping.

Until it is reassigned, only a superuser can redefine, remove or snapshot the mapping. Creating the CDC
slot still requires a superuser or a role with the `REPLICATION` attribute. A role without
that still saves its mapping, with a warning, and the CDC worker creates the slot (see
[CDC mappings](#cdc-mappings)). Use `ALTER ROLE ... REPLICATION` for a role that should
create it. `kafgres_slot_ready()` and `kafgres_cdc_create_slot()` are administrative like
the rest.

Each function is granted on its own: a role that may add mappings cannot remove or
snapshot them without these too.

```sql
GRANT EXECUTE ON FUNCTION kafgres_add_mapping(text, text, text, text, text, text) TO cdc_admin;
GRANT EXECUTE ON FUNCTION kafgres_remove_mapping(text) TO cdc_admin;
GRANT EXECUTE ON FUNCTION kafgres_snapshot_mapping(text) TO cdc_admin;
SELECT kafgres_add_acl('User:cdc_admin', 'WRITE', 'TOPIC', 'orders');   -- with kafgres.acls_enabled on
GRANT SELECT ON kafgres_topics TO cdc_admin;
GRANT SELECT ON public.orders TO cdc_admin;   -- each source table it maps (and any enrichment tables)
ALTER ROLE cdc_admin REPLICATION;   -- optional: lets kafgres_add_mapping create the slot itself
```

### Engines

The feature is available on the segment engine and controlled by
`kafgres.allow_transactional_produce`. On the table engine it is not supported: offset assignment there
takes a row lock on the partition, and a SQL caller would hold it for the lifetime of
its own transaction, serializing the partition and queuing wire producers behind
application logic. The segment engine assigns offsets from shared memory, so a SQL
caller holds no lock that other producers need.

## CDC mappings

A mapping copies changes from a table to a topic through the WAL. You register it once.
`kafgres_add_mapping` creates the logical replication slot if it does not exist yet.
Capture starts when the mapping commits: changes committed after that are captured, and
changes other sessions commit while the adding transaction is still open are not, so keep
that transaction short. A slot sees only WAL written after it exists, so call it before the
transaction has written anything, or in a transaction of its own. Creating a slot waits for
every transaction that holds an xid to finish, so the call gives the ones running a second
to finish and usually does not wait on any that take longer (one that takes an xid while the
slot is being built can still hold the call). If the slot cannot be created (such a
transaction is running, the transaction has already written, the role lacks `REPLICATION`
and is not a superuser ([Who may produce](#who-may-produce)), or `wal_level` is not
`logical`), the mapping is saved with a warning and the worker creates the slot later;
changes before then are not captured. If every slot `max_replication_slots` allows is in
use, the call fails and the mapping is not saved. `kafgres_slot_ready()` waits until the slot is ready and returns `slot ready`, or
`slot not ready` if its `timeout_ms` (120 s by default) passes first; a transaction left open
that long keeps the slot from being ready, and the answer says so rather than guessing. In
the transaction that added the mapping it answers at once: `slot ready` if the slot is
already ready, and otherwise `slot not ready`, since the slot cannot be ready before that
transaction ends; then call it again after the commit. Either way, capture still starts at
the commit. `kafgres_cdc_create_slot()` creates the slot and waits, if an enabled, committed
mapping wants one; with none it creates nothing and returns false. The slot stays after the
last `kafgres_remove_mapping`, or a rolled-back `kafgres_add_mapping`; the worker keeps
advancing it, so it holds no WAL while the worker drains. `kafgres_cdc_drop_slot()` drops it.

The examples assume a `public.orders (id int, customer_id int, total numeric, status
text)` table and a `customers (id int, name text, tier text)` lookup table.

```sql
SELECT kafgres_create_topic('order-events', 3);

SELECT kafgres_add_mapping(
    'orders-cdc',       -- mapping name
    'public.orders',    -- source table
    'order-events',     -- topic
    value_expr  => $$ jsonb_build_object(
                        'order_id', new.id,
                        'total',    new.total,
                        'op',       op,
                        'customer', (SELECT jsonb_build_object('name', c.name, 'tier', c.tier)
                                       FROM customers c WHERE c.id = new.customer_id)) $$,
    key_expr    => $$ new.id::text $$,
    filter_expr => $$ new.status = 'placed' AND old.status IS DISTINCT FROM 'placed' $$
);
-- SELECT kafgres_slot_ready();  -- optional: blocks until the CDC slot is ready after the first mapping is added
```

A background worker drains a logical replication slot fed by kafgres's own output
plugin, renders each change through its mappings, and produces the result. Existing rows
can be backfilled into the same topic with `kafgres_snapshot_mapping`, which applies the
same expressions to the table's current contents, so a backfilled record and a streamed
one are identical by construction.

Two settings are required: `wal_level = logical`, and, on a server that has the
setting, `kafgres` in `output_plugin_libraries`. Both are set in the Docker image. When one is missing, the
CDC worker logs a line naming the setting.

`kafgres_preview_mapping(mapping, predicate)` renders a mapping over the source table's
current rows before you enable it. The second argument is a SQL predicate spliced into
the mapping's `WHERE` clause to select the rows to render, e.g.
`kafgres_preview_mapping('orders-cdc', 'new.id = 10')`, not a key or an op. Columns must be
qualified (`new.id`, not `id`), because `old` is in scope too. `op` binds as `I`,
matching what the drain emits. Only the mapping's owner or a superuser can preview it, and
the query, predicate included, runs with the owner's privileges and the `search_path`
described above, as the worker's does. `kafgres_cdc_status()` reports the slot's position and
the WAL it is retaining.

### The mapping is a SQL expression

The mapping's `key`, `value` and `filter` are SQL expressions with `new`, `old` and `op`
bound, not string templates. That matters because string-built JSON loses types and is
injection-prone, and because SQL can do things a template over one row cannot:

- **Enrichment by join.** The `customers` lookup runs in the database, at decode time.
  No separate stream-processing job and no duplicated reference data. Debezium's
  equivalent is a downstream stream-join or a custom SMT that opens its own connection;
  those read current state exactly as this does, so the advantage here is locality, not
  correctness.
- **Real predicates.** `filter` is a SQL boolean, subqueries included.
- **Types.** `jsonb_build_object` produces typed JSON, so a numeric column stays a
  number. No schema registry is needed for a JSON topic.
- **Transition conditions.** `old` makes "only when status becomes placed"
  expressible, which is a domain event rather than a row diff.
- **Masking and redaction** are ordinary expressions.
- **The outbox pattern is one line.** A mapping over an outbox table is
  `value => new.payload, key => new.key`. A mapping's topic is fixed, so an outbox that
  routes by a topic column takes one mapping per topic, each filtered on `new.topic`.

### What a mapping has in scope

| name | value |
|---|---|
| `new` | the changed row, typed through the shape the change carried |
| `old` | its before-image, subject to the table's `REPLICA IDENTITY` |
| `op` | `I`, `U`, `D`, or `R` for a snapshot row |
| `lsn` | the change's WAL position, `pg_lsn` |
| `xid` | the transaction that committed it, `bigint` |
| `commit_ts` | when that transaction committed, `timestamptz` |
| `event_count` | changes in this commit; only on a `kafgres.transaction` mapping |
| `data_collections` | `{"schema.table": n}` counts for this commit; same restriction |
| `toast_unchanged` | `text[]` of columns whose value the change did not carry; see below |

`xid` and `commit_ts` are the same for every change from one commit, which is what lets
a consumer group those changes together. On a snapshot row they are NULL rather than
zeroed: a snapshot row is a read, not a change, and a shared fictitious transaction id
across a backfill is a grouping a downstream consumer would act on.

On a change, `commit_ts` is always present: it rides in the transaction's commit WAL
record, which the plugin reads directly. `track_commit_timestamp` is irrelevant to it —
that setting backs the `pg_xact_commit_timestamp()` SLRU, which kafgres does not read.
Only a snapshot row, above, has none.

The values in `new` and `old` are exact as of the change; the WAL carries the new tuple
and `REPLICA IDENTITY FULL` carries the before-image. One exception: an `UPDATE` that
leaves a TOASTed column (a large value stored out of line) untouched logs only a pointer
to it, not the value. Under `REPLICA IDENTITY FULL` the value is taken from the
before-image, so the record is exact and matches a snapshot of the row. Otherwise the
value is unavailable: `new.col` reads NULL and `toast_unchanged` lists the column, so
`'body' = ANY(toast_unchanged)` tells it from a real NULL. A mapping that reads a large
column from updates should use `REPLICA IDENTITY FULL` on its table, or skip the field
when it is listed; treating the NULL as the value puts a wrong latest value on a
compacted topic.

### The one caveat: joins read current state

An enrichment query runs when the change is rendered, after commit, and sees the tables
as they are now, not as they were when the change happened. If a customer's tier changes
between the order insert and the decode, the event carries the new tier against the old
order. Postgres cannot evaluate a query as of an arbitrary past LSN.

This is acceptable, and useful, for slowly-changing reference data: product names, tier
labels, tenant metadata. It is wrong when the event must reflect the transaction's own
snapshot. That case is what `kafgres_produce()` is for, and the two paths are
complementary for exactly this reason.

Delivery is at-least-once. The drain peeks changes from the slot, produces them, makes
the partitions it appended to durable (an fsync on the segment engine, whatever
`kafgres.fsync_before_ack` says), records how far each mapping got, then advances the
slot. A crash between steps replays the changes instead of losing them. In the CDC
worker, a crash after the positions are recorded and before the slot advances replays
nothing twice: each mapping skips what it recorded. `kafgres_cdc_drain()` records them in
the caller's transaction, so a crash before that commits can replay. Advancing the slot is
not transactional, though: call `kafgres_cdc_drain()` inside a transaction you then roll
back and the slot has moved on. On the table engine the records and positions roll back
with it, so those changes are lost. Call it where a rollback does not follow, or leave the
draining to the CDC worker. A failed fsync leaves the slot where it was. Unmapped write traffic never accumulates: the slot advances
past every change it peeked, mapped or not.

A large transaction is rendered in chunks, in commit order, and the slot advances only
once the last chunk is produced. The peeked changes wait in a temporary file on the
server while they render. `kafgres.cdc_chunk_bytes` is one budget for the decoded changes
buffered by all mappings together; past it, the largest buffer renders. A drain holds at
most that budget of buffered changes, plus up to as much again of changes just read from
the slot (overshot by at most 64 changes), plus the chunk being rendered: Postgres's
copies of it (its text and parsed `jsonb`) and its rendered records, which are capped at
256 MB. A single change larger than the budget is rendered on its own.

Redefining a mapping with `kafgres_add_mapping` clears how far it got, so changes the
slot replays are rendered by the new definition rather than skipped.

### Render failures: `on_error`

Per mapping, `on_error` decides what happens when rendering fails:

- `'skip'` (default) writes the change to `kafgres_cdc_errors` and continues.
  Changes captured before their table was renamed or dropped still render;
  dropping a table also drops its grants, so a revoke just before the drop no longer applies.
- `'stall'` holds the slot just before the failed change's transaction, so nothing is
  lost and the changes replay once the mapping is fixed. Stalling pins WAL, and pinned
  WAL fills the disk, so it is the choice for pipelines where every event matters, not
  the safe default.

`on_error` governs permanent failures, such as a bad expression or a missing topic.
Transient errors (deadlock, lock timeout) stop that mapping for the drain and replay
whatever `on_error` says.

A snapshot that cannot be read (the owner lost `SELECT`, or the table or its primary key is
gone) follows `on_error` too. Under `'skip'` it is abandoned: `kafgres_cdc_snapshots()` shows
it as `failed`, `kafgres_cdc_errors` says why, and `kafgres_snapshot_mapping` starts it again
from the first row. Under `'stall'`, and after any other snapshot failure, it is retried, and
until it proceeds its mapping is stopped as below.

A stopped mapping holds the slot only for itself. Each mapping records the last change it
delivered, the other mappings carry on through the batch, and when the stopped one
replays they skip what they already produced, so each change reaches each healthy
mapping's topic once. They do not get ahead of the stopped mapping by more than one
batch (`kafgres.cdc_batch_size`), since the slot is not advanced past it.
`kafgres_cdc_drain()` reports a stopped mapping as a `WARNING` and returns the records it
produced, rather than raising an `ERROR`: an error would roll back the other mappings'
recorded progress while their records stayed in the log. A partially appended batch on
the segment engine is dead-lettered instead of replayed, since replaying would append the
records a second time.

## Transaction summaries

A mapping whose source is the reserved name `kafgres.transaction` receives one record
per commit rather than one per row:

```sql
SELECT kafgres_add_mapping('txns', 'kafgres.transaction', 'my-transactions',
  $$jsonb_build_object('xid', xid, 'ts', commit_ts,
                       'event_count', event_count,
                       'data_collections', data_collections)$$,
  $$xid::text$$, NULL);
-- SELECT kafgres_slot_ready();  -- optional: blocks until the CDC slot is ready after the first mapping is added
```

`xid` on each change lets a consumer group the changes of one commit; the summary tells
it the group is complete. This is the information Debezium's transaction topic carries.
A summary is produced after its transaction's changes on every mapping. While another
mapping is stopped, a summary mapping stops with it, since that mapping's changes are
still to come.

There is no `BEGIN` event: the drain only sees committed transactions. A consumer that
buffers until the summary arrives has the same guarantee without one. `new` and `old`
are not in scope, and a mapping that reaches for a column is refused when it is defined.
A transaction stream cannot be snapshotted, since there is no prior state to read.

## Choosing

- An existing application you will not modify: use a CDC mapping.
- Row diffs are what consumers want (replication, search indexing, cache invalidation):
  use a CDC mapping.
- A domain event whose payload is a contract, or an event that must reflect exactly what
  the transaction saw: use `kafgres_produce()`.
- The producer is not this database: use the wire protocol, like any Kafka client.