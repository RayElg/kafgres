# Conformance

A response can satisfy every schema constraint and still hang a client. This suite
drives real Kafka clients against kafgres and, optionally, against a real Kafka broker,
and compares what the clients observe. The clients, not the protocol schema, are the
specification: librdkafka and the Java client disagree about edge cases, and both are
correct in the sense that matters, which is that users run them.

## Running it

```bash
docker compose build
docker compose up -d
docker build -t kafgres-clients tests/clients
pip install -r requirements.txt

pytest tests/conformance/clients/               # every client, kafgres only
pytest tests/conformance/clients/test_sarama.py # one client

docker compose --profile conformance up -d kafka
pytest tests/conformance/clients/               # every client, and the reference diff
```

Each scenario has two halves. The **matrix** runs it against kafgres alone. The
**reference diff** runs it against `apache/kafka:4.3.1` (profile-gated) and requires the
identical result line; it skips when that broker is absent. CI runs both.

CI runs one job per client file and storage engine; `test_kip890.py` and
`test_api_surface.py` are protocol-level and run in the sharded extension job.

`codec/KAFKA_VERSION` pins the message schemas the codec is generated from. The
reference image tag is matched to that version manually, in `docker-compose.yml`,
`demo/parity-demo.sh`, `tests/conformance/harness.py` and `tests/clients/Dockerfile`, which
compiles the Java runner against the jars of that image. An unpinned older
broker turns version skew into false deviations: 4.1.0 serves OffsetCommit and
OffsetFetch only up to v9, so a correct v10 advertisement looks like over-advertising.

## What is compared

Observable output, not bytes. Two brokers may legitimately differ in timing, partition
assignment order, or error text; what must match is what a program using the client
would decide. Each scenario runner prints one machine-readable line, and the line is the
comparison.

## Clients in the matrix

| Client | Runner | Scenarios | Why |
|---|---|---|---|
| Java (`kafka-clients`) | `tests/clients/java/` | 42 | Defines correct behaviour in practice. Only client for share groups, the KIP-848 consumer protocol and the producer and transaction admin APIs. |
| librdkafka (`confluent-kafka`) | `tests/clients/librdkafka/` | 37 | Most widely deployed: `kcat` and the Python, .NET, Node and Rust bindings. The integration suites also use it via `kcat`. |
| Sarama (Go) | `tests/clients/sarama/` | 35 | Shares no code with the others. Pins its API version, so it breaks on an advertised but unimplemented version; decodes transaction markers unconditionally. |
| franz-go | `tests/clients/franz/` | 37 | Used by Redpanda Console and much of the Go ecosystem. Speaks the newest version of every API both sides advertise; treats a missing API key as an old broker. |
| kafka-python | `tests/clients/python/` | 29 | Probes and downgrades rather than pinning, so it exercises older API versions. No transactions or idempotence. |

The Java tooling (`kafka-*.sh`) is additionally driven by the integration suites, and by
`test_the_advertised_api_surface_is_a_subset_of_kafkas`, which asserts every advertised
version range stays inside Kafka's own.

### What the scenarios cover

| Area | Scenarios |
|---|---|
| Records | `records-shape` (keys, null and empty values, headers including duplicates and null values, timestamps), `compression` (none, gzip, snappy, lz4, zstd, each round-tripped by checksum), `large-records` (a 900 kB record and 200 batched 10 kB ones, the first-batch-whole fetch rule), `record-too-large` (the error, and that the connection survives it) |
| Producing | `produce-consume`, `acks` (0, 1, all), `idempotent-produce` (contiguous offsets across pipelined batches), `multi-partition` (explicit partitions, per-partition offsets and watermarks) |
| Consuming | `seek` (to an offset, to the end, to the start), `long-poll` (an empty fetch is not an error and a record arriving mid-wait ends it), `offset-out-of-range` (each reset policy), `offsets-by-time` |
| Transactions | `txn-read-committed` (committed, aborted, non-transactional and still-open transactions, as `read_committed` and `read_uncommitted` consumers see them), `txn-consume-transform-produce` (offsets committed with the transaction, and left alone by an abort), `txn-fenced` (a second producer on the same `transactional.id`) |
| Groups | `group-consume`, `group-two-members`, `group-rebalance-leave`, `group-resume` (committed offsets and their metadata), `group-static` (KIP-345), `group-cooperative` (KIP-429), `group-kip848` (the consumer protocol), `group-admin` (list, describe, offsets, delete) |
| Share groups | `share-consume` (KIP-932: accept, release and reject, and the delivery count on redelivery) |
| Admin | `admin-topics` (create with configs, every refusal, describe, grow, shrink, delete), `admin-configs` (defaults, set, delete, refusals), `admin-cluster`, `admin-delete-records`, `admin-offsets`, `admin-producers` (`DescribeProducers`, `ListTransactions`, `DescribeTransactions`, abort), `admin-quotas` |
| Limits and scale | `topic-limits` (a per-topic `max.message.bytes` refuses what the broker default would take), `many-partitions` (50 partitions: one metadata, one `ListOffsets` and one assignment across all of them), `many-records` (20,000 records in batches, by checksum), `seek-into-batch` (a seek to the middle of a 100-record batch, past the end, and an offset lookup by time inside it) |
| Lifecycle | `topic-recreate` (delete and recreate under the same name: new topic id, offsets restart at 0, none of the old data), `group-partition-growth` (a member picks up partitions added to a topic it consumes), `group-pattern` (regex subscription, including a topic created after the group formed), `group-list-filters` (list groups by state), `compacted-null-key` (a compacted topic refuses a null key and accepts a tombstone) |
| Failure | `txn-timeout` (a transaction abandoned past its timeout is aborted and stops holding the last stable offset) |
| Metadata | `metadata`, `unknown-topic` |

## Advertised API surface

kafgres serves all 75 API keys the reference broker serves.
`kafka-broker-api-versions.sh` knows 77; the two neither broker advertises are `71
GetTelemetrySubscriptions` and `72 PushTelemetry`, which a stock 4.x broker does not offer
without a metrics reporter configured. The served set and version ranges are declared in
`codec/implemented.toml`, and the same declaration generates both the dispatch table and
the ApiVersions payload, so what is advertised and what is implemented cannot drift.

A client's version probe reads the set of advertised keys, not their ranges. franz-go,
which Redpanda Console and the Go ecosystem use, treats any missing key as an
old broker however current the served ranges are, so a cluster that omits a key is
reported as pre-1.0.

### Feature flags

`ApiVersions` also reports the cluster features kafgres implements. Clients pick
protocol behaviour from these rather than from a version range: the Java client uses
KIP-890 epoch rotation only when `transaction.version` is finalized at 2, and reads a
missing feature as off.

| Feature | Finalized | Meaning here |
|---|---|---|
| `transaction.version` | 2 | KIP-890. Configurable through `kafgres.transaction_version`; 2 is what a stock 4.x cluster finalizes. |
| `group.version` | 1 | The KIP-848 consumer protocol is served. |
| `share.version` | 1 | KIP-932 share groups are served. |

`kraft.version`, `metadata.version` and `eligible.leader.replicas.version` are absent
because there is no Raft log, no metadata image and no ELR, and `streams.version` because
KIP-1071 is not served.

### Keys served for probe completeness

Each key below answers what Kafka answers when the feature is unavailable or the request
cannot apply. None returns a success the broker cannot back.

| API keys | Answer |
|---|---|
| `34 AlterReplicaLogDirs` | One log directory: a move to it is a no-op success, any other path is `LOG_DIR_NOT_FOUND`. |
| `38` to `41` delegation tokens | `DELEGATION_TOKEN_AUTH_DISABLED`. kafgres has no `delegation.token.secret.key`; principals are Postgres roles or mTLS certificates. |
| `45 AlterPartitionReassignments` | Replication is Postgres's, so a partition has one replica. A cancellation returns `NO_REASSIGNMENT_IN_PROGRESS` and an assignment `INVALID_REPLICA_ASSIGNMENT`. `46` answers that no reassignment is in progress. |
| `55 DescribeQuorum`, `80`/`81` Raft voters | There is no metadata quorum; replication and failover are Postgres's, so there is no Raft log to inspect. |
| `57 UpdateFeatures` | The served protocol is fixed at build time, so the answer is `FEATURE_UPDATE_FAILED`: per feature at v0/v1, top level at v2, where the per-feature array does not exist. |
| `64 UnregisterBroker` | The cluster is one broker and it is this process. |
| `83` to `87` share-coordinator persister | The share coordinator is this same process, so the peer these RPCs expect does not exist. Gated on `CLUSTER_ACTION` first, as Kafka gates it. |
| `88`/`89` streams groups | `UNSUPPORTED_VERSION`, what a broker without `streams` among its rebalance protocols returns. |

Three keys return live state instead of a fixed answer. `74 ListConfigResources` lists
the broker and every topic, matching what `DescribeConfigs` serves; it serves v1 only,
because v0 of that key was `ListClientMetricsResources`, which lists different
resources. `90`/`91`/`92` are the share-group offset APIs `kafka-share-groups.sh` drives,
and they read and write the same table `ShareFetch` takes a group's starting position
from, so a reset moves where the next acquire begins.

### Version ranges narrower than Kafka's

- **`27 WriteTxnMarkers` serves v1, Kafka v1 to v2.** v2 adds a `TransactionVersion` field
  to an inter-broker RPC; there is no peer broker to send it.

### Served with differences

- **Transactions (24 to 28, including `27 WriteTxnMarkers`).** Kafka's own
  `transactional.id` protocol works. Aborted transactions are decided from an index
  written at `EndTxn` and queried by offset range, rather than by scanning a fetch
  response, because a transaction's batches and its abort marker can span more than one
  response.
- **ACL administration (29 to 31).** The rules live in `kafgres_acls`; these are the
  RPCs `kafka-acls.sh` uses to manage them.
- **Admin APIs (33, 35, 46, 48, 61, 65, 66).** The tier a UI reaches for.
- **Share groups (76 to 79, and 90 to 92).** Every member reads every partition, and the
  broker tracks the state of individual records rather than one offset, as verified
  against the real `KafkaShareConsumer`. Fair distribution is not guaranteed, by Kafka or
  here: a consumer that drains faster takes more. `ShareFetch` does not park, so an idle
  share consumer polls rather than long-polls.
  `ShareFetch` and `ShareAcknowledge` serve v2: KIP-1222 renew acknowledgements extend a
  record's lock instead of completing it, and KIP-1206 `ShareAcquireMode` is honoured as
  record-limit because acquisition never exceeds `MaxRecords`. A reset through `91` or a
  delete through `92` also clears the per-record state; otherwise the acquire scan would
  skip records whose state still reads done.
- **`49 AlterClientQuotas`, `51 AlterUserScramCredentials`, `75 DescribeTopicPartitions`.**
  `throttle_time_ms` is reported, not enforced by muting: a client that ignores it is
  not slowed.
- **KIP-848 consumer groups (68, 69).** Server-side assignment, with the classic
  protocol still available. `SubscribedTopicRegex` (v1) is resolved on each of the
  member's heartbeats, so a topic created later is assigned within one heartbeat interval,
  and topics the member may not describe are left out, as in Kafka. The pattern is
  anchored to the whole name, as Kafka anchors it, but the dialect is Postgres's rather
  than RE2J: ordinary patterns, and leading options such as `(?i)`, behave the same; one
  Postgres cannot compile, such as
  `\p{L}+`, is refused with `INVALID_REGULAR_EXPRESSION` rather than matching nothing.
  A commit at an older member epoch (KIP-1251) is accepted for any partition the member
  still holds or has been granted. Kafka also refuses it when the epoch is older than the
  epoch that partition was assigned at, and kafgres does not store that epoch.
- **`ListOffsets` serves the full 1 to 11.** v7's `MAX_TIMESTAMP` (KIP-734) returns the
  offset of the record with the greatest timestamp, decoded from the winning batch rather
  than taken from its base offset; the two differ when a producer stamps timestamps out
  of order, which is the case the sentinel exists for. The log is entirely local, so
  `EARLIEST_LOCAL` is the log start, and `LATEST_TIERED` and `EARLIEST_PENDING_UPLOAD`
  have no offset to report. Each sentinel is refused below the version that introduced
  it, because a sentinel is a negative number in a field that otherwise carries a
  timestamp.

### Configuration reporting

- `kafka-configs.sh --describe --all` reports only the topic config keys the broker
  actually implements: `retention.ms`, `retention.bytes`, `max.message.bytes`,
  `segment.bytes`, `segment.ms`, `cleanup.policy`, `min.compaction.lag.ms` and
  `delete.retention.ms`. `min.insync.replicas`, `compression.type` and
  `message.timestamp.type` are reported at the one value kafgres implements (`1`,
  `producer`, `CreateTime`) and any other value is refused as read-only: replication is
  Postgres's, so `min.insync.replicas` above 1 would be a promise nothing keeps, and
  reporting an unimplemented setting invites clients to act on it.
- `__consumer_offsets` does not exist in Metadata or in `kafka-topics.sh --list`.
  Consumer group offsets live in `kafgres_offsets`, and every group API answers from
  there, so `kafka-consumer-groups.sh` and admin-protocol UIs see everything they
  expect. Tools that consume `__consumer_offsets` directly to compute lag read nothing;
  a synthetic topic that lists in Metadata but yields no records was considered and
  rejected, because a tool would conclude the groups have committed nothing rather than
  that the topic is not consumable. DescribeTransactions does name it, with the partition
  Kafka would hash the group to, once a transaction has added a group's offsets.

### Behavioural differences

- **`OffsetDelete` refuses for any topic while the group has members.** Kafka refuses
  only for topics the group is subscribed to. kafgres never parses a member's
  subscription metadata, so it cannot tell the two cases apart, and refusing is the
  conservative direction: deleting the offsets of a topic a live consumer reads moves
  that consumer's position at its next restart. The error code is the one Kafka defines,
  which `kafka-consumer-groups.sh` renders as `GroupSubscribedToTopicException` either
  way.
- **`ListTransactions`'s id pattern is a POSIX regular expression, not RE2.** Postgres
  evaluates the filter, so the dialect is Postgres's. The pattern is anchored to the
  whole id, matching Kafka, but a Perl-style class such as `\p{L}+`, which Kafka's RE2J
  compiles, is refused here with `INVALID_REGULAR_EXPRESSION`. Plain patterns,
  alternation and character classes behave the same on both.
- **Records are decoded on produce only for compacted topics.** Kafka's `LogValidator`
  reads every record of every batch, so a record that `DefaultRecord.readFrom` refuses
  (a varint longer than five bytes, a field running past the record, bytes left over
  inside it) gets `INVALID_RECORD` on any topic. kafgres stores batches byte-verbatim
  (I2) and only reads records where it has to, on a topic whose `cleanup.policy`
  includes `compact`; there it refuses the same records with the same code, along with
  null keys. On other topics such a batch is stored if its CRC holds.
- **Compaction keeps a batch it cannot decode.** Kafka's cleaner marks the whole
  partition uncleanable when a batch throws. kafgres logs the batch, keeps it verbatim,
  and goes on cleaning the rest of the partition. The batch's own records supersede
  nothing, so older values of its keys stay. Such a batch can only be one stored before
  produce checked these records, or one stored while the topic was not compacted. A
  batch whose CRC fails is corruption instead: the pass stops there and logs the file
  and position, or the offset on the table engine.
- **A partition whose log cannot be reconciled at start goes offline alone.** After a
  restart kafgres checks each partition's recovered tail against its transaction state.
  When that fails, typically because a sealed segment is damaged, the partition's produce
  and fetch get `KAFKA_STORAGE_ERROR`, and `kafgres_read()` and `kafgres_produce()` raise
  an error, until a retry succeeds. Retries start every ten seconds and back off to ten
  minutes. The server log names the partition and the cause. Every other partition is
  served meanwhile, except that a transaction which includes the offline partition
  cannot end: `EndTxn` and `InitProducerId` answer `CONCURRENT_TRANSACTIONS` until the
  partition is back, and the transaction's other partitions hold their last stable offset
  until then. Kafka writes each partition's marker separately, so Kafka does not hold the others.
  Compaction skips the partition, and CDC mappings writing to it wait without
  dead-lettering. Kafka has no equivalent check; it takes a whole log directory offline
  on an I/O error.
- **A bare snappy batch past 64 MiB is refused on a compacted topic.** Produce reads a
  compacted topic's keys while the batch decompresses, so any size Kafka accepts is
  accepted. A bare snappy block, the framing librdkafka writes, cannot be read that way
  and is decompressed whole, so one that expands past 64 MiB gets `MESSAGE_TOO_LARGE`
  where Kafka accepts it, and compaction keeps it whole without mapping its keys. The
  same goes for a single key, or a xerial snappy block, past 64 MiB.
- **A compressed batch that expands past 1 GiB is refused on a compacted topic.** Produce
  reads the keys of a gzip, lz4 or zstd batch while it decompresses, bounded per record
  but not in total, so a few KiB of high-ratio data could cost the worker gigabytes of
  work. A batch whose records add up past 1 GiB gets `MESSAGE_TOO_LARGE`. Kafka has no
  such limit.
- **Leader epochs are not consecutive.** Kafka increments the epoch by one per
  election. kafgres takes the next epoch on every broker start, but a promotion jumps to
  the next Postgres timeline's range, so the epoch leaps from, say, 3 to 65536. The
  protocol requires monotonicity, not consecutiveness.
- **Frame and message limits.** `kafgres.max_request_bytes` (SIGHUP-reloadable, default
  32 MiB, range 1 to 100 MiB) bounds a produce request, and Kafka allows up to 100 MB.
  A stock librdkafka producer aggregates a request across partitions until it exceeds
  the per-partition `message.max.bytes`, so multi-partition producers reach the frame
  cap even when no single message is large; the limit is what keeps the aggregate
  per-connection buffering inside a fixed memory budget inside a Postgres backend.
  `max.message.bytes` has an upper bound for the same reason on the fetch side: Fetch
  must return the first batch whole, so an oversized batch could be produced but never
  fetched, which stalls the partition silently.
- **A producer whose transaction expired is fenced.** kafgres aborts a transaction past
  its timeout and fences the producer, so a slow producer cannot write into a transaction
  that has already been aborted. Its late `EndTxn` fails with `PRODUCER_FENCED`; Kafka
  answers `INVALID_TXN_STATE`. Both are fatal to the producer. `txn-timeout`, Java, listed
  in `ACCEPTED_DEVIATIONS` in `tests/conformance/harness.py`.

## Known gaps

Differences from Kafka that are not intended. Each is a `KNOWN_GAPS` entry in
`tests/conformance/harness.py`, which expects the scenario to differ and fails it once it
matches.

- **Static membership (KIP-345) is not enforced.** A member joining with a used
  `group.instance.id` does not fence the first; Kafka answers the first `FENCED_INSTANCE_ID`.
  `group-static` (Java, librdkafka, Sarama, franz-go); leave and rejoin matches.
- **Sarama-produced batches are not searchable by time.** Sarama sends max timestamp -1 in
  the batch header. Kafka recomputes it on append; kafgres stores header and CRC verbatim,
  so time lookups miss Sarama's records. `offsets-by-time`, `admin-offsets`, Sarama.

## Debezium parity

For a consumer written against Debezium, mappings cover most of what it provides. What
such a consumer will notice:

- **The envelope.** `lsn`, `xid` and `commit_ts` are in a mapping's scope, so a
  Debezium-shaped event can be built:

  ```sql
  jsonb_build_object('op', op, 'lsn', lsn::text, 'xid', xid,
                     'ts_ms', extract(epoch from commit_ts) * 1000,
                     'after', to_jsonb(new), 'before', to_jsonb(old))
  ```

  Changes from one commit report the same `xid` and the same `commit_ts`, and changes
  from separate transactions do not. On a snapshot row `lsn` is zeroed (`0/0`) while
  `xid` and `commit_ts` are NULL, so a backfill cannot be mistaken for one shared
  transaction. Still absent
  from the `source` block: the snapshot flag (`op` is `R`, which carries the
  information), and the database and connector names, which a mapping can write itself.
- **Transaction boundaries.** A mapping naming the reserved source `kafgres.transaction`
  receives one summary per commit with `event_count` and `data_collections`, the
  per-table counts Debezium's transaction topic carries. There is no `BEGIN` event; see
  [producing.md](producing.md).
- **No ad-hoc or incremental snapshot.** `kafgres_snapshot_mapping` re-snapshots a whole
  mapping and holds the drain for the duration. Debezium's signal table can snapshot a
  subset of a table or a newly added table without stopping the stream.
- **No heartbeat topic needed.** The drain advances the slot past every change it
  peeked, mapped or not, so an idle mapped table never pins WAL while the database is
  busy elsewhere. There is nothing to configure.

## What this suite does not cover

Stated so the suite is not read as broader than it is.

- **Throughput and latency.** Performance is measured separately and is not part of
  this suite.
- **TLS and SASL under the matrix.** Covered by
  `tests/integration/security/test_tls.py` and the neighbouring auth and ACL suites,
  against librdkafka and the Java tooling. Every conformance runner speaks PLAINTEXT.
- **Failover.** `tests/integration/replication/test_failover.py`, behind the `failover` profile, needs
  a real physical standby.
- **Anything a scenario does not do.** The scenario count is a floor, not a ceiling.
  When a client reports a bug, the fix is a new scenario here first.
- **ACLs.** A diff needs a reference broker with an authorizer and a mapping from Postgres
  roles to Kafka principals. `tests/integration/security/` covers them.
- **Timing-dependent broker behaviour.** Compaction, retention and quota throttling run on
  each broker's own schedule. Scenarios compare what a client is told (a null key refused,
  a tombstone accepted), not when compaction runs.
- **Clients not in the matrix.** .NET (Confluent.Kafka), Node (KafkaJS) and Rust
  (`rdkafka`, `kafka-rust`). Confluent.Kafka and `rdkafka` sit on librdkafka.

## Adding a deviation

If a reference-diff test fails and the difference is intended, it does not get a
normalizer in the test. It gets an entry above, with the reason, and the scenario showing it
gets an `ACCEPTED_DEVIATIONS` entry in `tests/conformance/harness.py`. The test asserting
exact equality is what keeps this document honest; weakening the assertion to make a
diff go away removes the only mechanism that does that.

## Adding a scenario

A scenario is a runner function that prints one `OK ...` line of observable facts, or
`ERROR ...`. Use one name across runners and list it in each client's test file.

- Print what a program would decide on: counts, offsets, values, error classes or codes.
  Never a non-record timestamp, a generated id, or error text.
- List multi-partition scenarios in `PARTITIONS` in the harness. Name extra topics
  `{topic}-<suffix>`; the harness removes everything under that prefix, groups included.
- Wait for conditions, not durations: assignments covering the topic once and staying so;
  transaction offsets appearing (Kafka writes markers asynchronously).
- Run the scenario against the reference first. The harness reports one that fails on
  Kafka as a bad scenario, not a deviation.
- Turn off topic auto-creation in the runner; the reference has it off.
