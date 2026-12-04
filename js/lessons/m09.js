// Module 09 · Kafka Connect & CDC (KDG ch.9, Connect docs, Debezium docs). Original text; books cited as further reading.
export default {
'connect-architecture': {
  min: 26, ref: 'KDG ch.9 (Kafka Connect) · Kafka docs: Kafka Connect (§8) · KIP-415 (incremental cooperative rebalancing in Connect) · KIP-745, KIP-875 (restart and offsets APIs)',
  learn: ['Explain why Kafka Connect exists and when not to use it', 'Describe workers, connectors, tasks, converters and transforms', 'Run distributed mode and understand its three internal topics', 'Follow how work is balanced across workers and recovered on failure', 'Operate connectors through the REST API'],
  met: ['Workers', 'Tasks', 'Running'],
  nodes: {
    db: { k: 'db', x: 100, y: 130, l: 'Postgres', sub: 'orders, customers', w: 150 },
    w1: { x: 360, y: 90, l: 'Worker 1', i: 'server', sub: 'jdbc-source task 0', w: 210 },
    w2: { x: 360, y: 200, l: 'Worker 2', i: 'server', sub: 'jdbc-source task 1', w: 210 },
    w3: { x: 360, y: 310, l: 'Worker 3', i: 'server', sub: 's3-sink task 0', w: 210 },
    k: { k: 'chips', x: 690, y: 130, w: 260, l: 'Kafka', c: ['pg.orders', 'pg.customers'], mono: true },
    it: { k: 'chips', x: 690, y: 300, w: 260, l: 'internal topics', c: ['connect-configs', 'connect-offsets', 'connect-status'], mono: true },
    s3: { k: 'db', x: 920, y: 200, l: 'S3', sub: 'data lake', w: 120 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Why Connect', h: 'Why a framework for moving data',
      p: ['Copying data between Kafka and databases, object stores or search engines looks simple, but every hand-written pipeline must solve the same problems: parallelism, offset tracking, retries, schema conversion, restarts, monitoring and deployment.', '**Kafka Connect** solves them once. You supply **configuration** for a reusable **connector** plugin (JDBC, S3, Elasticsearch, Debezium…) and the framework runs it. Write custom code only when the integration needs business logic.'],
      c: ['key', 'Connect = configuration, not code, for moving data in and out of Kafka.'],
      show: ['db', 'k', 's3', 'note'], f: [['db', 'k', 'acc2', 'source'], ['k', 's3', 'acc2', 'sink']], o: { note: { t: 'Source connectors: system → Kafka · Sink connectors: Kafka → system' } }, m: ['0', '0', '–'] },
    { tag: 'CONCEPT', n: 'Pieces', h: 'Workers, connectors and tasks',
      p: ['A **worker** is a JVM process running the Connect runtime. A **connector** is a configured instance of a plugin; it does little work itself but splits the job into up to `tasks.max` **task** configurations (e.g. one table range per task). **Tasks** do the copying and are the unit of parallelism.', 'Source tasks poll the external system and return records with **source offsets** (e.g. a table’s last id or timestamp). Sink tasks receive batches from a consumer and write them out; they are ordinary consumer group members.'],
      c: ['key', 'Connector = plan; tasks = workers of the plan; workers = processes that host tasks.'],
      add: ['w1', 'w2', 'w3'], f: [['db', 'w1', 'acc2', 'rows'], ['db', 'w2', 'acc2', 'rows'], ['w1', 'k', 'acc2', ''], ['w2', 'k', 'acc2', ''], ['k', 'w3', 'acc2', ''], ['w3', 's3', 'acc2', 'files']], o: { note: { t: 'jdbc-source: tasks.max=2 → 2 tasks · s3-sink: tasks.max=1' } }, m: ['3', '3', '3'] },
    { tag: 'CONCEPT', n: 'Converters', h: 'Converters: Connect’s internal data model',
      p: ['Connectors produce and consume Connect’s **internal records** (a schema plus a value struct), not bytes. **Converters** translate at the Kafka boundary: `AvroConverter`/`ProtobufConverter`/`JsonSchemaConverter` with Schema Registry, `JsonConverter` (with or without embedded schema), `StringConverter`, `ByteArrayConverter`.', 'Converters are configured separately for keys and values (`key.converter`, `value.converter`), per worker or overridden per connector. The same JDBC connector can therefore write Avro or JSON without changing code.'],
      c: ['tip', 'Mismatched converters (writing JSON, reading as Avro) are the most common Connect error.'],
      o: { k: { c: ['pg.orders (Avro)', 'pg.customers (Avro)'] }, note: { t: 'value.converter=io.confluent.connect.avro.AvroConverter · value.converter.schema.registry.url=http://sr:8081' } } },
    { tag: 'CONCEPT', n: 'Distributed', h: 'Distributed mode and its internal topics',
      p: ['**Standalone** mode runs one worker with offsets in a local file: fine for development, no failover. **Distributed** mode runs workers that share a `group.id`; they form a group (via the Kafka group protocol) and store all state in three **compacted Kafka topics**.', '`config.storage.topic` (connector and task configs, **1 partition**), `offset.storage.topic` (source offsets, 25 partitions by default), `status.storage.topic` (connector and task states, 5 partitions by default). Any worker can therefore pick up any task.'],
      c: ['key', 'Distributed workers are stateless: configs, offsets and status live in Kafka.'],
      add: ['it'], f: [['w1', 'it', 'acc2', 'offsets'], ['w2', 'it', 'acc2', 'offsets'], ['w3', 'it', 'acc2', 'status']], o: { it: { hl: [0, 1, 2] }, note: { t: 'group.id=connect-prod · replication.factor 3 for all three topics' } } },
    { tag: 'CONCEPT', n: 'Balancing', h: 'Balancing work across workers',
      p: ['Workers elect a **leader** that assigns connectors and tasks to members. Since Kafka 2.3, Connect uses **incremental cooperative rebalancing** (KIP-415): only the tasks that must move are stopped; the rest keep running.', 'When a worker leaves, its tasks are not reassigned immediately: the group waits up to `scheduled.rebalance.max.delay.ms` (default 5 minutes) for it to return, which avoids shuffling on rolling restarts. If it does not return, its tasks are spread across the survivors.'],
      c: ['tip', 'Rolling restarts are cheap with cooperative rebalancing; the 5-minute delay delays failover, though.'],
      o: { w2: { s: 'bad', sub: 'down' }, w1: { sub: 'jdbc task 0' }, note: { t: 'Worker 2 lost → wait up to 5 min → task 1 moved to worker 1 or 3' } }, m: ['2', '3', '2'] },
    { tag: 'CASE', n: 'Failover', h: 'Case: a worker dies',
      p: ['Worker 2 does not return within the delay. The leader assigns jdbc-source task 1 to worker 3. The task reads its last **committed source offset** from `connect-offsets` and resumes the table from there. Records produced after the last offset commit (default every 60 s, `offset.flush.interval.ms`) are produced again: plain Connect sources are **at-least-once**.', 'Exactly-once sources (KIP-618, lesson 2) remove that duplication for supporting connectors.'],
      c: ['warn', 'Source failover re-sends records since the last source-offset flush.'],
      o: { w2: { s: 'bad', sub: 'gone' }, w3: { s: 'good', sub: 's3-sink 0 + jdbc-source 1' }, note: { t: 'task 1 resumes at source offset {"id": 81234} → rows after it re-read' } }, m: ['2', '3', '3'] },
    { tag: 'CONCEPT', n: 'REST API', h: 'Operating through the REST API',
      p: ['Every worker serves a REST API (port 8083) and forwards writes to the leader. Create with `POST /connectors`, update with `PUT /connectors/{name}/config`, inspect with `GET /connectors/{name}/status`, and `pause`, `resume`, `stop` (3.5+) or `restart?includeTasks=true&onlyFailed=true` (KIP-745).', 'KIP-875 (3.5–3.6) added `GET/PATCH/DELETE /connectors/{name}/offsets` to read, change or reset a stopped connector’s offsets, replacing manual edits of the offsets topic.'],
      c: ['tip', 'A failed task stays failed until restarted: automate restarts with backoff and alerting.'],
      o: { w2: { s: '', sub: 'back · idle' }, note: { t: 'curl -X POST http://connect:8083/connectors/jdbc-orders/restart?includeTasks=true&onlyFailed=true' } }, m: ['3', '3', '3'] },
    { tag: 'CONCEPT', n: 'Plugins', h: 'Plugins and isolation',
      p: ['Connector, converter and transform jars are installed under `plugin.path`; each plugin gets its own **class loader**, so two connectors can use different versions of a library. Every worker in the group needs the same plugins installed.', 'On Kubernetes, operators such as Strimzi build a Connect image with the plugins and manage connectors as resources; in managed services you choose from a catalogue.'],
      c: ['warn', 'A plugin missing on one worker makes tasks fail only when they land there.'],
      o: { note: { t: 'plugin.path=/opt/connect/plugins · same image on every worker' } } },
    { tag: 'TRADE-OFF', n: 'When not', h: 'Trade-off: Connect or custom code?',
      table: [['Need', 'Use'], ['Copy table/files/index ↔ Kafka', 'Connect connector'], ['Light per-record reshaping', 'Connect + SMTs'], ['Joins, aggregations, enrichment', 'Kafka Streams / Flink'], ['Calls to business APIs with logic', 'Custom consumer/producer'], ['Unsupported system', 'Write a connector (Java) or custom client']],
      p: ['Connect shines at standardised I/O. Pushing business logic into SMT chains or custom connectors makes pipelines hard to test; move that logic into a stream processor or service.'],
      c: ['tip', 'Keep connectors dumb; put logic in stream processing.'],
      o: { note: { t: 'Rule of thumb: if you need a unit test for the logic, it does not belong in an SMT chain' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Connect architecture',
      table: [['Piece', 'Role'], ['Worker', 'JVM hosting tasks; REST API'], ['Connector', 'Config + splits work into tasks'], ['Task', 'Unit of parallelism'], ['Converter', 'Internal record ↔ bytes'], ['Internal topics', 'configs (1 p), offsets (25), status (5)'], ['Rebalance', 'Incremental cooperative, 5-min delay']],
      c: ['key', 'Distributed Connect keeps all state in Kafka, so tasks move freely between workers.'],
      o: { note: { t: 'Next: source and sink connectors in practice.' } } },
  ],
  code: { title: 'PYTHON · CREATE A CONNECTOR AND RESTART FAILED TASKS VIA THE CONNECT REST API (stdlib only)', src: `import json
import time
import urllib.request

CONNECT = "http://localhost:8083"

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(CONNECT + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read()
        return json.loads(raw) if raw else None

config = {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://pg:5432/shop",
    "connection.user": "connect",
    "connection.password": "\${file:/opt/secrets/pg.properties:password}",
    "table.whitelist": "orders,customers",
    "mode": "incrementing",
    "incrementing.column.name": "id",
    "topic.prefix": "pg.",
    "tasks.max": "2",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://sr:8081",
}
call("PUT", "/connectors/jdbc-orders/config", config)        # create or update (idempotent)

for _ in range(30):
    status = call("GET", "/connectors/jdbc-orders/status")
    states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
    print("states:", states)
    if any(s == "FAILED" for s in states):
        trace = next(t.get("trace", "") for t in status["tasks"] if t["state"] == "FAILED")
        print("first failure:", trace.splitlines()[0] if trace else "?")
        call("POST", "/connectors/jdbc-orders/restart?includeTasks=true&onlyFailed=true")
    elif states and all(s == "RUNNING" for s in states):
        break
    time.sleep(2)` },
  quiz: [
    ['What is the unit of parallelism in Kafka Connect?', ['Worker', 'Task', 'Converter', 'Connector class'], 1, 'tasks.max.'],
    ['Where does distributed Connect store source offsets?', ['A local file', 'The compacted offset.storage.topic', 'ZooKeeper', 'The connector jar'], 1, 'Workers stateless.'],
    ['What do converters do?', ['Filter records', 'Translate between Connect’s internal records and bytes in Kafka', 'Balance tasks', 'Store configs'], 1, 'Boundary.'],
  ],
},

'source-sink': {
  min: 26, ref: 'KDG ch.9 · Confluent docs: JDBC Source/Sink, S3 Sink, Elasticsearch Sink connectors · KIP-618 (exactly-once source connectors) · Kafka docs: connector client config overrides',
  learn: ['Configure a JDBC source and understand query-based capture limits', 'Configure JDBC, S3 and Elasticsearch sinks for idempotent writes', 'Explain how sinks commit offsets and why deterministic output gives exactly-once', 'Enable exactly-once source support (KIP-618)', 'Tune tasks, batching and client overrides for throughput'],
  met: ['Mode', 'Delivery', 'Duplicates'],
  nodes: {
    db: { k: 'db', x: 100, y: 120, l: 'Postgres', sub: 'orders (id, updated_at)', w: 180 },
    src: { x: 330, y: 120, l: 'JDBC source', i: 'play', sub: 'mode: timestamp+incrementing', w: 220 },
    k: { k: 'chips', x: 600, y: 120, w: 220, l: 'pg.orders', c: ['…'], mono: true },
    pg: { k: 'db', x: 880, y: 70, l: 'Warehouse DB', sub: 'JDBC sink · upsert', w: 190 },
    es: { k: 'db', x: 880, y: 200, l: 'Elasticsearch', sub: 'doc id = key', w: 190 },
    s3: { k: 'db', x: 880, y: 330, l: 'S3', sub: 'orders+0+0000000000.avro', w: 220 },
    note: { k: 'text', x: 400, y: 420, w: 700, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Pipeline', h: 'One source, three sinks',
      p: ['A JDBC source copies the `orders` table into topic `pg.orders`. Three sink connectors deliver it to a warehouse database, Elasticsearch for search, and S3 for the data lake. Each needs choices about **capture**, **idempotence** and **batching**.', 'Connect’s default guarantee is at-least-once; the connector configuration decides whether duplicates become visible.'],
      c: ['key', 'At-least-once delivery + idempotent writes ⇒ effectively-once sinks.'],
      show: ['db', 'src', 'k', 'pg', 'es', 's3', 'note'], f: [['db', 'src', 'acc2', 'SELECT'], ['src', 'k', 'acc2', ''], ['k', 'pg', 'acc2', ''], ['k', 'es', 'acc2', ''], ['k', 's3', 'acc2', '']], o: { note: { t: 'Source: query-based polling · Sinks: upsert, keyed docs, deterministic files' } }, m: ['–', 'at-least-once', '?'] },
    { tag: 'CONCEPT', n: 'JDBC modes', h: 'JDBC source: how it finds new rows',
      p: ['The JDBC source **polls** with SQL every `poll.interval.ms` (5 s default). Modes: `bulk` (whole table each time), `incrementing` (strictly increasing id: catches inserts only), `timestamp` (last-modified column: catches updates), `timestamp+incrementing` (both, the robust choice).', 'The source offset stored for the table is the last seen timestamp and id, so a restarted task continues from there.'],
      c: ['tip', 'Use timestamp+incrementing with an index on (updated_at, id).'],
      o: { src: { sub: 'WHERE (updated_at, id) > (:ts, :id)' }, k: { c: ['…', 'id 81 v1', 'id 82 v1'], hl: [1, 2] }, note: { t: 'offset: {"timestamp": 1764770400000, "incrementing": 82}' } }, m: ['ts+inc', 'at-least-once', '0'] },
    { tag: 'CASE', n: 'Polling limits', h: 'Case: what query-based capture misses',
      p: ['Polling sees only the **current** row state at poll time: a row updated three times between polls produces one record. **Deletes** are invisible (the row is gone). Long-running transactions can commit rows with timestamps older than the stored offset, so they are **skipped** unless you add a delay (`timestamp.delay.interval.ms`). Every poll also loads the source database.', 'When you need every change, deletes and low load, use log-based CDC (Debezium, lesson 4).'],
      c: ['warn', 'Query-based capture misses deletes and intermediate updates.'],
      o: { db: { s: 'warn', sub: 'id 77 deleted · id 81 updated ×3' }, k: { c: ['…', 'id 81 v1', 'id 82 v1', 'id 81 v4'], hl: [3] }, note: { t: 'Not captured: delete of 77, versions v2 and v3 of 81' } } },
    { tag: 'CONCEPT', n: 'JDBC sink', h: 'JDBC sink: upserts by primary key',
      p: ['Set `insert.mode=upsert` with `pk.mode=record_key` (or `record_value` + `pk.fields`), so re-delivered records overwrite the same row: idempotent. `delete.enabled=true` turns **tombstones** into DELETEs (needs record_key primary keys). `auto.create`/`auto.evolve` create and widen tables from schemas, convenient but best reviewed in production.', 'Throughput comes from batching (`batch.size`) and tasks up to the partition count.'],
      c: ['key', 'insert.mode=upsert + pk.mode=record_key ⇒ duplicates collapse into one row.'],
      f: [['k', 'pg', 'good', 'UPSERT id 81']], o: { db: { s: '', sub: 'orders (id, updated_at)' }, pg: { s: 'good', sub: 'ON CONFLICT (id) DO UPDATE' }, note: { t: 'insert.mode=upsert · pk.mode=record_key · delete.enabled=true' } }, m: ['upsert', 'effectively-once', '0'] },
    { tag: 'CONCEPT', n: 'Elasticsearch', h: 'Elasticsearch sink: document ids',
      p: ['With `key.ignore=false`, the document id is the record **key**, so a replayed record overwrites the same document (`write.method=upsert` merges fields). With `key.ignore=true` the id is `topic+partition+offset`, which is also idempotent for replays of the same record but creates a new document per update.', '`behavior.on.null.values=delete` maps tombstones to deletes. Bulk size and `max.in.flight.requests` control throughput; mapping conflicts are a common failure.'],
      c: ['tip', 'Key-based ids give “latest state per entity” indexes.'],
      f: [['k', 'es', 'good', 'index _id=81']], o: { es: { s: 'good', sub: '_id = 81 (key)' } } },
    { tag: 'CONCEPT', n: 'S3 sink', h: 'S3 sink: deterministic files',
      p: ['The S3 sink buffers records per partition and uploads an object when `flush.size` records (or `rotate.interval.ms` of **record time**) is reached, naming it `topic+partition+startOffset`. It commits consumer offsets only after the upload.', 'On replay after a crash it rebuilds **the same files with the same names**, overwriting them: exactly-once objects. Using `rotate.schedule.interval.ms` (wall clock) or a wall-clock partitioner breaks determinism, so replays produce differently split files and duplicates.'],
      c: ['warn', 'Wall-clock rotation sacrifices exactly-once in the S3 sink.'],
      f: [['k', 's3', 'good', 'PUT orders+0+0000000003']], o: { s3: { s: 'good', sub: 'same names on replay → overwrite' }, note: { t: 'flush.size=10000 · rotate.interval.ms=600000 (record time) · Parquet/Avro format' } } },
    { tag: 'CONCEPT', n: 'EOS sources', h: 'Exactly-once source connectors (KIP-618)',
      p: ['Kafka 3.3 lets source tasks write records **and** their source offsets in one Kafka transaction. Enable `exactly.once.source.support=enabled` on all workers (after a rolling upgrade through `preparing`), and set `exactly.once.support=required` on the connector, which fails to start if the plugin cannot guarantee it.', '`transaction.boundary` chooses when to commit: every `poll` batch (default), on an `interval`, or as the `connector` defines. Downstream consumers need `read_committed`.'],
      c: ['key', 'KIP-618: records + source offsets in one transaction ⇒ no duplicates in Kafka.'],
      f: [['src', 'k', 'good', 'txn: records + offsets']], o: { src: { s: 'good', sub: 'exactly.once.support=required' }, k: { c: ['…', 'id 81 v1', 'id 82 v1', 'C'], hl: [3] }, note: { t: 'worker: exactly.once.source.support=enabled · connector: transaction.boundary=poll' } } },
    { tag: 'CONCEPT', n: 'Tuning', h: 'Tasks, batching and client overrides',
      p: ['Sink parallelism is capped by **partitions**; source parallelism by how the connector splits work (tables, files, shards). Raise `tasks.max` accordingly.', 'Per-connector client settings use prefixes: `consumer.override.max.poll.records`, `producer.override.linger.ms`, `producer.override.compression.type=zstd`. The worker policy `connector.client.config.override.policy` (default **All** since 3.0) decides which overrides are allowed.'],
      c: ['tip', 'Use producer.override.* / consumer.override.* to tune one connector without touching the rest.'],
      o: { src: { s: '', sub: 'producer.override.linger.ms=50' }, note: { t: 'consumer.override.max.poll.records=2000 · producer.override.compression.type=zstd' } } },
    { tag: 'TRADE-OFF', n: 'Guarantees', h: 'Trade-off: guarantees per connector',
      table: [['Connector', 'Mechanism', 'Result'], ['JDBC source', 'Offsets flushed periodically', 'At-least-once (EOS with KIP-618)'], ['JDBC sink upsert', 'Primary-key upsert', 'Effectively-once'], ['JDBC sink insert', 'Plain INSERT', 'Duplicates possible'], ['ES sink key ids', 'Document overwrite', 'Effectively-once'], ['S3 sink', 'Deterministic files', 'Exactly-once objects'], ['HTTP sink', 'Request per batch', 'At-least-once']],
      p: ['Check each connector’s documentation; guarantees depend on configuration, not only on the plugin.'],
      c: ['tip', 'Prefer upsert/keyed configurations everywhere you can.'],
      o: { note: { t: 'The weakest sink sets the end-to-end guarantee for its consumers' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: sources and sinks',
      table: [['Topic', 'Takeaway'], ['JDBC source', 'timestamp+incrementing; misses deletes'], ['JDBC sink', 'upsert + record_key; tombstones → deletes'], ['ES sink', 'Key as document id'], ['S3 sink', 'Deterministic rotation ⇒ exactly-once'], ['KIP-618', 'Transactional sources'], ['Tuning', 'tasks ≤ partitions; *.override.*']],
      c: ['key', 'Choose idempotent sink modes and deterministic outputs.'],
      o: { note: { t: 'Next: single message transforms and error handling.' } } },
  ],
  code: { title: 'PYTHON · WHY DETERMINISTIC S3 FILE NAMES GIVE EXACTLY-ONCE (simulation)', src: `
def s3_files(topic, partition, offsets, flush_size, clock_cuts=()):
    """Group offsets into objects named like the S3 sink: topic+partition+startOffset."""
    files, buf = {}, []
    for off in offsets:
        buf.append(off)
        if len(buf) == flush_size or off in clock_cuts:   # clock cuts depend on wall time
            files[f"{topic}+{partition}+{buf[0]:010d}.avro"] = list(buf)
            buf = []
    return files

def simulate(first_cuts, replay_cuts):
    bucket = {}
    run1 = s3_files("orders", 0, range(0, 9), 3, first_cuts)      # uploads, then crash
    bucket.update(run1)
    starts = sorted(offs[0] for offs in run1.values())
    restart = starts[-2]                       # last two uploads happened, offsets not committed
    run2 = s3_files("orders", 0, range(restart, 12), 3, replay_cuts)
    bucket.update(run2)                        # same object name => overwrite, no duplicate
    seen = {}
    for offs in bucket.values():
        for o in offs:
            seen[o] = seen.get(o, 0) + 1
    return restart, sorted(bucket), sum(n - 1 for n in seen.values())

restart, objs, dups = simulate(first_cuts=(), replay_cuts=())
print("flush.size only   restart", restart, "objects", len(objs), "duplicates", dups)
restart, objs, dups = simulate(first_cuts={4}, replay_cuts=())
print("wall-clock cuts   restart", restart, "objects", len(objs), "duplicates", dups)
for name in objs:
    print("  ", name)
# Real sink config (PUT /connectors/s3-orders/config):
# {"connector.class": "io.confluent.connect.s3.S3SinkConnector", "topics": "pg.orders",
#  "s3.bucket.name": "lake", "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
#  "flush.size": "10000", "rotate.interval.ms": "600000", "tasks.max": "6"}` },
  quiz: [
    ['Which JDBC source mode catches both inserts and updates robustly?', ['bulk', 'incrementing', 'timestamp+incrementing', 'none'], 2, 'Both columns.'],
    ['What makes a JDBC sink idempotent?', ['insert.mode=insert', 'insert.mode=upsert with a primary key from the record', 'Bigger batches', 'auto.create'], 1, 'Overwrite.'],
    ['Why does wall-clock rotation break S3 sink exactly-once?', ['It is slower', 'Replays split files differently, so names differ and data duplicates', 'It disables offsets', 'It changes topics'], 1, 'Determinism.'],
  ],
},

'smts-errors': {
  min: 24, ref: 'Kafka docs: Connect Transformations and Predicates · KIP-66 (SMTs), KIP-585 (predicates), KIP-298 (error handling & DLQ), KIP-610 (errant record reporter) · KDG ch.9',
  learn: ['Explain where single message transforms run in source and sink pipelines', 'Use common SMTs: InsertField, ReplaceField, MaskField, ValueToKey, Cast, RegexRouter, Filter', 'Apply SMTs conditionally with predicates', 'Configure errors.tolerance, retries, logging and dead-letter topics', 'Know what error handling covers and what it does not'],
  met: ['Delivered', 'DLQ', 'Task'],
  nodes: {
    k: { k: 'chips', x: 120, y: 130, w: 200, l: 'pg.orders', c: ['#0', '#1 null', '#2', '#3 bad', '#4 bad', '#5'], mono: true },
    cv: { x: 330, y: 130, l: 'Converter', i: 'gear', sub: 'JsonConverter', w: 170 },
    smt: { k: 'chips', x: 580, y: 130, w: 260, l: 'SMT chain', c: ['Filter(tombstone)', 'ValueToKey', 'MaskField', 'RegexRouter'], mono: true },
    sk: { x: 860, y: 130, l: 'Sink task', i: 'play', sub: 'S3 / JDBC put()', w: 180 },
    dlq: { k: 'chips', x: 580, y: 330, w: 260, l: 'dlq.orders-sink', c: ['…'], mono: true },
    note: { k: 'text', x: 400, y: 450, w: 700, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Where SMTs run', h: 'Transforms between connector and converter',
      p: ['A **single message transform** (SMT) modifies, routes or drops **one record at a time**. In a **sink** pipeline the order is consumer → **converter** → **SMTs** → connector `put()`. In a **source** pipeline it is connector `poll()` → **SMTs** → converter → producer.', 'SMTs are configured in a chain: `transforms=dropNull,key,mask,route` with `transforms.<name>.type` and options per step, applied in that order.'],
      c: ['key', 'Sink: converter → SMTs → connector. Source: connector → SMTs → converter.'],
      show: ['k', 'cv', 'smt', 'sk', 'note'], f: [['k', 'cv', 'acc2', 'bytes'], ['cv', 'smt', 'acc2', 'record'], ['smt', 'sk', 'acc2', 'record']], o: { note: { t: 'transforms=dropNull,key,mask,route' } }, m: ['0', '0', 'RUNNING'] },
    { tag: 'CONCEPT', n: 'Common SMTs', h: 'The built-in toolbox',
      p: ['Field-level: `InsertField` (add topic, offset, timestamp or a static value), `ReplaceField` (include, exclude, rename), `MaskField` (blank sensitive fields), `Cast`, `TimestampConverter`, `Flatten`, `HoistField`/`ExtractField`. Key: `ValueToKey` (copy fields into the key). Routing: `RegexRouter`, `TimestampRouter`. Headers: `InsertHeader`, `HeaderFrom`, `DropHeaders`. Dropping: `Filter`.', 'They are deliberately simple: one record in, zero or one out, no state, no external calls.'],
      c: ['tip', 'SMTs are for light reshaping; anything stateful belongs in stream processing.'],
      o: { smt: { hl: [1, 2, 3] }, note: { t: 'transforms.mask.type=org.apache.kafka.connect.transforms.MaskField$Value · fields=card' } } },
    { tag: 'CONCEPT', n: 'Predicates', h: 'Conditional transforms with predicates',
      p: ['Predicates (KIP-585, Kafka 2.6) apply an SMT only to some records: `TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`, optionally negated. Combined with the `Filter` SMT they drop records: here tombstones are removed before reaching an S3 sink that cannot store them.', 'Config: `predicates=isTomb`, `predicates.isTomb.type=…RecordIsTombstone`, `transforms.dropNull.type=…Filter`, `transforms.dropNull.predicate=isTomb`.'],
      c: ['key', 'Filter + predicate = drop matching records; negate=true keeps them instead.'],
      f: [['smt', 'k', 'warn', 'drop #1 (null)']], o: { k: { hl: [1] }, smt: { hl: [0] }, note: { t: 'predicates=isTomb · transforms.dropNull.predicate=isTomb' } } },
    { tag: 'CASE', n: 'A clean record', h: 'Case: one record through the chain',
      p: ['Record #0 `{"order_id":1, "card":"4111…", "total":20}` is converted to a struct, `ValueToKey(order_id)` sets the key to 1, `MaskField(card)` blanks the card number, and `RegexRouter` renames topic `pg.orders` to `lake.orders` for the sink’s naming.', 'The sink task receives a keyed, masked record for table/prefix `lake.orders`.'],
      c: ['tip', 'Routing SMTs change only the target name for sinks, not the source topic.'],
      f: [['smt', 'sk', 'good', 'key=1 · card=**** · lake.orders']], o: { k: { hl: [0] }, sk: { s: 'good', sub: 'lake.orders key=1' } }, m: ['1', '0', 'RUNNING'] },
    { tag: 'CONCEPT', n: 'tolerance=none', h: 'Default error handling: fail fast',
      p: ['Record #3 is truncated JSON. With the default `errors.tolerance=none`, the converter error **fails the task**. It stays FAILED until restarted, and it will fail again on the same offset: a **poison record** stops the whole connector.', 'Fail-fast is right when every record matters and bad data must be fixed upstream before continuing.'],
      c: ['warn', 'errors.tolerance=none + a poison record = a stuck connector.'],
      f: [['k', 'cv', 'bad', '#3 JSONDecodeError']], o: { k: { hl: [3], bad: [3] }, cv: { s: 'bad', sub: 'deserialisation failed' }, sk: { s: 'bad', sub: 'task FAILED at offset 3' } }, m: ['2', '0', 'FAILED'] },
    { tag: 'CONCEPT', n: 'tolerance=all', h: 'Tolerating bad records with a dead-letter topic',
      p: ['`errors.tolerance=all` skips records that fail in the **converter** or an **SMT**. For **sink** connectors, `errors.deadletterqueue.topic.name` sends the original bytes to a dead-letter topic; `errors.deadletterqueue.context.headers.enable=true` adds headers such as `__connect.errors.topic`, `.offset` and `.exception.class.name`.', 'Also set `errors.log.enable=true` (and `errors.log.include.messages` carefully, they may contain PII). Source connectors have no DLQ: failures are logged and skipped.'],
      c: ['key', 'Sink DLQ keeps the raw record plus error context for later repair.'],
      add: ['dlq'], f: [['cv', 'dlq', 'warn', '#3, #4']], o: { k: { hl: [3, 4], bad: [3, 4] }, cv: { s: '', sub: 'JsonConverter' }, dlq: { c: ['#3 JSONDecodeError', '#4 KeyError'], hl: [0, 1] }, sk: { s: 'good', sub: '3 records written' } }, m: ['3', '2', 'RUNNING'] },
    { tag: 'CONCEPT', n: 'Retries', h: 'Retrying transient failures',
      p: ['`errors.retry.timeout` (default 0: no retry) retries **retriable** failures in converters and SMTs, such as a Schema Registry timeout, with exponential backoff up to `errors.retry.delay.max.ms` (60 s). Combine a few minutes of retry with tolerance so transient outages do not dump good records into the DLQ.', 'Connectors have their own retry settings for writes to the target (e.g. JDBC `max.retries`, `retry.backoff.ms`).'],
      c: ['tip', 'Retry transient errors; DLQ permanent ones.'],
      o: { note: { t: 'errors.retry.timeout=300000 · errors.retry.delay.max.ms=60000' } } },
    { tag: 'THEORY', n: 'Coverage', h: 'Theory: what error handling covers',
      p: ['KIP-298 tolerance covers **conversion and transformation** errors. Failures inside the connector’s own `put()` (constraint violations, mapping conflicts) are outside it, unless the connector uses the **ErrantRecordReporter** (KIP-610, 2.6) to send individual bad records to the DLQ; many modern sinks do.', 'Some failures should stop the task anyway: authentication errors, missing tables, full disks. A DLQ is not an excuse to ignore them.'],
      c: ['warn', 'Check whether your sink reports put() failures to the DLQ.'],
      o: { note: { t: 'KIP-610: context.errantRecordReporter().report(record, error)' } } },
    { tag: 'CASE', n: 'DLQ operations', h: 'Case: operating a dead-letter topic',
      p: ['A DLQ nobody reads is silent data loss. Alert on DLQ **rate**, inspect headers to group errors, fix the producer or mapping, then **replay** repaired records into the source topic (or a retry topic) with a small tool.', 'Give the DLQ the same retention and access controls as the source data: it contains the same, possibly sensitive, payloads.'],
      c: ['key', 'Every DLQ needs an owner, an alert and a replay procedure.'],
      o: { dlq: { c: ['#3 JSONDecodeError', '#4 KeyError'], hl: [] }, note: { t: 'alert: rate(dlq.orders-sink) > 0 for 5 min → page data owner' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: SMTs and errors',
      table: [['Topic', 'Takeaway'], ['SMT position', 'Sink: after converter; source: before'], ['Toolbox', 'Insert/Replace/Mask/Cast/ValueToKey/Router/Filter'], ['Predicates', 'Apply SMT conditionally'], ['tolerance=none', 'Fail fast (default)'], ['tolerance=all + DLQ', 'Skip and park bad records (sinks)'], ['KIP-610', 'Connector-reported errant records']],
      c: ['key', 'Keep transforms simple and make bad records visible, not fatal or silent.'],
      o: { note: { t: 'Next: change data capture with Debezium.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE AN SMT CHAIN WITH errors.tolerance AND A DEAD-LETTER TOPIC', src: `
import json

# --- a few SMTs re-implemented as pure functions on (topic, key, value, headers) ---
def value_to_key(field):
    def t(r):
        return {**r, "key": r["value"][field]}
    return t

def mask_field(*fields):
    def t(r):
        return {**r, "value": {k: ("****" if k in fields else v) for k, v in r["value"].items()}}
    return t

def regex_router(prefix_from, prefix_to):
    def t(r):
        topic = r["topic"]
        if topic.startswith(prefix_from):
            topic = prefix_to + topic[len(prefix_from):]
        return {**r, "topic": topic}
    return t

def filter_if(predicate):                     # Filter SMT + predicate: drop matching records
    def t(r):
        return None if predicate(r) else r
    return t

is_tombstone = lambda r: r["value"] is None

def json_converter(raw):                      # converter runs before sink SMTs
    return json.loads(raw) if raw is not None else None

CHAIN = [filter_if(is_tombstone), value_to_key("order_id"), mask_field("card"),
         regex_router("pg.", "lake.")]

def run(records, tolerance):
    delivered, dlq = [], []
    for offset, raw in enumerate(records):
        try:
            rec = {"topic": "pg.orders", "key": None, "value": json_converter(raw), "headers": {}}
            for smt in CHAIN:
                rec = smt(rec)
                if rec is None:
                    break
            if rec is not None:
                delivered.append(rec)
        except (ValueError, KeyError, TypeError) as e:
            if tolerance == "none":
                return delivered, dlq, f"task FAILED at offset {offset}: {type(e).__name__}"
            dlq.append({"value": raw, "headers": {
                "__connect.errors.topic": "pg.orders", "__connect.errors.offset": offset,
                "__connect.errors.exception.class.name": type(e).__name__}})
    return delivered, dlq, "task RUNNING"

RECORDS = ['{"order_id": 1, "card": "4111111111111111", "total": 20}',
           None,                                          # tombstone
           '{"order_id": 2, "card": "5500000000000004", "total": 35}',
           '{"order_id": 3, "total": ',                   # poison: truncated JSON
           '{"total": 50}',                               # poison: no order_id
           '{"order_id": 6, "card": "340000000000009", "total": 12}']

for tol in ("none", "all"):
    ok, dlq, state = run(RECORDS, tol)
    print(f"errors.tolerance={tol}: {state}; delivered={len(ok)} dlq={len(dlq)}")
ok, dlq, _ = run(RECORDS, "all")
print("first delivered:", ok[0])
print("dlq headers:", [d["headers"]["__connect.errors.exception.class.name"] for d in dlq])
# Real config: "transforms": "dropNull,key,mask,route", "predicates": "isTomb",
#  "errors.tolerance": "all", "errors.deadletterqueue.topic.name": "dlq.orders-sink",
#  "errors.deadletterqueue.context.headers.enable": "true", "errors.log.enable": "true"` },
  quiz: [
    ['In a sink connector, when do SMTs run?', ['Before the converter', 'After the converter, before the connector put()', 'On the broker', 'After the write'], 1, 'Converter first.'],
    ['What does errors.tolerance=all do with a record that fails conversion?', ['Fails the task', 'Skips it (to the DLQ for sinks if configured)', 'Retries forever', 'Rewrites it'], 1, 'Skip + park.'],
    ['Which SMT copies value fields into the key?', ['ExtractField', 'ValueToKey', 'HoistField', 'Cast'], 1, 'Key from value.'],
  ],
},

'debezium-cdc': {
  min: 28, ref: 'Debezium documentation (PostgreSQL and MySQL connectors, snapshots, signals, outbox event router) · DEDS ch.4 (CDC) · DDIA ch.11 (Change Data Capture) · KDG ch.9',
  learn: ['Explain log-based CDC and why it beats polling', 'Read a Debezium change event: before, after, op, source', 'Understand initial and incremental snapshots', 'Run Debezium safely: replication slots, binlog retention, heartbeats, schema history', 'Apply events idempotently and use ExtractNewRecordState and the outbox router'],
  met: ['Phase', 'Op', 'Slot lag'],
  nodes: {
    app: { x: 110, y: 100, l: 'Shop service', i: 'user', sub: 'INSERT/UPDATE/DELETE', w: 190 },
    db: { k: 'db', x: 110, y: 270, l: 'Postgres', sub: 'WAL · slot debezium', w: 190 },
    dz: { x: 410, y: 270, l: 'Debezium connector', i: 'play', sub: 'pgoutput · publication', w: 230 },
    k: { k: 'chips', x: 720, y: 270, w: 300, l: 'shop.public.customers', c: ['…'], mono: true },
    ev: { k: 'text', x: 720, y: 100, w: 360, l: 'CHANGE EVENT', t: '—' },
    note: { k: 'text', x: 450, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Log-based CDC', h: 'Read the database’s own log',
      p: ['Every database already records each committed change in a log for recovery and replication: Postgres’s **WAL**, MySQL’s **binlog**. **Log-based change data capture** reads that log and turns each row change into an event. Unlike polling, it sees **every** insert, update and delete, in commit order, with low latency and little load.', '**Debezium** implements this as Kafka Connect source connectors for Postgres, MySQL, SQL Server, Oracle, MongoDB and others.'],
      c: ['key', 'CDC turns the database log into a stream: every change, in order.'],
      show: ['app', 'db', 'dz', 'k', 'note'], f: [['app', 'db', 'acc2', 'SQL'], ['db', 'dz', 'acc2', 'logical decoding'], ['dz', 'k', 'acc2', 'events']], o: { note: { t: 'Postgres: wal_level=logical · replication slot + publication · MySQL: binlog_format=ROW' } }, m: ['–', '–', '0'] },
    { tag: 'CONCEPT', n: 'Postgres setup', h: 'How Debezium reads Postgres',
      p: ['Postgres needs `wal_level=logical`. Debezium creates a **replication slot** (a durable cursor in the WAL) and uses the built-in **pgoutput** plugin with a **publication** listing the tables. It confirms the LSN it has processed so Postgres can recycle WAL older than it.', 'For MySQL, Debezium acts as a replica reading the **row-based binlog** (`binlog_row_image=FULL`), tracking file/position or GTID, and keeps a **schema history topic** to interpret old events after DDL changes.'],
      c: ['tip', 'Slot/binlog position = the connector’s source offset.'],
      o: { db: { sub: 'slot debezium @ LSN 0/1A2B3C' }, dz: { sub: 'source offset: lsn 0/1A2B3C' } } },
    { tag: 'CONCEPT', n: 'Snapshot', h: 'Initial snapshot, then streaming',
      p: ['A new connector first takes a **consistent snapshot** of existing rows (`snapshot.mode=initial`), emitting `op: "r"` (read) events, then switches to **streaming** from the log position at which the snapshot was consistent, so nothing is missed or duplicated across the switch.', '**Incremental snapshots** (signal-driven, chunked by primary key with watermarks) can (re)snapshot tables later **while streaming continues**: useful for adding tables or repairing data without stopping the connector.'],
      c: ['key', 'Snapshot (op r) → stream (c/u/d) from a consistent log position.'],
      add: ['ev'], f: [['db', 'dz', 'acc2', 'SELECT * (snapshot)']], o: { k: { c: ['r id1', 'r id2'], hl: [0, 1] }, ev: { t: 'op: r · source.snapshot: true · after: {id: 1, email: a@x.io, tier: gold}' } }, m: ['snapshot', 'r', '0'] },
    { tag: 'CONCEPT', n: 'Envelope', h: 'The change event envelope',
      p: ['Each event value has `before` (row before the change), `after` (row after), `op` (`c` create, `u` update, `d` delete, `r` snapshot read), `ts_ms`, and a `source` block (database, table, LSN or binlog position, transaction id, snapshot flag). The **key** is the table’s primary key, so changes to one row stay ordered in one partition.', 'Topic per table: `<topic.prefix>.<schema>.<table>`, e.g. `shop.public.customers`.'],
      c: ['key', 'Key = primary key; value = before/after/op/source.'],
      f: [['app', 'db', 'acc2', 'UPDATE tier=gold WHERE id=2']], o: { k: { c: ['r id1', 'r id2', 'c id3', 'u id2'], hl: [3] }, ev: { t: 'op: u · before: {id 2, tier: free} · after: {id 2, tier: gold} · source.lsn: 220' } }, m: ['streaming', 'u', '0'] },
    { tag: 'CONCEPT', n: 'Deletes', h: 'Deletes and tombstones',
      p: ['A DELETE produces an event with `op: "d"`, the old row in `before` and `after: null`, followed by a **tombstone** (same key, null value; `tombstones.on.delete=true` by default) so that a compacted topic can eventually drop the key entirely.', 'In Postgres, `before` contains only key columns unless the table has `REPLICA IDENTITY FULL`; set it when consumers need old values of updates and deletes.'],
      c: ['warn', 'Without REPLICA IDENTITY FULL, Postgres before-images hold only the key.'],
      f: [['app', 'db', 'acc2', 'DELETE id=1']], o: { k: { c: ['r id1', 'r id2', 'c id3', 'u id2', 'd id1', 'null'], hl: [4, 5] }, ev: { t: 'op: d · before: {id 1, …} · after: null → then tombstone key {id: 1}' } }, m: ['streaming', 'd', '0'] },
    { tag: 'CONCEPT', n: 'Unwrap', h: 'Flattening and routing events',
      p: ['Many sinks want plain rows, not envelopes. The **ExtractNewRecordState** SMT keeps only `after`, optionally adds fields like `__op` and `__source_ts_ms`, and turns deletes into tombstones or rewrites them with a `__deleted` flag.', 'For publishing domain events instead of table rows, the **outbox event router** SMT reads an `outbox` table and routes each row to a topic named after its aggregate type, with the aggregate id as key (module 14).'],
      c: ['tip', 'unwrap for row-shaped sinks; outbox router for public domain events.'],
      o: { ev: { t: 'unwrap → {id: 2, email: b@x.io, tier: gold, __op: u}' }, note: { t: 'transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState · delete.handling.mode=rewrite' } } },
    { tag: 'CASE', n: 'Slot growth', h: 'Case: the connector stops, the disk fills',
      p: ['The Connect cluster is down for a day. Postgres must keep **all WAL since the slot’s confirmed LSN**, so `pg_wal` grows until the disk fills and the database stops. Also, on a busy server where captured tables are quiet, the slot may not advance because Debezium has nothing to confirm.', 'Mitigate: alert on slot lag (`pg_replication_slots`), set `max_slot_wal_keep_size` (PG 13+) as a safety valve, enable `heartbeat.interval.ms` (with a heartbeat action query) so the offset advances, and drop slots of retired connectors.'],
      c: ['warn', 'An abandoned replication slot can take down the source database.'],
      o: { db: { s: 'bad', sub: 'pg_wal 380 GB · slot lag 22 h' }, dz: { s: 'bad', sub: 'stopped' }, note: { t: 'SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) FROM pg_replication_slots;' } }, m: ['stopped', '–', '22 h'] },
    { tag: 'CONCEPT', n: 'Guarantees', h: 'Delivery guarantees and idempotent apply',
      p: ['Debezium connectors are **at-least-once** by default: after a restart they resume from the last committed source offset and may re-emit some events. Consumers should apply events idempotently, e.g. track the last applied LSN per key and ignore older positions, or upsert by primary key.', 'Recent Debezium releases support Kafka Connect’s **exactly-once source** mode (KIP-618) for several connectors, which removes duplicates in Kafka for read_committed consumers.'],
      c: ['key', 'Apply CDC idempotently: upsert by key, skip positions already applied.'],
      o: { db: { s: '', sub: 'WAL · slot debezium' }, dz: { s: 'good', sub: 'resumed at lsn 210' }, k: { c: ['c id3', 'u id2', 'd id1', 'null', 'c id3 (replay)'], hl: [4], bad: [4] }, note: { t: 'consumer: if lsn <= applied_lsn[key]: skip' } }, m: ['streaming', 'c', '0'] },
    { tag: 'TRADE-OFF', n: 'Pitfalls', h: 'Trade-off: CDC pitfalls to plan for',
      table: [['Pitfall', 'Mitigation'], ['Schema changes (DDL)', 'Registry compatibility; MySQL schema history topic (infinite retention)'], ['Huge transactions', 'Memory/queue sizing; avoid mass updates'], ['TOAST / large columns unchanged', 'Placeholder value; REPLICA IDENTITY FULL or reselect'], ['Binlog purged before read', 'Retention > max downtime; re-snapshot'], ['Leaking internal tables', 'Outbox pattern / curated topics'], ['Failover of source DB', 'Slot failover support or re-snapshot']],
      p: ['CDC is a strong integration tool, but it couples consumers to table structure unless you curate the output.'],
      c: ['tip', 'Treat raw CDC topics as internal; publish curated events to other teams.'],
      o: { note: { t: 'Raw CDC = internal; public = outbox events or stream-processed views' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Debezium CDC',
      table: [['Concept', 'Takeaway'], ['Source', 'WAL/binlog via slot or replica protocol'], ['Snapshot', 'Initial (op r) + incremental via signals'], ['Event', 'before, after, op, source, ts_ms'], ['Deletes', 'op d + tombstone'], ['Ops', 'Slot lag, heartbeats, schema history'], ['Apply', 'Idempotent by key and position']],
      c: ['key', 'CDC gives every change in order; operate the slot and apply idempotently.'],
      o: { note: { t: 'Next module: Kafka Streams.' } } },
  ],
  code: { title: 'PYTHON · APPLY DEBEZIUM CHANGE EVENTS IDEMPOTENTLY TO A REPLICA (simulation)', src: `
import json

def ev(op, before, after, lsn, snapshot="false"):
    """A Debezium change event value (JSON converter, schemas disabled)."""
    return json.dumps({"before": before, "after": after, "op": op, "ts_ms": 1764770400000 + lsn,
                       "source": {"connector": "postgresql", "db": "shop", "schema": "public",
                                  "table": "customers", "lsn": lsn, "snapshot": snapshot}})

TOPIC = "shop.public.customers"                 # <topic.prefix>.<schema>.<table>
STREAM = [
    ('{"id": 1}', ev("r", None, {"id": 1, "email": "a@x.io", "tier": "gold"}, 100, "true")),
    ('{"id": 2}', ev("r", None, {"id": 2, "email": "b@x.io", "tier": "free"}, 100, "last")),
    ('{"id": 3}', ev("c", None, {"id": 3, "email": "c@x.io", "tier": "free"}, 210)),
    ('{"id": 2}', ev("u", {"id": 2, "email": "b@x.io", "tier": "free"},
                     {"id": 2, "email": "b@x.io", "tier": "gold"}, 220)),
    ('{"id": 1}', ev("d", {"id": 1, "email": "a@x.io", "tier": "gold"}, None, 230)),
    ('{"id": 1}', None),                                           # tombstone after delete
    ('{"id": 3}', ev("c", None, {"id": 3, "email": "c@x.io", "tier": "free"}, 210)),  # replay
]

replica, applied_lsn, stats = {}, {}, {"applied": 0, "skipped_replay": 0, "tombstones": 0}
for key_json, value_json in STREAM:
    key = json.loads(key_json)["id"]
    if value_json is None:
        stats["tombstones"] += 1                # lets log compaction remove the key later
        continue
    change = json.loads(value_json)
    lsn = change["source"]["lsn"]
    if change["op"] != "r" and lsn <= applied_lsn.get(key, -1):
        stats["skipped_replay"] += 1            # at-least-once delivery: ignore old positions
        continue
    if change["op"] in ("r", "c", "u"):
        replica[key] = change["after"]
    elif change["op"] == "d":
        replica.pop(key, None)
    applied_lsn[key] = lsn
    stats["applied"] += 1

print("replica:", replica)
print("stats:", stats)
upd = json.loads(STREAM[3][1])
changed = {k for k in upd["after"] if upd["before"][k] != upd["after"][k]}
print("fields changed by the update:", changed)
# Connector config: {"connector.class": "io.debezium.connector.postgresql.PostgresConnector",
#  "plugin.name": "pgoutput", "slot.name": "debezium", "publication.name": "dbz_pub",
#  "topic.prefix": "shop", "table.include.list": "public.customers,public.orders",
#  "heartbeat.interval.ms": "10000", "snapshot.mode": "initial"}` },
  quiz: [
    ['What does op "r" mean in a Debezium event?', ['Replace', 'A row read during a snapshot', 'Rollback', 'Retry'], 1, 'Snapshot read.'],
    ['What follows a delete event by default?', ['Nothing', 'A tombstone with the same key', 'A snapshot', 'An update'], 1, 'For compaction.'],
    ['What can an inactive Postgres replication slot cause?', ['Nothing', 'WAL accumulation that can fill the disk', 'Data loss in Kafka', 'Faster queries'], 1, 'Retained WAL.'],
  ],
},
};
