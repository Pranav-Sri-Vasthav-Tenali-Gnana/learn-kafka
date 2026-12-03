// Module 01 · Kafka Fundamentals (KDG ch.1–2, DDIA ch.11, DEDS ch.3). Original text; books cited as further reading.
export default {
'why-kafka': {
  min: 16, ref: 'KDG ch.1 (Meet Kafka) · DDIA ch.11 (Transmitting Event Streams) · DEDS ch.3–4',
  learn: ['Explain why point-to-point integrations stop scaling', 'Contrast queues, pub/sub and a log-based broker', 'Describe Kafka in one sentence: a partitioned, replicated, retained commit log', 'Explain why retention and replay change how systems are built', 'Know the common use cases and what Kafka is not for'],
  met: ['Integrations', 'Coupling', 'Replay'],
  nodes: {
    p1: { x: 120, y: 110, l: 'Orders svc', i: 'server', w: 150 },
    p2: { x: 120, y: 260, l: 'Clickstream', i: 'globe', w: 150 },
    p3: { x: 120, y: 410, l: 'Payments svc', i: 'dollar', w: 150 },
    log: { k: 'chips', x: 500, y: 260, w: 300, l: 'topic: events (append-only log)', c: ['0', '1', '2', '3', '4', '5', '6', '7', '8', '…'], mono: true },
    c1: { x: 870, y: 110, l: 'Search index', i: 'search', w: 150 },
    c2: { x: 870, y: 260, l: 'Analytics', i: 'chart', w: 150 },
    c3: { x: 870, y: 410, l: 'Fraud model', i: 'brain', w: 150 },
    note: { k: 'text', x: 500, y: 450, w: 380, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Integration mess', h: 'Every service talking to every other service',
      p: ['A company starts with a handful of services. Orders needs to tell Search, Analytics and Fraud about each new order; Clickstream feeds Analytics and the recommender; Payments feeds Fraud and Accounting. Each connection is written separately: an HTTP call here, a nightly CSV there, a database another team reads directly.', 'With **N** producers of data and **M** consumers, point-to-point wiring grows towards **N × M** custom pipelines, each with its own format, retry logic and failure modes. Three producers and three consumers already means nine links to build, monitor and keep compatible.'],
      c: ['key', 'Point-to-point integration scales as N × M pipelines; a shared log scales as N + M connections.'],
      show: ['p1', 'p2', 'p3', 'c1', 'c2', 'c3', 'note'], f: [['p1', 'c1', 'acc2', ''], ['p1', 'c2', 'acc2', ''], ['p1', 'c3', 'acc2', ''], ['p2', 'c2', 'acc2', ''], ['p2', 'c1', 'acc2', ''], ['p3', 'c3', 'acc2', ''], ['p3', 'c2', 'acc2', '']],
      o: { note: { t: '3 producers × 3 consumers = up to 9 bespoke pipelines' } }, m: ['!9 links', '!tight', 'none'] },
    { tag: 'PROBLEM', n: 'Coupling', h: 'Synchronous calls couple everyone’s uptime',
      p: ['When Orders calls Fraud synchronously, an outage or slow deploy in Fraud becomes an outage in checkout. When Analytics is down for maintenance, the events sent to it during that window are simply lost unless every sender builds its own buffering.', 'Speed is coupled too: if Clickstream emits 200,000 events/s during a sale and Analytics can only ingest 50,000/s, something must buffer the difference. Without a buffer the producer is throttled or data is dropped.'],
      c: ['warn', 'Direct integration couples availability (one outage spreads) and speed (the slowest reader sets the pace).'],
      o: { c2: { s: 'bad', badge: 'DOWN' }, note: { t: 'Analytics down → events sent to it are lost; producers retry or drop' } }, m: ['!9 links', '!uptime + speed', 'none'] },
    { tag: 'CONCEPT', n: 'Queues vs pub/sub', h: 'Two classic messaging models',
      p: ['A **message queue** (RabbitMQ, ActiveMQ, SQS) distributes work: each message goes to **one** of the competing consumers, and is deleted once that consumer acknowledges it. Great for jobs; but a second team cannot read the same messages later, and order is hard to keep once several consumers work in parallel.', '**Publish/subscribe** broadcasts: every subscriber receives every message. Classic brokers deliver to whoever is subscribed **right now** and keep nothing afterwards, so a subscriber that joins tomorrow sees nothing from today.'],
      table: [['Model', 'Who gets a message', 'After delivery', 'Late joiner sees'], ['Queue', 'One consumer', 'Deleted on ack', 'Only new messages'], ['Pub/sub (classic)', 'Every current subscriber', 'Discarded', 'Only new messages'], ['Log (Kafka)', 'Every group; one member per partition', 'Kept until retention', 'Everything still retained']],
      c: ['key', 'Queues share work, pub/sub broadcasts; neither keeps history. A log does both and keeps history.'],
      o: { c2: { s: '', badge: null }, note: { t: 'Queue: delete on ack · Pub/sub: deliver to current subscribers only' } }, f: [], m: ['9 links', 'tight', 'none'] },
    { tag: 'CONCEPT', n: 'The log', h: 'The log: an ordered, append-only, retained sequence',
      p: ['A **log** is the simplest storage abstraction: records are appended to the end and each gets a sequential position, the **offset**. Nothing is modified in place. Readers do not remove records; each reader just remembers **how far it has read** and asks for “everything after offset 41”.', 'Because reading is non-destructive, any number of independent readers can consume the same data at their own pace, and a reader can **rewind**. DDIA calls this a *log-based message broker*: it combines the durability of a database log with the fan-out of messaging.'],
      c: ['key', 'Appends get increasing offsets; readers track their own position; reading never deletes.'],
      add: ['log'], o: { log: { hl: [0, 1, 2, 3, 4, 5, 6, 7, 8] }, note: { t: 'Append at the end · each record gets the next offset · nobody deletes on read' } },
      f: [['p1', 'log', 'acc2', 'append'], ['p2', 'log', 'acc2', 'append'], ['p3', 'log', 'acc2', 'append']], m: ['+3 + 3', 'loose', 'yes'] },
    { tag: 'CONCEPT', n: 'Kafka in one picture', h: 'Kafka: a partitioned, replicated commit log',
      p: ['Apache Kafka (built at LinkedIn around 2010, open-sourced in 2011, an Apache top-level project since 2012) turns the log into a distributed service. A **topic** is a named log split into **partitions** for parallelism; partitions are spread over **brokers** and **replicated** for fault tolerance. **Producers** append; **consumers** read in **consumer groups** that share the partitions.', 'Now each producer writes once and each consumer reads once: **N + M** connections instead of N × M. Producers do not know who reads; consumers do not know who writes. The log is the contract.'],
      c: ['key', 'Kafka = topics split into partitions, replicated across brokers, written by producers, read by consumer groups.'],
      f: [['p1', 'log', 'acc2', 'produce'], ['p2', 'log', 'acc2', ''], ['p3', 'log', 'acc2', ''], ['log', 'c1', 'good', 'consume'], ['log', 'c2', 'good', ''], ['log', 'c3', 'good', '']],
      o: { note: { t: '3 producers + 3 consumers = 6 connections, all through one log' } }, m: ['+6 links', '+decoupled', 'yes'] },
    { tag: 'THEORY', n: 'Why it is fast', h: 'Theory: why a log can be very fast',
      p: ['Disks and SSDs are far faster at **sequential** I/O than random I/O, and Kafka only appends and scans. Writes go into the operating system’s **page cache**; recent data is usually served from memory without touching disk. Producers send **batches** of records and brokers store them as is (compressed batches stay compressed end to end). Reads use **zero-copy** (`sendfile`) to move bytes from page cache to the socket without copying through the JVM.', '**Partitioning** spreads one topic over many disks and machines, so throughput grows by adding partitions and brokers. A single modest cluster routinely sustains hundreds of MB/s; large deployments handle millions of messages per second.'],
      c: ['tip', 'Sequential I/O + page cache + batching + zero-copy + partitioning: the five reasons Kafka is fast.'],
      o: { note: { t: 'Sequential appends · page cache · batches · sendfile · partitions' } } },
    { tag: 'CONCEPT', n: 'Retention & replay', h: 'Retention turns messaging into storage',
      p: ['Kafka keeps records for a configured **retention** (default 7 days, or by size, or forever with compaction or tiered storage), not until someone reads them. So the analytics team can be down for a day and simply catch up. A new consumer can start from the **earliest** offset and rebuild its state from history. A buggy consumer can be fixed and **replayed** from an older offset.', 'This decouples systems **in time**, not only in space: writers and readers no longer need to be online together.'],
      c: ['key', 'Because data stays after it is read, consumers can be offline, start late, or replay after a bug.'],
      o: { c2: { s: 'bad', badge: 'DOWN 6h' }, log: { hl: [6, 7, 8], dim: [0, 1, 2] }, note: { t: 'Analytics was down 6 h → resumes from its last offset; nothing lost' } }, m: ['6 links', 'decoupled in time', '+any offset'] },
    { tag: 'CASE', n: 'Use cases', h: 'What Kafka is used for',
      p: ['**Activity tracking** (Kafka’s original job at LinkedIn: page views, clicks). **Messaging between microservices** (order placed → many reactions). **Metrics and log aggregation**. **Change data capture**: streaming every database change to caches, search and warehouses. **Stream processing**: fraud checks, aggregations, enrichment in real time. **Data integration** into lakes and warehouses with Kafka Connect.', 'In AI-heavy systems Kafka feeds **real-time features** to models, streams documents into **embedding and vector-index** pipelines, carries **inference requests and results** between services, and keeps an audit log of model decisions for evaluation.'],
      c: ['tip', 'Tracking, microservice events, CDC, stream processing, integration and real-time ML features.'],
      o: { c2: { s: '', badge: null }, log: { hl: [0, 1, 2, 3, 4, 5, 6, 7, 8], dim: [] }, note: { t: 'Tracking · events · CDC · streaming · integration · ML features' } }, m: ['6 links', 'decoupled', 'yes'] },
    { tag: 'TRADE-OFF', n: 'What it is not', h: 'What Kafka is not good at',
      p: ['Kafka is not a general **query** database: you read by offset or time, not “find order 42”. Ordering is guaranteed **only within a partition**. There is no per-message acknowledge-and-delete or per-message delay as in a job queue (share groups, added in Kafka 4.x, bring queue-style consumption but not everything). Very large messages (tens of MB) fit badly; store the blob elsewhere and send a reference.', 'A cluster also has a real **operational cost**: partitions to plan, replication to monitor, upgrades to run. For a few hundred messages a second between two services, a managed queue may be the simpler answer.'],
      c: ['warn', 'No ad-hoc queries, order only per partition, no per-message delete/delay, small messages preferred, real ops cost.'],
      o: { note: { t: 'Not a query DB · order per partition only · keep messages small' } } },
    { tag: 'CASE', n: 'Ecosystem', h: 'The ecosystem around the log',
      p: ['**Kafka Connect** moves data between Kafka and databases, object stores and search engines without custom code. **Kafka Streams** (a Java library) and **ksqlDB** process streams; **Apache Flink** is the other big stream processor. **Schema Registry** stores schemas so producers and consumers agree on formats. **MirrorMaker 2** copies data between clusters.', 'You can run Kafka yourself or use a managed service (Confluent Cloud, Amazon MSK, Aiven and others); several systems such as Redpanda and WarpStream speak the Kafka protocol. Clients exist for every language; this course uses **Python** (confluent-kafka, built on librdkafka) and notes where the **Java** client differs.'],
      c: ['tip', 'Connect for integration, Streams/ksqlDB/Flink for processing, Schema Registry for contracts, MM2 for multi-cluster.'],
      o: { note: { t: 'Connect · Streams · ksqlDB · Flink · Schema Registry · MirrorMaker 2' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: why Kafka',
      table: [['Idea', 'Takeaway'], ['N × M problem', 'A shared log makes it N + M'], ['Queue vs pub/sub vs log', 'A log shares work and broadcasts, and keeps history'], ['Kafka', 'Partitioned, replicated, retained commit log'], ['Speed', 'Sequential I/O, page cache, batching, zero-copy, partitions'], ['Retention', 'Consumers can lag, start late, replay'], ['Limits', 'No queries, order per partition, ops cost']],
      c: ['key', 'Kafka decouples producers from consumers in space and time by putting a durable, replayable log between them.'],
      o: { note: { t: 'Next: topics, partitions, offsets and the anatomy of a record.' } } },
  ],
  code: { title: 'PYTHON · A TINY IN-MEMORY LOG (WHY OFFSETS MAKE REPLAY EASY)', src: `class Log:
    """An append-only log: readers keep their own offsets, reading never deletes."""
    def __init__(self):
        self.records = []

    def append(self, value):
        self.records.append(value)
        return len(self.records) - 1          # the new record's offset

    def read(self, offset, max_records=10):
        return list(enumerate(self.records[offset:offset + max_records], start=offset))


log = Log()
for event in ["signup:ann", "order:42", "order:43", "refund:42"]:
    print("appended at offset", log.append(event))

positions = {"search": 0, "analytics": 0}     # each consumer group keeps its own position
batch = log.read(positions["search"])
positions["search"] = batch[-1][0] + 1        # search is fully caught up
print("search read", batch)
print("analytics has not started; it will see everything from offset", positions["analytics"])

positions["search"] = 1                       # replay after a bug fix: rewind to offset 1
print("search replays", log.read(positions["search"]))` },
  quiz: [
    ['With 4 producers and 5 consumers, how many point-to-point pipelines could you need?', ['9', '20', '5', '4'], 1, 'N × M = 20; with a shared log it is N + M = 9 connections.'],
    ['What does reading from a Kafka topic do to the record?', ['Deletes it', 'Nothing: the consumer just advances its own offset', 'Moves it to another topic', 'Locks it'], 1, 'Reads are non-destructive.'],
    ['Within what scope does Kafka guarantee order?', ['The whole cluster', 'A topic', 'A single partition', 'A broker'], 2, 'Order is per partition.'],
  ],
},

'core-concepts': {
  min: 18, ref: 'KDG ch.1 (Messages and Batches, Topics and Partitions) · Docs: Design §4.1, Implementation §5.3',
  learn: ['Name every field of a Kafka record: key, value, headers, timestamp, offset', 'Explain topics and partitions and why partitions are the unit of parallelism', 'Use keys to control which partition (and ordering) a record gets', 'Read offsets as positions: log end offset, committed offset, lag', 'Know CreateTime vs LogAppendTime and what headers are for'],
  met: ['Partitions', 'Ordering', 'Lag'],
  nodes: {
    prod: { x: 110, y: 250, l: 'Producer', i: 'server', sub: 'orders-api', w: 150 },
    p0: { k: 'chips', x: 520, y: 120, w: 360, l: 'orders · partition 0', c: ['0', '1', '2', '3', '4', '5'], mono: true },
    p1: { k: 'chips', x: 520, y: 250, w: 360, l: 'orders · partition 1', c: ['0', '1', '2', '3'], mono: true },
    p2: { k: 'chips', x: 520, y: 380, w: 360, l: 'orders · partition 2', c: ['0', '1', '2', '3', '4'], mono: true },
    cons: { x: 890, y: 250, l: 'Consumer', i: 'gear', sub: 'billing', w: 150 },
    rec: { k: 'text', x: 520, y: 470, w: 420, l: 'RECORD', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'A record', h: 'The anatomy of a record',
      p: ['Everything in Kafka is a **record** (also called a message or event). A record has a **key** (optional bytes), a **value** (bytes: the payload), optional **headers** (key–value pairs of metadata), a **timestamp**, and, once stored, an **offset** and a partition. Kafka treats key and value as opaque bytes; **serialisers** in the client turn your objects into bytes (JSON, Avro, Protobuf…).', 'Example: key `order-42`, value `{"status":"PAID","amount":1999}`, headers `trace-id=ab12, source=checkout`, timestamp `1764790000000` (milliseconds since the epoch).'],
      c: ['key', 'Record = key + value + headers + timestamp; the broker adds partition and offset. Key and value are just bytes.'],
      show: ['prod', 'rec'], o: { rec: { t: 'key=order-42 · value={status:PAID} · headers{trace-id} · ts=1764790000000' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Topics', h: 'Topics: named streams of records',
      p: ['A **topic** is a named category of records, such as `orders`, `payments` or `page-views`. Producers write to a topic name; consumers subscribe to topic names. Topics are configured individually: number of partitions, replication factor, retention, cleanup policy (delete or compact), maximum message size and more.', 'Naming conventions matter in big organisations, for example `<domain>.<entity>.<event>` such as `sales.order.placed`, or a version suffix. Internal topics start with an underscore: `__consumer_offsets` stores committed offsets and `__transaction_state` stores transactions.'],
      c: ['tip', 'A topic is a named, configurable stream. Plan names, partitions, retention and cleanup policy per topic.'],
      add: ['p0', 'p1', 'p2'], o: { rec: { t: 'topic orders: partitions=3, replication.factor=3, retention.ms=7d' } }, m: ['3', '?', '–'] },
    { tag: 'CONCEPT', n: 'Partitions', h: 'Partitions: the unit of parallelism and ordering',
      p: ['Each topic is split into **partitions**. A partition is an ordered, append-only log stored on one broker (plus replicas on others). Offsets are numbered **per partition**: partition 0 and partition 1 each have their own offset 0, 1, 2…', 'Partitions are how Kafka scales: different partitions live on different brokers and disks, and within a consumer group each partition is read by exactly one consumer at a time, so **the partition count caps a group’s parallelism**. Order is guaranteed only inside a partition.'],
      c: ['key', 'Offsets are per partition. Partitions spread load across brokers and cap consumer parallelism per group.'],
      o: { p0: { hl: [0, 1, 2, 3, 4, 5] }, p1: { hl: [0, 1, 2, 3] }, p2: { hl: [0, 1, 2, 3, 4] }, rec: { t: 'p0 has offsets 0–5, p1 has 0–3, p2 has 0–4: three independent logs' } }, m: ['3', 'per partition', '–'] },
    { tag: 'CONCEPT', n: 'Keys', h: 'Keys decide the partition',
      p: ['When a record has a **key**, the producer’s partitioner hashes it to choose a partition: the Java client uses `murmur2(key) % numPartitions`. Every record with the same key lands in the same partition, so **all events for one order stay in order**. Without a key, records are spread across partitions (the modern Java client fills a batch for one partition, then moves on: the sticky partitioner).', 'Choose keys from the entity whose events must be ordered: order id, account id, device id. Beware: changing the partition count changes `hash % n`, so existing keys can move to different partitions.'],
      c: ['key', 'Same key → same partition → ordered. No key → spread for throughput. Adding partitions remaps keys.'],
      f: [['prod', 'p1', 'acc2', 'key=order-42']], o: { p1: { c: ['0', '1', '2', '3', '4'], hl: [4] }, rec: { t: 'murmur2("order-42") % 3 = 1 → partition 1, offset 4' } }, m: ['3', 'per key', '–'] },
    { tag: 'CONCEPT', n: 'Offsets as positions', h: 'Offsets: where the log ends and where you are',
      p: ['The **log end offset** (LEO) is the offset the next appended record will get. Consumers are only allowed to read up to the **high watermark** (records replicated to all in-sync replicas; module 04). A consumer group stores a **committed offset** per partition: the offset of the **next** record it will process, not the last one it processed.', '**Lag** = end offset − committed offset. If partition 0’s end offset is 6 and billing has committed 3, billing is 3 records behind on that partition.'],
      c: ['key', 'Committed offset = next record to read. Lag = end offset − committed offset, per partition.'],
      add: ['cons'], f: [['p0', 'cons', 'good', 'next=3']], o: { p0: { hl: [0, 1, 2], dim: [] }, rec: { t: 'p0: end offset 6 · committed 3 · lag 3' } }, m: ['3', 'per partition', '!3'] },
    { tag: 'THEORY', n: 'Ordering semantics', h: 'Theory: what “ordered” really means',
      p: ['Kafka guarantees: records appended by one producer to one partition are stored in the order they were sent (given the right retry settings, module 05), and a consumer reads a partition in offset order. Across partitions there is **no ordering**, and two producers writing to one partition interleave in arrival order.', 'To get per-entity order, key by entity. To process faster than one partition allows while keeping order, you need more partitions keyed by entity, not parallel threads inside one partition that ignore keys.'],
      table: [['Need', 'Design'], ['Order per customer', 'key = customer id'], ['Global order', 'One partition (caps throughput)'], ['No order needed', 'Null key, many partitions'], ['Order + more speed', 'More partitions, same keying; or per-key parallelism inside the consumer']],
      c: ['warn', 'Global ordering costs you parallelism. Almost every real need is per-entity ordering: use keys.'],
      o: { rec: { t: 'Order is a per-partition property; keys map entities to partitions' } } },
    { tag: 'CONCEPT', n: 'Timestamps', h: 'Timestamps: CreateTime vs LogAppendTime',
      p: ['Every record carries a timestamp in milliseconds. With `message.timestamp.type=CreateTime` (default) it is set by the producer (when the record was created, or a value you supply, such as the business event time). With `LogAppendTime` the broker overwrites it with its own clock on append.', 'Timestamps drive **time-based retention**, the **time index** used by `offsetsForTimes` (seek to “yesterday 09:00”), and **event-time windows** in stream processing. Brokers can reject records whose timestamps are too far in the past or future (configurable bounds in recent versions).'],
      c: ['tip', 'CreateTime = producer/event time (default); LogAppendTime = broker time. Retention, seeks and windows use them.'],
      o: { rec: { t: 'timestamp.type=CreateTime → event time; offsetsForTimes(t) seeks by time' } } },
    { tag: 'CONCEPT', n: 'Headers', h: 'Headers: metadata without touching the payload',
      p: ['Headers (since Kafka 0.11) are an ordered list of key–value pairs where keys are strings and values are bytes. Use them for **tracing** (W3C `traceparent`), **event type** and **schema version**, **content type**, the **source** service, correlation ids, or retry counts in retry topics.', 'Headers let routers, dead-letter handlers and observability tools act on metadata without deserialising the value. Keep them small: they are stored with every record.'],
      c: ['tip', 'Put routing and tracing metadata in headers; keep business data in the value.'],
      o: { rec: { t: 'headers: traceparent=00-ab12… · event-type=OrderPaid · retry-count=0' } } },
    { tag: 'CASE', n: 'Batches', h: 'Records travel and are stored in batches',
      p: ['Producers group records for the same partition into a **record batch**; the broker writes the batch as one unit and consumers fetch whole batches. Base offset, base timestamp, producer id and sequence number live in the batch header; each record stores small deltas (varints) from those bases, keeping per-record overhead to a few bytes.', 'Compression applies to the whole batch, so larger batches compress better. This is why tuning `linger.ms` and `batch.size` matters (module 05) and why storage internals are about batches, not single records (module 02).'],
      c: ['key', 'The batch, not the record, is the unit on the wire and on disk; per-record fields are compact deltas.'],
      o: { p1: { hl: [2, 3, 4] }, rec: { t: 'batch: baseOffset=2, 3 records, compression=lz4, producerId=7, baseSequence=10' } } },
    { tag: 'TRADE-OFF', n: 'How many partitions', h: 'Trade-off: how many partitions?',
      p: ['More partitions give more parallelism (producers, brokers and consumers) and spread load. But each partition costs open files, memory for indexes and batches, replication traffic, longer failover and rebalance work. You can **add** partitions later but never remove them, and adding remaps keys.', 'A practical start: estimate target throughput ÷ per-partition throughput (producer side and consumer side), take the larger, and add headroom for growth; keep total partitions per broker in the low thousands unless you have measured more. Module 12 goes deeper.'],
      c: ['warn', 'Partitions can be added, not removed, and adding them remaps keys. Size for expected peak with headroom.'],
      o: { rec: { t: 'partitions ≥ max(target / producer-per-partition, target / consumer-per-partition)' } }, m: ['3 → ?', 'per key', '–'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the core vocabulary',
      table: [['Term', 'Meaning'], ['Record', 'key, value, headers, timestamp (+ partition, offset)'], ['Topic', 'Named, configurable stream'], ['Partition', 'Ordered log; unit of parallelism'], ['Key', 'Chooses the partition; same key keeps order'], ['Offset', 'Position in a partition; committed = next to read'], ['Lag', 'End offset − committed offset'], ['Batch', 'Unit on the wire and on disk']],
      c: ['key', 'Topics split into partitions; keys pick partitions; offsets are positions; order exists only inside a partition.'],
      o: { rec: { t: 'Next: brokers, clusters and how clients find partition leaders.' } } },
  ],
  code: { title: 'PYTHON · WHICH PARTITION? (MURMUR2 LIKE THE JAVA CLIENT)', src: `def murmur2(data: bytes) -> int:
    """Kafka's murmur2 (Java client DefaultPartitioner / BuiltInPartitioner)."""
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    length = len(data)
    h = (seed ^ length) & 0xFFFFFFFF
    for i in range(0, length - length % 4, 4):
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    tail = length % 4                         # the switch/fall-through at the end of the Java code
    rest = data[length - tail:]
    if tail >= 3: h ^= rest[2] << 16
    if tail >= 2: h ^= rest[1] << 8
    if tail >= 1:
        h ^= rest[0]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h

def partition_for(key: str, num_partitions: int) -> int:
    return (murmur2(key.encode()) & 0x7FFFFFFF) % num_partitions   # toPositive(), then modulo

for key in ["order-42", "order-43", "order-42"]:
    print(key, "->", partition_for(key, 3))      # the same key always gives the same partition
print("after growing to 6 partitions:", partition_for("order-42", 6))   # may differ!

# confluent-kafka (librdkafka) defaults to a CRC32-based partitioner; to place keys exactly
# like Java producers do, set: Producer({"bootstrap.servers": "...", "partitioner": "murmur2_random"})` },
  quiz: [
    ['A consumer group has committed offset 120 on a partition whose end offset is 150. What is the lag?', ['120', '30', '150', '270'], 1, '150 − 120 = 30.'],
    ['Which records are guaranteed to be read in the order they were written?', ['All records of a topic', 'Records in the same partition', 'Records with the same timestamp', 'Records from the same broker'], 1, 'Per-partition order.'],
    ['What happens to key → partition mapping when you add partitions?', ['Nothing', 'Keys can map to different partitions, because hash % n changes', 'Kafka migrates old data', 'Keys are rejected'], 1, 'Existing data stays put; new records may go elsewhere.'],
  ],
},

'brokers-clients': {
  min: 17, ref: 'KDG ch.1 (Brokers and Clusters), ch.6 (Request Processing) · Docs: Design §4.4 (The Producer: load balancing)',
  learn: ['Explain what a broker does and how partitions and replicas are placed', 'Follow a client from bootstrap.servers to the partition leader', 'Know what a metadata request returns and when clients refresh it', 'Understand listeners and advertised.listeners (the classic connection bug)', 'Recognise the roles of the controller, group coordinator and transaction coordinator'],
  met: ['Brokers', 'Client knows', 'Requests to'],
  nodes: {
    cli: { x: 110, y: 260, l: 'Client', i: 'code', sub: 'producer / consumer', w: 160 },
    b1: { x: 470, y: 110, l: 'Broker 1', i: 'server', sub: 'orders-0 (L), orders-2', w: 200 },
    b2: { x: 470, y: 260, l: 'Broker 2', i: 'server', sub: 'orders-1 (L), orders-0', w: 200 },
    b3: { x: 470, y: 410, l: 'Broker 3', i: 'server', sub: 'orders-2 (L), orders-1', w: 200 },
    ctl: { x: 850, y: 260, l: 'Controller quorum', i: 'flag', sub: 'KRaft · metadata log', w: 190 },
    note: { k: 'text', x: 820, y: 450, w: 330, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Brokers', h: 'A broker is a server that stores partitions',
      p: ['A **broker** is one Kafka server process (identified by `node.id`). It stores partition replicas on local disks (`log.dirs`), accepts produce requests for partitions it leads, serves fetch requests to consumers and to follower replicas, and answers metadata requests.', 'A **cluster** is a set of brokers plus a **controller quorum** (KRaft) that owns cluster metadata: which topics exist, where replicas live, who leads each partition. A single broker can handle thousands of partitions and hundreds of MB/s; clusters range from 3 brokers to hundreds.'],
      c: ['key', 'Brokers store and serve partition replicas; the controller quorum owns metadata and leader decisions.'],
      show: ['b1', 'b2', 'b3', 'ctl', 'note'], f: [['ctl', 'b1', 'dim', ''], ['ctl', 'b2', 'dim', ''], ['ctl', 'b3', 'dim', '']], o: { note: { t: '3 brokers + controller quorum = a cluster' } }, m: ['3', '–', '–'] },
    { tag: 'CONCEPT', n: 'Replicas & leaders', h: 'Every partition has one leader and some followers',
      p: ['With **replication factor** 3, each partition has three replicas on three different brokers. One replica is the **leader**: all produce requests, and by default all consumer fetches, go to it. The others are **followers** that copy the leader’s log by fetching from it.', 'Leadership is spread across brokers so that each broker leads some partitions and follows others, balancing load. Here broker 1 leads orders-0, broker 2 leads orders-1, broker 3 leads orders-2.'],
      c: ['key', 'Writes go to the partition leader; followers replicate it; leaders are spread across brokers.'],
      o: { b1: { p: 'leader: orders-0' }, b2: { p: 'leader: orders-1' }, b3: { p: 'leader: orders-2' }, note: { t: 'RF=3: 1 leader + 2 followers per partition, leaders spread out' } } },
    { tag: 'CONCEPT', n: 'Bootstrap', h: 'Bootstrap: any broker can tell you about all of them',
      p: ['A client is configured with `bootstrap.servers`, a short list such as `b1:9092,b2:9092`. It connects to **any** reachable one only to discover the cluster. List two or three so startup survives one broker being down; you never need to list every broker.', 'After bootstrap the client connects directly to the brokers it needs, using the host names those brokers **advertise**, not the bootstrap addresses.'],
      c: ['tip', 'bootstrap.servers is only a starting point: list 2–3 brokers; the client learns the rest.'],
      add: ['cli'], f: [['cli', 'b2', 'acc2', 'bootstrap']], o: { note: { t: 'bootstrap.servers=b1:9092,b2:9092 → connect to one, ask for metadata' } }, m: ['3', 'one address', 'b2'] },
    { tag: 'CONCEPT', n: 'Metadata', h: 'The metadata request',
      p: ['The client sends a **Metadata** request. Any broker answers from its cached copy of cluster metadata: the list of brokers (id, host, port, rack), and for each requested topic its partitions, the **leader** of each, the replicas, the in-sync replicas and the leader epoch.', 'The client caches this and refreshes it periodically (`metadata.max.age.ms`, default 5 minutes) and immediately when it gets an error such as `NOT_LEADER_OR_FOLLOWER` or `UNKNOWN_TOPIC_OR_PARTITION`.'],
      table: [['Metadata field', 'Example'], ['Brokers', '1 → b1:9092 (rack a), 2 → b2:9092 (rack b)…'], ['orders-0', 'leader 1, replicas [1,2,3], isr [1,2,3]'], ['orders-1', 'leader 2, replicas [2,3,1], isr [2,3]'], ['orders-2', 'leader 3, replicas [3,1,2], isr [3,1,2]']],
      c: ['key', 'Any broker returns full metadata: brokers, partition leaders, replicas, ISR. Clients cache and refresh it.'],
      f: [['b2', 'cli', 'good', 'leaders + brokers']], o: { note: { t: 'Metadata cached by every broker; refreshed by clients on errors or every 5 min' } }, m: ['3', '+leader map', 'b2'] },
    { tag: 'CONCEPT', n: 'Talk to leaders', h: 'Clients send requests straight to partition leaders',
      p: ['With the leader map, a producer groups batches by **destination broker** and sends one Produce request per broker containing batches for all partitions that broker leads. A consumer sends Fetch requests to the leaders of its assigned partitions (or to a nearby follower if follower fetching is enabled, module 04).', 'There is no proxy or router in the data path: clients do the routing. That is why every client must be able to reach every broker directly.'],
      c: ['key', 'No router: clients route by partition leader and must reach every broker directly.'],
      f: [['cli', 'b1', 'acc2', 'orders-0'], ['cli', 'b2', 'acc2', 'orders-1'], ['cli', 'b3', 'acc2', 'orders-2']], o: { note: { t: 'One Produce request per broker carries batches for all partitions it leads' } }, m: ['3', 'leader map', 'all leaders'] },
    { tag: 'PROBLEM', n: 'Advertised listeners', h: 'The classic bug: advertised.listeners',
      p: ['A broker binds to `listeners` (where it accepts connections, e.g. `PLAINTEXT://0.0.0.0:9092`) and tells clients to reach it via `advertised.listeners` (what goes into metadata, e.g. `PLAINTEXT://b1.internal:9092`). If a broker in Docker advertises `localhost:9092` or an internal host name, a client outside **bootstraps fine** and then fails or hangs connecting to the leader it was told about.', 'Fix: define one listener per network (for example `INTERNAL://kafka:29092` for containers and `EXTERNAL://localhost:9092` for the host), map each to a security protocol, and advertise names each audience can resolve.'],
      c: ['warn', 'Bootstrap works but produce/consume fails → check advertised.listeners: clients use those addresses after bootstrap.'],
      o: { b1: { s: 'bad', badge: 'UNREACHABLE' }, note: { t: 'Advertised b1.internal:9092 is not resolvable from the laptop' } }, f: [['cli', 'b2', 'good', 'bootstrap ok'], ['cli', 'b1', 'hot', 'connect fails']], m: ['3', 'wrong host', '!timeouts'] },
    { tag: 'CONCEPT', n: 'Leader moves', h: 'When a leader changes',
      p: ['If broker 1 dies, the controller elects a new leader for orders-0 from its in-sync replicas (say broker 2) and publishes the change. A producer still sending to broker 1 gets a connection error or `NOT_LEADER_OR_FOLLOWER`, refreshes metadata, and retries against broker 2. With retries and idempotence enabled (modules 05 and 04), this is invisible to the application apart from a latency blip.', 'Clients also learn the **leader epoch** so they can ignore stale metadata and detect log truncation.'],
      c: ['key', 'On NOT_LEADER errors clients refresh metadata and retry against the new leader.'],
      o: { b1: { s: 'bad', badge: 'DOWN', p: null }, b2: { p: 'leader: orders-0, orders-1' }, note: { t: 'orders-0 leader 1 → 2 (epoch 7 → 8); clients refresh and retry' } }, f: [['ctl', 'b2', 'acc2', 'new leader'], ['cli', 'b2', 'acc2', 'retry']], m: ['2 alive', 'refreshed', 'b2, b3'] },
    { tag: 'CONCEPT', n: 'Coordinators', h: 'Other broker roles: coordinators',
      p: ['Some brokers also act as coordinators. The **group coordinator** for a consumer group is the leader of the `__consumer_offsets` partition that the group id hashes to; it manages membership, rebalances and committed offsets. The **transaction coordinator** for a `transactional.id` is the leader of the matching `__transaction_state` partition. Clients find them with a **FindCoordinator** request.', 'The **controller** is different: in KRaft it is a separate quorum (or a role on some nodes) that manages metadata, while the active controller makes leadership decisions.'],
      c: ['tip', 'Group and transaction coordinators are ordinary brokers chosen by hashing ids to internal-topic partitions.'],
      o: { b1: { s: '', badge: null, p: null }, b3: { p: 'group coordinator: billing' }, note: { t: 'hash("billing") % 50 → __consumer_offsets-17 → leader b3 = coordinator' } }, f: [['cli', 'b3', 'acc2', 'FindCoordinator']], m: ['3', 'coordinator', 'b3'] },
    { tag: 'CASE', n: 'Racks', h: 'Racks and availability zones',
      p: ['Set `broker.rack` (for example to the cloud availability zone). Replica placement then spreads each partition’s replicas across racks, so losing a whole zone loses at most one replica of each partition.', 'Racks also enable **follower fetching** (KIP-392): a consumer that sets `client.rack` can read from a replica in its own zone, saving cross-zone network costs, which in clouds can rival the cost of the brokers themselves.'],
      c: ['tip', 'broker.rack = AZ: replicas spread across zones; consumers with client.rack can fetch from a same-zone replica.'],
      o: { b1: { sub: 'rack us-east-1a' }, b2: { sub: 'rack us-east-1b' }, b3: { sub: 'rack us-east-1c' }, note: { t: 'Lose a zone → lose 1 of 3 replicas per partition, not the data' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: brokers and clients',
      table: [['Concept', 'Takeaway'], ['Broker', 'Stores and serves partition replicas'], ['Leader / follower', 'Writes go to the leader; followers fetch'], ['bootstrap.servers', 'A few brokers to discover the rest'], ['Metadata', 'Brokers, leaders, replicas, ISR; refreshed on errors'], ['advertised.listeners', 'Addresses clients actually use'], ['Coordinators', 'Brokers leading internal-topic partitions'], ['broker.rack', 'Zone-aware placement and fetching']],
      c: ['key', 'Clients bootstrap, fetch metadata, then talk directly to partition leaders; misadvertised addresses break this.'],
      o: { b1: { s: '', badge: null }, note: { t: 'Next: run a cluster and write the first producer and consumer.' } }, f: [] },
  ],
  code: { title: 'PYTHON · INSPECT CLUSTER METADATA WITH CONFLUENT-KAFKA ADMINCLIENT', src: `from confluent_kafka.admin import AdminClient

admin = AdminClient({"bootstrap.servers": "localhost:9092"})
md = admin.list_topics(timeout=10)            # a Metadata request to one bootstrap broker

print("cluster id:", md.cluster_id, "controller id:", md.controller_id)
for b in md.brokers.values():
    print(f"broker {b.id}: {b.host}:{b.port}")  # these are the ADVERTISED addresses

topic = md.topics.get("orders")
if topic is None or topic.error:
    print("topic orders not found:", topic.error if topic else "")
else:
    for p in sorted(topic.partitions.values(), key=lambda p: p.id):
        print(f"orders-{p.id}: leader={p.leader} replicas={p.replicas} isr={p.isrs}")

# Java equivalent: Admin.create(props).describeTopics(List.of("orders")).allTopicNames().get()` },
  quiz: [
    ['Why list two or three brokers in bootstrap.servers?', ['Each broker holds different metadata', 'So startup still works if one is down; any one returns the full metadata', 'Clients send data to all of them', 'It is required by ACLs'], 1, 'Any broker can answer metadata.'],
    ['A client in your laptop bootstraps but every produce times out. Most likely cause?', ['Too few partitions', 'Brokers advertise addresses the laptop cannot reach', 'Wrong serializer', 'Compression mismatch'], 1, 'advertised.listeners.'],
    ['Which broker is the group coordinator for group “billing”?', ['The controller', 'The leader of the __consumer_offsets partition that “billing” hashes to', 'Broker 0', 'A random broker'], 1, 'Found via FindCoordinator.'],
  ],
},

'first-pipeline': {
  min: 20, ref: 'KDG ch.2 (Installing Kafka), ch.3–4 (first producer and consumer) · Docs: Quickstart',
  learn: ['Start a single-node KRaft cluster with Docker or the tarball', 'Create, describe and inspect topics with the CLI tools', 'Write a Python producer with delivery callbacks, poll() and flush()', 'Write a Python consumer loop with a group, offset reset and commits', 'Read consumer group lag with kafka-consumer-groups'],
  met: ['Cluster', 'Topic', 'Group lag'],
  nodes: {
    dock: { x: 140, y: 110, l: 'docker run', i: 'layers', sub: 'apache/kafka:4.x', w: 180 },
    k: { x: 500, y: 110, l: 'Kafka node', i: 'server', sub: 'broker + controller', w: 190 },
    cliT: { x: 140, y: 260, l: 'kafka-topics.sh', i: 'code', sub: 'create / describe', w: 180 },
    prod: { x: 140, y: 410, l: 'producer.py', i: 'play', sub: 'confluent-kafka', w: 180 },
    topic: { k: 'chips', x: 500, y: 300, w: 300, l: 'orders (3 partitions)', c: ['p0', 'p1', 'p2'] },
    cons: { x: 860, y: 300, l: 'consumer.py', i: 'gear', sub: 'group: billing', w: 180 },
    grp: { x: 860, y: 110, l: 'consumer-groups.sh', i: 'chart', sub: '--describe', w: 190 },
    note: { k: 'text', x: 500, y: 450, w: 440, l: 'TERMINAL', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Start a cluster', h: 'Start a single-node KRaft cluster',
      p: ['Since Kafka 4.0 there is no ZooKeeper: one process can be both **broker** and **controller** (combined mode, fine for development). The quickest start is the official image: `docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.0`. It formats storage and listens on `localhost:9092`.', 'Without Docker (Java 17+): download the release, then `KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"`, `bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties`, and `bin/kafka-server-start.sh config/server.properties`. Formatting writes `meta.properties` with the cluster id into each log directory.'],
      c: ['tip', 'Development: one combined node. Production: separate controllers (3 or 5) and several brokers (module 03).'],
      show: ['dock', 'k', 'note'], f: [['dock', 'k', 'acc2', 'start']], o: { k: { s: 'good', badge: 'UP' }, note: { t: '$ docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.0' } }, m: ['+1 node', '–', '–'] },
    { tag: 'CONCEPT', n: 'Create a topic', h: 'Create and describe a topic',
      p: ['`kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --replication-factor 1` (inside the container the scripts live in `/opt/kafka/bin`). Replication factor 1 is only for a single node; production uses 3.', '`--describe --topic orders` prints each partition’s leader, replicas and ISR. Topic-level settings can be passed with `--config retention.ms=86400000`. Automatic topic creation (`auto.create.topics.enable`) is convenient locally but usually disabled in production so typos do not create topics with default settings.'],
      c: ['warn', 'Disable auto topic creation in production; create topics deliberately with the right partitions, RF and configs.'],
      add: ['cliT', 'topic'], f: [['cliT', 'k', 'acc2', 'CreateTopics']], o: { note: { t: 'Topic: orders PartitionCount: 3 ReplicationFactor: 1 · Partition: 0 Leader: 1 Replicas: 1 Isr: 1' } }, m: ['1 node', '+orders ×3', '–'] },
    { tag: 'CONCEPT', n: 'Console clients', h: 'Console producer and consumer',
      p: ['Try the round trip by hand: `kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --property parse.key=true --property key.separator=:` then type `order-1:{"amount":10}`. In another terminal: `kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --property print.key=true --property print.partition=true --property print.offset=true`.', 'Without `--from-beginning` a new console consumer starts at the **end** and only sees new records: the default `auto.offset.reset=latest`. `kcat` (formerly kafkacat) is a handy alternative for scripting and inspection.'],
      c: ['key', 'A brand-new group starts at the end unless auto.offset.reset=earliest (or --from-beginning).'],
      o: { topic: { hl: [0, 1, 2] }, note: { t: '> order-1:{"amount":10}   →   Partition:1 Offset:0 order-1 {"amount":10}' } } },
    { tag: 'CONCEPT', n: 'Python producer', h: 'A Python producer with delivery reports',
      p: ['`pip install confluent-kafka`. Create `Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True, "acks": "all", "linger.ms": 5, "compression.type": "lz4"})`. `produce(topic, key=..., value=..., callback=on_delivery)` is **asynchronous**: it only puts the record into a local queue.', 'The delivery callback runs when you call `poll()` (or `flush()`) and tells you the partition and offset, or the error. Call `poll(0)` regularly in the send loop to serve callbacks, and `flush()` before exiting or queued records are lost. If the local queue is full, `produce()` raises `BufferError`: poll and retry.'],
      c: ['warn', 'produce() is async. Serve callbacks with poll(), and always flush() before exit.'],
      add: ['prod'], f: [['prod', 'topic', 'acc2', 'produce']], o: { topic: { hl: [0, 1, 2] }, note: { t: 'delivered order-7 → orders[2] @ offset 14' } }, m: ['1 node', 'orders ×3', '–'] },
    { tag: 'THEORY', n: 'Sync vs async', h: 'Theory: synchronous vs asynchronous sends',
      p: ['A synchronous send waits for each record’s acknowledgement before sending the next (Java: `producer.send(record).get()`; Python: `produce` then `flush()` each time). It is simple but each record pays a full round trip, so throughput collapses to roughly 1 / latency per partition.', 'An asynchronous send with callbacks lets the client batch and pipeline many records, so thousands of records ride in one request. Errors are handled in the callback: log, retry at application level, or route to a dead-letter store. Use synchronous sends only for rare, critical writes or tests.'],
      table: [['Style', 'Throughput', 'Error handling'], ['Fire and forget', 'Highest', 'None: you will not know about failures'], ['Synchronous', '~1 / round trip', 'Exceptions inline'], ['Asynchronous + callback', 'High', 'In the callback']],
      c: ['key', 'Async + callbacks is the default production style; fire-and-forget hides failures; sync is slow.'],
      o: { note: { t: '2 ms round trip → sync ≈ 500 records/s; async batches ≈ 100,000+ records/s' } } },
    { tag: 'CONCEPT', n: 'Python consumer', h: 'A Python consumer loop',
      p: ['`Consumer({"bootstrap.servers": ..., "group.id": "billing", "auto.offset.reset": "earliest", "enable.auto.commit": False})`, then `subscribe(["orders"])`. Loop on `msg = c.poll(1.0)`: `None` means nothing arrived within the timeout; `msg.error()` reports errors such as partition EOF events; otherwise use `msg.key()`, `msg.value()`, `msg.partition()`, `msg.offset()`, `msg.headers()`.', 'After processing, `c.commit(message=msg, asynchronous=False)` stores offset + 1 for that partition. Always `c.close()` in a `finally` block: it commits (if auto-commit is on) and **leaves the group cleanly** so a rebalance happens at once instead of after the session timeout.'],
      c: ['key', 'poll → process → commit; close() leaves the group immediately. Committing after processing gives at-least-once.'],
      add: ['cons'], f: [['topic', 'cons', 'good', 'fetch']], o: { note: { t: 'billing got order-7 from p2 @14 → processed → committed 15' } } },
    { tag: 'CONCEPT', n: 'Groups and lag', h: 'Inspect the consumer group',
      p: ['`kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group billing` prints, per partition: CURRENT-OFFSET (committed), LOG-END-OFFSET, LAG, and the member (CONSUMER-ID, HOST) that owns it. `--list` shows all groups; `--describe --members` shows assignments.', 'Start a **second** consumer.py with the same group id: the group rebalances and the three partitions are split between the two processes. Start a third: one partition each. A fourth sits idle, because the topic has only three partitions.'],
      c: ['tip', 'kafka-consumer-groups --describe is the first tool to reach for: committed offset, end offset, lag and owner per partition.'],
      add: ['grp'], f: [['grp', 'k', 'acc2', 'DescribeGroups'], ['topic', 'cons', 'good', '']], o: { note: { t: 'GROUP billing TOPIC orders PARTITION 2 CURRENT-OFFSET 15 LOG-END-OFFSET 15 LAG 0' } }, m: ['1 node', 'orders ×3', '+0'] },
    { tag: 'CONCEPT', n: 'Reset offsets', h: 'Rewind a group',
      p: ['To reprocess, stop the group’s consumers and run `kafka-consumer-groups.sh --group billing --topic orders --reset-offsets --to-earliest --execute` (or `--to-datetime 2026-12-01T09:00:00.000`, `--shift-by -100`, `--to-offset 42`). Leave out `--execute` for a dry run that prints the plan.', 'Resets are refused while the group has active members, which protects you from rewinding under a running application. In code, `consumer.seek()` or `offsets_for_times()` do the same for one process.'],
      c: ['warn', 'Reset offsets only with the group stopped; dry-run first; reprocessing must be safe (idempotent consumers).'],
      o: { topic: { hl: [], dim: [] }, note: { t: '--reset-offsets --to-datetime 2026-12-01T09:00:00.000 --dry-run → plan per partition' } }, m: ['1 node', 'orders ×3', '!15 (rewound)'] },
    { tag: 'CASE', n: 'Local stack', h: 'A realistic local stack',
      p: ['For multi-broker experiments use Docker Compose with three combined KRaft nodes (or three controllers + three brokers), each with its own `node.id`, `controller.quorum.voters` (or bootstrap servers), and internal/external listeners as in the previous lesson. Add a UI (Kafka UI, AKHQ, Redpanda Console) and Schema Registry when you reach module 08.', 'Testing: integration tests can start a real broker with Testcontainers (Python and Java), which is more faithful than mocks.'],
      c: ['tip', 'Three local nodes let you practise leader failover, ISR shrink and rebalancing for real.'],
      o: { note: { t: 'compose: kafka-1..3 (KRaft) + kafka-ui + schema-registry · tests: Testcontainers' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: first pipeline',
      table: [['Task', 'Tool'], ['Start Kafka', 'apache/kafka image or kafka-storage format + server-start'], ['Topics', 'kafka-topics --create / --describe'], ['Manual test', 'console producer / consumer, kcat'], ['Produce', 'produce() + poll() + flush(), callbacks'], ['Consume', 'subscribe, poll loop, commit, close'], ['Inspect / rewind', 'kafka-consumer-groups --describe / --reset-offsets']],
      c: ['key', 'You now have a working loop: create topic, produce with callbacks, consume in a group, watch lag, rewind.'],
      o: { note: { t: 'Next: how Kafka compares with RabbitMQ, SQS and Pulsar.' } } },
  ],
  code: { title: 'PYTHON · PRODUCER AND CONSUMER WITH CONFLUENT-KAFKA', src: `import json, sys
from confluent_kafka import Producer, Consumer, KafkaError

BOOT = "localhost:9092"

def produce_orders(n=10):
    p = Producer({"bootstrap.servers": BOOT, "enable.idempotence": True, "acks": "all",
                  "linger.ms": 5, "compression.type": "lz4",
                  "partitioner": "murmur2_random"})          # same placement as Java clients

    def on_delivery(err, msg):
        if err:
            print("FAILED", msg.key(), err, file=sys.stderr)  # alert / retry / dead-letter
        else:
            print(f"delivered {msg.key().decode()} -> {msg.topic()}[{msg.partition()}] @ {msg.offset()}")

    for i in range(n):
        order = {"id": i, "amount": 100 + i}
        while True:
            try:
                p.produce("orders", key=f"order-{i}", value=json.dumps(order),
                          headers={"event-type": "OrderPlaced"}, callback=on_delivery)
                break
            except BufferError:                  # local queue full: serve callbacks, then retry
                p.poll(0.5)
        p.poll(0)                                # serve delivery callbacks
    p.flush(10)                                  # wait for everything before exiting

def consume_orders():
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "billing",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe(["orders"])
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print("error:", msg.error(), file=sys.stderr)
                continue
            order = json.loads(msg.value())
            print(f"p{msg.partition()} @{msg.offset()} key={msg.key().decode()} amount={order['amount']}")
            c.commit(message=msg, asynchronous=False)   # stores offset + 1 after processing
    except KeyboardInterrupt:
        pass
    finally:
        c.close()                                # leave the group cleanly

if __name__ == "__main__":
    produce_orders() if sys.argv[1:] == ["produce"] else consume_orders()` },
  quiz: [
    ['A new consumer group subscribes without --from-beginning and auto.offset.reset is default. What does it see?', ['All retained records', 'Only records produced after it starts', 'Nothing ever', 'Only the last record'], 1, 'Default is latest.'],
    ['Your script calls produce() 1,000 times and exits immediately. What may happen?', ['All records are sent', 'Records still in the local queue are lost because flush() was not called', 'Kafka retries after exit', 'The broker pulls them'], 1, 'Always flush before exit.'],
    ['A topic has 3 partitions and you start 4 consumers in one group. How many are idle?', ['0', '1', '3', '4'], 1, 'At most one member per partition.'],
  ],
},

'kafka-vs-queues': {
  min: 18, ref: 'KDG ch.1 (Why Kafka?) · DDIA ch.11 (Messaging Systems) · KIP-932 (Queues for Kafka)',
  learn: ['Compare smart-broker queues (RabbitMQ, SQS) with Kafka’s dumb-broker/smart-consumer log', 'Explain per-message acks, visibility timeouts and redelivery', 'Know where Pulsar, Kinesis, Redis Streams and NATS JetStream fit', 'Understand Kafka share groups (queues for Kafka) and their limits', 'Choose the right tool for a given workload'],
  met: ['System', 'Delivery unit', 'History'],
  nodes: {
    prod: { x: 110, y: 260, l: 'Producer', i: 'server', w: 140 },
    q: { k: 'chips', x: 450, y: 140, w: 280, l: 'Queue (RabbitMQ / SQS)', c: ['m1', 'm2', 'm3', 'm4', 'm5'] },
    log: { k: 'chips', x: 450, y: 380, w: 280, l: 'Kafka partition (log)', c: ['0', '1', '2', '3', '4'], mono: true },
    w1: { x: 840, y: 90, l: 'Worker A', i: 'gear', w: 140 },
    w2: { x: 840, y: 200, l: 'Worker B', i: 'gear', w: 140 },
    g1: { x: 840, y: 330, l: 'Group: search', i: 'search', w: 160 },
    g2: { x: 840, y: 440, l: 'Group: analytics', i: 'chart', w: 160 },
    note: { k: 'text', x: 450, y: 260, w: 360, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two philosophies', h: 'Smart broker vs smart consumer',
      p: ['Traditional message brokers are **smart brokers**: the broker tracks the state of every message (ready, delivered, acknowledged), routes it, redelivers it after failure and deletes it when done. Consumers are simple.', 'Kafka is a **dumb broker with smart consumers**: the broker appends and serves byte ranges; it does not track individual messages. Consumers track positions (offsets). This is why Kafka scales to huge volumes and keeps history, and also why per-message features (priorities, delays, individual retries) are not native.'],
      c: ['key', 'Queues track every message’s state on the broker; Kafka tracks one offset per partition per group.'],
      show: ['prod', 'q', 'log', 'note'], o: { note: { t: 'Queue: state per message · Log: one offset per partition per group' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'RabbitMQ', h: 'RabbitMQ: exchanges, queues and acks',
      p: ['In RabbitMQ (AMQP 0-9-1), producers publish to an **exchange** (direct, topic, fanout, headers) that routes copies into **queues** by binding rules. Consumers receive messages pushed by the broker, limited by a **prefetch** count, and **ack** each one; unacked messages are redelivered if the consumer dies. Rejected or expired messages can go to a **dead-letter exchange**.', 'Strengths: flexible routing, per-message acknowledgement, priorities, TTLs and delays (plugin), low latency at moderate volume. Classic queues are consumed destructively; RabbitMQ also added **streams** (append-only, replayable) for log-style use.'],
      c: ['tip', 'RabbitMQ: rich routing and per-message semantics for work distribution at moderate scale.'],
      add: ['w1', 'w2'], f: [['prod', 'q', 'acc2', 'publish'], ['q', 'w1', 'good', 'm1'], ['q', 'w2', 'good', 'm2']], o: { q: { hl: [0, 1], dim: [] }, note: { t: 'Each message → one worker → ack → deleted' } }, m: ['RabbitMQ', 'message', 'deleted on ack'] },
    { tag: 'CONCEPT', n: 'SQS', h: 'Amazon SQS: visibility timeouts',
      p: ['SQS is a fully managed queue. A consumer **receives** a message, which becomes invisible for the **visibility timeout** (default 30 s); if the consumer does not **delete** it in time, it becomes visible again and is redelivered. After `maxReceiveCount` attempts a redrive policy moves it to a **dead-letter queue**. Messages are retained up to 14 days.', '**Standard** queues give at-least-once delivery and best-effort ordering with almost unlimited throughput. **FIFO** queues give ordering per **message group id** and deduplication within a 5-minute window, at lower throughput. Message size is limited, so large payloads go to S3.'],
      c: ['tip', 'SQS: zero operations, per-message visibility and DLQs; FIFO order per message group.'],
      o: { q: { hl: [0], bad: [1] }, w2: { s: 'bad', badge: 'TIMEOUT' }, note: { t: 'm2 not deleted within 30 s → visible again → redelivered to another worker' } }, m: ['SQS', 'message', '≤ 14 days'] },
    { tag: 'CONCEPT', n: 'Kafka', h: 'Kafka: groups share partitions, groups never share messages',
      p: ['In Kafka every consumer **group** receives the whole stream; inside a group, partitions are divided among members. So one topic serves both models at once: different groups give pub/sub, members of one group give load balancing.', 'Failure handling is coarse-grained: a consumer commits “I have done everything below offset 812”. It cannot say “skip 805, retry it later” without extra machinery (retry topics, module 14). One slow message blocks its partition (**head-of-line blocking**), because later offsets cannot be committed before it.'],
      c: ['warn', 'Kafka commits positions, not individual messages: a poison or slow message blocks its whole partition.'],
      add: ['g1', 'g2'], f: [['prod', 'log', 'acc2', 'append'], ['log', 'g1', 'good', 'all records'], ['log', 'g2', 'good', 'all records']], o: { w2: { s: '', badge: null }, q: { bad: [] }, log: { hl: [0, 1, 2, 3, 4] }, note: { t: 'Every group reads everything; within a group, one member per partition' } }, m: ['Kafka', 'partition offset', '+retained'] },
    { tag: 'THEORY', n: 'Ordering vs parallelism', h: 'Theory: ordering and parallelism pull apart',
      p: ['In a queue with competing consumers, messages are handed to whichever worker is free, so with several workers **order is lost** (and redeliveries reorder further). Parallelism is per message and adding workers is trivial.', 'Kafka gives **order within a partition** because only one member reads it. Parallelism is therefore limited by the number of partitions. DDIA summarises: when messages are expensive to process, independent and order does not matter, a queue-style broker is preferable; when throughput is high, each message is fast to process and order matters, the log-based approach works very well.'],
      table: [['', 'Queue (competing consumers)', 'Kafka log'], ['Order', 'Lost with >1 worker', 'Per partition'], ['Parallelism unit', 'Message', 'Partition'], ['Slow message', 'Others proceed', 'Blocks its partition'], ['Redelivery', 'Per message', 'Rewind offset']],
      c: ['key', 'Queues parallelise per message and lose order; Kafka keeps order per partition and parallelises per partition.'],
      o: { note: { t: 'Expensive, independent tasks → queue · high-volume ordered events → log' } } },
    { tag: 'CONCEPT', n: 'Share groups', h: 'Queues for Kafka: share groups (KIP-932)',
      p: ['Kafka 4.x adds **share groups**, introduced as early access in 4.0 and maturing in later releases. Members of a share group **cooperatively consume** records: many consumers can read the same partition, and each record is **acquired** by one consumer with a time-limited lock. The consumer **accepts** (done), **releases** (try again) or **rejects** (unprocessable) each record; a per-record **delivery count** stops endless retries.', 'This gives queue-like semantics (more consumers than partitions, per-record acks and redelivery) on top of Kafka’s durable, replayable log. Order is not guaranteed in a share group, and features like delays and priorities are still outside Kafka.'],
      c: ['tip', 'Share groups: per-record acquire/accept/release/reject on a Kafka topic, consumers not limited by partition count, no ordering.'],
      o: { log: { hl: [0, 1], bad: [3] }, note: { t: 'share group: c1 acquired 0, c2 acquired 1, c3 released 3 (delivery count 2)' } }, m: ['Kafka share group', 'record (acquired)', 'retained'] },
    { tag: 'CONCEPT', n: 'Pulsar & others', h: 'Pulsar, Kinesis, Redis Streams, NATS',
      p: ['**Apache Pulsar** separates stateless brokers from storage in **BookKeeper** (segment-based), supports multi-tenancy and geo-replication natively, and offers subscription types: exclusive, failover, shared (queue-like) and key_shared. **Amazon Kinesis Data Streams** is a managed log with shards (similar to partitions) and per-shard limits. **Redis Streams** is a lightweight in-memory log with consumer groups and per-message acks. **NATS JetStream** adds persistence and replay to the NATS messaging system.', 'Kafka’s advantages are ecosystem breadth (Connect, Streams, Flink, Schema Registry, every language), very high throughput and the many managed offerings; others win on specific features or simplicity.'],
      table: [['System', 'Model', 'Typical reason to pick'], ['RabbitMQ', 'Smart broker, exchanges', 'Routing, per-message semantics'], ['SQS', 'Managed queue', 'Zero ops, DLQs'], ['Pulsar', 'Log + queue subscriptions, tiered storage', 'Multi-tenancy, geo, both models'], ['Kinesis', 'Managed log (shards)', 'AWS-native streaming'], ['Redis Streams', 'In-memory log', 'Light, already have Redis'], ['Kafka', 'Partitioned log', 'Scale, replay, ecosystem']],
      c: ['tip', 'Pick by required semantics first (order, replay, per-message ack), then by operations and ecosystem.'],
      o: { log: { bad: [] }, note: { t: 'Same idea, different trade-offs: storage model, ops burden, ecosystem' } } },
    { tag: 'CASE', n: 'Decision guide', h: 'Case: choosing for real workloads',
      p: ['**Image thumbnail jobs**, 50/s, each 2 s of CPU, independent: a queue (SQS/RabbitMQ) or a Kafka share group; per-message retries matter, order does not. **Payment events** consumed by ledger, fraud and notifications, need per-account order and audit replay: Kafka keyed by account. **CDC from Postgres into search and a warehouse**: Kafka + Debezium. **Delayed reminders** (“email in 3 days”): a scheduler or a queue with delays, not Kafka.', 'Hybrid designs are common: Kafka as the durable event backbone, with a work queue (or a share group) for expensive per-task jobs triggered by events.'],
      c: ['key', 'Independent expensive tasks → queue. Ordered, shared, replayable events → Kafka. Delays → scheduler.'],
      o: { note: { t: 'thumbnails → queue · payments → Kafka · CDC → Kafka · reminders → scheduler' } } },
    { tag: 'TRADE-OFF', n: 'Operations', h: 'Trade-off: operational cost',
      p: ['A managed queue has almost no operations. Self-managed Kafka needs capacity planning, broker and controller upgrades, monitoring of replication and lag, partition rebalancing and security. Managed Kafka (Confluent Cloud, MSK, Aiven…) removes most of that, at a price.', 'Because Kafka keeps data, storage cost scales with retention × throughput × replication factor; tiered storage (module 12) moves old segments to cheap object storage.'],
      c: ['warn', 'Count the operational cost: Kafka’s power comes with partitions, replication and upgrades to manage, unless you buy it managed.'],
      o: { note: { t: 'Storage = throughput × retention × replication factor' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Kafka vs queues',
      table: [['Question', 'Queue', 'Kafka'], ['Who tracks state', 'Broker, per message', 'Consumer, per partition offset'], ['After processing', 'Deleted', 'Retained'], ['Many independent readers', 'Copy per queue', 'One group each'], ['Order', 'Weak with many workers', 'Per partition'], ['Per-message retry/delay', 'Native', 'Retry topics; share groups for acks'], ['Scale', 'Moderate–high', 'Very high']],
      c: ['key', 'Use queues for independent work items, Kafka for shared, ordered, replayable event streams; share groups blur the line.'],
      o: { note: { t: 'Next module: how a partition is stored on disk.' } } },
  ],
  code: { title: 'PYTHON · HEAD-OF-LINE BLOCKING: OFFSET COMMITS VS PER-MESSAGE ACKS', src: `import heapq

def committable_offset(done_offsets, start):
    """Kafka commits a position: the highest offset below which EVERYTHING is done."""
    nxt = start
    while nxt in done_offsets:
        nxt += 1
    return nxt

# A partition with offsets 0..9 processed by a pool of workers; offset 3 is slow.
done = {0, 1, 2, 4, 5, 6, 7, 8, 9}
print("Kafka can commit up to:", committable_offset(done, 0))      # 3: offset 3 blocks the rest
print("If we crash now, offsets 3..9 are re-read (4..9 become duplicates)")

# A queue acks per message: everything finished is gone, only the slow one is redelivered.
queue_acked = sorted(done)
print("Queue acked individually:", queue_acked, "-> only message 3 can be redelivered")

# Typical Kafka fix: track completions per offset and commit the low watermark of done work,
# with idempotent processing so the re-read 4..9 are harmless; or move slow records to a retry topic.
pending = [3]
heapq.heapify(pending)
print("lowest pending offset:", pending[0], "-> commit", pending[0])` },
  quiz: [
    ['Which system tracks the delivery state of every individual message on the broker?', ['Kafka consumer groups', 'RabbitMQ / SQS', 'Kafka Connect', 'Kafka Streams'], 1, 'Smart brokers.'],
    ['Why can one slow record block a Kafka partition?', ['Brokers lock it', 'Offsets are committed as positions, so later records cannot be committed before it', 'The leader stops replicating', 'Consumers cannot fetch ahead'], 1, 'Head-of-line blocking.'],
    ['What do Kafka share groups add?', ['Global ordering', 'Per-record acquisition and accept/release/reject, with more consumers than partitions', 'Delayed delivery', 'Message priorities'], 1, 'KIP-932.'],
  ],
},
};
