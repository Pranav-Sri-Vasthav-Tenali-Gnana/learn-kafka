// Module 05 · Producers in Depth (KDG ch.3, KIP-98/480/679/794). Original text; books cited as further reading.
export default {
'producer-anatomy': {
  min: 22, ref: 'KDG ch.3 (Kafka Producers) · Kafka docs: Producer configs · librdkafka CONFIGURATION.md · confluent-kafka-python docs',
  learn: ['Follow a record from send() through serialiser, partitioner and accumulator', 'Explain the sender thread and how batches become produce requests', 'Know what happens on the metadata path and bootstrap', 'Use delivery callbacks and futures correctly in Python and Java', 'Understand flush(), poll() and close() semantics'],
  met: ['Buffered', 'In flight', 'Delivered'],
  nodes: {
    app: { x: 90, y: 240, l: 'App thread', i: 'code', sub: 'produce()', w: 150 },
    ser: { x: 260, y: 120, l: 'Serialisers', i: 'layers', sub: 'key + value → bytes', w: 180 },
    part: { x: 260, y: 360, l: 'Partitioner', i: 'route', sub: 'key → partition', w: 180 },
    acc: { k: 'chips', x: 500, y: 240, w: 230, l: 'record accumulator', c: ['orders-0', 'orders-1', 'orders-2'], mono: true },
    snd: { x: 720, y: 240, l: 'Sender thread', i: 'play', sub: 'drains ready batches', w: 180 },
    b1: { x: 910, y: 140, l: 'Broker 1', i: 'server', sub: 'leader orders-0,2', w: 160 },
    b2: { x: 910, y: 340, l: 'Broker 2', i: 'server', sub: 'leader orders-1', w: 160 },
    md: { k: 'text', x: 580, y: 90, w: 300, l: 'METADATA CACHE', t: '—' },
    note: { k: 'text', x: 500, y: 470, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two threads', h: 'A producer is two halves',
      p: ['A Kafka producer has a **foreground** part that runs in your thread when you call `produce()` / `send()`, and a **background** I/O part (the sender thread in Java, librdkafka’s internal threads in Python) that talks to brokers.', 'They meet at the **record accumulator**: a set of in-memory batches, one queue per partition. `produce()` usually returns in microseconds, long before anything reaches a broker.'],
      c: ['key', 'produce()/send() is asynchronous: it enqueues; a background thread sends.'],
      show: ['app', 'acc', 'snd', 'note'], o: { note: { t: 'producer.produce("orders", key="c-42", value=...) → returns immediately' } }, m: ['0', '0', '0'] },
    { tag: 'CONCEPT', n: 'Metadata', h: 'Bootstrap and metadata',
      p: ['On first use the producer connects to one of the `bootstrap.servers` and fetches **metadata**: all brokers, and for each partition of the topic its leader. It caches this and refreshes it every `metadata.max.age.ms` (5 min) or when an error such as `NOT_LEADER_OR_FOLLOWER` says it is stale.', 'In Java, the first `send()` to a new topic blocks (up to `max.block.ms`, 60 s) until metadata arrives. In librdkafka the record is queued and sent once metadata is available.'],
      c: ['tip', 'bootstrap.servers only needs a few brokers; the rest come from metadata.'],
      add: ['b1', 'md'], o: { md: { t: 'orders-0 → b1 · orders-1 → b2 · orders-2 → b1' } }, f: [['snd', 'b1', 'acc2', 'Metadata']] },
    { tag: 'CONCEPT', n: 'Serialise', h: 'Serialising key and value',
      p: ['The record’s key and value are converted to bytes by the configured **serialisers**: `StringSerializer`, `ByteArraySerializer`, Avro/Protobuf/JSON Schema serialisers with Schema Registry, or your own. In confluent-kafka-python you can pass bytes or str directly, or use `SerializingProducer` / serializer objects.', 'Serialisation errors are raised immediately in your thread: the record never enters the accumulator.'],
      c: ['key', 'Serialisers turn objects into bytes before partitioning.'],
      add: ['ser'], f: [['app', 'ser', 'acc2', 'record']], o: { ser: { s: 'good' }, note: { t: 'key "c-42" → 63 2d 34 32 · value {"total": 99.5} → JSON bytes' } } },
    { tag: 'CONCEPT', n: 'Partition', h: 'Choosing the partition',
      p: ['If the record names a partition explicitly, that is used. Otherwise the **partitioner** decides: with a key, a hash of the key bytes modulo the partition count (Java murmur2; librdkafka’s default `consistent_random` uses CRC32); without a key, the sticky/uniform partitioner fills a batch for one partition before moving on.', 'The partition count comes from metadata, so the producer must have metadata before partitioning.'],
      c: ['key', 'Same key → same partition (while the partition count does not change).'],
      add: ['part'], f: [['ser', 'part', 'acc2', 'bytes']], o: { part: { s: 'good', sub: 'hash("c-42") % 3 = 1' } } },
    { tag: 'CONCEPT', n: 'Accumulate', h: 'Appending to a batch',
      p: ['The record is appended to the open batch for orders-1 in the accumulator. A batch is full at `batch.size` bytes (Java default 16 KB; librdkafka `batch.size` 1 MB with `batch.num.messages` 10,000). The accumulator’s total memory is `buffer.memory` (Java, 32 MB) or `queue.buffering.max.kbytes` / `queue.buffering.max.messages` (librdkafka).', 'If the buffer is full, Java `send()` blocks up to `max.block.ms` then throws; librdkafka’s `produce()` raises `BufferError` (queue full) and you must call `poll()` to make room.'],
      c: ['warn', 'A full buffer pushes back on your thread: block (Java) or BufferError (Python).'],
      f: [['part', 'acc', 'acc2', 'append orders-1']], o: { acc: { hl: [1] }, note: { t: 'orders-1 batch: 7 records, 3.1 KB of 16 KB' } }, m: ['7', '0', '0'] },
    { tag: 'CONCEPT', n: 'Sender', h: 'The sender thread drains ready batches',
      p: ['The sender loop picks batches that are **ready**: full, or older than `linger.ms` (Java default 5 ms since 4.0; librdkafka `linger.ms` 5 ms), or flushed. It groups ready batches **by destination broker** into one Produce request per broker, so batches for orders-0 and orders-2 travel together to broker 1.', 'At most `max.in.flight.requests.per.connection` (5) requests may be outstanding per broker connection.'],
      c: ['key', 'One produce request per broker carries batches for many partitions.'],
      f: [['acc', 'snd', 'acc2', 'ready batches'], ['snd', 'b1', 'acc2', 'Produce(orders-0, orders-2)'], ['snd', 'b2', 'acc2', 'Produce(orders-1)']], add: ['b1', 'b2'], o: { acc: { hl: [0, 1, 2] } }, m: ['0', '3', '0'] },
    { tag: 'CONCEPT', n: 'Callbacks', h: 'Responses and delivery callbacks',
      p: ['When a broker responds, each record’s **delivery callback** (Python `on_delivery`, Java `Callback.onCompletion`) fires with either the record’s topic, partition and **offset**, or an error. Java’s `send()` also returns a `Future<RecordMetadata>`.', 'In librdkafka, callbacks are **served only when you call `poll()` or `flush()`**: they run on your thread, not the I/O thread. Forgetting to poll means callbacks never run and the internal queue fills up.'],
      c: ['warn', 'Python: call producer.poll(0) regularly, or delivery reports pile up.'],
      f: [['b1', 'snd', 'good', 'offsets 812, 433'], ['b2', 'snd', 'good', 'offset 90']], o: { note: { t: 'delivered orders-1 [90] · callback ran inside poll()' } }, m: ['0', '0', '3'] },
    { tag: 'CONCEPT', n: 'flush & close', h: 'flush(), close() and shutdown',
      p: ['`flush()` makes all buffered records ready immediately and blocks until every one has been delivered or failed (and, in Python, serves their callbacks). Call it before exiting, or records still in the accumulator are lost.', 'Java `close()` flushes then stops the sender (with an optional timeout). Do not create one producer per message: producers are thread-safe, expensive to create, and are meant to be shared and long-lived.'],
      c: ['key', 'One long-lived producer per process; flush/close on shutdown.'],
      o: { note: { t: 'remaining = producer.flush(30) → 0 means everything delivered or failed' } } },
    { tag: 'CASE', n: 'Sync anti-pattern', h: 'Case: the synchronous send trap',
      p: ['A service calls `producer.send(record).get()` (Java) or `produce()` followed by `flush()` for **every** message. Each message now waits a full round trip plus linger, and batches contain one record. Throughput collapses from tens of thousands to a few hundred messages per second.', 'Instead, produce asynchronously and handle results in callbacks; if a request handler must confirm, wait on futures for that request’s records only.'],
      c: ['warn', 'Per-message flush or .get() serialises the pipeline: one record per round trip.'],
      o: { acc: { c: ['orders-1 (1 rec)'], hl: [0] }, note: { t: '1 record / 3 ms round trip ≈ 330 msgs/s vs 50,000+ batched' } }, m: ['!1', '1', '…'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: producer anatomy',
      table: [['Stage', 'Detail'], ['produce()/send()', 'Async enqueue in caller thread'], ['Metadata', 'Bootstrap → leaders cached'], ['Serialisers', 'Key/value → bytes'], ['Partitioner', 'Key hash or sticky'], ['Accumulator', 'Per-partition batches, bounded memory'], ['Sender', 'Per-broker produce requests'], ['Callbacks', 'Offset or error; poll() in Python']],
      c: ['key', 'Async in, batched out: the accumulator decouples your code from the network.'],
      o: { acc: { c: ['orders-0', 'orders-1', 'orders-2'], hl: [] }, note: { t: 'Next: what decides when a batch is sent — batch.size, linger.ms and compression.' } }, m: ['0', '0', '3'] },
  ],
  code: { title: 'PYTHON · ASYNC PRODUCER WITH DELIVERY CALLBACKS, BACK-PRESSURE AND CLEAN SHUTDOWN', src: `import json, signal
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "orders-service",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 5,
})

delivered = failed = 0

def on_delivery(err, msg):
    global delivered, failed
    if err:
        failed += 1
        print("delivery failed:", err)
    else:
        delivered += 1

def send(order):
    while True:
        try:
            producer.produce("orders", key=order["customer"], value=json.dumps(order).encode(),
                             on_delivery=on_delivery)
            break
        except BufferError:
            producer.poll(0.5)        # queue full: serve callbacks so batches drain
    producer.poll(0)                  # serve any pending delivery reports

running = True
signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))

for i in range(1000):
    if not running:
        break
    send({"id": i, "customer": f"c-{i % 50}", "total": 10.0 + i})

left = producer.flush(30)
print(f"delivered={delivered} failed={failed} still_queued={left}")
# Java: producer.send(record, (md, ex) -> {...}); producer.close(Duration.ofSeconds(30));` },
  quiz: [
    ['What does produce()/send() do immediately?', ['Waits for the broker', 'Serialises, partitions and appends the record to an in-memory batch', 'Writes to disk', 'Commits an offset'], 1, 'Async.'],
    ['When do delivery callbacks run in confluent-kafka-python?', ['On the I/O thread automatically', 'When the application calls poll() or flush()', 'Never', 'On a timer'], 1, 'Serve them.'],
    ['Why not flush() after every message?', ['It is not allowed', 'It forces one-record batches and a round trip per message, collapsing throughput', 'It loses data', 'It disables acks'], 1, 'Batch instead.'],
  ],
},

'batching-compression': {
  min: 22, ref: 'KDG ch.3 (batching, compression) · Kafka docs: Producer configs batch.size, linger.ms, compression.type · KIP-110 (zstd), KIP-390 (compression levels), KIP-1030',
  learn: ['Explain when a batch is sent: batch.size, linger.ms and other triggers', 'Quantify the throughput–latency trade-off of linger', 'Compare gzip, snappy, lz4 and zstd and their levels', 'Understand broker-side compression.type and recompression costs', 'Tune batching using producer metrics'],
  met: ['Batch fill', 'Latency', 'Ratio'],
  nodes: {
    app: { x: 100, y: 230, l: 'Producer', i: 'user', sub: '5,000 msgs/s', w: 160 },
    batch: { k: 'chips', x: 420, y: 140, w: 360, l: 'orders-1 batch (16 KB)', c: ['r', 'r', 'r', 'r'], mono: true },
    timer: { x: 420, y: 300, l: 'linger timer', i: 'clock', sub: 'linger.ms = 5', w: 180 },
    comp: { x: 700, y: 230, l: 'Compressor', i: 'cut', sub: 'compression.type', w: 170 },
    br: { x: 900, y: 230, l: 'Broker', i: 'server', w: 140 },
    note: { k: 'text', x: 500, y: 450, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Triggers', h: 'When does a batch leave?',
      p: ['A batch becomes **ready** to send when any of these happen: it reaches `batch.size`; it has waited `linger.ms` since its first record; the buffer is full and others are waiting; `flush()` is called; or the producer is closing.', 'Ready batches are then sent as soon as the connection has room under `max.in.flight.requests.per.connection`.'],
      c: ['key', 'Full OR lingered long enough OR flushed: then the batch is ready.'],
      show: ['app', 'batch', 'timer', 'br', 'note'], o: { note: { t: 'ready = size ≥ batch.size || age ≥ linger.ms || flush || buffer pressure' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'linger = 0', h: 'linger.ms = 0: send as soon as possible',
      p: ['With linger 0, the sender sends whatever is in a batch as soon as the connection is free. Under light load, batches contain one or a few records; each record costs a request header, a broker request and a fsync-free append, but request overhead dominates.', 'Under heavy load, batching happens anyway: while requests are in flight, records accumulate. So linger matters most at **moderate** rates.'],
      c: ['tip', 'Even with linger 0, back-pressure from in-flight requests creates batches under load.'],
      o: { timer: { sub: 'linger.ms = 0' }, batch: { c: ['r'], hl: [0] }, note: { t: '1-record batches · ~5,000 requests/s for 5,000 msgs/s' } }, f: [['batch', 'br', 'acc2', 'tiny request']], m: ['3%', '1 ms', '–'] },
    { tag: 'CONCEPT', n: 'linger = 10', h: 'A little waiting fills batches',
      p: ['With `linger.ms=10`, the first record starts a 10 ms timer; records for the same partition join the batch until the timer fires or 16 KB is reached. At 5,000 msgs/s spread over 3 partitions, each batch collects ~17 records.', 'Requests drop ~17×, compression has more data to work with, and broker CPU per message falls. The cost is up to 10 ms extra latency per record.'],
      c: ['key', 'linger trades a few ms of latency for much larger batches and fewer requests.'],
      o: { timer: { s: 'warn', sub: 'linger.ms = 10' }, batch: { c: ['r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r'], hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11] }, note: { t: '~17 records per batch · ~300 requests/s instead of 5,000' } }, f: [['app', 'batch', 'acc2', 'append'], ['timer', 'batch', 'warn', 'fire @10 ms']], m: ['45%', '11 ms', '–'] },
    { tag: 'THEORY', n: 'Defaults', h: 'Theory: defaults and their history',
      p: ['Java producer: `batch.size` 16 KB, `linger.ms` **5** since Kafka 4.0 (KIP-1030; it was 0 before). librdkafka: `linger.ms` 5, `batch.size` 1 MB, `batch.num.messages` 10,000. In practice many high-throughput producers set linger 10–100 ms and batch.size 64 KB–1 MB.', 'Batches are per partition, so more partitions with the same traffic means emptier batches. The **sticky partitioner** (next lesson) helps keyless traffic fill batches.'],
      table: [['Setting', 'Java default', 'librdkafka default'], ['batch.size', '16 KB', '1 MB'], ['linger.ms', '5 (4.0+), 0 before', '5'], ['max batch records', '–', '10,000'], ['compression', 'none', 'none']],
      c: ['tip', 'Batch fill depends on per-partition rate: rate ÷ partitions × linger.'],
      o: { note: { t: 'records per batch ≈ (msgs/s ÷ partitions) × linger seconds, capped by batch.size' } } },
    { tag: 'CONCEPT', n: 'Compression', h: 'Compression works on whole batches',
      p: ['With `compression.type` set (gzip, snappy, lz4, zstd), the producer compresses each **batch** as one unit, so repeated field names and values across records compress well. Bigger batches → better ratios. The compressed batch is what travels over the network, sits on broker disks, is replicated and is sent to consumers, who decompress it.', 'Compression trades producer and consumer CPU for less network, disk and page cache: usually a big win for JSON or text.'],
      c: ['key', 'Compress once at the producer; save on network, disk, replication and consumers.'],
      add: ['comp'], f: [['batch', 'comp', 'acc2', '64 KB'], ['comp', 'br', 'good', '14 KB zstd']], o: { comp: { s: 'good', sub: 'zstd' }, note: { t: 'JSON batch 64 KB → 14 KB (4.6×)' } }, m: ['45%', '11 ms', '4.6×'] },
    { tag: 'TRADE-OFF', n: 'Codecs', h: 'Trade-off: choosing a codec',
      p: ['**gzip**: good ratio, slow and CPU heavy. **snappy**: fast, modest ratio. **lz4**: very fast, ratio similar to snappy; a common default for latency-sensitive pipelines. **zstd** (Kafka 2.1+): ratio close to or better than gzip at much higher speed; levels tunable via `compression.zstd.level` (KIP-390, Kafka 3.8+).', 'Measure with your own data: ratios vary from 1.2× (already compressed or random data) to 10× (verbose JSON/logs).'],
      table: [['Codec', 'Speed', 'Ratio (JSON, typical)', 'Notes'], ['none', '—', '1×', 'Binary/encrypted data'], ['snappy', 'Fast', '~2×', 'Low CPU'], ['lz4', 'Fastest', '~2–2.5×', 'Good default'], ['gzip', 'Slow', '~4×', 'CPU heavy'], ['zstd', 'Fast', '~4–5×', 'Best balance, 2.1+']],
      c: ['tip', 'Start with lz4 or zstd; avoid gzip unless bandwidth is very expensive.'],
      o: { note: { t: 'Measure: record-size-avg vs compression-rate-avg on your data' } } },
    { tag: 'CONCEPT', n: 'Broker side', h: 'Broker-side compression.type',
      p: ['Topics and brokers also have `compression.type`, default **producer**: keep whatever the producer sent. If the topic specifies a different codec (say `zstd` while producers send lz4), the broker must **decompress and recompress** every batch, costing broker CPU and disabling some fast paths.', 'Old message format conversion (down-conversion for very old consumers) also forces this. Keep `compression.type=producer` and choose the codec in producers.'],
      c: ['warn', 'Mismatched topic compression.type makes brokers recompress every batch.'],
      o: { br: { s: 'warn', badge: 'RECOMPRESS', sub: 'topic codec: gzip' }, note: { t: 'producer lz4 → broker decompress → gzip → disk: CPU spike' } }, m: ['45%', '11 ms', '4.6×'] },
    { tag: 'CASE', n: 'Tuning', h: 'Case: tuning a log shipper',
      p: ['A log shipper sends 80 MB/s of JSON to 24 partitions with defaults (16 KB, linger 5). Metrics: `batch-size-avg` 6 KB, `records-per-request-avg` 30, `compression-rate-avg` 0.55, brokers at 70% network.', 'Changes: `linger.ms=50`, `batch.size=256 KB`, `compression.type=zstd`. Result: batch-size-avg 180 KB, compression rate 0.2 (5×), broker network 25%, p99 latency up from 15 to 60 ms: acceptable for logs.'],
      c: ['key', 'For throughput pipelines: larger batches + zstd; check latency budget.'],
      o: { br: { s: 'good', badge: null, sub: 'network 25%' }, batch: { l: 'orders-1 batch (256 KB)' }, comp: { sub: 'zstd 5×' }, note: { t: 'batch-size-avg 6 KB → 180 KB · bytes on wire −64%' } }, m: ['70%', '60 ms', '5×'] },
    { tag: 'CONCEPT', n: 'Metrics', h: 'Producer metrics for batching',
      p: ['Java producer metrics (and librdkafka statistics) tell you how well batching works: `batch-size-avg`, `records-per-request-avg`, `record-queue-time-avg` (time spent waiting in the accumulator), `compression-rate-avg` (compressed/uncompressed), `request-latency-avg`, `bufferpool-wait-ratio`.', 'If batches are far below batch.size and queue time is near linger, raise linger. If queue time is high and bufferpool-wait is non-zero, the producer is overloaded or brokers are slow.'],
      c: ['tip', 'Tune with batch-size-avg, record-queue-time-avg and compression-rate-avg.'],
      o: { note: { t: 'librdkafka: set statistics.interval.ms and parse the JSON stats callback' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: batching and compression',
      table: [['Knob', 'Effect'], ['batch.size', 'Max bytes per partition batch'], ['linger.ms', 'Wait to fill; adds latency'], ['compression.type', 'Per-batch codec; zstd/lz4 good defaults'], ['Topic compression.type', 'Keep "producer"'], ['Metrics', 'batch-size-avg, queue time, compression rate']],
      c: ['key', 'Bigger batches = fewer requests and better compression; linger buys them with latency.'],
      o: { note: { t: 'Next: how the partitioner decides where each record goes.' } } },
  ],
  code: { title: 'PYTHON · MEASURE CODEC RATIOS ON YOUR OWN BATCH (stdlib + optional libs)', src: `import gzip, json, random, time, zlib

random.seed(7)
records = [json.dumps({
    "event": "page_view", "user_id": f"u-{random.randint(1, 5000)}",
    "url": f"/products/{random.randint(1, 900)}", "ts": 1733200000000 + i,
    "agent": "Mozilla/5.0 (X11; Linux x86_64)", "country": random.choice(["IN", "US", "DE", "BR"]),
}).encode() for i in range(400)]

def measure(name, fn, batch):
    t = time.perf_counter()
    out = fn(batch)
    ms = (time.perf_counter() - t) * 1000
    print(f"{name:7s} {len(batch)/1024:6.1f} KB -> {len(out)/1024:6.1f} KB  ratio {len(batch)/len(out):4.1f}x  {ms:5.2f} ms")

for size in (1, 20, 400):                         # records per batch
    batch = b"\\n".join(records[:size])
    print(f"-- batch of {size} records")
    measure("gzip", lambda b: gzip.compress(b, 6), batch)
    measure("zlib-1", lambda b: zlib.compress(b, 1), batch)
    try:
        import zstandard
        measure("zstd-3", zstandard.ZstdCompressor(level=3).compress, batch)
    except ImportError:
        pass
    try:
        import lz4.frame
        measure("lz4", lz4.frame.compress, batch)
    except ImportError:
        pass
# Producer side: Producer({"compression.type": "zstd", "linger.ms": 50, "batch.size": 262144})` },
  quiz: [
    ['Which is NOT a trigger for sending a batch?', ['Reaching batch.size', 'linger.ms elapsed', 'A consumer joins the group', 'flush() called'], 2, 'Unrelated.'],
    ['Why does compression work better with bigger batches?', ['Codecs need 1 MB minimum', 'More repeated content across records in one compressed unit', 'Brokers require it', 'It does not'], 1, 'Per-batch.'],
    ['What should topic compression.type usually be?', ['gzip', 'producer', 'none', 'zstd always'], 1, 'Avoid recompression.'],
  ],
},

'partitioners': {
  min: 22, ref: 'KDG ch.3 (partitioners) · KIP-480 (sticky partitioner), KIP-794 (uniform sticky) · librdkafka partitioner docs · DEDS ch.4',
  learn: ['Explain keyed partitioning and why same key means same partition', 'Know the Java (murmur2) and librdkafka (consistent_random / CRC32) defaults and why mixing them breaks co-partitioning', 'Describe the sticky and uniform sticky partitioners for keyless records', 'Detect and mitigate hot keys', 'Understand the effect of adding partitions and when to write a custom partitioner'],
  met: ['Partitions', 'Skew', 'Batch fill'],
  nodes: {
    prod: { x: 110, y: 240, l: 'Producer', i: 'user', w: 150 },
    part: { x: 330, y: 240, l: 'Partitioner', i: 'route', sub: 'default', w: 180 },
    p0: { k: 'chips', x: 690, y: 110, w: 420, l: 'orders-0', c: ['·'], mono: true },
    p1: { k: 'chips', x: 690, y: 240, w: 420, l: 'orders-1', c: ['·'], mono: true },
    p2: { k: 'chips', x: 690, y: 370, w: 420, l: 'orders-2', c: ['·'], mono: true },
    note: { k: 'text', x: 500, y: 470, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Rules', h: 'How the partition is chosen',
      p: ['In order of precedence: (1) an explicit partition on the record wins; (2) if the record has a key, the partitioner hashes the **serialised key bytes** and takes the result modulo the partition count; (3) with no key, the producer spreads records using a sticky strategy.', 'The partition count comes from metadata. If it changes, the mapping for keyed records changes too.'],
      c: ['key', 'Explicit partition > key hash > sticky for null keys.'],
      show: ['prod', 'part', 'p0', 'p1', 'p2', 'note'], o: { note: { t: 'partition = explicit ?? (key ? hash(keyBytes) % n : sticky())' } }, m: ['3', '–', '–'] },
    { tag: 'CONCEPT', n: 'Keyed', h: 'Keyed records: same key, same partition',
      p: ['Records for customer c-42 always hash to the same partition, so they are stored and consumed **in order** relative to each other. That is the main reason to set keys: per-entity ordering, and co-locating an entity’s events for stateful consumers (joins, aggregations, compaction).', 'The Java client uses `murmur2(keyBytes) & 0x7fffffff % numPartitions`.'],
      c: ['key', 'Key = the entity whose events must stay ordered and together.'],
      f: [['prod', 'part', 'acc2', 'key c-42'], ['part', 'p1', 'good', 'murmur2 % 3 = 1']], o: { p1: { c: ['c-42', 'c-42', 'c-42'], hl: [0, 1, 2] }, note: { t: 'All c-42 events in orders-1, in send order' } }, m: ['3', 'low', '–'] },
    { tag: 'CONCEPT', n: 'librdkafka', h: 'Python’s default differs from Java’s',
      p: ['librdkafka (and so confluent-kafka-python, Go, .NET, Node clients based on it) defaults to `partitioner=consistent_random`: **CRC32** of the key for keyed records, random for null keys. The Java client uses **murmur2**. The same key therefore goes to **different partitions** depending on the client language.', 'If a Python and a Java service both write keyed records to one topic, or a Kafka Streams app expects co-partitioning with data written by Python, set `partitioner=murmur2_random` in librdkafka to match Java.'],
      c: ['warn', 'Mixed-language producers: set partitioner=murmur2_random in librdkafka clients.'],
      f: [['part', 'p2', 'warn', 'CRC32 % 3 = 2']], o: { part: { s: 'warn', sub: 'consistent_random (CRC32)' }, p2: { c: ['c-42'], bad: [0] }, note: { t: 'Java put c-42 in orders-1; Python default puts it in orders-2 → order across them lost' } }, m: ['3', 'split!', '–'] },
    { tag: 'CONCEPT', n: 'Sticky', h: 'Keyless records: the sticky partitioner',
      p: ['Round-robin for null keys spread each linger window across every partition, creating many tiny batches. **KIP-480** (Kafka 2.4) introduced the **sticky partitioner**: send all keyless records to one partition until its batch is full or sent, then pick another.', 'Batches fill much faster, so latency and request counts drop while load still evens out over time.'],
      c: ['key', 'Sticky: fill one partition’s batch, then switch. Bigger batches for keyless traffic.'],
      f: [['part', 'p0', 'good', 'sticky → p0']], o: { part: { s: 'good', sub: 'sticky' }, p0: { c: ['n', 'n', 'n', 'n', 'n', 'n'], hl: [0, 1, 2, 3, 4, 5] }, p1: { c: ['·'], hl: [] }, p2: { c: ['·'], bad: [] }, note: { t: 'null-key records fill orders-0’s batch, then move on' } }, m: ['3', 'low', '90%'] },
    { tag: 'THEORY', n: 'Uniform sticky', h: 'Theory: uniform sticky and slow brokers (KIP-794)',
      p: ['Plain sticky partitioning had a flaw: a partition on a **slow broker** keeps its batch open longer, so it gets **more** records, making the slow broker slower. **KIP-794** (Kafka 3.3) replaced it with the **uniform sticky** partitioner built into the producer: it switches partitions after `batch.size` bytes regardless of send timing and, with `partitioner.adaptive.partitioning.enable` (default true), sends fewer records to partitions whose brokers have long queues.', '`partitioner.availability.timeout.ms` can also skip partitions whose leader has been unavailable for that long. librdkafka has `sticky.partitioning.linger.ms` for its own sticky behaviour.'],
      c: ['tip', 'Modern Java producers adapt keyless traffic away from slow brokers automatically.'],
      o: { note: { t: 'Java 3.3+: no partitioner.class needed; built-in uniform sticky + adaptive' } } },
    { tag: 'CONCEPT', n: 'Hot keys', h: 'Hot keys create hot partitions',
      p: ['Keyed partitioning is only as balanced as the key distribution. If one tenant generates 40% of events, its partition receives 40% of the traffic, regardless of how many partitions exist. That partition’s leader, followers and its single consumer become the bottleneck: lag grows on one partition while others idle.', 'Signs: uneven `BytesInPerSec` per partition, lag concentrated on one partition, one consumer instance at 100% CPU.'],
      c: ['warn', 'One giant key = one giant partition; adding partitions does not help.'],
      o: { part: { s: '', sub: 'murmur2' }, p0: { c: ['t1', 't1', 't1', 't1', 't1', 't1', 't1', 't1', 't1', 't1'], bad: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9], hl: [] }, p1: { c: ['t2', 't5'] }, p2: { c: ['t3', 't4'] }, note: { t: 'tenant t1 = 40% of events → orders-0 hot' } }, m: ['3', '!40%', '–'] },
    { tag: 'CONCEPT', n: 'Mitigation', h: 'Mitigating hot keys',
      p: ['Options: **key salting** – append a bucket number (`t1#0..t1#7`) to spread a hot key over several partitions, giving up strict ordering across buckets (often acceptable when ordering is only needed per sub-entity, e.g. per order within the tenant); **finer keys** – key by order id instead of tenant; **dedicated topic** for the biggest tenants; or a **custom partitioner** mapping known hot keys to a reserved partition range.', 'Whatever you choose, consumers that need per-entity order must use the same key definition.'],
      c: ['tip', 'Prefer the finest key that still preserves the ordering you actually need.'],
      o: { p0: { c: ['t1#0', 't1#3', 't1#6'], bad: [], hl: [0, 1, 2] }, p1: { c: ['t1#1', 't1#4', 't1#7', 't2'], hl: [0, 1, 2] }, p2: { c: ['t1#2', 't1#5', 't3', 't4'], hl: [0, 1] }, note: { t: 'key = tenant#bucket(orderId % 8) → t1 spread over all partitions' } }, m: ['3', '12%', '–'] },
    { tag: 'CASE', n: 'Adding partitions', h: 'Case: adding partitions remaps keys',
      p: ['The team grows orders from 3 to 6 partitions. When doubling, about **half** of all keys get a different `hash % n` (for other changes, such as 3 → 5, most keys move), so new events for c-42 may go to a new partition while old ones stay in the old one. During the transition, a consumer can process a new c-42 event (in partition 4) before an older one still waiting in partition 1: **per-key ordering breaks**, and compacted topics will hold two latest values in different partitions.', 'Plan partition counts up front, or migrate to a new topic with the new count, replaying data in order. Kafka Streams apps relying on co-partitioning must change all co-partitioned topics together.'],
      c: ['warn', 'Adding partitions to a keyed topic changes the key → partition mapping for many keys.'],
      o: { note: { t: 'hash("c-42") % 3 = 1 but % 6 = 4 → future c-42 events go to orders-4' } }, m: ['!6', '–', '–'] },
    { tag: 'CONCEPT', n: 'Custom', h: 'Custom partitioners',
      p: ['Java: implement `org.apache.kafka.clients.producer.Partitioner` and set `partitioner.class`. Typical uses: routing hot keys, geographic or tenant sharding, keeping related entities together using a field other than the key. In confluent-kafka-python, compute the partition yourself and pass `partition=` to `produce()` (custom partitioner callbacks are not exposed in Python).', 'Keep partitioning **deterministic and stateless** so every producer instance agrees, and document it for consumers and Streams apps.'],
      c: ['tip', 'Custom partitioners must be deterministic and shared by every producer of the topic.'],
      o: { part: { s: 'good', sub: 'custom: TenantPartitioner' }, note: { t: 'Python: producer.produce("orders", key=k, value=v, partition=my_partition(k))' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: keys and partitioners',
      table: [['Case', 'Behaviour'], ['Explicit partition', 'Used as is'], ['Key (Java)', 'murmur2 % n'], ['Key (librdkafka)', 'CRC32 % n (consistent_random) – use murmur2_random to match Java'], ['No key', 'Sticky / uniform sticky (adaptive)'], ['Hot keys', 'Salting, finer keys, dedicated topics'], ['Add partitions', 'Remaps keys – plan ahead']],
      c: ['key', 'Choose keys for ordering, check their distribution, and keep partitioners consistent across clients.'],
      o: { note: { t: 'Next: retries, timeouts and ordering guarantees.' } } },
  ],
  code: { title: 'PYTHON · KEY DISTRIBUTION, CROSS-CLIENT MISMATCH AND REMAPPING ON PARTITION CHANGE', src: `import zlib
from collections import Counter

def murmur2(data: bytes) -> int:
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    n = len(data); h = (seed ^ n) & 0xFFFFFFFF
    for i in range(0, n - n % 4, 4):
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * m) & 0xFFFFFFFF; k ^= k >> r; k = (k * m) & 0xFFFFFFFF
        h = ((h * m) & 0xFFFFFFFF) ^ k
    tail = n % 4; j = n - tail
    if tail >= 3: h ^= data[j + 2] << 16
    if tail >= 2: h ^= data[j + 1] << 8
    if tail >= 1: h ^= data[j]; h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13; h = (h * m) & 0xFFFFFFFF; h ^= h >> 15
    return h

java = lambda key, n: (murmur2(key) & 0x7FFFFFFF) % n          # Java default
rdkafka = lambda key, n: zlib.crc32(key) % n                     # librdkafka consistent_random

keys = [f"c-{i}".encode() for i in range(10_000)]
same = sum(java(k, 6) == rdkafka(k, 6) for k in keys)
print(f"Java vs librdkafka agree for {same / len(keys):.0%} of keys")       # ~1/6

moved = sum(java(k, 3) != java(k, 6) for k in keys)
print(f"3 -> 6 partitions: {moved / len(keys):.0%} of keys change partition")

# hot key: tenant t1 sends 40% of events
events = ["t1"] * 4000 + [f"t{i % 50 + 2}" for i in range(6000)]
load = Counter(java(t.encode(), 6) for t in events)
print("events per partition:", dict(sorted(load.items())))` },
  quiz: [
    ['Default Java partitioner for keyed records uses…', ['CRC32', 'murmur2', 'Round robin', 'MD5'], 1, 'murmur2 % n.'],
    ['librdkafka default partitioner?', ['murmur2_random', 'consistent_random (CRC32)', 'random', 'fnv1a'], 1, 'Differs from Java.'],
    ['What happens to keyed data when partitions are added?', ['Nothing', 'Many keys map to different partitions going forward', 'Data is reshuffled automatically', 'Topic is recreated'], 1, 'hash % n changes.'],
  ],
},

'retries-ordering': {
  min: 22, ref: 'KDG ch.3 (retries, ordering) · Kafka docs: delivery.timeout.ms, max.in.flight.requests.per.connection · KIP-91 (delivery timeout)',
  learn: ['Separate retriable from non-retriable producer errors', 'Explain delivery.timeout.ms and how it bounds retries', 'See how retries with several in-flight requests can reorder records', 'Know the settings that keep ordering with and without idempotence', 'Avoid the duplicates retries can cause without idempotence'],
  met: ['In flight', 'Retries', 'Order'],
  nodes: {
    prod: { x: 120, y: 230, l: 'Producer', i: 'user', sub: 'max.in.flight = 5', w: 180 },
    r1: { x: 450, y: 110, l: 'Request 1', i: 'doc', sub: 'batch A (offs 0-9)', w: 190 },
    r2: { x: 450, y: 230, l: 'Request 2', i: 'doc', sub: 'batch B', w: 190 },
    r3: { x: 450, y: 350, l: 'Request 3', i: 'doc', sub: 'batch C', w: 190 },
    br: { x: 800, y: 230, l: 'Leader', i: 'server', w: 160 },
    log: { k: 'chips', x: 800, y: 370, w: 300, l: 'partition log', c: ['·'], mono: true },
    note: { k: 'text', x: 500, y: 470, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Errors', h: 'Retriable vs non-retriable errors',
      p: ['Some produce errors are **transient** and safe to retry: `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`, `NOT_ENOUGH_REPLICAS`, `REQUEST_TIMED_OUT`, network disconnects. The producer retries these **automatically**.', 'Others are **permanent** and fail immediately: `MESSAGE_TOO_LARGE` / `RECORD_TOO_LARGE`, `INVALID_RECORD`, `TOPIC_AUTHORIZATION_FAILED`, serialisation errors. Retrying cannot help, so the callback receives the error.'],
      c: ['key', 'The client retries transient errors itself; your code handles permanent ones.'],
      show: ['prod', 'br', 'note'], o: { note: { t: 'Retriable: leader moved, ISR too small, timeout · Fatal: too large, unauthorised, invalid' } }, m: ['0', '0', 'ok'] },
    { tag: 'CONCEPT', n: 'Delivery timeout', h: 'delivery.timeout.ms bounds the whole attempt',
      p: ['Since KIP-91 (Kafka 2.1), you do not size `retries` by hand. `retries` defaults to effectively infinite (Integer.MAX_VALUE) and **`delivery.timeout.ms`** (default 120 s) caps the total time from `send()` until success or failure, including time in the accumulator, all attempts and backoff.', 'Each attempt is bounded by `request.timeout.ms` (30 s) and retries wait `retry.backoff.ms` (100 ms, exponential up to `retry.backoff.max.ms` 1 s since 3.7). librdkafka’s equivalent cap is `message.timeout.ms` (default 300 s).'],
      c: ['key', 'Tune delivery.timeout.ms (Java) / message.timeout.ms (librdkafka), not retries.'],
      table: [['Setting', 'Java default', 'Meaning'], ['delivery.timeout.ms', '120,000', 'Total time budget per record'], ['request.timeout.ms', '30,000', 'Per-request wait'], ['retries', 'MAX_INT', 'Bounded by delivery timeout'], ['retry.backoff.ms', '100 (→1 s max)', 'Wait between attempts']],
      o: { note: { t: 'delivery.timeout.ms ≥ linger.ms + request.timeout.ms (enforced)' } } },
    { tag: 'CONCEPT', n: 'Pipelining', h: 'Several requests in flight',
      p: ['To use the network well, the producer sends the next request before the previous one is answered: up to `max.in.flight.requests.per.connection` (default 5). Requests 1, 2 and 3 carry batches A, B and C for the same partition, in order.', 'Normally the broker appends them in the order received: A, B, C.'],
      c: ['tip', 'In-flight pipelining hides latency: throughput ≈ in-flight × batch ÷ RTT.'],
      add: ['r1', 'r2', 'r3', 'log'], f: [['prod', 'r1', 'acc2', '1'], ['prod', 'r2', 'acc2', '2'], ['prod', 'r3', 'acc2', '3'], ['r1', 'br', 'acc2', ''], ['r2', 'br', 'acc2', ''], ['r3', 'br', 'acc2', '']], o: { log: { c: ['A', 'B', 'C'], hl: [0, 1, 2] }, note: { t: '3 requests in flight to the same leader' } }, m: ['3', '0', 'A B C'] },
    { tag: 'CASE', n: 'Reordering', h: 'Without idempotence: retries can reorder',
      p: ['Request 1 fails with a transient error (say `NOT_ENOUGH_REPLICAS`), while requests 2 and 3 succeed. The producer retries batch A. The log now reads **B, C, A**: records sent first are stored last.', 'For a partition keyed by account id, “deposit” and “withdraw” events could now be applied in the wrong order by consumers.'],
      c: ['warn', 'Non-idempotent producer + max.in.flight > 1 + retries ⇒ possible reordering.'],
      o: { r1: { s: 'bad', badge: 'RETRY' }, r2: { s: 'good' }, r3: { s: 'good' }, log: { c: ['B', 'C', 'A'], hl: [0, 1], bad: [2] }, note: { t: 'A failed, B and C appended, A retried → B C A' } }, f: [['r1', 'br', 'bad', 'error → retry']], m: ['3', '1', '!B C A'] },
    { tag: 'CASE', n: 'Duplicates', h: 'Without idempotence: retries can duplicate',
      p: ['Another failure mode: request 1 actually **succeeded** on the broker, but the response was lost (timeout, connection reset). The producer cannot tell, so it retries batch A, and the broker appends it **again**.', 'Consumers now see A twice. This is the classic at-least-once duplicate created inside the producer.'],
      c: ['warn', 'Lost acknowledgements + retries ⇒ duplicate batches without idempotence.'],
      o: { r1: { s: 'warn', badge: 'TIMEOUT' }, log: { c: ['A', 'B', 'C', 'A'], bad: [3], hl: [0, 1, 2] }, note: { t: 'A appended, ack lost, A retried → A B C A' } }, m: ['3', '1', '!dup A'] },
    { tag: 'CONCEPT', n: 'Old fix', h: 'The old fix: one request in flight',
      p: ['Before idempotence, the only way to guarantee ordering with retries was `max.in.flight.requests.per.connection=1`: a retry cannot be overtaken because nothing else is in flight. That sacrifices throughput, especially across high-latency links.', 'It does **not** fix duplicates from lost acknowledgements.'],
      c: ['tip', 'max.in.flight=1 keeps order but limits throughput and still allows duplicates.'],
      o: { prod: { sub: 'max.in.flight = 1' }, r2: { s: '', badge: null }, r3: { s: '', badge: null }, r1: { s: 'good', badge: null }, log: { c: ['A', 'B', 'C'], bad: [], hl: [0, 1, 2] }, note: { t: '1 in flight: ordered, but throughput = batch ÷ RTT' } }, f: [['r1', 'br', 'acc2', 'only one']], m: ['1', '0', 'A B C'] },
    { tag: 'CONCEPT', n: 'Idempotent fix', h: 'The modern fix: idempotence with up to 5 in flight',
      p: ['With `enable.idempotence=true` (Java default since 3.0), each batch carries a producer id and **sequence number**. The broker rejects out-of-order batches (`OUT_OF_ORDER_SEQUENCE_NUMBER`) and silently drops duplicates. The producer then resends in order, so retries **cannot reorder or duplicate**, with up to 5 requests in flight per connection.', 'Requirements: `acks=all`, `max.in.flight.requests.per.connection ≤ 5`, `retries > 0`. librdkafka: set `enable.idempotence=true` explicitly (default false).'],
      c: ['key', 'Idempotence = ordering + no duplicates + pipelining (≤ 5 in flight).'],
      o: { prod: { s: 'good', sub: 'idempotent · max.in.flight = 5' }, r1: { s: 'warn', badge: 'RETRY' }, log: { c: ['A', 'B', 'C'], hl: [0, 1, 2] }, note: { t: 'B arrives before A → broker rejects B (seq gap) → producer resends A, B, C in order' } }, f: [['r1', 'br', 'warn', 'retry seq 0'], ['r2', 'br', 'acc2', 'seq 10']], m: ['5', '1', 'A B C'] },
    { tag: 'THEORY', n: 'Timeout semantics', h: 'Theory: what a delivery timeout means',
      p: ['When `delivery.timeout.ms` expires, the callback gets a `TimeoutException` (Java) or `_MSG_TIMED_OUT` (librdkafka). This does **not** mean the record was not written: it may have been appended but the acknowledgement never arrived.', 'So a timed-out record has **unknown** status. If you resend it from application code, a duplicate is possible even with idempotence (a new send is a new sequence number). Consumers must therefore tolerate duplicates, or use transactions (module 07).'],
      c: ['warn', 'Timed out ≠ not written. Application-level resends can duplicate.'],
      o: { note: { t: 'callback: KafkaError._MSG_TIMED_OUT → status unknown → resend? consumers must dedupe' } } },
    { tag: 'CASE', n: 'Settings', h: 'Case: settings for an ordered, reliable producer',
      p: ['Payments producer (Python): `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `message.timeout.ms=120000`, `retry.backoff.ms=100`. With idempotence on, librdkafka enforces safe values for the rest.', 'Application code: handle callback errors (alert, write to an outbox/DLQ for later), never blind-resend on timeout without a dedupe key, and flush on shutdown.'],
      table: [['Goal', 'Setting'], ['No reorder, no dup', 'enable.idempotence=true'], ['Durable', 'acks=all (+ min ISR 2)'], ['Bounded wait', 'delivery/message.timeout.ms'], ['Throughput', 'max.in.flight 5, linger/batching']],
      c: ['key', 'Idempotence + acks=all + a sensible delivery timeout is the safe default.'],
      o: { note: { t: 'Producer({"acks": "all", "enable.idempotence": True, "message.timeout.ms": 120000})' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: retries and ordering',
      table: [['Concept', 'Takeaway'], ['Retriable errors', 'Retried automatically'], ['delivery.timeout.ms', 'Total budget; retries ≈ ∞'], ['In flight', 'Pipelining, default 5'], ['No idempotence', 'Retries can reorder and duplicate'], ['Idempotence', 'Ordered, no dups, ≤ 5 in flight'], ['Timeout', 'Unknown outcome']],
      c: ['key', 'Turn on idempotence; bound time with delivery.timeout.ms; treat timeouts as unknown.'],
      o: { note: { t: 'Next: how the idempotent producer works inside.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE RETRIES WITH AND WITHOUT IDEMPOTENT SEQUENCE CHECKS', src: `def make_broker(idempotent):
    log, expected = [], 0
    def append(batch, seq):
        nonlocal expected
        if idempotent:
            if seq < expected:
                return "DUPLICATE (dropped)"
            if seq > expected:
                return "OUT_OF_ORDER_SEQUENCE"
            expected += 1
        log.append(batch)
        return "OK"
    return log, append

def produce(idempotent, failures):
    """All batches are in flight together. failures: batch -> 'fail' (rejected)
    or 'lost_ack' (appended, but the response never reached the producer)."""
    log, append = make_broker(idempotent)
    pending = list(enumerate(["A", "B", "C"]))          # (sequence, batch)
    while pending:
        retry = []
        for seq, batch in pending:
            mode = failures.pop(batch, None)
            if mode == "fail":
                retry.append((seq, batch))
                continue
            result = append(batch, seq)
            if mode == "lost_ack" or result == "OUT_OF_ORDER_SEQUENCE":
                retry.append((seq, batch))
        pending = retry                                  # resend, in sequence order
    return log

print("no idempotence, A fails   :", produce(False, {"A": "fail"}))
print("no idempotence, A ack lost:", produce(False, {"A": "lost_ack"}))
print("idempotent,     A fails   :", produce(True, {"A": "fail"}))
print("idempotent,     A ack lost:", produce(True, {"A": "lost_ack"}))` },
  quiz: [
    ['What bounds total retry time in modern producers?', ['retries', 'delivery.timeout.ms (librdkafka: message.timeout.ms)', 'linger.ms', 'acks'], 1, 'KIP-91.'],
    ['Without idempotence, retries with 5 in flight can cause…', ['Nothing', 'Reordering and duplicates', 'Only faster sends', 'Lost leaders'], 1, 'Both.'],
    ['What does a delivery timeout tell you about a record?', ['It was definitely not written', 'Its outcome is unknown', 'It was written twice', 'It was compacted'], 1, 'May be written.'],
  ],
},

'idempotent-producer': {
  min: 22, ref: 'KIP-98 (exactly-once and idempotent producer), KIP-360 (producer epoch bump on errors), KIP-679 (idempotence by default) · KDG ch.8 · Kafka docs: Idempotent producer',
  learn: ['Describe producer ids, epochs and sequence numbers', 'Follow how the broker detects duplicates and gaps per partition', 'Understand where producer state lives and how it survives failover', 'Know the scope and limits of idempotence (one session, per partition)', 'Handle idempotence errors such as OUT_OF_ORDER_SEQUENCE and UNKNOWN_PRODUCER_ID'],
  met: ['PID', 'Next seq', 'Dups dropped'],
  nodes: {
    prod: { x: 120, y: 220, l: 'Producer', i: 'user', sub: 'enable.idempotence', w: 180 },
    coord: { x: 120, y: 400, l: 'Any broker', i: 'server', sub: 'InitProducerId', w: 180 },
    lead: { x: 560, y: 220, l: 'Leader orders-1', i: 'server', w: 200 },
    st: { k: 'text', x: 560, y: 90, w: 400, l: 'PRODUCER STATE (per partition)', t: '—' },
    log: { k: 'chips', x: 560, y: 380, w: 380, l: 'orders-1 log', c: ['·'], mono: true },
    fol: { x: 880, y: 220, l: 'Follower', i: 'server', w: 160 },
    note: { k: 'text', x: 500, y: 480, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Producer id', h: 'Getting a producer id',
      p: ['When an idempotent producer starts, it sends `InitProducerId` to a broker and receives a **producer id (PID)**, a 64-bit number unique in the cluster, and a **producer epoch** (starting at 0). Broker-side, PIDs are allocated in blocks by the controller (`ProducerIdsRecord` in KRaft).', 'The PID is not stable across restarts for a plain idempotent producer: each new producer instance gets a new one.'],
      c: ['key', 'InitProducerId → (producer id, epoch).'],
      show: ['prod', 'coord', 'lead', 'note'], f: [['prod', 'coord', 'acc2', 'InitProducerId'], ['coord', 'prod', 'good', 'PID 4021, epoch 0']], o: { note: { t: 'producerId=4021 · producerEpoch=0' } }, m: ['4021', '–', '0'] },
    { tag: 'CONCEPT', n: 'Sequences', h: 'Sequence numbers per partition',
      p: ['For every partition it writes, the producer numbers records from 0 upwards. Each batch header carries the PID, epoch and the **base sequence** of its first record; the next batch’s base sequence continues where the previous ended.', 'Batch A for orders-1: PID 4021, epoch 0, sequences 0–9. Batch B: 10–19. Batch C: 20–29.'],
      c: ['key', 'Sequence numbers are per (producer id, partition), counted per record.'],
      add: ['st', 'log'], o: { st: { t: 'expected for PID 4021 on orders-1: seq 0' }, note: { t: 'Batch A: pid 4021 epoch 0 baseSeq 0 (10 records)' } }, f: [['prod', 'lead', 'acc2', 'A seq 0-9']], m: ['4021', '0', '0'] },
    { tag: 'CONCEPT', n: 'Accept', h: 'Broker accepts the next sequence',
      p: ['The leader keeps per-partition **producer state**: for each PID, the epoch and the sequence ranges of the last **5** batches appended. Batch A’s base sequence 0 is exactly what it expects, so it is appended and the expected next sequence becomes 10.', 'This state is rebuilt from the log on restart (batches carry PID and sequences) and snapshotted in `.snapshot` files next to the segments.'],
      c: ['key', 'Append only if baseSeq = last seq + 1 for this PID and epoch.'],
      o: { log: { c: ['A0-9'], hl: [0] }, st: { t: 'PID 4021 epoch 0: last batches [0-9] → next 10' } }, m: ['4021', '10', '0'] },
    { tag: 'CONCEPT', n: 'Duplicate', h: 'A retried duplicate is dropped',
      p: ['Batch B (10–19) is appended, but its response is lost. The producer retries B. The leader sees PID 4021, sequences 10–19, which match a batch among the **last 5** it appended: it is a **duplicate**. The leader does not append it again and returns success with the **original offset**.', 'The producer completes B’s callbacks normally; no duplicate reaches the log.'],
      c: ['key', 'Duplicate of a recent batch → acknowledged with its original offset, not appended.'],
      o: { log: { c: ['A0-9', 'B10-19'], hl: [1] }, st: { t: 'retry B seq 10-19 matches cached batch → DUPLICATE, return offset 10' } }, f: [['prod', 'lead', 'warn', 'retry B'], ['lead', 'prod', 'good', 'ok (offset 10)']], m: ['4021', '20', '1'] },
    { tag: 'CONCEPT', n: 'Gap', h: 'A gap is rejected',
      p: ['Batch C (20–29) failed in flight, but batch D (30–39) arrives first. The leader expected sequence 20; D starts at 30, a **gap**. It rejects D with `OUT_OF_ORDER_SEQUENCE_NUMBER` (retriable within the in-flight window).', 'The producer resends C, then D, in order. Thus the log keeps the producer’s order even with 5 requests in flight.'],
      c: ['key', 'Gap → OUT_OF_ORDER_SEQUENCE; producer resends in sequence order.'],
      o: { log: { c: ['A0-9', 'B10-19', 'C20-29', 'D30-39'], hl: [2, 3] }, st: { t: 'D seq 30 but expected 20 → reject; after C, accept D' } }, f: [['prod', 'lead', 'bad', 'D seq 30 → rejected'], ['prod', 'lead', 'good', 'C then D']], m: ['4021', '40', '1'] },
    { tag: 'CONCEPT', n: 'Failover', h: 'Producer state survives leader failover',
      p: ['Because PID and sequences are in the batch headers, followers rebuild the same producer state as they replicate. If the leader fails after appending C but before acknowledging, the new leader already knows sequence 20–29 was written and drops the producer’s retry as a duplicate.', 'This is why idempotence requires `acks=all`: the state must be on the replicas that might become leader.'],
      c: ['key', 'Producer state is replicated with the log, so dedupe works across leader changes.'],
      add: ['fol'], f: [['fol', 'lead', 'good', 'replicate (incl. PID, seq)']], o: { lead: { s: 'bad', badge: 'DOWN' }, fol: { s: 'good', badge: 'NEW LEADER', sub: 'knows PID 4021 → next 40' }, note: { t: 'Retry of D to new leader → duplicate detected' } }, m: ['4021', '40', '2'] },
    { tag: 'THEORY', n: 'Scope', h: 'Theory: what idempotence does and does not cover',
      p: ['Idempotence guarantees **exactly-once append per partition within one producer session**: retries inside the client never duplicate or reorder. It does **not** cover: an application calling `send()` twice for the same event; a crash and restart (the new instance gets a new PID, so resending unacknowledged records may duplicate); writes across several partitions atomically; or consume-process-produce cycles.', 'Those need **transactions** with a stable `transactional.id` (module 07) or consumer-side deduplication by business key.'],
      table: [['Scenario', 'Idempotence helps?'], ['Network retry inside client', 'Yes'], ['Leader failover during retry', 'Yes'], ['App resends after timeout', 'No'], ['Producer restart with new PID', 'No'], ['Atomic multi-partition write', 'No (transactions)']],
      c: ['warn', 'Idempotence removes producer-retry duplicates only; end-to-end exactly-once needs more.'],
      o: { lead: { s: '', badge: null }, note: { t: 'Scope: one PID, one partition, one session' } } },
    { tag: 'CONCEPT', n: 'Errors', h: 'Idempotence errors and epochs',
      p: ['`OUT_OF_ORDER_SEQUENCE_NUMBER` outside the in-flight window and `UNKNOWN_PRODUCER_ID` (producer state expired after `transactional.id.expiration.ms`/`producer.id.expiration.ms`, default 1 day, with no writes) used to be fatal. Since KIP-360 the idempotent producer can **bump its epoch** and reset sequences to recover instead of failing.', 'In librdkafka these surface as fatal errors (`producer.fatal_error`) only when recovery is impossible: then create a new producer.'],
      c: ['tip', 'Modern clients recover from most sequence errors by bumping the epoch.'],
      o: { st: { t: 'epoch 0 → 1, sequences restart at 0 for PID 4021' }, note: { t: 'producer.id.expiration.ms = 86400000 (1 day) of inactivity' } } },
    { tag: 'CASE', n: 'Config', h: 'Case: enabling idempotence',
      p: ['Java 3.0+: on by default (KIP-679) as long as you do not set conflicting configs (acks≠all, max.in.flight>5, retries=0). If you set those explicitly, idempotence is silently disabled in some versions or the producer refuses to start. librdkafka: set `enable.idempotence=true`; it then forces acks=all, max.in.flight≤5 and retries.', 'Brokers need the `IDEMPOTENT_WRITE` ACL permission on the cluster (or WRITE on the topic in 3.x+) when ACLs are on.'],
      c: ['key', 'Python: enable.idempotence=True explicitly. Java: keep defaults, avoid conflicting overrides.'],
      o: { note: { t: 'Producer({"bootstrap.servers": "...", "enable.idempotence": True})' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the idempotent producer',
      table: [['Concept', 'Takeaway'], ['PID + epoch', 'From InitProducerId'], ['Sequences', 'Per partition, per record'], ['Duplicate', 'Matches last 5 batches → ack, no append'], ['Gap', 'OUT_OF_ORDER_SEQUENCE → resend in order'], ['State', 'In the log, replicated, snapshotted'], ['Scope', 'One session; not app resends or restarts']],
      c: ['key', 'Idempotence makes producer retries safe; it is the foundation for transactions.'],
      o: { note: { t: 'Next: tuning producers and handling errors in production.' } } },
  ],
  code: { title: 'PYTHON · BROKER-SIDE SEQUENCE CHECK (LAST 5 BATCHES PER PRODUCER)', src: `from collections import deque

class PartitionLeader:
    def __init__(self):
        self.log = []                            # (offset, pid, base_seq, n)
        self.state = {}                          # pid -> {"epoch", "batches": deque}

    def append(self, pid, epoch, base_seq, records):
        st = self.state.setdefault(pid, {"epoch": epoch, "batches": deque(maxlen=5)})
        if epoch < st["epoch"]:
            return "INVALID_PRODUCER_EPOCH"
        if epoch > st["epoch"]:                  # epoch bump resets sequences
            st.update(epoch=epoch, batches=deque(maxlen=5))
        for off, seq, n in st["batches"]:
            if seq == base_seq and n == len(records):
                return f"DUPLICATE -> original offset {off}"
        last_seq = st["batches"][-1][1] + st["batches"][-1][2] - 1 if st["batches"] else -1
        if base_seq != last_seq + 1:
            return f"OUT_OF_ORDER_SEQUENCE (expected {last_seq + 1})"
        offset = len(self.log)
        self.log.append((offset, pid, base_seq, len(records)))
        st["batches"].append((offset, base_seq, len(records)))
        return f"APPENDED at offset {offset}"

leader = PartitionLeader()
batch = lambda n: ["r"] * n
print(leader.append(4021, 0, 0, batch(10)))    # A
print(leader.append(4021, 0, 10, batch(10)))   # B
print(leader.append(4021, 0, 10, batch(10)))   # B retried (ack lost)
print(leader.append(4021, 0, 30, batch(10)))   # D before C
print(leader.append(4021, 0, 20, batch(10)))   # C
print(leader.append(4021, 0, 30, batch(10)))   # D again, now in order` },
  quiz: [
    ['What identifies an idempotent producer session?', ['client.id', 'Producer id + epoch', 'Consumer group', 'Topic name'], 1, 'From InitProducerId.'],
    ['How many recent batches per producer does the broker remember for dedupe?', ['1', '5', '100', 'All'], 1, 'Why max.in.flight ≤ 5.'],
    ['Does idempotence prevent duplicates when the app restarts and resends?', ['Yes', 'No, the new instance has a new PID', 'Only with gzip', 'Only with acks=1'], 1, 'Needs transactions or dedupe.'],
  ],
},

'producer-tuning': {
  min: 24, ref: 'KDG ch.3 · Kafka docs: Producer configs and monitoring (producer metrics) · librdkafka STATISTICS.md · Confluent “Optimizing Your Apache Kafka Deployment” white paper',
  learn: ['Size buffer.memory and understand max.block.ms back-pressure', 'Handle large records with max.request.size and broker limits', 'Classify producer errors and design handling', 'Read the key producer metrics and librdkafka statistics', 'Apply tuning profiles for throughput, latency and durability'],
  met: ['Throughput', 'p99 latency', 'Errors'],
  nodes: {
    app: { x: 100, y: 240, l: 'Application', i: 'code', w: 160 },
    buf: { k: 'chips', x: 380, y: 140, w: 300, l: 'buffer.memory 32 MB', c: ['batch', 'batch', 'batch', 'free', 'free', 'free'], mono: true },
    snd: { x: 380, y: 340, l: 'Sender', i: 'play', sub: 'in flight 5', w: 170 },
    br: { x: 700, y: 240, l: 'Brokers', i: 'server', w: 160 },
    mx: { k: 'text', x: 860, y: 110, w: 260, l: 'METRICS', t: '—' },
    note: { k: 'text', x: 500, y: 470, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Back-pressure', h: 'Buffer memory and back-pressure',
      p: ['All unsent batches live in `buffer.memory` (Java, 32 MB) or librdkafka’s `queue.buffering.max.kbytes` (1 GB) and `queue.buffering.max.messages` (100,000). If producers create data faster than brokers accept it, the buffer fills.', 'Then Java `send()` **blocks** for up to `max.block.ms` (60 s) and throws `TimeoutException`; Python `produce()` raises **`BufferError`**. This back-pressure is healthy: it signals that the pipeline is saturated.'],
      c: ['key', 'A full buffer pushes back on the app: block (Java) or BufferError (Python).'],
      show: ['app', 'buf', 'snd', 'br', 'note'], f: [['app', 'buf', 'acc2', 'produce'], ['buf', 'snd', 'acc2', ''], ['snd', 'br', 'acc2', '']], o: { note: { t: 'Java: buffer.memory=32 MB, max.block.ms=60000 · librdkafka: queue.buffering.max.* ' } }, m: ['50 MB/s', '15 ms', '0'] },
    { tag: 'CONCEPT', n: 'Sizing', h: 'Sizing the buffer',
      p: ['The buffer should hold a few seconds of peak traffic so that short broker hiccups (leader elections, GC) are absorbed without blocking the app: **buffer ≈ peak rate × tolerated stall**. At 50 MB/s, absorbing a 3 s election needs ~150 MB.', 'Too large a buffer hides problems and increases data at risk if the process crashes (unsent records are lost). Pair sizing with `delivery.timeout.ms` so records do not wait forever.'],
      c: ['tip', 'buffer.memory ≈ peak MB/s × seconds of stall you want to ride out.'],
      o: { buf: { l: 'buffer.memory 160 MB' }, note: { t: '50 MB/s × 3 s ≈ 150 MB → buffer.memory=160 MB' } } },
    { tag: 'CONCEPT', n: 'Large records', h: 'Large records and size limits',
      p: ['Several limits must agree: producer `max.request.size` (Java, 1 MB) / librdkafka `message.max.bytes` (1 MB); broker/topic `message.max.bytes` / `max.message.bytes` (~1 MB, compressed batch size); follower `replica.fetch.max.bytes`; and consumer `max.partition.fetch.bytes` / `fetch.max.bytes`.', 'Exceeding them gives `RECORD_TOO_LARGE` / `MESSAGE_TOO_LARGE`, a **non-retriable** error. For multi-MB payloads prefer the **claim-check** pattern: store the blob in object storage and send a reference.'],
      table: [['Where', 'Setting', 'Default'], ['Producer', 'max.request.size', '1 MB'], ['Broker / topic', 'message.max.bytes / max.message.bytes', '~1 MB'], ['Replication', 'replica.fetch.max.bytes', '1 MB (not a hard limit)'], ['Consumer', 'max.partition.fetch.bytes', '1 MB (not a hard limit)']],
      c: ['warn', 'Large messages: raise limits consistently, or better, send a pointer (claim check).'],
      o: { br: { s: 'bad', badge: 'TOO LARGE' }, note: { t: '4 MB PDF → MESSAGE_TOO_LARGE · store in S3, send {"pdf": "s3://bucket/inv-91.pdf"}' } }, m: ['50 MB/s', '15 ms', '!1'] },
    { tag: 'CONCEPT', n: 'Error classes', h: 'Classes of producer errors',
      p: ['**Retriable** (handled by the client until timeout): leadership changes, NOT_ENOUGH_REPLICAS, timeouts, disconnects. **Non-retriable**: RECORD_TOO_LARGE, INVALID_RECORD, authorization, unknown topic (with auto-create off), serialization. **Fatal**: producer fenced, unrecoverable idempotence errors, authentication failure: the producer instance must be closed and recreated (or the app stopped).', 'Handle each class differently: alert, dead-letter, or restart.'],
      table: [['Class', 'Examples', 'Action'], ['Retriable', 'NOT_LEADER, NOT_ENOUGH_REPLICAS', 'Client retries; alert on timeout'], ['Non-retriable', 'TOO_LARGE, AUTHZ, INVALID', 'Dead-letter + alert'], ['Fatal', 'Fenced, auth, fatal idempotence', 'Close and recreate / stop']],
      c: ['key', 'Know which class an error is in; only retriable ones are the client’s job.'],
      o: { br: { s: '', badge: null }, note: { t: 'librdkafka: err.retriable(), err.fatal(), err.txn_requires_abort()' } } },
    { tag: 'CONCEPT', n: 'Metrics', h: 'The producer metrics that matter',
      p: ['Java (JMX `kafka.producer:type=producer-metrics`): `record-send-rate`, `record-error-rate`, `record-retry-rate`, `request-latency-avg/max`, `batch-size-avg`, `records-per-request-avg`, `record-queue-time-avg`, `compression-rate-avg`, `buffer-available-bytes`, `bufferpool-wait-ratio`, `produce-throttle-time-avg`.', 'librdkafka: set `statistics.interval.ms` and read the JSON stats (`msg_cnt`, `txmsgs`, per-broker `rtt`, `int_latency`, `outbuf_cnt`, per-partition `msgq_cnt`).'],
      c: ['tip', 'Watch error/retry rates, queue time, buffer availability and throttle time.'],
      add: ['mx'], o: { mx: { t: 'record-error-rate 0 · retry-rate 0.3/s · queue-time 8 ms · buffer free 70% · throttle 0' } } },
    { tag: 'CASE', n: 'Throttling', h: 'Case: broker quotas throttle the producer',
      p: ['A producer’s throughput is stuck at exactly 10 MB/s and `produce-throttle-time-avg` is 400 ms. The cluster has a **client quota** of 10 MB/s for its client id or user. The broker delays responses (and mutes the channel) to keep it under the quota.', 'This is not a producer bug: raise the quota (`kafka-configs --entity-type clients/users --alter --add-config producer_byte_rate=...`) or spread load. Module 11 covers quotas.'],
      c: ['tip', 'Flat-lined throughput + non-zero throttle time = quota.'],
      o: { mx: { t: 'produce-throttle-time-avg 400 ms · outgoing 10.0 MB/s flat' }, br: { s: 'warn', badge: 'QUOTA' } }, m: ['!10 MB/s', '410 ms', '0'] },
    { tag: 'TRADE-OFF', n: 'Profiles', h: 'Trade-off: tuning profiles',
      p: ['There is no single best configuration. Pick a profile, then measure.', 'For all profiles keep `enable.idempotence=true` unless you truly use acks=0/1.'],
      table: [['Goal', 'Key settings'], ['Throughput', 'linger.ms 20–100, batch.size 256 KB–1 MB, compression zstd/lz4, buffer.memory sized, acks=all'], ['Latency', 'linger.ms 0–5, small batches, lz4/none, acks=1 if loss tolerable, close to brokers'], ['Durability', 'acks=all, idempotence, min ISR 2 (topic), delivery.timeout generous, handle callbacks'], ['Ordering', 'idempotence (≤5 in flight) or max.in.flight 1']],
      c: ['key', 'Tune toward one goal at a time and verify with metrics.'],
      o: { br: { s: '', badge: null }, note: { t: 'Change one setting at a time; compare batch size, latency and error rates' } }, m: ['50 MB/s', '15 ms', '0'] },
    { tag: 'CASE', n: 'Load test', h: 'Case: benchmarking a producer',
      p: ['`kafka-producer-perf-test.sh --topic perf --num-records 5000000 --record-size 1024 --throughput -1 --producer-props bootstrap.servers=b:9092 acks=all linger.ms=20 batch.size=262144 compression.type=lz4` prints records/s, MB/s and latency percentiles.', 'Run against a production-like cluster with realistic record sizes and keys. Compare settings one at a time; watch broker CPU, network and request queue time at the same time, since the bottleneck may be the brokers.'],
      c: ['tip', 'Benchmark with real record sizes and key distribution; observe both sides.'],
      o: { note: { t: '5000000 records sent, 210,000 records/sec (205 MB/sec), 18 ms avg, 65 ms p99' } }, m: ['205 MB/s', '65 ms', '0'] },
    { tag: 'CONCEPT', n: 'Interceptors', h: 'Interceptors and observability hooks',
      p: ['Java producers support `interceptor.classes` (`ProducerInterceptor.onSend` / `onAcknowledgement`) to add headers, metrics or tracing without changing call sites; OpenTelemetry instrumentation uses this to inject `traceparent` headers.', 'In Python, wrap `produce()` in your own helper that adds trace headers and records metrics, and keep a single place for error classification.'],
      c: ['tip', 'Centralise headers, tracing and error handling in one wrapper or interceptor.'],
      o: { note: { t: 'headers=[("traceparent", ...), ("event-type", b"OrderPlaced")]' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: tuning and error handling',
      table: [['Topic', 'Takeaway'], ['Buffer', 'Rate × stall; full → block/BufferError'], ['Large records', 'Align limits or claim check'], ['Errors', 'Retriable / non-retriable / fatal'], ['Metrics', 'error, retry, queue time, buffer, throttle'], ['Quotas', 'Throttle time explains flat throughput'], ['Profiles', 'Throughput vs latency vs durability']],
      c: ['key', 'Module 05 complete: you can now reason about every stage between send() and a committed record.'],
      o: { br: { s: '', badge: null }, note: { t: 'Next module: consumers in depth.' } } },
  ],
  code: { title: 'PYTHON · PRODUCER WRAPPER WITH ERROR CLASSES, STATS AND BACK-PRESSURE', src: `import json, logging
from confluent_kafka import Producer, KafkaError

log = logging.getLogger("events")

class EventPublisher:
    def __init__(self, servers, dead_letter):
        self.dead_letter = dead_letter                 # callable(topic, key, value, reason)
        self.p = Producer({
            "bootstrap.servers": servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "zstd",
            "message.timeout.ms": 120000,
            "statistics.interval.ms": 30000,
            "stats_cb": self._stats,
            "error_cb": self._error,                   # client-level errors (all brokers down, fatal)
        })

    def _stats(self, raw):
        s = json.loads(raw)
        log.info("queued=%s txmsgs=%s", s["msg_cnt"], s["txmsgs"])

    def _error(self, err):
        if err.fatal():
            log.critical("fatal producer error %s: recreate producer", err)
        else:
            log.warning("client error %s", err)

    def _delivered(self, err, msg):
        if err is None:
            return
        if err.code() == KafkaError._MSG_TIMED_OUT:
            reason = "timeout (outcome unknown)"
        elif err.retriable():
            reason = "retriable error after retries"
        else:
            reason = "non-retriable: " + err.str()
        self.dead_letter(msg.topic(), msg.key(), msg.value(), reason)

    def publish(self, topic, key, event, headers=None):
        payload = json.dumps(event).encode()
        while True:
            try:
                self.p.produce(topic, key=key, value=payload, headers=headers or [],
                               on_delivery=self._delivered)
                break
            except BufferError:
                self.p.poll(0.2)                       # back-pressure: let the queue drain
        self.p.poll(0)

    def close(self, timeout=30):
        return self.p.flush(timeout)

if __name__ == "__main__":
    pub = EventPublisher("localhost:9092", lambda *a: log.error("dead letter %s", a[-1]))
    pub.publish("orders", "c-42", {"type": "OrderPlaced", "total": 99.5},
                headers=[("event-type", b"OrderPlaced")])
    print("unsent after close:", pub.close())` },
  quiz: [
    ['What does a Java producer do when buffer.memory is full?', ['Drops records', 'Blocks send() up to max.block.ms, then throws', 'Writes to disk', 'Increases memory'], 1, 'Back-pressure.'],
    ['Best approach for 20 MB documents?', ['Raise every limit to 50 MB', 'Store the blob elsewhere and send a reference (claim check)', 'Split randomly', 'Use acks=0'], 1, 'Claim check.'],
    ['Throughput flat at a round number with non-zero produce-throttle-time suggests…', ['Bad partitioner', 'A broker quota', 'Compression bug', 'Small batches'], 1, 'Quotas.'],
  ],
},
};
