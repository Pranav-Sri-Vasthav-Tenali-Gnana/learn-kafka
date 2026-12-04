// Module 15 · Capstone: An Order Pipeline (KDG ch.3–4, 7–9, 14 · DEDS ch.15). Original text; books cited as further reading.
export default {
'capstone-design': {
  min: 30, ref: 'KDG ch.3–4 (keys, partitions), ch.14 (Streams) · DEDS ch.15 (testing and design) · Confluent Schema Registry docs (compatibility) · Debezium docs (outbox) · course modules 3–14',
  learn: ['Turn business requirements into functional and non-functional requirements', 'Draw the data flow: services, topics, processors and sinks', 'Choose events, schemas, keys, partitions and retention for each topic', 'Review a design for co-partitioning, ordering and failure handling', 'Record decisions so others can challenge them'],
  met: ['Topics', 'Retained', 'Problems'],
  nodes: {
    os: { x: 120, y: 120, l: 'Order service', i: 'server', sub: 'Postgres + outbox', w: 200 },
    dbz: { x: 120, y: 300, l: 'Debezium', i: 'route', sub: 'outbox router', w: 190 },
    oe: { x: 400, y: 210, l: 'orders.events', i: 'layers', sub: '24 partitions', w: 200 },
    en: { x: 650, y: 210, l: 'Enrichment', i: 'gear', sub: 'Kafka Streams · EOS', w: 210 },
    sk: { x: 890, y: 120, l: 'Sinks', i: 'doc', sub: 'search · S3', w: 170 },
    nt: { x: 890, y: 300, l: 'Notifications', i: 'flag', sub: 'email / push', w: 170 },
    note: { k: 'text', x: 500, y: 450, w: 820, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Brief', h: 'The brief: ShopFlow orders',
      p: ['ShopFlow sells online. Orders are placed in an **order service** (Postgres). The business wants orders **enriched** with customer and product data, **checked for fraud** using payments, **searchable** within seconds, archived for **analytics**, and customers **notified**.', 'Non-functional requirements: peak **2,000 orders/s** (~12 MB/s), **no lost orders**, end-to-end p99 under **2 s**, replay of **30 days**, survive the loss of an availability zone.'],
      c: ['key', 'Write NFRs as numbers: they drive every later decision.'],
      show: ['os', 'note'], o: { note: { t: 'NFRs: 2,000 orders/s · 0 lost · p99 < 2 s end to end · 30-day replay · zone failure tolerated' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Flow', h: 'Data flow',
      p: ['The order service writes orders and outbox rows in one transaction (module 14). **Debezium** relays outbox rows to `orders.events`. A **Kafka Streams** enrichment app joins orders with customers and products and writes `orders.enriched`. Sink connectors index into search and archive to S3; a notification service consumes `orders.enriched`.', 'Each arrow is a contract: a topic with a schema, a key and an owner.'],
      c: ['tip', 'Draw the flow first; then design each topic.'],
      show: ['os', 'dbz', 'oe', 'en', 'sk', 'nt', 'note'], f: [['os', 'dbz', 'acc2', 'WAL'], ['dbz', 'oe', 'acc2', 'OrderPlaced'], ['oe', 'en', 'acc2', ''], ['en', 'sk', 'acc2', 'orders.enriched'], ['en', 'nt', 'acc2', '']], o: { note: { t: 'Postgres → outbox → Debezium → orders.events → Streams (EOS) → orders.enriched → search, S3, notifications' } } },
    { tag: 'CONCEPT', n: 'Events', h: 'Events and schemas',
      p: ['Events: `OrderPlaced`, `OrderCancelled`, `OrderEnriched`, plus state topics `customers.state` and `products.state`. Schemas in **Avro** registered in Schema Registry with **BACKWARD** compatibility; each event carries `event_id` (dedup), `order_id`, `occurred_at` and a schema version.', 'Event-carried state: `OrderPlaced` includes items, prices and customer id, so consumers never call the order API.'],
      c: ['key', 'Schemas with compatibility rules are the pipeline’s API.'],
      o: { oe: { sub: 'Avro · BACKWARD' }, note: { t: 'OrderPlaced {event_id, order_id, customer_id, items[{product_id, qty, price}], total, occurred_at}' } } },
    { tag: 'CONCEPT', n: 'Keys', h: 'Keys and ordering',
      p: ['Key `orders.events` and `orders.enriched` by **order_id**: all events of one order stay in order. `customers.state` is keyed by customer_id (5 M customers, compacted): joining needs the order rekeyed by customer_id (a repartition) or a foreign-key join. `products.state` (50,000 products) is small: a **GlobalKTable** joins on product id without repartitioning.', 'Every key choice is a statement about which ordering matters.'],
      c: ['tip', 'Key by the entity whose ordering matters; join small tables globally.'],
      o: { en: { sub: 'FK join customers · GlobalKTable products' } } },
    { tag: 'CONCEPT', n: 'Partitions', h: 'Partitions and sizing',
      p: ['Measured: one enrichment instance handles 5 MB/s. orders.events at 12 MB/s needs ≥ 3 partitions; for growth and parallel sinks choose **24** (a multiple of 6 brokers, 4 leaders each). Compacted reference topics need few partitions: customers 12, products 1.', 'Retention: 30 days for orders.events (replay requirement), 7 days for orders.enriched (rebuildable), compaction for state topics.'],
      c: ['key', 'Partitions from measured throughput × growth, rounded to brokers.'],
      o: { oe: { sub: '24 partitions · 30 d' }, note: { t: 'storage: orders.events 93.3 TB + enriched 32.7 TB + payments 31.1 TB ≈ 157 TB with RF 3' } }, m: ['6', '157 TB', '–'] },
    { tag: 'EXAMPLE', n: 'Review', h: 'A design review finds problems',
      p: ['The validator below checks the topic plan. Two problems: `payments.events` has **10 partitions** (not a multiple of 6 brokers), and it is keyed by **payment_id**, so the fraud join with `orders.events` is **not co-partitioned**.', 'Fix: key payments by **order_id** with **24 partitions**. The fraud check then joins orders and payments within a window without repartitioning.'],
      c: ['warn', 'Co-partitioning is decided when topics are created; fix it in design.'],
      o: { note: { t: 'PROBLEM: payments.events 10 partitions · PROBLEM: orders.events × payments.events not co-partitioned → key by order_id, 24 partitions' } }, m: ['6', '157 TB', '2 → 0'] },
    { tag: 'CONCEPT', n: 'Guarantees', h: 'Delivery guarantees end to end',
      p: ['Outbox + Debezium: **at least once** into orders.events, with event ids. Enrichment: **exactly-once** within Kafka (`processing.guarantee=exactly_once_v2`), consumers read with `read_committed`. Sinks: idempotent **upserts by order_id** into search; S3 sink with deterministic file names. Notifications: dedupe by event_id so customers are not emailed twice.', 'No step loses data; every step tolerates duplicates.'],
      c: ['key', 'At-least-once transport + idempotent or EOS processing = effectively once.'],
      o: { en: { s: 'good', sub: 'exactly_once_v2' }, sk: { sub: 'upsert by order_id' }, nt: { sub: 'dedupe by event_id' } } },
    { tag: 'CONCEPT', n: 'Failures', h: 'Failure handling in the design',
      p: ['Bad records: the enrichment app routes records it cannot enrich (unknown product) to `orders.enriched.dlq` with error headers. Missing customer data: emit with a flag and re-enrich later rather than block. Downstream outages: sink connectors retry with backoff and errors.tolerance for poison records.', 'Zone loss: RF 3, min ISR 2, rack-aware brokers and standby replicas for Streams state.'],
      c: ['tip', 'Design the unhappy paths as carefully as the happy one.'],
      o: { note: { t: 'DLQ: orders.enriched.dlq · num.standby.replicas=1 · RF 3, min.insync.replicas=2, broker.rack set' } } },
    { tag: 'TRADE-OFF', n: 'Decisions', h: 'Trade-off: key decisions',
      table: [['Decision', 'Chosen', 'Alternative', 'Why'], ['Publishing', 'Outbox + CDC', 'Dual write', 'No lost orders'], ['Customers join', 'FK join', 'GlobalKTable', '5 M rows too big to replicate'], ['Products join', 'GlobalKTable', 'Repartition', 'Small, no repartition'], ['Processing', 'Streams EOS', 'At-least-once + dedup', 'Correct aggregates'], ['Format', 'Avro + registry', 'JSON', 'Compatibility checks']],
      p: ['Record each as an **ADR** (architecture decision record) so later readers know why.'],
      c: ['key', 'Every decision has an alternative; write down why you chose.'] },
    { tag: 'OPERATE', n: 'As code', h: 'Topics, schemas and ACLs as code',
      p: ['Put topic definitions (partitions, RF, configs), schemas and ACLs in Git; apply them from CI (Terraform provider, JulieOps, or a script using the Admin API). The design review becomes a pull request review.', 'Producers should not auto-create topics: set `auto.create.topics.enable=false` so typos do not create 1-partition topics.'],
      c: ['tip', 'auto.create.topics.enable=false and a reviewed topic repository.'],
      o: { note: { t: 'repo: topics/*.yaml · schemas/*.avsc · acls/*.yaml → CI → Admin API' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the design',
      table: [['Element', 'Choice'], ['Ingest', 'Outbox + Debezium'], ['Keys', 'order_id (orders, enriched, payments)'], ['Partitions', '24 on 6 brokers'], ['Joins', 'FK customers, Global products'], ['Guarantees', 'EOS Streams, idempotent sinks'], ['Failures', 'DLQ, standbys, RF 3']],
      c: ['key', 'Design is the cheapest place to fix mistakes.'],
      o: { note: { t: 'Next: build it.' } } },
  ],
  code: { title: 'PYTHON · VALIDATE THE TOPIC PLAN', src: `
import math

BROKERS = 6
# topic plan for the ShopFlow order pipeline
topics = [
    # name,                 key,           kind,     peak MB/s, partitions, retention_days, cleanup
    ("orders.events",       "order_id",    "event",  12,  24, 30,  "delete"),
    ("customers.state",     "customer_id", "table",   1,  12, None, "compact"),
    ("products.state",      "product_id",  "table", 0.1,   1, None, "compact"),
    ("orders.enriched",     "order_id",    "event",  18,  24, 7,   "delete"),
    ("payments.events",     "payment_id",  "event",   4,  10, 30,  "delete"),
    ("orders.enriched.dlq", "order_id",    "dlq",  0.01,   1, 14,  "delete"),
]
PER_PARTITION_MB_S, RF = 5, 3      # what one consumer instance processes, replication factor

problems, total_tb = [], 0.0
print(f"{'topic':22s} {'key':12s} {'parts':>5s} {'needs':>5s} {'TB':>6s}  policy")
for name, key, kind, mb_s, parts, days, cleanup in topics:
    needed = math.ceil(mb_s / PER_PARTITION_MB_S)
    tb = mb_s * 86400 * days * RF / 1e6 if days else 0.0
    total_tb += tb
    print(f"{name:22s} {key:12s} {parts:5d} {needed:5d} {tb:6.1f}  {cleanup}")
    if kind == "table" and cleanup != "compact":
        problems.append(f"{name}: table topics should be compacted")
    if kind == "event" and parts < needed:
        problems.append(f"{name}: {parts} partitions < {needed} needed")
    if kind == "event" and parts % BROKERS:
        problems.append(f"{name}: {parts} partitions not a multiple of {BROKERS} brokers")
joins = [("orders.events", "payments.events")]          # the enrichment app joins these by order
by_name = {t[0]: t for t in topics}
for left, right in joins:
    if by_name[left][1] != by_name[right][1] or by_name[left][4] != by_name[right][4]:
        problems.append(f"{left} x {right}: not co-partitioned (key or partition count differs)")
if not any(t[0].endswith(".dlq") for t in topics):
    problems.append("no dead-letter topic planned")
print(f"total retained: {total_tb:.1f} TB with RF {RF} (compacted topics sized by key count)")
for p in problems:
    print("PROBLEM:", p)` },
  quiz: [
    ['Why key orders.events and orders.enriched by order_id?', ['Random spread', 'Keep all events of one order in order', 'Smaller messages', 'Compaction'], 1, 'Per-order ordering.'],
    ['Why is products.state a GlobalKTable?', ['It is huge', 'It is small, so joining needs no repartition', 'It is not keyed', 'For EOS'], 1, 'Broadcast.'],
    ['Which review finding blocks the fraud join?', ['Retention', 'payments.events not co-partitioned with orders.events', 'Schemas', 'ACLs'], 1, 'Key and partitions.'],
  ],
},

'capstone-build': {
  min: 32, ref: 'Debezium Postgres connector & Outbox Event Router docs · Kafka Streams docs (exactly-once, FK joins, GlobalKTable, TopologyTestDriver) · confluent-kafka-python docs (Consumer, AvroDeserializer) · Kafka Connect sink docs (errors.tolerance) · KDG ch.8–9, 14',
  learn: ['Configure Debezium with the outbox router to publish orders', 'Build the enrichment topology with joins, a DLQ and exactly-once processing', 'Write idempotent sinks and a deduplicating Python consumer', 'Test the topology with TopologyTestDriver and a crash-injection simulation', 'Compare at-least-once and exactly-once outcomes end to end'],
  met: ['Enriched', 'Duplicates', 'Sink rows'],
  nodes: {
    pg: { k: 'db', x: 120, y: 120, l: 'Postgres', sub: 'orders + outbox', w: 190 },
    dbz: { x: 120, y: 300, l: 'Debezium', i: 'route', sub: 'EventRouter SMT', w: 190 },
    st: { x: 470, y: 210, l: 'Enrichment', i: 'gear', sub: 'Streams topology', w: 220 },
    dl: { x: 470, y: 360, l: 'orders.enriched.dlq', i: 'flag', sub: 'unknown products', w: 230 },
    snk: { x: 840, y: 120, l: 'Search sink', i: 'search', sub: 'upsert by order_id', w: 210 },
    py: { x: 840, y: 300, l: 'Notifier (Python)', i: 'code', sub: 'dedupe by event_id', w: 220 },
    note: { k: 'text', x: 500, y: 470, w: 840, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Plan', h: 'Build plan',
      p: ['We build the design in four parts: (1) Debezium publishes the outbox; (2) a Kafka Streams app enriches orders with exactly-once processing; (3) a sink connector indexes enriched orders; (4) a Python notifier sends emails, deduplicating by event id. Each part is tested before the next.', 'The simulation at the end runs the whole flow with crashes injected, comparing at-least-once and exactly-once.'],
      c: ['key', 'Build and test one stage at a time.'],
      show: ['pg', 'dbz', 'st', 'snk', 'py', 'note'], o: { note: { t: '1 Debezium → 2 Streams (EOS) → 3 sink connector → 4 Python notifier · tests at every step' } }, m: ['–', '–', '–'] },
    { tag: 'BUILD', n: 'Debezium', h: 'Step 1: Debezium with the outbox router',
      p: ['Deploy the Debezium Postgres connector on Kafka Connect, capturing only the `outbox` table, with the **Outbox Event Router** transform: topic from `aggregatetype` (→ `orders.events`), key from `aggregateid`, payload as value, `event_id` as a header. Use `pgoutput` logical decoding and a replication slot.', 'Producer settings inside Connect: `acks=all`, idempotence on. Watch the replication slot: if the connector stops, Postgres retains WAL and its disk fills.'],
      c: ['warn', 'A stopped connector makes Postgres keep WAL: alert on replication slot lag.'],
      f: [['pg', 'dbz', 'acc2', 'WAL (pgoutput)'], ['dbz', 'st', 'good', 'orders.events']], o: { note: { t: 'table.include.list=public.outbox · transforms=outbox · transforms.outbox.type=io.debezium.transforms.outbox.EventRouter · route.topic.replacement=orders.events' } } },
    { tag: 'BUILD', n: 'Topology', h: 'Step 2: the enrichment topology',
      p: ['In Java Kafka Streams: `orders = builder.stream("orders.events")`; `customers = builder.table("customers.state")`; `products = builder.globalTable("products.state")`. Join orders with products via the GlobalKTable (key mapper: product id from the order), then with customers via a foreign-key join after `toTable()`, or by rekeying by customer id.', 'Records whose product is unknown are split off with `split()` into `orders.enriched.dlq` with an error header; the rest go to `orders.enriched`.'],
      c: ['tip', 'Use split() to route failures to a DLQ inside the topology.'],
      add: ['dl'], f: [['st', 'dl', 'bad', 'unknown product'], ['st', 'snk', 'good', 'orders.enriched']], o: { st: { sub: 'join products (global) + customers (FK)' } } },
    { tag: 'BUILD', n: 'EOS', h: 'Step 2b: exactly-once and state',
      p: ['Configure `processing.guarantee=exactly_once_v2`, `replication.factor=3` for internal topics, `num.standby.replicas=1`, and a stable `application.id` (it names the consumer group, internal topics and transactional ids). Deduplicate relay duplicates with a small state store of recent event ids (windowed, e.g. 24 h).', 'With EOS the input offsets, state store changes and outputs commit in one transaction every `commit.interval.ms` (100 ms by default under EOS).'],
      c: ['key', 'EOS makes dedup state, outputs and offsets atomic.'],
      o: { st: { s: 'good', sub: 'exactly_once_v2 · standby 1' }, note: { t: 'processing.guarantee=exactly_once_v2 · num.standby.replicas=1 · replication.factor=3 · dedup store: 24 h window of event_ids' } } },
    { tag: 'BUILD', n: 'Test', h: 'Step 2c: test with TopologyTestDriver',
      p: ['Test the topology without a broker using **TopologyTestDriver**: pipe products and customers into input topics, pipe orders, and assert enriched outputs, DLQ records for unknown products, and that a duplicate event id produces one output.', 'Add tests for late customer data, schema evolution (old and new Avro versions) and tombstones on reference topics.'],
      c: ['tip', 'TopologyTestDriver: fast, deterministic tests for every branch.'],
      o: { note: { t: 'assert outputs == 2, dlq == 1, duplicate event_id → 1 output · run in CI on every change' } } },
    { tag: 'BUILD', n: 'Sink', h: 'Step 3: idempotent sink connector',
      p: ['An Elasticsearch (or JDBC) sink connector reads `orders.enriched` with `read_committed`, writing documents with **id = order_id** so redelivery overwrites instead of duplicating (`key.ignore=false`, upsert mode for JDBC).', 'Set `errors.tolerance=all` with its own DLQ for records the sink cannot write, and retries with backoff for transient outages.'],
      c: ['key', 'Document id = business key makes sinks idempotent.'],
      o: { snk: { s: 'good', sub: 'id = order_id · read_committed' } } },
    { tag: 'BUILD', n: 'Notifier', h: 'Step 4: a deduplicating Python consumer',
      p: ['The notifier uses confluent-kafka with `enable.auto.commit=false` and `isolation.level=read_committed` (librdkafka’s default). For each record: check `event_id` in a processed table, send the email, record the id, then commit the offset (`commit(message=msg, asynchronous=False)` or periodically).', 'If it crashes after sending but before recording, the email may be sent twice; record-then-send with an outbox to the email provider closes that gap if needed.'],
      c: ['warn', 'Side effects outside Kafka need their own idempotence.'],
      f: [['st', 'py', 'acc2', 'orders.enriched']], o: { py: { s: 'good', sub: 'processed_events table' } } },
    { tag: 'EXAMPLE', n: 'Simulation', h: 'Crash-testing the pipeline',
      p: ['The simulation sends 3,000 orders through the relay (36 resent duplicates), then enriches in batches with a 5% chance of crashing before each commit. **At-least-once**: 2,991 enriched records with **138 duplicates**. **Exactly-once**: 2,853 enriched, **0 duplicates**. In both, 147 orders with an unknown product end in the DLQ (156 including duplicates under at-least-once).', 'The idempotent sink ends with **2,853 rows** either way: upserts hide duplicates for that sink, but counters, emails or payments downstream would not be so forgiving.'],
      c: ['key', 'EOS removes duplicates inside Kafka; idempotent sinks protect everything else.'],
      o: { note: { t: 'at_least_once: 2,991 enriched (138 dup) · exactly_once_v2: 2,853 (0 dup) · sink rows 2,853 both' } }, m: ['2,853', '0', '2,853'] },
    { tag: 'TRADE-OFF', n: 'Choices', h: 'Trade-off: build choices',
      table: [['Choice', 'Benefit', 'Cost'], ['EOS v2', 'No duplicates in Kafka outputs', '100 ms commits, transactions'], ['Dedup store', 'Handles relay duplicates', 'State size, window choice'], ['FK join', 'No manual rekeying', 'Internal subscription topics'], ['split() DLQ', 'Pipeline never blocks', 'DLQ must be watched'], ['Upsert sink', 'Idempotent', 'Needs a business key']],
      p: ['Each choice maps back to a requirement from the design lesson.'],
      c: ['tip', 'Trace every build choice to a requirement.'] },
    { tag: 'OPERATE', n: 'Deploy', h: 'Deploying the pieces',
      p: ['Package the Streams app as a container with health checks (state RUNNING), run 3+ instances, and use rolling deploys. Connectors are deployed through the Connect REST API from Git. The Python notifier scales with the partition count of orders.enriched (≤ 24 instances).', 'Configs and secrets come from the environment or a secrets manager, never from code.'],
      c: ['key', 'Everything deployed from Git, secrets from a vault.'],
      o: { note: { t: 'Streams: 3 pods · Connect: 3 workers · notifier: 6 pods · all configs in Git' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the build',
      table: [['Part', 'Key point'], ['Debezium', 'Outbox router, watch WAL'], ['Streams', 'Joins, split() DLQ, EOS v2'], ['Tests', 'TopologyTestDriver + crash sim'], ['Sink', 'id = order_id upserts'], ['Notifier', 'Dedupe by event_id, manual commits']],
      c: ['key', 'Correctness comes from layers: outbox, EOS, idempotent edges.'],
      o: { note: { t: 'Next: harden for production.' } } },
  ],
  code: { title: 'PYTHON · THE PIPELINE WITH CRASHES: AT-LEAST-ONCE VS EXACTLY-ONCE', src: `
import random

CUSTOMERS = {f"c{i}": {"tier": "gold" if i % 5 == 0 else "std"} for i in range(100)}
PRODUCTS = {f"p{i}": {"price": 5.0 + i} for i in range(20)}

def outbox_relay(n, rng):
    """Debezium-like relay: at least once, so some events appear twice."""
    out = []
    for i in range(n):
        ev = {"event_id": f"e{i}", "order_id": f"o{i}", "customer_id": f"c{rng.randrange(100)}",
              "product_id": f"p{rng.randrange(21)}", "qty": rng.randint(1, 3)}   # p20 does not exist
        out.append(ev)
        if rng.random() < 0.01:
            out.append(dict(ev))                      # resent after a relay restart
    return out

def enrich(ev):
    product = PRODUCTS.get(ev["product_id"])
    if product is None:
        raise KeyError("unknown product " + ev["product_id"])
    return {**ev, "tier": CUSTOMERS[ev["customer_id"]]["tier"], "total": product["price"] * ev["qty"]}

def run(mode, seed=42, batch=50, crash_p=0.05):
    rng = random.Random(seed)
    source = outbox_relay(3000, rng)
    output, dlq, committed, seen = [], [], 0, set()   # committed = input offset; seen = dedup store
    while committed < len(source):
        pending, pending_dlq, pending_seen = [], [], set()
        end = min(committed + batch, len(source))
        for ev in source[committed:end]:
            if ev["event_id"] in seen or ev["event_id"] in pending_seen:
                continue                              # duplicate from the relay
            pending_seen.add(ev["event_id"])
            try:
                pending.append(enrich(ev))
            except KeyError as e:
                pending_dlq.append({**ev, "error": str(e)})
        if mode == "at_least_once":
            output += pending                         # produced immediately...
            dlq += pending_dlq
            if rng.random() < crash_p:
                continue                              # ...crash before committing offsets: batch reprocessed
            seen |= pending_seen                      # (in-memory dedup also lost on crash)
            committed = end
        else:                                         # exactly_once_v2: outputs, dedup state, offsets in one txn
            if rng.random() < crash_p:
                continue                              # crash before commit: transaction aborted, nothing visible
            output += pending
            dlq += pending_dlq
            seen |= pending_seen
            committed = end
    sink = {}
    for rec in output:
        sink[rec["order_id"]] = rec                   # idempotent upsert by order_id
    dupes = len(output) - len({r["order_id"] for r in output})
    return len(source), len(output), dupes, len(dlq), len(sink)

for mode in ("at_least_once", "exactly_once_v2"):
    src, out, dupes, dlq, rows = run(mode)
    print(f"{mode:16s} source {src} | enriched {out} (duplicates {dupes}) | DLQ {dlq} | sink rows {rows}")
# The real notifier loop (confluent-kafka):
# c = Consumer({"bootstrap.servers": "...", "group.id": "notifier", "enable.auto.commit": False,
#               "isolation.level": "read_committed", "auto.offset.reset": "earliest"})
# c.subscribe(["orders.enriched"])
# while True:
#     msg = c.poll(1.0)
#     if msg is None or msg.error():
#         continue
#     event = deserializer(msg.value(), ctx)
#     if not already_processed(event["event_id"]):
#         send_email(event)
#         mark_processed(event["event_id"])
#     c.commit(message=msg, asynchronous=False)` },
  quiz: [
    ['Why alert on the Postgres replication slot when using Debezium?', ['Security', 'A stopped connector makes Postgres retain WAL until disk fills', 'For ordering', 'For schemas'], 1, 'WAL growth.'],
    ['What makes the search sink idempotent?', ['EOS', 'Using order_id as the document id (upsert)', 'Compression', 'Retries off'], 1, 'Business key.'],
    ['In the simulation, how many duplicates did exactly_once_v2 produce?', ['138', '36', '0', '147'], 2, 'Atomic commits.'],
  ],
},

'capstone-production': {
  min: 30, ref: 'KDG ch.11–13 (security, administration, monitoring) · Kafka docs: Security §7, Operations §6 · Google SRE book ch.26 (data integrity), ch.32 (production readiness reviews) · course modules 11–13',
  learn: ['Run a production readiness review across durability, security, availability and operability', 'Fix configuration gaps found by the review', 'Plan and run failure drills for each component', 'Set capacity targets and SLOs with alerts and runbooks', 'Prepare go-live and on-call'],
  met: ['Checks passed', 'Gaps', 'Drills'],
  nodes: {
    dur: { x: 160, y: 120, l: 'Durability', i: 'layers', sub: 'RF · ISR · acks', w: 210 },
    sec: { x: 500, y: 120, l: 'Security', i: 'key', sub: 'TLS · SASL · ACLs', w: 210 },
    av: { x: 840, y: 120, l: 'Availability', i: 'server', sub: 'zones · standbys', w: 210 },
    ops: { x: 330, y: 290, l: 'Operability', i: 'chart', sub: 'alerts · runbooks', w: 220 },
    cap: { x: 680, y: 290, l: 'Capacity', i: 'gear', sub: 'load · quotas', w: 210 },
    note: { k: 'text', x: 500, y: 450, w: 820, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'PRR', h: 'A production readiness review',
      p: ['Before go-live, review the pipeline against explicit criteria in five areas: **durability** (no data loss), **security**, **availability**, **operability** (can on-call run it?) and **capacity**. The script below encodes 21 checks for ShopFlow: **15 pass, 6 fail**.', 'A review with written criteria beats a meeting with opinions.'],
      c: ['key', 'Readiness is a checklist with evidence, not a feeling.'],
      show: ['dur', 'sec', 'av', 'ops', 'cap', 'note'], o: { note: { t: 'readiness: 15/21 checks passed → 6 gaps to fix before go-live' } }, m: ['15/21', '6', '–'] },
    { tag: 'CONCEPT', n: 'Durability', h: 'Durability gaps',
      p: ['Topics need RF 3 and **min.insync.replicas=2**; producers need `acks=all` with idempotence. The review found `orders.enriched` with **min ISR 1**: an acknowledged write could live on one broker only and be lost with it. Fix it in the topic definition in Git.', 'Also confirm `unclean.leader.election.enable=false` (default) so an out-of-sync replica never becomes leader.'],
      c: ['warn', 'min.insync.replicas=1 with acks=all is only as durable as one disk.'],
      o: { dur: { s: 'bad', sub: 'orders.enriched min ISR 1' } }, m: ['15/21', 'min ISR', '–'] },
    { tag: 'CONCEPT', n: 'Security', h: 'Security',
      p: ['Listeners use **SASL_SSL** (SCRAM or OIDC) with TLS everywhere, the **StandardAuthorizer** with `allow.everyone.if.no.acl.found=false`, one principal per service and least-privilege ACLs from Git: Debezium writes orders.events, Streams uses prefixed ACLs on its application.id, the notifier reads orders.enriched with its group.', 'Secrets from a vault; PII in orders encrypted or minimised; DLQs restricted.'],
      c: ['tip', 'One principal per service, prefixed ACLs, secrets from a vault.'],
      o: { sec: { s: 'good', sub: 'SASL_SSL · ACLs in Git ✓' } } },
    { tag: 'CONCEPT', n: 'Availability', h: 'Availability gaps',
      p: ['Brokers span three zones with `broker.rack`; Streams instances run in three zones. The review found **num.standby.replicas=0**: after an instance dies, its tasks must rebuild state from changelogs, taking minutes for large stores. Set **1** so a warm copy takes over in seconds.', 'Also: Connect workers ≥ 3, notifier instances spread across zones.'],
      c: ['warn', 'No standbys = minutes of state restoration after each failure.'],
      o: { av: { s: 'bad', sub: 'standbys 0 → 1' } }, m: ['15/21', 'standbys', '–'] },
    { tag: 'CONCEPT', n: 'Operability', h: 'Operability gaps',
      p: ['Alerts exist for offline partitions, under-min-ISR, consumer time lag and DLQ arrivals, but **not for Debezium replication slot lag**, which can fill the Postgres disk. Only 3 runbooks cover 4 alerts, and the last DR drill was **200 days** ago (target: every 90).', 'Add the alert, write the missing runbook, schedule a drill.'],
      c: ['key', 'Every alert gets a runbook; every quarter gets a drill.'],
      o: { ops: { s: 'bad', sub: 'slot alert · runbook · drill' } }, m: ['15/21', '3 ops gaps', '–'] },
    { tag: 'CONCEPT', n: 'Capacity', h: 'Capacity and SLOs',
      p: ['Set SLOs from the requirements: 99.9% of orders searchable within 2 s; zero lost orders. Load-test at 3× peak with one broker and one Streams instance down. The review found **no default client quotas**: a runaway client could starve the pipeline. Add a `<default>` user quota and explicit quotas for known heavy clients.', 'Track headroom monthly: broker disk, network, Streams CPU, consumer lag trends.'],
      c: ['tip', 'SLOs from requirements; load tests with failures; quotas by default.'],
      o: { cap: { s: 'bad', sub: 'no default quota' } }, m: ['15/21', 'quotas', '–'] },
    { tag: 'EXAMPLE', n: 'Drills', h: 'Failure drills',
      table: [['Drill', 'Expected', 'Measure'], ['Kill a broker', 'Leaders move, no loss, URP recovers', 'Produce errors, recovery time'], ['Kill a Streams instance', 'Standby takes over', 'Lag spike, takeover seconds'], ['Stop Debezium 10 min', 'WAL grows, catches up', 'Slot lag, catch-up time'], ['Poison record', 'Goes to DLQ, alert fires', 'Alert latency'], ['Zone outage', 'Cluster available', 'SLO impact'], ['Region DR', 'Failover per runbook', 'RPO, RTO']],
      p: ['Run drills in staging first, then production during business hours with the team watching.'],
      c: ['key', 'If you have not broken it on purpose, you do not know how it breaks.'],
      o: { note: { t: 'drills: broker · Streams instance · Debezium · poison pill · zone · region' } }, m: ['21/21 after fixes', '0', '6 planned'] },
    { tag: 'CONCEPT', n: 'Data integrity', h: 'Data integrity checks',
      p: ['Monitor that numbers add up: orders committed in Postgres per hour = events in orders.events = enriched + DLQ = documents in search. A small **reconciliation job** comparing counts (or checksums) per hour catches silent loss that no infrastructure metric shows.', 'Alert on mismatches above a tiny threshold, and investigate every one.'],
      c: ['key', 'Reconcile counts end to end: the only proof of “no lost orders”.'],
      o: { note: { t: 'hourly: postgres 7,200,000 = orders.events 7,200,000 = enriched 7,199,640 + DLQ 360 = search 7,199,640' } } },
    { tag: 'TRADE-OFF', n: 'Go-live', h: 'Trade-off: how to go live',
      table: [['Approach', 'Pros', 'Cons'], ['Big bang', 'Simple', 'All risk at once'], ['Shadow mode', 'Real traffic, no effect', 'Double running'], ['Gradual by tenant/region', 'Limited blast radius', 'Longer migration'], ['Feature flag per consumer', 'Fast rollback', 'Flag management']],
      p: ['ShopFlow runs the new pipeline in shadow mode for a week, compares outputs with the old system, then switches consumers one by one.'],
      c: ['tip', 'Shadow first, compare, then switch gradually.'] },
    { tag: 'OPERATE', n: 'On-call', h: 'On-call readiness',
      p: ['Before go-live: on-call rotation trained on the runbooks, dashboards linked from alerts, escalation paths to platform and application teams, and a game day where on-call handles injected failures.', 'After go-live: weekly review of alerts and incidents for the first month, then monthly.'],
      c: ['key', 'People are part of the system: train them before launch.'],
      o: { ops: { s: 'good', sub: 'rotation trained · game day done' }, dur: { s: 'good', sub: 'min ISR 2 everywhere' }, av: { s: 'good', sub: 'standbys 1' }, cap: { s: 'good', sub: 'default quota set' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: production hardening',
      table: [['Area', 'Fixed'], ['Durability', 'min ISR 2 on orders.enriched'], ['Availability', 'Standby replicas'], ['Operability', 'Slot alert, runbook, DR drill'], ['Capacity', 'Default quotas'], ['Integrity', 'Hourly reconciliation'], ['People', 'Trained on-call']],
      c: ['key', 'Ready = reviewed, drilled, monitored, staffed.'],
      o: { note: { t: 'Next: interview questions and troubleshooting.' } } },
  ],
  code: { title: 'PYTHON · A PRODUCTION READINESS REVIEW AS CODE', src: `
# Production readiness review for the ShopFlow pipeline
config = {
    "topics": {"orders.events": {"rf": 3, "min.insync.replicas": 2, "partitions": 24},
               "orders.enriched": {"rf": 3, "min.insync.replicas": 1, "partitions": 24},
               "payments.events": {"rf": 3, "min.insync.replicas": 2, "partitions": 24}},
    "producers": {"debezium": {"acks": "all", "enable.idempotence": True},
                  "enrichment": {"acks": "all", "enable.idempotence": True}},
    "consumers": {"notifier": {"enable.auto.commit": False, "isolation.level": "read_committed"}},
    "security": {"listener": "SASL_SSL", "authorizer": True, "acls_as_code": True},
    "streams": {"processing.guarantee": "exactly_once_v2", "num.standby.replicas": 0},
    "ops": {"alerts": ["offline", "under_min_isr", "consumer_lag_time", "dlq_arrivals"],
            "runbooks": 3, "dr_drill_days_ago": 200, "quotas_default": False},
}

checks = []
def check(area, ok, msg):
    checks.append((area, ok, msg))

for name, t in config["topics"].items():
    check("durability", t["rf"] >= 3, f"{name} RF {t['rf']}")
    check("durability", t["min.insync.replicas"] >= 2, f"{name} min.insync.replicas={t['min.insync.replicas']}")
for name, p in config["producers"].items():
    check("durability", p["acks"] == "all" and p["enable.idempotence"], f"producer {name} acks=all + idempotence")
for name, c in config["consumers"].items():
    check("correctness", not c["enable.auto.commit"], f"consumer {name} commits after processing")
s = config["security"]
check("security", s["listener"] == "SASL_SSL", f"listener {s['listener']}")
check("security", s["authorizer"] and s["acls_as_code"], "authorizer on, ACLs in Git")
st = config["streams"]
check("correctness", st["processing.guarantee"] == "exactly_once_v2", "Streams exactly_once_v2")
check("availability", st["num.standby.replicas"] >= 1, f"Streams standbys={st['num.standby.replicas']}")
o = config["ops"]
for alert in ("offline", "under_min_isr", "consumer_lag_time", "dlq_arrivals", "replication_slot_lag"):
    check("operability", alert in o["alerts"], f"alert: {alert}")
check("operability", o["runbooks"] >= len(o["alerts"]), f"runbooks {o['runbooks']} for {len(o['alerts'])} alerts")
check("operability", o["dr_drill_days_ago"] <= 90, f"last DR drill {o['dr_drill_days_ago']} days ago")
check("operability", o["quotas_default"], "default client quotas")

passed = sum(ok for _, ok, _ in checks)
print(f"readiness: {passed}/{len(checks)} checks passed")
for area, ok, msg in checks:
    if not ok:
        print(f"  FIX [{area}] {msg}")` },
  quiz: [
    ['Why is min.insync.replicas=1 a durability gap with acks=all?', ['It is slower', 'An acknowledged write may exist on only one broker', 'It disables idempotence', 'It breaks ACLs'], 1, 'One copy.'],
    ['What do standby replicas improve?', ['Throughput', 'Failover time of Streams state', 'Security', 'Compression'], 1, 'Warm state.'],
    ['What proves “no lost orders” end to end?', ['Broker uptime', 'Reconciling counts across stages', 'CPU graphs', 'Consumer group count'], 1, 'Data integrity.'],
  ],
},

'kafka-interview': {
  min: 30, ref: 'KDG ch.1–7, 10–13 · DEDS ch.4–6 · DDIA ch.5, 9, 11 · Kafka docs: Design §4, Operations §6 · KIP-98, KIP-429, KIP-848 · course modules 1–14',
  learn: ['Answer core Kafka interview questions with precise mechanisms', 'Explain delivery semantics and durability trade-offs crisply', 'Troubleshoot lag, rebalances, duplicates and data loss methodically', 'Structure a Kafka system design answer', 'Avoid common misconceptions interviewers probe'],
  met: ['Findings', 'Area', 'Questions'],
  nodes: {
    sym: { x: 150, y: 140, l: 'Symptom', i: 'flag', sub: 'what is observed', w: 200 },
    mtr: { x: 400, y: 140, l: 'Metrics', i: 'chart', sub: 'lag · rebalances', w: 200 },
    cause: { x: 650, y: 140, l: 'Cause', i: 'gear', sub: 'mechanism', w: 200 },
    fix: { x: 880, y: 140, l: 'Fix', i: 'check', sub: 'config · design', w: 180 },
    q: { k: 'chips', x: 500, y: 300, w: 820, l: 'INTERVIEW AREAS', c: ['Partitions', 'Delivery', 'Durability', 'Groups', 'Streams', 'Design'] },
    note: { k: 'text', x: 500, y: 450, w: 820, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Method', h: 'Answer with mechanisms',
      p: ['Strong Kafka answers name the **mechanism**, not just the outcome: not “Kafka is durable” but “a write is acknowledged with `acks=all` once every in-sync replica has it, and `min.insync.replicas=2` refuses writes when fewer replicas are in sync”.', 'For troubleshooting, go **symptom → metrics → cause → fix**. The helper below encodes six such rules and finds **6 issues** across three services.'],
      c: ['key', 'Name the mechanism and the config that controls it.'],
      show: ['sym', 'mtr', 'cause', 'fix', 'q', 'note'], f: [['sym', 'mtr', 'go', 'look'], ['mtr', 'cause', 'go', 'explain'], ['cause', 'fix', 'go', 'change']],
      o: { note: { t: 'diagnose: orders-notifier 1 · fraud-scorer 3 · legacy-audit 2 → 6 findings' } }, m: ['6', '–', '0'] },
    { tag: 'CONCEPT', n: 'Partitions', h: 'Partitions, keys and ordering',
      p: ['Ordering is guaranteed **per partition** only. Records with the same key go to the same partition (murmur2 hash of the key modulo the partition count), so per-key order holds — until partitions are added, which remaps keys.', 'Parallelism: a consumer group uses at most one consumer per partition. Producers with idempotence keep order with up to 5 in-flight requests.'],
      c: ['warn', 'Classic trap: “Kafka guarantees order” — only within a partition.'],
      o: { q: { hl: 'Partitions' }, note: { t: 'Q: how do you keep all events of an order in sequence? → key by order_id, never change partition count casually' } }, m: ['6', 'partitions', '1'] },
    { tag: 'CONCEPT', n: 'Delivery', h: 'Delivery semantics',
      p: ['**At most once**: commit before processing. **At least once**: process, then commit — duplicates on crash. **Exactly once**: idempotent producer (PID + sequence numbers) plus transactions (KIP-98) that atomically write outputs and consumer offsets; readers use `read_committed`.', 'EOS covers Kafka-to-Kafka. External side effects need idempotent sinks or dedup by event id.'],
      c: ['key', 'Exactly-once ends at Kafka’s boundary; beyond it, use idempotence.'],
      o: { q: { hl: 'Delivery' }, note: { t: 'Q: is exactly-once real? → yes for read-process-write inside Kafka; sinks need upserts or dedup' } }, m: ['6', 'delivery', '2'] },
    { tag: 'CONCEPT', n: 'Durability', h: 'Durability and replication',
      p: ['Each partition has a leader and followers; the **ISR** is the set of replicas caught up within `replica.lag.time.max.ms`. With `acks=all` and **RF 3, min ISR 2**, one broker can fail without losing acknowledged writes or availability. The high watermark marks what consumers may read.', 'Unclean leader election trades data loss for availability; it is off by default.'],
      c: ['tip', 'RF 3 · min ISR 2 · acks=all · unclean off: the durable default set.'],
      o: { q: { hl: 'Durability' } }, m: ['6', 'durability', '3'] },
    { tag: 'CONCEPT', n: 'Groups', h: 'Consumer groups and rebalancing',
      p: ['A group coordinator assigns partitions to members. Rebalances happen when members join, leave, or miss `max.poll.interval.ms` (processing too slow) or `session.timeout.ms` (heartbeats). The **cooperative** assignor (KIP-429) moves only changed partitions; static membership avoids rebalances on restarts; KIP-848 moves assignment to the broker.', 'Commit offsets after processing; on revoke, commit what is done.'],
      c: ['warn', 'Slow processing in the poll loop is the top cause of rebalance storms.'],
      o: { q: { hl: 'Groups' } }, m: ['6', 'groups', '4'] },
    { tag: 'EXAMPLE', n: 'Lag', h: 'Troubleshooting: consumer lag',
      p: ['orders-notifier: lag rises on **all** partitions evenly and each poll returns a full batch — the consumers are simply too slow. Measure time per record, scale consumers up to the partition count, batch external calls.', 'fraud-scorer: lag on **a few** partitions (skew 6×) points to hot keys or one stuck consumer.'],
      c: ['tip', 'Even lag → capacity. Skewed lag → keys or one bad consumer.'],
      o: { sym: { s: 'warn', sub: 'lag growing' }, mtr: { sub: 'skew 1.1 vs 6.0' }, cause: { sub: 'slow vs hot keys' }, note: { t: 'orders-notifier: too slow · fraud-scorer: hot keys or stuck consumer' } }, m: ['2', 'lag', '5'] },
    { tag: 'EXAMPLE', n: 'Rebalances', h: 'Troubleshooting: rebalances and duplicates',
      p: ['fraud-scorer also rebalances **6 times an hour** and produced **310 duplicates**. Each rebalance revokes partitions; records processed but not committed are redelivered to the new owner.', 'Fix the cause (processing under `max.poll.interval.ms`, no OOM restarts), add static membership and the cooperative assignor, and make output idempotent or use exactly_once_v2.'],
      c: ['key', 'Rebalances + at-least-once = duplicates. Fix both sides.'],
      o: { sym: { s: 'bad', sub: 'rebalances · duplicates' }, cause: { sub: 'poll interval exceeded' }, fix: { s: 'good', sub: 'static + cooperative' } }, m: ['4', 'rebalances', '6'] },
    { tag: 'EXAMPLE', n: 'Data loss', h: 'Troubleshooting: lost data',
      p: ['legacy-audit lost **42** acknowledged records. Its producers use `acks=1` and the topic has min ISR 1: the leader acknowledged and then failed before followers copied the data. Its produce p99 of **320 ms** also suggests a saturated broker.', 'Fix: `acks=all` with idempotence, min ISR 2, check broker request-handler idle ratio, disks and under-replicated partitions.'],
      c: ['warn', 'acks=1 means “one broker has it” — until that broker dies.'],
      o: { sym: { s: 'bad', sub: '42 lost · p99 320 ms' }, cause: { sub: 'acks=1 · min ISR 1' }, fix: { sub: 'acks=all · min ISR 2' } }, m: ['6', 'data loss', '7'] },
    { tag: 'TRADE-OFF', n: 'Tuning', h: 'Trade-off: throughput vs latency',
      table: [['Setting', 'Higher value', 'Cost'], ['linger.ms', 'Bigger batches, more throughput', 'Added latency'], ['batch.size', 'Fewer requests', 'Memory'], ['compression (lz4/zstd)', 'Less network and disk', 'CPU'], ['fetch.min.bytes', 'Fewer fetches', 'Consumer latency'], ['partitions', 'More parallelism', 'Metadata, failover time']],
      p: ['Interviewers like candidates who state which way each knob moves and why.'],
      c: ['tip', 'Every knob trades something: say what.'],
      o: { q: { hl: 'Streams' }, note: { t: 'Q: how would you raise producer throughput? → linger.ms 5–20, batch.size up, lz4/zstd, idempotence on' } }, m: ['6', 'tuning', '8'] },
    { tag: 'CONCEPT', n: 'Design', h: 'Structuring a design answer',
      p: ['1) Requirements and numbers (volume, latency, retention, guarantees). 2) Events, owners, keys and partition counts. 3) Producers (outbox/CDC), processing (Streams or consumers), sinks. 4) Schemas and evolution. 5) Guarantees and failure handling (DLQ, idempotence, EOS). 6) Operations: monitoring, scaling, multi-region.', 'Close with trade-offs and what you would revisit.'],
      c: ['key', 'Requirements → events and keys → flow → guarantees → operations.'],
      o: { q: { hl: 'Design' }, note: { t: 'capstone recap: outbox → orders.events → Streams (EOS) → orders.enriched → idempotent sinks' } }, m: ['6', 'design', '9'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: interview checklist',
      table: [['Topic', 'Say this'], ['Ordering', 'Per partition, by key'], ['Durability', 'RF 3, min ISR 2, acks=all'], ['Exactly-once', 'Idempotence + transactions, read_committed'], ['Lag', 'Even = capacity, skewed = keys'], ['Rebalances', 'Poll interval, static, cooperative'], ['Design', 'Requirements first, then keys']],
      c: ['key', 'Mechanism, config, trade-off — every time.'],
      o: { sym: { s: 'good' }, cause: { s: 'good' }, fix: { s: 'good' }, note: { t: 'Course complete: from a single log to a production pipeline.' } }, m: ['6', 'all', '10'] },
  ],
  code: { title: 'PYTHON · A KAFKA TROUBLESHOOTING HELPER', src: `
# A troubleshooting helper: symptoms and metrics -> likely causes and next checks
RULES = [
    ("lag growing on all partitions",
     lambda m: m["lag_trend"] > 0 and m["lag_skew"] < 2 and m["records_per_poll"] >= m["max_poll_records"] * 0.9,
     "consumers too slow for input rate",
     ["processing time per record", "add consumers up to partition count", "batch external calls"]),
    ("lag on a few partitions only",
     lambda m: m["lag_trend"] > 0 and m["lag_skew"] >= 2,
     "hot keys or a stuck consumer",
     ["per-partition input rate", "key distribution", "thread dumps of the slow consumer"]),
    ("frequent rebalances",
     lambda m: m["rebalances_per_hour"] > 2,
     "processing exceeds max.poll.interval.ms or instances restart",
     ["poll interval vs processing time", "pod restarts / OOM", "static membership + cooperative assignor"]),
    ("duplicates downstream",
     lambda m: m["duplicates"] > 0 and not m["eos"],
     "at-least-once redelivery after crashes or rebalances",
     ["commit after processing", "idempotent sink keys", "exactly_once_v2 or dedup by event id"]),
    ("acknowledged data lost",
     lambda m: m["lost"] > 0 and (m["acks"] != "all" or m["min_isr"] < 2 or m["unclean"]),
     "weak durability settings",
     ["acks=all + idempotence", "min.insync.replicas=2", "unclean.leader.election.enable=false"]),
    ("produce latency spikes",
     lambda m: m["produce_p99_ms"] > 200,
     "broker saturation or ISR shrinking",
     ["request handler idle %", "disk and network utilisation", "under-replicated partitions"]),
]

incidents = {
    "orders-notifier": {"lag_trend": 1, "lag_skew": 1.1, "records_per_poll": 500, "max_poll_records": 500,
                        "rebalances_per_hour": 0, "duplicates": 0, "eos": False, "lost": 0,
                        "acks": "all", "min_isr": 2, "unclean": False, "produce_p99_ms": 40},
    "fraud-scorer":    {"lag_trend": 1, "lag_skew": 6.0, "records_per_poll": 120, "max_poll_records": 500,
                        "rebalances_per_hour": 6, "duplicates": 310, "eos": False, "lost": 0,
                        "acks": "all", "min_isr": 2, "unclean": False, "produce_p99_ms": 55},
    "legacy-audit":    {"lag_trend": 0, "lag_skew": 1.0, "records_per_poll": 80, "max_poll_records": 500,
                        "rebalances_per_hour": 0, "duplicates": 0, "eos": False, "lost": 42,
                        "acks": "1", "min_isr": 1, "unclean": False, "produce_p99_ms": 320},
}

total = 0
for name, m in incidents.items():
    hits = [(s, cause, checks) for s, test, cause, checks in RULES if test(m)]
    total += len(hits)
    print(f"{name}: {len(hits)} finding(s)")
    for symptom, cause, checks in hits:
        print(f"  {symptom} -> {cause}")
        print(f"     check: {'; '.join(checks)}")
print(f"total findings: {total}")` },
  quiz: [
    ['Kafka guarantees ordering…', ['Across a topic', 'Within a partition', 'Across a cluster', 'Never'], 1, 'Per partition.'],
    ['Lag growing evenly on all partitions usually means…', ['Hot keys', 'Consumers lack capacity', 'Data loss', 'Schema errors'], 1, 'Capacity.'],
    ['Which settings prevent losing acknowledged writes?', ['acks=1, min ISR 1', 'acks=all, min ISR 2, RF 3', 'acks=0', 'linger.ms=0'], 1, 'Durable set.'],
  ],
},
};
