// Module 14 · Event-Driven Patterns (DEDS, DDIA ch.11–12). Original text; books cited as further reading.
export default {
'event-driven': {
  min: 24, ref: 'DEDS ch.1–3, 5 (event-driven microservices, event types) · Fowler, “What do you mean by Event-Driven?” (2017) · DDIA ch.11 · Hohpe & Woolf, Enterprise Integration Patterns (event/command/document messages) · KDG ch.1',
  learn: ['Distinguish events, commands and queries', 'Compare event notification with event-carried state transfer', 'Design events: naming, keys, schemas and granularity', 'Compare choreography with orchestration', 'Recognise the costs of event-driven systems'],
  met: ['Style', 'Topic bytes', 'Callbacks'],
  nodes: {
    ord: { x: 140, y: 200, l: 'Order service', i: 'server', sub: 'owns orders', w: 200 },
    k: { x: 470, y: 200, l: 'orders.events', i: 'layers', sub: 'Kafka topic', w: 210 },
    sh: { x: 820, y: 100, l: 'Shipping', i: 'server', sub: 'consumer', w: 180 },
    bi: { x: 820, y: 210, l: 'Billing', i: 'server', sub: 'consumer', w: 180 },
    em: { x: 820, y: 320, l: 'Email', i: 'server', sub: 'consumer', w: 180 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Kinds', h: 'Events, commands and queries',
      p: ['An **event** states a fact that happened, named in the past tense: `OrderPlaced`. The producer does not know or care who reacts. A **command** asks a specific receiver to do something: `ChargeCard`; it can be refused. A **query** asks for data and expects an answer.', 'Kafka topics carry events naturally; commands over Kafka work too, but they reintroduce coupling between sender and receiver.'],
      c: ['key', 'Events: facts, past tense, no expectations. Commands: requests to one receiver.'],
      show: ['ord', 'k', 'sh', 'bi', 'em', 'note'], f: [['ord', 'k', 'acc2', 'OrderPlaced'], ['k', 'sh', 'acc2', ''], ['k', 'bi', 'acc2', ''], ['k', 'em', 'acc2', '']], o: { note: { t: 'OrderPlaced (event) · ChargeCard (command) · GetOrder (query)' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Decoupling', h: 'What events decouple',
      p: ['With events the order service publishes once and any number of services react, now or later: adding a consumer needs no change to the producer. Consumers can be down without blocking the producer, and Kafka’s retention lets new consumers replay history.', 'Coupling does not disappear: it moves into the **event contract** (schema and meaning), which must be designed and evolved carefully.'],
      c: ['tip', 'Events decouple in time and in knowledge; schemas become the contract.'],
      o: { k: { s: 'good', sub: 'retained 7 days' } } },
    { tag: 'CONCEPT', n: 'Notification', h: 'Event notification',
      p: ['A **notification** carries only an identifier: `{"type": "OrderPlaced", "order_id": 42}`. Consumers that need details call the order service back.', 'Events are tiny, but every consumer depends on the order API at processing time. In the simulation 3 consumers × 10,000 orders make **30,000 callbacks**, and 1,518 fail while the API is briefly unavailable.'],
      c: ['warn', 'Notifications reintroduce runtime coupling through callbacks.'],
      f: [['sh', 'ord', 'warn', 'GET /orders/42'], ['bi', 'ord', 'warn', ''], ['em', 'ord', 'warn', '']], o: { ord: { s: 'warn', sub: '30,000 callbacks' } }, m: ['notification', '1.2 MB', '30,000'] },
    { tag: 'CONCEPT', n: 'State transfer', h: 'Event-carried state transfer',
      p: ['With **event-carried state transfer** the event contains the data consumers need: items, totals, customer, address. Consumers keep their own local copy of what they need and never call back.', 'Events are larger (14 MB instead of 1.2 MB here) and data is duplicated across services, but each service keeps working when others are down.'],
      c: ['key', 'Carry the state: consumers become autonomous.'],
      f: [['k', 'sh', 'good', 'full order'], ['k', 'bi', 'good', 'full order'], ['k', 'em', 'good', 'full order']], o: { ord: { s: 'good', sub: '0 callbacks' } }, m: ['state transfer', '14 MB', '0'] },
    { tag: 'CONCEPT', n: 'Design', h: 'Designing events',
      p: ['**Name** events in business language and past tense. **Key** them by the entity whose order matters (`order_id`) so all events of one order land in one partition. Use a **schema** (Avro, Protobuf, JSON Schema) with compatibility rules.', 'Choose **granularity**: fine-grained events (`ItemAdded`) express intent; coarse snapshots (`OrderUpdated` with full state) are easy to consume. Many systems publish both: intent events for workflows, state topics (often compacted) for consumers that want current state.'],
      c: ['tip', 'Key by entity, schema everything, publish intent and state.'],
      o: { note: { t: 'key=order-42 · value: OrderPlaced {order_id, customer_id, items[], total, placed_at} · schema v3' } } },
    { tag: 'CONCEPT', n: 'Choreography', h: 'Choreography',
      p: ['In **choreography** each service reacts to events and emits its own: fraud listens to `OrderPlaced` and emits `OrderApproved`; billing, shipping and email react to that. No one coordinates; the workflow emerges from subscriptions.', 'Easy to extend and highly decoupled, but the end-to-end flow lives nowhere in code: understanding, monitoring and changing it requires tracing events across services.'],
      c: ['warn', 'Choreography hides the workflow: invest in tracing and documentation.'],
      f: [['ord', 'k', 'acc2', 'OrderPlaced'], ['k', 'bi', 'acc2', 'OrderApproved']], o: { note: { t: 'OrderPlaced → fraud → OrderApproved → billing, shipping, email' } }, m: ['choreography', '–', '–'] },
    { tag: 'CONCEPT', n: 'Orchestration', h: 'Orchestration',
      p: ['In **orchestration** one service (the orchestrator) owns the workflow and sends commands: “check fraud”, “charge”, “ship”, “email”, waiting for replies (often over Kafka topics too). The flow is explicit and visible in one place; adding a fraud step changes only the orchestrator.', 'Cost: the orchestrator is a central dependency, and services are coupled to its commands. Sagas (lesson 5) use both styles.'],
      c: ['tip', 'Orchestration makes complex workflows explicit.'],
      o: { ord: { sub: 'orchestrator' }, note: { t: 'orchestrator → fraud, billing, shipping, email (commands) · replies as events' } }, m: ['orchestration', '–', '–'] },
    { tag: 'TRADE-OFF', n: 'Compare', h: 'Trade-off: which style?',
      table: [['Aspect', 'Choreography', 'Orchestration'], ['Coupling', 'Low (events)', 'Medium (commands)'], ['Visibility of flow', 'Low', 'High'], ['Adding a reaction', 'New subscriber', 'Change orchestrator'], ['Changing order of steps', 'Many services', 'One service'], ['Failure handling', 'Distributed', 'Central']],
      p: ['Choreography suits broad reactions to business facts; orchestration suits multi-step processes with strict order and compensation.'],
      c: ['key', 'Choreograph reactions; orchestrate processes.'] },
    { tag: 'CONCEPT', n: 'Costs', h: 'The costs of event-driven systems',
      p: ['**Eventual consistency**: consumers see changes later; UIs must cope. **Duplicates and ordering**: at-least-once delivery means idempotent consumers; ordering only within a partition. **Schema evolution** across teams. **Observability**: following a request across asynchronous hops needs trace propagation in headers (OpenTelemetry).', 'These costs are worth paying for decoupling and scalability, but they must be designed for from the start.'],
      c: ['warn', 'Plan for eventual consistency, idempotence and tracing up front.'],
      o: { note: { t: 'traceparent header propagated through producers and consumers' } } },
    { tag: 'EXAMPLE', n: 'Measure', h: 'The numbers side by side',
      p: ['The script compares both styles for 10,000 orders and 3 consumers: notifications use 1.2 MB of topic space but 30,000 callbacks (1,518 failed); state transfer uses 14 MB and no callbacks.', 'Kafka storage is cheap compared with runtime coupling: most event-driven systems default to carrying state.'],
      c: ['tip', 'Storage is cheaper than synchronous dependencies.'],
      o: { note: { t: 'notification: 1.2 MB + 30,000 calls · state transfer: 14 MB + 0 calls' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: event-driven architecture',
      table: [['Idea', 'Takeaway'], ['Event', 'Fact, past tense'], ['Command', 'Request to one receiver'], ['Notification', 'Small, needs callbacks'], ['State transfer', 'Self-contained, autonomous consumers'], ['Choreography', 'Decoupled, implicit flow'], ['Orchestration', 'Explicit flow, central coordinator']],
      c: ['key', 'Events are contracts; design them like APIs.'],
      o: { note: { t: 'Next: publishing events reliably with the outbox.' } } },
  ],
  code: { title: 'PYTHON · NOTIFICATION VS STATE TRANSFER, CHOREOGRAPHY VS ORCHESTRATION', src: `
import random

random.seed(7)
consumers = ["shipping", "billing", "email"]
orders = 10_000
api_up = [random.random() > 0.05 for _ in range(orders)]   # order API unavailable 5% of the time

# Style 1: event notification -- {"type": "OrderPlaced", "order_id": 42}; consumers call back for details
notif_bytes = 120
callbacks = orders * len(consumers)
failed = sum(1 for up in api_up if not up) * len(consumers)    # each consumer hits the outage
print(f"notification   : {orders * notif_bytes / 1e6:5.1f} MB on the topic, {callbacks} API callbacks, "
      f"{failed} callbacks failed during API outages")

# Style 2: event-carried state transfer -- the event holds everything consumers need
ecst_bytes = 1_400
print(f"state transfer : {orders * ecst_bytes / 1e6:5.1f} MB on the topic, 0 API callbacks, 0 failures")

# Coupling: who must change when a new step (fraud check) is added?
choreography = {"OrderPlaced": ["fraud"], "OrderApproved": ["billing", "shipping", "email"]}
orchestration = {"order-orchestrator": ["fraud", "billing", "shipping", "email"]}
print("choreography : services react to events; adding fraud = new subscriber + new OrderApproved event")
print("orchestration: one orchestrator sends commands; adding fraud = change the orchestrator only")
print("event subscribers per event:", {k: len(v) for k, v in choreography.items()})
print("orchestrator commands:", orchestration["order-orchestrator"])` },
  quiz: [
    ['Which is an event?', ['ChargeCard', 'OrderPlaced', 'GetOrder', 'ShipNow'], 1, 'Past-tense fact.'],
    ['Main drawback of event notification?', ['Large events', 'Consumers must call back the producer’s API', 'No ordering', 'No schemas'], 1, 'Runtime coupling.'],
    ['Which style keeps the workflow explicit in one place?', ['Choreography', 'Orchestration', 'Notification', 'Compaction'], 1, 'Orchestrator.'],
  ],
},

'outbox': {
  min: 26, ref: 'Richardson, Microservices Patterns ch.3 (Transactional outbox, polling publisher, transaction log tailing) · Debezium docs: Outbox Event Router SMT · DEDS ch.4 (data liberation) · DDIA ch.11 (change data capture) · KDG ch.9',
  learn: ['Explain the dual-write problem and its failure modes', 'Implement the transactional outbox pattern', 'Relay outbox rows with a poller or with CDC (Debezium Outbox Event Router)', 'Preserve per-aggregate ordering and handle duplicates', 'Compare the outbox with alternatives such as listen-to-yourself'],
  met: ['Orders in DB', 'Events published', 'Lost'],
  nodes: {
    svc: { x: 140, y: 200, l: 'Order service', i: 'server', sub: 'place_order()', w: 200 },
    db: { k: 'db', x: 470, y: 120, l: 'Database', sub: 'orders', w: 220 },
    ob: { k: 'db', x: 470, y: 300, l: 'outbox table', sub: 'same database', w: 220 },
    rel: { x: 780, y: 300, l: 'Relay', i: 'route', sub: 'poller / Debezium', w: 200 },
    k: { x: 780, y: 120, l: 'Kafka', i: 'layers', sub: 'orders.events', w: 200 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Dual write', h: 'The dual-write problem',
      p: ['A service must update its database **and** publish an event. Doing both directly is a **dual write**: two systems, no shared transaction. If the process crashes after the database commit and before the send, the order exists but no event is ever published; if it sends first and the commit fails, consumers act on an order that does not exist.', 'In the simulation 2,000 orders with a 1% crash chance lose **8 events** silently.'],
      c: ['warn', 'Dual writes guarantee eventual inconsistency, not eventual consistency.'],
      show: ['svc', 'db', 'k', 'note'], f: [['svc', 'db', 'good', 'COMMIT'], ['svc', 'k', 'bad', 'crash before send']], o: { k: { s: 'bad', sub: '1,992 events' }, note: { t: '2,000 orders · 1,992 events · 8 consumers will never hear about' } }, m: ['2,000', '1,992', '8'] },
    { tag: 'CONCEPT', n: 'Why not', h: 'Why the obvious fixes fail',
      p: ['Retrying the send helps only while the process lives; a crash loses the retry. Sending inside the database transaction (before commit) publishes events for transactions that may still roll back. Kafka transactions cover Kafka only: they cannot include a relational database commit. Distributed two-phase commit (XA) is not supported by Kafka and is fragile anyway.', 'We need **one** atomic write, followed by reliable asynchronous delivery.'],
      c: ['key', 'Make it one write: the database transaction.'] },
    { tag: 'CONCEPT', n: 'Outbox', h: 'The transactional outbox',
      p: ['Write the business change **and** an event row into an **outbox table** in the **same local transaction**. Either both commit or neither does. The event row holds an id, the aggregate type and id (the key), the event type and the payload.', 'Publishing is now a separate, retryable step that reads committed outbox rows.'],
      c: ['key', 'State and event commit atomically in one database transaction.'],
      add: ['ob'], f: [['svc', 'db', 'good', 'INSERT order'], ['svc', 'ob', 'good', 'INSERT event']], o: { ob: { s: 'good', sub: '2,000 rows · same transaction' }, note: { t: 'BEGIN; INSERT INTO orders …; INSERT INTO outbox (event_id, aggregate_id, type, payload) …; COMMIT;' } }, m: ['2,000', '–', '–'] },
    { tag: 'CONCEPT', n: 'Poller', h: 'Relay option 1: polling publisher',
      p: ['A relay process polls `SELECT … FROM outbox WHERE published = 0 ORDER BY seq LIMIT 100`, produces each row to Kafka (keyed by aggregate id) and marks it published (or deletes it).', 'Simple and database-agnostic, but polling adds latency and load, and ordering requires a single relay per partition of the outbox, or careful locking.'],
      c: ['tip', 'Polling: simple; tune interval and batch size; mind the load.'],
      add: ['rel'], f: [['ob', 'rel', 'acc2', 'SELECT unpublished'], ['rel', 'k', 'good', 'produce'], ['rel', 'ob', 'acc2', 'mark published']], o: { rel: { sub: 'poller every 500 ms' } } },
    { tag: 'CONCEPT', n: 'CDC', h: 'Relay option 2: log-based CDC',
      p: ['A CDC connector such as **Debezium** reads the database’s transaction log (WAL, binlog) and emits outbox inserts as they commit, with no polling. Debezium’s **Outbox Event Router** SMT turns each outbox row into a clean event: topic from `aggregatetype`, key from `aggregateid`, event id in a header, payload as value.', 'Rows can be deleted in the same transaction right after inserting: the log still contains the insert, and the table stays empty.'],
      c: ['key', 'CDC relay: low latency, no polling load, commit order preserved.'],
      f: [['ob', 'rel', 'good', 'WAL insert'], ['rel', 'k', 'good', 'OrderPlaced key=order-42']], o: { rel: { s: 'good', sub: 'Debezium + EventRouter' }, note: { t: 'transforms=outbox · transforms.outbox.type=io.debezium.transforms.outbox.EventRouter' } } },
    { tag: 'CONCEPT', n: 'Duplicates', h: 'At-least-once relay, idempotent consumers',
      p: ['A relay can crash after producing and before marking a row (or before committing its CDC offset), so it resends rows: delivery is **at least once**. In the simulation 22 rows were sent twice.', 'Consumers deduplicate using the **event id** (a processed-events table or idempotent upserts). With dedup, all 2,000 events are processed exactly once and **none is lost**.'],
      c: ['warn', 'Outbox gives no loss, not no duplicates: consumers must dedupe.'],
      o: { k: { s: 'good', sub: '2,022 sent (22 duplicates)' }, note: { t: 'consumer: if event_id in processed: skip · 2,000 processed · 0 lost' } }, m: ['2,000', '2,022 (22 dup)', '0'] },
    { tag: 'CONCEPT', n: 'Ordering', h: 'Preserving order per aggregate',
      p: ['Consumers usually need events of one aggregate in order: `OrderPlaced` before `OrderCancelled`. Publish in outbox **sequence** (or commit) order and key by **aggregate id**, so all events of an order land in one partition in the right order.', 'Parallel pollers must partition work by aggregate to keep this guarantee; CDC preserves commit order naturally.'],
      c: ['tip', 'Key = aggregate id; publish in commit order.'],
      o: { k: { sub: 'key=order-42 → partition 3' } } },
    { tag: 'EXAMPLE', n: 'Compare', h: 'The simulation in numbers',
      table: [['Approach', 'Orders', 'Events sent', 'Lost', 'Duplicates'], ['Dual write', '2,000', '1,992', '8', '0'], ['Outbox + relay', '2,000', '2,022', '0', '22 (deduped)']],
      p: ['Same crash probability, opposite failure modes: the dual write silently loses data; the outbox occasionally repeats data that consumers can recognise.'],
      c: ['key', 'Prefer detectable duplicates to silent loss.'] },
    { tag: 'TRADE-OFF', n: 'Alternatives', h: 'Trade-off: outbox and alternatives',
      table: [['Approach', 'How', 'Trade-off'], ['Outbox + CDC', 'Atomic DB write, log relay', 'Extra table and connector'], ['Outbox + poller', 'Atomic DB write, polling', 'Latency, DB load'], ['Listen to yourself', 'Publish event first; update own DB by consuming it', 'Own reads are eventually consistent'], ['Plain CDC of tables', 'Stream table changes', 'Exposes internal schema as the contract'], ['Event sourcing', 'Events are the state', 'Bigger architectural change']],
      p: ['The outbox keeps the event contract separate from internal tables, unlike raw table CDC.'],
      c: ['tip', 'Outbox events are designed contracts; table CDC leaks schemas.'] },
    { tag: 'OPERATE', n: 'Operate', h: 'Operating the outbox',
      p: ['Monitor relay lag (oldest unpublished row age, or connector lag), outbox table size, and duplicate rates at consumers. Clean up published rows (or delete in-transaction with CDC). Version payloads with schemas; include trace context.', 'Index the outbox by sequence, and keep payloads small enough for the database and Kafka message limits.'],
      c: ['key', 'Alert on oldest unpublished event age: it is your publish latency.'],
      o: { note: { t: 'metrics: outbox_oldest_unpublished_seconds · relay errors · consumer dedup hits' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: transactional outbox',
      table: [['Point', 'Takeaway'], ['Problem', 'Dual writes lose or invent events'], ['Fix', 'State + outbox row in one transaction'], ['Relay', 'Poller or CDC (Debezium EventRouter)'], ['Delivery', 'At least once'], ['Consumers', 'Dedupe by event id'], ['Order', 'Key by aggregate id']],
      c: ['key', 'One transaction, then reliable relay.'],
      o: { note: { t: 'Next: event sourcing and CQRS.' } } },
  ],
  code: { title: 'PYTHON · DUAL WRITE VS OUTBOX WITH A REAL SQLITE DATABASE', src: `
import json
import random
import sqlite3
import uuid

random.seed(11)
N, CRASH = 2000, 0.01                    # orders, probability of a crash at a bad moment

# ---------- dual write: commit to the DB, then send to Kafka ----------
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)")
topic = []
for i in range(N):
    with db:                                             # transaction 1: the database
        db.execute("INSERT INTO orders VALUES (?, ?)", (i, 10.0 + i))
    if random.random() < CRASH:
        continue                                         # crashed before producing: event lost
    topic.append({"order_id": i})
rows = db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
print(f"dual write : {rows} orders in DB, {len(topic)} events -> {rows - len(topic)} events lost")

# ---------- outbox: one local transaction, then a relay publishes ----------
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)")
db.execute("CREATE TABLE outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, "
           "aggregate_id TEXT, type TEXT, payload TEXT, published INTEGER DEFAULT 0)")
for i in range(N):
    with db:                                             # ONE transaction: state + event
        db.execute("INSERT INTO orders VALUES (?, ?)", (i, 10.0 + i))
        db.execute("INSERT INTO outbox (event_id, aggregate_id, type, payload) VALUES (?, ?, ?, ?)",
                   (str(uuid.UUID(int=random.getrandbits(128))), f"order-{i}", "OrderPlaced",
                    json.dumps({"order_id": i, "total": 10.0 + i})))

topic = []
while True:                                              # the relay (a poller here; CDC in production)
    batch = db.execute("SELECT seq, event_id, aggregate_id, payload FROM outbox "
                       "WHERE published = 0 ORDER BY seq LIMIT 100").fetchall()
    if not batch:
        break
    for seq, event_id, key, payload in batch:
        topic.append({"key": key, "event_id": event_id, "value": payload})   # producer.produce(...)
        if random.random() < CRASH:
            break                                        # crashed after send, before marking: resend later
        with db:
            db.execute("UPDATE outbox SET published = 1 WHERE seq = ?", (seq,))

seen, processed = set(), 0
for ev in topic:                                         # an idempotent consumer
    if ev["event_id"] in seen:
        continue
    seen.add(ev["event_id"])
    processed += 1
print(f"outbox     : {N} orders, {len(topic)} events sent ({len(topic) - N} duplicates), "
      f"{processed} processed after dedup -> 0 lost")` },
  quiz: [
    ['What is the dual-write problem?', ['Writing twice to Kafka', 'Updating a database and Kafka separately without a shared transaction', 'Replication', 'Compaction'], 1, 'Two systems.'],
    ['What makes the outbox pattern atomic?', ['Kafka transactions', 'The business change and event row commit in one database transaction', 'XA', 'Retries'], 1, 'Local transaction.'],
    ['Why must consumers of outbox events deduplicate?', ['They need not', 'The relay delivers at least once and may resend', 'Kafka duplicates randomly', 'Schemas change'], 1, 'At least once.'],
  ],
},

'event-sourcing-cqrs': {
  min: 26, ref: 'Fowler, “Event Sourcing” (2005) · Young, CQRS Documents (2010) · DEDS ch.7 (event sourcing, materialised state) · DDIA ch.11 (event sourcing, deriving state) · KDG ch.14 (Streams materialised views) · Kafka Streams docs: interactive queries',
  learn: ['Explain event sourcing: events as the source of truth', 'Rebuild aggregates by folding events and enforce invariants with optimistic concurrency', 'Use snapshots to bound replay time', 'Separate write and read models with CQRS projections', 'Know where Kafka fits, and where it does not, in event-sourced systems'],
  met: ['Events', 'Aggregate state', 'Read model'],
  nodes: {
    cmd: { x: 130, y: 120, l: 'Commands', i: 'user', sub: 'Withdraw(acc-2, 50)', w: 200 },
    agg: { x: 450, y: 120, l: 'Account aggregate', i: 'code', sub: 'validate · emit', w: 230 },
    log: { k: 'chips', x: 450, y: 290, w: 520, l: 'EVENT LOG · acc-2', c: ['Opened', 'Deposited 40', 'Deposited 75', '…', 'Withdrawn 50'], mono: true },
    proj: { x: 840, y: 120, l: 'Projection', i: 'filter', sub: 'balances view', w: 200 },
    q: { x: 840, y: 290, l: 'Queries', i: 'search', sub: 'top balances', w: 180 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Idea', h: 'Events as the source of truth',
      p: ['A conventional service stores **current state** and overwrites it. **Event sourcing** stores the **sequence of events** that led to the state (`Opened`, `Deposited 40`, `Withdrawn 50`) and derives current state by replaying them.', 'Nothing is ever updated in place: the log is append-only, a perfect audit trail, and any past state can be reconstructed.'],
      c: ['key', 'State is a fold over events: state = apply(apply(apply(∅, e1), e2), e3)…'],
      show: ['agg', 'log', 'note'], o: { note: { t: 'balance = Σ deposits − Σ withdrawals, recomputed from the log' } }, m: ['305', '–', '–'] },
    { tag: 'CONCEPT', n: 'Commands', h: 'Commands produce events',
      p: ['A **command** (`Withdraw 50`) is handled by loading the aggregate (replaying its events), checking **invariants** (enough funds) and, if valid, appending new events. Commands can be **rejected**; events are facts and are never rejected later.', 'The simulation accepts `Withdraw 50` and rejects `Withdraw 1,000,000` with “insufficient funds”.'],
      c: ['tip', 'Validate commands against state rebuilt from events.'],
      add: ['cmd'], f: [['cmd', 'agg', 'acc2', 'Withdraw 50'], ['agg', 'log', 'good', 'Withdrawn 50']], o: { agg: { s: 'good', sub: 'balance ok → emit' } }, m: ['305', 'acc-2 valid', '–'] },
    { tag: 'CONCEPT', n: 'Concurrency', h: 'Optimistic concurrency',
      p: ['Two command handlers may load the same aggregate at version 5 and both append. To keep invariants, appends carry an **expected version**: the write succeeds only if the stream is still at that version; otherwise the handler reloads and retries.', 'Kafka cannot do this check: a produce cannot be conditional on the partition’s content. That is why the write side usually lives in a database or an event store (EventStoreDB, a table with a unique (aggregate, version) constraint), with Kafka distributing the events.'],
      c: ['warn', 'Kafka has no conditional append: enforce versions in an event store or DB.'],
      f: [['cmd', 'agg', 'bad', 'append expecting v5']], o: { agg: { s: 'bad', sub: 'found v95 → reject' } }, m: ['305', 'conflict', '–'] },
    { tag: 'CONCEPT', n: 'Snapshots', h: 'Snapshots bound replay time',
      p: ['Aggregates with long histories become slow to load. A **snapshot** stores the state at version N; loading starts from it and replays only later events. In the simulation acc-1 at v96 replays **1** event instead of 96.', 'Snapshots are a cache: they can always be rebuilt from the events. Take them every N events or by time.'],
      c: ['tip', 'Snapshot = cached fold; the log stays the truth.'],
      o: { agg: { s: 'good', sub: 'snapshot v95 + 1 event' } }, m: ['305', 'acc-1 v96', '–'] },
    { tag: 'CONCEPT', n: 'CQRS', h: 'CQRS: separate read and write models',
      p: ['**Command Query Responsibility Segregation** splits the model: the **write side** validates commands and appends events; the **read side** builds **projections**, query-optimised views (top balances, search indexes, reports), by consuming the events.', 'Each read model uses the best store for its queries (SQL, Elasticsearch, Redis, a Kafka Streams state store), and they can be added or rebuilt at any time by replaying the log.'],
      c: ['key', 'Write once as events; read through many purpose-built projections.'],
      add: ['proj', 'q'], f: [['log', 'proj', 'acc2', 'consume events'], ['q', 'proj', 'acc2', 'query']], o: { proj: { s: 'good', sub: 'acc-3 5838 · acc-1 4421…' } }, m: ['305', '–', 'balances view'] },
    { tag: 'CONCEPT', n: 'Kafka role', h: 'Where Kafka fits',
      p: ['Kafka is excellent for **distributing** events to projections and other services, for **replaying** them to build new views, and for **Kafka Streams** projections with state stores and interactive queries. Compacted topics hold the latest snapshot per aggregate.', 'Kafka is weaker as the **write-side event store**: no conditional appends, no efficient “load all events of aggregate X” (a key’s events are spread through a partition), and retention must be infinite (or tiered). Many designs pair an event store or outbox database for writes with Kafka for distribution.'],
      c: ['warn', 'Use Kafka to distribute and replay events; be careful using it as the per-aggregate store.'],
      o: { note: { t: 'write: DB/event store (versions) → outbox/CDC → Kafka → projections' } } },
    { tag: 'CONCEPT', n: 'Rebuild', h: 'Rebuilding and adding projections',
      p: ['Because projections derive from the log, a bug in a view is fixed by changing the projection code and **replaying** from the beginning into a new table, then switching readers. A new feature that needs a new view reads the same history.', 'This requires the full history to be retained: infinite retention, tiered storage, or snapshot events plus compaction.'],
      c: ['tip', 'Replays turn read-model bugs into reprocessing jobs, not data repairs.'],
      f: [['log', 'proj', 'good', 'replay 305 events']], o: { proj: { sub: 'v2 rebuilt from offset 0' } } },
    { tag: 'CONCEPT', n: 'Evolution', h: 'Evolving events',
      p: ['Events are stored forever, so their schemas must evolve compatibly: add optional fields, never change meaning. When an event shape must change, **upcast** old events to the new shape while reading, or emit new event types while still handling old ones.', 'Mistakes are corrected with new compensating events (`DepositCorrected`), never by editing history. Deleting personal data needs crypto-shredding or careful compaction.'],
      c: ['warn', 'You cannot edit history: design events carefully and correct with new events.'] },
    { tag: 'TRADE-OFF', n: 'When', h: 'Trade-off: when to use event sourcing',
      table: [['Good fit', 'Poor fit'], ['Audit and history are core (finance, ledgers)', 'Simple CRUD'], ['Temporal queries (“state at 3 p.m.”)', 'Teams new to event-driven design'], ['Many different read models', 'Strong cross-aggregate transactions'], ['Debugging by replay', 'Heavy GDPR deletion needs']],
      p: ['CQRS can be used without event sourcing (read models from CDC), and event sourcing can be applied to one bounded context only.'],
      c: ['tip', 'Apply it where history is the product, not everywhere.'] },
    { tag: 'EXAMPLE', n: 'Simulation', h: 'The simulation end to end',
      p: ['Three accounts, 305 events: commands validated against folded state, a stale append rejected by version check, a snapshot reducing replay to one event, and a balances projection built from the whole log.', 'The same log could feed a fraud view, monthly statements and an audit export without touching the write side.'],
      c: ['key', 'One log, many views.'],
      o: { note: { t: 'log 305 events → balances: acc-3 5838 · acc-1 4421 · acc-2 4328' } }, m: ['305', '3 aggregates', '1 projection'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: event sourcing and CQRS',
      table: [['Concept', 'Takeaway'], ['Event sourcing', 'Events are the truth; state is derived'], ['Commands', 'Validated, may be rejected'], ['Concurrency', 'Expected-version appends'], ['Snapshots', 'Bound replay time'], ['CQRS', 'Projections for reads'], ['Kafka', 'Distribute and replay; careful as event store']],
      c: ['key', 'History first, views derived.'],
      o: { note: { t: 'Next: retries and dead-letter queues.' } } },
  ],
  code: { title: 'PYTHON · AN EVENT-SOURCED ACCOUNT WITH VERSIONS, SNAPSHOTS AND A PROJECTION', src: `
import random

random.seed(3)
log = []                                   # the event log (a Kafka topic keyed by account id)
streams = {}                               # account id -> its events, for loading aggregates

class ConcurrencyError(Exception):
    pass

def append(account, expected_version, event):
    """Write side: append only if nobody else changed the account since we read it."""
    current = len(streams.get(account, []))
    if current != expected_version:
        raise ConcurrencyError(f"{account}: expected v{expected_version}, found v{current}")
    event = {**event, "account": account, "version": current + 1}
    streams.setdefault(account, []).append(event)
    log.append(event)

def apply(state, ev):
    if ev["type"] == "Opened":
        return {"owner": ev["owner"], "balance": 0}
    if ev["type"] == "Deposited":
        return {**state, "balance": state["balance"] + ev["amount"]}
    if ev["type"] == "Withdrawn":
        return {**state, "balance": state["balance"] - ev["amount"]}
    return state

def load(account, snapshot=None):
    state, version = (snapshot["state"], snapshot["version"]) if snapshot else (None, 0)
    for ev in streams.get(account, [])[version:]:
        state = apply(state, ev)
    return state, len(streams.get(account, []))

# command handler: validate against current state, then append events
def withdraw(account, amount):
    state, version = load(account)
    if state["balance"] < amount:
        return "rejected: insufficient funds"          # commands can be refused; events cannot
    append(account, version, {"type": "Withdrawn", "amount": amount})
    return "ok"

for a in ("acc-1", "acc-2", "acc-3"):
    append(a, 0, {"type": "Opened", "owner": a.replace("acc", "user")})
for _ in range(300):
    a = random.choice(["acc-1", "acc-2", "acc-3"])
    append(a, len(streams[a]), {"type": "Deposited", "amount": random.randint(1, 100)})
print("withdraw 50 from acc-2:", withdraw("acc-2", 50), "| withdraw 1e6:", withdraw("acc-2", 1_000_000))
try:
    append("acc-1", 5, {"type": "Deposited", "amount": 1})      # stale writer
except ConcurrencyError as e:
    print("optimistic concurrency:", e)

state, version = load("acc-1")
snap = {"state": state, "version": version}                     # snapshot: skip replaying old events
append("acc-1", version, {"type": "Deposited", "amount": 10})
print(f"acc-1 v{version + 1}: balance {load('acc-1', snap)[0]['balance']} (replayed 1 event instead of {version + 1})")

# read side (CQRS): a projection built only from the event log, rebuildable at any time
def project(events):
    view = {}
    for ev in events:
        if ev["type"] == "Opened":
            view[ev["account"]] = 0
        else:
            view[ev["account"]] += ev["amount"] if ev["type"] == "Deposited" else -ev["amount"]
    return dict(sorted(view.items(), key=lambda kv: -kv[1]))
print("events in log:", len(log), "| balances view:", project(log))` },
  quiz: [
    ['In event sourcing, current state is…', ['Stored and overwritten', 'Derived by replaying events', 'Kept only in caches', 'Stored in ZooKeeper'], 1, 'Fold.'],
    ['How are concurrent writes to one aggregate handled?', ['Last writer wins', 'Appends with an expected version (optimistic concurrency)', 'Kafka transactions', 'Locks in Kafka'], 1, 'Version check.'],
    ['What does CQRS separate?', ['Brokers and clients', 'The write model (commands) from read models (queries)', 'Keys and values', 'Topics and partitions'], 1, 'Read/write split.'],
  ],
},

'retries-dlq': {
  min: 26, ref: 'DEDS ch.4–5 (handling errors) · Uber Engineering, “Building Reliable Reprocessing and Dead Letter Queues with Kafka” (2018) · Spring Kafka docs: non-blocking retries (@RetryableTopic) · Kafka Connect docs: errors.tolerance and DLQ (KIP-298) · KIP-1034 (DLQ in Kafka Streams)',
  learn: ['Classify failures: transient, permanent and poison pills', 'Implement blocking retries with backoff and know their cost', 'Design non-blocking retry topics and a dead-letter queue', 'Preserve what matters: ordering, offsets and error context', 'Operate DLQs: alerting, inspection and replay'],
  met: ['Strategy', 'Main topic time', 'DLQ'],
  nodes: {
    main: { x: 140, y: 140, l: 'orders', i: 'layers', sub: 'main topic', w: 180 },
    c: { x: 460, y: 140, l: 'Consumer', i: 'server', sub: 'process()', w: 200 },
    r1: { x: 800, y: 80, l: 'orders.retry-1s', i: 'clock', sub: 'delay 1 s', w: 220 },
    r2: { x: 800, y: 200, l: 'orders.retry-10s', i: 'clock', sub: 'delay 10 s', w: 220 },
    dlq: { x: 460, y: 320, l: 'orders.dlq', i: 'flag', sub: 'dead letters', w: 200 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Failures', h: 'Not all failures are equal',
      p: ['**Transient** failures go away by themselves: a timeout, a 503 from a dependency, a lock conflict. Retrying later succeeds. **Permanent** failures will never succeed: invalid data, a missing referenced entity that will never exist, a bug. A **poison pill** is a record that fails every time, for example bytes that cannot be deserialised.', 'In the simulation 1,000 records: ~3% transient (succeed after 1–3 retries), ~0.5% poison.'],
      c: ['key', 'Retry transient failures; park permanent ones; never loop forever.'],
      show: ['main', 'c', 'note'], f: [['main', 'c', 'acc2', 'poll']], o: { note: { t: 'transient: timeouts, 503s · permanent: validation, schema, bugs · poison: undeserialisable bytes' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Blocking', h: 'Blocking retries',
      p: ['The simplest approach retries **in place**: catch the error, sleep with exponential backoff, try again, and only commit the offset after success. Order is preserved perfectly.', 'But the partition is **blocked** while one record retries: in the simulation one record held its partition for **31 s**, and the run took 444 s instead of 10 s. Long sleeps can also exceed `max.poll.interval.ms` and trigger rebalances; use `pause()` and seek rather than sleeping inside poll loops.'],
      c: ['warn', 'Blocking retries preserve order at the cost of head-of-line blocking.'],
      f: [['main', 'c', 'warn', 'same record: 1 s, 2 s, 4 s, 8 s']], o: { c: { s: 'warn', sub: 'blocked 31 s' } }, m: ['blocking', '444 s', '9'] },
    { tag: 'CONCEPT', n: 'Poison', h: 'Poison pills',
      p: ['A record that can never be processed, retried forever, stops its partition permanently: the classic **poison pill**. Deserialisation errors are the common case: the consumer cannot even read the record to decide what to do.', 'Every consumer needs a bounded retry policy and a place to send records it gives up on. Java consumers can wrap deserialisers (Spring’s ErrorHandlingDeserializer); with confluent-kafka, deserialise inside your own try/except.'],
      c: ['warn', 'Unbounded retries + poison pill = a stuck partition.'],
      o: { c: { s: 'bad', sub: 'poison: cannot deserialise' } } },
    { tag: 'CONCEPT', n: 'DLQ', h: 'Dead-letter queue',
      p: ['A **dead-letter topic** (DLQ) receives records the consumer gave up on, with **headers** describing why: error class and message, stack trace summary, original topic, partition, offset, timestamp and attempt count. The consumer then commits past the record and continues.', 'Kafka Connect has this built in for sink connectors (`errors.tolerance=all`, `errors.deadletterqueue.topic.name`); Kafka Streams gained DLQ support for handlers in KIP-1034.'],
      c: ['key', 'DLQ records must carry enough context to diagnose and replay them.'],
      add: ['dlq'], f: [['c', 'dlq', 'bad', 'record + error headers']], o: { dlq: { s: 'bad', sub: '9 records' } }, m: ['blocking + DLQ', '444 s', '9'] },
    { tag: 'CONCEPT', n: 'Retry topics', h: 'Non-blocking retry topics',
      p: ['Instead of waiting, the consumer **publishes the failed record to a retry topic** and commits it on the main topic. Separate consumers read `orders.retry-1s`, `orders.retry-10s`… and process each record only after its delay has passed (based on its timestamp), moving it to the next tier on failure and finally to the DLQ.', 'The main topic keeps flowing: **10 s** for 1,000 records in the simulation, with 49 records handled via retry topics.'],
      c: ['key', 'Non-blocking retries keep the main flow fast.'],
      add: ['r1', 'r2'], f: [['c', 'r1', 'warn', 'fail → retry-1s'], ['r1', 'r2', 'warn', 'fail → retry-10s'], ['r2', 'dlq', 'bad', 'fail → dlq']], o: { c: { s: 'good', sub: 'never blocks' } }, m: ['non-blocking', '10 s', '9'] },
    { tag: 'CONCEPT', n: 'Ordering', h: 'The price: ordering',
      p: ['When a record goes to a retry topic, later records with the **same key** continue on the main topic and may be processed first. In the simulation 30 keys may see out-of-order processing.', 'Mitigations: use non-blocking retries only where per-key order does not matter; or, when a key has a record in retry, **park subsequent records of that key** too (keep a set of “blocked keys” and route them to the retry path); or design idempotent, version-checked handlers that tolerate reordering.'],
      c: ['warn', 'Retry topics trade per-key ordering for throughput: decide per use case.'],
      o: { note: { t: 'e.g. key k17: an older record waits in retry-1s while a newer one is processed first → use version checks or blocked-keys set' } } },
    { tag: 'CONCEPT', n: 'Delays', h: 'Implementing delays correctly',
      p: ['Kafka has no delayed delivery. A retry consumer reads a record, checks `now − record timestamp` against the tier’s delay, and if it is too early **pauses** the partition and seeks back, resuming later; it must not sleep past `max.poll.interval.ms`.', 'Because a tier topic is ordered by retry time, once one record is too early, all later ones are too: pausing the partition is efficient.'],
      c: ['tip', 'Pause + seek, not sleep: keep the consumer’s poll loop alive.'],
      o: { r1: { sub: 'pause until ts + 1 s' } } },
    { tag: 'EXAMPLE', n: 'Compare', h: 'Comparing the strategies',
      table: [['Strategy', 'Main topic time', 'Worst blocking', 'Order', 'DLQ'], ['Blocking retries', '444 s', '31 s', 'Preserved', '9'], ['Retry topics', '10 s', 'None', 'May break for 30 keys', '9'], ['No retries', '10 s', 'None', 'Preserved', '49 (too many)']],
      p: ['Same 1,000 records, same failures. Real systems often combine: a few quick in-place retries for blips (100 ms, 200 ms), then non-blocking tiers, then the DLQ.'],
      c: ['tip', 'Quick local retries, then retry topics, then DLQ.'] },
    { tag: 'OPERATE', n: 'Operate', h: 'Operating dead-letter queues',
      p: ['A DLQ nobody watches is a data-loss bin. **Alert** when records arrive, give each DLQ an **owner**, and build tooling to inspect records with their headers and to **replay** them to the main or retry topic after fixing the cause.', 'Keep DLQ retention long enough for investigation (days to weeks) and protect it with ACLs: it may contain sensitive payloads.'],
      c: ['key', 'Every DLQ needs an alert, an owner and a replay path.'],
      f: [['dlq', 'main', 'acc2', 'replay after fix']], o: { dlq: { sub: 'alert: > 0 new records' } } },
    { tag: 'CONCEPT', n: 'Idempotence', h: 'Retries require idempotence',
      p: ['A retried record may have partly succeeded before failing: written to the database but not acknowledged. Retrying repeats the side effect unless handlers are **idempotent**: upserts keyed by business id, processed-message tables, conditional updates.', 'Replaying from a DLQ hours later is also a retry: make sure it does not double-charge or double-ship.'],
      c: ['warn', 'Every retry and replay must be safe to repeat.'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: retries and DLQs',
      table: [['Topic', 'Takeaway'], ['Classify', 'Transient vs permanent vs poison'], ['Blocking', 'Ordered, but blocks the partition'], ['Retry topics', 'Fast main flow, ordering risk'], ['DLQ', 'Bounded attempts, rich headers'], ['Operate', 'Alert, own, replay'], ['Handlers', 'Idempotent']],
      c: ['key', 'Bounded retries, visible failures, safe replays.'],
      o: { note: { t: 'Next: sagas for multi-step workflows.' } } },
  ],
  code: { title: 'PYTHON · BLOCKING RETRIES VS RETRY TOPICS ON THE SAME 1,000 RECORDS', src: `
import random

random.seed(5)
N, WORK_S = 1000, 0.01
msgs = []
for i in range(N):
    r = random.random()
    kind = "poison" if r < 0.005 else "transient" if r < 0.035 else "ok"
    msgs.append({"offset": i, "key": f"k{i % 50}", "kind": kind,
                 "fails": random.randint(1, 3) if kind == "transient" else 0})

def attempt(m, n):                       # n = attempt number starting at 1
    if m["kind"] == "poison":
        return False                     # e.g. undeserialisable or violates a constraint: never succeeds
    return n > m["fails"]

# 1) blocking retries in the consumer: exponential backoff, then DLQ after 5 attempts
clock, max_wait, dlq = 0.0, 0.0, []
for m in msgs:
    start = clock
    for n in range(1, 6):
        clock += WORK_S
        if attempt(m, n):
            break
        clock += 2 ** (n - 1)            # 1, 2, 4, 8 s backoff while the partition waits
    else:
        dlq.append(m["offset"])
    max_wait = max(max_wait, clock - start)
print(f"blocking    : {clock:6.1f} s for {N} records, one record held the partition {max_wait:.1f} s, DLQ {len(dlq)}")

# 2) non-blocking: failures move to retry topics (1 s, 10 s, 60 s delays), main topic keeps flowing
tiers, main_clock, retried, dlq2, reordered = [1, 10, 60], 0.0, 0, [], set()
for m in msgs:
    main_clock += WORK_S
    if attempt(m, 1):
        continue
    retried += 1
    reordered.add(m["key"])              # later records of this key may now be processed first
    for n, delay in enumerate(tiers, start=2):
        if attempt(m, n):
            break
    else:
        dlq2.append(m["offset"])         # orders.dlq with headers: error, original topic/partition/offset
print(f"non-blocking: {main_clock:6.1f} s for the main topic, {retried} records via retry topics, "
      f"DLQ {len(dlq2)}, keys whose order may break: {len(reordered)}")
# Real DLQ produce with confluent-kafka (inside your error handler):
# producer.produce("orders.dlq", key=msg.key(), value=msg.value(), headers=[
#     ("error.class", type(exc).__name__.encode()), ("error.message", str(exc)[:500].encode()),
#     ("original.topic", msg.topic().encode()), ("original.partition", str(msg.partition()).encode()),
#     ("original.offset", str(msg.offset()).encode())])` },
  quiz: [
    ['What is a poison pill?', ['A slow consumer', 'A record that fails processing every time', 'A broker crash', 'A large batch'], 1, 'Never succeeds.'],
    ['Main drawback of blocking retries?', ['Loses ordering', 'Blocks the partition while one record retries', 'Needs DLQ', 'Duplicates'], 1, 'Head-of-line blocking.'],
    ['Main drawback of non-blocking retry topics?', ['Slow main topic', 'Per-key ordering can break', 'No DLQ', 'No backoff'], 1, 'Reordering.'],
  ],
},

'sagas': {
  min: 26, ref: 'Garcia-Molina & Salem, “Sagas” (1987) · Richardson, Microservices Patterns ch.4 (sagas, orchestration vs choreography, countermeasures) · DEDS ch.8 (workflows) · DDIA ch.9 (distributed transactions) · Temporal / Camunda docs (durable workflows)',
  learn: ['Explain why distributed transactions are avoided between services', 'Model a saga as local transactions with compensations', 'Compare orchestrated and choreographed sagas on Kafka', 'Handle isolation anomalies, retries and idempotence', 'Make saga state durable and observable'],
  met: ['Step', 'Outcome', 'Compensations'],
  nodes: {
    orc: { x: 500, y: 100, l: 'Order saga', i: 'route', sub: 'orchestrator', w: 220 },
    inv: { x: 160, y: 290, l: 'Inventory', i: 'server', sub: 'stock 50', w: 190 },
    pay: { x: 500, y: 290, l: 'Payments', i: 'server', sub: 'balances', w: 190 },
    shp: { x: 840, y: 290, l: 'Shipping', i: 'server', sub: 'courier slots', w: 190 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Problem', h: 'A transaction across services',
      p: ['Placing an order must reserve stock, charge the customer and book shipping, owned by three services with three databases. A single ACID transaction across them would need distributed two-phase commit: blocking, fragile and unsupported by Kafka.', 'A **saga** splits the business transaction into a sequence of **local transactions**, one per service, each publishing an event or reply. If a step fails, earlier steps are undone by **compensating** transactions.'],
      c: ['key', 'Saga = local transactions + compensations, not one global lock.'],
      show: ['orc', 'inv', 'pay', 'shp', 'note'], o: { note: { t: 'PlaceOrder: ReserveStock → ChargePayment → ScheduleShipping' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Compensation', h: 'Compensating transactions',
      p: ['Each step that changes state has a **compensation** that semantically undoes it: release the reserved stock, refund the payment, cancel the shipment. Compensations are new business actions, not rollbacks: a refund is visible on the statement.', 'Steps after which nothing can fail (the **pivot**) need no compensation for later steps; steps after the pivot must be retried until they succeed.'],
      c: ['tip', 'Design the compensation together with each step.'],
      o: { inv: { sub: 'reserve ↔ release' }, pay: { sub: 'charge ↔ refund' }, shp: { sub: 'ship ↔ cancel' } } },
    { tag: 'EXAMPLE', n: 'Happy path', h: 'An order that completes',
      p: ['Order o2: the orchestrator sends `ReserveStock`, receives `StockReserved`, sends `ChargePayment`, receives `PaymentCharged`, sends `ScheduleShipping`, receives `ShippingScheduled`, and marks the saga **COMPLETED**.', 'Commands and replies travel over Kafka topics (`inventory.commands`, `inventory.replies`…), keyed by order id.'],
      c: ['key', 'Each reply moves the saga to its next state.'],
      f: [['orc', 'inv', 'good', 'ReserveStock'], ['orc', 'pay', 'good', 'ChargePayment'], ['orc', 'shp', 'good', 'ScheduleShipping']], o: { orc: { s: 'good', sub: 'o2 COMPLETED' } }, m: ['3 of 3', 'COMPLETED', '0'] },
    { tag: 'EXAMPLE', n: 'Declined', h: 'A payment is declined',
      p: ['Order o1 (bob, 45 against a balance of 30): stock is reserved, then payment fails with “payment declined”. The orchestrator runs compensations **in reverse order** for completed steps: release the stock. Saga **CANCELLED**; the customer is told why.'],
      c: ['tip', 'Compensate completed steps in reverse order.'],
      f: [['orc', 'pay', 'bad', 'ChargePayment → declined'], ['orc', 'inv', 'warn', 'ReleaseStock']], o: { pay: { s: 'bad' }, inv: { s: 'warn', sub: 'released 5' }, orc: { s: 'bad', sub: 'o1 CANCELLED' } }, m: ['2 of 3', 'CANCELLED', '1'] },
    { tag: 'EXAMPLE', n: 'Late failure', h: 'Failure at the last step',
      p: ['Order o0: stock reserved and payment charged, then shipping fails (“no courier slot”). Two compensations run: **refund**, then **release stock**. At the end, stock is 35 (three orders shipped × 5) and balances reflect only completed orders, matching the simulation output.', 'Between the charge and the refund, the customer briefly saw a charge: sagas are not isolated.'],
      c: ['warn', 'Intermediate states are visible to others: sagas lack isolation.'],
      f: [['orc', 'shp', 'bad', 'ScheduleShipping → failed'], ['orc', 'pay', 'warn', 'Refund'], ['orc', 'inv', 'warn', 'ReleaseStock']], o: { shp: { s: 'bad' }, pay: { s: 'warn', sub: 'refunded 40' }, orc: { s: 'bad', sub: 'o0 CANCELLED' } }, m: ['3 of 3', 'CANCELLED', '2'] },
    { tag: 'CONCEPT', n: 'Choreography', h: 'Choreographed sagas',
      p: ['Without an orchestrator, each service listens for events and reacts: inventory hears `OrderPlaced` and emits `StockReserved`; payments hears that and emits `PaymentCharged` or `PaymentDeclined`; inventory hears `PaymentDeclined` and releases stock.', 'Fine for short flows; as steps and failure paths grow, the logic spreads across services and becomes hard to follow. Orchestration keeps the state machine in one place.'],
      c: ['tip', 'Choreograph short sagas; orchestrate long or branching ones.'],
      o: { orc: { s: 'warn', sub: '(none: events only)' }, note: { t: 'OrderPlaced → StockReserved → PaymentCharged | PaymentDeclined → StockReleased' } } },
    { tag: 'CONCEPT', n: 'Durability', h: 'Durable saga state',
      p: ['An orchestrator can crash mid-saga. It must persist the saga state (current step, data, completed steps) **after every transition**, in a database, a compacted Kafka topic keyed by saga id, or a Kafka Streams state store, and resume on restart.', 'Combine with the **outbox** so “state updated” and “command sent” are atomic. Workflow engines (Temporal, Camunda, Conductor) provide durable orchestration out of the box.'],
      c: ['key', 'Persist saga state each step; resume after crashes.'],
      o: { orc: { s: 'good', sub: 'state in saga-state (compacted)' } } },
    { tag: 'CONCEPT', n: 'Idempotence', h: 'Retries and idempotent participants',
      p: ['Commands and replies are delivered at least once; the orchestrator may resend a command after a timeout. Every participant must handle duplicates: `ChargePayment(order o2)` twice must charge once (dedupe by saga id + step).', 'Compensations must also be idempotent and retried until they succeed: a refund that fails cannot be abandoned.'],
      c: ['warn', 'Steps and compensations: idempotent, retried until done.'] },
    { tag: 'CONCEPT', n: 'Isolation', h: 'Countermeasures for missing isolation',
      p: ['Other transactions can see a saga’s intermediate state (reserved stock, a charge later refunded). Countermeasures: **semantic locks** (mark the order PENDING so others treat it carefully), **commutative updates**, **re-reading values** before acting, and ordering steps so risky ones come first (check credit before reserving scarce stock).', 'Choose the countermeasure per business risk.'],
      c: ['tip', 'Use PENDING states and smart step order to limit anomalies.'],
      o: { note: { t: 'order status: PENDING → CONFIRMED | CANCELLED (semantic lock)' } } },
    { tag: 'OPERATE', n: 'Observe', h: 'Observing sagas',
      p: ['Track sagas by id: counts by state, duration per step, compensation rates, stuck sagas (no progress for N minutes) with alerts. Propagate trace context through commands and replies so a whole saga appears as one trace.', 'Stuck sagas need tooling: inspect, retry the current step, or compensate manually.'],
      c: ['key', 'A dashboard of saga states is the business process monitor.'],
      o: { orc: { sub: 'completed 3 · cancelled 2 · stuck 0' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: sagas',
      table: [['Concept', 'Takeaway'], ['Saga', 'Local transactions + compensations'], ['Orchestration', 'Central state machine, explicit'], ['Choreography', 'Event reactions, implicit'], ['Durability', 'Persist state each step'], ['Delivery', 'Idempotent steps and compensations'], ['Isolation', 'Semantic locks, step ordering']],
      c: ['key', 'Consistency through compensation, not distributed locks.'],
      o: { note: { t: 'Module complete. Next: the capstone project.' } } },
  ],
  code: { title: 'PYTHON · AN ORCHESTRATED SAGA WITH COMPENSATIONS', src: `
import random

random.seed(21)
inventory, balances, shipments = {"sku-1": 50}, {"alice": 120.0, "bob": 30.0}, []

# each step: (name, action, compensation); actions raise on business failure
def reserve(o):
    if inventory[o["sku"]] < o["qty"]:
        raise RuntimeError("out of stock")
    inventory[o["sku"]] -= o["qty"]
def release(o):
    inventory[o["sku"]] += o["qty"]
def charge(o):
    if balances[o["customer"]] < o["total"]:
        raise RuntimeError("payment declined")
    balances[o["customer"]] -= o["total"]
def refund(o):
    balances[o["customer"]] += o["total"]
def ship(o):
    if random.random() < 0.2:
        raise RuntimeError("no courier slot")
    shipments.append(o["id"])
def cancel_shipment(o):
    shipments.remove(o["id"])

STEPS = [("ReserveStock", reserve, release), ("ChargePayment", charge, refund), ("ScheduleShipping", ship, cancel_shipment)]

def run_saga(order, log):
    done = []
    for name, action, compensate in STEPS:
        try:
            action(order)                                   # orchestrator sends a command, awaits the reply
            done.append((name, compensate))
            log.append((order["id"], name, "ok"))           # saga state persisted after every step
        except RuntimeError as e:
            log.append((order["id"], name, f"failed: {e}"))
            for cname, comp in reversed(done):              # compensate completed steps in reverse
                comp(order)
                log.append((order["id"], "undo " + cname, "ok"))
            return "CANCELLED"
    return "COMPLETED"

log = []
orders = [{"id": f"o{i}", "sku": "sku-1", "qty": 5, "customer": c, "total": t}
          for i, (c, t) in enumerate([("alice", 40), ("bob", 45), ("alice", 30), ("alice", 30), ("bob", 20)])]
for o in orders:
    print(o["id"], run_saga(o, log), [f"{step}:{res}" for oid, step, res in log if oid == o["id"]])
print("final stock", inventory, "| balances", balances, "| shipped", shipments)
# Invariant check: every cancelled order left stock and money as before.` },
  quiz: [
    ['What undoes a completed saga step?', ['A database rollback', 'A compensating transaction', 'Kafka transaction abort', 'Nothing'], 1, 'Semantic undo.'],
    ['In what order are compensations run?', ['Forward', 'Reverse order of completed steps', 'Random', 'Parallel always'], 1, 'Reverse.'],
    ['What property do sagas lack compared with ACID transactions?', ['Durability', 'Isolation', 'Atomicity of local steps', 'Consistency of each service'], 1, 'Intermediate states visible.'],
  ],
},
};
