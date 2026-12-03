// Module 07 · Delivery Semantics & Exactly-Once (KDG ch.7–8, KIP-98/447/890). Original text; books cited as further reading.
export default {
'delivery-semantics': {
  min: 22, ref: 'KDG ch.7 (Reliable Data Delivery) · Kafka docs: Design §4.6 Message Delivery Semantics · DEDS ch.4 · DDIA ch.11 (fault tolerance in stream processing)',
  learn: ['Define at-most-once, at-least-once and exactly-once precisely', 'Map each producer and consumer failure to loss or duplication', 'Choose settings that give at-least-once end to end', 'Understand what “exactly-once” can and cannot mean', 'Recognise effectively-once via idempotent processing'],
  met: ['Lost', 'Duplicated', 'Semantics'],
  nodes: {
    src: { x: 100, y: 240, l: 'Source', i: 'doc', sub: 'events', w: 140 },
    pr: { x: 280, y: 240, l: 'Producer', i: 'user', w: 150 },
    k: { k: 'chips', x: 520, y: 240, w: 220, l: 'topic', c: ['e1', 'e2', 'e3'], mono: true },
    co: { x: 740, y: 240, l: 'Consumer', i: 'user', w: 150 },
    db: { k: 'db', x: 910, y: 240, l: 'Sink', sub: 'DB / API', w: 140 },
    note: { k: 'text', x: 500, y: 420, w: 700, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two hops', h: 'Two hops, two chances to fail',
      p: ['An event travels producer → Kafka → consumer → side effect. Failures can happen on **both hops**: the producer may not know whether its write succeeded, and the consumer may not know whether its side effect and its offset commit both happened.', 'Delivery semantics describe the end-to-end outcome for each event: lost, processed once, or processed more than once.'],
      c: ['key', 'Semantics are end to end: producer side × consumer side.'],
      show: ['src', 'pr', 'k', 'co', 'db', 'note'], f: [['src', 'pr', 'acc2', ''], ['pr', 'k', 'acc2', 'produce'], ['k', 'co', 'acc2', 'poll'], ['co', 'db', 'acc2', 'effect']], o: { note: { t: 'Hop 1: producer → broker · Hop 2: consumer → sink + offset commit' } }, m: ['0', '0', '–'] },
    { tag: 'CONCEPT', n: 'At-most-once', h: 'At-most-once: never twice, maybe never',
      p: ['Each event is processed **zero or one** times. Producer side: acks=0, or no retries. Consumer side: commit the offset **before** processing. Any failure loses events; none are duplicated.', 'Acceptable for metrics sampling or best-effort notifications, where duplicates hurt more than gaps.'],
      c: ['key', 'At-most-once: no retries / commit first ⇒ loss possible, no duplicates.'],
      o: { k: { c: ['e1', 'e3'], bad: [] }, note: { t: 'acks=0 lost e2 · or consumer committed e2 then crashed before processing' } }, f: [['pr', 'k', 'warn', 'no retry']], m: ['!1', '0', 'at-most'] },
    { tag: 'CONCEPT', n: 'At-least-once', h: 'At-least-once: never lost, maybe twice',
      p: ['Each event is processed **one or more** times. Producer side: acks=all and retries (a lost ack causes a resend). Consumer side: process **then** commit (a crash between them causes reprocessing).', 'This is Kafka’s practical default and what most systems run on. Its cost is duplicates, which downstream logic must tolerate.'],
      c: ['key', 'At-least-once: retries + commit after processing ⇒ no loss, duplicates possible.'],
      o: { k: { c: ['e1', 'e2', 'e2', 'e3'], bad: [2] }, db: { sub: 'e2 applied twice' }, note: { t: 'Producer retried e2 after a lost ack; consumer reprocessed e3 after a crash' } }, f: [['pr', 'k', 'warn', 'retry e2']], m: ['0', '!2', 'at-least'] },
    { tag: 'CONCEPT', n: 'Exactly-once', h: 'Exactly-once: what it actually means',
      p: ['“Exactly-once” rarely means the event is **delivered** once over the network; retries make that impossible in general. It means the **effect** of each event appears exactly once in the final state, even if attempts happen several times.', 'Kafka provides this for **Kafka-to-Kafka** processing with idempotent producers and transactions: output records and consumed offsets commit atomically. With external systems you need idempotent or transactional sinks (lesson 5).'],
      c: ['key', 'Exactly-once = each event’s effect committed once; achieved by idempotence + atomic commit.'],
      o: { k: { c: ['e1', 'e2', 'e3'], bad: [] }, db: { sub: 'one effect per event' }, note: { t: 'Attempts may repeat; committed effects do not' } }, m: ['0', '0', 'exactly'] },
    { tag: 'CASE', n: 'Producer failures', h: 'Producer-side failure catalogue',
      p: ['Lost ack → resend → **duplicate** (fixed by idempotence). acks=1 + leader crash → **loss** (fixed by acks=all + min ISR). Buffer not flushed at shutdown → **loss** (flush/close). Delivery timeout → **unknown**; an app resend may duplicate. Producer restart mid-batch → resend under new PID → **duplicate** (transactions or downstream dedupe).'],
      table: [['Failure', 'Outcome', 'Fix'], ['Lost ack + retry', 'Duplicate', 'Idempotence'], ['Leader crash, acks=1', 'Loss', 'acks=all, min ISR 2'], ['No flush on exit', 'Loss', 'flush()/close()'], ['App resend after timeout', 'Duplicate', 'Dedupe key / transactions'], ['Restart, new PID', 'Duplicate', 'transactional.id']],
      c: ['tip', 'Idempotence + acks=all + flush fixes most producer-side problems.'],
      o: { note: { t: 'Producer side safe = enable.idempotence, acks=all, flush on exit' } } },
    { tag: 'CASE', n: 'Consumer failures', h: 'Consumer-side failure catalogue',
      p: ['Crash after effect, before commit → **duplicate**. Commit before effect, then crash → **loss**. Rebalance without commit in on_revoke → **duplicates** for moved partitions. Auto-commit storing offsets before processing (librdkafka defaults) → possible **loss**. Unclean leader election → **loss** and offset reuse.'],
      table: [['Failure', 'Outcome', 'Fix'], ['Crash after effect', 'Duplicate', 'Idempotent effect'], ['Commit before effect', 'Loss', 'Commit after'], ['Rebalance', 'Duplicate', 'Commit on revoke'], ['Auto offset store', 'Loss', 'Store after processing'], ['Unclean election', 'Loss', 'Disable it']],
      c: ['tip', 'Commit after processing and make effects idempotent.'],
      o: { note: { t: 'Consumer side safe = commit after effect + idempotent effect' } } },
    { tag: 'THEORY', n: 'Why not free', h: 'Theory: why exactly-once needs atomicity',
      p: ['A consumer must do two things per event: apply the effect and record progress (the offset). If they live in **different systems**, a crash can happen between them, leaving one done and the other not. That is the root of both loss and duplication.', 'Exactly-once therefore needs either (a) both in the **same atomic transaction** (Kafka transactions for Kafka outputs; a DB transaction storing the offset for DB outputs), or (b) an effect that is **idempotent**, so redoing it is harmless.'],
      c: ['key', 'Exactly-once = atomic (effect + progress) or idempotent effect.'],
      o: { note: { t: 'Two-generals style problem: no protocol can make two independent systems agree without coordination' } } },
    { tag: 'CONCEPT', n: 'Effectively once', h: 'Effectively-once with idempotent processing',
      p: ['Most production pipelines run **at-least-once delivery + idempotent processing** = effectively-once. Techniques: upserts keyed by a natural or event id; deduplication tables with a TTL; conditional writes (version numbers, compare-and-set); idempotency keys on external APIs.', 'This works across any sink and survives replays, at the cost of designing ids and dedupe state.'],
      c: ['key', 'At-least-once + idempotent effects is the workhorse of real systems.'],
      o: { db: { sub: 'UPSERT by event_id' }, note: { t: 'INSERT ... ON CONFLICT (event_id) DO NOTHING' } } },
    { tag: 'TRADE-OFF', n: 'Choosing', h: 'Trade-off: choosing semantics',
      p: ['Pick per use case. At-most-once: lowest latency and cost, accepts loss. At-least-once + idempotence: robust, cheap, general. Kafka transactions: exactly-once inside Kafka with some latency (commit interval) and complexity.', 'The choice is end-to-end: a transactional pipeline feeding a non-idempotent email sender still sends duplicate emails.'],
      table: [['Semantics', 'Cost', 'Fits'], ['At-most-once', 'Lowest', 'Metrics, sampling'], ['At-least-once + idempotent', 'Low', 'Most services, DB sinks'], ['Kafka EOS (transactions)', 'Moderate', 'Kafka→Kafka stream processing'], ['Transactional sink + offsets', 'Moderate', 'DB sinks needing exactness']],
      c: ['tip', 'The weakest link sets the end-to-end semantics.'],
      o: { note: { t: 'Kafka Streams processing.guarantee=exactly_once_v2 for Kafka→Kafka' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: delivery semantics',
      table: [['Semantics', 'Producer', 'Consumer'], ['At-most-once', 'acks=0 / no retry', 'Commit before'], ['At-least-once', 'acks=all + retries', 'Commit after'], ['Exactly-once (Kafka)', 'Idempotent + transactional', 'Offsets in the transaction'], ['Effectively-once', 'At-least-once', 'Idempotent effects']],
      c: ['key', 'Know where each failure lands; choose atomic or idempotent to get exactly-once effects.'],
      o: { note: { t: 'Next: Kafka transactions inside out.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE CRASHES AND COUNT LOSSES/DUPLICATES FOR EACH STRATEGY', src: `import random

def run(strategy, events=1000, crash_p=0.02, seed=1):
    random.seed(seed)
    applied = {}                     # event -> times applied to sink
    committed = 0                    # next offset to process
    while committed < events:
        pos = committed
        while pos < events:
            e = pos
            if strategy == "commit_first":
                committed = pos + 1
            if random.random() < crash_p:            # crash before effect
                break
            if strategy == "idempotent":
                applied[e] = 1                       # upsert by event id
            else:
                applied[e] = applied.get(e, 0) + 1
            if random.random() < crash_p:            # crash after effect, before commit
                break
            if strategy != "commit_first":
                committed = pos + 1
            pos += 1
    lost = sum(1 for e in range(events) if e not in applied)
    dups = sum(n - 1 for n in applied.values())
    return lost, dups

for s in ("commit_first", "commit_after", "idempotent"):
    lost, dups = run(s)
    label = {"commit_first": "at-most-once", "commit_after": "at-least-once",
             "idempotent": "effectively-once"}[s]
    print(f"{s:13s} ({label:16s}) lost={lost:3d} duplicates={dups:3d}")` },
  quiz: [
    ['Committing offsets before processing gives…', ['At-least-once', 'At-most-once', 'Exactly-once', 'Nothing'], 1, 'Loss possible.'],
    ['What does exactly-once usually mean in Kafka?', ['One network delivery', 'Each event’s effect is committed once, despite retries', 'No retries', 'acks=0'], 1, 'Effects.'],
    ['Most production pipelines achieve effectively-once via…', ['acks=0', 'At-least-once delivery + idempotent processing', 'Unclean election', 'Bigger batches'], 1, 'Workhorse.'],
  ],
},

'transactions': {
  min: 26, ref: 'KIP-98 (transactions), KIP-890 (transactions server-side defense) · KDG ch.8 (Exactly-Once Semantics) · Confluent blog “Transactions in Apache Kafka” · Kafka docs: Design §4.6',
  learn: ['Explain transactional.id and how it maps to a producer id and epoch', 'Follow the transaction coordinator and __transaction_state', 'Walk through begin, add partitions, produce, commit and markers', 'Understand zombie fencing via epochs', 'Know timeouts, aborts and the KIP-890 improvements'],
  met: ['Txn state', 'Epoch', 'Partitions in txn'],
  nodes: {
    app: { x: 135, y: 240, l: 'Transactional producer', i: 'user', sub: 'transactional.id=orders-tx-0', w: 230 },
    tc: { x: 470, y: 100, l: 'Transaction coordinator', i: 'flag', sub: 'leader of __transaction_state-7', w: 240 },
    ts: { k: 'db', x: 800, y: 100, l: '__transaction_state', sub: 'orders-tx-0: Empty', w: 210 },
    p1: { k: 'chips', x: 530, y: 300, w: 320, l: 'payments-2', c: ['…'], mono: true },
    p2: { k: 'chips', x: 530, y: 400, w: 320, l: 'ledger-5', c: ['…'], mono: true },
    note: { k: 'text', x: 860, y: 330, w: 250, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Goal', h: 'Atomic writes across partitions',
      p: ['A payment service must write a record to `payments` **and** a record to `ledger`, and either both become visible or neither does. Idempotence cannot do this: it works per partition. **Transactions** make a group of writes to many partitions (and consumer offsets) **atomic**.', 'Consumers with `isolation.level=read_committed` see the records only once the transaction commits; aborted records are skipped.'],
      c: ['key', 'Transaction = all-or-nothing writes across partitions and topics.'],
      show: ['app', 'p1', 'p2', 'note'], o: { note: { t: 'payment + ledger entry: both or neither' } }, m: ['–', '–', '0'] },
    { tag: 'CONCEPT', n: 'transactional.id', h: 'transactional.id and InitProducerId',
      p: ['The producer is configured with a stable **`transactional.id`**, unique per logical producer instance (e.g. `orders-tx-0`). `initTransactions()` / `init_transactions()` sends `InitProducerId(transactional.id)` to the **transaction coordinator**: the broker leading the `__transaction_state` partition that the id hashes to.', 'The coordinator maps the transactional.id to a **producer id** (the same one across restarts) and **bumps the epoch**. It also completes or aborts any transaction left open by a previous incarnation.'],
      c: ['key', 'Same transactional.id → same PID, new epoch on every init.'],
      add: ['tc', 'ts'], f: [['app', 'tc', 'acc2', 'InitProducerId(orders-tx-0)'], ['tc', 'app', 'good', 'PID 9001, epoch 5']], o: { ts: { sub: 'orders-tx-0 → PID 9001 epoch 5: Empty' }, note: { t: 'hash("orders-tx-0") % 50 = 7 → coordinator = leader of __transaction_state-7' } }, m: ['Empty', '5', '0'] },
    { tag: 'CONCEPT', n: 'Fencing', h: 'Zombie fencing with epochs',
      p: ['Suppose the old instance (epoch 4) is not dead but paused (GC, network partition) — a **zombie**. When it wakes and tries to produce or commit, brokers and the coordinator see **epoch 4 < 5** and reject it with `PRODUCER_FENCED` / `INVALID_PRODUCER_EPOCH`. The zombie cannot write.', 'This is why each logical producer needs a **stable**, unique transactional.id: fencing only works if the replacement uses the same id.'],
      c: ['key', 'New instance bumps the epoch; the old one is fenced everywhere.'],
      o: { note: { t: 'zombie epoch 4 → PRODUCER_FENCED (fatal: close the producer)' } } },
    { tag: 'CONCEPT', n: 'Begin & add', h: 'Begin and register partitions',
      p: ['`begin_transaction()` is local. Before the first write to each partition, the producer tells the coordinator which partitions the transaction touches (`AddPartitionsToTxn`); the coordinator records them in `__transaction_state` (state **Ongoing**).', 'With KIP-890 (transaction protocol version 2, Kafka 4.0+), partitions are added implicitly when the produce request arrives, and the broker verifies a transaction is ongoing, preventing stray writes that caused “hanging” transactions.'],
      c: ['tip', 'The coordinator must know every partition so it can write markers to all of them.'],
      f: [['app', 'tc', 'acc2', 'AddPartitions(payments-2, ledger-5)']], o: { ts: { sub: 'Ongoing: payments-2, ledger-5' } }, m: ['Ongoing', '5', '2'] },
    { tag: 'CONCEPT', n: 'Produce', h: 'Transactional records go to the logs',
      p: ['The producer writes its records normally (idempotent, with PID 9001 and epoch 5) to payments-2 and ledger-5. They are **appended immediately** to the partition logs, but marked as transactional and not yet decided.', 'read_committed consumers will not see them (or anything after them in that partition) until the transaction is resolved.'],
      c: ['key', 'Records are written before commit; visibility is decided later by markers.'],
      f: [['app', 'p1', 'acc2', 'pay#77'], ['app', 'p2', 'acc2', 'ledger#77']], o: { p1: { c: ['…', 'pay#77'], hl: [1] }, p2: { c: ['…', 'ledger#77'], hl: [1] }, note: { t: 'Records appended with PID 9001 · undecided' } } },
    { tag: 'CONCEPT', n: 'Commit 1', h: 'Commit, phase 1: the decision',
      p: ['`commit_transaction()` sends `EndTxn(commit)` to the coordinator. The coordinator writes **PrepareCommit** to `__transaction_state` (replicated, acks=all). From this moment the transaction **will** commit, even if the coordinator crashes: its successor reads the log and finishes the job.', 'This is a two-phase commit where the coordinator’s log is the decision record.'],
      c: ['key', 'PrepareCommit in __transaction_state = the point of no return.'],
      f: [['app', 'tc', 'acc2', 'EndTxn(COMMIT)'], ['tc', 'ts', 'good', 'PrepareCommit']], o: { ts: { s: 'warn', sub: 'PrepareCommit' } }, m: ['PrepareCommit', '5', '2'] },
    { tag: 'CONCEPT', n: 'Commit 2', h: 'Commit, phase 2: markers',
      p: ['The coordinator sends `WriteTxnMarkers` to the leaders of payments-2 and ledger-5, which append a **COMMIT control record** (marker) to each partition. Then it writes **CompleteCommit** to `__transaction_state`.', 'Control records take an offset but are never returned to applications. read_committed consumers now see pay#77 and ledger#77. An abort works the same way with **ABORT** markers, and consumers skip the aborted records.'],
      c: ['key', 'COMMIT/ABORT markers in each partition make the outcome visible to consumers.'],
      f: [['tc', 'p1', 'good', 'COMMIT marker'], ['tc', 'p2', 'good', 'COMMIT marker']], o: { p1: { c: ['…', 'pay#77', 'C'], hl: [1, 2] }, p2: { c: ['…', 'ledger#77', 'C'], hl: [1, 2] }, ts: { s: 'good', sub: 'CompleteCommit' }, note: { t: 'markers written → visible to read_committed' } }, m: ['CompleteCommit', '5', '0'] },
    { tag: 'CONCEPT', n: 'Timeouts', h: 'Aborts and timeouts',
      p: ['Applications abort with `abort_transaction()` on errors. If a producer disappears mid-transaction, the coordinator aborts it after `transaction.timeout.ms` (producer setting, default 60 s; capped by broker `transaction.max.timeout.ms`, 15 min). A new instance with the same transactional.id aborts it immediately on init.', 'While a transaction is open, read_committed consumers of those partitions cannot advance past its first record: long transactions delay consumers (next lesson).'],
      c: ['warn', 'Keep transactions short; abandoned ones block read_committed readers until aborted.'],
      o: { ts: { s: '', sub: 'timeout 60 s → coordinator aborts' }, note: { t: 'transaction.timeout.ms=60000 (producer) ≤ transaction.max.timeout.ms=900000 (broker)' } } },
    { tag: 'THEORY', n: 'KIP-890', h: 'Theory: hanging transactions and KIP-890',
      p: ['A rare race could leave a **hanging transaction**: a late produce request from an aborted or timed-out transaction landing in a partition after the markers, starting a transaction the coordinator does not know about. That partition’s LSO then stuck forever, blocking read_committed consumers and compaction.', 'KIP-890 part 1 makes brokers verify that a transaction is ongoing before accepting transactional writes; part 2 (transaction version 2 in Kafka 4.0) bumps the epoch on every transaction so late requests from a previous transaction are fenced. Tools (`kafka-transactions.sh find-hanging / abort`) help clean up older clusters.'],
      c: ['tip', 'Kafka 4.x closes the hanging-transaction gap; older clusters need monitoring.'],
      o: { note: { t: 'kafka-transactions.sh --bootstrap-server b:9092 find-hanging --broker-id 3' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Kafka transactions',
      table: [['Step', 'What happens'], ['init', 'transactional.id → PID, epoch bump, fence old'], ['begin', 'Local state'], ['add partitions', 'Coordinator records them (implicit in TV2)'], ['produce', 'Records appended, undecided'], ['commit', 'PrepareCommit → markers → CompleteCommit'], ['abort/timeout', 'ABORT markers; consumers skip']],
      c: ['key', 'Transactions = idempotent producer + coordinator log + markers, with epoch fencing.'],
      o: { note: { t: 'Next: how read_committed consumers see transactions.' } } },
  ],
  code: { title: 'PYTHON · ATOMIC WRITE TO TWO TOPICS WITH A TRANSACTIONAL PRODUCER (confluent-kafka)', src: `import json
from confluent_kafka import Producer, KafkaException

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "transactional.id": "payments-tx-0",      # stable per logical producer instance
    "enable.idempotence": True,               # implied by transactional.id
    "transaction.timeout.ms": 60000,
})
producer.init_transactions()                  # get PID, bump epoch, fence zombies

def record_payment(payment):
    producer.begin_transaction()
    try:
        producer.produce("payments", key=payment["id"], value=json.dumps(payment).encode())
        entry = {"payment": payment["id"], "debit": payment["amount"], "account": payment["account"]}
        producer.produce("ledger", key=payment["account"], value=json.dumps(entry).encode())
        producer.commit_transaction()         # both visible to read_committed, or neither
    except KafkaException as e:
        err = e.args[0]
        if err.txn_requires_abort():
            producer.abort_transaction()      # records become invisible (ABORT markers)
        elif err.fatal():                     # e.g. fenced by a newer instance
            raise SystemExit(f"fatal: {err}")
        else:
            raise

record_payment({"id": "pay-77", "amount": 49.0, "account": "acct-9"})
print("committed")
# Java: producer.initTransactions(); producer.beginTransaction(); ... producer.commitTransaction();
#       catch ProducerFencedException -> close(); catch KafkaException -> abortTransaction();` },
  quiz: [
    ['Who stores the state of a transaction?', ['The producer only', 'The transaction coordinator in __transaction_state', '__consumer_offsets', 'ZooKeeper'], 1, 'Replicated log.'],
    ['What fences a zombie producer?', ['Its client.id', 'The epoch bump when a new instance with the same transactional.id initialises', 'A timeout only', 'ACLs'], 1, 'PRODUCER_FENCED.'],
    ['What makes committed transactional records visible to read_committed consumers?', ['The produce ack', 'COMMIT markers written to each partition', 'Consumer commit', 'Retention'], 1, 'Control records.'],
  ],
},

'read-committed': {
  min: 24, ref: 'KIP-98 (transactions: LSO, aborted transaction index) · KDG ch.8 (Exactly-Once Semantics) · Kafka docs: consumer config isolation.level · librdkafka CONFIGURATION.md · KIP-664 (tools for hanging transactions)',
  learn: ['Compare read_committed and read_uncommitted consumers', 'Define the last stable offset (LSO) and how it differs from the high watermark', 'Explain how aborted records are filtered using the aborted transaction index', 'Predict the latency cost of open and long transactions', 'Diagnose stuck consumers caused by hanging transactions'],
  met: ['HW', 'LSO', 'Visible to RC'],
  nodes: {
    pr: { x: 120, y: 110, l: 'Producers', i: 'user', sub: 'PID 7, 8, 9 + plain', w: 190 },
    log: { k: 'chips', x: 520, y: 110, w: 520, l: 'orders-0 (offset:record)', c: ['0:a', '1:T7', '2:b', '3:T8', '4:T7', '5:C7', '6:c', '7:A8', '8:T9', '9:d'], mono: true },
    rc: { x: 330, y: 300, l: 'read_committed consumer', i: 'user', sub: 'sees up to LSO', w: 240 },
    ru: { x: 700, y: 300, l: 'read_uncommitted consumer', i: 'user', sub: 'sees up to HW', w: 250 },
    idx: { k: 'db', x: 140, y: 430, l: '.txnindex', sub: 'aborted: PID 8 from 3', w: 200 },
    note: { k: 'text', x: 620, y: 440, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'The log', h: 'A partition with transactions in it',
      p: ['Transactional and plain records **interleave** in one partition. Here `T7` are records of producer 7’s transaction, `C7` its COMMIT marker; `T8` belongs to a transaction that was aborted (`A8`); `T9` is a transaction that is **still open**. Plain records a–d are not transactional.', 'Everything up to offset 9 is replicated, so the high watermark (HW) is 10. The question for a consumer is which of these records it should return.'],
      c: ['key', 'Transactional records are appended immediately; markers decide their fate later.'],
      show: ['pr', 'log', 'note'], f: [['pr', 'log', 'acc2', 'produce']], o: { log: { hl: [1, 4, 5] }, note: { t: 'HW = 10 · T9 (offset 8) has no marker yet' } }, m: ['10', '–', '–'] },
    { tag: 'CONCEPT', n: 'isolation.level', h: 'Two isolation levels',
      p: ['`isolation.level=read_uncommitted` returns every data record up to the HW, including records of open and aborted transactions. `isolation.level=read_committed` returns only records of **committed** transactions plus non-transactional records, and never past the **last stable offset**.', 'Defaults differ: the **Java** consumer defaults to `read_uncommitted`; **librdkafka** (confluent-kafka) defaults to `read_committed`. Kafka Streams sets read_committed when exactly-once is on.'],
      c: ['warn', 'Java consumers must opt in to read_committed or they will see aborted data.'],
      add: ['rc', 'ru'], f: [['log', 'rc', 'good', 'committed only'], ['log', 'ru', 'warn', 'everything']], o: { note: { t: 'Java default read_uncommitted · librdkafka default read_committed' } }, m: ['10', '–', '–'] },
    { tag: 'CONCEPT', n: 'LSO', h: 'The last stable offset',
      p: ['The **LSO** is the offset of the first record that belongs to a transaction **still open**; if none is open it equals the HW. Below the LSO every transaction’s outcome is known. Here T9 starts at offset 8, so **LSO = 8**.', 'A read_committed fetch is capped at the LSO, so offset 9 (`d`) is withheld even though it is a plain, replicated record: the consumer must return records in offset order, and it cannot pass T9 until T9 is decided.'],
      c: ['key', 'LSO = first offset of the earliest open transaction (or HW). read_committed reads below it.'],
      o: { log: { hl: [8], bad: [] }, rc: { sub: 'fetch limit = LSO 8' }, ru: { sub: 'fetch limit = HW 10' }, note: { t: 'LSO 8 < HW 10 · offsets 8–9 invisible to read_committed for now' } }, m: ['10', '8', '–'] },
    { tag: 'CONCEPT', n: 'Aborted index', h: 'Filtering aborted records',
      p: ['Aborted records (T8 at offset 3) are below the LSO, so they are in the fetched range. Brokers do not rewrite the log to remove them. Instead each segment has an **aborted transaction index** (`.txnindex`) listing (producer id, first offset, last offset) of aborted transactions.', 'For read_committed fetches the broker returns the aborted transactions overlapping the fetched range; the **client** drops records from those producer ids until it meets the ABORT marker. Control markers are never handed to the application.'],
      c: ['key', 'Brokers send the data plus a list of aborted transactions; clients filter.'],
      add: ['idx'], f: [['idx', 'rc', 'acc2', 'aborted: PID 8 @3']], o: { log: { hl: [3, 7], bad: [3] }, note: { t: 'Fetch response: records 0–7 + abortedTransactions=[{producerId 8, firstOffset 3}]' } } },
    { tag: 'CASE', n: 'What each sees', h: 'Case: what each consumer returns',
      p: ['read_committed returns **a, T7(1), b, T7(4), c**: offsets below the LSO, minus the aborted T8 and the markers. read_uncommitted returns **a, T7, b, T8, T7, c, T9, d**: aborted and undecided records included.', 'Notice T7’s records appear in their original offset positions, not bunched at commit time. Transactions decide visibility, not order.'],
      table: [['Offset', 'Record', 'read_committed', 'read_uncommitted'], ['1, 4', 'T7 (committed)', 'Yes', 'Yes'], ['3', 'T8 (aborted)', 'No', 'Yes'], ['5, 7', 'Markers', 'Never', 'Never'], ['8', 'T9 (open)', 'Not yet', 'Yes'], ['9', 'd (plain)', 'Not yet', 'Yes']],
      c: ['tip', 'read_uncommitted may expose data that is later rolled back.'],
      o: { rc: { sub: 'a, T7, b, T7, c' }, ru: { sub: 'a, T7, b, T8, T7, c, T9, d' } }, m: ['10', '8', '5'] },
    { tag: 'CONCEPT', n: 'Commit arrives', h: 'When the open transaction commits',
      p: ['Producer 9 commits; the coordinator writes a COMMIT marker C9 at offset 10, and the HW moves to 11. No transaction is open any more, so **LSO = HW = 11**.', 'The read_committed consumer’s next fetch returns T9 and d together. Their end-to-end latency includes the time the transaction stayed open, which is why a producer’s commit interval sets the floor for read_committed latency.'],
      c: ['key', 'A commit releases everything up to the next open transaction in one go.'],
      f: [['pr', 'log', 'good', 'COMMIT 9']], o: { log: { c: ['0:a', '1:T7', '2:b', '3:T8', '4:T7', '5:C7', '6:c', '7:A8', '8:T9', '9:d', '10:C9'], hl: [8, 9, 10], bad: [3] }, rc: { sub: 'now gets T9, d' }, note: { t: 'HW 11 · LSO 11 · read_committed latency ≈ time the transaction was open' } }, m: ['11', '11', '7'] },
    { tag: 'TRADE-OFF', n: 'Latency', h: 'Trade-off: open transactions delay everyone',
      p: ['The LSO is per **partition**, not per producer. One slow transaction holds back **all** later records in that partition, including plain records from unrelated producers. A Streams app committing every 100 ms adds ~100 ms; a batch job holding a transaction open for 10 minutes freezes read_committed readers of those partitions for 10 minutes.', 'Keep transactions short and bounded, and do not mix long-running transactional writers with latency-sensitive plain writers in the same topic.'],
      c: ['warn', 'One long transaction blocks every read_committed reader of that partition.'],
      o: { note: { t: 'Streams exactly_once_v2: commit.interval.ms defaults to 100 ms (vs 30 s at-least-once)' } } },
    { tag: 'CONCEPT', n: 'Offsets & lag', h: 'Gaps, positions and lag',
      p: ['Markers take offsets, so a transactional topic has **gaps**: a consumer at offset 9 that finishes T9 and d moves its position to 11, skipping marker 10. Never assume consecutive offsets in application logic.', 'End offsets differ by isolation level: `ListOffsets` returns the LSO to read_committed clients. Tools that compare a committed offset with the HW may show **lag 1** on a caught-up partition whose last entry is a marker, and real lag while a transaction stays open.'],
      c: ['tip', 'Offset gaps and “lag 1 forever” are normal on transactional topics.'],
      o: { rc: { sub: 'position 11 (skipped marker 10)' }, note: { t: 'committed 11 = HW 11 → lag 0 · committed 10 vs HW 11 → lag 1 (marker only)' } } },
    { tag: 'THEORY', n: 'Hanging', h: 'Theory: hanging transactions',
      p: ['If a transaction never gets a marker (pre-KIP-890 race, or coordinator bugs), the LSO is stuck at its first offset **forever**: read_committed consumers stall with growing lag, and the log cleaner will not compact past the LSO either.', 'Symptoms: read_committed lag rising while read_uncommitted readers are fine; `kafka-transactions.sh find-hanging` lists open transactions older than the timeout, and `kafka-transactions.sh abort` writes the missing ABORT marker (KIP-664). Kafka 4.0 transaction version 2 prevents new ones.'],
      c: ['warn', 'Stuck LSO = suspect a hanging transaction; find and abort it.'],
      o: { log: { c: ['…', '8:T9', '9:d', '10:e', '11:f'], hl: [1], bad: [1] }, rc: { sub: 'stalled at 8' }, ru: { sub: 'fine, at 12' }, note: { t: 'kafka-transactions.sh --bootstrap-server b:9092 abort --topic orders --partition 0 --start-offset 8' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: read_committed',
      table: [['Concept', 'Meaning'], ['HW', 'Replicated end; read_uncommitted limit'], ['LSO', 'First open transaction (or HW); read_committed limit'], ['.txnindex', 'Aborted ranges sent with fetches; client filters'], ['Markers', 'Take offsets, never delivered'], ['Long transaction', 'Delays whole partition'], ['Hanging', 'LSO stuck; find-hanging / abort']],
      c: ['key', 'read_committed = only committed data, below the LSO, at the cost of waiting for open transactions.'],
      o: { log: { c: ['0:a', '1:T7', '2:b', '3:T8', '4:T7', '5:C7', '6:c', '7:A8', '8:T9', '9:d', '10:C9'], hl: [], bad: [3] }, rc: { sub: 'sees up to LSO' }, ru: { sub: 'sees up to HW' }, note: { t: 'Next: consume–transform–produce with exactly-once.' } } },
  ],
  code: { title: 'PYTHON · COMPUTE THE LSO AND WHAT EACH ISOLATION LEVEL RETURNS', src: `# entries: (offset, producer_id or None, kind, value); kind: data | txn | commit | abort
LOG = [
    (0, None, "data", "a"), (1, 7, "txn", "T7-1"), (2, None, "data", "b"),
    (3, 8, "txn", "T8-1"), (4, 7, "txn", "T7-2"), (5, 7, "commit", None),
    (6, None, "data", "c"), (7, 8, "abort", None), (8, 9, "txn", "T9-1"),
    (9, None, "data", "d"),
]

def analyse(log, hw):
    open_first, pending, aborted = {}, {}, set()
    for off, pid, kind, _ in log:
        if off >= hw:
            break
        if kind == "txn":
            open_first.setdefault(pid, off)
            pending.setdefault(pid, []).append(off)
        elif kind in ("commit", "abort"):
            if kind == "abort":
                aborted.update(pending.get(pid, []))
            open_first.pop(pid, None)
            pending.pop(pid, None)
    lso = min(open_first.values(), default=hw)
    return lso, aborted

def visible(log, hw, isolation):
    lso, aborted = analyse(log, hw)
    limit = lso if isolation == "read_committed" else hw
    return [v for off, _, kind, v in log
            if off < limit and kind in ("data", "txn")
            and not (isolation == "read_committed" and off in aborted)]

hw = 10
lso, aborted = analyse(LOG, hw)
print("HW", hw, "LSO", lso, "aborted offsets", sorted(aborted))
print("read_committed  ", visible(LOG, hw, "read_committed"))
print("read_uncommitted", visible(LOG, hw, "read_uncommitted"))

LOG.append((10, 9, "commit", None))            # producer 9 commits
print("after commit: LSO", analyse(LOG, 11)[0], visible(LOG, 11, "read_committed"))

# Real consumer (confluent-kafka): read_committed is already the librdkafka default
# Consumer({"bootstrap.servers": "localhost:9092", "group.id": "billing",
#           "isolation.level": "read_committed", "enable.auto.commit": False})
# Java: props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");` },
  quiz: [
    ['What is the last stable offset?', ['The HW', 'The first offset of the earliest still-open transaction, or the HW if none', 'The log end offset', 'The committed offset'], 1, 'read_committed limit.'],
    ['How are aborted records hidden from read_committed consumers?', ['Brokers delete them', 'Brokers send aborted transaction ranges and the client filters', 'They are compacted', 'They are never written'], 1, '.txnindex.'],
    ['Default isolation.level for the Java consumer?', ['read_committed', 'read_uncommitted', 'serializable', 'none'], 1, 'librdkafka defaults to read_committed.'],
  ],
},

'eos-pipeline': {
  min: 26, ref: 'KIP-98, KIP-129 (Streams EOS), KIP-447 (producer scalability for EOS) · KDG ch.8 · Kafka Streams docs: processing.guarantee · confluent-kafka-python transactional examples',
  learn: ['Build a consume–transform–produce loop with exactly-once results', 'Explain sendOffsetsToTransaction and why offsets join the transaction', 'Contrast EOS v1 (producer per partition) with EOS v2 (KIP-447)', 'Handle aborts, rebalances and rewinding the consumer correctly', 'Configure Kafka Streams exactly_once_v2 and know its costs'],
  met: ['Txn state', 'Input offset', 'Output visible'],
  nodes: {
    in: { k: 'chips', x: 150, y: 110, w: 230, l: 'orders-3', c: ['40', '41', '42', '43'], mono: true },
    app: { x: 470, y: 240, l: 'Enricher instance', i: 'user', sub: 'consumer + transactional producer', w: 270 },
    out: { k: 'chips', x: 830, y: 110, w: 250, l: 'orders-enriched-1', c: ['…'], mono: true },
    gc: { k: 'db', x: 150, y: 400, l: 'Group coordinator', sub: '__consumer_offsets', w: 210 },
    tc: { x: 830, y: 400, l: 'Transaction coordinator', i: 'flag', sub: '__transaction_state', w: 240 },
    note: { k: 'text', x: 490, y: 440, w: 380, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'The pipeline', h: 'Consume, transform, produce',
      p: ['A service reads `orders`, enriches each order and writes `orders-enriched`. For each input record, two things must happen: the output record is written, and the input offset is committed. If they are separate (produce, then commit offsets), a crash between them reprocesses the input and **duplicates** the output.', 'Kafka’s answer is to put the **offset commit inside the same transaction** as the output records.'],
      c: ['key', 'Exactly-once in Kafka = outputs + input offsets committed atomically.'],
      show: ['in', 'app', 'out', 'gc', 'tc', 'note'], f: [['in', 'app', 'acc2', 'poll 40–42'], ['app', 'out', 'acc2', 'produce']], o: { in: { hl: [0, 1, 2] }, note: { t: 'Separate commit ⇒ crash window ⇒ duplicate outputs' } }, m: ['–', '40', 'no'] },
    { tag: 'CONCEPT', n: 'Setup', h: 'Configuration for both halves',
      p: ['Consumer: `enable.auto.commit=false` (offsets go through the producer) and `isolation.level=read_committed` (so upstream aborted data is ignored). Producer: a stable `transactional.id`, which implies idempotence and acks=all, then `init_transactions()` once.', 'Each loop iteration is one transaction covering a batch of polled records. Bigger batches amortise transaction cost; smaller ones lower latency for downstream read_committed consumers.'],
      c: ['tip', 'One transaction per poll batch, not per record.'],
      f: [['app', 'tc', 'acc2', 'InitProducerId']], o: { app: { sub: 'auto.commit off · read_committed · transactional.id' }, note: { t: 'commit cadence = latency floor for downstream readers' } }, m: ['Empty', '40', 'no'] },
    { tag: 'CONCEPT', n: 'Produce', h: 'Begin and write outputs',
      p: ['`begin_transaction()`, then transform records 40–42 and `produce()` the results. The outputs are appended to orders-enriched-1 immediately but are invisible to read_committed readers until the commit.', 'Nothing about the inputs has changed yet: the group’s committed offset for orders-3 is still 40.'],
      c: ['key', 'Outputs are written but undecided; input offsets are not yet committed.'],
      f: [['app', 'out', 'acc2', 'e40, e41, e42']], o: { out: { c: ['…', 'e40', 'e41', 'e42'], hl: [1, 2, 3] }, tc: { sub: 'Ongoing: enriched-1' } }, m: ['Ongoing', '40', 'no'] },
    { tag: 'CONCEPT', n: 'Send offsets', h: 'Offsets join the transaction',
      p: ['`send_offsets_to_transaction(consumer.position(assignment), consumer.consumer_group_metadata())` (Java: `sendOffsetsToTransaction(offsets, groupMetadata)`). The producer adds the group’s `__consumer_offsets` partition to the transaction and sends **TxnOffsetCommit** for offset 43 to the group coordinator.', 'That offset commit is itself a **transactional record** in __consumer_offsets: it takes effect only if the transaction commits.'],
      c: ['key', 'The consumer never commits; the producer commits offsets inside the transaction.'],
      f: [['app', 'tc', 'acc2', 'AddOffsetsToTxn'], ['app', 'gc', 'acc2', 'TxnOffsetCommit orders-3 → 43']], o: { gc: { sub: 'pending: orders-3 → 43' }, tc: { sub: 'Ongoing: enriched-1 + offsets' } }, m: ['Ongoing', '40 (43 pending)', 'no'] },
    { tag: 'CONCEPT', n: 'Commit', h: 'One commit decides both',
      p: ['`commit_transaction()`: the coordinator writes PrepareCommit, then COMMIT markers go to orders-enriched-1 **and** the __consumer_offsets partition. Outputs become visible and the committed offset becomes 43 at the same logical moment.', 'If the instance crashes before PrepareCommit, the transaction aborts: outputs are hidden and the offset stays 40, so a successor reprocesses 40–42 and its outputs are the only visible ones.'],
      c: ['key', 'Either outputs visible and offset 43, or neither: no duplicates, no loss.'],
      f: [['tc', 'out', 'good', 'COMMIT'], ['tc', 'gc', 'good', 'COMMIT']], o: { out: { c: ['…', 'e40', 'e41', 'e42', 'C'], hl: [1, 2, 3, 4] }, gc: { s: 'good', sub: 'orders-3 committed 43' }, tc: { s: 'good', sub: 'CompleteCommit' }, in: { hl: [3] } }, m: ['CompleteCommit', '43', 'yes'] },
    { tag: 'CASE', n: 'Abort & rewind', h: 'Case: abort must rewind the consumer',
      p: ['Suppose producing e45 fails with an abortable error. `abort_transaction()` hides e43–e44 and drops the pending offset. But the **consumer’s in-memory position** already moved past 45. If the loop just carries on, it would skip 43–45: silent loss.', 'After an abort, **seek each assigned partition back to its committed offset** (or close and rejoin). Only then retry.'],
      c: ['warn', 'Abort undoes Kafka state, not your consumer position: seek back to committed.'],
      f: [['tc', 'out', 'bad', 'ABORT']], o: { out: { c: ['…', 'e42', 'C', 'e43', 'e44', 'A'], hl: [], bad: [3, 4] }, in: { hl: [3] }, app: { sub: 'seek(orders-3, 43)' }, note: { t: 'position 46 → seek to committed 43 → retry' } }, m: ['CompleteAbort', '43', 'no'] },
    { tag: 'THEORY', n: 'EOS v1', h: 'Theory: fencing zombies in EOS v1',
      p: ['A zombie instance that lost its partitions in a rebalance may still try to commit outputs and offsets for them. The original design (KIP-98/129, Streams `exactly_once`) fenced it by giving each **input partition** its own transactional.id (`app-taskId`): whoever owns the partition inits that id and fences the previous owner.', 'Cost: one producer per input partition per instance. An app with 1,000 input partitions ran 1,000 producers, each with its own buffers, connections and coordinator traffic.'],
      c: ['tip', 'EOS v1: transactional.id per partition ⇒ many producers.'],
      o: { note: { t: 'v1: producers = input partitions (e.g. 1,000)' } } },
    { tag: 'CONCEPT', n: 'EOS v2', h: 'EOS v2 (KIP-447): fencing by group generation',
      p: ['KIP-447 (brokers 2.5+) lets **one producer per instance** (Streams: per thread) handle any number of partitions. The consumer group metadata passed with the offsets carries the **generation id and member id**. The group coordinator rejects TxnOffsetCommit from a stale generation, so a zombie that missed a rebalance is fenced and its transaction aborts.', 'KIP-447 also makes a newly assigned consumer wait (`UNSTABLE_OFFSET_COMMIT`) while a pending transactional offset commit for its partition is undecided, so it never starts from a stale offset.'],
      c: ['key', 'EOS v2: group generation fences zombies; one producer per instance.'],
      f: [['app', 'gc', 'acc2', 'offsets + generation 12']], o: { gc: { sub: 'generation 12 · stale gen 11 → fenced' }, note: { t: 'v2: producers = instances/threads; transactional.id just stable & unique' } } },
    { tag: 'CONCEPT', n: 'Streams', h: 'Kafka Streams does all of this for you',
      p: ['`processing.guarantee=exactly_once_v2` turns on the whole protocol: read_committed consumers, transactional producers per thread, offsets and **state-store changelog writes** in the same transaction, and `commit.interval.ms` reduced to 100 ms. `exactly_once` (v1) and `exactly_once_beta` were deprecated in 3.0 and removed in 4.0.', 'State stores are restored from changelogs, which are also written transactionally, so local state matches the committed offsets after a crash.'],
      c: ['tip', 'For Kafka→Kafka processing, Streams exactly_once_v2 is the default way to get EOS.'],
      o: { note: { t: 'props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2)' } } },
    { tag: 'TRADE-OFF', n: 'Costs', h: 'Trade-off: what EOS costs',
      p: ['Per transaction: InitProducerId once, AddPartitions/AddOffsets, TxnOffsetCommit, EndTxn, and one marker per touched partition. With 100 ms commits this is modest throughput overhead (Confluent measured a few percent) but adds commit-interval latency for downstream readers.', 'Limits: it covers Kafka reads and writes only; side effects (HTTP calls, emails, DB writes) inside the loop are **not** rolled back by an abort and may repeat.'],
      c: ['warn', 'Aborts roll back Kafka writes, not external side effects.'],
      table: [['Aspect', 'At-least-once', 'EOS v2'], ['Duplicates in output', 'Possible', 'None for read_committed'], ['Latency', 'Low', '+ commit interval'], ['Throughput', 'Baseline', 'Slightly lower'], ['External effects', 'Repeat', 'Still repeat']],
      o: { note: { t: 'EOS scope: Kafka in → Kafka out (+ offsets, + changelogs)' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: exactly-once pipelines',
      table: [['Step', 'Call'], ['Init', 'init_transactions()'], ['Each batch', 'begin → produce outputs'], ['Offsets', 'send_offsets_to_transaction(positions, group metadata)'], ['Decide', 'commit_transaction() / abort + seek back'], ['Fencing', 'v2: group generation; v1: id per partition'], ['Streams', 'exactly_once_v2']],
      c: ['key', 'Outputs and input offsets in one transaction, zombies fenced by generation.'],
      o: { note: { t: 'Next: exactly-once with external systems.' } } },
  ],
  code: { title: 'PYTHON · EXACTLY-ONCE CONSUME–TRANSFORM–PRODUCE LOOP (confluent-kafka)', src: `import json
from confluent_kafka import Consumer, Producer, KafkaException

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "enricher",
    "enable.auto.commit": False,              # offsets are committed by the producer
    "isolation.level": "read_committed",
    "auto.offset.reset": "earliest",
})
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "transactional.id": "enricher-pod-0",     # stable and unique per instance (EOS v2)
})
producer.init_transactions()
consumer.subscribe(["orders"])

def enrich(order):
    return {**order, "region": "EU" if order["country"] in ("DE", "FR") else "OTHER"}

def rewind_to_committed():
    for tp in consumer.committed(consumer.assignment(), timeout=10):
        if tp.offset >= 0:
            consumer.seek(tp)

while True:
    msgs = consumer.consume(num_messages=500, timeout=1.0)
    if not msgs:
        continue
    producer.begin_transaction()
    try:
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            out = enrich(json.loads(m.value()))
            producer.produce("orders-enriched", key=m.key(), value=json.dumps(out).encode())
        producer.send_offsets_to_transaction(
            consumer.position(consumer.assignment()),
            consumer.consumer_group_metadata())   # generation id fences zombies
        producer.commit_transaction()
    except KafkaException as e:
        err = e.args[0]
        if err.fatal():                          # fenced: another instance took over
            raise
        producer.abort_transaction()
        rewind_to_committed()                    # abort does not move the consumer back
# Java: producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
# Streams: processing.guarantee=exactly_once_v2` },
  quiz: [
    ['How are input offsets committed in an exactly-once pipeline?', ['consumer.commit() after the transaction', 'Through the producer with send_offsets_to_transaction inside the transaction', 'Auto-commit', 'They are not committed'], 1, 'Atomic with outputs.'],
    ['What fences zombies in EOS v2?', ['One transactional.id per partition', 'The consumer group generation sent with the offsets', 'ACLs', 'Timeouts only'], 1, 'KIP-447.'],
    ['After abort_transaction(), what must the loop do?', ['Nothing', 'Seek the consumer back to the committed offsets', 'Restart the broker', 'Commit offsets manually'], 1, 'Position moved on.'],
  ],
},

'eos-external': {
  min: 24, ref: 'KDG ch.4 (storing offsets outside Kafka) and ch.8 · DEDS ch.4 · DDIA ch.11 (idempotence, end-to-end argument) · KIP-618 (exactly-once source connectors) · Kafka docs: consumer seek / assignment callbacks',
  learn: ['Explain why Kafka transactions stop at Kafka’s boundary', 'Make sinks idempotent with upserts, dedup keys and conditional writes', 'Store consumer offsets in the same database transaction as results', 'Use idempotency keys for external APIs and know the outbox pattern', 'State the limits of exactly-once with side effects'],
  met: ['Effects applied', 'Offset stored', 'Duplicates'],
  nodes: {
    t: { k: 'chips', x: 140, y: 120, w: 220, l: 'payments-0', c: ['70', '71', '72', '73'], mono: true },
    co: { x: 420, y: 240, l: 'Sink consumer', i: 'user', sub: 'Python service', w: 200 },
    db: { k: 'db', x: 780, y: 140, l: 'Postgres', sub: 'ledger + kafka_offsets', w: 230 },
    api: { x: 780, y: 340, l: 'Email / REST API', i: 'cloud', sub: 'external side effect', w: 220 },
    note: { k: 'text', x: 360, y: 440, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'The boundary', h: 'Where Kafka’s guarantee ends',
      p: ['Kafka transactions cover writes to Kafka partitions and offsets in `__consumer_offsets`. They cannot include a Postgres row or an HTTP call: Kafka does not take part in external two-phase commit (no XA).', 'So a consumer that writes to a database and then commits offsets to Kafka has the classic crash window: effect done, offset not committed, record processed again.'],
      c: ['key', 'Kafka EOS ends at Kafka; external effects need their own strategy.'],
      show: ['t', 'co', 'db', 'note'], f: [['t', 'co', 'acc2', 'poll 70–72'], ['co', 'db', 'acc2', 'INSERT ledger']], o: { note: { t: 'crash after DB commit, before Kafka offset commit ⇒ duplicates' } }, m: ['3', 'Kafka (later)', '?'] },
    { tag: 'CONCEPT', n: 'Upsert', h: 'Idempotent writes: upserts by natural key',
      p: ['The simplest fix is making the write **idempotent**: the same record applied twice leaves the same state. Upsert by a key derived from the event (`payment_id`), or `INSERT ... ON CONFLICT (payment_id) DO NOTHING`.', 'It works when the effect is a **set** operation (“payment 71 exists with amount 49”), not an **increment** (“add 49 to the balance”). Increments need the techniques below.'],
      c: ['key', 'Set-style writes keyed by event id are naturally idempotent.'],
      o: { db: { sub: 'UPSERT ledger(payment_id …)' }, note: { t: 'INSERT INTO ledger(payment_id, amount) VALUES (71, 49) ON CONFLICT (payment_id) DO NOTHING' } }, m: ['3', 'Kafka (later)', '0'] },
    { tag: 'CONCEPT', n: 'Dedup table', h: 'Deduplication tables for non-idempotent effects',
      p: ['For increments, record **which events were applied** in the same DB transaction as the effect: insert the event id into `processed_events`; if it already exists, skip the effect. The primary key on event id is the guard.', 'Keep the table bounded with a TTL longer than any plausible replay window (e.g. retention plus a margin), or use the offset approach next, which needs only one row per partition.'],
      c: ['tip', 'processed_events(event_id PK) + effect, in one DB transaction.'],
      o: { db: { sub: 'processed_events + balance += 49' }, note: { t: 'BEGIN; INSERT processed_events(71); UPDATE balance … ; COMMIT  (duplicate key ⇒ skip)' } } },
    { tag: 'CONCEPT', n: 'Offsets in DB', h: 'Store offsets with the results',
      p: ['Make the **database** the source of truth for progress: in one DB transaction, apply the effects of a batch **and** upsert `kafka_offsets(topic, partition, next_offset)`. Do not commit offsets to Kafka at all (or only for monitoring).', 'The DB transaction is atomic, so effects and progress can never disagree: this is exactly-once into the database, using the same idea as Kafka transactions but with the DB’s own commit.'],
      c: ['key', 'Effects + offset in one DB transaction = exactly-once into the DB.'],
      f: [['co', 'db', 'good', 'BEGIN; effects; offset=73; COMMIT']], o: { db: { s: 'good', sub: 'ledger + kafka_offsets(payments,0)=73' }, t: { hl: [3] } }, m: ['3', 'DB: 73', '0'] },
    { tag: 'CONCEPT', n: 'Seek on assign', h: 'Resume from the database on assignment',
      p: ['On startup and in the **on_assign** callback, read `next_offset` for each assigned partition from the DB and set it on the partitions before fetching (confluent-kafka: set `tp.offset` and call `consumer.assign(partitions)` inside on_assign; Java: `consumer.seek()` in `onPartitionsAssigned`).', 'Kafka’s committed offsets are ignored, so `enable.auto.commit=false`. A crash before the DB commit rolls back both effect and offset; the successor resumes exactly where the DB says.'],
      c: ['warn', 'Forgetting to seek on assignment silently falls back to Kafka offsets or auto.offset.reset.'],
      f: [['db', 'co', 'acc2', 'next_offset 73']], o: { co: { sub: 'on_assign → seek(payments-0, 73)' }, note: { t: 'crash before COMMIT ⇒ DB still says 70 ⇒ reprocess 70–72 once' } } },
    { tag: 'CONCEPT', n: 'API keys', h: 'External APIs: idempotency keys',
      p: ['You cannot put a REST call in a DB transaction. Instead send an **idempotency key** derived from the event (e.g. `payment-71`) so the provider returns the first result for repeats. Many payment APIs support this header.', 'Without provider support, record “intent sent” before calling, reconcile later, and accept that some effects (an email, an SMS) may happen twice. That is a business decision, not a configuration.'],
      c: ['tip', 'Idempotency-Key: payment-71 makes retries safe at the provider.'],
      add: ['api'], f: [['co', 'api', 'acc2', 'Idempotency-Key: payment-71']], o: { api: { sub: 'repeat key → same result' } } },
    { tag: 'CONCEPT', n: 'Outbox', h: 'The other direction: DB → Kafka',
      p: ['A service that updates its DB and must publish an event has the mirror problem: DB commit then produce can lose the event; produce then DB commit can publish an event for a rolled-back change.', 'The **transactional outbox** writes the event into an `outbox` table in the same DB transaction; a relay (often Debezium CDC) publishes it to Kafka at-least-once, and consumers dedupe by event id. Module 14 covers it in depth.'],
      c: ['key', 'Outbox: write event to a table atomically, relay it to Kafka later.'],
      f: [['db', 't', 'acc2', 'outbox → CDC → Kafka']], o: { note: { t: 'Never dual-write (DB + Kafka) without an outbox or CDC' } } },
    { tag: 'CASE', n: 'Connect', h: 'Case: Kafka Connect and exactly-once',
      p: ['Sink connectors often implement the offsets-with-results approach: the JDBC sink can upsert by key; the S3 sink writes files whose names encode partition and offsets, so rewrites produce the same objects. Source connectors gained exactly-once support with **KIP-618** (Kafka 3.3): the worker writes records and source offsets in one Kafka transaction (`exactly.once.source.support=enabled`).', 'Check each connector’s documentation: guarantees are per connector, not per Connect cluster.'],
      c: ['tip', 'Ask of every connector: is it idempotent, transactional, or at-least-once?'],
      table: [['Component', 'Typical guarantee'], ['JDBC sink (upsert)', 'Effectively-once'], ['S3 sink (deterministic files)', 'Exactly-once files'], ['Source with KIP-618', 'Exactly-once into Kafka'], ['HTTP sink', 'At-least-once']],
      o: { note: { t: 'exactly.once.source.support=enabled (worker) · exactly.once.support=required (connector)' } } },
    { tag: 'THEORY', n: 'Limits', h: 'Theory: the end-to-end argument',
      p: ['Each hop can be exactly-once only relative to the state it controls. Users still see duplicates if any hop (a mobile client retry, an email sender) repeats without dedup. The end-to-end argument (Saltzer, Reed, Clark) says correctness must ultimately be checked at the endpoints: **carry a unique id from the origin** and dedupe where effects become visible.', 'That id also enables reconciliation jobs: compare event ids in Kafka with effect ids in sinks to measure loss and duplication.'],
      c: ['key', 'Propagate an event id end to end; dedupe at the edge that users see.'],
      o: { note: { t: 'event_id generated at the source, carried in headers and keys to every sink' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: exactly-once beyond Kafka',
      table: [['Situation', 'Technique'], ['Set-style DB write', 'Upsert by event id'], ['Increment / non-idempotent', 'Dedup table in same DB txn'], ['Whole sink', 'Offsets stored in DB txn + seek on assign'], ['External API', 'Idempotency key'], ['DB → Kafka', 'Outbox + CDC'], ['Email / SMS', 'Accept or reconcile']],
      c: ['key', 'Atomic (offsets with results) or idempotent (keys): pick one per sink.'],
      o: { note: { t: 'Next module: serialization and Schema Registry.' } } },
  ],
  code: { title: 'PYTHON · EXACTLY-ONCE INTO A DATABASE: OFFSETS STORED IN THE SAME TRANSACTION (sqlite3 simulation)', src: `import random
import sqlite3

EVENTS = [(off, f"acct-{off % 3}", 10.0) for off in range(300)]   # (offset, account, amount)
TP = "payments-0"

def fresh_db():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE balances(account TEXT PRIMARY KEY, amount REAL);
        CREATE TABLE kafka_offsets(tp TEXT PRIMARY KEY, next_offset INTEGER);
    """)
    return db

def apply(db, acct, amt):
    db.execute("INSERT INTO balances VALUES (?, ?) ON CONFLICT(account) "
               "DO UPDATE SET amount = amount + excluded.amount", (acct, amt))

def run(mode, crash_p=0.03, batch=20, seed=7):
    random.seed(seed)
    db, kafka_committed = fresh_db(), 0
    while True:
        if mode == "offsets_in_db":
            row = db.execute("SELECT next_offset FROM kafka_offsets WHERE tp = ?", (TP,)).fetchone()
            start = row[0] if row else 0                  # seek on assign
        else:
            start = kafka_committed
        if start >= len(EVENTS):
            break
        try:
            with db:                                      # one DB transaction
                for off, acct, amt in EVENTS[start:start + batch]:
                    if random.random() < crash_p:
                        raise RuntimeError("crash mid-batch")
                    apply(db, acct, amt)
                end = min(start + batch, len(EVENTS))
                if mode == "offsets_in_db":
                    db.execute("INSERT INTO kafka_offsets VALUES (?, ?) ON CONFLICT(tp) "
                               "DO UPDATE SET next_offset = excluded.next_offset", (TP, end))
            if mode == "commit_to_kafka_after" and random.random() < crash_p * 5:
                continue                                  # crash before the Kafka commit
            kafka_committed = end
        except RuntimeError:
            pass                                          # DB rolled back; restart
    total = db.execute("SELECT SUM(amount) FROM balances").fetchone()[0]
    return total

expected = sum(a for _, _, a in EVENTS)
for mode in ("commit_to_kafka_after", "offsets_in_db"):
    total = run(mode)
    print(f"{mode:22s} total={total:7.1f} expected={expected:7.1f} extra={total - expected:6.1f}")
# Real consumer: Consumer({..., "enable.auto.commit": False}); in on_assign read next_offset
# from the DB, set tp.offset for each partition, then consumer.assign(partitions).` },
  quiz: [
    ['Why can Kafka transactions not cover a Postgres write?', ['Too slow', 'Kafka does not take part in external two-phase commit', 'Postgres lacks transactions', 'It can'], 1, 'No XA.'],
    ['How do you get exactly-once into a database without Kafka transactions?', ['Auto-commit', 'Store offsets in the same DB transaction as the results and seek on assign', 'acks=all', 'Bigger batches'], 1, 'DB is source of truth.'],
    ['What makes a REST call safe to retry?', ['Retries=0', 'An idempotency key derived from the event', 'TLS', 'Compression'], 1, 'Provider dedupes.'],
  ],
},
};
