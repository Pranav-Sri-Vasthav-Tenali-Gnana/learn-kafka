// Module 06 · Consumers in Depth (KDG ch.4, KIP-62/345/429/848). Original text; books cited as further reading.
export default {
'consumer-groups': {
  min: 22, ref: 'KDG ch.4 (Kafka Consumers) · Kafka docs: Consumer configs, group coordinator · KIP-429, KIP-848 · DDIA ch.11',
  learn: ['Explain consumer groups and the one-partition-one-consumer rule', 'Locate the group coordinator and describe its role', 'Compare range, round-robin, sticky and cooperative-sticky assignors', 'Scale consumers and understand idle consumers', 'Use multiple groups for independent fan-out'],
  met: ['Members', 'Partitions', 'Idle'],
  nodes: {
    t: { k: 'chips', x: 200, y: 240, w: 300, l: 'orders (6 partitions)', c: ['P0', 'P1', 'P2', 'P3', 'P4', 'P5'], mono: true },
    c1: { x: 600, y: 110, l: 'Consumer A', i: 'user', sub: 'billing', w: 170 },
    c2: { x: 600, y: 240, l: 'Consumer B', i: 'user', sub: 'billing', w: 170 },
    c3: { x: 600, y: 370, l: 'Consumer C', i: 'user', sub: 'billing', w: 170 },
    co: { x: 880, y: 240, l: 'Group coordinator', i: 'flag', sub: 'broker 2', w: 200 },
    note: { k: 'text', x: 500, y: 470, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Group', h: 'A consumer group shares the work',
      p: ['Consumers that set the same `group.id` form a **consumer group**. Kafka divides the topic’s partitions among the group’s members: **each partition is consumed by exactly one member of the group** at a time, while one member may own several partitions.', 'This gives both parallelism (more members, more throughput) and per-partition ordering (one reader per partition).'],
      c: ['key', 'Within a group: one partition → one consumer. One consumer → zero or more partitions.'],
      show: ['t', 'c1', 'note'], f: [['t', 'c1', 'acc2', 'P0–P5']], o: { c1: { sub: 'billing · P0–P5' }, note: { t: 'group.id=billing, 1 member owns all 6 partitions' } }, m: ['1', '6', '0'] },
    { tag: 'CONCEPT', n: 'Scale out', h: 'Adding consumers spreads partitions',
      p: ['Start two more instances with `group.id=billing`. The group **rebalances**: partitions are reassigned so each of the three consumers owns two. Throughput can roughly triple if processing was the bottleneck.', 'Consumers can run anywhere: threads, processes, pods. What matters is that they share `group.id`.'],
      c: ['key', 'Scale consumption by adding members, up to the number of partitions.'],
      add: ['c2', 'c3'], o: { c1: { sub: 'billing · P0, P1' }, c2: { sub: 'billing · P2, P3' }, c3: { sub: 'billing · P4, P5' }, note: { t: '3 members × 2 partitions' } }, f: [['t', 'c1', 'acc2', 'P0,P1'], ['t', 'c2', 'acc2', 'P2,P3'], ['t', 'c3', 'acc2', 'P4,P5']], m: ['3', '6', '0'] },
    { tag: 'CONCEPT', n: 'Idle', h: 'More consumers than partitions: idle members',
      p: ['A 7th consumer in a group for a 6-partition topic gets **no partitions**: it sits idle as a hot standby. Partition count is the **upper bound on parallelism** for a group.', 'Plan partitions for the maximum consumer parallelism you expect. (Share groups, KIP-932, remove this limit for queue-style consumption; module 01 mentioned them.)'],
      c: ['warn', 'Consumers beyond the partition count do nothing.'],
      o: { note: { t: '7 consumers, 6 partitions → 1 idle standby' } }, m: ['7', '6', '!1'] },
    { tag: 'CONCEPT', n: 'Coordinator', h: 'The group coordinator',
      p: ['Each group is managed by a **group coordinator**: the broker that leads the partition of `__consumer_offsets` the group maps to (`hash(group.id) % 50` by default). Consumers find it with a `FindCoordinator` request.', 'The coordinator tracks membership through heartbeats, runs rebalances, and stores committed offsets (written to `__consumer_offsets`).'],
      c: ['key', 'Coordinator = leader of the group’s __consumer_offsets partition.'],
      add: ['co'], f: [['c1', 'co', 'acc2', 'FindCoordinator / heartbeat'], ['c2', 'co', 'acc2', 'heartbeat'], ['c3', 'co', 'acc2', 'heartbeat']], o: { co: { s: 'good' }, note: { t: 'abs(hash("billing")) % 50 = 17 → leader of __consumer_offsets-17 = broker 2' } } },
    { tag: 'THEORY', n: 'Classic protocol', h: 'Theory: who computes the assignment (classic protocol)',
      p: ['In the classic protocol, members send `JoinGroup` to the coordinator, which picks one member as **group leader**. The leader receives all members’ subscriptions, runs the **assignor** client-side and sends the result in `SyncGroup`; the coordinator distributes each member’s share.', 'Running the assignor in the client let teams plug in custom strategies without broker changes. KIP-848 (lesson 5) moves assignment to the broker.'],
      c: ['tip', 'Classic: client-side assignment by an elected group leader. KIP-848: broker-side.'],
      o: { c1: { badge: 'GROUP LEADER' }, note: { t: 'JoinGroup → leader runs assignor → SyncGroup' } } },
    { tag: 'CONCEPT', n: 'Assignors', h: 'Partition assignment strategies',
      p: ['`partition.assignment.strategy` chooses the assignor. **Range** assigns consecutive partitions per topic (co-locates the same partition number across topics, but can be uneven). **RoundRobin** spreads all partitions evenly. **Sticky** balances while keeping existing assignments where possible. **CooperativeSticky** does the same and supports incremental rebalancing.', 'Java default (3.x/4.x): `[RangeAssignor, CooperativeStickyAssignor]`. librdkafka default: `range,roundrobin`; set `cooperative-sticky` explicitly to get incremental rebalances.'],
      table: [['Assignor', 'Balance', 'Stability', 'Rebalance type'], ['range', 'Per topic, may skew', 'Low', 'Eager'], ['roundrobin', 'Even', 'Low', 'Eager'], ['sticky', 'Even', 'High', 'Eager'], ['cooperative-sticky', 'Even', 'High', 'Incremental']],
      c: ['tip', 'Prefer cooperative-sticky (or the new protocol) for fewer stop-the-world pauses.'],
      o: { c1: { badge: null }, note: { t: 'partition.assignment.strategy=cooperative-sticky' } } },
    { tag: 'CASE', n: 'Range skew', h: 'Case: range assignor skew',
      p: ['Group of 3 consumes 4 topics with 4 partitions each. Range assigns per topic: partitions 0–1 to A, 2 to B, 3 to C, **for each topic**. A gets 8 partitions; B and C get 4 each.', 'RoundRobin or sticky would give 16 ÷ 3 ≈ 5–6 each. Range is still useful when you need the same partition numbers of two topics on one consumer (manual joins).'],
      c: ['warn', 'Range skews when partition counts do not divide evenly across many topics.'],
      o: { c1: { sub: '8 partitions', s: 'warn' }, c2: { sub: '4 partitions' }, c3: { sub: '4 partitions' }, note: { t: 'range: A gets P0,P1 of every topic → 8 vs 4 vs 4' } }, m: ['3', '16', '0'] },
    { tag: 'CONCEPT', n: 'Fan-out', h: 'Multiple groups read independently',
      p: ['A second group, `analytics`, reading the same topic gets **all** partitions again, with its own offsets. Groups do not interfere: billing can be hours behind while analytics is caught up.', 'This is Kafka’s publish-subscribe: each **group** receives every record once; within a group, records are divided.'],
      c: ['key', 'Across groups: broadcast. Within a group: divide.'],
      o: { c1: { s: '', sub: 'billing · P0, P1' }, c3: { sub: 'analytics · P0–P5', s: 'good' }, note: { t: 'billing and analytics each read all 6 partitions, with separate offsets' } }, m: ['2 groups', '6', '0'] },
    { tag: 'CASE', n: 'Inspect', h: 'Inspecting groups',
      p: ['`kafka-consumer-groups.sh --bootstrap-server b:9092 --describe --group billing` lists each partition’s owner (consumer id, host), current committed offset, log end offset and **lag**. `--members --verbose` shows assignments per member; `--state` shows the group state (Stable, PreparingRebalance, CompletingRebalance, Empty, Dead).', 'From Python, `AdminClient.describe_consumer_groups` and `list_consumer_group_offsets` give the same information.'],
      c: ['tip', 'describe --group shows owners, offsets and lag per partition.'],
      o: { note: { t: 'TOPIC orders PARTITION 3 CURRENT-OFFSET 9120 LOG-END-OFFSET 9180 LAG 60 CONSUMER-ID billing-2-…' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: consumer groups',
      table: [['Concept', 'Takeaway'], ['group.id', 'Members share partitions'], ['Rule', 'One partition → one member per group'], ['Max parallelism', 'Partition count'], ['Coordinator', 'Leader of group’s __consumer_offsets partition'], ['Assignors', 'range, roundrobin, sticky, cooperative-sticky'], ['Fan-out', 'Each group gets every record']],
      c: ['key', 'Groups give scalable, ordered consumption; separate groups give independent subscribers.'],
      o: { note: { t: 'Next: the poll loop that drives every consumer.' } } },
  ],
  code: { title: 'PYTHON · A GROUP CONSUMER WITH ASSIGNMENT LOGGING (confluent-kafka)', src: `from confluent_kafka import Consumer

def on_assign(consumer, partitions):
    print("assigned:", [f"{p.topic}-{p.partition}" for p in partitions])

def on_revoke(consumer, partitions):
    print("revoked:", [f"{p.topic}-{p.partition}" for p in partitions])

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "partition.assignment.strategy": "cooperative-sticky",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke)

try:
    for _ in range(100):
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        print(f"{msg.topic()}-{msg.partition()}@{msg.offset()} key={msg.key()}")
finally:
    consumer.close()        # leaves the group promptly so partitions move at once

# Run 3 copies of this script: each logs the partitions it was assigned.
# Java: props.put("partition.assignment.strategy", CooperativeStickyAssignor.class.getName());` },
  quiz: [
    ['Within one group, how many consumers read a partition at once?', ['All', 'Exactly one', 'Two', 'None'], 1, 'Exclusive.'],
    ['10 consumers in a group, 6 partitions. Idle consumers?', ['0', '4', '6', '10'], 1, '10 − 6.'],
    ['Two different groups on one topic each receive…', ['Half the records', 'Every record', 'Nothing', 'Only new partitions'], 1, 'Independent.'],
  ],
},

'poll-loop': {
  min: 22, ref: 'KDG ch.4 (the poll loop, configuring consumers) · Kafka docs: Consumer configs · KIP-62 (background heartbeat, max.poll.interval.ms) · librdkafka docs',
  learn: ['Write a correct poll loop and shut it down cleanly', 'Understand prefetching and the fetch settings that shape it', 'Separate liveness (heartbeats, session.timeout.ms) from progress (max.poll.interval.ms)', 'Avoid the slow-processing rebalance loop', 'Use pause/resume and threading safely'],
  met: ['Fetched', 'Processing', 'Poll gap'],
  nodes: {
    loop: { x: 160, y: 240, l: 'App poll loop', i: 'play', sub: 'while running: poll()', w: 210 },
    q: { k: 'chips', x: 480, y: 240, w: 260, l: 'prefetch queue', c: ['batch', 'batch', 'batch'], mono: true },
    fet: { x: 480, y: 100, l: 'Fetcher', i: 'route', sub: 'background', w: 170 },
    hb: { x: 480, y: 380, l: 'Heartbeat thread', i: 'clock', sub: 'every 3 s', w: 200 },
    br: { x: 830, y: 100, l: 'Partition leaders', i: 'server', w: 200 },
    co: { x: 830, y: 380, l: 'Group coordinator', i: 'flag', w: 200 },
    note: { k: 'text', x: 500, y: 480, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Loop', h: 'Everything happens through poll()',
      p: ['A consumer’s life is a loop: `poll()` returns records (or nothing after a timeout); you process them; you poll again. In confluent-kafka-python, `poll(timeout)` returns one message and `consume(num_messages, timeout)` returns a list.', 'poll() also drives the client: it triggers rebalance callbacks, delivers errors, and (in Java) runs auto-commit. A consumer that stops polling is, to Kafka, a consumer that has stopped working.'],
      c: ['key', 'Poll often. poll() is how a consumer gets data, callbacks and progress.'],
      show: ['loop', 'q', 'note'], o: { note: { t: 'while running: msgs = consumer.consume(500, timeout=1.0); process(msgs)' } }, m: ['0', '0', '–'] },
    { tag: 'CONCEPT', n: 'Prefetch', h: 'Fetching happens in the background',
      p: ['The client fetches ahead of your loop: background fetches fill an internal queue, so poll() usually returns data from memory without a network round trip. Fetch requests go to each partition’s leader (or a follower with client.rack) and wait for data per `fetch.min.bytes` (1 byte) and `fetch.max.wait.ms` (500 ms).', 'Sizes: `fetch.max.bytes` (50 MB per request), `max.partition.fetch.bytes` (1 MB per partition). librdkafka also has `queued.max.messages.kbytes` (64 MB) bounding the prefetch queue.'],
      c: ['tip', 'Raise fetch.min.bytes for throughput (fewer, fuller fetches); keep it low for latency.'],
      add: ['fet', 'br'], f: [['fet', 'br', 'acc2', 'Fetch'], ['br', 'fet', 'good', 'batches'], ['fet', 'q', 'good', 'enqueue']], o: { q: { hl: [0, 1, 2] } }, m: ['3 batches', '0', '–'] },
    { tag: 'CONCEPT', n: 'max.poll.records', h: 'How much one poll returns',
      p: ['Java’s `max.poll.records` (500) caps records per poll() call; the rest stay buffered for the next call. In Python you choose with `consume(num_messages=…)`.', 'This does not change what is fetched from brokers, only how much your loop takes at a time, which controls how long each iteration takes.'],
      c: ['key', 'max.poll.records bounds work per iteration, not network fetch size.'],
      f: [['q', 'loop', 'acc2', '500 records']], o: { loop: { s: 'good', sub: 'processing 500' } }, m: ['3 batches', '500', '–'] },
    { tag: 'CONCEPT', n: 'Liveness', h: 'Liveness: heartbeats and session.timeout.ms',
      p: ['A **background heartbeat thread** (since KIP-62) sends heartbeats to the coordinator every `heartbeat.interval.ms` (3 s). If the coordinator hears nothing for `session.timeout.ms` (**45 s** default since 3.0), it considers the consumer dead and rebalances its partitions away.', 'This detects crashed processes and network partitions, independently of how long your processing takes.'],
      c: ['key', 'Heartbeats prove the process is alive; session.timeout.ms (45 s) detects crashes.'],
      add: ['hb', 'co'], f: [['hb', 'co', 'good', 'heartbeat']], o: { hb: { s: 'good' } } },
    { tag: 'CONCEPT', n: 'Progress', h: 'Progress: max.poll.interval.ms',
      p: ['Heartbeats alone would let a stuck consumer (deadlock, infinite loop) hold partitions forever. So the client also checks **the time between poll() calls**: if it exceeds `max.poll.interval.ms` (**5 min** default), the consumer proactively leaves the group and its partitions are reassigned.', 'In librdkafka, exceeding it surfaces as an error (`MAX_POLL_EXCEEDED`) on the next poll, and the consumer must rejoin.'],
      c: ['warn', 'Processing one poll’s records must take less than max.poll.interval.ms (5 min).'],
      o: { loop: { s: 'warn', sub: 'poll gap 4 min 50 s' }, note: { t: 'gap between poll() calls must stay < max.poll.interval.ms' } }, m: ['3 batches', '500', '!290 s'] },
    { tag: 'CASE', n: 'Rebalance loop', h: 'Case: the slow-processing rebalance loop',
      p: ['Each record calls a slow API (800 ms). With 500 records per poll, an iteration takes **400 s** > 300 s. The consumer is kicked out; its partitions move; its uncommitted work is redone by another member, which is equally slow and also gets kicked out. The group rebalances forever and lag explodes.', 'Fixes: lower `max.poll.records` (e.g. 100 → 80 s), raise `max.poll.interval.ms` with care, speed up processing (async calls, batching), or hand work to a worker pool while pausing partitions.'],
      c: ['warn', 'iteration time = records per poll × time per record — keep it well under the limit.'],
      o: { loop: { s: 'bad', badge: 'KICKED OUT', sub: '500 × 0.8 s = 400 s' }, co: { s: 'warn', badge: 'REBALANCE' }, note: { t: 'max.poll.records=100 → 80 s per iteration' } }, m: ['3 batches', '!500', '!400 s'] },
    { tag: 'CONCEPT', n: 'Pause/resume', h: 'pause() and resume() for back-pressure',
      p: ['`consumer.pause(partitions)` stops fetching for those partitions while you keep calling poll() (keeping the consumer in the group); `resume()` restarts fetching. Use it when a downstream system is slow or a worker pool is full: keep polling to stay alive, but take no new records.', 'Paused partitions remain assigned; a rebalance may reset pause state, so re-apply it in the assignment callback.'],
      c: ['tip', 'Pause partitions to apply back-pressure without leaving the group.'],
      o: { loop: { s: 'good', badge: null, sub: 'paused P2 · polling' }, co: { s: '', badge: null }, q: { c: ['batch'], hl: [0] }, note: { t: 'consumer.pause([TopicPartition("orders", 2)]) … consumer.resume(...)' } }, m: ['1 batch', '100', '2 s'] },
    { tag: 'THEORY', n: 'Threads', h: 'Theory: consumers and threads',
      p: ['A Java `KafkaConsumer` is **not thread-safe**: use it from one thread (only `wakeup()` may be called from another, to break a blocking poll). Common patterns: one consumer per thread; or one polling thread handing records to a worker pool, with care to commit only offsets whose records completed.', 'confluent-kafka-python consumers should also be used from a single thread. For CPU-bound work, use multiple processes, each with its own consumer in the same group.'],
      c: ['warn', 'One consumer, one thread. Parallelise with more consumers or a carefully managed worker pool.'],
      o: { note: { t: 'Java: consumer.wakeup() from a shutdown hook → poll() throws WakeupException' } } },
    { tag: 'CASE', n: 'Shutdown', h: 'Case: clean shutdown',
      p: ['On SIGTERM, set a flag so the loop exits after the current batch, commit processed offsets, then `close()`. Close sends `LeaveGroup`, so partitions are reassigned at once instead of after the 45 s session timeout.', 'In Java, call `wakeup()` from the shutdown hook to interrupt a blocking poll, catch `WakeupException`, then commit and close in `finally`.'],
      c: ['key', 'Always close(): it commits (if auto) and leaves the group immediately.'],
      o: { loop: { s: '', sub: 'closing' }, note: { t: 'close() → LeaveGroup → rebalance in ms, not 45 s' } }, f: [['loop', 'co', 'acc2', 'LeaveGroup']] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the poll loop',
      table: [['Setting', 'Default', 'Purpose'], ['fetch.min.bytes / max.wait', '1 B / 500 ms', 'Fetch batching'], ['max.partition.fetch.bytes', '1 MB', 'Per-partition fetch'], ['max.poll.records', '500', 'Work per iteration'], ['heartbeat.interval.ms', '3 s', 'Liveness signal'], ['session.timeout.ms', '45 s', 'Crash detection'], ['max.poll.interval.ms', '5 min', 'Progress detection']],
      c: ['key', 'Poll regularly, keep iterations short, pause when downstream is slow, close cleanly.'],
      o: { note: { t: 'Next: committing offsets correctly.' } } },
  ],
  code: { title: 'PYTHON · PRODUCTION POLL LOOP: BATCHES, PAUSE ON BACK-PRESSURE, CLEAN SHUTDOWN', src: `import signal, time
from confluent_kafka import Consumer, KafkaError, KafkaException

running = True
def stop(*_):
    global running
    running = False
signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 45000,
    "fetch.min.bytes": 65536,              # throughput: wait for 64 KB ...
    "fetch.wait.max.ms": 100,              # ... or 100 ms (librdkafka name)
    "partition.assignment.strategy": "cooperative-sticky",
})
consumer.subscribe(["orders"])

def downstream_busy():
    return False                           # e.g. check a worker queue length

def process(msg):
    time.sleep(0.001)                      # stand-in for real work

try:
    while running:
        msgs = consumer.consume(num_messages=200, timeout=1.0)
        for msg in msgs:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(msg.error())
                continue
            process(msg)
        if msgs:
            consumer.commit(asynchronous=False)    # after processing (at-least-once)
        if downstream_busy():
            consumer.pause(consumer.assignment())
        else:
            consumer.resume(consumer.assignment())
finally:
    consumer.close()                       # leave group now; partitions move immediately` },
  quiz: [
    ['Default session.timeout.ms since Kafka 3.0?', ['10 s', '45 s', '5 min', '30 s'], 1, 'Crash detection.'],
    ['What happens if processing between polls exceeds max.poll.interval.ms?', ['Nothing', 'The consumer leaves the group and partitions are reassigned', 'Records are skipped', 'Broker crashes'], 1, 'Progress check.'],
    ['Which call stops fetching from a partition while staying in the group?', ['close()', 'pause()', 'unsubscribe()', 'seek()'], 1, 'Back-pressure.'],
  ],
},

'offset-commits': {
  min: 24, ref: 'KDG ch.4 (commits and offsets) · Kafka docs: __consumer_offsets, offsets.retention.minutes (KIP-211) · DEDS ch.4 · DDIA ch.11',
  learn: ['Explain what a committed offset means and where it is stored', 'Compare auto-commit, synchronous and asynchronous commits', 'Locate where duplicates and losses come from', 'Commit specific offsets for batches and worker pools', 'Use auto.offset.reset, seek and offset retention correctly'],
  met: ['Position', 'Committed', 'Risk'],
  nodes: {
    log: { k: 'chips', x: 330, y: 120, w: 560, l: 'orders-3', c: ['100', '101', '102', '103', '104', '105', '106', '107'], mono: true },
    c: { x: 160, y: 300, l: 'Consumer', i: 'user', sub: 'position 100', w: 170 },
    db: { k: 'db', x: 480, y: 300, l: 'Database', sub: 'side effects', w: 160 },
    off: { k: 'db', x: 820, y: 300, l: '__consumer_offsets', sub: 'billing/orders-3 → 100', w: 210 },
    note: { k: 'text', x: 500, y: 450, w: 660, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Position vs commit', h: 'Position and committed offset',
      p: ['The consumer’s **position** is the offset of the next record poll() will return; it moves forward in memory as you read. The **committed offset** is what the group has saved in `__consumer_offsets`: by convention the offset of the **next record to process**, not the last processed.', 'After a restart or rebalance, the new owner starts from the committed offset. Anything after it is read again.'],
      c: ['key', 'Committed offset = where the group will resume = next record to process.'],
      show: ['log', 'c', 'off', 'note'], o: { log: { dim: [] }, note: { t: 'position 100 · committed 100' } }, m: ['100', '100', '–'] },
    { tag: 'CONCEPT', n: 'Storage', h: 'Offsets live in __consumer_offsets',
      p: ['Commits are records in the compacted internal topic `__consumer_offsets` (50 partitions, RF 3), keyed by (group, topic, partition). Compaction keeps only the latest commit per key. The group coordinator caches them in memory and serves `OffsetFetch`.', 'Offsets of an **empty** group (no members) expire after `offsets.retention.minutes` (7 days since 2.0, KIP-211); after that the group restarts with `auto.offset.reset`.'],
      c: ['tip', 'Inactive groups lose offsets after 7 days; long-paused consumers then reset.'],
      o: { off: { s: 'good' }, note: { t: 'key (billing, orders, 3) → value {offset: 100, metadata: "", commitTimestamp}' } } },
    { tag: 'CONCEPT', n: 'Auto-commit', h: 'Auto-commit: convenient, loose',
      p: ['With `enable.auto.commit=true` (default), the client commits the current position every `auto.commit.interval.ms` (5 s). In Java this happens inside poll(): it commits offsets of records returned by **previous** polls, so if you process synchronously before polling again, you get at-least-once.', 'In librdkafka, auto-commit runs on a background timer and commits the **stored** offsets; by default (`enable.auto.offset.store=true`) offsets are stored when messages are handed to the app, **before** processing, so a crash can lose records. Safer: set `enable.auto.offset.store=false` and call `store_offsets()` after processing.'],
      c: ['warn', 'librdkafka auto-commit can commit before processing; store offsets after processing.'],
      f: [['c', 'off', 'acc2', 'auto commit every 5 s']], o: { c: { sub: 'position 106' }, log: { hl: [0, 1, 2, 3, 4, 5] }, off: { sub: 'billing/orders-3 → 106' }, note: { t: 'Python: enable.auto.offset.store=False + consumer.store_offsets(msg) after processing' } }, m: ['106', '106', 'timing'] },
    { tag: 'CASE', n: 'Duplicates', h: 'Where duplicates come from',
      p: ['Process records 100–105 (writing to the database), then crash **before** the commit of 106 happens. The committed offset is still 100. The next owner re-reads 100–105 and writes them again.', 'This is **at-least-once**: nothing lost, some records processed twice. It is the normal consequence of committing after processing; make processing **idempotent** (upserts keyed by event id) or dedupe.'],
      c: ['key', 'Commit after processing ⇒ crash between them ⇒ duplicates (at-least-once).'],
      add: ['db'], f: [['c', 'db', 'good', 'write 100–105']], o: { c: { s: 'bad', badge: 'CRASH', sub: 'before commit' }, off: { sub: 'billing/orders-3 → 100' }, db: { s: 'good', sub: 'rows 100–105' }, log: { hl: [0, 1, 2, 3, 4, 5] }, note: { t: 'Restart from 100 → 100–105 processed twice' } }, m: ['106', '100', '!duplicates'] },
    { tag: 'CASE', n: 'Losses', h: 'Where losses come from',
      p: ['Reverse the order: commit 106 as soon as records arrive, then process. If the consumer crashes after committing but before writing 103–105, those records are **skipped** forever: **at-most-once**.', 'Committing before processing is only acceptable when losing records is fine (e.g. sampling metrics).'],
      c: ['warn', 'Commit before processing ⇒ crash ⇒ lost records (at-most-once).'],
      o: { c: { s: 'bad', badge: 'CRASH', sub: 'after commit' }, off: { sub: 'billing/orders-3 → 106' }, db: { s: 'warn', sub: 'rows 100–102 only' }, log: { hl: [0, 1, 2], bad: [3, 4, 5] }, note: { t: 'Restart from 106 → 103–105 never processed' } }, f: [['c', 'off', 'warn', 'commit 106 first']], m: ['106', '106', '!loss'] },
    { tag: 'CONCEPT', n: 'Sync vs async', h: 'commitSync vs commitAsync',
      p: ['**Synchronous** commit blocks until the coordinator confirms, retrying on retriable errors: safe, but adds a round trip per commit. **Asynchronous** commit returns immediately and reports via callback; it does **not** retry (a retry could overwrite a newer commit), so a failure means the next commit covers it.', 'Common pattern: commitAsync in the loop for speed, and **commitSync** on shutdown and in the partitions-revoked callback to make the final position durable.'],
      c: ['tip', 'Async during the loop, sync on revoke and close.'],
      o: { c: { s: '', badge: null, sub: 'position 106' }, db: { s: '', sub: 'side effects' }, log: { hl: [0, 1, 2, 3, 4, 5], bad: [] }, off: { sub: 'billing/orders-3 → 106' }, note: { t: 'Python: consumer.commit(asynchronous=True) · on revoke/close: commit(asynchronous=False)' } }, m: ['106', '106', 'low'] },
    { tag: 'CONCEPT', n: 'Specific offsets', h: 'Committing specific offsets',
      p: ['You can commit exact offsets per partition: `commit(offsets=[TopicPartition("orders", 3, 106)])`. Remember the **+1**: after processing record 105, commit **106**. In Python, `commit(message=msg)` does the +1 for you.', 'With a worker pool, track completion per partition and commit the highest offset **below which everything is done**. If 103 finished but 102 is still running, you may only commit 102.'],
      c: ['key', 'Commit last processed + 1, and only the contiguous completed prefix.'],
      o: { log: { hl: [0, 1], bad: [2], dim: [3] }, note: { t: 'done: 100,101,103 · running: 102 → commit 102 (not 104)' } }, m: ['104', '102', 'safe'] },
    { tag: 'CONCEPT', n: 'Reset & seek', h: 'auto.offset.reset and seek',
      p: ['When a group has **no committed offset** for a partition (new group, expired offsets, out-of-range), `auto.offset.reset` decides: `latest` (default: only new records), `earliest` (from the start of retention), or `none` (error).', '`seek(partition, offset)` moves the position manually, e.g. to replay. Offline, `kafka-consumer-groups --reset-offsets --to-earliest | --to-datetime | --shift-by -100 --execute` rewrites a stopped group’s offsets.'],
      c: ['warn', 'New groups default to latest: they miss existing data unless you set earliest.'],
      o: { log: { hl: [], dim: [], bad: [] }, note: { t: 'kafka-consumer-groups --group billing --topic orders --reset-offsets --to-datetime 2026-12-01T00:00:00.000 --execute' } }, m: ['–', '–', 'config'] },
    { tag: 'THEORY', n: 'Exactly once?', h: 'Theory: commits and side effects',
      p: ['Offsets live in Kafka; side effects live elsewhere (a database, an API). Two separate systems cannot be updated atomically without coordination, so plain consumers give at-least-once or at-most-once, never exactly-once on their own.', 'Ways out: make side effects **idempotent**; store the offset **in the same database transaction** as the result and seek to it on assignment; or, for Kafka-to-Kafka pipelines, use **transactions** that commit offsets and output atomically (module 07).'],
      c: ['key', 'Exactly-once effects need idempotence, offsets stored with results, or Kafka transactions.'],
      o: { note: { t: 'BEGIN; upsert result; update kafka_offsets set offset=106 where …; COMMIT' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: committing offsets',
      table: [['Concept', 'Takeaway'], ['Committed offset', 'Next record to process'], ['Storage', '__consumer_offsets, 7-day retention when empty'], ['Auto-commit', '5 s; Python: store offsets after processing'], ['Commit after', 'At-least-once (duplicates)'], ['Commit before', 'At-most-once (loss)'], ['Sync/async', 'Async in loop, sync on revoke/close'], ['Reset', 'latest by default; earliest for backfill']],
      c: ['key', 'Commit after processing, make processing idempotent, and commit synchronously at handover points.'],
      o: { note: { t: 'Next: rebalancing, eager and cooperative.' } } },
  ],
  code: { title: 'PYTHON · AT-LEAST-ONCE WITH MANUAL OFFSET STORE AND IDEMPOTENT SIDE EFFECTS', src: `import json, sqlite3
from confluent_kafka import Consumer, KafkaException

db = sqlite3.connect("billing.db")
db.execute("CREATE TABLE IF NOT EXISTS invoices (event_id TEXT PRIMARY KEY, customer TEXT, total REAL)")

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "enable.auto.commit": True,            # background commit every 5 s ...
    "enable.auto.offset.store": False,     # ... but only of offsets we store explicitly
    "auto.offset.reset": "earliest",
})

def on_revoke(c, partitions):
    try:
        c.commit(asynchronous=False)       # make progress durable before handing partitions over
    except KafkaException:
        pass                               # e.g. _NO_OFFSET: nothing stored yet

consumer.subscribe(["orders"], on_revoke=on_revoke)

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        event = json.loads(msg.value())
        # idempotent side effect: replaying the same event id changes nothing
        db.execute("INSERT OR IGNORE INTO invoices VALUES (?, ?, ?)",
                   (event["id"], event["customer"], event["total"]))
        db.commit()
        consumer.store_offsets(message=msg)  # stores offset+1 for the next auto-commit
finally:
    consumer.close()                         # commits stored offsets and leaves the group` },
  quiz: [
    ['After processing offset 105, which offset should you commit?', ['105', '106', '104', '0'], 1, 'Next to process.'],
    ['Committing after processing gives…', ['At-most-once', 'At-least-once', 'Exactly-once', 'No guarantees'], 1, 'Duplicates on crash.'],
    ['Why doesn’t commitAsync retry automatically?', ['Too slow', 'A retry could overwrite a newer commit with an older offset', 'Not allowed', 'It always succeeds'], 1, 'Ordering of commits.'],
  ],
},

'rebalancing': {
  min: 24, ref: 'KDG ch.4 (rebalance listeners) · KIP-429 (incremental cooperative rebalancing) · Confluent blog “Incremental Cooperative Rebalancing in Apache Kafka” · Kafka docs: ConsumerRebalanceListener',
  learn: ['List the events that trigger a rebalance', 'Walk through an eager (stop-the-world) rebalance', 'Walk through an incremental cooperative rebalance in two rounds', 'Use rebalance listeners to commit and clean up state', 'Migrate a running group from eager to cooperative safely'],
  met: ['Generation', 'Processing', 'Paused partitions'],
  nodes: {
    a: { x: 160, y: 120, l: 'Consumer A', i: 'user', sub: 'P0 P1 P2', w: 190 },
    b: { x: 160, y: 300, l: 'Consumer B', i: 'user', sub: 'P3 P4 P5', w: 190 },
    c: { x: 160, y: 440, l: 'Consumer C (new)', i: 'user', sub: '—', w: 190 },
    co: { x: 560, y: 210, l: 'Group coordinator', i: 'flag', sub: 'generation 7', w: 210 },
    tl: { k: 'chips', x: 850, y: 210, w: 260, l: 'partitions processing', c: ['P0', 'P1', 'P2', 'P3', 'P4', 'P5'], mono: true },
    note: { k: 'text', x: 600, y: 440, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Triggers', h: 'What triggers a rebalance',
      p: ['The group rebalances when: a member **joins** (scale-up, restart); a member **leaves** (close, or eviction by session timeout or max.poll.interval); subscriptions change (new topic matching a regex, `subscribe()` change); or the **partition count** of a subscribed topic changes.', 'Every rebalance produces a new **generation** of the group with a new assignment.'],
      c: ['key', 'Join, leave, timeout, subscription or partition changes ⇒ rebalance ⇒ new generation.'],
      show: ['a', 'b', 'co', 'tl', 'note'], o: { tl: { hl: [0, 1, 2, 3, 4, 5] }, note: { t: 'Stable · generation 7 · A: P0–P2, B: P3–P5' } }, m: ['7', '6/6', '0'] },
    { tag: 'CONCEPT', n: 'Eager 1', h: 'Eager rebalance: everybody stops',
      p: ['Consumer C starts. With the **eager** protocol (range, roundrobin, sticky assignors), the coordinator tells all members to rejoin. Before rejoining, **every** member revokes **all** its partitions: `onPartitionsRevoked(all)`, commit, stop processing.', 'From this moment, no partition of the group is being processed: a **stop-the-world** pause.'],
      c: ['warn', 'Eager: all members give up all partitions, even ones that will not move.'],
      add: ['c'], f: [['c', 'co', 'acc2', 'JoinGroup'], ['co', 'a', 'warn', 'rejoin'], ['co', 'b', 'warn', 'rejoin']], o: { a: { s: 'warn', sub: 'revoked all' }, b: { s: 'warn', sub: 'revoked all' }, tl: { hl: [], dim: [0, 1, 2, 3, 4, 5] }, co: { sub: 'PreparingRebalance' }, note: { t: 'All 6 partitions paused while the group rejoins' } }, m: ['7', '!0/6', '6'] },
    { tag: 'CONCEPT', n: 'Eager 2', h: 'Eager rebalance: rejoin, assign, resume',
      p: ['All members send JoinGroup; the leader computes a new assignment; SyncGroup delivers it: A gets P0, P1; B gets P2, P3; C gets P4, P5. Each member calls `onPartitionsAssigned`, fetches committed offsets and resumes.', 'Pause length = time for the **slowest** member to rejoin (it may be in the middle of a long batch) + assignment. With many members and big state, eager rebalances take seconds to minutes.'],
      c: ['key', 'Eager pause ≈ slowest member’s time to finish its poll iteration and rejoin.'],
      f: [['co', 'a', 'good', 'P0,P1'], ['co', 'b', 'good', 'P2,P3'], ['co', 'c', 'good', 'P4,P5']], o: { a: { s: 'good', sub: 'P0 P1' }, b: { s: 'good', sub: 'P2 P3' }, c: { s: 'good', sub: 'P4 P5' }, tl: { hl: [0, 1, 2, 3, 4, 5], dim: [] }, co: { sub: 'generation 8' }, note: { t: 'Stable · generation 8 · moved: P2 (A→B), P4, P5 (B→C)' } }, m: ['8', '6/6', '0'] },
    { tag: 'CONCEPT', n: 'Cooperative 1', h: 'Cooperative rebalance, round 1: revoke only what moves',
      p: ['Same scenario with the **cooperative** protocol (KIP-429, `cooperative-sticky`). Members rejoin but **keep** their partitions and keep processing them. The leader computes the target assignment and, where a partition must move, tells its current owner to **revoke just that partition**.', 'A revokes P2; B revokes P4 and P5. P0, P1 and P3 never stop.'],
      c: ['key', 'Cooperative round 1: only partitions that must move are revoked.'],
      o: { a: { s: 'warn', sub: 'P0 P1 (revoke P2)' }, b: { s: 'warn', sub: 'P3 (revoke P4 P5)' }, c: { s: '', sub: '—' }, tl: { hl: [0, 1, 3], dim: [2, 4, 5] }, co: { sub: 'generation 9 (round 1)' }, note: { t: 'Still processing P0, P1, P3 during the rebalance' } }, m: ['9', '3/6', '3'] },
    { tag: 'CONCEPT', n: 'Cooperative 2', h: 'Cooperative rebalance, round 2: assign the freed partitions',
      p: ['Having revoked, A and B rejoin immediately, triggering a **second** rebalance. Now the freed partitions are unowned and can be assigned: the sticky assignor gives P2 to B and P4, P5 to C. Members get `onPartitionsAssigned` only for the **new** partitions.', 'Two rounds instead of one, but processing of unaffected partitions never pauses.'],
      c: ['key', 'Cooperative = two quick rounds, no global pause.'],
      f: [['co', 'b', 'good', '+P2'], ['co', 'c', 'good', '+P4,P5']], o: { a: { s: 'good', sub: 'P0 P1' }, b: { s: 'good', sub: 'P2 P3' }, c: { s: 'good', sub: 'P4 P5' }, tl: { hl: [0, 1, 2, 3, 4, 5], dim: [] }, co: { sub: 'generation 10' }, note: { t: 'Stable · only 3 partitions paused, briefly' } }, m: ['10', '6/6', '0'] },
    { tag: 'CONCEPT', n: 'Listeners', h: 'Rebalance listeners',
      p: ['Java: `ConsumerRebalanceListener` with `onPartitionsRevoked`, `onPartitionsAssigned` and `onPartitionsLost` (when partitions were lost without a clean revoke, e.g. after a session timeout: do **not** commit then). Python: `subscribe(on_assign=, on_revoke=, on_lost=)`.', 'In revoke: finish or abort in-flight work for those partitions, **commit synchronously**, flush per-partition state. In assign: load state, seek to externally stored offsets, re-apply pauses.'],
      table: [['Callback', 'Do'], ['on_revoke', 'Finish work, commit sync, release state'], ['on_assign', 'Load state, seek, init'], ['on_lost', 'Drop state, do NOT commit']],
      c: ['warn', 'Never commit in on_lost: another member may already own the partition.'],
      o: { note: { t: 'consumer.subscribe(["orders"], on_assign=…, on_revoke=…, on_lost=…)' } } },
    { tag: 'CASE', n: 'Storms', h: 'Case: rebalance storms on deploy',
      p: ['A rolling deploy of 20 eager consumers restarts one pod at a time. Each restart causes **two** rebalances (leave, then join), each pausing the whole group for ~20 s because some members are mid-batch: 40 rebalances × 20 s ≈ 13 minutes of stop-the-world.', 'Remedies: cooperative-sticky (no global pause), **static membership** (next lesson: a restart within the session timeout causes no rebalance), shorter poll iterations, and clean close().'],
      c: ['tip', 'Cooperative + static membership turn deploys from storms into non-events.'],
      o: { co: { s: 'warn', badge: '40 REBALANCES' }, note: { t: '20 pods × 2 rebalances × 20 s = 800 s stop-the-world (eager)' } }, m: ['48', '!0/6', '6'] },
    { tag: 'CASE', n: 'Migration', h: 'Case: switching a live group to cooperative',
      p: ['Eager and cooperative members cannot mix freely: the group uses a protocol all members support. To migrate without downtime: (1) rolling restart with `partition.assignment.strategy=[cooperative-sticky, range]` (both listed; the group keeps using eager range while old members remain); (2) second rolling restart with only `cooperative-sticky`.', 'Java’s default `[Range, CooperativeSticky]` exists precisely to make step 1 a no-op upgrade.'],
      c: ['key', 'Two rolling bounces: add cooperative-sticky alongside the old assignor, then remove the old one.'],
      o: { co: { s: '', badge: null }, note: { t: 'bounce 1: [cooperative-sticky, range] · bounce 2: [cooperative-sticky]' } }, m: ['–', '6/6', '0'] },
    { tag: 'THEORY', n: 'Costs', h: 'Theory: what a rebalance really costs',
      p: ['Beyond the pause itself: in-flight work for moved partitions is redone from the last commit (duplicates); local state (caches, Kafka Streams state stores) for moved partitions must be rebuilt elsewhere; prefetched records for revoked partitions are discarded; and partition handover adds latency spikes.', 'So the goal is fewer rebalances and fewer moved partitions: stable membership, sticky assignment, and avoiding unnecessary triggers such as regex subscriptions that match short-lived topics.'],
      c: ['tip', 'Minimise rebalances and partition movement, not just pause length.'],
      o: { note: { t: 'cost = pause + reprocessing since last commit + state rebuild + cache warm-up' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: rebalancing',
      table: [['Concept', 'Takeaway'], ['Triggers', 'Join, leave, timeouts, subscription/partition changes'], ['Eager', 'Revoke all, stop-the-world'], ['Cooperative', 'Revoke only movers, two rounds'], ['Listeners', 'Commit on revoke; not on lost'], ['Migration', 'Two rolling bounces'], ['Cost', 'Pause, reprocessing, state moves']],
      c: ['key', 'Use cooperative-sticky, commit in on_revoke, and reduce the triggers.'],
      o: { note: { t: 'Next: static membership and the new consumer protocol (KIP-848).' } } },
  ],
  code: { title: 'PYTHON · REBALANCE LISTENERS WITH PER-PARTITION STATE (cooperative-sticky)', src: `from collections import defaultdict
from confluent_kafka import Consumer, KafkaException

state = defaultdict(int)                       # per-partition running totals (stand-in for a cache)

def on_assign(c, partitions):
    for p in partitions:                       # cooperative: only newly added partitions
        state[p.partition] = 0                 # e.g. load from a store
    print("assigned +", [p.partition for p in partitions])

def on_revoke(c, partitions):
    try:
        c.commit(asynchronous=False)           # durable progress before handover
    except KafkaException:
        pass
    for p in partitions:                       # cooperative: only partitions that move
        state.pop(p.partition, None)
    print("revoked -", [p.partition for p in partitions])

def on_lost(c, partitions):
    for p in partitions:                       # someone else may own them already: no commit
        state.pop(p.partition, None)
    print("lost !", [p.partition for p in partitions])

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "totals",
    "partition.assignment.strategy": "cooperative-sticky",
    "enable.auto.commit": False,
})
consumer.subscribe(["orders"], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_lost)
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        state[msg.partition()] += 1
        consumer.commit(message=msg, asynchronous=True)
finally:
    consumer.close()` },
  quiz: [
    ['In an eager rebalance, which partitions are revoked?', ['Only moving ones', 'All partitions of all members', 'None', 'Only new ones'], 1, 'Stop-the-world.'],
    ['How many rounds does a cooperative rebalance typically take when partitions move?', ['1', '2', '5', '0'], 1, 'Revoke, then assign.'],
    ['Should you commit in on_lost?', ['Yes', 'No, another member may already own the partition', 'Only async', 'Only sync'], 1, 'Zombie risk.'],
  ],
},

'static-new-protocol': {
  min: 24, ref: 'KIP-345 (static membership), KIP-848 (the next-generation consumer rebalance protocol), KIP-932 (share groups) · Kafka 4.0 release notes · Kafka docs: Consumer rebalance protocol',
  learn: ['Configure static membership and understand its session-timeout trade-off', 'Explain how KIP-848 moves assignment to the broker', 'Follow per-member incremental reconciliation with ConsumerGroupHeartbeat', 'Know the configuration changes when switching group.protocol', 'Place share groups (KIP-932) relative to consumer groups'],
  met: ['Protocol', 'Rebalances', 'Epoch'],
  nodes: {
    a: { x: 160, y: 120, l: 'pod-a', i: 'user', sub: 'instance pod-a', w: 180 },
    b: { x: 160, y: 260, l: 'pod-b', i: 'user', sub: 'instance pod-b', w: 180 },
    c: { x: 160, y: 400, l: 'pod-c', i: 'user', sub: 'instance pod-c', w: 180 },
    co: { x: 540, y: 260, l: 'Group coordinator', i: 'flag', sub: 'classic', w: 220 },
    asg: { k: 'text', x: 840, y: 120, w: 280, l: 'TARGET ASSIGNMENT', t: '—' },
    note: { k: 'text', x: 700, y: 430, w: 520, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Dynamic members', h: 'Dynamic membership: every restart is a rebalance',
      p: ['By default each consumer instance gets a new random **member id** when it joins. A restart therefore looks like one member leaving and a different one joining: two rebalances, and the restarted pod probably gets different partitions (losing its warm caches).', 'In Kubernetes rolling deploys, node maintenance or crash loops, this churn is constant.'],
      c: ['key', 'Dynamic membership: identity is lost on restart, so restarts cause rebalances.'],
      show: ['a', 'b', 'c', 'co', 'note'], o: { note: { t: 'pod-b restarts → leave (rebalance) → join as new member (rebalance)' } }, m: ['classic', '2 per restart', '–'] },
    { tag: 'CONCEPT', n: 'Static', h: 'Static membership (KIP-345)',
      p: ['Set `group.instance.id` to a stable, unique name per instance (pod name, hostname). The coordinator remembers that instance and its assignment. If pod-b restarts and rejoins with the same instance id **within `session.timeout.ms`**, it simply gets its old partitions back: **no rebalance**.', 'Static members do not send LeaveGroup on close (Java); the coordinator waits for the session timeout before reassigning their partitions.'],
      c: ['key', 'group.instance.id = stable identity → restart within the session timeout = no rebalance.'],
      o: { b: { s: 'warn', badge: 'RESTARTING' }, co: { sub: 'holds pod-b’s partitions' }, note: { t: 'group.instance.id=pod-b · session.timeout.ms=120000' } }, m: ['classic', '0', '–'] },
    { tag: 'TRADE-OFF', n: 'Timeout', h: 'Trade-off: session timeout with static members',
      p: ['The session timeout must cover a normal restart (say 60–90 s for a pod), so it is usually raised to 2–5 minutes. The price: if a static member **really** dies, its partitions are not processed until the timeout expires, so lag builds for that long.', 'Use static membership where restarts are frequent and planned, with a timeout just above typical restart time, and alert on long-absent members. Duplicate instance ids are fenced (`FENCED_INSTANCE_ID`).'],
      c: ['warn', 'Longer session timeout = no rebalance on restart, but slower failover on real crashes.'],
      o: { b: { s: 'good', badge: null }, co: { sub: 'classic' }, note: { t: 'restart 60 s < timeout 120 s → no rebalance · real crash → 120 s of stalled partitions' } } },
    { tag: 'THEORY', n: 'Classic limits', h: 'Theory: limits of the classic protocol',
      p: ['Even with cooperative-sticky and static members, the classic protocol is **group-wide and synchronous**: every change makes all members rejoin through JoinGroup/SyncGroup barriers; one slow member delays everyone; the assignment logic runs in a client (group leader), so a buggy or old client can break the group; and the protocol is hard to evolve.', 'KIP-848 redesigns it around a single heartbeat RPC with the broker as the source of truth.'],
      c: ['tip', 'Classic = global barriers + client-side assignment. KIP-848 removes both.'],
      o: { note: { t: 'classic: JoinGroup → wait for all → SyncGroup → wait for all' } } },
    { tag: 'CONCEPT', n: 'KIP-848', h: 'The new consumer protocol (KIP-848)',
      p: ['Clients set `group.protocol=consumer` (GA in Kafka 4.0; the default remains `classic`). Members send periodic **`ConsumerGroupHeartbeat`** requests carrying their subscription and owned partitions. The **group coordinator computes the target assignment** with a server-side assignor (`uniform` or `range`, chosen by `group.remote.assignor` or broker default `group.consumer.assignors`).', 'There is no JoinGroup/SyncGroup barrier and no group leader. Membership and assignment are stored in `__consumer_offsets` records.'],
      c: ['key', 'group.protocol=consumer: broker-side assignment via ConsumerGroupHeartbeat.'],
      add: ['asg'], f: [['a', 'co', 'acc2', 'Heartbeat(sub, owned)'], ['b', 'co', 'acc2', 'Heartbeat'], ['c', 'co', 'acc2', 'Heartbeat']], o: { co: { s: 'good', sub: 'KIP-848 · uniform assignor' }, asg: { t: 'a: P0 P1 · b: P2 P3 · c: P4 P5 (group epoch 12)' }, note: { t: 'group.protocol=consumer · group.remote.assignor=uniform' } }, m: ['consumer', '–', '12'] },
    { tag: 'CONCEPT', n: 'Reconcile', h: 'Per-member incremental reconciliation',
      p: ['When pod-d joins, the coordinator bumps the **group epoch** and computes a new target assignment. Each member then **reconciles independently** through its heartbeats: a member asked to give up P5 revokes it and reports so in its next heartbeat; only then is P5 given to pod-d. Members whose assignment did not change are not involved at all.', 'Each member has a **member epoch** that catches up to the group epoch as it reconciles; there is no global pause and no waiting for the slowest member.'],
      c: ['key', 'Each member converges on its own; unaffected members never notice.'],
      o: { asg: { t: 'epoch 13: a: P0 P1 · b: P2 P3 · c: P4 · d: P5' }, c: { s: 'warn', sub: 'revoke P5 → heartbeat' }, note: { t: 'P5 assigned to d only after c reports it revoked' } }, m: ['consumer', 'incremental', '13'] },
    { tag: 'CASE', n: 'Config changes', h: 'Case: switching a client to the new protocol',
      p: ['With `group.protocol=consumer`, several client settings are **not used**: `partition.assignment.strategy`, `session.timeout.ms` and `heartbeat.interval.ms` move to the broker (`group.consumer.session.timeout.ms` 45 s, `group.consumer.heartbeat.interval.ms` 5 s). `group.instance.id` (static membership) still works. Rebalance listeners still fire.', 'Brokers must run 4.0+ (or earlier previews). An existing classic group can be **upgraded online**: members that rejoin with the new protocol convert the group (offline or online conversion rules apply; see the docs).'],
      table: [['Setting', 'Classic', 'group.protocol=consumer'], ['Assignment', 'Client (partition.assignment.strategy)', 'Broker (group.remote.assignor)'], ['Session timeout', 'Client session.timeout.ms', 'Broker group.consumer.session.timeout.ms'], ['Heartbeat', 'Client heartbeat.interval.ms', 'Broker-driven'], ['Static membership', 'group.instance.id', 'group.instance.id']],
      c: ['tip', 'Remove client-side assignor and timeout settings when switching; they are rejected or ignored.'],
      o: { c: { s: '', sub: 'instance pod-c' }, note: { t: 'Python (recent librdkafka): {"group.protocol": "consumer", "group.remote.assignor": "uniform"}' } } },
    { tag: 'CONCEPT', n: 'Share groups', h: 'Share groups (KIP-932): a different tool',
      p: ['Consumer groups give each partition to one member. **Share groups** let many members consume the **same partition** cooperatively: records are delivered individually, acknowledged per record (accept/release/reject), and redelivered after a timeout, with a delivery count limit. This is queue semantics on top of the log, without per-partition ordering.', 'Share groups arrived as early access in Kafka 4.0 and matured in later releases. Use them for work queues where parallelism beyond partitions matters more than order.'],
      c: ['tip', 'Consumer groups: ordered, partition-exclusive. Share groups: queue-like, per-record acks.'],
      o: { asg: { t: 'share group: a, b, c, d all fetch from P0..P5; per-record acks' }, note: { t: 'Order not guaranteed; parallelism not capped by partitions' } } },
    { tag: 'CASE', n: 'Choose', h: 'Case: what to use when',
      p: ['Kubernetes service with frequent deploys and warm caches: consumer group + **static membership** (+ cooperative-sticky on classic, or the new protocol). Large group (hundreds of members) with frequent scaling: **new protocol** to avoid global barriers. Job-queue style work with unordered tasks and spiky demand: **share group**.', 'Whatever you choose, keep poll iterations short and close cleanly.'],
      table: [['Need', 'Choice'], ['Fewer rebalances on restart', 'Static membership'], ['No global barriers, big groups', 'group.protocol=consumer'], ['Queue semantics, > partitions parallelism', 'Share groups'], ['Ordered per key', 'Consumer groups']],
      c: ['key', 'Static membership and KIP-848 complement each other; share groups solve a different problem.'],
      o: { note: { t: 'Order matters → consumer group. Throughput of independent tasks → share group.' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: static membership and the new protocol',
      table: [['Concept', 'Takeaway'], ['group.instance.id', 'Restart within timeout → no rebalance'], ['Trade-off', 'Slower failover on real crashes'], ['KIP-848', 'Broker-side assignment, heartbeat-only'], ['Reconciliation', 'Per member, epochs, no barrier'], ['Switching', 'Drop client assignor/timeouts'], ['Share groups', 'Queue semantics, per-record acks']],
      c: ['key', 'Modern Kafka consumers rebalance rarely and incrementally; choose the group type that fits the semantics.'],
      o: { note: { t: 'Next: measuring and acting on consumer lag.' } } },
  ],
  code: { title: 'PYTHON · STATIC MEMBERSHIP AND OPT-IN NEW PROTOCOL (librdkafka with KIP-848 support)', src: `import os, socket
from confluent_kafka import Consumer

instance = os.environ.get("POD_NAME", socket.gethostname())    # stable per pod (StatefulSet name)
use_new_protocol = os.environ.get("KAFKA_GROUP_PROTOCOL", "classic") == "consumer"

conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "billing",
    "group.instance.id": instance,             # static membership
    "enable.auto.commit": False,
}
if use_new_protocol:
    conf.update({
        "group.protocol": "consumer",          # KIP-848: broker computes assignments
        "group.remote.assignor": "uniform",
        # session/heartbeat and assignment strategy are broker-side now: do not set them
    })
else:
    conf.update({
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 120000,          # longer than a typical pod restart
    })

consumer = Consumer(conf)
consumer.subscribe(["orders"],
                   on_assign=lambda c, ps: print(instance, "assigned", [p.partition for p in ps]),
                   on_revoke=lambda c, ps: print(instance, "revoked", [p.partition for p in ps]))
try:
    for _ in range(30):
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            consumer.commit(message=msg, asynchronous=True)
finally:
    consumer.close()
# Java: props.put("group.protocol", "consumer"); props.put("group.instance.id", podName);` },
  quiz: [
    ['What does group.instance.id enable?', ['Encryption', 'Static membership: rejoin with the same identity and assignment', 'Transactions', 'Share groups'], 1, 'KIP-345.'],
    ['Who computes assignments with group.protocol=consumer?', ['The group leader client', 'The group coordinator (broker)', 'The controller', 'Producers'], 1, 'KIP-848.'],
    ['Share groups differ from consumer groups because…', ['They are faster always', 'Multiple members can consume the same partition with per-record acknowledgements', 'They keep strict order', 'They need ZooKeeper'], 1, 'Queue semantics.'],
  ],
},

'consumer-lag': {
  min: 22, ref: 'KDG ch.4 and ch.13 (monitoring consumers) · Kafka docs: consumer metrics records-lag-max · Burrow (LinkedIn) · DDIA ch.11',
  learn: ['Define lag per partition in offsets and in time', 'Read lag from the CLI, client metrics and external exporters', 'Tell a slow consumer from a stuck one and from a traffic spike', 'Set useful lag alerts (time-based, trend-based)', 'Choose remedies: scale, speed up, rebalance keys or add partitions'],
  met: ['Lag (records)', 'Lag (time)', 'Trend'],
  nodes: {
    log: { k: 'chips', x: 420, y: 110, w: 700, l: 'orders-3', c: ['9100', '9110', '9120', '9130', '9140', '9150', '9160', '9170', '9180'], mono: true },
    pr: { x: 120, y: 260, l: 'Producers', i: 'user', sub: '1,000 msgs/s', w: 170 },
    c: { x: 420, y: 260, l: 'Consumer', i: 'user', sub: 'committed 9120', w: 180 },
    ex: { x: 760, y: 260, l: 'Lag exporter', i: 'chart', sub: 'Burrow / exporter', w: 190 },
    note: { k: 'text', x: 500, y: 430, w: 680, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Definition', h: 'Lag is a per-partition distance',
      p: ['**Consumer lag** for a partition = log end offset (or high watermark) − the group’s committed offset (or current position). Here 9,180 − 9,120 = **60 records**.', 'Lag exists per group and per partition. Total lag for a group is the sum, but the **maximum** partition lag usually matters more, because one stuck partition can hide behind healthy averages.'],
      c: ['key', 'Lag = end offset − committed offset, per partition, per group.'],
      show: ['log', 'pr', 'c', 'note'], o: { log: { hl: [0, 1, 2], dim: [3, 4, 5, 6, 7, 8] }, note: { t: 'end 9180 − committed 9120 = lag 60' } }, m: ['60', '–', '–'] },
    { tag: 'CONCEPT', n: 'Time lag', h: 'Offsets lag vs time lag',
      p: ['Sixty records means different things on a topic receiving 1 msg/s (a minute behind) and one receiving 10,000 msg/s (6 ms behind). **Time lag** (how old is the newest processed record, or how long would it take to catch up) is what users feel.', 'Estimate time lag as `now − timestamp of the record at the committed offset`, or `lag ÷ production rate`. Some exporters compute it by interpolating offset-to-time.'],
      c: ['tip', 'Alert on time lag (seconds behind), not raw offset counts.'],
      o: { note: { t: '60 records at 1,000 msgs/s ≈ 0.06 s behind' } }, m: ['60', '0.06 s', 'flat'] },
    { tag: 'CONCEPT', n: 'Sources', h: 'Where to read lag',
      p: ['**CLI**: `kafka-consumer-groups --describe --group g` (CURRENT-OFFSET, LOG-END-OFFSET, LAG). **Client metrics**: Java `records-lag-max` and per-partition `records-lag` (from the consumer’s own position); librdkafka stats `consumer_lag`. **External**: lag exporters (e.g. Burrow, kafka-lag-exporter, Prometheus exporters) that read committed offsets and end offsets via the Admin API.', 'External monitoring is essential: a dead consumer reports no metrics, but its committed offsets stop moving while end offsets grow.'],
      c: ['key', 'Monitor lag from outside the consumer; a dead consumer cannot report its own lag.'],
      add: ['ex'], f: [['ex', 'log', 'acc2', 'end offsets'], ['ex', 'c', 'acc2', 'committed offsets']], o: { ex: { s: 'good' }, note: { t: 'AdminClient: list_consumer_group_offsets + list_offsets(latest)' } } },
    { tag: 'CASE', n: 'Spike', h: 'Pattern 1: a traffic spike',
      p: ['A sale starts: producers jump to 5,000 msgs/s while the consumer handles 3,000. Lag grows by 2,000 records per second, then shrinks once traffic falls back below 3,000.', 'This is **expected** if the consumer catches up within your SLO. The question is: how long until it recovers? catch-up time = lag ÷ (consume rate − produce rate).'],
      c: ['tip', 'Growing lag during spikes is fine if catch-up time fits the SLO.'],
      o: { pr: { s: 'warn', sub: '5,000 msgs/s' }, c: { sub: '3,000 msgs/s' }, log: { c: ['…', '…', '…', '…', '…', '…', '…', '…', '…', '…', '…', '…'], hl: [0, 1, 2], dim: [3, 4, 5, 6, 7, 8, 9, 10, 11] }, note: { t: 'lag +2,000/s for 10 min = 1.2 M records; at 3,000 vs 1,000 later → 10 min to recover' } }, m: ['1.2 M', 'catch-up 10 min', '↑ then ↓'] },
    { tag: 'CASE', n: 'Slow', h: 'Pattern 2: a consumer that is too slow',
      p: ['Lag grows steadily even at normal traffic: consume rate is below produce rate all the time. Lag never recovers.', 'Remedies, in order: make processing faster (batch writes, async I/O, fewer round trips), add consumers (if partitions allow), add partitions (remaps keys), or move expensive work off the critical path.'],
      c: ['warn', 'Monotonic lag growth at normal traffic = capacity problem.'],
      o: { pr: { s: '', sub: '1,000 msgs/s' }, c: { s: 'warn', sub: '800 msgs/s' }, note: { t: '+200 records/s forever → 17 M per day' } }, m: ['!growing', '!rising', '↑↑'] },
    { tag: 'CASE', n: 'Stuck', h: 'Pattern 3: a stuck partition',
      p: ['Lag on **one** partition grows while its committed offset does not move at all, and other partitions are fine. Usual causes: a **poison message** the consumer keeps failing on (retry loop), a consumer stuck on a lock or external call, or the partition assigned to a member that died (waiting for session timeout).', 'Fix the root cause: skip or dead-letter the poison record, add timeouts to external calls, check group membership.'],
      c: ['warn', 'Committed offset frozen on one partition = stuck, not slow.'],
      o: { c: { s: 'bad', badge: 'STUCK', sub: 'committed 9120 (frozen)' }, log: { bad: [2] }, note: { t: 'Offset 9120 fails deserialisation → retried forever → partition stalled' } }, m: ['!rising', '!rising', 'P3 only'] },
    { tag: 'CASE', n: 'Skew', h: 'Pattern 4: skewed partitions',
      p: ['Lag is concentrated on two partitions out of 24, and those partitions receive 5× the traffic of the others (a hot key). Adding consumers does not help: only one consumer may own each hot partition.', 'Fix the key distribution (finer keys, salting), or process hot partitions with per-key parallelism inside the consumer.'],
      c: ['tip', 'Uneven lag + uneven partition traffic = key skew.'],
      o: { c: { s: 'warn', badge: null, sub: 'owns hot P3' }, log: { bad: [] }, note: { t: 'P3, P11: 5× traffic, lag 400k · other 22 partitions: lag < 100' } }, m: ['400k (P3)', '200 s', 'skewed'] },
    { tag: 'CONCEPT', n: 'Alerts', h: 'Designing lag alerts',
      p: ['Good alerts: **time lag** above the SLO (e.g. > 5 min behind) for N minutes; **lag trend**: lag increasing continuously for 15 minutes; **stalled**: committed offset unchanged for M minutes while end offset grows. Burrow’s approach evaluates windows of offsets to classify OK / WARNING / STALLED / STOPPED.', 'Avoid static thresholds on raw record counts across all topics; they fire on busy topics and miss slow ones.'],
      table: [['Alert', 'Condition'], ['SLO breach', 'time lag > 5 min for 10 min'], ['Falling behind', 'lag slope > 0 for 15 min'], ['Stalled', 'committed offset unchanged 10 min, end offset growing'], ['No consumer', 'group Empty with growing end offsets']],
      c: ['key', 'Alert on time, trend and stalls; not on raw counts.'],
      o: { c: { s: '', badge: null, sub: 'committed 9120' }, note: { t: 'Burrow-style evaluation over sliding windows of committed offsets' } } },
    { tag: 'TRADE-OFF', n: 'Remedies', h: 'Trade-off: how to reduce lag',
      p: ['**Scale out** consumers: easy, capped by partitions. **Speed up** processing: often the biggest win (batching DB writes, caching lookups). **Add partitions**: raises the cap but remaps keys and needs planning. **Fix skew**: key redesign. **Shed or defer** work: sampling, moving non-critical processing to another group with its own lag budget.', 'Measure per-record processing time and consumer CPU first to know which lever applies.'],
      table: [['Remedy', 'Helps when', 'Cost'], ['More consumers', 'Partitions > consumers', 'Low'], ['Faster processing', 'Per-record cost high', 'Engineering'], ['More partitions', 'Consumers = partitions', 'Key remap'], ['Fix keys', 'Skew', 'Redesign'], ['Split groups', 'Mixed critical/non-critical work', 'Duplication of reads']],
      c: ['tip', 'Find the bottleneck (CPU, I/O, skew, cap) before choosing a remedy.'],
      o: { note: { t: 'consumers 8 → 16 on 24 partitions: lag drains in 6 min' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: consumer lag',
      table: [['Concept', 'Takeaway'], ['Lag', 'End − committed, per partition'], ['Time lag', 'What users feel; alert on it'], ['Sources', 'CLI, client metrics, external exporters'], ['Patterns', 'Spike, slow, stuck, skew'], ['Alerts', 'Time, trend, stalled'], ['Remedies', 'Scale, speed, partitions, keys']],
      c: ['key', 'Module 06 complete: groups, poll loop, commits, rebalancing, modern protocols and lag.'],
      o: { note: { t: 'Next module: delivery semantics and exactly-once.' } } },
  ],
  code: { title: 'PYTHON · EXTERNAL LAG CHECK WITH AdminClient (offset and estimated time lag)', src: `import time
from confluent_kafka import Consumer, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient, OffsetSpec

BOOT, GROUP, TOPIC = "localhost:9092", "billing", "orders"
admin = AdminClient({"bootstrap.servers": BOOT})

md = admin.list_topics(TOPIC, timeout=10)
parts = [TopicPartition(TOPIC, p) for p in md.topics[TOPIC].partitions]

committed_f = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(GROUP, parts)])
committed = {tp.partition: tp.offset for tp in committed_f[GROUP].result().topic_partitions}

ends_f = admin.list_offsets({tp: OffsetSpec.latest() for tp in parts})
ends = {tp.partition: f.result().offset for tp, f in ends_f.items()}

# estimate time lag: timestamp of the record at the committed offset vs now
peek = Consumer({"bootstrap.servers": BOOT, "group.id": "lag-peek", "enable.auto.commit": False})
now_ms = int(time.time() * 1000)
for p in sorted(ends):
    c = committed.get(p, -1)
    lag = ends[p] - c if c >= 0 else ends[p]
    age = "-"
    if 0 <= c < ends[p]:
        peek.assign([TopicPartition(TOPIC, p, c)])
        msg = peek.poll(5.0)
        if msg is not None and not msg.error():
            age = f"{(now_ms - msg.timestamp()[1]) / 1000:.1f}s"
    print(f"{TOPIC}-{p}: end={ends[p]} committed={c} lag={lag} oldest_unprocessed_age={age}")
peek.close()` },
  quiz: [
    ['How is consumer lag computed for a partition?', ['Producer rate − consumer rate', 'Log end offset − committed offset', 'Committed − 0', 'HW − LEO'], 1, 'Per partition.'],
    ['Why monitor lag externally?', ['It is cheaper', 'A dead consumer cannot report its own lag', 'Brokers require it', 'Client metrics are wrong'], 1, 'Committed offsets stop moving.'],
    ['Lag growing on one partition with a frozen committed offset suggests…', ['Traffic spike', 'A stuck partition (poison message or blocked consumer)', 'Too many partitions', 'Compression'], 1, 'Stalled.'],
  ],
},
};
