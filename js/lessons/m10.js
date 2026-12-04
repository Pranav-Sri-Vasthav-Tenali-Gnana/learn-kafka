// Module 10 · Kafka Streams & ksqlDB (KDG ch.14, DEDS ch.6–7, DDIA ch.11). Original text; books cited as further reading.
export default {
'streams-basics': {
  min: 26, ref: 'KDG ch.14 (Stream Processing) · Kafka Streams docs: Core Concepts, Architecture, DSL · DEDS ch.6 · KIP-1033 (processing exception handler)',
  learn: ['Explain what Kafka Streams is: a library, not a cluster', 'Describe topologies of source, processor and sink nodes', 'Use stateless operations: filter, map, mapValues, flatMap, split, merge, selectKey', 'Understand sub-topologies, tasks, threads and scaling', 'Configure error handling and the basic run loop'],
  met: ['Tasks', 'Threads', 'Sub-topologies'],
  nodes: {
    in: { k: 'chips', x: 110, y: 130, w: 180, l: 'orders (6 partitions)', c: ['o1', 'o2', 'o3', 'o4'], mono: true },
    flt: { x: 320, y: 130, l: 'filter', i: 'filter', sub: 'status == PAID', w: 160 },
    mv: { x: 510, y: 130, l: 'mapValues', i: 'gear', sub: '+ amount_eur', w: 160 },
    sk: { x: 700, y: 130, l: 'selectKey', i: 'key', sub: 'key = country', w: 160 },
    br: { x: 880, y: 130, l: 'split', i: 'route', sub: 'big · eu · rest', w: 150 },
    out: { k: 'chips', x: 760, y: 300, w: 380, l: 'sinks', c: ['orders-big', 'orders-eu', 'orders-rest'], mono: true },
    app: { x: 230, y: 330, l: 'App instances', i: 'server', sub: '2 instances × 2 threads', w: 240 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'A library', h: 'Kafka Streams is a library',
      p: ['Kafka Streams is a **Java library** you add to an ordinary application. There is no processing cluster to run: you start more copies of your app to scale, and Kafka itself provides partitioning, group membership, fault tolerance (changelog topics) and exactly-once (transactions).', 'Every instance with the same `application.id` is part of one app: it is the consumer group id and the prefix for the app’s internal topics.'],
      c: ['key', 'Streams = library + Kafka; scale by running more instances of your app.'],
      show: ['in', 'app', 'note'], f: [['in', 'app', 'acc2', 'consume']], o: { note: { t: 'application.id=order-router · bootstrap.servers=… · default.key.serde / default.value.serde' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Topology', h: 'Topologies: sources, processors, sinks',
      p: ['A **topology** is a graph of processor nodes. **Source** nodes read topics, **processors** transform records, **sink** nodes write topics. You build it with the high-level **DSL** (`builder.stream("orders").filter(…).to("out")`) or the low-level **Processor API** for custom logic.', 'Records flow depth-first through the graph one at a time: a record reaches the sink before the next record is read from the source.'],
      c: ['key', 'DSL for most work; Processor API when you need full control.'],
      add: ['flt', 'mv', 'sk', 'br', 'out'], f: [['in', 'flt', 'acc2', ''], ['flt', 'mv', 'acc2', ''], ['mv', 'sk', 'acc2', ''], ['sk', 'br', 'acc2', ''], ['br', 'out', 'acc2', '']], o: { note: { t: 'builder.stream("orders").filter(…).mapValues(…).selectKey(…).split()…' } } },
    { tag: 'CONCEPT', n: 'Stateless ops', h: 'Stateless operations',
      p: ['`filter`/`filterNot` keep or drop records. `mapValues` changes the value only; `map` changes key and value; `flatMap`/`flatMapValues` emit zero or more records per input. `split().branch(…)` routes records by predicate (first match wins); `merge` combines streams; `peek`/`foreach` observe.', 'Each operates on one record with no memory of others, so they are cheap and need no state stores.'],
      c: ['tip', 'Prefer mapValues over map when the key does not change (next step explains why).'],
      f: [['flt', 'mv', 'good', 'o1, o2, o4']], o: { in: { hl: [0, 1, 3], bad: [2] }, flt: { s: 'good', sub: 'drops o3 (CANCELLED)' } } },
    { tag: 'CONCEPT', n: 'Key changes', h: 'Changing the key marks a repartition',
      p: ['`selectKey`, `map` and `flatMap` may change the key. Records are partitioned by key, so a later **stateful** operation (groupByKey, join) would see records for the same new key spread over many partitions. Streams therefore inserts a **repartition topic** (`<app.id>-…-repartition`) before the stateful step, writing records by the new key and reading them back.', '`mapValues` keeps the key, so it never triggers repartitioning. That is why it is preferred whenever possible.'],
      c: ['warn', 'Key-changing operations followed by grouping or joins cost an extra topic round trip.'],
      o: { sk: { s: 'warn', sub: 'key = country → repartition' }, note: { t: 'order-router-KSTREAM-KEY-SELECT-0000000003-repartition (if grouped later)' } } },
    { tag: 'CASE', n: 'Routing', h: 'Case: routing orders to topics',
      p: ['Our app keeps PAID orders, adds an EUR amount, rekeys by country and splits: amount ≥ 500 → `orders-big`, DE/FR → `orders-eu`, the rest → `orders-rest`. o4 (US, 999) goes to big, o1 (DE) to eu, o2 (US, 15) to rest.', 'Because the output topics are keyed by country, downstream consumers get each country’s orders in one partition.'],
      c: ['tip', 'split() checks branches in order; the first matching predicate wins.'],
      f: [['br', 'out', 'good', 'o4→big · o1→eu · o2→rest']], o: { out: { c: ['orders-big: US o4', 'orders-eu: DE o1', 'orders-rest: US o2'], hl: [0, 1, 2] } }, m: ['–', '–', '1'] },
    { tag: 'CONCEPT', n: 'Sub-topologies', h: 'Sub-topologies and tasks',
      p: ['Repartition topics cut a topology into **sub-topologies** that run independently. Streams creates one **task** per input partition per sub-topology (named `<subtopology>_<partition>`, e.g. `0_3`). A task owns its partitions, processors and state stores: it is the unit of parallelism and of failover.', 'Here 6 partitions × 2 sub-topologies = **12 tasks**.'],
      c: ['key', 'Tasks = partitions × sub-topologies; tasks are what move between instances.'],
      add: ['app'], o: { app: { sub: '12 tasks: 0_0 … 1_5' }, note: { t: 'Sub-topology 0: orders → … → repartition · Sub-topology 1: repartition → aggregate → out' } }, m: ['12', '–', '2'] },
    { tag: 'CONCEPT', n: 'Threads', h: 'Threads and instances',
      p: ['Each instance runs `num.stream.threads` threads (default 1); each thread runs a consumer, producer and some tasks. Tasks are spread across all threads of all instances by the group assignment; adding instances or threads moves tasks, and their state, to them.', 'Max useful parallelism = number of tasks. With 12 tasks, a 13th thread would sit idle.'],
      c: ['tip', 'Scale by adding instances or threads up to the task count.'],
      o: { app: { sub: '2 instances × 2 threads → 3 tasks each' } }, m: ['12', '4', '2'] },
    { tag: 'CONCEPT', n: 'Errors', h: 'Error handling',
      p: ['A record that cannot be deserialised hits `default.deserialization.exception.handler`: `LogAndFailExceptionHandler` (default) stops the thread, `LogAndContinueExceptionHandler` skips it. Since 3.9, a **processing exception handler** (KIP-1033) handles exceptions thrown inside your processors, and a production exception handler covers send failures.', 'If a thread dies, the `StreamsUncaughtExceptionHandler` decides: `REPLACE_THREAD`, `SHUTDOWN_CLIENT` or `SHUTDOWN_APPLICATION`.'],
      c: ['warn', 'Defaults fail fast: decide explicitly whether poison records may be skipped.'],
      o: { note: { t: 'default.deserialization.exception.handler=LogAndContinueExceptionHandler · send skipped to a DLQ in your handler' } } },
    { tag: 'TRADE-OFF', n: 'Library vs cluster', h: 'Trade-off: Streams vs a processing cluster',
      table: [['Aspect', 'Kafka Streams', 'Flink / Spark'], ['Deployment', 'Your app (JVM)', 'Separate cluster'], ['Inputs/outputs', 'Kafka only', 'Many sources/sinks'], ['State', 'Local RocksDB + changelogs', 'Managed snapshots/checkpoints'], ['Scaling', 'Partitions → tasks', 'Operator parallelism'], ['Languages', 'Java/Kotlin/Scala', 'Java, SQL, Python']],
      p: ['Streams fits microservices that read and write Kafka; Flink fits large multi-source jobs and SQL-centric teams (lesson 6).'],
      c: ['tip', 'Kafka in, Kafka out, JVM service ⇒ Kafka Streams is the lightest option.'],
      o: { note: { t: 'No Python Kafka Streams: Python teams use Flink (PyFlink), Faust forks, Bytewax or Quix' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Streams basics',
      table: [['Concept', 'Meaning'], ['application.id', 'Group id + internal topic prefix'], ['Topology', 'Source → processors → sink'], ['Stateless ops', 'filter, map(Values), flatMap, split, merge'], ['Repartition', 'After key change, before stateful op'], ['Task', 'Partition × sub-topology'], ['Scaling', 'Instances × threads ≤ tasks']],
      c: ['key', 'Partitions define tasks; tasks define parallelism.'],
      o: { note: { t: 'Next: KTables and the stream–table duality.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE A STATELESS TOPOLOGY AND TASK ASSIGNMENT (Java DSL in the comments)', src: `
from itertools import cycle

# --- a tiny DSL-like pipeline: each operator is a generator over (key, value) records ---
def source(records):
    yield from records

def filter_(pred, stream):
    return ((k, v) for k, v in stream if pred(k, v))

def map_values(fn, stream):                       # key unchanged -> no repartition needed
    return ((k, fn(v)) for k, v in stream)

def select_key(fn, stream):                       # key changed -> repartition before grouping
    return ((fn(k, v), v) for k, v in stream)

def split(stream, branches):                      # KStream.split().branch(...)
    out = {name: [] for name, _ in branches}
    for k, v in stream:
        for name, pred in branches:
            if pred(k, v):
                out[name].append((k, v))
                break
    return out

orders = [("o1", {"country": "DE", "amount": 120, "status": "PAID"}),
          ("o2", {"country": "US", "amount": 15, "status": "PAID"}),
          ("o3", {"country": "FR", "amount": 300, "status": "CANCELLED"}),
          ("o4", {"country": "US", "amount": 999, "status": "PAID"})]

paid = filter_(lambda k, v: v["status"] == "PAID", source(orders))
with_eur = map_values(lambda v: {**v, "amount_eur": round(v["amount"] * 0.92, 2)}, paid)
by_country = select_key(lambda k, v: v["country"], with_eur)
routes = split(by_country, [("big", lambda k, v: v["amount"] >= 500),
                            ("eu", lambda k, v: k in ("DE", "FR")),
                            ("rest", lambda k, v: True)])
for name, recs in routes.items():
    print(f"to orders-{name:4s}: {recs}")

# --- tasks and threads: one task per input partition per sub-topology ---
partitions, sub_topologies = 6, 2                 # selectKey + groupBy => 2 sub-topologies
tasks = [f"{s}_{p}" for s in range(sub_topologies) for p in range(partitions)]
threads = [f"instance{i}-thread{t}" for i in (1, 2) for t in (1, 2)]
assignment = {t: [] for t in threads}
for task, thread in zip(tasks, cycle(threads)):
    assignment[thread].append(task)
print(len(tasks), "tasks:", assignment)
print("max useful threads =", partitions * sub_topologies, "(more threads stay idle)")
# Java DSL equivalent:
#   KStream<String, Order> paid = builder.<String, Order>stream("orders")
#       .filter((k, o) -> o.status().equals("PAID"))
#       .mapValues(o -> o.withEur(o.amount() * 0.92))
#       .selectKey((k, o) -> o.country());
#   paid.split()
#       .branch((k, o) -> o.amount() >= 500, Branched.withConsumer(s -> s.to("orders-big")))
#       .branch((k, o) -> Set.of("DE", "FR").contains(k), Branched.withConsumer(s -> s.to("orders-eu")))
#       .defaultBranch(Branched.withConsumer(s -> s.to("orders-rest")));` },
  quiz: [
    ['How do you scale a Kafka Streams application?', ['Add nodes to a Streams cluster', 'Run more instances or threads of the app, up to the number of tasks', 'Add brokers only', 'Increase batch size'], 1, 'Library.'],
    ['Which operation never triggers repartitioning?', ['selectKey', 'map', 'mapValues', 'flatMap'], 2, 'Key unchanged.'],
    ['How many tasks for 8 input partitions and 2 sub-topologies?', ['2', '8', '10', '16'], 3, 'Partitions × sub-topologies.'],
  ],
},

'ktables': {
  min: 26, ref: 'KDG ch.14 · Kafka Streams docs: Duality of Streams and Tables, KTable, GlobalKTable, record caches · DEDS ch.7 · Confluent blog “Streams and Tables in Apache Kafka”',
  learn: ['Contrast KStream (event) and KTable (changelog/upsert) semantics', 'Explain the stream–table duality', 'Aggregate streams and tables, including subtractors for table re-grouping', 'Understand the record cache and how often KTables emit', 'Choose between KTable and GlobalKTable'],
  met: ['Records', 'Rows', 'Emitted'],
  nodes: {
    t: { k: 'chips', x: 150, y: 120, w: 260, l: 'user-locations', c: ['alice:Berlin', 'bob:Paris', 'alice:Paris', 'carol:Berlin', 'bob:null'], mono: true },
    ks: { x: 470, y: 90, l: 'KStream view', i: 'play', sub: 'every record = event', w: 210 },
    kt: { k: 'db', x: 470, y: 250, l: 'KTable view', sub: 'latest per key', w: 210 },
    agg: { k: 'db', x: 800, y: 250, l: 'users per city', sub: 'KTable<city, count>', w: 220 },
    gk: { x: 800, y: 90, l: 'GlobalKTable', i: 'globe', sub: 'full copy per instance', w: 220 },
    note: { k: 'text', x: 470, y: 440, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two views', h: 'One topic, two meanings',
      p: ['Topic `user-locations` holds `alice:Berlin, bob:Paris, alice:Paris, carol:Berlin, bob:null`. Read as a **KStream**, each record is an independent **event**: alice moved twice, there were 4 moves. Read as a **KTable**, each record is an **upsert** of the key’s current value, and null is a **delete**: right now alice is in Paris, carol in Berlin, bob is gone.', 'Which one you choose is a statement about what the data **means**.'],
      c: ['key', 'KStream = facts that happened; KTable = current state per key.'],
      show: ['t', 'ks', 'kt', 'note'], f: [['t', 'ks', 'acc2', 'events'], ['t', 'kt', 'acc2', 'upserts']], o: { ks: { sub: '4 moves (Berlin 2, Paris 2)' }, kt: { sub: 'alice:Paris, carol:Berlin' } }, m: ['5', '2', '–'] },
    { tag: 'CONCEPT', n: 'Duality', h: 'The stream–table duality',
      p: ['A **table** is the result of applying a stream of changes in order: aggregate a changelog and you get a table. A **stream** is the changelog of a table: capture every update to a table and you get a stream. Databases work this way internally (a log plus materialised tables).', 'Kafka Streams uses this everywhere: every KTable has a changelog stream (`toStream()`), and every aggregation of a stream produces a KTable.'],
      c: ['key', 'Table = fold(stream); stream = changelog(table).'],
      f: [['kt', 'ks', 'acc2', 'toStream()'], ['ks', 'kt', 'acc2', 'aggregate()']], o: { note: { t: 'DDIA ch.11: “the log is the database; tables are caches of its latest state”' } } },
    { tag: 'CONCEPT', n: 'Reading tables', h: 'Creating a KTable',
      p: ['`builder.table("user-locations", Materialized.as("locations-store"))` reads the topic into a **state store** holding the latest value per key. The topic should be **compacted**, since only the latest value per key matters.', 'With `topology.optimization=all`, Streams reuses the **source topic as the store’s changelog** instead of creating another internal topic, saving storage; restores then read the source topic.'],
      c: ['tip', 'Table source topics should be compacted and keyed by the table’s primary key.'],
      o: { kt: { sub: 'store locations-store (RocksDB)' }, note: { t: 'topology.optimization=all → no extra -changelog topic for source KTables' } } },
    { tag: 'CONCEPT', n: 'Stream agg', h: 'Aggregating a stream',
      p: ['`stream.groupBy((user, city) -> city).count()` counts **events** per city: Berlin 2, Paris 2. Each input only **adds**: a stream aggregation needs an initializer and an adder.', 'The result is a `KTable<city, Long>` whose changelog emits the running counts. groupBy changed the key, so Streams inserts a repartition topic first.'],
      c: ['key', 'Stream aggregation: initializer + adder.'],
      add: ['agg'], f: [['ks', 'agg', 'acc2', 'groupBy(city).count()']], o: { agg: { sub: 'events: Berlin 2, Paris 2' } }, m: ['5', '2', '4'] },
    { tag: 'CONCEPT', n: 'Table agg', h: 'Aggregating a table needs a subtractor',
      p: ['Counting **current users** per city is a **table** aggregation: `table.groupBy((u, c) -> KeyValue.pair(c, u)).count()`. When alice moves Berlin → Paris, the old row must be **removed** from Berlin’s group before it is **added** to Paris. KGroupedTable aggregations therefore take an **adder and a subtractor**; Streams sends both for each update.', 'The changelog of the aggregate: Berlin 1, Paris 1, Berlin 0, Paris 2, Berlin 1, Paris 1: final state Berlin 1 (carol), Paris 1 (alice).'],
      c: ['key', 'Table aggregation: initializer + adder + subtractor.'],
      f: [['kt', 'agg', 'good', 'groupBy(city).count()']], o: { agg: { s: 'good', sub: 'users now: Berlin 1, Paris 1' }, note: { t: 'alice: Berlin → Paris ⇒ subtract(Berlin), add(Paris)' } }, m: ['5', '2', '6'] },
    { tag: 'CONCEPT', n: 'Caching', h: 'Record cache and emit frequency',
      p: ['Without caching, every update to a KTable is forwarded downstream and written to the changelog: 6 updates above. The **record cache** (`statestore.cache.max.bytes`, 10 MB default per instance) keeps the latest value per key and forwards it on **commit** or eviction: here 2 records instead of 6.', 'So KTable output frequency depends on commit interval and cache size, not only on input. For tests or “every change” semantics set the cache to 0; for final-results-only use `suppress` (lesson 4).'],
      c: ['tip', 'Fewer, later updates (cache) vs every update immediately (no cache).'],
      o: { agg: { sub: 'forwarded: Berlin 1, Paris 1 (6 → 2)' }, note: { t: 'statestore.cache.max.bytes=10485760 · commit.interval.ms=30000' } }, m: ['5', '2', '2'] },
    { tag: 'CONCEPT', n: 'Filters', h: 'Table operations produce tombstones',
      p: ['Operations on a KTable keep table semantics: `filter` on a KTable emits a **tombstone** for a key that stops matching, so downstream tables delete it. `mapValues` updates values per key; `join` produces a table of joined values.', 'A KStream filter, by contrast, simply drops events. Mixing the two semantics accidentally is a common source of bugs.'],
      c: ['warn', 'KTable.filter emits deletes; KStream.filter just drops.'],
      o: { kt: { sub: 'filter(city=="Paris") → carol: null' }, note: { t: 'carol no longer matches ⇒ tombstone(carol) downstream' } } },
    { tag: 'CONCEPT', n: 'GlobalKTable', h: 'GlobalKTable: a full copy everywhere',
      p: ['A regular KTable is **partitioned**: each task holds only its partitions’ keys, so joins require co-partitioning. A **GlobalKTable** reads **all partitions** of its topic into every instance, by a dedicated global thread, bootstrapped fully at startup.', 'Use it for small-to-medium reference data (currencies, product catalogue) joined from streams keyed differently: no repartitioning needed, and the join can use a key extracted from the stream’s value. Costs: every instance stores everything, and global table updates are not time-synchronised with the stream.'],
      c: ['tip', 'GlobalKTable = broadcast join table; size it to fit every instance.'],
      add: ['gk'], f: [['t', 'gk', 'acc2', 'all partitions']], o: { gk: { sub: 'all 5 keys on every instance' } } },
    { tag: 'TRADE-OFF', n: 'KTable vs Global', h: 'Trade-off: KTable or GlobalKTable?',
      table: [['Aspect', 'KTable', 'GlobalKTable'], ['Data per instance', 'Its partitions only', 'Everything'], ['Join requirement', 'Co-partitioned, same key', 'Any key via mapper'], ['Scales with', 'Partitions', 'Must fit each instance'], ['Startup', 'Restore assigned tasks', 'Load whole topic first'], ['Time semantics', 'Synchronised by timestamps', 'Not synchronised']],
      p: ['Large, frequently changing tables belong in partitioned KTables; small reference data in GlobalKTables.'],
      c: ['tip', 'Rule of thumb: GlobalKTable if it fits comfortably in memory/disk of every instance.'],
      o: { note: { t: 'builder.globalTable("currencies") vs builder.table("customers")' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: tables in Streams',
      table: [['Concept', 'Meaning'], ['KStream', 'Events, insert semantics'], ['KTable', 'Upserts, null = delete'], ['Duality', 'Table = aggregated stream'], ['Table agg', 'Adder + subtractor'], ['Cache', 'Dedup updates until commit'], ['GlobalKTable', 'Full copy, broadcast joins']],
      c: ['key', 'Choose stream or table by meaning; tables need subtractors when re-grouped.'],
      o: { note: { t: 'Next: state stores, changelogs and standbys.' } } },
  ],
  code: { title: 'PYTHON · KSTREAM VS KTABLE SEMANTICS, SUBTRACTORS AND THE RECORD CACHE', src: `
# Same records, two interpretations
RECORDS = [("alice", "Berlin"), ("bob", "Paris"), ("alice", "Paris"), ("carol", "Berlin"),
           ("bob", None)]                                   # None = tombstone (bob deleted)

# KStream: every record is an independent event -> count all moves per city
stream_counts = {}
for user, city in RECORDS:
    if city is not None:
        stream_counts[city] = stream_counts.get(city, 0) + 1

# KTable: each record is an upsert of the user's current city -> users per city now.
# groupBy(city) on a KTable needs an adder AND a subtractor: an update removes the
# old value from its old group before adding the new value to the new group.
table, users_per_city, changelog = {}, {}, []
for user, city in RECORDS:
    old = table.get(user)
    if old is not None:                                    # subtractor
        users_per_city[old] -= 1
        changelog.append((old, users_per_city[old]))
    if city is None:
        table.pop(user, None)
    else:
        table[user] = city
        users_per_city[city] = users_per_city.get(city, 0) + 1   # adder
        changelog.append((city, users_per_city[city]))

print("KStream  count of events per city :", stream_counts)
print("KTable   current users            :", table)
print("KTable   users per city now       :", users_per_city)
print("changelog of the aggregate        :", changelog)

# Record cache: with caching, only the latest value per key is forwarded at commit time
cached = {}
for city, count in changelog:
    cached[city] = count
print("forwarded with cache (one per key):", cached, f"({len(changelog)} updates -> {len(cached)})")
# Java:
#   KTable<String, String> locations = builder.table("user-locations");
#   KTable<String, Long> usersPerCity = locations
#       .groupBy((user, city) -> KeyValue.pair(city, user))   // re-key a table
#       .count(Materialized.as("users-per-city"));             // adder + subtractor built in
#   GlobalKTable<String, Rate> rates = builder.globalTable("currency-rates");` },
  quiz: [
    ['What does a null value mean in a KTable source topic?', ['Empty string', 'Delete the key (tombstone)', 'Error', 'Keep previous'], 1, 'Delete.'],
    ['Why does a KGroupedTable aggregation need a subtractor?', ['Speed', 'Updates must remove the old value from its old group', 'For windows', 'For EOS'], 1, 'Re-grouping.'],
    ['When is a GlobalKTable a good choice?', ['Huge, fast-changing tables', 'Small reference data joined by a key from the stream value', 'Windowed joins', 'Never'], 1, 'Broadcast.'],
  ],
},

'state-stores': {
  min: 26, ref: 'Kafka Streams docs: State, Fault tolerance, Interactive Queries, Memory management · KIP-441 (warmup replicas), KIP-889 (versioned stores), KIP-796 (IQv2) · KDG ch.14',
  learn: ['Explain local state stores (RocksDB, in-memory; key-value, window, session)', 'Describe changelog topics, checkpoints and restoration', 'Use standby and warmup replicas to cut failover time', 'Query state with interactive queries', 'Operate stores: state.dir, RocksDB memory, rack awareness'],
  met: ['Store size', 'Restore', 'Failover'],
  nodes: {
    t1: { x: 150, y: 120, l: 'Task 0_3 (instance A)', i: 'server', sub: 'active', w: 230 },
    st: { k: 'db', x: 150, y: 290, l: 'RocksDB store', sub: 'user-points · 50 GB', w: 210 },
    cl: { k: 'chips', x: 500, y: 290, w: 280, l: 'app-user-points-changelog', c: ['…'], mono: true },
    sb: { x: 850, y: 120, l: 'Task 0_3 (instance B)', i: 'server', sub: 'standby', w: 230 },
    sb2: { k: 'db', x: 850, y: 290, l: 'Standby copy', sub: 'lag ≈ 0', w: 200 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Local state', h: 'Stateful operations need local state',
      p: ['Counts, aggregations, joins and windows must remember earlier records. Kafka Streams keeps that memory in **state stores** local to each task: by default **RocksDB** on disk (larger than memory, fast), or in-memory stores. Store types: key-value, **window** (key + window start) and **session** stores; most DSL stores are **timestamped** (value plus timestamp).', 'Local state means lookups are local disk/memory reads at microsecond scale, not network calls to a database.'],
      c: ['key', 'State lives with the task that owns the partition.'],
      show: ['t1', 'st', 'note'], f: [['t1', 'st', 'acc2', 'get/put']], o: { note: { t: 'Default store: RocksDB under state.dir/<application.id>/0_3/' } }, m: ['50 GB', '–', '–'] },
    { tag: 'CONCEPT', n: 'Changelog', h: 'Changelog topics make state durable',
      p: ['Every write to a store is also sent to an internal, **compacted** changelog topic `<application.id>-<store>-changelog` (window stores use compact+delete with retention). Partition 3 of the changelog belongs to task 0_3.', 'The local store is a **cache of the changelog**: if the disk is lost, the store can be rebuilt from Kafka. Changelog writes are batched with the record cache and committed with offsets (transactionally under EOS).'],
      c: ['key', 'Local RocksDB = fast copy; changelog topic = durable truth.'],
      add: ['cl'], f: [['st', 'cl', 'acc2', 'put(user-42, 1310)']], o: { cl: { c: ['…', 'user-42:1290', 'user-42:1310'], hl: [2] } } },
    { tag: 'CONCEPT', n: 'Checkpoints', h: 'Checkpoints and warm restarts',
      p: ['On clean commits the task writes a `.checkpoint` file recording the changelog offset its local store reflects. After a restart on the **same machine**, Streams restores only from that offset to the end of the changelog: seconds instead of minutes.', 'If the checkpoint is missing (crash under EOS, new machine, wiped disk), the task replays the changelog from the start. Compaction keeps that replay proportional to the number of keys.'],
      c: ['tip', 'Persistent volumes for state.dir make restarts warm; never leave it at /tmp in production.'],
      o: { st: { sub: '.checkpoint: changelog-3 @ 9,800' }, note: { t: 'Warm restart: replay 200 records · cold: replay whole compacted changelog' } }, m: ['50 GB', '200 rec', '–'] },
    { tag: 'CASE', n: 'Failover', h: 'Case: the instance dies',
      p: ['Instance A dies. Task 0_3 is reassigned to instance B, which has no local copy. Before processing, B must **restore** 50 GB from the changelog: at ~100 MB/s that is about **500 s** of downtime for that partition, while its lag grows.', 'Large state makes failover slow. The fix is to keep a copy ready elsewhere.'],
      c: ['warn', 'Restore time ≈ state size / restore throughput: big stores mean long failovers.'],
      add: ['sb'], f: [['cl', 'sb', 'warn', 'restore 50 GB']], o: { t1: { s: 'bad', sub: 'dead' }, sb: { s: 'warn', sub: 'restoring… 500 s' } }, m: ['50 GB', '500 s', 'slow'] },
    { tag: 'CONCEPT', n: 'Standbys', h: 'Standby replicas',
      p: ['`num.standby.replicas=1` (default 0) makes Streams keep a **standby** task on another instance that continuously consumes the changelog into its own store. When the active task fails, the assignor prefers the instance with the standby, which only replays the small remaining lag.', 'Cost: double storage and changelog read traffic per standby. With rack tags (`rack.aware.assignment.tags`, client.tag.*) standbys are placed in different zones.'],
      c: ['key', 'Standbys trade storage for near-instant failover.'],
      add: ['sb2'], f: [['cl', 'sb2', 'acc2', 'tail changelog']], o: { t1: { s: '', sub: 'active' }, sb: { s: 'good', sub: 'standby, lag ≈ 20k records' }, sb2: { sub: 'warm copy' }, note: { t: 'Failover with standby: replay ~20,000 records ≈ 0.4 s' } }, m: ['2 × 50 GB', '0.4 s', 'fast'] },
    { tag: 'CONCEPT', n: 'Warmups', h: 'Warmup replicas and balanced assignment',
      p: ['When scaling out, moving a stateful task to a new, empty instance would cause a long restore. Since KIP-441 (2.6), Streams first assigns a **warmup replica** there, keeps the task active where its state is, and moves it only when the warmup has caught up (lag below `acceptable.recovery.lag`, 10,000 records by default).', '`max.warmup.replicas` (default 2) limits how many warm up at once; probing rebalances every `probing.rebalance.interval.ms` (10 min) check progress.'],
      c: ['tip', 'Scaling out is gradual: tasks move only once their state is warm.'],
      o: { note: { t: 'acceptable.recovery.lag=10000 · max.warmup.replicas=2 · probing.rebalance.interval.ms=600000' } } },
    { tag: 'CONCEPT', n: 'IQ', h: 'Interactive queries: read state directly',
      p: ['Stores can be queried by the application itself: `streams.store(StoreQueryParameters.fromNameAndType("user-points", …))` for local data, and `queryMetadataForKey(store, key, serializer)` to find **which instance** holds a key. With `application.server=host:port` set, each instance advertises its endpoint; you add an HTTP/gRPC layer to forward requests.', 'Queries can be served from standbys (stale reads) during failover. IQv2 (KIP-796) adds typed queries and position-based consistency bounds.'],
      c: ['tip', 'IQ turns a Streams app into a queryable materialised view, but you build the RPC layer.'],
      o: { sb: { s: '', sub: 'standby' }, note: { t: 'GET /points/user-42 → metadata says instance A:7070 → forward → 1310' } } },
    { tag: 'CONCEPT', n: 'Operations', h: 'Operating stores',
      p: ['Set `state.dir` to a persistent volume (default is under the temp directory). Bound **RocksDB memory** with a `RocksDBConfigSetter` sharing one block cache and write buffer manager across stores, or many stores will exhaust off-heap memory.', 'Watch restore metrics (`restore-rate`, remaining records), store sizes and changelog topic sizes. Removing or renaming a store changes changelog names: plan state migrations like schema changes.'],
      c: ['warn', 'Unbounded RocksDB memory is a classic cause of OOM-killed Streams pods.'],
      o: { note: { t: 'state.dir=/var/lib/kafka-streams · rocksdb.config.setter=com.acme.BoundedMemoryRocksDBConfig' } } },
    { tag: 'THEORY', n: 'Versioned', h: 'Theory: versioned stores and time',
      p: ['A normal key-value store holds only the latest value. **Versioned** stores (KIP-889, 3.5) keep values with validity intervals for a history retention, so a stream–table join can look up the table value **as of the stream record’s timestamp**, giving correct results for out-of-order data.', 'This connects state with time, the topic of the next lesson.'],
      c: ['tip', 'Versioned table stores make joins timestamp-correct for late records.'],
      o: { st: { sub: 'versioned: user-42 [t0,t5)=1290, [t5,∞)=1310' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: state stores',
      table: [['Concept', 'Takeaway'], ['Store', 'RocksDB (default) or in-memory; KV/window/session'], ['Changelog', 'Compacted topic per store'], ['Checkpoint', 'Warm restart from offset'], ['Standby', 'Hot copy for fast failover'], ['Warmup', 'Gradual moves when scaling'], ['IQ', 'Query state; find key’s host']],
      c: ['key', 'Local state + changelog topics give fast lookups and fault tolerance.'],
      o: { note: { t: 'Next: windowing and time.' } } },
  ],
  code: { title: 'PYTHON · CHANGELOG RESTORE, CHECKPOINTS AND FAILOVER TIME (simulation)', src: `
class Store:
    """A key-value store whose every write is also appended to a changelog."""
    def __init__(self, changelog):
        self.data, self.changelog = {}, changelog

    def put(self, key, value):
        self.data[key] = value
        self.changelog.append((key, value))

def restore(changelog, from_offset=0, base=None):
    """Rebuild a store by replaying the changelog from a checkpointed offset."""
    data = dict(base or {})
    for key, value in changelog[from_offset:]:
        if value is None:
            data.pop(key, None)
        else:
            data[key] = value
    return data, len(changelog) - from_offset

changelog = []
store = Store(changelog)
for i in range(10_000):                       # 10,000 updates to 500 keys
    store.put(f"user-{i % 500}", i)

# 1) task moves to a new instance with no local state: replay the whole changelog
rebuilt, replayed = restore(changelog)
print("cold restore: replayed", replayed, "records, equal:", rebuilt == store.data)

# 2) compaction keeps only the latest value per key -> far fewer records to replay
compacted = list({k: (k, v) for k, v in changelog}.values())
_, replayed = restore(compacted)
print("after compaction: replayed", replayed, "records")

# 3) same instance restarts with a checkpoint file at offset 9,800
local = restore(changelog[:9_800])[0]
rebuilt, replayed = restore(changelog, from_offset=9_800, base=local)
print("warm restart from checkpoint: replayed", replayed, "records, equal:", rebuilt == store.data)

# 4) failover time estimates
def restore_seconds(state_gb, mb_per_s):
    return state_gb * 1000 / mb_per_s

print(f"no standby, 50 GB state at 100 MB/s: {restore_seconds(50, 100):.0f} s")
print(f"standby lagging 20,000 records at 50,000 rec/s: {20_000 / 50_000:.1f} s")
# Java: props.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);
#       props.put(StreamsConfig.STATE_DIR_CONFIG, "/var/lib/kafka-streams");
#       ReadOnlyKeyValueStore<String, Long> s = streams.store(
#           StoreQueryParameters.fromNameAndType("user-points", QueryableStoreTypes.keyValueStore()));` },
  quiz: [
    ['What makes a local state store durable?', ['RAID', 'Its compacted changelog topic in Kafka', 'The checkpoint file alone', 'ZooKeeper'], 1, 'Rebuildable.'],
    ['What do standby replicas provide?', ['More throughput', 'Warm copies of state for fast failover', 'Exactly-once', 'Compression'], 1, 'num.standby.replicas.'],
    ['How do you find which instance holds a key for an interactive query?', ['Broadcast', 'queryMetadataForKey with application.server configured', 'Ask the broker', 'Hash it yourself'], 1, 'Metadata.'],
  ],
},

'windowing': {
  min: 28, ref: 'Kafka Streams docs: Windowing, Time, Suppression · KIP-328 (suppress), KIP-450 (sliding windows), KIP-633 (explicit grace), KIP-825 (emit strategy) · DDIA ch.11 (reasoning about time) · Akidau et al. “Streaming Systems”',
  learn: ['Distinguish event time, processing time and stream time', 'Use tumbling, hopping, sliding and session windows', 'Handle out-of-order records with grace periods', 'Emit final results with suppress or emit-on-close', 'Size window retention and monitor dropped late records'],
  met: ['Stream time', 'Window [0,60)', 'Dropped'],
  nodes: {
    in: { k: 'chips', x: 150, y: 110, w: 260, l: 'clicks (arrival order, event-time s)', c: ['5', '42', '61', '30', '95', '118', '50', '150'], mono: true },
    w0: { k: 'db', x: 480, y: 110, l: 'Window [0,60)', sub: 'count 0', w: 190 },
    w1: { k: 'db', x: 480, y: 250, l: 'Window [60,120)', sub: 'count 0', w: 190 },
    w2: { k: 'db', x: 480, y: 390, l: 'Window [120,180)', sub: 'count 0', w: 190 },
    out: { k: 'chips', x: 820, y: 250, w: 280, l: 'clicks-per-minute', c: ['…'], mono: true },
    note: { k: 'text', x: 790, y: 420, w: 400, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Three clocks', h: 'Event time, processing time, stream time',
      p: ['**Event time** is when something happened (the record timestamp, set by the producer or a `TimestampExtractor`). **Processing time** is the wall clock of the machine processing it. Records arrive **out of order**: mobile clients buffer, partitions lag, retries delay.', 'Kafka Streams windows by event time and tracks **stream time** per task: the largest event timestamp seen so far. Stream time advances **only when records arrive**, so it is deterministic and replayable.'],
      c: ['key', 'Windows use event time; progress is measured by stream time, not the wall clock.'],
      show: ['in', 'note'], o: { note: { t: 'Arrival: 5, 42, 61, 30, 95… · 30 arrives after 61 (out of order)' } }, m: ['0', '–', '0'] },
    { tag: 'CONCEPT', n: 'Tumbling', h: 'Tumbling windows',
      p: ['**Tumbling** windows are fixed-size, non-overlapping and aligned to the epoch: 1-minute windows are [0,60), [60,120)… Each record belongs to exactly one window. `TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(30))`.', 'Records 5 and 42 go to [0,60); 61 opens [60,120). Stream time is now 61.'],
      c: ['key', 'Tumbling: one window per record, start inclusive, end exclusive.'],
      add: ['w0', 'w1'], f: [['in', 'w0', 'acc2', '5, 42'], ['in', 'w1', 'acc2', '61']], o: { in: { hl: [0, 1, 2] }, w0: { sub: 'count 2' }, w1: { sub: 'count 1' } }, m: ['61', '2', '0'] },
    { tag: 'CONCEPT', n: 'Grace', h: 'Out-of-order records and grace periods',
      p: ['Record 30 arrives after 61. Its window [0,60) has **ended** (stream time 61 ≥ 60) but is still within its **grace period** of 30 s (closes at 60 + 30 = 90), so it is counted: 3.', 'Grace says how late a record may be relative to stream time. Since 3.0 you choose it explicitly (`ofSizeWithNoGrace` or `ofSizeAndGrace`); the old implicit 24 h default is deprecated.'],
      c: ['key', 'A window accepts records until stream time ≥ window end + grace.'],
      f: [['in', 'w0', 'warn', '30 (late, within grace)']], o: { in: { hl: [3] }, w0: { s: 'warn', sub: 'count 3 · closes at 90' } }, m: ['61', '3', '0'] },
    { tag: 'CASE', n: 'Too late', h: 'Case: a record after the window closed',
      p: ['Records 95 and 118 land in [60,120); stream time is 118 ≥ 90, so [0,60) is **closed**. Then 50 arrives: it belongs to [0,60) but is beyond the grace period, so it is **dropped** and counted in the `dropped-records` metric.', 'Choose grace from measured lateness (e.g. p99.9 of event-time delay). More grace means more correct counts but later final results and longer retention.'],
      c: ['warn', 'Records later than the grace period are silently dropped: monitor dropped-records.'],
      f: [['in', 'w0', 'bad', '50 dropped']], o: { in: { hl: [6], bad: [6] }, w0: { s: 'good', sub: 'final: 3' }, w1: { sub: 'count 2' } }, m: ['118', '3 (closed)', '1'] },
    { tag: 'CONCEPT', n: 'Emitting', h: 'Updates vs final results',
      p: ['By default a windowed aggregation is a KTable that emits **updates** as counts change (subject to the record cache): [0,60) might emit 2 then 3. Dashboards are fine with that; alerting or billing often needs **one final result per window**.', '`.suppress(Suppressed.untilWindowCloses(BufferConfig.unbounded()))` holds updates until the window closes; since 3.3, `.emitStrategy(EmitStrategy.onWindowClose())` (KIP-825) does this inside the windowed aggregation more efficiently.'],
      c: ['tip', 'Final results cost latency: they appear only after window end + grace.'],
      add: ['out'], f: [['w0', 'out', 'good', '[0,60) = 3 (final)']], o: { out: { c: ['[0,60)=3'], hl: [0] }, note: { t: 'emitStrategy(onWindowClose()) → one record per window' } } },
    { tag: 'CONCEPT', n: 'Hopping', h: 'Hopping windows',
      p: ['**Hopping** windows have a size and an **advance** smaller than the size, so they overlap: 5-minute windows advancing every minute (“last 5 minutes, updated every minute”). A record belongs to size/advance windows: 5 here.', '`TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), grace).advanceBy(Duration.ofMinutes(1))`. Cost grows with the overlap factor.'],
      c: ['tip', 'Hopping = moving averages; each record updates size/advance windows.'],
      o: { note: { t: 't=130 is in windows starting 0, 60, 120 (no window starts before the epoch); t=400 is in 5' } } },
    { tag: 'CONCEPT', n: 'Sliding', h: 'Sliding windows',
      p: ['**Sliding** windows (KIP-450, 2.7) are defined by a maximum time difference: two records are in the same window if their timestamps are within that difference. Windows are created only where records exist, giving the same answers as tiny-advance hopping windows far more cheaply.', 'Use them for “count events within any 10-minute span”, e.g. 5 failed logins within 10 minutes.'],
      c: ['tip', 'Sliding windows: event-driven, no fixed grid.'],
      o: { note: { t: 'SlidingWindows.ofTimeDifferenceAndGrace(10 min, 1 min)' } } },
    { tag: 'CONCEPT', n: 'Sessions', h: 'Session windows',
      p: ['**Session** windows group a key’s activity separated by an **inactivity gap**: records within 40 s of each other belong to one session; a longer pause starts a new one. Windows have variable length and can **merge** when a late record bridges two sessions.', 'Typical uses: user sessions on a site, device bursts. They need session stores and emit tombstones for merged sessions.'],
      c: ['key', 'Session = activity bounded by gaps; late records can merge sessions.'],
      add: ['w2'], o: { w2: { sub: 'session [5,150] 9 events' }, note: { t: 'SessionWindows.ofInactivityGapAndGrace(40 s, 30 s)' } } },
    { tag: 'CONCEPT', n: 'Retention', h: 'Window store retention',
      p: ['Window stores must keep windows at least **size + grace**; set it with `Materialized.withRetention`. Longer retention lets interactive queries read old windows but costs disk and changelog size (compact+delete).', 'Remember stream time is per task: a partition with no new data does not advance, so its windows never close and suppressed results wait. Low-traffic partitions may need heartbeat records.'],
      c: ['warn', 'No new records ⇒ no stream-time progress ⇒ windows stay open.'],
      o: { note: { t: 'retention ≥ size + grace · idle partition ⇒ final results delayed' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: windowing',
      table: [['Window', 'Shape', 'Use'], ['Tumbling', 'Fixed, no overlap', 'Per-minute counts'], ['Hopping', 'Fixed, overlapping', 'Moving aggregates'], ['Sliding', 'Max time difference', 'Within-N-minutes rules'], ['Session', 'Gap-based, merges', 'User sessions'], ['Grace', 'Lateness allowed', 'Correctness vs latency'], ['Suppress / onWindowClose', 'Final results only', 'Alerts, billing']],
      c: ['key', 'Event time + grace + emit strategy decide what your windows mean.'],
      o: { note: { t: 'Next: joins and repartitioning.' } } },
  ],
  code: { title: 'PYTHON · TUMBLING WINDOWS WITH GRACE, STREAM TIME, HOPPING AND SESSION WINDOWS', src: `
SIZE, GRACE = 60, 30                            # 1-minute tumbling windows, 30 s grace

def tumbling_start(ts, size=SIZE):
    return ts - ts % size                       # windows align to the epoch: [start, start+size)

def hopping_starts(ts, size=300, advance=60):      # windows before t=0 omitted
    first = tumbling_start(ts, advance) - size + advance
    return [s for s in range(max(first, 0), ts + 1, advance) if s <= ts < s + size]

# (event-time seconds, key) in arrival order: some arrive out of order
EVENTS = [(5, "a"), (42, "a"), (61, "a"), (30, "a"), (95, "a"), (118, "a"),
          (50, "a"), (150, "a"), (130, "a"), (200, "a")]

counts, stream_time, closed, dropped = {}, 0, {}, []
for ts, key in EVENTS:
    stream_time = max(stream_time, ts)          # stream time only moves forward, driven by data
    start = tumbling_start(ts)
    if stream_time >= start + SIZE + GRACE:     # window already closed: too late
        dropped.append(ts)
        continue
    counts[(key, start)] = counts.get((key, start), 0) + 1
    for (k, s), n in sorted(counts.items()):   # emit final result once a window closes
        if (k, s) not in closed and stream_time >= s + SIZE + GRACE:
            closed[(k, s)] = n

print("final per-window counts (emitted on close):", closed)
print("still open:", {s: n for (k, s), n in counts.items() if (k, s) not in closed})
print("dropped late records:", dropped, "| stream time:", stream_time)
print("hopping 5-min/1-min windows containing t=130:", hopping_starts(130))

def sessions(timestamps, gap=40):
    out, cur = [], [timestamps[0]]
    for ts in timestamps[1:]:
        if ts - cur[-1] <= gap:
            cur.append(ts)
        else:
            out.append((cur[0], cur[-1], len(cur)))
            cur = [ts]
    return out + [(cur[0], cur[-1], len(cur))]

print("sessions (gap 40 s):", sessions(sorted(ts for ts, _ in EVENTS)))
# Java:
#   clicks.groupByKey()
#       .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(30)))
#       .emitStrategy(EmitStrategy.onWindowClose())
#       .count()
#       .toStream().to("clicks-per-minute");` },
  quiz: [
    ['What advances stream time?', ['The wall clock', 'Records with larger timestamps arriving', 'Commits', 'Rebalances'], 1, 'Data-driven.'],
    ['When does a window stop accepting records?', ['At its end', 'When stream time ≥ window end + grace', 'After commit', 'Never'], 1, 'Grace.'],
    ['Which window type merges when a late record bridges a gap?', ['Tumbling', 'Hopping', 'Session', 'Sliding'], 2, 'Gap-based.'],
  ],
},

'joins-repartition': {
  min: 28, ref: 'Kafka Streams docs: Joining, co-partitioning requirements · KIP-213 (foreign-key joins), KIP-221 (repartition()), KIP-889 (versioned stores in joins) · KDG ch.14 · DEDS ch.7',
  learn: ['Choose between stream–stream, stream–table, table–table and GlobalKTable joins', 'Explain windowed stream–stream joins and their buffering', 'State the co-partitioning requirements and how repartitioning satisfies them', 'Use foreign-key table joins', 'Reason about timing: which side triggers output'],
  met: ['Join', 'Triggers', 'Output'],
  nodes: {
    os: { k: 'chips', x: 150, y: 110, w: 250, l: 'orders (stream, key=customer)', c: ['10 c1 #1', '20 c2 #2', '40 c1 #3'], mono: true },
    ct: { k: 'chips', x: 150, y: 290, w: 250, l: 'customers (table)', c: ['5 c1 gold', '30 c2 silver', '35 c1 platinum'], mono: true },
    j: { x: 500, y: 200, l: 'Join', i: 'layers', sub: 'stream–table, left', w: 200 },
    out: { k: 'chips', x: 820, y: 200, w: 300, l: 'enriched-orders', c: ['…'], mono: true },
    note: { k: 'text', x: 500, y: 440, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Four joins', h: 'Joins in a streaming world',
      p: ['Kafka Streams offers four join families: **stream–stream** (windowed, both sides are events), **stream–table** (enrich events with current state), **table–table** (combine two states, the result is a table) and **stream–GlobalKTable** (broadcast lookup). Foreign-key table joins extend table–table.', 'Each answers a different question, and they differ in **what triggers output** and **what must be co-partitioned**.'],
      c: ['key', 'Pick the join by the semantics of both sides: events or state.'],
      show: ['os', 'ct', 'j', 'out', 'note'], f: [['os', 'j', 'acc2', ''], ['ct', 'j', 'acc2', ''], ['j', 'out', 'acc2', '']], o: { note: { t: 'Inner, left and outer variants exist for most families' } }, m: ['–', '–', '0'] },
    { tag: 'CONCEPT', n: 'Stream–table', h: 'Stream–table join: enrich events',
      p: ['`orders.leftJoin(customers, (order, tier) -> …)` looks up the table **when an order arrives**. Order #1 at t=10 sees c1=gold; order #2 at t=20 finds no c2 yet (left join gives null); order #3 at t=40 sees platinum.', 'Only the **stream** side triggers output: the update c2=silver at t=30 produces nothing by itself. Streams processes both inputs in timestamp order (with `max.task.idle.ms` to wait for the lagging side), so lookups see the table as of the stream record’s time.'],
      c: ['key', 'Stream–table: stream records trigger; table updates are silent.'],
      f: [['j', 'out', 'good', '#1 gold, #2 null, #3 platinum']], o: { out: { c: ['#1 gold', '#2 null', '#3 platinum'], hl: [0, 1, 2] } }, m: ['stream–table', 'stream', '3'] },
    { tag: 'CONCEPT', n: 'Stream–stream', h: 'Stream–stream join: correlate events in time',
      p: ['Joining orders with payments matches **events** that occur close in time: `orders.join(payments, joiner, JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), grace))`. Both sides are buffered in window stores; each new record on **either** side probes the other side’s buffer.', 'Payment for #1 at t=15 matches (5 s apart); a payment for #3 at t=400 is 360 s after the order, outside 5 minutes: no match. For left/outer joins, unmatched results are emitted only after the window closes (since 3.1), avoiding spurious nulls.'],
      c: ['key', 'Stream–stream joins are always windowed: both sides buffered, both trigger.'],
      o: { j: { sub: 'stream–stream, 5-min window' }, out: { c: ['#1 paid 49'], hl: [0] }, note: { t: 'payment #3 at 400 s: |400 − 40| = 360 s > 300 s → no match' } }, m: ['stream–stream', 'both', '1'] },
    { tag: 'CONCEPT', n: 'Table–table', h: 'Table–table join: combine states',
      p: ['Joining two KTables by the same key produces a **KTable** whose value is updated whenever **either** side changes. Example: customers ⋈ customer-preferences, keyed by customer id. A delete on one side produces a tombstone (inner) or an updated partial result (left/outer).', 'Output is a changelog of the joined state, so downstream sees a stream of updates per key.'],
      c: ['key', 'Table–table: both sides trigger; result is a table.'],
      o: { j: { sub: 'table–table' }, note: { t: 'customers ⋈ preferences → profile table, updated on either change' } }, m: ['table–table', 'both', 'table'] },
    { tag: 'CONCEPT', n: 'Co-partitioning', h: 'Co-partitioning: the hidden requirement',
      p: ['Partitioned joins run inside one task, which sees only its own partitions. So both inputs must be **co-partitioned**: keyed by the join key, with the **same number of partitions**, and partitioned by the same strategy. Then key c1 lives in partition 4 of both topics and both land in task 0_4.', 'With 6 vs 8 partitions, most keys sit in different partition numbers (907 of 1,000 in the simulation), so joins would silently miss. Streams validates partition counts and fails with a TopologyException for mismatches it can detect.'],
      c: ['warn', 'Same key, same partition count, same partitioner, or the join is wrong.'],
      o: { os: { sub: '6 partitions' }, ct: { sub: '8 partitions' }, j: { s: 'bad', sub: 'not co-partitioned' }, note: { t: '6 vs 8 partitions: 907/1,000 keys in different partition numbers' } }, m: ['–', '–', 'wrong'] },
    { tag: 'CONCEPT', n: 'Repartition', h: 'Repartitioning to fix keys and counts',
      p: ['If the stream is keyed differently (orders keyed by order id), `selectKey(customer)` before the join makes Streams insert a **repartition topic** with the table’s partition count. You can also force it with `repartition(Repartitioned.numberOfPartitions(8))` (KIP-221).', 'Repartitioning costs an extra write and read of every record through Kafka, and adds latency. Prefer producing inputs already keyed by the join key, or use a GlobalKTable for small tables.'],
      c: ['tip', 'Key upstream by the join key to avoid repartition topics.'],
      f: [['os', 'j', 'warn', 'via -repartition (8 p)']], o: { j: { s: '', sub: 'co-partitioned after repartition' }, os: { sub: 'rekeyed → 8 partitions' }, note: { t: 'orders.selectKey((id, o) -> o.customerId()).join(customers, …)' } }, m: ['stream–table', 'stream', 'ok'] },
    { tag: 'CONCEPT', n: 'GlobalKTable', h: 'Stream–GlobalKTable join',
      p: ['A GlobalKTable is fully present on every instance, so no co-partitioning is needed: `orders.join(products, (orderId, order) -> order.productId(), joiner)` uses a **key mapper** to pick the lookup key from the stream value.', 'Trade-offs: the whole table is stored everywhere and its updates are not time-synchronised with the stream; fine for slowly changing reference data.'],
      c: ['tip', 'GlobalKTable joins avoid repartitioning for small reference tables.'],
      o: { j: { sub: 'stream–GlobalKTable (key mapper)' }, ct: { sub: 'global: all partitions' }, os: { sub: 'any key' } } },
    { tag: 'CONCEPT', n: 'FK joins', h: 'Foreign-key table joins',
      p: ['Orders (key order id, value has customer id) joined to customers (key customer id) is a **foreign-key** join: KIP-213 (2.4) supports it for KTables: `ordersTable.join(customersTable, order -> order.customerId(), joiner)`. Streams handles it with internal subscription and response topics, so the tables need not be co-partitioned.', 'An update to customer c1 re-emits results for **every order** referencing c1 (#1 and #3): powerful but potentially high fan-out.'],
      c: ['key', 'FK joins work across different keys; right-side updates fan out to all referencing rows.'],
      o: { j: { sub: 'FK join: order → customer' }, out: { c: ['#1 c1 bronze', '#3 c1 bronze'], hl: [0, 1] }, note: { t: 'c1 → bronze ⇒ re-emit #1 and #3' } }, m: ['FK table–table', 'both', '2'] },
    { tag: 'TRADE-OFF', n: 'Choosing', h: 'Trade-off: which join?',
      table: [['Join', 'Triggers', 'Windowed', 'Co-partitioned'], ['Stream–stream', 'Both', 'Yes', 'Yes'], ['Stream–table', 'Stream', 'No (versioned optional)', 'Yes'], ['Table–table', 'Both', 'No', 'Yes'], ['Stream–GlobalKTable', 'Stream', 'No', 'No'], ['FK table–table', 'Both', 'No', 'No (internal topics)']],
      p: ['Versioned table stores (KIP-889) make stream–table joins look up the table value valid at the stream record’s timestamp, correcting results for out-of-order streams.'],
      c: ['tip', 'Events + current state ⇒ stream–table; two event streams ⇒ windowed stream–stream.'],
      o: { note: { t: 'Choose by semantics, then fix partitioning' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: joins and repartitioning',
      table: [['Concept', 'Takeaway'], ['Stream–table', 'Enrich; table updates silent'], ['Stream–stream', 'Windowed; both buffered'], ['Table–table', 'Result is a table'], ['Co-partitioning', 'Same key, count, partitioner'], ['Repartition', 'Extra topic round trip'], ['FK / Global', 'Joins without co-partitioning']],
      c: ['key', 'Most join bugs are co-partitioning or timing bugs.'],
      o: { note: { t: 'Next: ksqlDB, Flink and Python options.' } } },
  ],
  code: { title: 'PYTHON · JOIN SEMANTICS: STREAM–TABLE, STREAM–STREAM, FOREIGN KEY AND CO-PARTITIONING', src: `
# Records are (timestamp_s, key, value) and are processed in timestamp order.
orders = [(10, "c1", "order#1"), (20, "c2", "order#2"), (40, "c1", "order#3")]
customer_updates = [(5, "c1", "gold"), (30, "c2", "silver"), (35, "c1", "platinum")]
payments = [(15, "order#1", 49), (400, "order#3", 20)]

# 1) stream-table join: look up the table when the STREAM record arrives;
#    table updates alone produce no output
table, enriched = {}, []
for ts, key, value, side in sorted([(t, k, v, "S") for t, k, v in orders] +
                                   [(t, k, v, "T") for t, k, v in customer_updates]):
    if side == "T":
        table[key] = value
    else:
        enriched.append((value, table.get(key)))          # left join: None if missing
print("stream-table (left):", enriched)

# 2) stream-stream join: match orders and payments whose timestamps differ <= 300 s
WINDOW = 300
order_by_id = {v: t for t, _, v in orders}
matched = [(oid, amt) for t, oid, amt in payments
           if oid in order_by_id and abs(t - order_by_id[oid]) <= WINDOW]
print("stream-stream (inner, 5 min):", matched)

# 3) foreign-key join: orders table (order -> customer) joined to customers table
orders_table = {"order#1": "c1", "order#2": "c2", "order#3": "c1"}
customers = {"c1": "platinum", "c2": "silver"}
fk = {o: (c, customers.get(c)) for o, c in orders_table.items()}
print("FK join:", fk)
customers["c1"] = "bronze"                                # one right-side update...
updated = [o for o, c in orders_table.items() if c == "c1"]
print("...re-emits results for", updated)

# 4) co-partitioning: same key must land in the same partition number on both topics
def partition(key, n):
    return sum(key.encode()) % n                          # stand-in for murmur2
keys = [f"c{i}" for i in range(1, 1001)]
same = sum(partition(k, 6) == partition(k, 6) for k in keys)
mismatch = sum(partition(k, 6) != partition(k, 8) for k in keys)
print(f"orders(6) vs customers(6): {same}/1000 keys aligned")
print(f"orders(6) vs customers(8): {mismatch}/1000 keys in different partition numbers")
# Java:
#   KStream<String, Enriched> e = orders.leftJoin(customers, (o, tier) -> new Enriched(o, tier));
#   KStream<String, Paid> p = orders.join(payments, Paid::new,
#       JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30)));
#   KTable<String, View> fk = ordersTable.join(customersTable, Order::customerId, View::new);` },
  quiz: [
    ['In a stream–table join, which side triggers output?', ['The table', 'The stream', 'Both', 'Neither'], 1, 'Table updates silent.'],
    ['What must be true for a co-partitioned join?', ['Same topic', 'Same key, same partition count and same partitioner', 'Same retention', 'Same schema'], 1, 'Same partition numbers.'],
    ['Which join needs a window?', ['Stream–table', 'Table–table', 'Stream–stream', 'Stream–GlobalKTable'], 2, 'Bounded buffering.'],
  ],
},

'ksqldb-alternatives': {
  min: 26, ref: 'ksqlDB docs (streams, tables, push and pull queries) · Apache Flink docs (checkpoints, Kafka connector, Flink SQL, PyFlink) · Quix Streams, Bytewax and faust-streaming docs · DEDS ch.14–15 · DDIA ch.11',
  learn: ['Write ksqlDB streams, tables and persistent queries', 'Distinguish push and pull queries', 'Explain Flink’s model: checkpoints, watermarks, two-phase-commit Kafka sink', 'Know the Python options and what you must build yourself', 'Choose a stream-processing technology for a team and workload'],
  met: ['Engine', 'Language', 'State'],
  nodes: {
    k: { k: 'chips', x: 130, y: 220, w: 200, l: 'Kafka topics', c: ['pageviews', 'users'], mono: true },
    ks: { x: 480, y: 90, l: 'ksqlDB server', i: 'search', sub: 'SQL → Kafka Streams', w: 220 },
    fl: { x: 480, y: 220, l: 'Flink cluster', i: 'layers', sub: 'JobManager + TaskManagers', w: 240 },
    py: { x: 480, y: 350, l: 'Python app', i: 'code', sub: 'Quix Streams / Bytewax / DIY', w: 240 },
    out: { k: 'chips', x: 840, y: 220, w: 240, l: 'outputs', c: ['pageviews_per_region'], mono: true },
    note: { k: 'text', x: 500, y: 460, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Options', h: 'Beyond the Java DSL',
      p: ['Kafka Streams needs Java. Teams that prefer **SQL** or **Python**, or need inputs beyond Kafka, have other options: **ksqlDB** (SQL compiled to Kafka Streams), **Apache Flink** (a distributed processing engine with SQL, Java and Python APIs), and Python libraries such as **Quix Streams**, **Bytewax** and **faust-streaming**, or plain clients with your own state.', 'All of them face the same problems you saw in this module: state, time, joins, fault tolerance and exactly-once.'],
      c: ['key', 'The concepts transfer; the operational model changes.'],
      show: ['k', 'ks', 'fl', 'py', 'out', 'note'], f: [['k', 'ks', 'acc2', ''], ['k', 'fl', 'acc2', ''], ['k', 'py', 'acc2', '']], o: { note: { t: 'Same question, three engines: page views per region per minute' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'ksqlDB', h: 'ksqlDB: streams and tables in SQL',
      p: ['`CREATE STREAM pageviews (user_id VARCHAR KEY, page VARCHAR) WITH (KAFKA_TOPIC=\'pageviews\', VALUE_FORMAT=\'AVRO\');` declares a stream over a topic; `CREATE TABLE users (…) WITH (…)` a table. `CREATE TABLE views_per_region AS SELECT region, COUNT(*) FROM pageviews p JOIN users u ON p.user_id = u.id WINDOW TUMBLING (SIZE 1 MINUTE) GROUP BY region EMIT CHANGES;` starts a **persistent query**: a Kafka Streams topology running inside the ksqlDB servers, writing to a new topic.', 'Joins, windows, repartitioning and state stores are the same Streams machinery, generated from SQL.'],
      c: ['key', 'ksqlDB persistent query = a Kafka Streams app generated from SQL.'],
      f: [['ks', 'out', 'good', 'CTAS → topic']], o: { ks: { s: 'good', sub: 'persistent query CTAS_VIEWS_PER_REGION' } }, m: ['ksqlDB', 'SQL', 'Streams stores'] },
    { tag: 'CONCEPT', n: 'Push & pull', h: 'Push and pull queries',
      p: ['A **push query** (`SELECT … EMIT CHANGES`) subscribes to a stream of results that keeps updating, like a live feed for dashboards. A **pull query** (`SELECT * FROM views_per_region WHERE region=\'EU\';`) looks up the **current** value of a materialised table, like a database point query, using interactive queries under the hood.', 'ksqlDB runs as its own server cluster; each persistent query consumes resources, and queries are isolated only as well as the cluster is sized. Confluent now steers new SQL stream processing towards Flink, so check its roadmap before standardising on ksqlDB.'],
      c: ['tip', 'Push = subscribe to changes; pull = read current state.'],
      o: { note: { t: 'SELECT * FROM views_per_region WHERE region=\'EU\';  -- pull query' } } },
    { tag: 'CONCEPT', n: 'Flink model', h: 'Apache Flink: a processing engine',
      p: ['Flink runs jobs on a **cluster**: a JobManager schedules operators onto TaskManagers. Sources are not only Kafka (files, databases, CDC, Kinesis…). State lives in operators (RocksDB or heap) and is made durable by **checkpoints**: asynchronous snapshots coordinated by barriers flowing through the dataflow (Chandy–Lamport style), stored in object storage.', 'Event time uses **watermarks**: explicit assertions that no earlier events are expected, generated by sources, instead of Kafka Streams’ per-task stream time and grace.'],
      c: ['key', 'Flink: cluster + checkpoints + watermarks; Streams: library + changelogs + stream time.'],
      f: [['fl', 'out', 'acc2', 'KafkaSink']], o: { fl: { sub: 'checkpoint every 30 s → S3' }, note: { t: 'WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))' } }, m: ['Flink', 'Java/SQL/Python', 'checkpoints'] },
    { tag: 'CONCEPT', n: 'Flink EOS', h: 'Exactly-once in Flink with Kafka',
      p: ['Flink’s Kafka source stores partition offsets **in checkpoints**, not in consumer groups (it may commit them to Kafka only for monitoring). The `KafkaSink` with `DeliveryGuarantee.EXACTLY_ONCE` writes in Kafka transactions that are **committed when the checkpoint completes**: a two-phase commit between Flink’s checkpoint and Kafka.', 'Consequences: downstream read_committed latency ≥ checkpoint interval, and `transaction.timeout.ms` must exceed the longest checkpoint plus recovery time, or transactions abort and data is lost.'],
      c: ['warn', 'Flink EOS latency = checkpoint interval; set transaction timeouts above it.'],
      o: { note: { t: 'KafkaSink.builder().setDeliveryGuarantee(EXACTLY_ONCE).setTransactionalIdPrefix("views")' } } },
    { tag: 'CONCEPT', n: 'Python', h: 'Python options',
      p: ['**Quix Streams**: pure-Python library on confluent-kafka with Streams-like concepts (stateful operations in RocksDB, changelog topics, windows, exactly-once). **Bytewax**: Python dataflows with a Rust engine, recovery via snapshots. **faust-streaming**: community fork of Faust (asyncio agents, tables backed by changelogs). **PyFlink** and **PySpark Structured Streaming** bring Python to the big engines (Spark uses micro-batches).', 'Or build it yourself with confluent-kafka, as the code shows: state, changelogs, restore on assignment, transactions and rewind are all your responsibility.'],
      c: ['tip', 'Prefer a library that gives changelog-backed state and EOS over hand-rolled code.'],
      f: [['py', 'out', 'acc2', '']], o: { py: { sub: 'state + changelog + transactions' } }, m: ['Python', 'Python', 'library-dependent'] },
    { tag: 'CASE', n: 'DIY cost', h: 'Case: what DIY stateful processing costs',
      p: ['The code below counts clicks per user with plain confluent-kafka. It must: keep per-partition state, write every update to a compacted **changelog** with the same partitioning, **restore** state from it on assignment, commit outputs, changelog and offsets in **one transaction**, and on abort **restore state and rewind**, because memory holds updates that were rolled back.', 'Kafka Streams, Quix Streams or Flink do this for you, plus windows, joins, standbys and rebalancing. DIY is justified only for very simple state.'],
      c: ['warn', 'Hand-rolled state handling is where exactly-once bugs live.'],
      o: { note: { t: 'DIY checklist: changelog, restore, txn(outputs + changelog + offsets), abort ⇒ restore + seek' } } },
    { tag: 'TRADE-OFF', n: 'Choosing', h: 'Trade-off: choosing an engine',
      table: [['Need', 'Good fit'], ['JVM microservice, Kafka in/out', 'Kafka Streams'], ['SQL for analysts, Kafka only', 'ksqlDB or Flink SQL'], ['Many sources/sinks, huge state, SQL', 'Flink'], ['Python team, Kafka in/out, moderate state', 'Quix Streams / Bytewax'], ['Batch + streaming in one, Python/Scala', 'Spark Structured Streaming'], ['Trivial stateless transform', 'Plain consumer/producer']],
      p: ['Also weigh operations: Streams and Python libraries deploy as ordinary services; Flink, Spark and ksqlDB need clusters (or a managed service).'],
      c: ['tip', 'Match the tool to the team’s language and the job’s inputs, state and latency.'],
      o: { note: { t: 'Decision inputs: language · sources/sinks · state size · latency · ops capacity' } } },
    { tag: 'THEORY', n: 'Common ground', h: 'Theory: the shared foundations',
      p: ['Every engine implements the same ideas from this module: partitioned parallelism keyed for state locality, durable state (changelogs or snapshots), event-time progress (stream time or watermarks) with lateness bounds, stream–table duality, and atomic commit of outputs with input progress for exactly-once.', 'Akidau’s “what, where, when, how” framing (what is computed, where in event time, when results are emitted, how refinements relate) applies to all of them.'],
      c: ['key', 'Learn the concepts once; map them onto each engine’s vocabulary.'],
      o: { note: { t: 'stream time ↔ watermark · changelog ↔ checkpoint · grace ↔ allowed lateness' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: ksqlDB, Flink and Python',
      table: [['Engine', 'Model', 'Exactly-once via'], ['Kafka Streams', 'Library, tasks', 'Kafka transactions'], ['ksqlDB', 'SQL → Streams', 'Kafka transactions'], ['Flink', 'Cluster, checkpoints', '2PC Kafka sink'], ['Quix Streams', 'Python library', 'Kafka transactions'], ['DIY clients', 'Your code', 'Your code']],
      c: ['key', 'Choose by team language, I/O, state and operations, not by fashion.'],
      o: { note: { t: 'Next module: security.' } } },
  ],
  code: { title: 'PYTHON · DIY STATEFUL COUNTING WITH CHANGELOG, RESTORE AND TRANSACTIONS (confluent-kafka)', src: `
import json
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

BOOT, APP = "localhost:9092", "click-counter"
CHANGELOG = f"{APP}-counts-changelog"      # compacted, same partition count as "clicks"
state = {}                                 # input partition -> {user: count}

def restore(partition):
    """Rebuild one partition's state from its changelog: what Streams does for you."""
    reader = Consumer({"bootstrap.servers": BOOT, "group.id": f"{APP}-restore",
                       "enable.auto.commit": False, "isolation.level": "read_committed",
                       "enable.partition.eof": True})
    reader.assign([TopicPartition(CHANGELOG, partition, 0)])
    counts = {}
    while True:
        msg = reader.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                break
            raise KafkaException(msg.error())
        counts[msg.key().decode()] = int(msg.value())
    reader.close()
    return counts

consumer = Consumer({"bootstrap.servers": BOOT, "group.id": APP, "enable.auto.commit": False,
                     "isolation.level": "read_committed"})
producer = Producer({"bootstrap.servers": BOOT, "transactional.id": f"{APP}-pod-0"})
producer.init_transactions()

def on_assign(c, partitions):
    for tp in partitions:
        state[tp.partition] = restore(tp.partition)

def on_revoke(c, partitions):
    for tp in partitions:
        state.pop(tp.partition, None)

def rewind_and_restore():
    for tp in consumer.committed(consumer.assignment(), timeout=10):
        state[tp.partition] = restore(tp.partition)     # memory may hold aborted updates
        if tp.offset >= 0:
            consumer.seek(tp)

consumer.subscribe(["clicks"], on_assign=on_assign, on_revoke=on_revoke)
while True:
    msgs = consumer.consume(num_messages=500, timeout=1.0)
    if not msgs:
        continue
    producer.begin_transaction()
    try:
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            user, counts = m.key().decode(), state[m.partition()]
            counts[user] = counts.get(user, 0) + 1
            producer.produce(CHANGELOG, key=user, value=str(counts[user]), partition=m.partition())
            producer.produce("click-counts", key=user,
                             value=json.dumps({"user": user, "count": counts[user]}))
        producer.send_offsets_to_transaction(consumer.position(consumer.assignment()),
                                             consumer.consumer_group_metadata())
        producer.commit_transaction()
    except KafkaException as e:
        if e.args[0].fatal():
            raise
        producer.abort_transaction()
        rewind_and_restore()
# The same job in ksqlDB:
#   CREATE TABLE click_counts AS SELECT user_id, COUNT(*) AS clicks FROM clicks GROUP BY user_id EMIT CHANGES;` },
  quiz: [
    ['What is a ksqlDB persistent query?', ['A one-off SELECT', 'A continuously running Kafka Streams topology generated from SQL', 'A database view', 'A connector'], 1, 'CSAS/CTAS.'],
    ['How does Flink make its Kafka sink exactly-once?', ['Idempotent producer only', 'Kafka transactions committed when a checkpoint completes (two-phase commit)', 'Consumer groups', 'It cannot'], 1, 'Checkpoint-aligned.'],
    ['Which is a pure-Python stream-processing library with changelog-backed state?', ['PySpark', 'Quix Streams', 'kafka-python', 'Debezium'], 1, 'On confluent-kafka.'],
  ],
},
};
