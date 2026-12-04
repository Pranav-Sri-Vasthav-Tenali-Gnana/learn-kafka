// Module 12 · Operations & Performance (KDG ch.2, 10, 12–13). Original text; books cited as further reading.
export default {
'sizing': {
  min: 26, ref: 'KDG ch.2 (Hardware, How many brokers?), ch.4 (How to choose the number of partitions) · Kafka docs: Operations §6 (Hardware and OS) · DEDS ch.3 · Confluent: choosing partitions (Narkhede)',
  learn: ['Turn a workload into network, disk and storage requirements', 'Account for replication, consumer fan-out and headroom', 'Find the bottleneck resource and the broker count', 'Choose a partition count from measured per-partition throughput and growth', 'Know the costs of too many partitions'],
  met: ['Bottleneck', 'Brokers', 'Partitions'],
  nodes: {
    prod: { x: 130, y: 200, l: 'Producers', i: 'user', sub: '100 MB/s peak', w: 190 },
    cl: { x: 480, y: 200, l: 'Cluster', i: 'layers', sub: 'RF 3 · 7 days', w: 240 },
    cons: { x: 850, y: 200, l: 'Consumers', i: 'user', sub: '3 groups', w: 190 },
    calc: { k: 'text', x: 500, y: 400, w: 820, l: 'CALC', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Workload', h: 'Start from the workload, not the hardware',
      p: ['Sizing begins with numbers you can defend: **peak ingress** (MB/s, not average per day), **consumer fan-out** (how many groups read everything), **replication factor**, **retention**, and expected **growth**.', 'Our example: 100 MB/s at peak, 3 consumer groups, RF 3, 7 days retention.'],
      c: ['key', 'Size for peak hour plus failure headroom, never for the daily average.'],
      show: ['prod', 'cl', 'cons', 'calc'], f: [['prod', 'cl', 'acc2', '100 MB/s'], ['cl', 'cons', 'acc2', '3 × 100 MB/s']], o: { calc: { t: 'ingress 100 MB/s · fan-out 3 · RF 3 · retention 7 d · headroom 30%' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Network in', h: 'Network in: producers plus replication',
      p: ['Each byte produced arrives at the leader once and is then fetched by RF − 1 followers, which receive it over their network. Cluster-wide inbound traffic is therefore **ingress × RF** = 300 MB/s.', 'A 10 Gbit/s NIC moves about 1,250 MB/s; keep 30% free for recovery and rebalances.'],
      c: ['tip', 'Replication multiplies inbound traffic by RF.'],
      o: { calc: { t: 'net in = 100 × 3 = 300 MB/s  →  300 / (1250 × 0.7) = 0.34 brokers' } }, m: ['–', '0.34 (net in)', '–'] },
    { tag: 'CONCEPT', n: 'Network out', h: 'Network out: followers plus consumers',
      p: ['Leaders send each byte to RF − 1 followers and to every consumer group: **ingress × (RF − 1 + fan-out)** = 100 × (2 + 3) = 500 MB/s.', 'Fan-out is often the largest term: ten consumer groups reading a topic multiply its outbound traffic by ten. Follower fetching (KIP-392) can move consumer reads to nearby replicas but not reduce the total.'],
      c: ['warn', 'Consumer fan-out usually dominates outbound bandwidth.'],
      f: [['cl', 'cons', 'warn', '500 MB/s out']], o: { calc: { t: 'net out = 100 × (2 + 3) = 500 MB/s  →  500 / 875 = 0.57 brokers' } }, m: ['–', '0.57 (net out)', '–'] },
    { tag: 'CONCEPT', n: 'Disk', h: 'Disk throughput and the page cache',
      p: ['Every replica writes every byte: **ingress × RF** = 300 MB/s of sequential writes cluster-wide. Reads by up-to-date consumers come from the **page cache**, not disk; lagging consumers or replays read from disk and compete with writes.', 'Plan disk throughput for writes plus expected catch-up reads, and leave RAM for the page cache to hold a few minutes of recent data.'],
      c: ['tip', 'Tail reads hit memory; catch-up reads hit disk.'],
      o: { calc: { t: 'disk write = 100 × 3 = 300 MB/s  →  300 / (600 × 0.7) = 0.71 brokers' } }, m: ['–', '0.71 (disk)', '–'] },
    { tag: 'CONCEPT', n: 'Storage', h: 'Storage: retention times replication',
      p: ['Stored bytes = **ingress × retention × RF** = 100 MB/s × 604,800 s × 3 ≈ **181 TB**. Add headroom for growth, uneven partitions and segments waiting for deletion; disks above ~80–85% full are an incident waiting to happen.', 'With 24 TB usable per broker and 30% headroom, storage alone needs 10.8 → **11 brokers**.'],
      c: ['key', 'Long retention makes storage the bottleneck; tiered storage changes this maths (lesson 6).'],
      o: { cl: { s: 'warn', sub: '181 TB on disk' }, calc: { t: 'storage = 100 × 86400 × 7 × 3 / 1e6 = 181.4 TB  →  181.4 / (24 × 0.7) = 10.8 brokers' } }, m: ['storage', '10.8', '–'] },
    { tag: 'EXAMPLE', n: 'Bottleneck', h: 'The bottleneck decides the broker count',
      p: ['Take the **maximum** over resources: here storage (10.8) dwarfs network and disk throughput (<1), so the cluster needs **11 brokers**, at least 3 for RF 3, and ideally spread across 3 racks or zones.', 'Change the inputs and the bottleneck moves: 1 day retention and 20 consumer groups would make network out the limit.'],
      c: ['tip', 'Recompute when retention, fan-out or RF change.'],
      o: { cl: { s: 'good', sub: '11 brokers · 3 zones' }, calc: { t: 'brokers = max(3, ceil(max(0.34, 0.57, 0.71, 10.8))) = 11  ·  bottleneck: storage' } }, m: ['storage', '11', '–'] },
    { tag: 'CONCEPT', n: 'Partitions', h: 'Choosing a partition count',
      p: ['Partitions are the unit of parallelism. Measure what **one partition** sustains for your producer settings (p) and what **one consumer** processes (c). Then partitions ≥ max(target / p, target / c).', 'With target 100 MB/s, p = 10 MB/s and c = 5 MB/s: max(10, 20) = **20** partitions. Consumers are usually the limit because they do the real work.'],
      c: ['key', 'Partition count comes from measured per-partition throughput, not guesses.'],
      o: { calc: { t: 'partitions ≥ max(100 / 10, 100 / 5) = 20' } }, m: ['consumers', '11', '20'] },
    { tag: 'CONCEPT', n: 'Growth', h: 'Plan for growth up front',
      p: ['Adding partitions later is possible but **changes key-to-partition mapping**: per-key ordering breaks for keys that move, and co-partitioned joins need every input changed. For keyed topics, choose enough partitions for 1–2 years of growth now.', 'Multiply by the growth factor and round to a multiple of the broker count for even leadership: 20 × 2 = 40 → **44** on 11 brokers.'],
      c: ['warn', 'Never grow keyed topics casually: hash(key) % N changes with N.'],
      o: { calc: { t: 'ceil(20 × 2 / 11) × 11 = 44 partitions (4 leaders per broker)' } }, m: ['consumers', '11', '44'] },
    { tag: 'TRADE-OFF', n: 'Too many', h: 'Trade-off: the cost of too many partitions',
      table: [['More partitions give', 'More partitions cost'], ['More consumer parallelism', 'More open files and memory per broker'], ['More producer throughput', 'Smaller batches per partition (worse compression)'], ['Room for growth', 'Longer leader elections and recovery'], ['Even load', 'More metadata, slower rebalances'], ['—', 'Higher end-to-end latency at low traffic']],
      p: ['KRaft raised practical limits (hundreds of thousands of partitions per cluster), but per-broker guidance of a few thousand partitions remains a sensible ceiling.'],
      c: ['tip', 'Thousands per broker is fine; hundreds of thousands per cluster needs care.'],
      o: { calc: { t: 'Rule of thumb: ≤ ~4,000 partition replicas per broker; tiny topics → 1–6 partitions' } } },
    { tag: 'OPERATE', n: 'Validate', h: 'Validate with load tests',
      p: ['Paper sizing gives a starting point. Confirm it with `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` (or a librdkafka benchmark) on production-like hardware, record size and compression, then watch broker CPU, network, disk and request latency under peak plus failure (one broker down).', 'Repeat when workloads change; keep the sizing sheet in Git next to the topic definitions.'],
      c: ['key', 'Test with one broker down: that is the load you must survive.'],
      o: { cl: { sub: 'load test: 1 broker down' }, calc: { t: 'kafka-producer-perf-test.sh --topic perf --num-records 50000000 --record-size 1024 --throughput -1 --producer-props acks=all' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: sizing',
      table: [['Quantity', 'Formula'], ['Net in', 'ingress × RF'], ['Net out', 'ingress × (RF − 1 + fan-out)'], ['Disk write', 'ingress × RF'], ['Storage', 'ingress × retention × RF'], ['Brokers', 'max over resources ÷ (capacity × (1 − headroom))'], ['Partitions', 'max(target/p, target/c) × growth']],
      c: ['key', 'Find the bottleneck, add headroom, validate with tests.'],
      o: { calc: { t: 'Next: tuning brokers, the JVM and the OS.' } } },
  ],
  code: { title: 'PYTHON · A SIZING SHEET YOU CAN RE-RUN', src: `
import math

# ---- workload ----
ingress_mb_s = 100          # producers, average at peak hour
fanout = 3                  # consumer groups reading everything
rf = 3                      # replication factor
retention_days = 7
headroom = 0.30             # keep 30% disk and network free (failures, rebalances, growth)

# ---- one broker's usable resources ----
nic_mb_s = 1250             # 10 Gbit/s
disk_tb = 24                # usable data disk
disk_write_mb_s = 600       # sustained sequential write of the data disks

# ---- cluster-wide load ----
net_in = ingress_mb_s * rf                               # producer bytes + replication fetches arriving
net_out = ingress_mb_s * (rf - 1) + ingress_mb_s * fanout   # followers fetching + consumers
disk_write = ingress_mb_s * rf
storage_tb = ingress_mb_s * 86400 * retention_days * rf / 1e6

usable = 1 - headroom
need = {
    "network in": net_in / (nic_mb_s * usable),
    "network out": net_out / (nic_mb_s * usable),
    "disk write": disk_write / (disk_write_mb_s * usable),
    "storage": storage_tb / (disk_tb * usable),
}
print(f"net in {net_in} MB/s, net out {net_out} MB/s, disk write {disk_write} MB/s, storage {storage_tb:.1f} TB")
for k, v in need.items():
    print(f"  brokers for {k:12s}: {v:5.2f}")
brokers = max(3, math.ceil(max(need.values())))
print("brokers needed:", brokers, "(bottleneck:", max(need, key=need.get) + ")")

# ---- partitions for the main topic ----
target_mb_s = 100
per_partition_produce = 10   # measured MB/s one partition sustains for your producer config
per_partition_consume = 5    # measured MB/s one consumer instance processes
partitions = max(target_mb_s / per_partition_produce, target_mb_s / per_partition_consume)
growth = 2                   # plan for 2x without repartitioning keyed data
p = math.ceil(partitions * growth / brokers) * brokers   # a multiple of brokers spreads leaders evenly
print("partitions: min", math.ceil(partitions), "-> with growth, rounded to brokers:", p)` },
  quiz: [
    ['Cluster-wide outbound traffic for ingress W, replication factor RF and fan-out F?', ['W × F', 'W × (RF − 1 + F)', 'W × RF', 'W'], 1, 'Followers plus consumers.'],
    ['Why is adding partitions to a keyed topic risky?', ['It deletes data', 'It changes which partition a key maps to', 'It needs downtime', 'It disables compaction'], 1, 'hash % N changes.'],
    ['With long retention, which resource most often decides broker count?', ['CPU', 'Storage', 'Network in', 'Memory'], 1, 'Retention × RF.'],
  ],
},

'broker-tuning': {
  min: 26, ref: 'KDG ch.2 (Configuring the broker, OS tuning), ch.6 · Kafka docs: Operations §6.6–6.9 (Java, Hardware & OS, filesystem) · Kafka docs: broker configs · DEDS ch.3',
  learn: ['Tune broker thread pools for the hardware', 'Explain why Kafka relies on replication and the page cache instead of fsync', 'Size the JVM heap and choose GC settings', 'Configure Linux: file descriptors, swappiness, filesystems and dirty pages', 'Lay out disks with JBOD or RAID and know the trade-offs'],
  met: ['Area', 'Setting', 'Effect'],
  nodes: {
    net: { x: 150, y: 120, l: 'Network threads', i: 'route', sub: 'num.network.threads', w: 230 },
    rq: { x: 500, y: 120, l: 'Request queue', i: 'layers', sub: 'queued.max.requests', w: 220 },
    io: { x: 850, y: 120, l: 'I/O threads', i: 'gear', sub: 'num.io.threads', w: 220 },
    jvm: { x: 150, y: 300, l: 'JVM heap', i: 'code', sub: '6 GB · G1', w: 210 },
    pc: { x: 500, y: 300, l: 'Page cache', i: 'layers', sub: 'free RAM', w: 210 },
    disk: { k: 'db', x: 850, y: 300, l: 'Data disks', sub: 'log.dirs', w: 220 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Request path', h: 'The request path inside a broker',
      p: ['A broker accepts connections on **network threads** (the processors), which read requests into a shared **request queue**. **I/O threads** (request handlers) take requests from the queue, append to logs or read data, and hand responses back to the network threads.', 'Each stage has a metric: network processor idle %, request queue size, request handler idle %. Tuning starts by finding which stage is saturated.'],
      c: ['key', 'Measure idle ratios before changing thread counts.'],
      show: ['net', 'rq', 'io', 'note'], f: [['net', 'rq', 'acc2', 'requests'], ['rq', 'io', 'acc2', 'handle']], o: { note: { t: 'NetworkProcessorAvgIdlePercent · RequestQueueSize · RequestHandlerAvgIdlePercent' } }, m: ['Threads', '–', '–'] },
    { tag: 'CONCEPT', n: 'Threads', h: 'Thread pools',
      p: ['Defaults: `num.network.threads=3`, `num.io.threads=8`, `num.replica.fetchers=1`, `num.recovery.threads.per.data.dir=1`. On larger hosts raise I/O threads toward the core count, network threads to about cores/4 for many connections, and replica fetchers to 2–4 when followers lag with many partitions.', 'Raise recovery threads to speed up restarts after an unclean shutdown.'],
      c: ['tip', 'Change one pool at a time and watch its idle ratio.'],
      o: { io: { s: 'good', sub: 'num.io.threads=16' }, net: { sub: 'num.network.threads=6' } }, m: ['Threads', 'io 16 · net 6 · fetchers 4', 'idle > 30%'] },
    { tag: 'CONCEPT', n: 'No fsync', h: 'Durability without fsync',
      p: ['Kafka writes to the page cache and lets the OS flush to disk in the background. Durability comes from **replication** (acks=all and min.insync.replicas), not from fsync on every write. The defaults leave `log.flush.interval.messages` and `log.flush.interval.ms` effectively unlimited.', 'Forcing a flush per message or per few milliseconds turns sequential writes into synchronous I/O and can cut throughput by orders of magnitude.'],
      c: ['warn', 'Do not set log.flush.* to force fsync; use replication for durability.'],
      add: ['pc', 'disk'], f: [['io', 'pc', 'good', 'append'], ['pc', 'disk', 'acc2', 'background flush']], o: { note: { t: 'Durable = written to min.insync.replicas brokers’ page caches; a full-cluster power loss is the residual risk' } }, m: ['Flush', 'defaults (no forced flush)', 'sequential I/O'] },
    { tag: 'CONCEPT', n: 'Heap', h: 'A small heap and a big page cache',
      p: ['Brokers keep little data on the heap; message data lives in the page cache. A heap of **about 6 GB** (`KAFKA_HEAP_OPTS=-Xms6g -Xmx6g`) suits most brokers, leaving the rest of RAM to the OS cache. A 32 GB heap on a 64 GB box halves the cache and causes longer GC pauses.', 'Use **G1** (the default) with `MaxGCPauseMillis=20`, `InitiatingHeapOccupancyPercent=35`; on newer JDKs ZGC is an option for very large heaps.'],
      c: ['key', 'Heap small and fixed; RAM goes to the page cache.'],
      add: ['jvm'], o: { jvm: { s: 'good', sub: '-Xms6g -Xmx6g · G1' }, pc: { s: 'good', sub: '~54 GB of 64 GB' } }, m: ['JVM', '6 GB heap, G1', 'more page cache'] },
    { tag: 'CONCEPT', n: 'Linux', h: 'Linux settings that matter',
      p: ['**File descriptors**: every segment has .log, .index and .timeindex files, plus one per connection. Set `nofile` to 100,000 or more. **vm.max_map_count** must cover memory-mapped indexes (two per segment) on brokers with many partitions.', '**vm.swappiness=1**: never swap the broker. Tune `vm.dirty_background_ratio` (~5) and `vm.dirty_ratio` (~60–80) so the kernel flushes steadily rather than in large stalls.'],
      c: ['warn', 'Too many open files is a classic broker crash on large clusters.'],
      o: { note: { t: 'ulimit -n 100000+ · vm.max_map_count=262144+ · vm.swappiness=1 · vm.dirty_background_ratio=5' } }, m: ['OS', 'nofile, swappiness, dirty ratios', 'no stalls'] },
    { tag: 'CONCEPT', n: 'Filesystem', h: 'Filesystems and mount options',
      p: ['**XFS** is the usual recommendation (good performance with little tuning); ext4 works with care. Mount with **noatime** so reads do not trigger metadata writes.', 'Keep data disks separate from the OS disk and logs, so broker application logs or OS activity do not compete with log I/O.'],
      c: ['tip', 'XFS + noatime on dedicated data disks.'],
      o: { disk: { sub: 'xfs, noatime, dedicated' } }, m: ['Disk', 'xfs + noatime', 'less metadata I/O'] },
    { tag: 'TRADE-OFF', n: 'JBOD/RAID', h: 'Trade-off: JBOD or RAID?',
      table: [['Layout', 'Pros', 'Cons'], ['JBOD (several log.dirs)', 'Full capacity, independent disks, KIP-112 survives a single disk failure', 'Balancing across dirs is manual (kafka-reassign-partitions can move between dirs)'], ['RAID 10', 'Disk failure invisible to Kafka, balanced', 'Half the capacity, rebuild load'], ['RAID 5/6', 'Capacity', 'Poor write performance, slow rebuilds: avoid'], ['Cloud volumes', 'Elastic, snapshots', 'Throughput/IOPS caps per volume']],
      p: ['Since KIP-858 (3.7) JBOD also works in KRaft mode.'],
      c: ['tip', 'JBOD with RF 3 is common; Kafka’s own replication covers disk loss.'],
      o: { disk: { sub: 'log.dirs=/data1,/data2,/data3' } } },
    { tag: 'CONCEPT', n: 'Socket', h: 'Network and socket buffers',
      p: ['For high-latency links (cross-region replication, distant clients) raise `socket.send.buffer.bytes` and `socket.receive.buffer.bytes` (or set −1 to use OS defaults) and the kernel limits `net.core.wmem_max`/`rmem_max`, so TCP windows can fill the bandwidth-delay product.', '`replica.fetch.max.bytes` and `message.max.bytes` must be consistent with the largest records you allow.'],
      c: ['tip', 'Bandwidth × RTT = bytes in flight a socket must buffer.'],
      f: [['net', 'rq', 'acc2', '1 Gbit/s × 80 ms = 10 MB window']], o: { note: { t: 'socket.receive.buffer.bytes=-1 · net.core.rmem_max=16777216 · net.ipv4.tcp_rmem=4096 87380 16777216' } } },
    { tag: 'EXAMPLE', n: 'Review', h: 'Reviewing a broker configuration',
      p: ['The script below reviews one broker: forced flush every message, a 32 GB heap, ulimit 4096 with ~275,000 files needed, swappiness 60 and too few I/O threads. Each finding maps to a symptom you would otherwise meet in an incident: slow produce, long GC pauses, “Too many open files”, latency spikes.', 'Automate such checks in CI for broker images and configuration.'],
      c: ['key', 'Most broker tuning is removing mistakes, not finding magic numbers.'],
      o: { jvm: { s: 'bad', sub: '32 GB heap' }, disk: { s: 'bad', sub: 'nofile 4096' }, note: { t: '3 HIGH · 3 MED · 2 LOW findings' } }, m: ['Review', '8 findings', 'fix HIGH first'] },
    { tag: 'OPERATE', n: 'Process', h: 'Tuning as a process',
      p: ['Change one setting at a time, in a staging cluster with realistic load, then roll it to production broker by broker. Record each change with the metric that justified it.', 'Revisit after upgrades: defaults change (for example 3.0 made idempotent producers default, and newer versions tune thread pools and segment settings).'],
      c: ['tip', 'Keep broker configs in Git and diff them across the fleet.'],
      o: { note: { t: 'baseline → change one knob → measure under peak → roll out → document' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: broker, JVM and OS tuning',
      table: [['Area', 'Guidance'], ['Threads', 'Raise from idle ratios'], ['Flush', 'Leave defaults; durability via replication'], ['Heap', '~6 GB, G1'], ['Page cache', 'Most of RAM'], ['Linux', 'nofile 100k+, max_map_count, swappiness 1'], ['Disks', 'XFS, noatime, JBOD or RAID 10']],
      c: ['key', 'Small heap, big cache, no forced fsync, enough file handles.'],
      o: { note: { t: 'Next: the metrics that matter.' } } },
  ],
  code: { title: 'PYTHON · REVIEW A BROKER CONFIG AND HOST', src: `
import math

broker = {                       # server.properties of one broker under review
    "num.network.threads": 3, "num.io.threads": 8, "num.replica.fetchers": 1,
    "log.flush.interval.messages": 1, "socket.send.buffer.bytes": 102400,
    "log.segment.bytes": 1073741824, "log.retention.hours": 168,
}
host = {"cores": 16, "ram_gb": 64, "heap_gb": 32, "swappiness": 60, "nofile": 4096,
        "fs": "ext4", "noatime": False, "gc": "G1"}
load = {"partition_replicas": 3000, "ingress_mb_s_per_partition": 0.05, "connections": 5000}

findings = []
def flag(level, msg):
    findings.append((level, msg))

if "log.flush.interval.messages" in broker:
    flag("HIGH", "explicit fsync per message: remove log.flush.*, rely on replication + page cache")
if broker["num.io.threads"] < host["cores"]:
    flag("MED", f"num.io.threads={broker['num.io.threads']} below cores ({host['cores']}): raise to about {host['cores']}")
if broker["num.network.threads"] < host["cores"] // 4:
    flag("LOW", "num.network.threads low for many connections: consider cores / 4")
if broker["num.replica.fetchers"] < 2 and load["partition_replicas"] > 1000:
    flag("MED", "num.replica.fetchers=1 with many partitions: 2-4 speeds up replication")
if host["heap_gb"] > 8:
    flag("HIGH", f"heap {host['heap_gb']} GB steals page cache: 6 GB heap is usually plenty")
if host["swappiness"] > 1:
    flag("MED", "vm.swappiness should be 1: swapping the broker stalls requests")
if not host["noatime"]:
    flag("LOW", "mount data disks with noatime (xfs preferred)")

# file descriptors: each segment has .log, .index and .timeindex files
segment_mb = broker["log.segment.bytes"] / 2**20
retained_mb = load["ingress_mb_s_per_partition"] * 3600 * broker["log.retention.hours"]
segments = max(1, math.ceil(retained_mb / segment_mb))
fds = load["partition_replicas"] * segments * 3 + load["connections"]
if host["nofile"] < fds * 1.5:
    flag("HIGH", f"ulimit -n {host['nofile']} too low: need about {fds}, set nofile with room to spare")

page_cache_gb = host["ram_gb"] - host["heap_gb"] - 4
print(f"segments per partition ~{segments}, file descriptors ~{fds}, page cache ~{page_cache_gb} GB")
for level, msg in sorted(findings, key=lambda f: ["HIGH", "MED", "LOW"].index(f[0])):
    print(f"[{level:4s}] {msg}")` },
  quiz: [
    ['Where does Kafka get durability from in normal operation?', ['fsync on every write', 'Replication to in-sync replicas', 'RAID 5', 'Large heaps'], 1, 'acks=all + min ISR.'],
    ['Typical recommended broker heap?', ['About 6 GB', 'Half of RAM', '32 GB', '512 MB'], 0, 'Leave RAM for the page cache.'],
    ['Which setting prevents the broker being swapped out?', ['vm.max_map_count', 'vm.swappiness=1', 'noatime', 'nofile'], 1, 'Avoid swap.'],
  ],
},

'monitoring': {
  min: 26, ref: 'KDG ch.13 (Monitoring Kafka) · Kafka docs: Operations §6.7 (Monitoring) · KIP-714 (client metrics and observability) · Google SRE book ch.6 (golden signals) · Burrow / kafka-lag-exporter docs',
  learn: ['Collect broker, controller, client and host metrics', 'Know the cluster health metrics that should page someone', 'Read request latency breakdowns', 'Monitor consumer lag in time, not just offsets', 'Design alerts that are actionable rather than noisy'],
  met: ['Signal', 'Value', 'Action'],
  nodes: {
    bk: { x: 140, y: 140, l: 'Brokers', i: 'server', sub: 'JMX metrics', w: 190 },
    cli: { x: 140, y: 320, l: 'Clients', i: 'user', sub: 'client metrics', w: 190 },
    exp: { x: 450, y: 230, l: 'Exporter', i: 'route', sub: 'JMX → Prometheus', w: 210 },
    tsdb: { k: 'db', x: 740, y: 140, l: 'Metrics store', sub: 'Prometheus', w: 200 },
    al: { x: 740, y: 320, l: 'Alerting', i: 'flag', sub: 'page / ticket', w: 200 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Pipeline', h: 'Getting metrics out of Kafka',
      p: ['Brokers and Java clients expose metrics through **JMX** MBeans such as `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions`. A **JMX exporter** agent converts them for Prometheus (or Datadog, Grafana Agent, OpenTelemetry). librdkafka clients emit a **statistics JSON** every `statistics.interval.ms`.', 'Add host metrics (CPU, disk, network, file descriptors) and logs. Since KIP-714 (3.7) brokers can also collect client metrics via OpenTelemetry push.'],
      c: ['key', 'Broker JMX + client stats + host metrics: you need all three.'],
      show: ['bk', 'cli', 'exp', 'tsdb', 'note'], f: [['bk', 'exp', 'acc2', 'JMX'], ['cli', 'exp', 'acc2', 'stats'], ['exp', 'tsdb', 'acc2', 'scrape']], o: { note: { t: 'KAFKA_OPTS=-javaagent:jmx_prometheus_javaagent.jar=7071:kafka-broker.yml' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Controller', h: 'Cluster health: controller and partitions',
      p: ['**ActiveControllerCount** summed across controllers must be exactly **1**. **OfflinePartitionsCount** > 0 means partitions have no leader: producers and consumers for them are down. These page immediately.', 'In KRaft also watch the metadata log: `LastAppliedRecordOffset` lag between controllers and brokers, and `MetadataErrorCount`.'],
      c: ['warn', 'Offline partitions = unavailability. Page now.'],
      add: ['al'], f: [['tsdb', 'al', 'acc2', 'rules']], o: { al: { sub: 'sum(ActiveControllerCount) = 1 ✓' } }, m: ['controller count', '1', 'OK'] },
    { tag: 'CONCEPT', n: 'Replication', h: 'Replication health: URP and min ISR',
      p: ['**UnderReplicatedPartitions** (URP) counts partitions whose ISR is smaller than the replica set. Brief URP during restarts is normal; persistent URP on one broker points at that broker (slow disk, network, GC). **UnderMinIsrPartitionCount** > 0 is worse: acks=all producers to those partitions are failing.', 'Also watch `IsrShrinksPerSec`/`IsrExpandsPerSec`: frequent flapping means followers struggle to keep up.'],
      c: ['key', 'URP is the single most useful broker health metric.'],
      o: { bk: { s: 'warn', sub: 'b3: URP 41, under-min-ISR 3' }, al: { s: 'bad', sub: 'PAGE: under min ISR on b3' } }, m: ['URP', '41 on b3', 'investigate b3'] },
    { tag: 'CONCEPT', n: 'Latency', h: 'Request latency and its breakdown',
      p: ['`kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce|FetchConsumer|FetchFollower` gives percentiles of request time, split into **RequestQueueTimeMs**, **LocalTimeMs** (disk), **RemoteTimeMs** (waiting for followers with acks=all, or for data in long-poll fetches), **ResponseQueueTimeMs** and **ResponseSendTimeMs**.', 'The breakdown tells you where to look: high queue time = busy handlers; high local time = disk; high remote time = slow followers.'],
      c: ['tip', 'FetchConsumer TotalTime includes fetch.max.wait.ms: long-poll waiting is not slowness.'],
      o: { note: { t: 'b3 Produce p99 240 ms = queue 150 + local 70 + remote 15 + response 5' } }, m: ['Produce p99', '240 ms on b3', 'queue + disk'] },
    { tag: 'CONCEPT', n: 'Saturation', h: 'Saturation: threads, network, disk',
      p: ['**RequestHandlerAvgIdlePercent** and **NetworkProcessorAvgIdlePercent** below ~20–30% mean the broker is near its limit. Add **BytesInPerSec/BytesOutPerSec** against NIC capacity, disk utilisation and free space, open file descriptors, and GC pause times.', 'Saturation predicts trouble before latency or URP rise.'],
      c: ['tip', 'Alert on saturation trends to act before users notice.'],
      o: { bk: { sub: 'b3 handlers 12% idle · b4 disk 86%' } }, m: ['Handler idle', '12% on b3', 'scale / rebalance'] },
    { tag: 'CONCEPT', n: 'Consumer lag', h: 'Consumer lag: offsets and time',
      p: ['Lag = log-end offset − committed offset per partition. Offsets alone mislead: 100,000 messages behind is seconds on a busy topic and days on a quiet one. Convert lag to **time** (age of the oldest unconsumed record, or lag ÷ consumption rate) and alert on the SLA, for example “more than 15 minutes behind”.', 'Tools: Burrow (lag evaluation with status), kafka-lag-exporter, client metric `records-lag-max`, or `kafka-consumer-groups.sh --describe`.'],
      c: ['key', 'Alert on time lag against an SLA, not on raw offsets.'],
      add: ['cli'], o: { cli: { s: 'bad', sub: 'search-indexer: 1900 s behind' } }, m: ['time lag', '1900 s', 'PAGE owner team'] },
    { tag: 'CONCEPT', n: 'Clients', h: 'Client-side metrics',
      p: ['Producers: `record-error-rate`, `record-retry-rate`, `request-latency-avg`, `batch-size-avg`, `compression-rate-avg`, `buffer-available-bytes`, `produce-throttle-time-avg`. Consumers: `records-lag-max`, `fetch-latency-avg`, `commit-latency-avg`, rebalance rate and time.', 'Client metrics catch problems brokers cannot see: retries, buffer exhaustion, slow processing between polls.'],
      c: ['tip', 'Application teams own client dashboards; platform teams own broker dashboards.'],
      o: { note: { t: 'librdkafka stats: txmsgs, tx_errs, msg_cnt, brokers[].rtt, topics[].partitions[].consumer_lag' } } },
    { tag: 'TRADE-OFF', n: 'Page vs ticket', h: 'Trade-off: page, ticket or dashboard?',
      table: [['Signal', 'Level', 'Why'], ['Offline partitions', 'Page', 'Data unavailable'], ['Active controllers ≠ 1', 'Page', 'Cluster cannot change'], ['Under min ISR', 'Page', 'acks=all writes failing'], ['Lag over SLA', 'Page owner', 'Business impact'], ['URP persistent', 'Ticket', 'Redundancy reduced'], ['Disk > 85%', 'Ticket', 'Hours to act'], ['Handler idle low', 'Ticket', 'Capacity']],
      p: ['Page only on user-visible impact or imminent risk; everything else becomes a ticket or a dashboard.'],
      c: ['warn', 'Noisy pages train people to ignore alerts.'],
      o: { al: { sub: '3 page rules · 4 ticket rules' } } },
    { tag: 'EXAMPLE', n: 'Correlate', h: 'Correlating alerts',
      p: ['In the scrape below, broker **b3** appears in four alerts: URP, under min ISR, high produce latency and busy handlers. One broker in trouble causes symptoms across many partitions; fix the broker (disk, GC, network) or move load off it, and the other alerts clear.', 'search-indexer lag is separate: an application problem for its owners.'],
      c: ['key', 'Group alerts by broker to find the root cause quickly.'],
      o: { bk: { s: 'bad', sub: 'b3 in 4 alerts' }, al: { s: 'bad', sub: '2 PAGE · 4 TICKET' }, note: { t: 'most implicated: b3 → check disk latency, GC logs, NIC errors' } }, m: ['alerts', '6', 'start with b3'] },
    { tag: 'OPERATE', n: 'Dashboards', h: 'Dashboards and runbooks',
      p: ['Build a cluster overview (controllers, offline, URP, under-min-ISR, bytes in/out, request rates), a per-broker view (latency breakdown, idle ratios, disk, GC), a per-topic view, and per-application consumer lag views.', 'Every alert links to a **runbook**: what it means, how to check, how to mitigate. Review alerts after incidents and delete those nobody acted on.'],
      c: ['tip', 'An alert without a runbook is a riddle at 3 a.m.'],
      o: { tsdb: { s: 'good', sub: 'Grafana: cluster · broker · topic · lag' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: monitoring',
      table: [['Metric', 'Meaning'], ['ActiveControllerCount', 'Exactly 1'], ['OfflinePartitionsCount', 'Unavailable partitions'], ['UnderReplicatedPartitions', 'Redundancy lost'], ['UnderMinIsrPartitionCount', 'acks=all failing'], ['TotalTimeMs breakdown', 'Where latency comes from'], ['Idle ratios', 'Saturation'], ['Time lag', 'Consumer SLA']],
      c: ['key', 'Few precise pages, rich dashboards, runbooks for each alert.'],
      o: { note: { t: 'Next: moving partitions and scaling out.' } } },
  ],
  code: { title: 'PYTHON · EVALUATE ALERT RULES ON A METRICS SCRAPE', src: `
# One scrape of cluster metrics (as a Prometheus/JMX exporter would collect them)
snapshot = {
    "ActiveControllerCount": {"ctrl-1": 1, "ctrl-2": 0, "ctrl-3": 0},
    "OfflinePartitionsCount": 0,
    "UnderReplicatedPartitions": {"b1": 0, "b2": 0, "b3": 41, "b4": 0},
    "UnderMinIsrPartitionCount": {"b1": 0, "b2": 0, "b3": 3, "b4": 0},
    "Produce_TotalTimeMs_p99": {"b1": 9, "b2": 11, "b3": 240, "b4": 10},
    "RequestHandlerAvgIdlePercent": {"b1": 0.71, "b2": 0.66, "b3": 0.12, "b4": 0.69},
    "disk_used_ratio": {"b1": 0.61, "b2": 0.63, "b3": 0.64, "b4": 0.86},
    "consumer_lag_seconds": {"billing": 4, "search-indexer": 1900, "fraud": 2},
}

RULES = [  # (severity, name, predicate over value, applies to)
    ("PAGE", "no single active controller", lambda m: sum(m["ActiveControllerCount"].values()) != 1),
    ("PAGE", "offline partitions", lambda m: m["OfflinePartitionsCount"] > 0),
    ("PAGE", "partitions under min ISR (acks=all writes failing)", lambda m: [b for b, v in m["UnderMinIsrPartitionCount"].items() if v > 0]),
    ("TICKET", "under-replicated partitions", lambda m: [b for b, v in m["UnderReplicatedPartitions"].items() if v > 0]),
    ("TICKET", "produce p99 > 100 ms", lambda m: [b for b, v in m["Produce_TotalTimeMs_p99"].items() if v > 100]),
    ("TICKET", "request handlers < 20% idle", lambda m: [b for b, v in m["RequestHandlerAvgIdlePercent"].items() if v < 0.2]),
    ("TICKET", "disk > 85% full", lambda m: [b for b, v in m["disk_used_ratio"].items() if v > 0.85]),
    ("PAGE", "consumer group > 15 min behind", lambda m: [g for g, v in m["consumer_lag_seconds"].items() if v > 900]),
]

alerts = []
for severity, name, rule in RULES:
    hit = rule(snapshot)
    if hit:
        where = ", ".join(hit) if isinstance(hit, list) else "cluster"
        alerts.append((severity, name, where))
for a in sorted(alerts):
    print(f"{a[0]:6s} {a[1]:52s} [{a[2]}]")

# Correlate: which broker shows up in most alerts? Usually the place to look first.
counts = {}
for _, _, where in alerts:
    for b in where.split(", "):
        counts[b] = counts.get(b, 0) + 1
print("most implicated:", max(counts, key=counts.get), counts)` },
  quiz: [
    ['ActiveControllerCount summed across controllers should be…', ['0', 'Exactly 1', 'Equal to brokers', 'At least 3'], 1, 'One active controller.'],
    ['Which metric means acks=all producers are failing on some partitions?', ['BytesInPerSec', 'UnderMinIsrPartitionCount', 'IsrExpandsPerSec', 'RequestQueueSize'], 1, 'Below min ISR.'],
    ['Why convert consumer lag to time?', ['It is smaller', 'Offsets mean different delays on busy and quiet topics', 'Brokers require it', 'It avoids rebalances'], 1, 'SLA in time.'],
  ],
},

'reassignment': {
  min: 26, ref: 'KDG ch.12 (Partition management, Changing a partition’s replicas) · Kafka docs: Operations §6.3 (Expanding your cluster, Decommissioning brokers, Limiting bandwidth) · KIP-455 (reassignment API) · KIP-73 (replication quotas) · Cruise Control docs',
  learn: ['Explain why new brokers start empty and how reassignment moves replicas', 'Generate, execute and verify a reassignment plan', 'Throttle replication traffic and estimate how long a move takes', 'Decommission a broker and rebalance leadership', 'Know when to use Cruise Control or self-balancing tools'],
  met: ['Replicas/broker', 'Data moved', 'Time'],
  nodes: {
    b1: { x: 130, y: 170, l: 'Broker 1', i: 'server', sub: '12 replicas', w: 170 },
    b2: { x: 370, y: 170, l: 'Broker 2', i: 'server', sub: '12 replicas', w: 170 },
    b3: { x: 610, y: 170, l: 'Broker 3', i: 'server', sub: '12 replicas', w: 170 },
    b4: { x: 860, y: 170, l: 'Broker 4', i: 'server', sub: 'new · empty', w: 170 },
    ctl: { x: 500, y: 330, l: 'Controller', i: 'gear', sub: 'reassignment', w: 220 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Empty broker', h: 'A new broker starts empty',
      p: ['Adding broker 4 to a cluster does **not** move anything to it. Existing partitions keep their replicas; only **new** topics or partitions may be placed on broker 4. The old brokers stay as loaded (and as full) as before.', 'To use the new capacity you must **reassign** replicas.'],
      c: ['warn', 'Scaling out is two steps: add the broker, then move data to it.'],
      show: ['b1', 'b2', 'b3', 'b4', 'note'], o: { b4: { s: 'warn' }, note: { t: 'orders: 12 partitions × RF 3 = 36 replicas on brokers 1–3; broker 4 holds 0' } }, m: ['12 · 12 · 12 · 0', '0 GB', '–'] },
    { tag: 'CONCEPT', n: 'How it works', h: 'How a reassignment works',
      p: ['A reassignment changes a partition’s replica list, for example [1,2,3] → [4,2,3]. The controller first **adds** the new replica: broker 4 becomes a follower and copies the whole partition from the leader. When it joins the **ISR**, the controller removes the old replica (broker 1), and if needed moves leadership.', 'Clients keep working throughout; the cost is the copy traffic.'],
      c: ['key', 'Add new replicas, wait for ISR, then drop old ones.'],
      add: ['ctl'], f: [['ctl', 'b4', 'acc2', 'AlterPartitionReassignments'], ['b1', 'b4', 'warn', 'copy 50 GB']], o: { b4: { s: 'warn', sub: 'catching up' } }, m: ['[1,2,3] → [4,2,3]', '50 GB', '–'] },
    { tag: 'CONCEPT', n: 'Plan', h: 'Generating a plan',
      p: ['`kafka-reassign-partitions.sh --generate --topics-to-move-json-file topics.json --broker-list 1,2,3,4` proposes a new assignment, but it may move far more data than needed because it does not minimise movement.', 'Better: write a plan that moves only enough replicas to balance, as the script below does: 9 moves bring each broker to 9 replicas.'],
      c: ['tip', 'Minimise movement: only move what balancing requires.'],
      o: { note: { t: 'plan: 9 replica moves → 9 · 9 · 9 · 9 replicas' } }, m: ['→ 9 · 9 · 9 · 9', '450 GB', '–'] },
    { tag: 'CONCEPT', n: 'Throttle', h: 'Throttling replication traffic',
      p: ['Unthrottled, a reassignment copies as fast as disks and network allow and starves client traffic. Pass `--throttle <bytes/s>` (KIP-73 replication quotas): it sets `leader.replication.throttled.rate` and `follower.replication.throttled.rate` and marks the moving replicas as throttled.', 'Time ≈ data / throttle: 450 GB at 100 MB/s ≈ **75 minutes**. Raise the throttle off-peak with `--execute --additional --throttle`.'],
      c: ['warn', 'Always throttle reassignments on a busy cluster.'],
      f: [['b1', 'b4', 'acc2', '≤ 100 MB/s'], ['b2', 'b4', 'acc2', ''], ['b3', 'b4', 'acc2', '']], o: { b4: { sub: 'throttled 100 MB/s' } }, m: ['moving', '450 GB', '≈75 min'] },
    { tag: 'OPERATE', n: 'Execute', h: 'Execute and verify',
      p: ['Run `--execute --reassignment-json-file plan.json --throttle 100000000`. Keep the **original assignment** it prints for rollback. Check progress with `--verify`, which also **removes the throttle** once everything completes; forgetting this leaves replication throttled forever.', 'In-flight reassignments can be cancelled (KIP-455) with `--cancel`, returning to the original replicas.'],
      c: ['tip', 'Save the rollback JSON; always finish with --verify.'],
      o: { b1: { sub: '9 replicas' }, b2: { sub: '9 replicas' }, b3: { sub: '9 replicas' }, b4: { s: 'good', sub: '9 replicas' }, note: { t: 'kafka-reassign-partitions.sh --verify → “Reassignment of partition orders-0 is completed.” · throttle removed' } }, m: ['9 · 9 · 9 · 9', '450 GB', 'done'] },
    { tag: 'CONCEPT', n: 'Leaders', h: 'Leadership balance',
      p: ['Replicas balanced does not mean load balanced: **leaders** serve all produce and most fetch traffic. Each partition has a **preferred leader**, the first replica in its list. With `auto.leader.rebalance.enable=true` (default) the controller moves leadership back to preferred leaders when imbalance exceeds `leader.imbalance.per.broker.percentage` (10%).', 'Trigger it manually with `kafka-leader-election.sh --election-type preferred --all-topic-partitions`.'],
      c: ['key', 'Balance leaders, not just replicas.'],
      f: [['ctl', 'b4', 'good', 'preferred election']], o: { b4: { sub: '9 replicas · 3 leaders' } }, m: ['leaders 3 · 3 · 3 · 3', '–', '–'] },
    { tag: 'EXAMPLE', n: 'Decommission', h: 'Decommissioning a broker',
      p: ['To remove broker 3, reassign **all** its replicas to other brokers, verify, and only then shut it down. In KRaft, also **unregister** it (`kafka-cluster.sh unregister --id 3`) so the metadata forgets it.', 'Shutting a broker down first leaves its partitions under-replicated until you act, reducing durability for no reason.'],
      c: ['warn', 'Move data off before shutting down, never after.'],
      f: [['b3', 'b1', 'acc2', 'move'], ['b3', 'b4', 'acc2', 'move']], o: { b3: { s: 'warn', sub: 'draining' } }, m: ['b3 → 0', '450 GB', '–'] },
    { tag: 'CONCEPT', n: 'Disks', h: 'Moving between disks',
      p: ['With JBOD, one data directory can fill while others are empty. Reassignment JSON accepts **log_dirs** per replica, so the same tool moves replicas between directories on one broker (KIP-113) without network copies.', 'Alter replica log dirs is also how you drain a failing disk.'],
      c: ['tip', 'Use log_dirs in the plan to balance disks inside a broker.'],
      o: { note: { t: '{"topic":"orders","partition":3,"replicas":[4,2,3],"log_dirs":["/data2","any","any"]}' } } },
    { tag: 'TRADE-OFF', n: 'Tools', h: 'Trade-off: manual tools or Cruise Control?',
      table: [['Approach', 'Strength', 'Weakness'], ['kafka-reassign-partitions', 'Built in, precise', 'Manual, no load model'], ['Cruise Control', 'Load-aware goals, self-healing, rack-aware', 'Another service to run'], ['Managed / self-balancing', 'Automatic', 'Less control, vendor-specific']],
      p: ['Cruise Control (LinkedIn) models CPU, disk, network and replica counts against goals and generates minimal-movement proposals, can add/remove brokers and fix anomalies automatically.'],
      c: ['tip', 'Beyond a handful of brokers, use a load-aware balancer.'],
      o: { ctl: { sub: 'Cruise Control proposals' } } },
    { tag: 'OPERATE', n: 'Safety', h: 'Running reassignments safely',
      p: ['Check capacity first: the receiving broker needs disk for its new replicas, and donors keep their data until the move completes. Move in batches (a few partitions at a time) to limit blast radius, watch URP, request latency and network, and avoid moves during peaks or other maintenance.', 'Expect URP for moving partitions: new replicas count as not in ISR until they catch up.'],
      c: ['key', 'Batches, throttles, capacity checks, monitoring.'],
      o: { note: { t: 'batch 1 of 3: partitions 0–3 · throttle 100 MB/s · URP and p99 watched' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: reassignment',
      table: [['Topic', 'Takeaway'], ['New broker', 'Empty until reassigned'], ['Mechanism', 'Add replica, catch up, drop old'], ['Plan', 'Minimal movement'], ['Throttle', 'Time ≈ data / rate; --verify removes it'], ['Leaders', 'Preferred leader election'], ['Decommission', 'Drain, verify, shut down, unregister']],
      c: ['key', 'Moving data is the cost of scaling Kafka; plan it.'],
      o: { note: { t: 'Next: rolling restarts and upgrades.' } } },
  ],
  code: { title: 'PYTHON · A MINIMAL-MOVEMENT PLAN FOR A NEW BROKER', src: `
import json

# current assignment: 12 partitions, RF 3, brokers 1-3 (every broker holds every partition)
current = {p: [1 + (p + i) % 3 for i in range(3)] for p in range(12)}
size_gb = {p: 50 for p in current}
new_broker, brokers = 4, [1, 2, 3, 4]

def counts(assign):
    c = {b: 0 for b in brokers}
    for reps in assign.values():
        for b in reps:
            c[b] += 1
    return c

target = sum(len(r) for r in current.values()) // len(brokers)      # 36 replicas / 4 = 9 each
proposed = {p: list(r) for p, r in current.items()}
moves = []
for p, reps in proposed.items():
    c = counts(proposed)
    if c[new_broker] >= target:
        break
    donor = max(reps[1:], key=lambda b: c[b])      # move a follower off the busiest broker
    if c[donor] > target and new_broker not in reps:
        reps[reps.index(donor)] = new_broker
        moves.append((p, donor, new_broker))

# balance preferred leaders (first replica): b4 should lead its fair share too
leaders = {b: sum(1 for r in proposed.values() if r[0] == b) for b in brokers}
fair = len(proposed) // len(brokers)                 # 12 / 4 = 3 leaders each
for p, reps in proposed.items():
    if leaders[new_broker] >= fair:
        break
    if new_broker in reps and leaders[reps[0]] > fair:
        leaders[reps[0]] -= 1
        leaders[new_broker] += 1
        reps.remove(new_broker)
        reps.insert(0, new_broker)                   # reordering only: no data moves

print("before:", counts(current))
print("after: ", counts(proposed), "preferred leaders:", leaders)
moved_gb = sum(size_gb[p] for p, _, _ in moves)
throttle_mb_s = 100                       # leader.replication.throttled.rate on donors / follower rate on b4
print(f"replica moves: {len(moves)}, data copied: {moved_gb} GB, "
      f"time at {throttle_mb_s} MB/s: {moved_gb * 1000 / throttle_mb_s / 60:.0f} min")

plan = {"version": 1, "partitions": [
    {"topic": "orders", "partition": p, "replicas": proposed[p]} for p, _, _ in moves]}
print(json.dumps(plan)[:150] + " ...")
# kafka-reassign-partitions.sh --bootstrap-server ... --reassignment-json-file plan.json --execute --throttle 100000000
# then --verify until complete: verify also removes the throttle` },
  quiz: [
    ['What happens to existing partitions when you add a broker?', ['They rebalance automatically', 'Nothing until you reassign them', 'They are deleted', 'Leaders move'], 1, 'New brokers start empty.'],
    ['Which step removes the replication throttle after a reassignment?', ['--execute', '--verify', '--generate', '--cancel'], 1, 'Always verify.'],
    ['200 GB moved at a 50 MB/s throttle takes about…', ['7 minutes', '67 minutes', '4 hours', '40 minutes'], 1, '200,000 / 50 / 60.'],
  ],
},

'upgrades': {
  min: 26, ref: 'KDG ch.12 (Rolling restarts, Upgrading) · Kafka docs: Upgrading (§1.5), KRaft operations §6.8 · KIP-35 (ApiVersions), KIP-584 (feature versioning), KIP-778 (KRaft upgrades / metadata.version), KIP-896 (remove old protocol versions in 4.0), KIP-833 (ZooKeeper removal)',
  learn: ['Perform a rolling restart without losing availability', 'Explain controlled shutdown and why health gates matter', 'Upgrade a KRaft cluster: software first, metadata.version last', 'Reason about client–broker compatibility and the 4.0 changes', 'Plan rollback points and canaries for upgrades'],
  met: ['Node', 'Software', 'metadata.version'],
  nodes: {
    c: { x: 160, y: 130, l: 'Controllers', i: 'gear', sub: '3 × 3.7.1', w: 220 },
    b: { x: 500, y: 130, l: 'Brokers', i: 'server', sub: '4 × 3.7.1', w: 220 },
    cl: { x: 840, y: 130, l: 'Clients', i: 'user', sub: 'Java 3.x · librdkafka 2.x', w: 240 },
    feat: { k: 'chips', x: 500, y: 300, w: 640, l: 'FEATURE LEVELS', c: ['metadata.version 3.7-IV4', 'kraft.version 0'] },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Why rolling', h: 'Upgrades without downtime',
      p: ['Kafka clusters are upgraded and reconfigured by **rolling restarts**: one node at a time, waiting for the cluster to be healthy before the next. With RF 3 and min.insync.replicas 2, any single broker can be down without losing availability for acks=all producers.', 'The same procedure applies to configuration changes, OS patches and JVM upgrades.'],
      c: ['key', 'One node at a time, healthy before the next.'],
      show: ['c', 'b', 'cl', 'note'], o: { note: { t: 'Rolling = stop one → change → start → wait until healthy → next' } }, m: ['–', '3.7.1', '3.7-IV4'] },
    { tag: 'CONCEPT', n: 'Controlled', h: 'Controlled shutdown',
      p: ['On SIGTERM a broker performs a **controlled shutdown** (`controlled.shutdown.enable=true`): it asks the controller to move leadership of its partitions to other in-sync replicas **before** stopping, so clients see a quick leader change instead of timeouts. It also closes logs cleanly, so the restart needs no log recovery.', 'Never kill -9 a broker during maintenance: unclean shutdowns mean slow recovery of every segment and longer unavailability.'],
      c: ['warn', 'Graceful stop: leaders move first, logs close cleanly.'],
      f: [['b', 'c', 'acc2', 'ControlledShutdown']], o: { b: { s: 'warn', sub: 'broker 1 stopping · leaders moved' } }, m: ['broker 1', '3.7.1 → stopping', '3.7-IV4'] },
    { tag: 'CONCEPT', n: 'Health gate', h: 'Health gates between nodes',
      p: ['Before stopping the next node, wait until **UnderReplicatedPartitions = 0** (the restarted broker has caught up and rejoined every ISR) and no partitions are under min ISR or offline. Restarting the next broker while another is still catching up can drop partitions below min ISR or offline.', 'Automate the gate: the restart script polls metrics, or a Kubernetes operator (Strimzi) checks that partitions stay available.'],
      c: ['key', 'Gate on URP = 0, not on a timer.'],
      o: { b: { s: 'good', sub: 'broker 1 back · URP 0' }, note: { t: 'broker 1 catch-up: 40 MB/s × 90 s = 3.6 GB behind → 22.5 s at 200 MB/s net' } }, m: ['broker 1', '3.9.0', '3.7-IV4'] },
    { tag: 'CONCEPT', n: 'Software first', h: 'KRaft upgrades: software first',
      p: ['Upgrade the **software** on every node in a rolling fashion, commonly controllers first, then brokers. The new binaries keep speaking the **old** metadata format because `metadata.version` has not changed, so mixed versions are safe and rolling back means reinstalling the old binaries.', 'Run the new software for a while and verify behaviour and performance before going further.'],
      c: ['tip', 'New binaries + old metadata.version = easy rollback.'],
      add: ['feat'], o: { c: { s: 'good', sub: '3 × 3.9.0' }, b: { s: 'good', sub: '4 × 3.9.0' } }, m: ['all nodes', '3.9.0', '3.7-IV4'] },
    { tag: 'CONCEPT', n: 'Finalize', h: 'Finalize: bump metadata.version',
      p: ['When every node runs the new version, enable the new on-disk and protocol features by raising the **feature level**: `kafka-features.sh --bootstrap-server … upgrade --metadata 3.9` (KIP-584, KIP-778). New records may then appear in the metadata log that old software cannot read.', '`kafka-features.sh describe` shows supported ranges and finalized levels. Some metadata.version downgrades are possible, but others lose information and are refused: treat finalizing as the point of no easy return.'],
      c: ['warn', 'Finalizing is the one-way step: do it last, after verification.'],
      f: [['c', 'b', 'good', 'metadata.version 3.9-IV0']], o: { feat: { s: 'good', c: ['metadata.version 3.9-IV0', 'kraft.version 0'] } }, m: ['cluster', '3.9.0', '3.9-IV0'] },
    { tag: 'CONCEPT', n: 'ZooKeeper', h: 'ZooKeeper-era upgrades and 4.0',
      p: ['ZooKeeper-based clusters used `inter.broker.protocol.version` the same way: roll the software, then bump the protocol version with a second roll. **Kafka 4.0 removed ZooKeeper** (KIP-833): a ZooKeeper cluster must first migrate to KRaft on a 3.x bridge release (3.9 is the last 3.x line) and only then upgrade to 4.x.', '4.0 also requires Java 17 for brokers (Java 11 for clients).'],
      c: ['warn', 'No direct ZooKeeper → 4.x upgrade: migrate to KRaft on 3.x first.'],
      o: { note: { t: 'ZooKeeper 3.x → KRaft migration on 3.9 → finalize → upgrade to 4.x' } } },
    { tag: 'CONCEPT', n: 'Clients', h: 'Client compatibility',
      p: ['Since KIP-35 (0.10.2) clients and brokers negotiate API versions with **ApiVersions**, so newer clients work with older brokers and vice versa within supported ranges. Upgrade brokers and clients independently.', 'But support windows end: **Kafka 4.0 removed protocol versions older than 2.1** (KIP-896), so very old clients (Java < 2.1, old librdkafka, old Sarama) break against 4.0 brokers. Check `kafka.network:type=RequestMetrics` request version metrics, or broker logs, for old clients before upgrading.'],
      c: ['tip', 'Find old clients before the broker upgrade, not after.'],
      f: [['cl', 'b', 'acc2', 'ApiVersions']], o: { cl: { sub: 'check: any client < 2.1?' } }, m: ['clients', 'negotiated', '–'] },
    { tag: 'EXAMPLE', n: 'Timeline', h: 'A full upgrade timeline',
      p: ['The simulation upgrades 3 controllers and 4 brokers. Each restart takes ~90 s and each broker then catches up for ~22.5 s, so the roll takes about **12 minutes** with healthy gates. Larger brokers with more partitions take longer: leader movement, log loading and catch-up all scale with partitions and ingress.', 'Plan maintenance windows from measured restart times, not hopes.'],
      c: ['tip', 'Measure one broker restart, multiply by the fleet, add margin.'],
      o: { note: { t: '7 restarts × 90 s + 4 × 22.5 s catch-up ≈ 12 min → finalize after a soak period' } }, m: ['7 nodes', '3.9.0', '3.9-IV0'] },
    { tag: 'TRADE-OFF', n: 'Strategies', h: 'Trade-off: in-place or blue/green?',
      table: [['Strategy', 'Pros', 'Cons'], ['Rolling in-place', 'No data moves, standard', 'Mixed versions during roll'], ['Canary cluster first', 'Catches regressions early', 'Needs representative load'], ['Blue/green cluster + mirroring', 'Instant fallback', 'Offsets differ, double cost, client cutover'], ['Managed service', 'Provider handles it', 'Less control of timing']],
      p: ['Most teams roll in place, after testing the new version in a staging cluster with production-like traffic.'],
      c: ['tip', 'Stage → canary → production, with a written rollback at each step.'] },
    { tag: 'OPERATE', n: 'Checklist', h: 'Upgrade checklist',
      p: ['Read the release notes and upgrade guide for every version you cross; check for removed configs and changed defaults. Back up configs, verify cluster health, inventory client versions, upgrade staging, then roll production with health gates.', 'After the roll, soak for days with dashboards open, then finalize metadata.version. Upgrade clients separately, newest librdkafka or Java client first on canary services.'],
      c: ['key', 'Read every release note you cross; finalize after soaking.'],
      o: { note: { t: 'notes read → staging → health OK → roll controllers → roll brokers → soak → finalize → clients' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: upgrades',
      table: [['Topic', 'Takeaway'], ['Rolling', 'One node at a time'], ['Shutdown', 'Controlled: leaders move first'], ['Gate', 'URP = 0 before the next node'], ['KRaft', 'Software first, metadata.version last'], ['4.0', 'KRaft only, clients ≥ 2.1, Java 17 brokers'], ['Clients', 'ApiVersions negotiation']],
      c: ['key', 'Safe upgrades are boring upgrades.'],
      o: { note: { t: 'Next: tiered storage.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE A ROLLING UPGRADE AND FINALIZATION', src: `
# Rolling upgrade of a KRaft cluster: software first, metadata.version last
brokers = {1: "3.7.1", 2: "3.7.1", 3: "3.7.1", 4: "3.7.1"}
controllers = {101: "3.7.1", 102: "3.7.1", 103: "3.7.1"}
TARGET, NEW_MV = "3.9.0", "3.9-IV0"
metadata_version = "3.7-IV4"
ingress_mb_s, catchup_mb_s, restart_s = 40, 200, 90    # per broker share, follower catch-up rate, stop+start time

def version_tuple(v):
    return tuple(int(x) for x in v.split("."))

def roll(nodes, kind, holds_data):
    total = 0
    for node_id in sorted(nodes):
        # 1. precondition: cluster healthy (no under-replicated partitions)
        # 2. controlled shutdown: leaders move away before the process stops
        nodes[node_id] = TARGET
        if not holds_data:                                  # controllers replay a small metadata log
            total += restart_s
            print(f"{kind} {node_id}: restarted on {TARGET}, rejoined the quorum")
            continue
        behind_mb = ingress_mb_s * restart_s               # data its replicas missed while down
        catchup_s = behind_mb / (catchup_mb_s - ingress_mb_s)   # catching up while new data still arrives
        total += restart_s + catchup_s
        print(f"{kind} {node_id}: restarted on {TARGET}, back in ISR after {catchup_s:.1f} s of catch-up")
    return total

t = roll(controllers, "controller", False)                         # controllers first, then brokers
t += roll(brokers, "broker    ", True)
print(f"rolling restart took ~{t / 60:.1f} min; metadata.version still {metadata_version}")

# 3. only when every node runs the new software is it safe to finalize the feature level
if all(version_tuple(v) >= version_tuple(TARGET) for v in {**brokers, **controllers}.values()):
    metadata_version = NEW_MV
    print("kafka-features.sh upgrade --metadata", NEW_MV, "-> metadata.version", metadata_version)
# Before finalizing, a rollback is just reinstalling the old binaries.
# After finalizing, downgrading metadata.version may not be possible (lossy for some levels).` },
  quiz: [
    ['What should a rolling restart wait for before stopping the next broker?', ['A fixed 60 s timer', 'Under-replicated partitions back to 0', 'Consumer lag 0', 'GC to finish'], 1, 'Health gate.'],
    ['In a KRaft upgrade, when do you bump metadata.version?', ['First', 'After all nodes run the new software and it is verified', 'Never', 'Before restarting controllers'], 1, 'Finalize last.'],
    ['Can a ZooKeeper-based 3.x cluster upgrade directly to 4.0?', ['Yes', 'No, it must migrate to KRaft on 3.x first', 'Only with Java 17', 'Only with RF 1'], 1, 'ZooKeeper removed.'],
  ],
},

'tiered-storage': {
  min: 26, ref: 'KIP-405 (Kafka Tiered Storage) · KIP-950 (disabling tiered storage) · KIP-1005 · Kafka docs: Tiered Storage (§6.x) and topic/broker configs remote.* · KDG ch.6 (storage) · Aiven/Uber tiered-storage plugins',
  learn: ['Explain how tiered storage splits a log into local and remote tiers', 'Configure brokers and topics for tiering', 'Describe how fetches of old data are served', 'Quantify cost and elasticity benefits', 'Know the limitations: compaction, plugins, latency of cold reads'],
  met: ['Local tier', 'Remote tier', 'Brokers needed'],
  nodes: {
    p: { x: 120, y: 160, l: 'Producers', i: 'user', sub: '100 MB/s', w: 170 },
    b: { x: 430, y: 160, l: 'Broker', i: 'server', sub: 'local log', w: 210 },
    rlm: { x: 430, y: 330, l: 'Remote log manager', i: 'gear', sub: 'copy · read · expire', w: 260 },
    obj: { k: 'db', x: 820, y: 330, l: 'Object storage', sub: 'S3 / GCS / Azure', w: 230 },
    c: { x: 820, y: 160, l: 'Consumers', i: 'user', sub: 'tail + replay', w: 200 },
    note: { k: 'text', x: 500, y: 460, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Problem', h: 'The problem: storage tied to brokers',
      p: ['Without tiering, every replica keeps the full retention on broker disks. 100 MB/s with RF 3 and 30 days retention is **~778 TB** of broker disk, which forces dozens of brokers even if CPU and network need only a few.', 'Large local logs also make operations slow: a replacement broker must copy tens of TB, and reassignments move all of it.'],
      c: ['key', 'Long retention couples compute to storage.'],
      show: ['p', 'b', 'c', 'note'], f: [['p', 'b', 'acc2', 'write'], ['b', 'c', 'acc2', 'read']], o: { b: { s: 'warn', sub: '30 days × RF 3 on disk' }, note: { t: '100 MB/s × 30 d × RF 3 = 777.6 TB → 47 brokers just for disk' } }, m: ['777.6 TB', '0', '47'] },
    { tag: 'CONCEPT', n: 'Two tiers', h: 'Two tiers: local and remote',
      p: ['**Tiered storage** (KIP-405; early access in 3.6, production-ready in 3.9) keeps a short **local** tier on broker disks and copies **closed segments** to a **remote** tier, an object store. The log is logically one: offsets continue seamlessly across tiers.', 'The active segment is always local; only rolled segments are uploaded, by the partition **leader**, once per segment, not once per replica.'],
      c: ['key', 'Local tier for recent data, remote tier for history; one log to clients.'],
      add: ['rlm', 'obj'], f: [['b', 'rlm', 'acc2', 'closed segments'], ['rlm', 'obj', 'good', 'upload once']], o: { obj: { sub: 'segments + indexes' } }, m: ['1 day × RF 3', '30 days × 1', '–'] },
    { tag: 'CONCEPT', n: 'Configure', h: 'Configuring tiering',
      p: ['Broker: `remote.log.storage.system.enable=true`, a **RemoteStorageManager** plugin (`remote.log.storage.manager.class.name`, for example an S3 plugin; Apache Kafka ships the interface, not a cloud implementation) and the **RemoteLogMetadataManager** (default: topic-based, storing metadata in `__remote_log_metadata`).', 'Topic: `remote.storage.enable=true`, `retention.ms` (total) and `local.retention.ms` / `local.retention.bytes` (how long to keep locally).'],
      c: ['tip', 'retention.ms = total life; local.retention.ms = how much stays on brokers.'],
      o: { note: { t: 'kafka-configs.sh --alter --entity-type topics --entity-name clicks --add-config remote.storage.enable=true,retention.ms=2592000000,local.retention.ms=86400000' } }, m: ['local.retention 1 d', 'retention 30 d', '–'] },
    { tag: 'CONCEPT', n: 'Copy & expire', h: 'Copying and expiring segments',
      p: ['The **remote log manager** on each leader uploads segments after they roll, with their offset, time and leader-epoch indexes, and records metadata. When a segment is in the remote tier and older than local retention, the local copy is deleted.', 'When a segment passes total `retention.ms` or `retention.bytes`, the remote copy is deleted too. Followers do not upload; they replicate the local tier as usual.'],
      c: ['tip', 'Upload after roll; delete locally after local retention; delete remotely after total retention.'],
      f: [['rlm', 'obj', 'good', 'copy segment 2,800,000,000'], ['rlm', 'b', 'warn', 'delete local > 1 d']], o: { b: { sub: 'local: last 3 segments' } } },
    { tag: 'CONCEPT', n: 'Reads', h: 'Serving reads from the remote tier',
      p: ['Consumers fetch from the broker as always. If the offset is in the local log, the broker serves it from page cache or disk. If it is older than the **local log start offset**, the broker’s **RemoteLogReader** threads fetch the segment (or a range) from object storage and return it; an optional cache keeps hot remote index files.', 'Tail readers are unaffected; replaying consumers see higher latency for the first bytes of each remote segment but high throughput after.'],
      c: ['key', 'Clients see one log; the broker hides where the bytes live.'],
      f: [['c', 'b', 'acc2', 'fetch offset 150,000,000'], ['obj', 'rlm', 'acc2', 'segment 100,000,000'], ['rlm', 'b', 'acc2', '']], o: { c: { sub: 'replaying from 150 M' } }, m: ['local from 2.8 B', 'remote below', '–'] },
    { tag: 'EXAMPLE', n: 'Cost', h: 'What tiering saves',
      p: ['Same workload with 1 day local and 30 days total: **25.9 TB** on broker disks (3 copies of 1 day) and **259 TB** in object storage (one copy, the store handles durability). Storage alone now needs 3 brokers instead of 47; network and CPU decide the count again.', 'With illustrative prices ($0.08 per GB-month block storage, $0.023 object storage) storage drops from about $62k to $8k per month.'],
      c: ['tip', 'Tiering turns retention into a cheap object-storage line item.'],
      o: { b: { s: 'good', sub: '25.9 TB local' }, obj: { s: 'good', sub: '259 TB remote' }, note: { t: '$62,208 → $8,035 per month for storage (prices illustrative); brokers by storage 47 → 3' } }, m: ['25.9 TB', '259.2 TB', '3 (by storage)'] },
    { tag: 'CONCEPT', n: 'Elasticity', h: 'Operational elasticity',
      p: ['Small local logs make brokers light: replacing a broker or reassigning partitions copies a day of data instead of a month, so recovery and scaling take minutes rather than hours. Clusters can be sized for compute and network, and retention can be extended without new hardware.', 'Infinite retention becomes practical for event-sourced topics, within the limits below.'],
      c: ['key', 'Lighter brokers: faster recovery, rebalancing and scaling.'],
      o: { note: { t: 'Replacing a broker: copy 8.6 TB (1 day × its share) instead of 259 TB-scale histories' } } },
    { tag: 'CONCEPT', n: 'Limits', h: 'Limitations and caveats',
      p: ['**Compacted topics** are not supported for tiering. A RemoteStorageManager **plugin** must be chosen and operated (Aiven, Confluent, cloud vendor plugins). Cold reads add object-store latency and request costs; heavy replays can hit object-store throttles.', 'Disabling tiering on a topic is supported since 3.9 (KIP-950) with explicit choices about remote data. Monitor remote copy lag, remote fetch latency and errors.'],
      c: ['warn', 'No compacted topics; plugin, cost and cold-read latency to manage.'],
      o: { obj: { s: 'warn', sub: 'GET costs on replays' } } },
    { tag: 'TRADE-OFF', n: 'When', h: 'Trade-off: when does tiering pay off?',
      table: [['Situation', 'Tier?'], ['Long retention (weeks+) on high volume', 'Yes'], ['Storage-bound clusters', 'Yes'], ['Frequent full replays at high speed', 'Maybe: test cold-read throughput'], ['Short retention (hours)', 'Little benefit'], ['Compacted topics', 'Not supported'], ['On-prem without object store', 'Needs S3-compatible storage']],
      p: ['Tier per topic: enable it for history-heavy topics and leave small or compacted ones local.'],
      c: ['tip', 'Tier the topics where retention dominates the bill.'] },
    { tag: 'OPERATE', n: 'Monitor', h: 'Operating tiered storage',
      p: ['Watch the remote log manager metrics: `RemoteCopyBytesPerSec`, `RemoteCopyLagBytes` / `RemoteCopyLagSegments` (local data not yet uploaded), `RemoteFetchBytesPerSec`, `RemoteFetchErrorsPerSec`, remote fetch latency and thread pool utilisation.', 'If uploads fall behind, local disks fill even though local retention is short, because segments are only deleted locally after they are safely remote.'],
      c: ['warn', 'Upload lag means local disk growth: alert on RemoteCopyLagBytes.'],
      o: { rlm: { sub: 'copy lag 0 segments ✓' }, note: { t: 'Alerts: RemoteCopyLagBytes rising · RemoteFetchErrorsPerSec > 0 · local disk > 70%' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: tiered storage',
      table: [['Topic', 'Takeaway'], ['Model', 'Local tier + remote object store, one log'], ['Upload', 'Closed segments, by the leader, once'], ['Configs', 'remote.storage.enable, local.retention.ms'], ['Reads', 'RemoteLogReader serves old offsets'], ['Benefit', 'Cheaper retention, lighter brokers'], ['Limits', 'No compaction; plugin; cold-read latency']],
      c: ['key', 'Decouple retention from brokers.'],
      o: { note: { t: 'Module complete. Next module: multi-cluster and disaster recovery.' } } },
  ],
  code: { title: 'PYTHON · STORAGE MATHS WITH AND WITHOUT TIERING, AND WHERE A FETCH GOES', src: `
import math

ingress_mb_s, rf, retention_days, local_days = 100, 3, 30, 1
disk_tb_per_broker, headroom = 24, 0.30
EBS_PER_GB_MONTH, OBJECT_PER_GB_MONTH = 0.08, 0.023      # illustrative list prices, USD

def tb(days, copies):
    return ingress_mb_s * 86400 * days * copies / 1e6

# without tiering: every replica keeps all 30 days on broker disks
local_only = tb(retention_days, rf)
# with tiering: replicas keep 1 day locally; closed segments are uploaded once to object storage
tiered_local = tb(local_days, rf)
tiered_remote = tb(retention_days, 1)          # the object store provides its own durability

def brokers_for(storage_tb):
    return max(3, math.ceil(storage_tb / (disk_tb_per_broker * (1 - headroom))))

def monthly_cost(local_tb, remote_tb):
    return local_tb * 1000 * EBS_PER_GB_MONTH + remote_tb * 1000 * OBJECT_PER_GB_MONTH

print(f"local only : {local_only:7.1f} TB on brokers -> {brokers_for(local_only):3d} brokers, "
      f"USD {monthly_cost(local_only, 0):,.0f}/month storage")
print(f"tiered     : {tiered_local:7.1f} TB local + {tiered_remote:.1f} TB remote -> "
      f"{brokers_for(tiered_local):3d} brokers, USD {monthly_cost(tiered_local, tiered_remote):,.0f}/month storage")

# Where does a fetch go? Here each segment holds 100 M offsets; the last 3 are still on local disk.
segment_offsets = list(range(0, 3_000_000_000, 100_000_000))   # base offset of each segment
local_start = segment_offsets[-3]                               # local log start offset
def serve(offset):
    if offset >= local_start:
        return "local log (page cache / disk)"
    seg = max(b for b in segment_offsets if b <= offset)
    return f"remote segment {seg} via RemoteLogReader"
for off in (2_950_000_000, 2_700_000_000, 150_000_000):
    print(f"fetch offset {off:>13,}: {serve(off)}")` },
  quiz: [
    ['Which segments are uploaded to the remote tier?', ['The active segment', 'Closed (rolled) segments', 'Only compacted segments', 'Index files only'], 1, 'After roll.'],
    ['Which topic config sets how long data stays on broker disks?', ['retention.ms', 'local.retention.ms', 'segment.ms', 'remote.storage.enable'], 1, 'Local tier.'],
    ['Which topics cannot use tiered storage?', ['High-volume topics', 'Compacted topics', 'Topics with RF 3', 'Internal Streams changelogs with delete policy'], 1, 'Compaction unsupported.'],
  ],
},
};
