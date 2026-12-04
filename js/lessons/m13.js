// Module 13 · Multi-Cluster & Disaster Recovery (KDG ch.10). Original text; books cited as further reading.
export default {
'multi-cluster': {
  min: 24, ref: 'KDG ch.10 (Cross-Cluster Data Mirroring: use cases, architectures) · Kafka docs: Geo-Replication (§6.3, MirrorMaker 2) · KIP-392 (follower fetching) · KIP-382 (MirrorMaker 2) · DDIA ch.5 (multi-leader replication)',
  learn: ['Explain why organisations run more than one Kafka cluster', 'Compare multi-AZ, stretch, hub-and-spoke, active-passive and active-active designs', 'Reason about latency, RPO and replication traffic for each', 'Handle the hard parts of active-active: loops, ordering and conflicts', 'Choose an architecture from requirements'],
  met: ['Architecture', 'acks=all latency', 'RPO on site loss'],
  nodes: {
    e: { x: 170, y: 170, l: 'us-east', i: 'server', sub: 'cluster A', w: 200 },
    w: { x: 500, y: 170, l: 'us-west', i: 'server', sub: 'cluster B', w: 200 },
    eu: { x: 830, y: 170, l: 'eu-west', i: 'server', sub: 'cluster C', w: 200 },
    hub: { x: 500, y: 330, l: 'Aggregate', i: 'layers', sub: 'analytics cluster', w: 220 },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Why many', h: 'Why more than one cluster?',
      p: ['Reasons: **disaster recovery** (survive the loss of a region), **locality** (serve users and producers close to them), **aggregation** (collect regional data centrally for analytics), **isolation** (separate workloads, teams or security domains) and **migration** (move to a new cluster or cloud).', 'Each reason favours a different architecture; most organisations combine several.'],
      c: ['key', 'Start from the reason: DR, locality, aggregation, isolation or migration.'],
      show: ['e', 'w', 'eu', 'note'], o: { note: { t: 'Workload: 50 MB/s produced in us-east · goal: survive a region outage' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Multi-AZ', h: 'Start with one cluster over three zones',
      p: ['The standard production setup is **one cluster spread over three availability zones** of a region with `broker.rack` set: replicas of each partition sit in different zones, and with RF 3 and min ISR 2 losing a zone loses no acknowledged data and keeps the cluster available.', 'Zone RTTs are ~1–2 ms, so acks=all stays fast. It does not survive the loss of the **whole region**.'],
      c: ['tip', 'Multi-AZ covers most failures; regions need more.'],
      o: { e: { s: 'good', sub: '3 zones · rack-aware' }, note: { t: 'acks=all + 1.5 ms · RPO 0 for a zone · region loss = outage' } }, m: ['multi-AZ', '+1.5 ms', '0 (zone) / outage (region)'] },
    { tag: 'CONCEPT', n: 'Stretch', h: 'Stretch cluster across regions',
      p: ['A **stretch cluster** places brokers (and KRaft controllers) in three regions as one cluster. Replication is synchronous, so a region loss loses no acknowledged data (RPO 0) and failover is automatic.', 'The cost is latency: acks=all waits for a follower in another region, adding a full **RTT** (~70 ms here) to every produce; controllers need a quorum across regions too. Practical only for regions close together.'],
      c: ['warn', 'Stretch = RPO 0 but every write pays cross-region RTT.'],
      f: [['e', 'w', 'warn', 'sync 70 ms'], ['e', 'eu', 'warn', 'sync 80 ms']], o: { e: { sub: 'one cluster · 3 regions' }, w: { sub: 'same cluster' }, eu: { sub: 'same cluster' } }, m: ['stretch', '+70 ms', '0'] },
    { tag: 'CONCEPT', n: 'Active-passive', h: 'Active-passive with mirroring',
      p: ['Two independent clusters; **MirrorMaker 2** asynchronously copies topics from the active cluster to the passive one. Producers and consumers use the active cluster; on disaster they fail over to the passive one.', 'Writes stay fast (local acks), but replication is asynchronous: data produced in the last seconds before a disaster may be lost (**RPO = mirroring lag**) and offsets differ between clusters, so consumers need offset translation (next lesson).'],
      c: ['key', 'Active-passive: fast writes, RPO = mirror lag, failover is a procedure.'],
      f: [['e', 'w', 'acc2', 'MM2 async ~2 s']], o: { e: { s: 'good', sub: 'active' }, w: { s: 'warn', sub: 'passive (standby)' }, eu: { sub: 'unused' } }, m: ['active-passive', '+1.5 ms', '~2 s (100 MB)'] },
    { tag: 'CONCEPT', n: 'Active-active', h: 'Active-active',
      p: ['Both regions accept writes and each mirrors to the other, so local producers and consumers always use the nearby cluster and both clusters are in use (no idle standby).', 'Hard parts: **loops** (a record mirrored back and forth) are prevented by MM2’s remote topic prefixes (`us-west.orders`); **ordering** across regions is not defined; and **conflicts** when both regions update the same entity must be resolved by the application.'],
      c: ['warn', 'Active-active needs application-level conflict handling.'],
      f: [['e', 'w', 'acc2', 'orders → us-east.orders'], ['w', 'e', 'acc2', 'orders → us-west.orders']], o: { w: { s: 'good', sub: 'active' } }, m: ['active-active', '+1.5 ms', '~2 s per region'] },
    { tag: 'CONCEPT', n: 'Hub & spoke', h: 'Hub-and-spoke aggregation',
      p: ['Regional clusters serve local applications; each mirrors selected topics into a central **aggregate** cluster for analytics, data lakes and global views. Spokes stay independent and small; the hub sees everything.', 'Consumers of the hub read `us-east.orders`, `eu-west.orders` and so on, or a pattern like `.*\\.orders`.'],
      c: ['tip', 'Aggregate clusters isolate analytics load from operational clusters.'],
      add: ['hub'], f: [['e', 'hub', 'acc2', 'mirror'], ['w', 'hub', 'acc2', 'mirror'], ['eu', 'hub', 'acc2', 'mirror']], o: { hub: { s: 'good', sub: 'us-east.orders, eu-west.orders…' } } },
    { tag: 'EXAMPLE', n: 'Compare', h: 'Comparing the options',
      table: [['Architecture', 'acks=all extra', 'RPO on site loss', 'Replication traffic'], ['Multi-AZ, one region', '1.5 ms', '0 (zone); outage (region)', '100 MB/s cross-zone'], ['Stretch, 3 regions', '70 ms', '0', '100 MB/s cross-region'], ['Active-passive', '1.5 ms', '~2 s', '50 MB/s cross-region'], ['Active-active', '1.5 ms', '~2 s per region', '50 MB/s cross-region']],
      p: ['Numbers from the script below for 50 MB/s, RF 3, min ISR 2. Mirroring sends one copy across regions; stretching sends RF − 1 copies.'],
      c: ['key', 'Synchronous = RPO 0 + latency; asynchronous = speed + data at risk.'],
      o: { note: { t: 'Choose from RPO, RTO, latency budget and cost, not fashion' } } },
    { tag: 'CONCEPT', n: 'Locality', h: 'Locality inside one cluster',
      p: ['Cross-zone traffic costs money in clouds. **Follower fetching** (KIP-392, `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector` with client `client.rack`) lets consumers read from a replica in their own zone, cutting cross-zone consumer traffic.', 'Producers must still write to leaders, which may be in another zone.'],
      c: ['tip', 'client.rack + rack-aware selector = consumers read in-zone.'],
      o: { note: { t: 'consumer: client.rack=use1-az2 → fetches from the follower in use1-az2' } } },
    { tag: 'TRADE-OFF', n: 'Choose', h: 'Trade-off: choosing an architecture',
      table: [['Requirement', 'Fits'], ['Survive a zone, simple ops', 'Multi-AZ single cluster'], ['RPO 0 across regions, latency OK', 'Stretch (close regions)'], ['Region DR, seconds of loss OK', 'Active-passive'], ['Local writes everywhere', 'Active-active + conflict handling'], ['Global analytics', 'Hub-and-spoke'], ['Migration', 'Temporary mirroring + cutover']],
      p: ['Simplicity is a feature: each extra cluster adds mirroring, monitoring, failover runbooks and offset translation to operate.'],
      c: ['warn', 'Do not build active-active unless the application can handle conflicts.'] },
    { tag: 'OPERATE', n: 'Topology', h: 'Operating multiple clusters',
      p: ['Standardise topic naming (and MM2’s prefixes), configs and ACLs across clusters with GitOps. Monitor mirroring lag per topic and alert on it as the RPO. Document which cluster each application uses and its failover target.', 'Run DR tests regularly: an untested failover plan is a hope, not a plan (lesson 3).'],
      c: ['key', 'Mirroring lag is your live RPO: alert on it.'],
      o: { note: { t: 'Dashboards: MM2 replication-latency-ms and record-age-ms per topic · failover runbook per app' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: multi-cluster architectures',
      table: [['Design', 'Key property'], ['Multi-AZ', 'Default; zone failures'], ['Stretch', 'Sync, RPO 0, cross-region latency'], ['Active-passive', 'Async, RPO = lag'], ['Active-active', 'Local writes, conflicts'], ['Hub-and-spoke', 'Central aggregation']],
      c: ['key', 'Pick by RPO, latency and operational cost.'],
      o: { note: { t: 'Next: MirrorMaker 2 in detail.' } } },
  ],
  code: { title: 'PYTHON · LATENCY, RPO AND TRAFFIC PER ARCHITECTURE', src: `
# Compare deployment architectures for one workload: 50 MB/s produced in us-east
ingress, mirror_lag_s = 50, 2.0     # MB/s; typical MirrorMaker 2 lag in seconds
# RTTs: zones in a region ~1.5 ms, us-east to us-west 70 ms, us-east to eu-west 80 ms

def acks_all_extra_ms(follower_rtts, min_isr):
    # the leader waits until min_isr - 1 followers have the batch: the (min_isr - 1)-th fastest RTT
    return sorted(follower_rtts)[min_isr - 2]

rows = []
# 1. one cluster stretched over 3 zones of one region (the usual setup)
rows.append(("multi-AZ, one region", acks_all_extra_ms([1.5, 1.5], 2), "0 for a zone; region loss = outage",
             ingress * 2, "cross-zone"))
# 2. one cluster stretched over 3 regions
rows.append(("stretch over 3 regions", acks_all_extra_ms([70, 80], 2), "0 (synchronous)", ingress * 2, "cross-region"))
# 3. active-passive: MirrorMaker 2 copies us-east -> us-west asynchronously
rows.append(("active-passive (MM2)", acks_all_extra_ms([1.5, 1.5], 2), f"~{mirror_lag_s:.0f} s = {ingress * mirror_lag_s:.0f} MB at risk",
             ingress, "cross-region"))
# 4. active-active: half the traffic produced in each region, each mirrors to the other
rows.append(("active-active (MM2)", acks_all_extra_ms([1.5, 1.5], 2), f"~{mirror_lag_s:.0f} s per region",
             ingress / 2 * 2, "cross-region"))

print(f"{'architecture':24s} {'acks=all +ms':>12s}  {'RPO on site loss':34s} {'replication MB/s':>16s}")
for name, extra, rpo, repl, scope in rows:
    print(f"{name:24s} {extra:12.1f}  {rpo:34s} {repl:10.0f} ({scope})")` },
  quiz: [
    ['Which architecture gives RPO 0 across regions?', ['Active-passive with MM2', 'Stretch cluster with synchronous replication', 'Hub-and-spoke', 'Active-active'], 1, 'Synchronous.'],
    ['What is the RPO of an active-passive MM2 setup?', ['0', 'About the mirroring lag', 'One day', 'Unbounded'], 1, 'Async.'],
    ['What lets consumers read from a replica in their own zone?', ['MirrorMaker 2', 'Follower fetching with client.rack (KIP-392)', 'Tiered storage', 'Quotas'], 1, 'Rack-aware selector.'],
  ],
},

'mirrormaker2': {
  min: 26, ref: 'KIP-382 (MirrorMaker 2.0) · KIP-545 (automated consumer offset sync) · KIP-690 (IdentityReplicationPolicy) · KIP-656 (MM2 exactly-once) · Kafka docs: Geo-Replication §6.3 · KDG ch.10 (MirrorMaker)',
  learn: ['Describe the three MirrorMaker 2 connectors and their internal topics', 'Configure replication flows, topic filters and replication policies', 'Explain offset syncs, checkpoints and conservative offset translation', 'Prevent loops and know the trade-off of identity replication', 'Deploy, scale and monitor MM2'],
  met: ['Flow', 'Records mirrored', 'Offset translation'],
  nodes: {
    a: { x: 140, y: 170, l: 'Cluster A', i: 'server', sub: 'source · orders', w: 200 },
    mm: { x: 500, y: 170, l: 'MirrorMaker 2', i: 'route', sub: 'Connect workers', w: 230 },
    b: { x: 860, y: 170, l: 'Cluster B', i: 'server', sub: 'target · A.orders', w: 220 },
    it: { k: 'chips', x: 500, y: 330, w: 760, l: 'INTERNAL TOPICS', c: ['mm2-offset-syncs.B.internal', 'A.checkpoints.internal', 'heartbeats'] },
    note: { k: 'text', x: 500, y: 450, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'What', h: 'MirrorMaker 2: replication built on Connect',
      p: ['**MirrorMaker 2** (KIP-382, Kafka 2.4) copies topics between clusters. Unlike the original MirrorMaker (a consumer glued to a producer), MM2 is a set of **Kafka Connect** connectors: it inherits Connect’s scaling, fault tolerance and REST API, and also replicates topic configs, ACLs and consumer offsets.', 'Run it as a dedicated cluster (`connect-mirror-maker.sh mm2.properties`) or deploy the connectors on an existing Connect cluster.'],
      c: ['key', 'MM2 = Connect connectors for topics, offsets and heartbeats.'],
      show: ['a', 'mm', 'b', 'note'], f: [['a', 'mm', 'acc2', 'consume'], ['mm', 'b', 'acc2', 'produce']], o: { note: { t: 'clusters = A, B · A.bootstrap.servers=… · B.bootstrap.servers=… · A->B.enabled = true · A->B.topics = orders.*' } }, m: ['A → B', '–', '–'] },
    { tag: 'CONCEPT', n: 'Source', h: 'MirrorSourceConnector',
      p: ['The **MirrorSourceConnector** consumes from source topics and produces to the target, preserving partition numbers, keys, values, headers and timestamps. It also creates the target topics with matching partition counts, syncs **topic configs** and (optionally) **ACLs**, and discovers new matching topics every `refresh.topics.interval.seconds`.', 'Topic selection uses `topics` / `topics.exclude` regexes; internal and MM2 topics are excluded by default.'],
      c: ['tip', 'Same partition, same key: per-partition order is preserved in the copy.'],
      o: { mm: { s: 'good', sub: 'MirrorSourceConnector · 8 tasks' }, b: { s: 'good', sub: 'A.orders (12 partitions)' } }, m: ['A → B', '900 records', '–'] },
    { tag: 'CONCEPT', n: 'Naming', h: 'Replication policies and loop prevention',
      p: ['The **DefaultReplicationPolicy** names remote topics `<source alias>.<topic>`: `orders` from A becomes `A.orders` on B. MM2 never mirrors a topic back to the cluster in its name, which **prevents loops** in active-active setups and makes provenance obvious.', '**IdentityReplicationPolicy** (KIP-690, 3.0) keeps names unchanged, convenient for migrations and active-passive, but loses loop detection: never use it in bidirectional flows.'],
      c: ['warn', 'Identity names + bidirectional mirroring = infinite loops.'],
      o: { b: { sub: 'A.orders ← orders' }, note: { t: 'replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy (migration only)' } } },
    { tag: 'CONCEPT', n: 'Offsets differ', h: 'Why offsets differ between clusters',
      p: ['Offsets are assigned by each cluster. Transaction markers, aborted records, compaction, retention, filters, or starting the mirror late all mean source offset N is not target offset N. In the simulation every 10th source offset is a transaction marker, so 1,000 source offsets become **900** target records.', 'A consumer group failing over to B with its committed **source** offset would skip or re-read data.'],
      c: ['key', 'Never reuse source offsets on the target.'],
      add: ['it'], o: { a: { sub: 'offsets 0–999 (100 markers)' }, b: { sub: 'A.orders offsets 0–899' } }, m: ['A → B', '900 records', 'needed'] },
    { tag: 'CONCEPT', n: 'Offset syncs', h: 'Offset syncs',
      p: ['As it mirrors, the source connector periodically writes **offset syncs**, pairs (source offset, target offset), to `mm2-offset-syncs.<target>.internal` (on the source cluster by default). It emits a new sync when the two offsets drift apart by more than `offset.lag.max` (default 100).', 'With offset.lag.max=20 the simulation emits 5 syncs for 900 records, such as (210, 189) and (420, 378).'],
      c: ['tip', 'Syncs are anchor points for translation, not a full mapping.'],
      o: { it: { hl: [0] }, note: { t: 'offset syncs: (0,0) · (210,189) · (420,378) · (630,567) · (840,756)' } }, m: ['A → B', '900 records', '5 syncs'] },
    { tag: 'CONCEPT', n: 'Checkpoints', h: 'Checkpoints and conservative translation',
      p: ['The **MirrorCheckpointConnector** reads consumer group offsets on the source, translates each with the newest sync at or below it, and writes **checkpoints** to `<source>.checkpoints.internal` on the target (`emit.checkpoints.interval.seconds`, default 60).', 'Translation is **conservative**: committed A:555 maps to B:379 although the exact position is 500. Failing over re-reads up to one sync interval (121 records here) but never skips data.'],
      c: ['key', 'Translated offsets may cause duplicates, never gaps: make consumers idempotent.'],
      f: [['a', 'mm', 'acc2', 'group billing @ 555'], ['mm', 'b', 'good', 'checkpoint billing → 379']], o: { it: { hl: [1] } }, m: ['A → B', '900 records', 'A:555 → B:379'] },
    { tag: 'CONCEPT', n: 'Group sync', h: 'Automatic group offset sync',
      p: ['Since KIP-545 (2.7), `sync.group.offsets.enabled=true` makes the checkpoint connector write translated offsets directly into the target’s `__consumer_offsets` for groups that are **not active** on the target, every `sync.group.offsets.interval.seconds` (60).', 'Failover then needs no tooling: consumers started against B with the same group.id resume from the translated position. Java clients can also call `RemoteClusterUtils.translateOffsets`.'],
      c: ['tip', 'Enable group offset sync for simple failover.'],
      f: [['mm', 'b', 'good', 'commit billing @ 379 on B']], o: { b: { sub: 'group billing ready at 379' } } },
    { tag: 'CONCEPT', n: 'Heartbeats', h: 'Heartbeats and monitoring',
      p: ['The **MirrorHeartbeatConnector** writes to a `heartbeats` topic on the source, which is mirrored like data. Seeing `A.heartbeats` arrive on B proves the flow end to end and lets tools discover replication topology.', 'Monitor per-topic `replication-latency-ms` and `record-age-ms` (the live RPO), task status through the Connect REST API, and consumer lag of MM2 on the source.'],
      c: ['key', 'record-age-ms on the target is your real-time RPO.'],
      o: { it: { hl: [2] }, mm: { sub: 'replication-latency-ms p99 1.8 s' } }, m: ['A → B', 'lag 1.8 s', '–'] },
    { tag: 'OPERATE', n: 'Deploy', h: 'Deploying and scaling MM2',
      p: ['Run MM2 **near the target** cluster: consuming across the WAN is more tolerant of latency than producing, and producer failures are easier to handle locally. Scale with `tasks.max` and more workers; tasks are bounded by partitions.', 'Tune for WAN: larger `fetch.max.bytes`, producer `linger.ms` and compression, socket buffers. Since KIP-656 (3.5), MM2 source connectors can run with exactly-once support on a Connect cluster with `exactly.once.source.support=enabled`.'],
      c: ['tip', 'Remote consume, local produce: place MM2 by the target.'],
      o: { mm: { sub: 'runs in target region' } } },
    { tag: 'TRADE-OFF', n: 'Compare', h: 'Trade-off: MM2 and alternatives',
      table: [['Tool', 'Strengths', 'Limits'], ['MirrorMaker 2', 'Open source, offsets, configs, ACLs', 'Async; offset translation approximate'], ['MirrorMaker 1', 'Simple', 'Deprecated, removed in 4.0'], ['Cluster Linking (vendor)', 'Byte-for-byte, same offsets', 'Proprietary'], ['Stretch cluster', 'Sync, no translation', 'Cross-region latency']],
      p: ['MM2 is the Apache Kafka standard for asynchronous replication.'],
      c: ['tip', 'Vendor link features avoid translation by preserving offsets.'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: MirrorMaker 2',
      table: [['Piece', 'Role'], ['MirrorSourceConnector', 'Copy records, configs, ACLs'], ['Replication policy', 'A.orders naming, loop prevention'], ['Offset syncs', 'Anchors (source, target)'], ['Checkpoint connector', 'Translate group offsets'], ['sync.group.offsets', 'Commit translated offsets on target'], ['Heartbeats', 'End-to-end liveness']],
      c: ['key', 'Mirror data, translate offsets, monitor record age.'],
      o: { note: { t: 'Next: failing over and back.' } } },
  ],
  code: { title: 'PYTHON · OFFSET SYNCS AND CONSERVATIVE TRANSLATION', src: `
# Why MirrorMaker 2 translates offsets, and why translation is conservative.
# Source topic "orders" on cluster A is transactional: every 10th offset is a commit marker,
# which is not a record and is not mirrored. Target offsets on cluster B are therefore denser.
OFFSET_LAG_MAX = 20                      # MM2 emits a new offset sync when drift exceeds this

source_to_target, syncs = {}, []
t = 0
last_sync = None
for s in range(1000):
    if s % 10 == 9:
        continue                          # transaction marker: nothing to mirror
    source_to_target[s] = t
    drift = None if last_sync is None else (s - last_sync[0]) - (t - last_sync[1])
    if last_sync is None or drift > OFFSET_LAG_MAX:
        last_sync = (s, t)
        syncs.append(last_sync)           # written to mm2-offset-syncs.B.internal
    t += 1
print(f"mirrored {len(source_to_target)} records, emitted {len(syncs)} offset syncs: {syncs[:4]} ...")

def translate(committed):
    """Checkpoint connector: newest sync at or below the committed source offset."""
    s_src, s_tgt = max((s for s in syncs if s[0] <= committed), key=lambda x: x[0])
    return s_tgt if committed == s_src else s_tgt + 1     # never beyond what is certainly consumed

for committed in (0, 230, 555, 999):
    nxt = [source_to_target[s] for s in range(committed, 1000) if s in source_to_target]
    exact = nxt[0] if nxt else len(source_to_target)     # first record not yet consumed
    got = translate(committed)
    print(f"group committed A:{committed:4d} -> B:{got:4d} (exact {exact:4d}, re-reads {exact - got})")
# Consumers that fail over to B re-read up to one sync interval of records, but never skip any.
# More frequent syncs (smaller offset.lag.max) mean fewer duplicates after failover.` },
  quiz: [
    ['What does DefaultReplicationPolicy call topic orders mirrored from cluster A?', ['orders', 'A.orders', 'orders.A', 'mirror-orders'], 1, 'Prefix with source alias.'],
    ['Translated offsets can cause…', ['Skipped records', 'Re-reading a few records (duplicates)', 'Data corruption', 'Rebalances'], 1, 'Conservative.'],
    ['Which connector translates consumer group offsets?', ['MirrorSourceConnector', 'MirrorCheckpointConnector', 'MirrorHeartbeatConnector', 'FileSink'], 1, 'Checkpoints.'],
  ],
},

'disaster-recovery': {
  min: 26, ref: 'KDG ch.10 (Disaster recovery, failover, offsets after failover) · Kafka docs: Geo-Replication §6.3 (failover and failback) · Google SRE workbook ch.9 (DR testing) · AWS Well-Architected Reliability pillar (RPO/RTO)',
  learn: ['Define RPO and RTO and derive them for a Kafka deployment', 'Run a failover: detect, decide, fence, switch producers, move consumers', 'Handle offsets, duplicates and lost records during failover', 'Fail back safely as a planned second failover', 'Test DR regularly and measure the results'],
  met: ['RPO', 'RTO', 'Duplicates'],
  nodes: {
    p: { x: 130, y: 120, l: 'Producers', i: 'user', sub: 'orders-api', w: 180 },
    e: { x: 450, y: 120, l: 'east (primary)', i: 'server', sub: 'active', w: 220 },
    wst: { x: 450, y: 310, l: 'west (DR)', i: 'server', sub: 'east.orders', w: 220 },
    mm: { x: 790, y: 210, l: 'MirrorMaker 2', i: 'route', sub: 'east → west', w: 210 },
    c: { x: 130, y: 310, l: 'Consumers', i: 'user', sub: 'billing', w: 180 },
    note: { k: 'text', x: 500, y: 455, w: 800, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'RPO & RTO', h: 'RPO and RTO',
      p: ['**RPO** (recovery point objective): how much data you may lose, measured in time. **RTO** (recovery time objective): how long the service may be down. With asynchronous mirroring, RPO ≈ mirroring lag at the moment of failure; RTO is the sum of detection, decision and switching steps.', 'Business owners set the targets; engineering proves them with drills. Here: RPO 5 s, RTO 15 min.'],
      c: ['key', 'RPO = data you can lose; RTO = time you can be down.'],
      show: ['p', 'e', 'wst', 'mm', 'c', 'note'], f: [['p', 'e', 'acc2', '4,000 rec/s'], ['e', 'mm', 'acc2', ''], ['mm', 'wst', 'acc2', 'lag 1.8 s']], o: { note: { t: 'targets: RPO 5 s · RTO 15 min · billing must not double-charge' } }, m: ['target 5 s', 'target 15 min', '–'] },
    { tag: 'CONCEPT', n: 'Failure', h: 'The primary region fails',
      p: ['East becomes unreachable. Records produced in the last ~1.8 s were not yet mirrored: about **7,200 records** are lost (or stranded until east returns). Producers time out; consumers stop making progress.', 'Do not fail over on the first alert: partial outages and network blips are more common than total loss, and an unnecessary failover has its own cost.'],
      c: ['warn', 'Records within the mirroring lag are at risk: that is your real RPO.'],
      o: { e: { s: 'bad', sub: 'region down' }, p: { s: 'warn', sub: 'timeouts' }, c: { s: 'warn', sub: 'no progress' } }, f: [['p', 'e', 'bad', 'timeouts']], m: ['1.8 s (7,200 rec)', 'clock running', '–'] },
    { tag: 'CONCEPT', n: 'Detect & decide', h: 'Detect and decide',
      p: ['**Detection** comes from alerts: cluster unreachable, produce errors, consumer stalls (3 min in our drill). **Deciding** needs clear authority and criteria in the runbook, for example “primary unavailable for 5 minutes with no ETA” (5 min).', 'Automating the decision is risky (split brain on network partitions); most teams automate everything except the go/no-go.'],
      c: ['tip', 'Write the failover criteria and the decision owner into the runbook.'],
      o: { note: { t: 'T+3 min alerts acknowledged · T+8 min incident lead: fail over to west' } }, m: ['1.8 s', '8 min so far', '–'] },
    { tag: 'CONCEPT', n: 'Fence', h: 'Fence the old primary',
      p: ['Before switching, make sure the old primary cannot accept writes that would diverge: block producers to east (network rules, ACLs, DNS), and stop MirrorMaker so a recovering east does not push stale data into west.', 'Fencing prevents **split brain**: two clusters both taking writes for the same topics.'],
      c: ['warn', 'Fence first: never have two primaries for the same data.'],
      o: { mm: { s: 'bad', sub: 'stopped' }, e: { sub: 'fenced' } }, m: ['1.8 s', '9 min', '–'] },
    { tag: 'CONCEPT', n: 'Producers', h: 'Switch producers',
      p: ['Point producers at west by configuration or DNS (`bootstrap.servers` alias). With the default replication policy, decide where new writes go: to `orders` on west (and consumers read both `orders` and `east.orders`), or keep identity names so the topic is just `orders`.', 'Producers need credentials, ACLs and quotas already in place on west: verify this in drills, not during the disaster.'],
      c: ['tip', 'Pre-provision ACLs and credentials on the DR cluster.'],
      f: [['p', 'wst', 'good', 'produce orders']], o: { p: { s: 'good', sub: 'bootstrap → west' }, wst: { s: 'good', sub: 'active · orders + east.orders' } }, m: ['1.8 s', '11 min', '–'] },
    { tag: 'CONCEPT', n: 'Consumers', h: 'Move consumers with translated offsets',
      p: ['Start consumers on west with the same `group.id`. With `sync.group.offsets.enabled`, translated offsets are already committed there; otherwise apply the checkpoints with tooling before starting. Consumers subscribe to both `east.orders` (history) and `orders` (new writes), for example with a pattern.', 'Translated offsets are conservative and checkpoints are periodic: billing re-reads about 45 s of records, **~180,000 duplicates** to absorb idempotently.'],
      c: ['key', 'Failover means duplicates: consumers must be idempotent.'],
      f: [['wst', 'c', 'good', 'resume from checkpoint']], o: { c: { s: 'good', sub: 'billing on west' } }, m: ['1.8 s', '12.5 min', '~180,000'] },
    { tag: 'EXAMPLE', n: 'Drill', h: 'Measuring a drill',
      p: ['The script below adds the measured steps: 3 + 5 + 1 + 2 + 1.5 = **12.5 minutes RTO** (target 15: met), **1.8 s RPO** (target 5 s: met), ~180,000 duplicate records to absorb.', 'The biggest items are human: detection and decision. Automation of the mechanical steps shrinks RTO only so far.'],
      c: ['tip', 'Measure every drill; trend RTO and RPO over time.'],
      o: { note: { t: 'RTO 12.5 min ✓ · RPO 1.8 s ✓ · duplicates ~180,000 → idempotent billing ✓' } }, m: ['1.8 s ✓', '12.5 min ✓', '~180,000'] },
    { tag: 'CONCEPT', n: 'Failback', h: 'Failing back',
      p: ['When east returns it holds stale data and possibly the ~7,200 unmirrored records. Do not simply switch back. Treat **failback as a second, planned failover**: mirror west → east (west.orders appears on east), wait until east has caught up, decide what to do with stranded records (replay, reconcile, discard), then switch producers and consumers in a quiet window with the same fencing and offset steps.', 'Alternatively rebuild east as an empty cluster and mirror into it.'],
      c: ['warn', 'Failback is a planned failover, with all the same steps.'],
      f: [['wst', 'mm', 'acc2', ''], ['mm', 'e', 'acc2', 'west → east']], o: { mm: { s: 'good', sub: 'west → east' }, e: { s: 'warn', sub: 'catching up · 7,200 stranded' } } },
    { tag: 'TRADE-OFF', n: 'Approaches', h: 'Trade-off: how much to automate?',
      table: [['Approach', 'RTO', 'Risk'], ['Manual runbook', 'Tens of minutes', 'Human error under stress'], ['Scripted steps, manual go', 'Minutes', 'Low; common choice'], ['Fully automatic failover', 'Seconds–minutes', 'Split brain on partial failures'], ['Stretch cluster (sync)', 'Automatic, RPO 0', 'Latency on every write']],
      p: ['Clients can also be built for failover: a config service that switches bootstrap servers, or client libraries that support multiple clusters.'],
      c: ['tip', 'Automate the mechanics; keep a human go/no-go.'] },
    { tag: 'OPERATE', n: 'Test', h: 'Test DR regularly',
      p: ['Run game days quarterly: fail over a real (or production-like) workload, measure RPO, RTO and duplicates, and fail back. Check pre-provisioned ACLs, quotas, schemas (Schema Registry must also be available in the DR region) and connectors on the DR side.', 'Track findings like incidents. A DR plan that has never been tested will fail in ways nobody predicted.'],
      c: ['key', 'Untested DR is wishful thinking.'],
      o: { note: { t: 'Game day checklist: alerts · decision · fence · producers · consumers · schemas · connectors · failback' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: disaster recovery',
      table: [['Step', 'Key point'], ['RPO', '≈ mirroring lag at failure'], ['RTO', 'Detect + decide + switch'], ['Fence', 'Avoid split brain'], ['Consumers', 'Translated offsets, duplicates'], ['Failback', 'Planned second failover'], ['Testing', 'Regular, measured game days']],
      c: ['key', 'DR is a practised procedure, not a feature you install.'],
      o: { note: { t: 'Module complete. Next: event-driven architecture patterns.' } } },
  ],
  code: { title: 'PYTHON · MEASURE A FAILOVER DRILL AGAINST RPO/RTO TARGETS', src: `
# A DR drill for an active-passive pair (east -> west via MirrorMaker 2), measured step by step
TARGET_RPO_S, TARGET_RTO_S = 5, 15 * 60
ingress_rec_s = 4000                 # records/s produced to east
mirror_lag_s = 1.8                   # record-age p99 on west when east fails
checkpoint_age_s = 45                # how old the last translated group offset was
group_rate_rec_s = 4000              # the billing consumer processes at ingress rate

timeline = [                         # (step, seconds)
    ("detect: alerts fire, on-call acknowledges", 180),
    ("decide: incident lead confirms region is down", 300),
    ("fence east: stop MM2, block producers to east", 60),
    ("switch producers: config / DNS points to west", 120),
    ("start consumers on west with synced group offsets", 90),
]
rto = sum(s for _, s in timeline)
lost = ingress_rec_s * mirror_lag_s                        # produced on east, never mirrored
dupes = group_rate_rec_s * checkpoint_age_s                # re-read since the last checkpoint

clock = 0
for step, secs in timeline:
    clock += secs
    print(f"T+{clock / 60:5.1f} min  {step}")
print(f"RTO {rto / 60:.1f} min (target {TARGET_RTO_S / 60:.0f})  ->", "OK" if rto <= TARGET_RTO_S else "MISSED")
print(f"RPO {mirror_lag_s} s = ~{lost:.0f} records lost (target {TARGET_RPO_S} s) ->",
      "OK" if mirror_lag_s <= TARGET_RPO_S else "MISSED")
print(f"duplicates to absorb: ~{dupes:.0f} records re-read by billing (needs idempotence)")
# Failback later: mirror west -> east (west.orders on east), let east catch up,
# then repeat the switch in a quiet window: failback is a second planned failover.` },
  quiz: [
    ['RPO measures…', ['Downtime', 'How much data may be lost, in time', 'Throughput', 'Latency'], 1, 'Recovery point.'],
    ['Why fence the old primary before switching producers?', ['Speed', 'To prevent split brain (two clusters taking writes)', 'To save money', 'To delete data'], 1, 'One primary.'],
    ['How should failback be treated?', ['Instant switch back', 'As a second, planned failover', 'Not needed', 'Automatic'], 1, 'Same discipline.'],
  ],
},
};
