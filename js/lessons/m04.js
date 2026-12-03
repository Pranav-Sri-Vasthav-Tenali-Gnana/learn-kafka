// Module 04 · Replication & Durability (KDG ch.6–7, KIP-101/320/966). Original text; books cited as further reading.
export default {
'leaders-followers': {
  min: 20, ref: 'KDG ch.7 (Reliable Data Delivery) and ch.6 (Replication) · Kafka docs: Replication · DDIA ch.5 (leader-based replication)',
  learn: ['Explain replication factor, replicas, leaders and followers', 'Follow how followers fetch from the leader to replicate', 'Understand preferred leaders and leader balancing', 'Place replicas across racks with broker.rack', 'Know when consumers may fetch from followers (KIP-392)'],
  met: ['RF', 'Leader', 'Replicas in sync'],
  nodes: {
    p: { k: 'text', x: 500, y: 60, w: 600, l: 'PARTITION', t: '—' },
    b1: { x: 200, y: 200, l: 'Broker 1', i: 'server', sub: 'rack a', w: 200 },
    b2: { x: 500, y: 200, l: 'Broker 2', i: 'server', sub: 'rack b', w: 200 },
    b3: { x: 800, y: 200, l: 'Broker 3', i: 'server', sub: 'rack c', w: 200 },
    l1: { k: 'chips', x: 200, y: 330, w: 240, l: 'log on 1', c: ['0', '1', '2', '3', '4', '5'], mono: true },
    l2: { k: 'chips', x: 500, y: 330, w: 240, l: 'log on 2', c: ['0', '1', '2', '3', '4'], mono: true },
    l3: { k: 'chips', x: 800, y: 330, w: 240, l: 'log on 3', c: ['0', '1', '2', '3'], mono: true },
    pr: { x: 90, y: 450, l: 'Producer', i: 'user', w: 140 },
    co: { x: 910, y: 450, l: 'Consumer', i: 'user', sub: 'rack c', w: 150 },
    note: { k: 'text', x: 500, y: 460, w: 520, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Replicas', h: 'Each partition has RF replicas',
      p: ['A topic’s **replication factor** (RF) sets how many copies of each partition exist, each on a different broker. With RF 3, orders-0 has three **replicas**: say on brokers 1, 2 and 3. The list of replicas, in order, is the partition’s **replica assignment**.', 'Replication is per partition, not per broker: a broker holds leader replicas for some partitions and follower replicas for others.'],
      c: ['key', 'RF copies per partition, each on a distinct broker.'],
      show: ['p', 'b1', 'b2', 'b3', 'note'], o: { p: { t: 'orders-0 · replicas [1, 2, 3] · RF 3' }, note: { t: 'kafka-topics --create --topic orders --partitions 12 --replication-factor 3' } }, m: ['3', '–', '–'] },
    { tag: 'CONCEPT', n: 'Leader', h: 'One leader handles all reads and writes',
      p: ['One replica is the **leader**. All produce requests go to the leader, and by default all consumer fetches too. The other replicas are **followers**: they do not serve clients (except with follower fetching), they only copy the leader’s log.', 'Clients learn the leader of each partition from **metadata** responses and connect to that broker directly. If they send to a non-leader they get `NOT_LEADER_OR_FOLLOWER` and refresh metadata.'],
      c: ['key', 'Leader = the single writer for a partition; followers replicate.'],
      add: ['pr', 'l1'], f: [['pr', 'b1', 'acc2', 'produce']], o: { b1: { s: 'good', badge: 'LEADER' }, note: { t: 'Metadata: orders-0 leader = broker 1' } }, m: ['3', 'b1', '1'] },
    { tag: 'CONCEPT', n: 'Fetch', h: 'Followers replicate by fetching',
      p: ['Followers send **Fetch** requests to the leader, exactly like consumers, asking for records from their log end offset. The leader returns the next records; the follower appends them to its own log, preserving offsets, batches and timestamps.', 'Each fetch also tells the leader how far the follower has got. The leader uses this to track which followers are caught up and to advance the high watermark (next lesson).'],
      c: ['key', 'Replication is pull: follower Fetch(offset = its LEO); leader learns progress from it.'],
      add: ['l2', 'l3'], f: [['b2', 'b1', 'good', 'Fetch @5'], ['b3', 'b1', 'good', 'Fetch @4']], o: { b2: { badge: 'FOLLOWER' }, b3: { badge: 'FOLLOWER' }, l1: { hl: [5] }, note: { t: 'Leader LEO 6 · follower 2 LEO 5 · follower 3 LEO 4' } }, m: ['3', 'b1', '3'] },
    { tag: 'THEORY', n: 'Why pull', h: 'Theory: why followers pull',
      p: ['Pull-based replication reuses the consumer fetch path, so followers get batching, zero-copy and long-polling for free. Followers control their own pace: a slow follower simply fetches less, without the leader buffering per-follower state. Fetch requests carry `replica.fetch.max.bytes` and wait up to `replica.fetch.wait.max.ms` (500 ms) for data.', 'Each broker runs `num.replica.fetchers` fetcher threads per source broker (default 1); partitions led by the same broker share a fetcher, so one fetch carries many partitions.'],
      c: ['tip', 'Raise num.replica.fetchers when followers lag because one fetcher thread is saturated.'],
      o: { note: { t: 'Broker 2 fetcher → broker 1: one Fetch for orders-0, orders-3, payments-1 …' } } },
    { tag: 'CONCEPT', n: 'Preferred leader', h: 'Preferred leaders and balance',
      p: ['The first replica in the assignment is the **preferred leader**. Kafka spreads preferred leaders evenly across brokers when creating topics, so leadership (and client load) is balanced.', 'After a broker restart, leadership has moved elsewhere. With `auto.leader.rebalance.enable=true` (default), the controller periodically moves leadership back to preferred replicas when imbalance exceeds `leader.imbalance.per.broker.percentage` (10%). You can also run `kafka-leader-election.sh --election-type PREFERRED`.'],
      c: ['key', 'Preferred leader = first in replica list; auto rebalancing restores balance after restarts.'],
      o: { b1: { badge: 'LEADER', sub: 'preferred (first in list)' }, note: { t: 'orders-0 [1,2,3] · orders-1 [2,3,1] · orders-2 [3,1,2] → leaders spread' } } },
    { tag: 'CONCEPT', n: 'Rack awareness', h: 'Rack-aware placement',
      p: ['Set `broker.rack` on each broker (an availability zone or rack name). When assigning replicas, Kafka then places each partition’s replicas in **different racks** where possible, so losing a whole zone loses at most one replica of each partition.', 'Without rack awareness, all three replicas could land in one zone; a zone outage would make those partitions unavailable or lose data.'],
      c: ['warn', 'In the cloud, always set broker.rack to the AZ; RF 3 across 3 AZs survives a zone loss.'],
      o: { p: { t: 'orders-0 replicas on racks a, b, c → zone outage loses 1 of 3' } } },
    { tag: 'CONCEPT', n: 'Follower fetching', h: 'Fetching from the closest replica (KIP-392)',
      p: ['Cross-zone traffic costs money and latency. With `replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector` on brokers and `client.rack` set on consumers, a consumer may fetch from a **follower in its own rack**.', 'Followers only serve data up to the high watermark they know, which may lag slightly, so end-to-end latency can rise a little. Producing still goes to the leader.'],
      c: ['tip', 'client.rack + RackAwareReplicaSelector: consumers read from same-zone followers.'],
      add: ['co'], f: [['co', 'b3', 'good', 'fetch (same rack)']], o: { co: { s: 'good' }, note: { t: 'consumer client.rack=c → fetches from broker 3 (follower)' } } },
    { tag: 'CASE', n: 'Failure', h: 'When the leader fails',
      p: ['Broker 1 dies. The controller notices (missed heartbeats), picks a new leader from the in-sync replicas, say broker 2, bumps the **leader epoch** and publishes the change. Clients refresh metadata and send to broker 2.', 'Records that only the old leader had (offset 5, not yet replicated) are not on broker 2. Whether that matters depends on acks: with acks=all they were never acknowledged. Later lessons cover the details.'],
      c: ['key', 'Leader failure → controller elects an in-sync follower → new epoch → clients follow metadata.'],
      o: { b1: { s: 'bad', badge: 'DOWN' }, b2: { s: 'good', badge: 'LEADER', sub: 'epoch 6' }, l1: { dim: [0, 1, 2, 3, 4, 5] }, note: { t: 'orders-0 leader 1 → 2 (leader epoch 5 → 6)' } }, f: [['pr', 'b2', 'acc2', 'produce'], ['b3', 'b2', 'good', 'Fetch']], m: ['3', 'b2', '!2'] },
    { tag: 'TRADE-OFF', n: 'RF choice', h: 'Trade-off: choosing the replication factor',
      p: ['RF multiplies storage and replication network traffic. **RF 1**: no redundancy. **RF 2**: survives one failure but has no margin during maintenance. **RF 3** is the production norm: survives one broker failure while another is under maintenance, with `min.insync.replicas=2`. Higher RF (4–5) is for critical data or stretched clusters.', 'Internal topics (`__consumer_offsets`, `__transaction_state`) default to RF 3; keep them that way.'],
      table: [['RF', 'Storage', 'Failures tolerated (data)', 'Typical use'], ['1', '1×', '0', 'Dev, scratch'], ['2', '2×', '1', 'Rare'], ['3', '3×', '2 (with acks=all, min ISR 2: 1 while writable)', 'Production default'], ['5', '5×', '4', 'Critical, stretched']],
      c: ['key', 'RF 3 + min.insync.replicas 2 + acks=all is the standard durable setup.'],
      o: { b1: { s: '', badge: null }, note: { t: 'Disk needed = data × RF; replication traffic = produce rate × (RF − 1)' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: leaders and followers',
      table: [['Concept', 'Takeaway'], ['Replica', 'Copy of a partition on one broker'], ['Leader', 'Serves produce (and fetch by default)'], ['Follower', 'Pulls via Fetch'], ['Preferred leader', 'First in list; auto rebalance'], ['broker.rack', 'Spread replicas across zones'], ['Follower fetching', 'client.rack, KIP-392']],
      c: ['key', 'Leader-based pull replication, spread across racks, with balanced preferred leaders.'],
      o: { note: { t: 'Next: which followers count as in sync, and the high watermark.' } } },
  ],
  code: { title: 'PYTHON · CREATE AN RF-3 TOPIC AND INSPECT LEADERS (confluent-kafka AdminClient)', src: `from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({"bootstrap.servers": "localhost:9092"})

futures = admin.create_topics([
    NewTopic("orders", num_partitions=6, replication_factor=3,
             config={"min.insync.replicas": "2"})
])
for topic, f in futures.items():
    try:
        f.result()
        print("created", topic)
    except Exception as e:
        print("create failed:", e)

md = admin.list_topics(topic="orders", timeout=10)
for pid, p in sorted(md.topics["orders"].partitions.items()):
    preferred = p.replicas[0]
    flag = "" if p.leader == preferred else "  <- not preferred"
    print(f"orders-{pid}: leader {p.leader} replicas {p.replicas} isr {p.isrs}{flag}")

# Java: admin.describeTopics(List.of("orders")).allTopicNames().get()
#   .get("orders").partitions() -> TopicPartitionInfo(leader, replicas, isr)` },
  quiz: [
    ['Which replica handles produce requests?', ['Any replica', 'The leader', 'The preferred follower', 'The controller'], 1, 'Single writer.'],
    ['How do followers replicate?', ['Leader pushes', 'They send Fetch requests to the leader', 'Via the controller', 'Via ZooKeeper'], 1, 'Pull-based.'],
    ['What does broker.rack achieve?', ['Faster disks', 'Spreads replicas across racks/zones', 'Encrypts traffic', 'Picks the controller'], 1, 'Rack-aware placement.'],
  ],
},

'isr-high-watermark': {
  min: 22, ref: 'KDG ch.6–7 · Kafka docs: Replication (ISR) · KIP-207 (log start offset), replica.lag.time.max.ms',
  learn: ['Define the in-sync replica set and how a replica leaves and rejoins it', 'Explain the log end offset (LEO) and the high watermark (HW)', 'See why consumers only read up to the high watermark', 'Follow how followers learn the high watermark', 'Monitor under-replicated and at-min-ISR partitions'],
  met: ['ISR', 'HW', 'Leader LEO'],
  nodes: {
    b1: { x: 160, y: 120, l: 'Leader (b1)', i: 'server', w: 180 },
    b2: { x: 160, y: 250, l: 'Follower (b2)', i: 'server', w: 180 },
    b3: { x: 160, y: 380, l: 'Follower (b3)', i: 'server', w: 180 },
    l1: { k: 'chips', x: 600, y: 120, w: 560, l: 'leader log', c: ['0', '1', '2', '3', '4', '5', '6', '7'], mono: true },
    l2: { k: 'chips', x: 600, y: 250, w: 560, l: 'follower b2', c: ['0', '1', '2', '3', '4', '5', '6'], mono: true },
    l3: { k: 'chips', x: 600, y: 380, w: 560, l: 'follower b3', c: ['0', '1', '2', '3', '4', '5'], mono: true },
    note: { k: 'text', x: 500, y: 480, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'LEO', h: 'Log end offset: each replica’s progress',
      p: ['Every replica has a **log end offset (LEO)**: the offset of the next record it will write. The leader has LEO 8 (offsets 0–7), follower b2 has LEO 7, follower b3 has LEO 6.', 'Followers report their LEO in each fetch (the fetch offset). So the leader always knows, slightly delayed, how far each follower has replicated.'],
      c: ['key', 'LEO = next offset to be written on that replica.'],
      show: ['b1', 'b2', 'b3', 'l1', 'l2', 'l3', 'note'], o: { b1: { sub: 'LEO 8' }, b2: { sub: 'LEO 7' }, b3: { sub: 'LEO 6' }, note: { t: 'Leader knows: b2 fetched at 7, b3 fetched at 6' } }, m: ['[1,2,3]', '–', '8'] },
    { tag: 'CONCEPT', n: 'High watermark', h: 'The high watermark',
      p: ['The **high watermark (HW)** is the minimum LEO across the in-sync replicas: every record below it exists on all of them. Here HW = min(8, 7, 6) = 6, so offsets 0–5 are **committed**.', 'Committed records survive any leader change among in-sync replicas, because whichever ISR member becomes leader has them.'],
      c: ['key', 'HW = min LEO over the ISR; records below the HW are committed.'],
      o: { l1: { hl: [0, 1, 2, 3, 4, 5] }, l2: { hl: [0, 1, 2, 3, 4, 5] }, l3: { hl: [0, 1, 2, 3, 4, 5] }, note: { t: 'HW = min(8, 7, 6) = 6 → offsets 0..5 committed' } }, m: ['[1,2,3]', '6', '8'] },
    { tag: 'CONCEPT', n: 'Read limit', h: 'Consumers read only up to the HW',
      p: ['Consumers (with the default `read_uncommitted`) can fetch only offsets **below the high watermark**. Offsets 6 and 7 exist on the leader but are invisible to consumers until the followers have them.', 'This prevents consumers from reading a record that could disappear if the leader failed before replicating it. The HW is what makes reads consistent across leader changes.'],
      c: ['key', 'Consumers never see records above the HW, so they never read data that can vanish.'],
      o: { l1: { hl: [0, 1, 2, 3, 4, 5], dim: [6, 7] }, note: { t: 'Consumer fetch at 6 → waits (long poll) until the HW moves' } } },
    { tag: 'CONCEPT', n: 'HW advances', h: 'How the HW advances',
      p: ['Follower b3 fetches at offset 6, receives records 6–7 and appends them. Its **next** fetch asks for offset 8, which tells the leader that b3’s LEO is 8. b2 does the same. Now min LEO over the ISR = 8, so the leader moves the HW to 8.', 'Any delayed acks=all produce requests waiting for offsets below 8 now complete, and long-polling consumer fetches return records 6–7.'],
      c: ['key', 'A follower’s fetch offset acknowledges everything before it; the leader advances the HW.'],
      o: { l2: { c: ['0', '1', '2', '3', '4', '5', '6', '7'], hl: [0, 1, 2, 3, 4, 5, 6, 7] }, l3: { c: ['0', '1', '2', '3', '4', '5', '6', '7'], hl: [0, 1, 2, 3, 4, 5, 6, 7] }, l1: { hl: [0, 1, 2, 3, 4, 5, 6, 7], dim: [] }, b2: { sub: 'LEO 8' }, b3: { sub: 'LEO 8' }, note: { t: 'Fetch(offset 8) from b2 and b3 → HW 8' } }, f: [['b2', 'b1', 'good', 'Fetch @8'], ['b3', 'b1', 'good', 'Fetch @8']], m: ['[1,2,3]', '8', '8'] },
    { tag: 'THEORY', n: 'HW propagation', h: 'Theory: followers learn the HW one round later',
      p: ['The leader includes its current HW in every fetch response. A follower sets its own HW to min(its LEO, leader’s HW). So followers learn the HW one fetch **after** the leader advances it.', 'This lag is why classic Kafka could lose data on certain double failures when followers truncated to their stale HW after a restart. **Leader epochs** (KIP-101), covered later in this module, fixed that by truncating based on epochs instead of the HW.'],
      c: ['warn', 'A follower’s HW can lag the leader’s by one round trip; it must not be used alone for truncation.'],
      o: { note: { t: 'Leader HW 8 · followers HW 6 until their next fetch response' } } },
    { tag: 'CONCEPT', n: 'ISR', h: 'The in-sync replica set',
      p: ['The **ISR** is the set of replicas that are caught up with the leader: the leader itself plus followers that have fetched up to the leader’s LEO within the last `replica.lag.time.max.ms` (default 30 s).', 'Only ISR members count for the HW, and only they are eligible to become leader in a clean election. The ISR is stored in the cluster metadata (in KRaft, as `PartitionChangeRecord`s).'],
      c: ['key', 'ISR = leader + followers caught up within replica.lag.time.max.ms (30 s).'],
      o: { note: { t: 'ISR [1,2,3] stored in metadata; leader epoch 5, partition epoch 12' } } },
    { tag: 'CONCEPT', n: 'Shrink', h: 'A slow follower leaves the ISR',
      p: ['Broker 3’s disk becomes slow; its fetches fall behind. When b3 has not caught up to the leader’s LEO for 30 s, the leader asks the controller to **shrink** the ISR to [1, 2] (an `AlterPartition` request). The controller commits the change.', 'From then on, the HW advances based on b1 and b2 only, so producers with acks=all no longer wait for b3. Without this, one slow replica would stall all writes.'],
      c: ['key', 'Shrinking the ISR keeps writes flowing; the partition becomes under-replicated.'],
      o: { b3: { s: 'bad', badge: 'OUT OF ISR', sub: 'LEO 8 (stuck)' }, l1: { c: ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10'], hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9] }, l2: { c: ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10'], hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9] }, l3: { dim: [0, 1, 2, 3, 4, 5, 6, 7] }, note: { t: 'AlterPartition: ISR [1,2,3] → [1,2] · URP +1' } }, m: ['![1,2]', '10', '11'] },
    { tag: 'CONCEPT', n: 'Expand', h: 'Rejoining the ISR',
      p: ['b3 recovers and fetches quickly. As soon as its fetch offset reaches the leader’s **HW** (it has every committed record), the leader expands the ISR back to [1, 2, 3] with another `AlterPartition`.', 'Rejoin requires catching up to the HW, not the leader’s LEO, so a follower can rejoin even on a busy partition.'],
      c: ['tip', 'A follower rejoins once it reaches the HW.'],
      o: { b3: { s: 'good', badge: 'IN ISR', sub: 'LEO 11' }, l3: { c: ['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10'], hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10], dim: [] }, l1: { hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10] }, l2: { hl: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10] }, note: { t: 'AlterPartition: ISR [1,2] → [1,2,3] · HW 11' } }, m: ['[1,2,3]', '11', '11'] },
    { tag: 'CASE', n: 'Monitoring', h: 'Monitoring ISR health',
      p: ['Key metrics: **UnderReplicatedPartitions** (ISR smaller than replicas) per broker, **UnderMinIsrPartitionCount** (ISR below min.insync.replicas: acks=all writes fail), **AtMinIsrPartitionCount** (one more failure blocks writes), and **IsrShrinksPerSec / IsrExpandsPerSec**.', 'A steady flapping of shrink/expand usually means `replica.lag.time.max.ms` is too tight for occasional GC pauses or that a broker is overloaded. A persistent URP count points at a dead or slow broker.'],
      table: [['Metric', 'Alert when'], ['UnderReplicatedPartitions', '> 0 for minutes'], ['UnderMinIsrPartitionCount', '> 0 (writes failing)'], ['OfflinePartitionsCount', '> 0 (no leader)'], ['IsrShrinksPerSec', 'Frequent flapping']],
      c: ['warn', 'URP > 0 for long periods means reduced durability margin: investigate now.'],
      o: { b3: { badge: null }, note: { t: 'kafka-topics --describe --under-replicated-partitions' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: ISR and high watermark',
      table: [['Concept', 'Takeaway'], ['LEO', 'Next offset on a replica'], ['HW', 'Min LEO over ISR; committed boundary'], ['Consumers', 'Read only below HW'], ['ISR', 'Caught up within 30 s'], ['Shrink / expand', 'AlterPartition to controller'], ['Metrics', 'URP, UnderMinIsr, AtMinIsr']],
      c: ['key', 'The ISR decides who counts; the HW decides what is committed and visible.'],
      o: { note: { t: 'Next: acks and min.insync.replicas turn this into producer guarantees.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE LEO, HIGH WATERMARK AND ISR SHRINK', src: `import time

class Partition:
    def __init__(self, replicas, lag_max=30.0):
        self.leo = {r: 0 for r in replicas}
        self.last_caught_up = {r: 0.0 for r in replicas}
        self.leader = replicas[0]
        self.isr = set(replicas)
        self.hw = 0
        self.lag_max = lag_max

    def append(self, n):
        self.leo[self.leader] += n

    def fetch(self, follower, now):
        self.leo[follower] = self.leo[self.leader]          # follower copies everything
        self.last_caught_up[follower] = now
        if follower not in self.isr and self.leo[follower] >= self.hw:
            self.isr.add(follower)                           # expand
        self._advance_hw()

    def check_isr(self, now):
        for r in list(self.isr - {self.leader}):
            if now - self.last_caught_up[r] > self.lag_max:
                self.isr.discard(r)                          # shrink
        self._advance_hw()

    def _advance_hw(self):
        self.hw = min(self.leo[r] for r in self.isr)

p = Partition([1, 2, 3])
p.append(8); p.fetch(2, now=1); p.fetch(3, now=1)
print("HW", p.hw, "ISR", sorted(p.isr))
p.append(3); p.fetch(2, now=40); p.check_isr(now=40)       # b3 silent for 39 s
print("HW", p.hw, "ISR", sorted(p.isr))
p.fetch(3, now=41)
print("HW", p.hw, "ISR", sorted(p.isr))` },
  quiz: [
    ['What is the high watermark?', ['Leader’s LEO', 'Minimum LEO across the ISR', 'Max LEO', 'Last consumer offset'], 1, 'Committed boundary.'],
    ['When does a follower drop out of the ISR?', ['After one slow fetch', 'When it has not caught up for replica.lag.time.max.ms', 'Never', 'On restart only'], 1, 'Default 30 s.'],
    ['Can consumers read offsets above the HW?', ['Yes', 'No', 'Only with acks=0', 'Only on followers'], 1, 'Not committed yet.'],
  ],
},

'acks-min-isr': {
  min: 22, ref: 'KDG ch.7 (Reliable Data Delivery) · Kafka docs: Producer configs (acks), Topic configs (min.insync.replicas) · DEDS ch.4',
  learn: ['Compare acks=0, acks=1 and acks=all in durability and latency', 'Explain why acks=all alone is not enough without min.insync.replicas', 'Predict behaviour when the ISR falls below the minimum', 'Understand flush settings and why Kafka relies on replication over fsync', 'Choose durability settings per topic'],
  met: ['acks', 'min ISR', 'Outcome'],
  nodes: {
    pr: { x: 100, y: 240, l: 'Producer', i: 'user', sub: 'acks=?', w: 150 },
    b1: { x: 400, y: 110, l: 'Leader b1', i: 'server', sub: 'in ISR', w: 180 },
    b2: { x: 700, y: 240, l: 'Follower b2', i: 'server', sub: 'in ISR', w: 180 },
    b3: { x: 400, y: 370, l: 'Follower b3', i: 'server', sub: 'in ISR', w: 180 },
    pc: { k: 'chips', x: 750, y: 90, w: 300, l: 'where the record is', c: ['socket', 'leader page cache', 'b2', 'b3'], mono: true },
    note: { k: 'text', x: 500, y: 480, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'acks', h: 'acks: when is a write acknowledged?',
      p: ['The producer’s `acks` setting decides when the leader responds: **acks=0** – no response at all; **acks=1** – after the leader appends to its log; **acks=all** (or -1) – after all in-sync replicas have it, i.e. it is committed.', 'Since Kafka 3.0 the Java producer defaults to acks=all with idempotence on. librdkafka (confluent-kafka Python) also defaults to acks=all (`-1`).'],
      c: ['key', 'acks=0 fire-and-forget; acks=1 leader only; acks=all committed on the ISR.'],
      show: ['pr', 'b1', 'b2', 'b3', 'pc', 'note'], o: { note: { t: 'acks=0 | 1 | all — chooses the durability/latency point' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'acks=0', h: 'acks=0: fire and forget',
      p: ['With acks=0 the producer considers the record sent once it is written to the socket. It never learns of errors: if the leader is down, the topic does not exist or the batch is rejected, the data is silently lost. Retries do nothing because there is no response to retry on.', 'It gives the lowest latency and highest throughput; it suits metrics or logs where losing a few records is acceptable.'],
      c: ['warn', 'acks=0: no error reporting at all; losses are silent.'],
      f: [['pr', 'b1', 'warn', 'send, no reply']], o: { pr: { sub: 'acks=0' }, pc: { hl: [0] }, note: { t: 'Acknowledged when bytes are in the socket buffer' } }, m: ['0', '–', 'may lose'] },
    { tag: 'CONCEPT', n: 'acks=1', h: 'acks=1: the leader has it',
      p: ['The leader responds after appending to its log (page cache, not necessarily disk). If the leader then crashes before followers fetch the record, and a follower becomes leader, the record is **lost** even though the producer was told it succeeded.', 'This window is usually milliseconds, but it is real: broker crashes, kernel panics and zone failures happen.'],
      c: ['warn', 'acks=1 loses acknowledged writes if the leader dies before replication.'],
      f: [['pr', 'b1', 'acc2', 'produce'], ['b1', 'pr', 'good', 'ack']], o: { pr: { sub: 'acks=1' }, pc: { hl: [1] }, note: { t: 'Ack after leader append → leader crashes → b2 leader without the record' } }, m: ['1', '–', '!loss window'] },
    { tag: 'CONCEPT', n: 'acks=all', h: 'acks=all: committed before acknowledged',
      p: ['With acks=all the leader parks the request in purgatory until the high watermark covers the batch: every ISR member has it. Only then does the producer get success. A clean leader election always picks an ISR member, so the record survives any single failover.', 'Latency is higher: one follower fetch round trip plus the slowest in-sync follower’s pace.'],
      c: ['key', 'acks=all ⇒ acknowledged writes are on every in-sync replica.'],
      f: [['pr', 'b1', 'acc2', 'produce'], ['b2', 'b1', 'good', 'fetch'], ['b3', 'b1', 'good', 'fetch'], ['b1', 'pr', 'good', 'ack (HW covers)']], o: { pr: { sub: 'acks=all' }, pc: { hl: [1, 2, 3] }, note: { t: 'Ack after HW ≥ batch end offset' } }, m: ['all', '1', 'committed'] },
    { tag: 'THEORY', n: 'The ISR trap', h: 'Theory: “all” means all of the current ISR',
      p: ['acks=all waits for the **current ISR**, which can shrink. If b2 and b3 both fall out, the ISR is just [b1], and acks=all is acknowledged after the leader alone has the record: **no better than acks=1**. If b1 then fails, the record is gone.', 'This is why acks=all must be combined with a floor on the ISR size.'],
      c: ['warn', 'With ISR = [leader], acks=all degrades silently to acks=1.'],
      o: { b2: { s: 'bad', badge: 'OUT' }, b3: { s: 'bad', badge: 'OUT' }, pc: { hl: [1] }, note: { t: 'ISR [1] · acks=all acknowledged with one copy' } }, f: [['pr', 'b1', 'acc2', 'produce'], ['b1', 'pr', 'warn', 'ack (ISR=1)']], m: ['all', '1', '!1 copy'] },
    { tag: 'CONCEPT', n: 'min.insync.replicas', h: 'min.insync.replicas sets the floor',
      p: ['`min.insync.replicas` (topic or broker config, default 1) is the minimum ISR size for accepting acks=all writes. With RF 3 and min ISR 2, if the ISR shrinks to 1, the leader rejects acks=all produce with **NOT_ENOUGH_REPLICAS** (or NOT_ENOUGH_REPLICAS_AFTER_APPEND).', 'The producer retries (retriable error) until the ISR recovers or `delivery.timeout.ms` expires. Writes stall, but no acknowledged write can be lost to a single failure.'],
      c: ['key', 'RF 3 + min ISR 2 + acks=all: every acknowledged write is on at least 2 brokers.'],
      o: { b1: { s: 'warn', badge: 'REJECTS' }, note: { t: 'Produce → NOT_ENOUGH_REPLICAS (ISR 1 < min 2) · producer retries' } }, f: [['pr', 'b1', 'acc2', 'produce'], ['b1', 'pr', 'bad', 'NOT_ENOUGH_REPLICAS']], m: ['all', '2', '!rejected'] },
    { tag: 'TRADE-OFF', n: 'Availability vs durability', h: 'Trade-off: availability vs durability',
      p: ['min ISR is a dial between availability and durability. With RF 3: **min ISR 1** keeps writing with any one replica (most available, risk of loss). **min ISR 2** survives one broker loss without stopping writes, and never acknowledges with fewer than 2 copies. **min ISR 3** stops writes on any single broker failure or restart.', 'acks=0 and acks=1 producers ignore min ISR; it only affects acks=all.'],
      table: [['RF / min ISR', 'Writable with', 'Ack’d copies ≥'], ['3 / 1', '1 replica', '1'], ['3 / 2', '2 replicas', '2'], ['3 / 3', '3 replicas', '3 (no maintenance slack)'], ['5 / 3', '3 replicas', '3']],
      c: ['tip', 'Rule of thumb: min ISR = RF − 1, never equal to RF.'],
      o: { b2: { s: 'good', badge: null }, b3: { s: '', badge: null }, b1: { s: 'good', badge: null }, note: { t: 'RF 3 / min ISR 2 → writable through one failure' } }, m: ['all', '2', 'ok'] },
    { tag: 'THEORY', n: 'fsync', h: 'Theory: replication instead of fsync',
      p: ['Kafka acknowledges writes once they are in the **page cache** of the replicas; it does not fsync each write by default (`log.flush.interval.messages` and `.ms` are effectively infinite). Durability comes from having copies on several machines, which rarely all lose power at once, not from per-write disk flushes.', 'A correlated failure (whole zone power loss) could lose recent writes on all replicas. Rack-aware placement makes that unlikely; forcing flush on every write would cost a large share of throughput.'],
      c: ['tip', 'Kafka’s durability = multiple replicas in different failure domains, not fsync.'],
      o: { pc: { hl: [1, 2, 3] }, note: { t: 'Data in page cache on 3 brokers in 3 zones; OS flushes in the background' } } },
    { tag: 'CASE', n: 'Per topic', h: 'Case: choosing settings per topic',
      p: ['**Payments** topic: RF 3, min ISR 2, producer acks=all with idempotence, `unclean.leader.election.enable=false`. **Clickstream**: RF 3, min ISR 1 or 2, producer acks=1 for latency. **Debug logs**: RF 2, acks=0.', 'The producer’s acks and the topic’s min ISR are set in different places: make sure teams know both. A durable topic config is useless if the producer uses acks=1.'],
      table: [['Topic', 'RF', 'min ISR', 'acks'], ['payments', '3', '2', 'all'], ['clickstream', '3', '2', '1'], ['debug-logs', '2', '1', '0']],
      c: ['key', 'Durability is end to end: topic RF + min ISR and producer acks together.'],
      o: { note: { t: 'kafka-configs --alter --entity-type topics --entity-name payments --add-config min.insync.replicas=2' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: acks and min.insync.replicas',
      table: [['Setting', 'Effect'], ['acks=0', 'No acknowledgement, silent loss'], ['acks=1', 'Leader has it; loss on leader crash'], ['acks=all', 'Committed on current ISR'], ['min.insync.replicas', 'Floor on ISR for acks=all'], ['NOT_ENOUGH_REPLICAS', 'Writes refused below floor'], ['fsync', 'Not per write; replication provides durability']],
      c: ['key', 'acks=all + min.insync.replicas=2 + RF 3 + rack awareness: acknowledged data survives a broker or zone loss.'],
      o: { note: { t: 'Next: leader epochs and how replicas agree on the log after failures.' } } },
  ],
  code: { title: 'PYTHON · DURABLE PRODUCER WITH acks=all AND NOT_ENOUGH_REPLICAS HANDLING', src: `from confluent_kafka import Producer, KafkaError

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",                    # wait for the ISR
    "enable.idempotence": True,       # no duplicates on retry (librdkafka default is False)
    "delivery.timeout.ms": 120000,    # total time to keep retrying a record
})

def on_delivery(err, msg):
    if err is None:
        print(f"committed {msg.topic()}-{msg.partition()}@{msg.offset()}")
    elif err.code() in (KafkaError.NOT_ENOUGH_REPLICAS, KafkaError.NOT_ENOUGH_REPLICAS_AFTER_APPEND):
        # only seen if retries were exhausted within delivery.timeout.ms
        print("ISR below min.insync.replicas for too long:", err)
    else:
        print("failed:", err)

for i in range(3):
    producer.produce("payments", key=f"acct-{i}", value=b'{"amount": 10}', on_delivery=on_delivery)
producer.flush(30)

# Java: props.put(ProducerConfig.ACKS_CONFIG, "all");  // default since 3.0
#       catch NotEnoughReplicasException in the callback (retriable)` },
  quiz: [
    ['With ISR = [leader] only, acks=all behaves like…', ['acks=0', 'acks=1', 'Transactions', 'It always fails'], 1, 'Unless min ISR blocks it.'],
    ['RF 3, min ISR 2, two brokers down. acks=all writes?', ['Succeed', 'Rejected with NOT_ENOUGH_REPLICAS', 'Silently lost', 'Go to another partition'], 1, 'ISR 1 < 2.'],
    ['Does min.insync.replicas affect acks=1 producers?', ['Yes', 'No', 'Only for transactions', 'Only for compacted topics'], 1, 'Only acks=all.'],
  ],
},

'leader-epochs': {
  min: 22, ref: 'KIP-101 (leader epoch for truncation), KIP-279 (divergence fix), KIP-320 (consumer fencing with epochs) · KDG ch.6 · DDIA ch.5, ch.9',
  learn: ['Explain why truncating to the high watermark could lose or diverge data', 'Describe the leader epoch cache (leader-epoch-checkpoint)', 'Follow epoch-based truncation with OffsetsForLeaderEpoch and diverging epochs in Fetch', 'Understand how clients use leader epochs to detect stale metadata and truncation', 'Relate leader epochs to Raft terms'],
  met: ['Leader epoch', 'Leader', 'Logs match'],
  nodes: {
    a: { x: 150, y: 140, l: 'Replica A', i: 'server', w: 170 },
    b: { x: 150, y: 330, l: 'Replica B', i: 'server', w: 170 },
    la: { k: 'chips', x: 580, y: 140, w: 560, l: 'A log (offset:epoch)', c: ['0:1', '1:1', '2:1', '3:1'], mono: true },
    lb: { k: 'chips', x: 580, y: 330, w: 560, l: 'B log (offset:epoch)', c: ['0:1', '1:1', '2:1'], mono: true },
    cache: { k: 'text', x: 500, y: 235, w: 560, l: 'leader-epoch-checkpoint', t: '—' },
    note: { k: 'text', x: 500, y: 460, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two replicas', h: 'Two replicas, slightly out of step',
      p: ['Partition with replicas A (leader) and B, both in the ISR, min ISR 1 for this example. A has offsets 0–3; B has fetched 0–2. Every record batch carries the **leader epoch** of the leader that wrote it: here epoch 1.', 'The leader epoch is a counter that the controller increments every time the partition’s leader changes. It is Kafka’s version of a Raft term.'],
      c: ['key', 'Leader epoch = generation number of the partition’s leadership, stamped in every batch.'],
      show: ['a', 'b', 'la', 'lb', 'note'], o: { a: { s: 'good', badge: 'LEADER e1', sub: 'LEO 4 · HW 3' }, b: { sub: 'LEO 3 · HW 2' }, note: { t: 'B’s HW lags: it learns HW 3 only on its next fetch response' } }, m: ['1', 'A', 'no'] },
    { tag: 'CONCEPT', n: 'Old approach', h: 'Before KIP-101: truncate to the high watermark',
      p: ['Originally a restarting follower **truncated its log to its own high watermark** and then fetched from the leader, assuming everything above its HW might be uncommitted. But the follower’s HW lags the leader’s by one round trip.', 'This caused two known anomalies on double failures: **data loss** (a committed record truncated away) and **log divergence** (two replicas holding different records at the same offset).'],
      c: ['warn', 'HW-based truncation used a lagging HW, so it could throw away committed data.'],
      o: { note: { t: 'Old rule: on restart, truncate to local HW, then fetch' } } },
    { tag: 'CASE', n: 'Loss scenario', h: 'Anomaly: losing a committed record',
      p: ['B restarts while its HW is still 2 (it fetched offset 2 but had not yet learned HW 3). Old rule: B truncates its log to its HW 2, keeping offsets 0–1 and dropping offset 2. Then A crashes before B refetches. B becomes leader with only offsets 0–1.', 'A comes back as follower, sees leader B’s HW, and truncates too. **Offset 2, which was committed** (both had it and A had advanced the HW), is lost on every replica.'],
      c: ['warn', 'Truncating to a stale HW + a second failure = committed data lost.'],
      o: { lb: { c: ['0:1', '1:1'], hl: [], bad: [] }, a: { s: 'bad', badge: 'CRASHED' }, b: { s: 'warn', badge: 'LEADER e2', sub: 'truncated to HW 2' }, la: { dim: [0, 1, 2, 3] }, note: { t: 'B truncated to its stale HW 2, A crashed → committed offset 2 lost' } }, m: ['2', 'B', '!lost'] },
    { tag: 'CONCEPT', n: 'Epoch cache', h: 'The leader epoch cache',
      p: ['Since KIP-101 each replica keeps a small **leader epoch cache**, persisted in `leader-epoch-checkpoint` in the partition directory: a list of (epoch, start offset) pairs saying at which offset each epoch’s leader began writing.', 'For example `[(1, 0), (2, 4), (3, 9)]`: epoch 1 wrote from offset 0, epoch 2 from offset 4, epoch 3 from offset 9. From this, a replica can answer: “where did epoch N end?” – the start offset of the next epoch.'],
      c: ['key', 'Epoch cache: (epoch → start offset); end of epoch N = start of the next epoch.'],
      add: ['cache'], o: { a: { s: 'good', badge: 'LEADER e1', sub: 'LEO 4' }, b: { s: '', badge: null, sub: 'LEO 3' }, la: { c: ['0:1', '1:1', '2:1', '3:1'], dim: [] }, lb: { c: ['0:1', '1:1', '2:1'] }, cache: { t: 'A: [(epoch 1, start 0)] · B: [(epoch 1, start 0)]' }, note: { t: 'Epoch cache instead of HW for truncation decisions' } }, m: ['1', 'A', '–'] },
    { tag: 'CONCEPT', n: 'Epoch truncation', h: 'Truncating by epoch instead of HW',
      p: ['With epochs, a restarting follower does **not** truncate to its HW. It asks the leader: “what is the end offset of epoch 1 (my latest epoch)?” using `OffsetsForLeaderEpoch` (since 2.7 this is folded into Fetch as a **diverging epoch** response).', 'The leader answers with its end offset for that epoch. The follower truncates only records **above** that offset that it has and the leader does not. In the loss scenario, B keeps offset 2, because the leader’s epoch 1 extends to offset 4.'],
      c: ['key', 'Follower truncates to min(its LEO, leader’s end offset for its last epoch): never below what the leader has.'],
      f: [['b', 'a', 'acc2', 'end offset of epoch 1?'], ['a', 'b', 'good', 'epoch 1 ends at 4']], o: { note: { t: 'B LEO 3 ≤ 4 → no truncation, fetch from 3' } } },
    { tag: 'CASE', n: 'Divergence', h: 'Anomaly fixed: divergent logs',
      p: ['Now a harder case. A (leader, epoch 1) wrote offset 3 but B did not get it; both crash. B restarts first and becomes leader with **epoch 2**, writing a new record at offset 3. A restarts as follower: its offset 3 (epoch 1) differs from B’s offset 3 (epoch 2).', 'A asks the end offset of epoch 1. Leader B says epoch 1 ended at **3** (epoch 2 started at 3). A truncates offset 3 and fetches B’s version. Logs match again: no divergence.'],
      c: ['key', 'Epoch boundaries reveal exactly where logs diverged; the follower truncates there.'],
      o: { a: { s: '', badge: 'FOLLOWER', sub: 'truncate from 3' }, b: { s: 'good', badge: 'LEADER e2' }, la: { c: ['0:1', '1:1', '2:1', '3:1'], bad: [3] }, lb: { c: ['0:1', '1:1', '2:1', '3:2'], hl: [3] }, cache: { t: 'B (leader): [(1, 0), (2, 3)] → epoch 1 ends at 3' }, note: { t: 'A drops 3:1, fetches 3:2 → logs identical' } }, f: [['a', 'b', 'acc2', 'end of epoch 1?'], ['b', 'a', 'warn', '3']], m: ['2', 'B', 'fixing'] },
    { tag: 'CONCEPT', n: 'Logs match', h: 'After truncation the logs match',
      p: ['A truncates to offset 3 and fetches from there. Both logs are now `0:1, 1:1, 2:1, 3:2`, and their epoch caches agree: `[(1, 0), (2, 3)]`.', 'This is the **log matching** property from Raft: if two replicas have a record with the same offset and epoch, their logs are identical up to that point. A’s discarded record at 3 was never committed (B did not have it), so no acknowledged acks=all write is lost.'],
      c: ['key', 'Same (offset, epoch) ⇒ identical prefix; only uncommitted records are discarded.'],
      o: { la: { c: ['0:1', '1:1', '2:1', '3:2'], bad: [], hl: [3] }, a: { s: 'good', badge: 'FOLLOWER', sub: 'in sync' }, cache: { t: 'A and B: [(1, 0), (2, 3)]' }, note: { t: 'Logs match' } }, m: ['2', 'B', 'yes'] },
    { tag: 'CONCEPT', n: 'Clients', h: 'Clients use epochs too (KIP-320)',
      p: ['Consumers include the **current leader epoch** in fetch requests. If a broker has a newer epoch, it returns `FENCED_LEADER_EPOCH` and the client refreshes metadata; if the client has a newer epoch than a stale broker, it gets `UNKNOWN_LEADER_EPOCH` and retries.', 'After a leader change, a consumer can also validate its position: it asks for the end offset of the epoch of its last consumed record. If its position is past that (it read records that were later truncated), it detects **log truncation** and resets according to `auto.offset.reset` instead of silently skipping.'],
      c: ['tip', 'Epochs in client requests prevent talking to stale leaders and reveal truncation.'],
      o: { note: { t: 'Fetch(currentLeaderEpoch 2) · position validation via OffsetForLeaderEpoch' } } },
    { tag: 'THEORY', n: 'Raft parallel', h: 'Theory: leader epochs and Raft terms',
      p: ['Leader epochs play the role of Raft **terms**: one leader per epoch, epochs only increase, and each record is tagged with the epoch it was written in. Truncation by epoch boundary is Raft’s “find the last matching entry and overwrite the rest”.', 'The difference: in partition replication the controller chooses leaders (from the ISR) rather than a vote among replicas, and commitment is “all ISR” rather than “majority”. KRaft’s metadata log uses the same epoch mechanism with majority voting.'],
      table: [['Raft', 'Kafka partition'], ['Term', 'Leader epoch'], ['Vote among replicas', 'Controller picks from ISR'], ['Majority commit', 'All of ISR (≥ min ISR)'], ['AppendEntries consistency check', 'Diverging epoch in Fetch']],
      c: ['key', 'Kafka replication = Raft-like log, ISR-based commit, controller-driven election.'],
      o: { note: { t: 'Same idea, different commit rule.' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: leader epochs',
      table: [['Concept', 'Takeaway'], ['Leader epoch', 'Increments on each leader change; stamped in batches'], ['Old truncation', 'To stale HW: loss and divergence'], ['Epoch cache', 'leader-epoch-checkpoint: (epoch, start offset)'], ['Truncation', 'To leader’s end offset for follower’s last epoch'], ['Clients', 'FENCED_LEADER_EPOCH, truncation detection']],
      c: ['key', 'Epochs let replicas find exactly where their logs diverge, so only uncommitted data is ever discarded.'],
      o: { note: { t: 'Next: what happens if every in-sync replica is lost — unclean leader election.' } } },
  ],
  code: { title: 'PYTHON · EPOCH-BASED TRUNCATION (KIP-101) ON TWO LOGS', src: `def epoch_cache(log):
    """log: list of epochs by offset -> [(epoch, start_offset)]"""
    cache = []
    for offset, epoch in enumerate(log):
        if not cache or cache[-1][0] != epoch:
            cache.append((epoch, offset))
    return cache

def end_offset_for_epoch(leader_log, epoch):
    """Leader answers: where did 'epoch' end? (start of next higher epoch, or LEO)."""
    cache = epoch_cache(leader_log)
    for e, start in cache:
        if e > epoch:
            return start                     # next epoch began here
    return len(leader_log)                   # epoch is the leader's latest: its LEO

def follower_truncate(follower_log, leader_log):
    last_epoch = follower_log[-1]
    end = end_offset_for_epoch(leader_log, last_epoch)
    keep = min(len(follower_log), end)
    return follower_log[:keep]

leader_b = [1, 1, 1, 2]          # B became leader in epoch 2 and wrote offset 3
follower_a = [1, 1, 1, 1]        # A had written offset 3 in epoch 1 (never replicated)
truncated = follower_truncate(follower_a, leader_b)
print("A after truncation:", truncated, "-> then fetches", leader_b[len(truncated):])
print("B epoch cache:", epoch_cache(leader_b))` },
  quiz: [
    ['When does the leader epoch increase?', ['Every record', 'Every leader change', 'Every hour', 'On consumer rebalance'], 1, 'Like a Raft term.'],
    ['Why was truncating to the follower’s HW unsafe?', ['Too slow', 'The follower’s HW lags, so it could discard committed records', 'It wasted disk', 'It broke compression'], 1, 'KIP-101.'],
    ['Where is the epoch cache stored?', ['ZooKeeper', 'leader-epoch-checkpoint in the partition directory', '__consumer_offsets', 'Producer memory'], 1, '(epoch, start offset) pairs.'],
  ],
},

'unclean-election': {
  min: 20, ref: 'KDG ch.7 (unclean leader election) · Kafka docs: unclean.leader.election.enable · KIP-704, KIP-966 (Eligible Leader Replicas) · DDIA ch.5',
  learn: ['Explain clean vs unclean leader election', 'Predict data loss and consumer effects of an unclean election', 'Recover an offline partition safely', 'Understand Eligible Leader Replicas (KIP-966) and ISR-empty edge cases', 'Choose availability or consistency per topic'],
  met: ['ISR', 'Leader', 'Data lost'],
  nodes: {
    b1: { x: 180, y: 140, l: 'Broker 1', i: 'server', w: 180 },
    b2: { x: 500, y: 140, l: 'Broker 2', i: 'server', w: 180 },
    b3: { x: 820, y: 140, l: 'Broker 3', i: 'server', w: 180 },
    l1: { k: 'chips', x: 180, y: 280, w: 250, l: 'log b1', c: ['…', '997', '998', '999', '1000'], mono: true },
    l2: { k: 'chips', x: 500, y: 280, w: 250, l: 'log b2', c: ['…', '997', '998', '999', '1000'], mono: true },
    l3: { k: 'chips', x: 820, y: 280, w: 250, l: 'log b3', c: ['…', '940'], mono: true },
    ctl: { x: 500, y: 390, l: 'Controller', i: 'flag', sub: 'leader election', w: 190 },
    note: { k: 'text', x: 500, y: 480, w: 640, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'State', h: 'A partition with a lagging replica',
      p: ['RF 3. Brokers 1 (leader) and 2 are in the ISR with offsets up to 1,000. Broker 3 fell behind at offset 940 and was removed from the ISR. Committed data goes to offset 1,000 (HW 1,001).', 'Everything is still fine: writes continue with ISR [1, 2], which meets min.insync.replicas 2.'],
      c: ['key', 'ISR [1, 2]; out-of-sync replica 3 is 60 records behind.'],
      show: ['b1', 'b2', 'b3', 'l1', 'l2', 'l3', 'ctl', 'note'], o: { b1: { s: 'good', badge: 'LEADER' }, b3: { s: 'warn', badge: 'OUT OF ISR' }, note: { t: 'ISR [1,2] · HW 1,001 · b3 LEO 941' } }, m: ['[1,2]', 'b1', '0'] },
    { tag: 'CONCEPT', n: 'Clean election', h: 'Clean election: pick from the ISR',
      p: ['If broker 1 fails, the controller picks a new leader **from the ISR**: broker 2. It has every committed record, so nothing acknowledged is lost. This is a **clean** leader election and the normal case.', 'The ISR stored in metadata shrinks to [2]; with min ISR 2 acks=all writes pause until another replica catches up, but data is safe.'],
      c: ['key', 'Clean election = new leader from the ISR = no committed data lost.'],
      o: { b1: { s: 'bad', badge: 'DOWN' }, b2: { s: 'good', badge: 'LEADER' }, note: { t: 'Leader 1 → 2 (from ISR) · ISR [2]' } }, f: [['ctl', 'b2', 'good', 'elect']], m: ['[2]', 'b2', '0'] },
    { tag: 'CONCEPT', n: 'ISR empty', h: 'When every in-sync replica is gone',
      p: ['Now broker 2 also fails. The last ISR member is down; the only live replica is broker 3, which is **out of sync** (offset 940). The controller cannot elect a clean leader.', 'With `unclean.leader.election.enable=false` (the default since 0.11), the partition goes **offline**: no leader, no reads, no writes. It waits for broker 1 or 2 to come back. `OfflinePartitionsCount` rises.'],
      c: ['warn', 'All ISR replicas down + unclean disabled ⇒ partition offline until one returns.'],
      o: { b2: { s: 'bad', badge: 'DOWN' }, ctl: { s: 'warn', badge: 'NO LEADER' }, note: { t: 'Offline: producers get errors, consumers stall' } }, f: [], m: ['[2] (down)', '!none', '0'] },
    { tag: 'CONCEPT', n: 'Unclean', h: 'Unclean election: availability over data',
      p: ['If the topic has `unclean.leader.election.enable=true`, the controller instead elects **broker 3**, the out-of-sync replica, as leader. The partition is available again immediately.', 'But broker 3 only has offsets up to 940. Offsets 941–1,000 were **committed and acknowledged** to acks=all producers, and maybe consumed, yet the new leader does not have them.'],
      c: ['warn', 'Unclean election restores availability by accepting the loss of committed records.'],
      o: { b3: { s: 'good', badge: 'LEADER (unclean)' }, ctl: { s: '', badge: null }, l3: { hl: [1] }, note: { t: 'b3 leader with LEO 941 · 60 committed records gone from the live log' } }, f: [['ctl', 'b3', 'warn', 'unclean elect']], m: ['[3]', 'b3', '!60'] },
    { tag: 'CONCEPT', n: 'Overwrite', h: 'New writes reuse the lost offsets',
      p: ['Producers resume writing to broker 3, which assigns offsets **941, 942…** to new records. When brokers 1 and 2 return, they follow the new leader and **truncate** their offsets 941–1,000 (epoch-based truncation), then copy broker 3’s log.', 'Offsets 941–1,000 now refer to different records than before. Consumers that had read the old ones may have positions inside or past the overwritten range.'],
      c: ['warn', 'After an unclean election, the same offsets can refer to different data.'],
      o: { b1: { s: '', badge: 'FOLLOWER' }, b2: { s: '', badge: 'FOLLOWER' }, l1: { c: ['…', '940', '941*', '942*'], bad: [] }, l2: { c: ['…', '940', '941*', '942*'] }, l3: { c: ['…', '940', '941*', '942*'], hl: [2, 3] }, note: { t: 'b1, b2 truncate 941–1000 and copy b3’s new 941*, 942*' } }, f: [['b1', 'b3', 'acc2', 'fetch'], ['b2', 'b3', 'acc2', 'fetch']], m: ['[3,1,2]', 'b3', '!60'] },
    { tag: 'CASE', n: 'Consumer effects', h: 'What consumers see',
      p: ['A consumer that had committed offset 1,001 now asks for 1,001 but the new log ends at, say, 960: its position is beyond the log end. With epoch validation (KIP-320) it detects **truncation**; it resets per `auto.offset.reset` (latest skips new 941–960; earliest replays everything) or throws `LogTruncationException`.', 'A consumer at 950 simply continues, reading new records at 950+ but having already processed the old 941–949: its derived state mixes two histories.'],
      c: ['warn', 'Downstream systems may hold data that Kafka no longer has, and may skip new data.'],
      o: { note: { t: 'Consumer position 1,001 > new LEO 960 → truncation detected → reset' } } },
    { tag: 'CONCEPT', n: 'Recovery', h: 'Recovering an offline partition safely',
      p: ['The safe path: bring back a broker that was in the ISR (fix disk, restart). Once broker 1 or 2 rejoins, the controller elects it cleanly, and other replicas catch up.', 'If the ISR brokers are lost forever, you can trigger an unclean election for just that partition: `kafka-leader-election.sh --election-type UNCLEAN --topic orders --partition 3`, accepting the loss knowingly. Topic-level `unclean.leader.election.enable` can also be set temporarily.'],
      c: ['tip', 'Prefer restoring an ISR member; use a targeted UNCLEAN election only as a deliberate last resort.'],
      o: { note: { t: 'kafka-leader-election.sh --bootstrap-server b:9092 --election-type UNCLEAN --topic orders --partition 3' } } },
    { tag: 'THEORY', n: 'ELR', h: 'Theory: Eligible Leader Replicas (KIP-966)',
      p: ['A subtle problem remained: the ISR can shrink to a single replica (when others are slow), and if that last replica then crashes and loses its unflushed page cache, even a “clean” election may lose data. **KIP-966** adds **Eligible Leader Replicas (ELR)**: replicas that were removed from the ISR while the ISR was at or below min.insync.replicas but are guaranteed to have all committed data up to the HW.', 'With ELR (KRaft only; preview in 4.0, with later releases moving toward enabling it by default), the high watermark only advances while the ISR has at least min.insync.replicas members, and replicas that drop out in that state are tracked in an ELR set. If the ISR empties, the controller can elect an ELR member without losing committed data, instead of choosing between going offline and an unclean election.'],
      c: ['tip', 'ELR tightens clean election so that data is not lost when the last ISR member crashes.'],
      o: { note: { t: 'ELR: replicas that left the ISR below min ISR but still hold all committed data' } } },
    { tag: 'TRADE-OFF', n: 'Choose', h: 'Trade-off: consistency or availability',
      p: ['Unclean election is the CAP trade-off made explicit. **Disabled** (default): consistency; a partition can be offline until an ISR replica returns. **Enabled**: availability; acknowledged data can be lost and offsets reused.', 'Enable it only for topics where availability matters more than completeness, such as metrics or logs, and where consumers tolerate gaps. Keep it disabled for anything financial, transactional or used as a system of record.'],
      table: [['', 'unclean=false', 'unclean=true'], ['All ISR down', 'Offline until one returns', 'Out-of-sync replica leads'], ['Committed data', 'Preserved', 'May be lost'], ['Offsets', 'Stable', 'May be reused'], ['Use for', 'Payments, orders, CDC', 'Metrics, logs']],
      c: ['key', 'Default false is right for most data; opt in per topic, knowingly.'],
      o: { note: { t: 'kafka-configs --entity-type topics --entity-name app-metrics --add-config unclean.leader.election.enable=true' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: unclean leader election',
      table: [['Concept', 'Takeaway'], ['Clean election', 'Leader from ISR, no loss'], ['ISR all down', 'Offline (default)'], ['Unclean election', 'Out-of-sync leader, committed data lost'], ['After unclean', 'Truncation, offsets reused, consumers reset'], ['Recovery', 'Restore ISR member; UNCLEAN election deliberately'], ['ELR', 'Safer clean elections (KIP-966)']],
      c: ['key', 'Module 04 complete: replicas, ISR and HW, acks with min ISR, leader epochs, and when Kafka chooses availability over data.'],
      o: { note: { t: 'Next module: the producer in depth.' } } },
  ],
  code: { title: 'PYTHON · AUDIT TOPICS FOR UNCLEAN ELECTION AND ISR RISK (AdminClient)', src: `from confluent_kafka.admin import AdminClient, ConfigResource

admin = AdminClient({"bootstrap.servers": "localhost:9092"})
md = admin.list_topics(timeout=10)

topics = [t for t in md.topics if not t.startswith("__")]
resources = [ConfigResource(ConfigResource.Type.TOPIC, t) for t in topics]
configs = {r.name: f.result() for r, f in admin.describe_configs(resources).items()}

for t in sorted(topics):
    cfg = configs[t]
    unclean = cfg["unclean.leader.election.enable"].value == "true"
    min_isr = int(cfg["min.insync.replicas"].value)
    parts = md.topics[t].partitions.values()
    rf = len(next(iter(parts)).replicas) if parts else 0
    offline = sum(1 for p in parts if p.leader == -1)
    at_risk = sum(1 for p in parts if len(p.isrs) <= min_isr)
    flags = []
    if unclean: flags.append("UNCLEAN ENABLED")
    if min_isr >= rf: flags.append("min ISR >= RF")
    if offline: flags.append(f"{offline} offline")
    if at_risk: flags.append(f"{at_risk} at/below min ISR")
    print(f"{t}: RF {rf} minISR {min_isr} {'; '.join(flags) or 'ok'}")` },
  quiz: [
    ['What is a clean leader election?', ['Any replica becomes leader', 'A new leader chosen from the ISR', 'Electing the controller', 'A forced election'], 1, 'No loss.'],
    ['Default for unclean.leader.election.enable?', ['true', 'false', 'Depends on RF', 'Not configurable'], 1, 'Since 0.11.'],
    ['What can happen to offsets after an unclean election?', ['Nothing', 'Offsets can be reused for different records', 'They reset to 0', 'They double'], 1, 'Truncation.'],
  ],
},
};
