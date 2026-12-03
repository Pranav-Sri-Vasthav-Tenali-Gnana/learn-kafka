// Module 03 · Controllers & KRaft (KDG ch.6, KIP-500/595/631). Original text; books cited as further reading.
export default {
'controller': {
  min: 16, ref: 'KDG ch.6 (The Controller) · Docs: Operations §6 (Controlled shutdown, Balancing leadership)',
  learn: ['List what the controller is responsible for', 'Follow a broker failure from detection to new leaders', 'Explain how metadata changes reach every broker', 'Understand controlled shutdown and preferred leader election', 'Know why one active controller (with standbys) is the design'],
  met: ['Active controller', 'Leaders on b2', 'Metadata version'],
  nodes: {
    ctl: { x: 500, y: 90, l: 'Active controller', i: 'flag', sub: 'node 3001', w: 200 },
    b1: { x: 200, y: 300, l: 'Broker 1', i: 'server', sub: 'leads p0, p3', w: 170 },
    b2: { x: 500, y: 300, l: 'Broker 2', i: 'server', sub: 'leads p1, p4', w: 170 },
    b3: { x: 800, y: 300, l: 'Broker 3', i: 'server', sub: 'leads p2, p5', w: 170 },
    admin: { x: 140, y: 90, l: 'Admin client', i: 'code', sub: 'CreateTopics', w: 170 },
    note: { k: 'text', x: 500, y: 450, w: 520, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'One brain', h: 'One active controller makes cluster decisions',
      p: ['Brokers serve data, but somebody must decide **cluster-wide facts**: which brokers are alive, which topics and partitions exist, where each replica lives, who leads each partition and who is in its ISR, and every config. In Kafka that is the **controller**. Exactly one controller is **active** at a time; others stand by to take over.', 'Having a single decision-maker keeps metadata consistent: two components electing different leaders for one partition would split the log.'],
      c: ['key', 'The active controller owns cluster metadata and every leadership decision.'],
      show: ['ctl', 'b1', 'b2', 'b3', 'note'], f: [['ctl', 'b1', 'dim', ''], ['ctl', 'b2', 'dim', ''], ['ctl', 'b3', 'dim', '']], o: { ctl: { s: 'good', badge: 'ACTIVE' }, note: { t: 'Controller decides; brokers apply and serve' } }, m: ['3001', '2', 'v100'] },
    { tag: 'CONCEPT', n: 'Responsibilities', h: 'What the controller does',
      p: ['**Broker membership**: registration, heartbeats, fencing brokers that stop responding. **Topic and partition lifecycle**: create, delete, add partitions, assign replicas (rack-aware). **Leader election** when a leader dies or shuts down, and **preferred leader election** to rebalance. **ISR changes**: partition leaders request ISR shrink/expand (`AlterPartition`) and the controller commits them. **Partition reassignment**, **configs**, **ACLs**, quotas, feature levels and SCRAM credentials.', 'It never handles produce or fetch traffic; it only manages metadata, so one controller can run a large cluster.'],
      table: [['Area', 'Examples'], ['Membership', 'register, heartbeat, fence'], ['Topics', 'create, delete, add partitions'], ['Leadership', 'elect leaders, preferred election'], ['ISR', 'commit AlterPartition requests'], ['Admin', 'reassignments, configs, ACLs, quotas']],
      c: ['tip', 'Controller = metadata management only; it is never in the data path.'],
      add: ['admin'], f: [['admin', 'ctl', 'acc2', 'CreateTopics']], o: { note: { t: 'CreateTopics(orders, 6 partitions, RF 3) → controller assigns replicas and leaders' } } },
    { tag: 'CONCEPT', n: 'Propagation', h: 'How brokers learn about changes',
      p: ['Every change is recorded as a new **metadata version**. In KRaft, the controller appends records (for example `TopicRecord`, `PartitionRecord`, `PartitionChangeRecord`) to the replicated metadata log, and every broker **fetches** that log and applies the records to its in-memory metadata image. A broker that sees “you are now leader of orders-1 at epoch 8” starts accepting writes for it.', 'In the ZooKeeper era the controller instead **pushed** `LeaderAndIsr` and `UpdateMetadata` requests to every broker, which was slow and error-prone at scale (next lesson).'],
      c: ['key', 'KRaft: metadata changes are log records; brokers fetch and apply them in order.'],
      f: [['b1', 'ctl', 'acc2', 'fetch metadata'], ['b2', 'ctl', 'acc2', ''], ['b3', 'ctl', 'acc2', '']], o: { note: { t: 'PartitionRecord(orders-0, replicas [1,2,3], leader 1, epoch 0) → applied by all brokers' } }, m: ['3001', '2', '+v101'] },
    { tag: 'PROBLEM', n: 'Broker dies', h: 'A broker stops heartbeating',
      p: ['Brokers send a heartbeat to the controller every `broker.heartbeat.interval.ms` (2 s). If none arrives within `broker.session.timeout.ms` (9 s), the controller **fences** the broker: it is no longer eligible as leader or ISR member.', 'Broker 2 led p1 and p4. Those partitions are now leaderless; producers writing to them get errors and retry. The controller must act fast.'],
      c: ['warn', 'Missed heartbeats for broker.session.timeout.ms (9 s) → broker fenced → its leaderships must move.'],
      o: { b2: { s: 'bad', badge: 'FENCED' }, note: { t: 'No heartbeat from broker 2 for 9 s → fenced; p1 and p4 have no leader' } }, f: [['b1', 'ctl', 'acc2', 'heartbeat'], ['b3', 'ctl', 'acc2', 'heartbeat']], m: ['3001', '!0 (down)', 'v101'] },
    { tag: 'CONCEPT', n: 'Elect leaders', h: 'Electing new leaders',
      p: ['For each partition led by broker 2, the controller picks the first replica in the replica list that is **alive and in the ISR**. p1 (replicas [2,3,1], ISR [2,3,1]) gets leader 3; p4 gets leader 1. It writes `PartitionChangeRecord`s with the new leader, the shrunk ISR and an incremented **leader epoch**.', 'Brokers apply the records: broker 3 becomes leader of p1, broker 1 of p4. Clients get `NOT_LEADER_OR_FOLLOWER`, refresh metadata and retry. With KRaft this whole process typically takes a few seconds, dominated by detection time.'],
      c: ['key', 'New leader = first live replica in the ISR; leader epoch increments; clients refresh and retry.'],
      o: { b1: { sub: 'leads p0, p3, p4' }, b3: { sub: 'leads p1, p2, p5' }, note: { t: 'p1: leader 2 → 3 (epoch 7 → 8) · p4: leader 2 → 1 (epoch 4 → 5)' } }, f: [['ctl', 'b1', 'acc2', 'p4 leader'], ['ctl', 'b3', 'acc2', 'p1 leader']], m: ['3001', '0', '+v102'] },
    { tag: 'CONCEPT', n: 'Controlled shutdown', h: 'Controlled shutdown: moving leadership first',
      p: ['When you stop a broker cleanly (SIGTERM), it performs a **controlled shutdown**: it tells the controller it is leaving, the controller moves all its leaderships to other ISR members **before** the process exits, and only then does the broker stop. Producers see a brief `NOT_LEADER` blip instead of timeouts.', 'Never `kill -9` brokers during rolling restarts: that skips this step, forces failure detection after the session timeout and makes recovery longer (log recovery on restart).'],
      c: ['tip', 'Clean stop = leaderships moved first. Kill -9 = detection delay + log recovery.'],
      o: { b2: { s: '', badge: 'STOPPING', sub: 'leads nothing' }, note: { t: 'SIGTERM → controlled shutdown → leaders moved → broker exits' } }, m: ['3001', '+0 (moved)', 'v103'] },
    { tag: 'CONCEPT', n: 'Preferred leaders', h: 'Preferred leader election',
      p: ['When broker 2 comes back, it rejoins as a follower and catches up, but leaders stay on brokers 1 and 3, so load is uneven. The **preferred leader** of a partition is the first replica in its list. With `auto.leader.rebalance.enable=true` the controller checks every `leader.imbalance.check.interval.seconds` (300 s) and moves leadership back when a broker’s imbalance exceeds `leader.imbalance.per.broker.percentage` (10%).', 'You can also trigger it: `kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions`.'],
      c: ['tip', 'Preferred leader = first replica; automatic or manual election restores balanced leadership after restarts.'],
      o: { b2: { s: 'good', badge: 'BACK', sub: 'leads p1, p4 again' }, b1: { sub: 'leads p0, p3' }, b3: { sub: 'leads p2, p5' }, note: { t: 'Preferred leader election: p1 → 2, p4 → 2' } }, m: ['3001', '+2', 'v104'] },
    { tag: 'THEORY', n: 'Why one controller', h: 'Theory: a single writer for metadata',
      p: ['Metadata changes must be **totally ordered**: if one decision says leader 3 at epoch 8, every broker must apply it after epoch 7 and never accept a stale epoch 7 decision again. A single active controller appending to one ordered log gives that order for free; epochs (controller epoch, leader epochs, broker epochs) **fence** anything stale.', 'High availability comes from **standby controllers** with an up-to-date copy of the metadata log, chosen by consensus (Raft in KRaft). This is the classic “consensus for the control plane, simple replication for the data plane” design (DDIA ch.9).'],
      c: ['key', 'One writer + epochs = consistent metadata; consensus elects that writer and keeps standbys in sync.'],
      o: { note: { t: 'Control plane: Raft quorum · data plane: leader/follower partitions' } } },
    { tag: 'CASE', n: 'Observe', h: 'Observing the controller',
      p: ['`kafka-metadata-quorum.sh --bootstrap-server b1:9092 describe --status` shows the current leader (active controller) id, epoch, high watermark and voters. Key metrics: `ActiveControllerCount` (exactly 1 across the cluster, 0 on others), `OfflinePartitionsCount` (partitions with no leader: must be 0), `GlobalPartitionCount`, `FencedBrokerCount`, and event queue time in the controller.', 'Alert if the sum of ActiveControllerCount is not 1 or offline partitions are above 0.'],
      c: ['tip', 'Alert on ActiveControllerCount ≠ 1 and OfflinePartitionsCount > 0.'],
      o: { note: { t: 'LeaderId: 3001 · LeaderEpoch: 12 · HighWatermark: 48211 · CurrentVoters: [3001,3002,3003]' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the controller',
      table: [['Concept', 'Takeaway'], ['Role', 'Metadata + leadership decisions, not data'], ['Propagation', 'Brokers fetch the metadata log (KRaft)'], ['Failure', 'Fence after session timeout, elect from ISR, bump epoch'], ['Controlled shutdown', 'Move leaders before exit'], ['Preferred election', 'Restore balanced leadership'], ['HA', 'Standby controllers via consensus']],
      c: ['key', 'A single active controller orders all metadata changes; brokers apply them; epochs fence the stale.'],
      o: { note: { t: 'Next: how this worked with ZooKeeper and why it changed.' } } },
  ],
  code: { title: 'PYTHON · LEADER ELECTION FROM THE ISR (CONTROLLER LOGIC)', src: `from dataclasses import dataclass, field

@dataclass
class Partition:
    name: str
    replicas: list            # preferred leader first
    isr: list
    leader: int
    epoch: int = 0

def fence_broker(partitions, dead):
    changes = []
    for p in partitions:
        if dead in p.isr:
            p.isr = [r for r in p.isr if r != dead]
        if p.leader == dead:
            live = [r for r in p.replicas if r in p.isr]       # first live in-sync replica
            p.leader = live[0] if live else -1                  # -1 = offline partition
            p.epoch += 1
            changes.append((p.name, p.leader, p.epoch))
    return changes

def preferred_election(partitions):
    for p in partitions:
        pref = p.replicas[0]
        if p.leader != pref and pref in p.isr:
            p.leader, p.epoch = pref, p.epoch + 1

parts = [Partition("orders-1", [2, 3, 1], [2, 3, 1], 2, 7),
         Partition("orders-4", [2, 1, 3], [2, 1], 2, 4),
         Partition("orders-0", [1, 2, 3], [1, 2, 3], 1, 3)]
print("broker 2 fenced ->", fence_broker(parts, dead=2))
for p in parts: p.isr.append(2) if 2 not in p.isr else None   # broker 2 back and caught up
preferred_election(parts)
print([(p.name, p.leader, p.epoch) for p in parts])` },
  quiz: [
    ['Does the controller handle produce and fetch requests?', ['Yes, all of them', 'No; it only manages metadata and leadership', 'Only fetches', 'Only for internal topics'], 1, 'Not in the data path.'],
    ['Which replica becomes leader when the current leader dies?', ['Any replica', 'The first replica in the replica list that is alive and in the ISR', 'The broker with most disk', 'The controller itself'], 1, 'ISR-based election.'],
    ['Why prefer a SIGTERM over kill -9 when restarting a broker?', ['It is faster to type', 'Controlled shutdown moves leaderships before exit and avoids log recovery', 'kill -9 deletes data', 'No difference'], 1, 'Clean handover.'],
  ],
},

'zookeeper-era': {
  min: 15, ref: 'KDG ch.6 (Cluster Membership, The Controller) · KIP-500 (Replace ZooKeeper with a Self-Managed Metadata Quorum)',
  learn: ['Describe how Kafka used ZooKeeper: ephemeral broker nodes, the controller znode, topic state', 'Explain controller election and the controller epoch', 'Explain why controller failover was slow at scale', 'List the operational and scaling problems that motivated KRaft', 'Recognise ZooKeeper-era settings you may still meet in old clusters'],
  met: ['Systems to run', 'Failover cost', 'Partition ceiling'],
  nodes: {
    zk: { k: 'db', x: 500, y: 100, l: 'ZooKeeper ensemble', i: 'key', sub: '/brokers /controller /config', w: 240 },
    b1: { x: 200, y: 300, l: 'Broker 1', i: 'server', sub: 'controller', w: 170 },
    b2: { x: 500, y: 300, l: 'Broker 2', i: 'server', w: 170 },
    b3: { x: 800, y: 300, l: 'Broker 3', i: 'server', w: 170 },
    note: { k: 'text', x: 500, y: 450, w: 540, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Two systems', h: 'Kafka used to depend on ZooKeeper',
      p: ['Until Kafka 3.x, every cluster needed a separate **Apache ZooKeeper** ensemble (usually 3 or 5 nodes) to hold metadata: the list of live brokers, topics and their partition assignments, partition leader and ISR state, configs, ACLs, and which broker was the controller.', 'KRaft mode became production-ready in 3.3 (2022), ZooKeeper mode was deprecated in 3.5, and **Kafka 4.0 (2025) removed it**. You still meet ZooKeeper clusters when maintaining older systems or migrating, so it is worth knowing how they worked and why they were replaced.'],
      c: ['key', 'ZooKeeper held Kafka’s metadata for a decade; KRaft replaced it, and 4.0 removed ZooKeeper support.'],
      show: ['zk', 'b1', 'b2', 'b3', 'note'], f: [['b1', 'zk', 'dim', ''], ['b2', 'zk', 'dim', ''], ['b3', 'zk', 'dim', '']], o: { note: { t: 'zookeeper.connect=zk1:2181,zk2:2181,zk3:2181/kafka' } }, m: ['!2', '–', '–'] },
    { tag: 'CONCEPT', n: 'Znodes', h: 'What lived in ZooKeeper',
      p: ['Each broker created an **ephemeral** znode `/brokers/ids/<id>` holding its endpoints; it vanished automatically when the broker’s ZooKeeper session expired, which is how death was detected. Topics lived under `/brokers/topics/<topic>` (replica assignment) with per-partition state `/brokers/topics/<t>/partitions/<p>/state` (leader, ISR, leader epoch, controller epoch).', 'Configs were under `/config`, ACLs under `/kafka-acl`, and very old clients even stored consumer offsets in ZooKeeper before `__consumer_offsets` existed (0.8.2/0.9).'],
      table: [['Znode', 'Content'], ['/brokers/ids/1 (ephemeral)', 'host, port, rack'], ['/controller (ephemeral)', 'id of the controller broker'], ['/controller_epoch', 'counter, fencing'], ['/brokers/topics/orders', 'replica assignment'], ['…/partitions/0/state', 'leader, isr, leader_epoch']],
      c: ['tip', 'Ephemeral znodes = liveness; persistent znodes = topic assignments, partition state, configs and ACLs.'],
      o: { note: { t: '/brokers/topics/orders/partitions/0/state → {"leader":1,"isr":[1,2,3],"leader_epoch":7}' } } },
    { tag: 'CONCEPT', n: 'Controller election', h: 'Electing the controller through ZooKeeper',
      p: ['The controller was an ordinary broker. On start, each broker tried to create the ephemeral znode `/controller`; the first succeeded and became controller, the others set a **watch** on it. If the controller died, its session expired, the znode vanished, watches fired, and the brokers raced to create it again.', 'Each new controller incremented `/controller_epoch`. Brokers ignored requests carrying an older epoch, fencing a “zombie” controller that had paused (GC, network) and did not yet know it had been replaced.'],
      c: ['key', 'First broker to create /controller wins; controller_epoch fences zombies.'],
      o: { b1: { s: 'good', badge: 'CONTROLLER' }, note: { t: 'b1 created /controller (epoch 23); b2 and b3 watch it' } } },
    { tag: 'PROBLEM', n: 'Slow failover', h: 'Problem: controller failover was O(partitions)',
      p: ['A newly elected controller had **no state in memory**. It first had to read the whole cluster metadata from ZooKeeper: every topic and every partition state znode. With 200,000 partitions this took many seconds to minutes. Only then could it elect leaders for partitions whose leader was down, and it had to push `LeaderAndIsr` and `UpdateMetadata` requests to every broker.', 'During that window no leaders could change: if a broker died at the same time as the controller, its partitions stayed offline until the new controller finished loading.'],
      c: ['warn', 'ZooKeeper-era controller failover reloaded all metadata: minutes of no leadership changes on big clusters.'],
      o: { b1: { s: 'bad', badge: 'DEAD' }, b2: { s: 'good', badge: 'NEW CONTROLLER', sub: 'loading 200k partitions…' }, note: { t: 'Read every partition state znode → seconds to minutes before acting' } }, f: [['zk', 'b2', 'hot', 'read everything']], m: ['2', '!O(partitions)', '–'] },
    { tag: 'PROBLEM', n: 'Push storms', h: 'Problem: pushing metadata to every broker',
      p: ['Every leader change was written to ZooKeeper (one write per partition) and then sent to brokers as RPCs. Shutting down a broker that led 5,000 partitions meant thousands of ZooKeeper writes and large requests; brokers could temporarily disagree about metadata because propagation was neither ordered nor versioned as one log.', 'The practical limits were a few thousand partitions per broker and roughly **200,000 partitions per cluster**.'],
      c: ['warn', 'Per-partition ZooKeeper writes and pushed RPCs capped clusters at roughly 200k partitions.'],
      o: { note: { t: 'Broker with 5,000 leaders shuts down → 5,000 ZK writes + LeaderAndIsr to all brokers' } }, f: [['b2', 'zk', 'hot', 'write ×5000'], ['b2', 'b3', 'hot', 'LeaderAndIsr']], m: ['2', 'O(partitions)', '!~200k'] },
    { tag: 'PROBLEM', n: 'Two systems', h: 'Problem: operating two distributed systems',
      p: ['ZooKeeper had its own configuration, JVM tuning, monitoring, security model (SASL, ACLs, TLS added late), upgrades and failure modes (session expirations under GC pressure, ensemble quorum loss). Teams needed expertise in both.', 'Metadata also lived in two places: ZooKeeper as the source of truth and caches in the controller and brokers, which occasionally diverged and caused subtle bugs.'],
      c: ['warn', 'Two systems, two security models, two sets of failure modes, and metadata cached in several places.'],
      o: { b1: { s: '', badge: null }, b2: { s: '', badge: null, sub: '' }, note: { t: 'Separate ops, tuning, security and upgrades for ZooKeeper' } }, f: [], m: ['!2', 'O(partitions)', '~200k'] },
    { tag: 'THEORY', n: 'KIP-500 idea', h: 'Theory: metadata as an event log (KIP-500)',
      p: ['KIP-500 observed that Kafka already knows how to manage replicated, ordered logs. So store metadata in Kafka itself: a single-partition topic `__cluster_metadata` replicated by a **Raft**-based protocol among a small quorum of controllers. Every change is a record; the active controller is the Raft leader; brokers consume the log.', 'Benefits: standby controllers already have the full metadata in memory (failover in about a second), brokers apply changes in one total order with an offset as version, there is one system to operate, and the partition ceiling rises to millions.'],
      c: ['key', 'KIP-500: “Kafka on Kafka”: metadata becomes a replicated log; controllers are a Raft quorum.'],
      o: { note: { t: 'ZooKeeper znodes → records in __cluster_metadata (Raft-replicated)' } } },
    { tag: 'CASE', n: 'Old settings', h: 'Case: ZooKeeper-era settings you may meet',
      p: ['Old configs reference `zookeeper.connect`, `broker.id`, `zookeeper.session.timeout.ms`, `control.plane.listener.name`, and tools with `--zookeeper` flags (removed long before 4.0 in favour of `--bootstrap-server`). Old ACLs were stored in ZooKeeper via `kafka.security.authorizer.AclAuthorizer`; KRaft uses `StandardAuthorizer`.', 'Inter-broker protocol and message format versions (`inter.broker.protocol.version`, `log.message.format.version`) were bumped manually during upgrades; KRaft replaces these with `metadata.version` feature flags.'],
      table: [['ZooKeeper era', 'KRaft'], ['zookeeper.connect', 'controller.quorum.bootstrap.servers / voters'], ['broker.id', 'node.id'], ['AclAuthorizer', 'StandardAuthorizer'], ['inter.broker.protocol.version', 'metadata.version (features)'], ['--zookeeper tool flags', '--bootstrap-server']],
      c: ['tip', 'Translate old configs: zookeeper.connect → quorum settings, broker.id → node.id, AclAuthorizer → StandardAuthorizer.'],
      o: { note: { t: 'Migration path: 3.x ZK → KRaft migration mode (≤ 3.9) → then upgrade to 4.x' } } },
    { tag: 'CASE', n: 'Migration', h: 'Case: getting off ZooKeeper',
      p: ['Kafka 4.x cannot run in ZooKeeper mode and cannot do the migration itself. A ZooKeeper cluster must first be upgraded to a **bridge release** (3.9 is the last and recommended one), migrated to KRaft with the built-in migration (KIP-866: KRaft controllers copy metadata from ZooKeeper and dual-write during the transition, brokers are rolled into KRaft mode, then the migration is finalised), and only then upgraded to 4.x.', 'The details are in the KRaft operations lesson; the key point is planning: the migration is online, but it is a multi-step project.'],
      c: ['warn', 'You cannot jump from a ZooKeeper cluster straight to 4.x: migrate to KRaft on 3.x (ideally 3.9) first.'],
      o: { zk: { s: 'bad', badge: 'REMOVED IN 4.0' }, note: { t: 'ZK 3.x → 3.9 → KRaft migration (dual-write) → finalize → 4.x' } }, m: ['1', 'O(1)', '+millions'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the ZooKeeper era',
      table: [['Topic', 'ZooKeeper mode'], ['Liveness', 'Ephemeral /brokers/ids znodes'], ['Controller', 'First to create /controller; controller_epoch fences'], ['Failover', 'Reload all metadata: slow'], ['Propagation', 'Per-partition ZK writes + pushed RPCs'], ['Limits', '~200k partitions, two systems'], ['Successor', 'KRaft (KIP-500), mandatory in 4.0']],
      c: ['key', 'ZooKeeper worked but did not scale and doubled operations; KRaft keeps metadata in a Kafka-style replicated log.'],
      o: { note: { t: 'Next: how KRaft actually works.' } } },
  ],
  code: { title: 'PYTHON · RACE FOR AN EPHEMERAL /controller NODE (ZOOKEEPER-STYLE ELECTION)', src: `import threading

class FakeZooKeeper:
    def __init__(self):
        self.nodes, self.lock, self.watchers = {}, threading.Lock(), []
    def create_ephemeral(self, path, owner):
        with self.lock:
            if path in self.nodes:
                return False
            self.nodes[path] = owner
            return True
    def session_expired(self, owner):              # ephemeral nodes of that session vanish
        with self.lock:
            gone = [p for p, o in self.nodes.items() if o == owner]
            for p in gone: del self.nodes[p]
        for w in list(self.watchers): w()

zk, epoch = FakeZooKeeper(), {"value": 22}

def try_become_controller(broker):
    if zk.create_ephemeral("/controller", broker):
        epoch["value"] += 1                          # /controller_epoch fences zombies
        print(f"broker {broker} is controller, epoch {epoch['value']}")

for b in (1, 2, 3):
    try_become_controller(b)
zk.watchers = [lambda b=b: try_become_controller(b) for b in (2, 3)]
zk.session_expired(1)                                # controller 1 dies; watches fire; race again
print("controller now:", zk.nodes["/controller"], "- it must now load ALL metadata from ZooKeeper")` },
  quiz: [
    ['How did a ZooKeeper-mode cluster detect a dead broker?', ['Heartbeats to the controller', 'Its ephemeral /brokers/ids znode disappeared when its session expired', 'Clients reported it', 'Disk checks'], 1, 'Ephemeral znodes.'],
    ['Why was controller failover slow in ZooKeeper mode?', ['Elections took minutes', 'The new controller had to load all metadata from ZooKeeper before acting', 'Brokers restarted', 'ACL checks'], 1, 'O(partitions).'],
    ['Which version removed ZooKeeper mode?', ['2.8', '3.3', '4.0', '5.0'], 2, '2025.'],
  ],
},

'kraft': {
  min: 20, ref: 'KIP-500, KIP-595 (Raft for the metadata quorum), KIP-630 (snapshots), KIP-631 (quorum-based controller) · DDIA ch.9 (consensus)',
  learn: ['Describe the __cluster_metadata log and the records it contains', 'Explain how KRaft’s Raft variant elects a leader and commits records', 'Follow brokers fetching and applying metadata, and how they are fenced', 'Understand metadata snapshots and why they bound startup time', 'Know quorum sizing: 3 or 5 voters and what failures they tolerate'],
  met: ['Raft epoch', 'Metadata HW', 'Voters up'],
  nodes: {
    c1: { x: 220, y: 100, l: 'Controller 3001', i: 'flag', sub: 'voter', w: 180 },
    c2: { x: 500, y: 100, l: 'Controller 3002', i: 'flag', sub: 'voter', w: 180 },
    c3: { x: 780, y: 100, l: 'Controller 3003', i: 'flag', sub: 'voter', w: 180 },
    mlog: { k: 'chips', x: 500, y: 235, w: 600, l: '__cluster_metadata (single partition)', c: ['RegisterBroker', 'Topic', 'Partition', 'Partition', 'ConfigRecord', 'PartitionChange', 'AccessControlEntry', 'FeatureLevel'], mono: true },
    b1: { x: 250, y: 380, l: 'Broker 1', i: 'server', sub: 'metadata offset 48,200', w: 190 },
    b2: { x: 750, y: 380, l: 'Broker 2', i: 'server', sub: 'metadata offset 48,211', w: 190 },
    note: { k: 'text', x: 500, y: 480, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Metadata log', h: 'Metadata is a single-partition log',
      p: ['In KRaft, all cluster metadata is a sequence of **records** in an internal topic, `__cluster_metadata`, which has exactly one partition. Records include `RegisterBrokerRecord`, `TopicRecord`, `PartitionRecord`, `PartitionChangeRecord` (leader/ISR changes), `ConfigRecord`, `AccessControlEntryRecord`, `ClientQuotaRecord`, `ProducerIdsRecord` and `FeatureLevelRecord`.', 'Replaying the log from the beginning rebuilds the exact cluster state at any offset. The offset of the last applied record is effectively the **metadata version** a node has.'],
      c: ['key', 'Cluster state = replay of __cluster_metadata; an offset identifies a metadata version.'],
      show: ['mlog', 'note'], o: { note: { t: 'PartitionChangeRecord{topicId, partition 1, leader 3, isr [3,1], leaderEpoch 8}' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Quorum', h: 'The controller quorum',
      p: ['A small set of **voters** (controller nodes, normally 3 or 5) replicates the metadata log using **KRaft**, Kafka’s Raft variant (KIP-595). One voter is the **leader**, which is the **active controller**: it handles all controller requests and appends records. The other voters are **followers** that fetch from it, and can become leader if it fails.', 'A record is **committed** once a majority of voters has it; the metadata high watermark then advances and the change takes effect. With 3 voters, 2 must have it; the cluster tolerates 1 failed controller. With 5 voters, it tolerates 2.'],
      c: ['key', 'Majority of voters must replicate a metadata record; 3 voters tolerate 1 failure, 5 tolerate 2.'],
      add: ['c1', 'c2', 'c3'], f: [['c1', 'c2', 'acc2', 'Fetch'], ['c3', 'c2', 'acc2', 'Fetch']], o: { c2: { s: 'good', badge: 'LEADER', sub: 'active controller' }, mlog: { hl: [0, 1, 2, 3, 4, 5, 6, 7] }, note: { t: '3 voters: commit needs 2 · tolerates 1 failure' } }, m: ['12', '48,211', '3 / 3'] },
    { tag: 'THEORY', n: 'Pull-based Raft', h: 'Theory: Raft, the Kafka way',
      p: ['Classic Raft has the leader **push** AppendEntries to followers. KRaft keeps Raft’s guarantees (one leader per epoch, majority commit, log matching) but uses Kafka’s **pull** model: followers send `Fetch` requests with their log end offset and last epoch, exactly like partition followers. The leader learns each follower’s progress from these fetches and advances the high watermark when a majority has a record.', 'If a follower’s log diverges (it has records from an old epoch that were never committed), the leader’s fetch response tells it where the epoch diverged, and it **truncates** and refetches: the same leader-epoch mechanism used for data partitions.'],
      c: ['key', 'KRaft = Raft safety with Kafka’s fetch-based replication and leader-epoch truncation.'],
      o: { note: { t: 'Fetch(lastFetchedEpoch=12, offset=48212) → leader replies with records or a divergence point' } } },
    { tag: 'CONCEPT', n: 'Election', h: 'Electing a new active controller',
      p: ['Followers expect fetch responses from the leader. If a voter hears nothing for `controller.quorum.fetch.timeout.ms` (default 2 s), it becomes a **candidate**: it increments the **epoch**, votes for itself and sends `Vote` requests. Voters grant a vote only to a candidate whose log is at least as up to date as theirs, and only one vote per epoch. A majority makes it leader. Randomised `controller.quorum.election.timeout.ms` (1 s) reduces split votes.', 'Because the new leader’s log already contains every committed record, it can start serving controller requests at once: failover in roughly a second, no reload.'],
      c: ['key', 'Timeout → candidate → votes from a majority with up-to-date-log check → new leader with a higher epoch.'],
      o: { c2: { s: 'bad', badge: 'DEAD', sub: '' }, c1: { s: 'good', badge: 'CANDIDATE', sub: 'epoch 13' }, note: { t: 'c1: Vote(epoch 13, lastOffset 48211) → c3 grants (log not newer) → c1 leader' } }, f: [['c1', 'c3', 'acc2', 'Vote']], m: ['13', '48,211', '!2 / 3'] },
    { tag: 'CONCEPT', n: 'Brokers fetch', h: 'Brokers are observers of the metadata log',
      p: ['Brokers are not voters; they are **observers**: they fetch `__cluster_metadata` from the active controller and apply each record to their in-memory **metadata image**. When a broker applies a `PartitionChangeRecord` making it leader of orders-1 at epoch 8, it starts accepting produce requests for that partition.', 'Each broker reports its applied offset; the metric `LastAppliedRecordOffset` and `LastAppliedRecordLagMs` show how far behind a broker is. A broker far behind serves stale metadata to clients.'],
      c: ['tip', 'Brokers fetch and apply metadata like consumers; watch their metadata lag.'],
      add: ['b1', 'b2'], f: [['b1', 'c1', 'good', 'fetch metadata'], ['b2', 'c1', 'good', 'fetch metadata']], o: { c1: { badge: 'LEADER', sub: 'active controller' }, note: { t: 'broker 1 at offset 48,200 (11 behind) · broker 2 caught up' } }, m: ['13', '48,211', '2 / 3'] },
    { tag: 'CONCEPT', n: 'Registration', h: 'Broker registration, heartbeats and fencing',
      p: ['On startup a broker sends `BrokerRegistration` (node id, listeners, rack, supported features, log directories) and receives a **broker epoch**. It then sends `BrokerHeartbeat` every 2 s with its metadata offset. The controller keeps it **fenced** until it has caught up with the metadata log, then unfences it.', 'If heartbeats stop for `broker.session.timeout.ms` (9 s), the controller writes a `BrokerRegistrationChangeRecord` fencing it and moves its leaderships. A broker can also enter **controlled shutdown** via the heartbeat, asking for its leaderships to move first.'],
      c: ['key', 'Register → epoch → heartbeats; fenced until caught up; fenced again on missed heartbeats.'],
      o: { b1: { s: 'bad', badge: 'FENCED', sub: 'catching up 48,200 → 48,211' }, note: { t: 'BrokerHeartbeat(epoch 77, offset 48200) → still fenced until it reaches the HW' } } },
    { tag: 'CONCEPT', n: 'Snapshots', h: 'Snapshots keep the log short',
      p: ['Replaying years of metadata records on every start would be slow, so controllers and brokers periodically write **snapshots** (KIP-630): a compact image of the full state at a given offset, stored as `<offset>-<epoch>.checkpoint` files in the metadata log directory. Older log segments before the latest snapshot can then be deleted.', 'A new or lagging node that is too far behind receives a snapshot from the leader (`FetchSnapshot`) and then fetches only the records after it. Snapshot frequency is controlled by `metadata.log.max.record.bytes.between.snapshots` and a time interval.'],
      c: ['tip', 'Snapshots = full metadata image at an offset; nodes load the latest snapshot, then replay the tail.'],
      o: { b1: { s: '', badge: null, sub: 'loaded snapshot 48000 + 211 records' }, mlog: { dim: [0, 1, 2, 3], hl: [4, 5, 6, 7] }, note: { t: '00000000000000048000-0000000012.checkpoint + records 48000..48211' } } },
    { tag: 'TRADE-OFF', n: 'Quorum size', h: 'Trade-off: 3 or 5 controllers',
      p: ['Each commit needs a majority, so more voters mean more replication work per change and slightly slower commits, but more failures tolerated. **3 voters** tolerate 1 failure: enough for most clusters, but during maintenance of one controller, another failure stops metadata changes. **5 voters** tolerate 2 failures and allow maintenance with headroom. Even numbers add cost without extra tolerance (4 tolerates 1, like 3).', 'Place voters in different racks or zones. If a majority is lost, the data plane keeps running with the last leaders, but **no metadata changes** (no new leaders after failures, no topic creation) are possible until a majority returns.'],
      table: [['Voters', 'Majority', 'Failures tolerated'], ['1', '1', '0 (dev only)'], ['3', '2', '1'], ['4', '3', '1'], ['5', '3', '2']],
      c: ['warn', 'Lose the controller majority → no leader elections or metadata changes until it returns.'],
      o: { note: { t: 'Use 3 voters (1 failure) or 5 voters (2 failures), spread across zones' } } },
    { tag: 'CASE', n: 'Inspect', h: 'Inspecting KRaft metadata',
      p: ['`kafka-metadata-quorum.sh --bootstrap-server b1:9092 describe --status` prints LeaderId, LeaderEpoch, HighWatermark, MaxFollowerLag, CurrentVoters and CurrentObservers. `describe --replication` shows each voter and observer with its LogEndOffset, lag and last fetch time.', '`kafka-metadata-shell.sh --snapshot /data/kraft/__cluster_metadata-0/<snapshot>.checkpoint` opens an interactive shell to browse the metadata image (`ls /topics`, `cat /brokers/1/registration`). `kafka-dump-log.sh --cluster-metadata-decoder` prints raw records.'],
      c: ['tip', 'metadata-quorum describe for health; metadata-shell and dump-log for contents.'],
      o: { b1: { sub: 'metadata offset 48,211' }, note: { t: 'NodeId 3001 LogEndOffset 48211 Lag 0 · NodeId 3003 LogEndOffset 48211 Lag 0 · Observers: 1, 2' } }, m: ['13', '48,211', '2 / 3'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: KRaft',
      table: [['Concept', 'Takeaway'], ['__cluster_metadata', 'Single-partition log of metadata records'], ['Voters', 'Controllers replicating with Raft; leader = active controller'], ['Commit', 'Majority of voters'], ['Election', 'Fetch timeout → vote with log check → higher epoch'], ['Brokers', 'Observers that fetch and apply; fenced until caught up'], ['Snapshots', 'Bound replay time'], ['Sizing', '3 voters (1 failure) or 5 (2 failures)']],
      c: ['key', 'KRaft replicates metadata as a log with Raft; hot standbys make failover fast and brokers apply one ordered history.'],
      o: { note: { t: 'Next: running KRaft in production, dynamic quorums and migration.' } } },
  ],
  code: { title: 'PYTHON · RAFT VOTE RULES AND MAJORITY COMMIT (SIMPLIFIED KRAFT)', src: `from dataclasses import dataclass

@dataclass
class Voter:
    node_id: int
    last_epoch: int        # epoch of the last record in the log
    end_offset: int        # log end offset
    voted_for: dict = None

    def grant_vote(self, epoch, candidate, cand_last_epoch, cand_end_offset):
        self.voted_for = self.voted_for or {}
        if epoch in self.voted_for:                               # one vote per epoch
            return self.voted_for[epoch] == candidate
        up_to_date = (cand_last_epoch, cand_end_offset) >= (self.last_epoch, self.end_offset)
        if up_to_date:
            self.voted_for[epoch] = candidate
        return up_to_date

def high_watermark(offsets, n_voters):
    """Largest offset replicated on a majority of voters."""
    majority = n_voters // 2 + 1
    return sorted(offsets, reverse=True)[majority - 1]

voters = [Voter(3001, 12, 48211), Voter(3003, 12, 48190)]
cand = voters[0]
votes = 1 + sum(v.grant_vote(13, cand.node_id, cand.last_epoch, cand.end_offset) for v in voters[1:])
print("votes for 3001 in epoch 13:", votes, "of 3 ->", "LEADER" if votes >= 2 else "retry")
print("metadata HW with follower offsets [48250, 48230, 48190]:", high_watermark([48250, 48230, 48190], 3))` },
  quiz: [
    ['How many partitions does __cluster_metadata have?', ['One per broker', 'Exactly one', '50', 'As many as topics'], 1, 'A single ordered log.'],
    ['With 5 controller voters, how many can fail while metadata changes still work?', ['1', '2', '3', '4'], 1, 'Majority of 5 is 3.'],
    ['What role do brokers play in the metadata quorum?', ['Voters', 'Observers that fetch and apply the metadata log', 'Leaders', 'None'], 1, 'They do not vote.'],
  ],
},

'kraft-ops': {
  min: 20, ref: 'KDG ch.6 · Kafka docs: KRaft operations, ZooKeeper to KRaft migration · KIP-853 (dynamic quorum), KIP-866 (migration)',
  learn: ['Configure process.roles, node.id and the controller listener', 'Format storage and bootstrap a static or dynamic quorum', 'Choose between combined and dedicated controller deployments', 'Add and remove controllers with KIP-853', 'Walk through the ZooKeeper to KRaft migration phases'],
  met: ['Mode', 'Voters', 'Phase'],
  nodes: {
    cfg: { k: 'text', x: 500, y: 80, w: 760, l: 'server.properties', t: '—' },
    c1: { x: 200, y: 230, l: 'Controller 3001', i: 'flag', sub: 'process.roles=controller', w: 210 },
    c2: { x: 500, y: 230, l: 'Controller 3002', i: 'flag', sub: 'process.roles=controller', w: 210 },
    c3: { x: 800, y: 230, l: 'Controller 3003', i: 'flag', sub: 'process.roles=controller', w: 210 },
    b1: { x: 200, y: 380, l: 'Broker 1', i: 'server', sub: 'process.roles=broker', w: 200 },
    b2: { x: 500, y: 380, l: 'Broker 2', i: 'server', sub: 'process.roles=broker', w: 200 },
    zk: { k: 'db', x: 800, y: 380, l: 'ZooKeeper', sub: 'legacy ensemble', w: 180 },
    note: { k: 'text', x: 500, y: 480, w: 620, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Roles', h: 'Every node declares its roles',
      p: ['In KRaft each process sets `process.roles`: `broker`, `controller`, or `broker,controller` (**combined** mode). It also sets a unique `node.id` across brokers and controllers, the `controller.listener.names` listener used for controller traffic, and how to reach the quorum.', 'Controllers do not serve client traffic; brokers do not vote. A combined node does both in one JVM.'],
      c: ['key', 'process.roles + node.id + controller listener: the three settings every KRaft node needs.'],
      show: ['cfg', 'c1', 'c2', 'c3', 'b1', 'b2', 'note'], o: { cfg: { t: 'process.roles=controller · node.id=3001 · listeners=CONTROLLER://:9093 · controller.listener.names=CONTROLLER' }, note: { t: 'Dedicated: 3 controllers + N brokers' } }, m: ['KRaft', '3', '–'] },
    { tag: 'CONCEPT', n: 'Static quorum', h: 'Static quorum: controller.quorum.voters',
      p: ['The original way lists the voters on every node: `controller.quorum.voters=3001@c1:9093,3002@c2:9093,3003@c3:9093`. Every node knows the full voter set from config, and changing it requires a coordinated restart of everything; you could not add a controller online.', 'Clusters created before 3.9 use this form. It still works, but the voter set is fixed.'],
      c: ['warn', 'Static voters are fixed in config; changing them means a full rolling reconfiguration.'],
      o: { cfg: { t: 'controller.quorum.voters=3001@c1:9093,3002@c2:9093,3003@c3:9093' } } },
    { tag: 'CONCEPT', n: 'Dynamic quorum', h: 'Dynamic quorum (KIP-853, Kafka 3.9+)',
      p: ['With a **dynamic quorum**, nodes only need `controller.quorum.bootstrap.servers=c1:9093,c2:9093,c3:9093` to find the quorum. The voter set itself is stored **in the metadata log** (`VotersRecord`), so it can change at runtime with `kafka-metadata-quorum.sh add-controller` and `remove-controller`.', 'Each controller has a **directory id** (a UUID created at format time) so that a controller whose disk was wiped is recognised as a different replica and cannot vote with stale data.'],
      c: ['key', 'Dynamic quorum: voters live in the metadata log; add/remove controllers online.'],
      o: { cfg: { t: 'controller.quorum.bootstrap.servers=c1:9093,c2:9093,c3:9093  (voters in VotersRecord)' } } },
    { tag: 'CONCEPT', n: 'Format', h: 'Formatting storage',
      p: ['Before first start, every node’s log directories are formatted with a **cluster id**: `kafka-storage.sh random-uuid` creates one, then `kafka-storage.sh format -t <id> -c server.properties`. This writes `meta.properties` (cluster id, node id, directory id).', 'For a dynamic quorum, the first controller is formatted with `--standalone` (a quorum of one that you grow), or all initial controllers with `--initial-controllers 3001@c1:9093:<dirId>,…`. Brokers and later controllers use `--no-initial-controllers`.'],
      c: ['tip', 'Same cluster id everywhere; --standalone or --initial-controllers for the first voters.'],
      o: { cfg: { t: 'kafka-storage.sh format -t Rk5vT1Bf... -c controller.properties --standalone' }, c1: { s: 'good', badge: 'FORMATTED' } } },
    { tag: 'CONCEPT', n: 'Grow quorum', h: 'Growing the quorum online',
      p: ['Start c2 and c3 as **observers** (formatted with `--no-initial-controllers`). They fetch the metadata log and catch up. Then run `kafka-metadata-quorum.sh --bootstrap-controller c1:9093 add-controller --command-config c2.properties` for each; the leader writes a new `VotersRecord` and they become voters.', 'Remove a controller with `remove-controller --controller-id 3003 --controller-directory-id <uuid>`. Change one voter at a time so a majority always overlaps old and new sets.'],
      c: ['key', 'New controller: observer → caught up → add-controller → voter. One change at a time.'],
      o: { c2: { s: 'good', badge: 'VOTER' }, c3: { s: 'good', badge: 'VOTER' }, note: { t: 'Voters: 3001 → 3001, 3002 → 3001, 3002, 3003' } }, m: ['KRaft', '3', '–'] },
    { tag: 'TRADE-OFF', n: 'Combined vs dedicated', h: 'Trade-off: combined or dedicated controllers',
      p: ['**Combined** mode (`broker,controller`) runs both roles in one process: fewer machines, simple for development and small clusters. But a broker under heavy load (GC, disk saturation) can starve its controller duties, and you cannot restart or scale the two roles separately.', '**Dedicated** controllers on small separate nodes isolate the metadata plane from data load. This is the recommended production layout.'],
      table: [['', 'Combined', 'Dedicated'], ['Machines', 'Fewer', '+3 or 5 small nodes'], ['Isolation', 'Broker load hits controller', 'Isolated'], ['Rolling restarts', 'Restarts both roles', 'Independent'], ['Use', 'Dev, test, small edge clusters', 'Production']],
      c: ['tip', 'Production: dedicated controllers. Combined is for development and tiny clusters.'],
      o: { note: { t: 'Combined: node.id=1, process.roles=broker,controller' } } },
    { tag: 'CONCEPT', n: 'metadata.version', h: 'Feature levels and metadata.version',
      p: ['A KRaft cluster has a `metadata.version` feature level that controls which metadata record formats and features are in use. After upgrading all nodes’ binaries, you raise it with `kafka-features.sh --bootstrap-server b1:9092 upgrade --metadata 4.0` (or `--release-version`).', 'Until you raise it, the cluster stays on the old feature level and you can still roll back binaries. Some downgrades of `metadata.version` are not possible, so raise it only once the new release is proven.'],
      c: ['warn', 'Upgrade binaries first; raise metadata.version last, once you no longer need rollback.'],
      o: { cfg: { t: 'kafka-features.sh upgrade --metadata 4.0  (finalized metadata.version)' } } },
    { tag: 'CASE', n: 'Migration 1', h: 'ZooKeeper → KRaft migration: setup',
      p: ['Migration (KIP-866) runs on the **3.9 bridge release**; 4.0 has no ZooKeeper support, so migrate before upgrading to 4.x. Steps: upgrade the ZK cluster to 3.9; provision KRaft controllers with `zookeeper.metadata.migration.enable=true` and the ZK connection; they start and wait.', 'Then reconfigure brokers (rolling) with the same migration flag and the controller quorum settings. Once all brokers register, the KRaft controller copies all metadata from ZooKeeper into the metadata log.'],
      c: ['key', 'Upgrade to 3.9 → start KRaft controllers in migration mode → roll brokers → metadata copied.'],
      add: ['zk'], o: { cfg: { t: 'zookeeper.metadata.migration.enable=true · zookeeper.connect=zk1:2181,zk2:2181,zk3:2181' }, zk: { s: 'warn', badge: 'SOURCE' }, c1: { badge: 'MIGRATING' }, note: { t: 'Phase 1: metadata copied ZK → __cluster_metadata' } }, f: [['zk', 'c1', 'acc2', 'copy metadata']], m: ['Hybrid', '3', '1 copy'] },
    { tag: 'CASE', n: 'Migration 2', h: 'Dual-write, then finalise',
      p: ['After the copy, the cluster is in **dual-write** mode: the KRaft controller is active and also writes every change back to ZooKeeper, so you can still roll back. Brokers are then restarted as pure KRaft brokers (remove ZK settings).', 'Finally, restart the controllers without the migration flag. The cluster is now fully KRaft and ZooKeeper can be decommissioned. **After this point, rollback to ZooKeeper is not possible.**'],
      c: ['warn', 'Rollback is possible only while in dual-write; finalising cuts ZooKeeper off for good.'],
      o: { cfg: { t: 'controllers restarted without zookeeper.metadata.migration.enable → migration finalised' }, zk: { s: 'bad', badge: 'RETIRED' }, c1: { badge: 'LEADER' }, note: { t: 'Phase 2: dual-write → brokers KRaft-only → controllers finalised → ZK removed' } }, f: [['c1', 'zk', 'warn', 'dual-write']], m: ['KRaft', '3', '3 done'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: operating KRaft',
      table: [['Task', 'How'], ['Roles', 'process.roles broker / controller / both'], ['Find quorum', 'quorum.voters (static) or quorum.bootstrap.servers (dynamic)'], ['Bootstrap', 'kafka-storage format, --standalone or --initial-controllers'], ['Change voters', 'add-controller / remove-controller (3.9+)'], ['Features', 'kafka-features upgrade metadata.version last'], ['Migration', '3.9 bridge: copy → dual-write → finalise']],
      c: ['key', 'Dedicated controllers, dynamic quorum, careful feature upgrades, and migrate off ZooKeeper on 3.9 before 4.x.'],
      o: { note: { t: 'Next: how a broker processes each request.' } } },
  ],
  code: { title: 'PYTHON · GENERATE KRAFT CONFIGS FOR A DEDICATED CLUSTER (+ JAVA ADMIN NOTE)', src: `import uuid, base64

def cluster_id():
    """Kafka cluster ids are base64url UUIDs without padding (22 chars)."""
    return base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")

controllers = {3001: "c1", 3002: "c2", 3003: "c3"}
brokers = {1: "b1", 2: "b2", 3: "b3"}
bootstrap = ",".join(f"{h}:9093" for h in controllers.values())

def controller_props(node_id, host):
    return "\\n".join([
        "process.roles=controller",
        f"node.id={node_id}",
        "listeners=CONTROLLER://:9093",
        "controller.listener.names=CONTROLLER",
        f"controller.quorum.bootstrap.servers={bootstrap}",
        "log.dirs=/var/lib/kafka/kraft",
    ])

def broker_props(node_id, host):
    return "\\n".join([
        "process.roles=broker",
        f"node.id={node_id}",
        f"listeners=PLAINTEXT://:9092",
        f"advertised.listeners=PLAINTEXT://{host}:9092",
        "controller.listener.names=CONTROLLER",
        f"controller.quorum.bootstrap.servers={bootstrap}",
        "log.dirs=/var/lib/kafka/data",
    ])

cid = cluster_id()
print("cluster id:", cid, len(cid))
print(controller_props(3001, "c1"))
print("# format: kafka-storage.sh format -t", cid, "-c controller.properties --standalone")
print(broker_props(1, "b1"))
# Java: Admin.describeMetadataQuorum().quorumInfo().get() returns leaderId, voters, observers.` },
  quiz: [
    ['Which setting makes a node a combined broker and controller?', ['controller.enable=true', 'process.roles=broker,controller', 'node.id=0', 'zookeeper.connect'], 1, 'Combined mode.'],
    ['Which release is the ZooKeeper-to-KRaft migration bridge?', ['3.3', '3.9', '4.0', '2.8'], 1, '4.0 has no ZooKeeper.'],
    ['How are controllers added to a dynamic quorum?', ['Edit config and restart all', 'kafka-metadata-quorum.sh add-controller after the node catches up as an observer', 'They join automatically', 'kafka-topics.sh'], 1, 'KIP-853.'],
  ],
},

'request-processing': {
  min: 20, ref: 'KDG ch.6 (request processing) · Kafka docs: Monitoring (request metrics), broker configs num.network.threads, num.io.threads',
  learn: ['Follow a request from the socket through network and I/O threads to the response', 'Explain why responses on one connection stay in order', 'Understand purgatory for delayed produce and fetch requests', 'Read the request time breakdown metrics to find bottlenecks', 'Tune network and I/O thread counts and queue sizes'],
  met: ['Request queue', 'IO idle', 'Total time'],
  nodes: {
    cl: { x: 90, y: 230, l: 'Client', i: 'user', sub: 'produce / fetch', w: 140 },
    acc: { x: 250, y: 230, l: 'Acceptor', i: 'route', sub: 'per listener', w: 140 },
    net: { x: 420, y: 140, l: 'Network threads', i: 'globe', sub: 'num.network.threads=3', w: 200 },
    rq: { k: 'chips', x: 420, y: 330, w: 220, l: 'request queue (500)', c: ['P', 'F', 'F', 'M'], mono: true },
    io: { x: 650, y: 330, l: 'I/O threads', i: 'gear', sub: 'num.io.threads=8', w: 180 },
    log: { k: 'db', x: 870, y: 330, l: 'Log + page cache', sub: 'append / read', w: 180 },
    resp: { k: 'chips', x: 650, y: 140, w: 200, l: 'response queues', c: ['P ok', 'F data'], mono: true },
    purg: { x: 870, y: 160, l: 'Purgatory', i: 'clock', sub: 'delayed produce / fetch', w: 190 },
    note: { k: 'text', x: 500, y: 470, w: 620, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Binary protocol', h: 'Requests over a binary TCP protocol',
      p: ['Clients and brokers speak Kafka’s binary protocol over TCP. Every request has a header with **API key** (Produce, Fetch, Metadata, OffsetCommit…), **API version**, **correlation id** and **client id**, followed by the body. The broker replies with the same correlation id.', 'Clients first send `ApiVersions` to learn which versions the broker supports, so old and new clients and brokers interoperate.'],
      c: ['key', 'Header = api key + version + correlation id + client id; ApiVersions negotiates versions.'],
      show: ['cl', 'acc', 'note'], o: { note: { t: 'Produce v11 · correlationId 4182 · clientId orders-service' } }, m: ['0', '–', '–'] },
    { tag: 'CONCEPT', n: 'Acceptor', h: 'Acceptor and network threads',
      p: ['Each listener has an **acceptor** thread that accepts new TCP connections and hands each one to a **network processor** thread (round robin). A network thread owns many connections, using non-blocking I/O to read complete requests from them and write responses back.', '`num.network.threads` (default 3) sets processors **per listener**. Network threads do no disk work; they only move bytes.'],
      c: ['key', 'Acceptor accepts; network threads read requests and write responses for many sockets each.'],
      add: ['net'], f: [['cl', 'acc', 'acc2', 'connect'], ['acc', 'net', 'acc2', 'assign']], o: { net: { s: 'good' } } },
    { tag: 'CONCEPT', n: 'Request queue', h: 'The shared request queue',
      p: ['A network thread that reads a full request places it on the shared **request queue**. Its size is bounded by `queued.max.requests` (default 500). When the queue is full, network threads stop reading from sockets: natural **backpressure** on clients.', 'While a request from a connection is being processed, the network thread **mutes** that connection: it reads no further requests from it until the response is sent. This guarantees responses on a connection come back **in order**.'],
      c: ['key', 'One in-flight request per connection inside the broker → in-order responses per connection.'],
      add: ['rq'], f: [['net', 'rq', 'acc2', 'enqueue']], o: { rq: { hl: [0] }, note: { t: 'connection muted until the response for correlationId 4182 is sent' } }, m: ['4', '–', '–'] },
    { tag: 'CONCEPT', n: 'I/O threads', h: 'I/O (request handler) threads do the work',
      p: ['**I/O threads**, also called request handler threads (`num.io.threads`, default 8), take requests from the queue and process them: validate, check ACLs, append to the log for produce, read from the log for fetch, look up group state, and so on.', 'A Produce request with acks=1 is complete after the leader appends; the I/O thread creates the response and puts it on the network thread’s **response queue**.'],
      c: ['key', 'I/O threads run the API logic, including disk appends and reads.'],
      add: ['io', 'log'], f: [['rq', 'io', 'acc2', 'dequeue'], ['io', 'log', 'good', 'append']], o: { io: { s: 'good' } }, m: ['3', '62%', '–'] },
    { tag: 'CONCEPT', n: 'Response', h: 'Responses go back through the network thread',
      p: ['Each network thread has its own **response queue**. The I/O thread puts the response there; the network thread sends it on the socket and then **unmutes** the connection so the next request can be read.', 'For fetch responses, the network thread can use **zero-copy** `sendfile` to move log data from page cache directly to the socket (when not using TLS).'],
      c: ['tip', 'Response queue per network thread; send, then unmute the connection.'],
      add: ['resp'], f: [['io', 'resp', 'good', 'response'], ['resp', 'net', 'good', 'send'], ['net', 'cl', 'good', 'reply 4182']], o: { resp: { hl: [0] } } },
    { tag: 'CONCEPT', n: 'Purgatory', h: 'Purgatory: requests that must wait',
      p: ['Some requests cannot complete at once. A **Produce with acks=all** must wait until followers replicate the batch; a **Fetch** with `fetch.min.bytes` may wait for enough data, up to `fetch.max.wait.ms`. Instead of blocking an I/O thread, the broker parks the request in **purgatory**, a structure of delayed operations keyed by partition with a timer wheel.', 'When the high watermark advances or new data arrives, the matching delayed operations are completed, and their responses go to the response queue. If the timeout expires first, they complete with what is available (or a timeout error for produce).'],
      c: ['key', 'Purgatory parks waiting requests so I/O threads stay free.'],
      add: ['purg'], f: [['io', 'purg', 'warn', 'acks=all wait'], ['purg', 'resp', 'good', 'HW advanced']], o: { purg: { s: 'warn' }, note: { t: 'DelayedProduce(orders-1, offset 9120) completes when the HW ≥ 9121' } } },
    { tag: 'THEORY', n: 'Time breakdown', h: 'Theory: where request time goes',
      p: ['Kafka measures each request type in phases. **RequestQueueTimeMs**: waiting in the request queue. **LocalTimeMs**: processing on the leader (append or read). **RemoteTimeMs**: waiting in purgatory (followers for acks=all, data for fetch). **ThrottleTimeMs**: quota delay. **ResponseQueueTimeMs**: waiting in the response queue. **ResponseSendTimeMs**: writing to the socket. **TotalTimeMs** is their sum.', 'The phase that dominates points to the bottleneck: high queue time means too few I/O threads or slow processing; high local time means slow disks; high remote time means slow followers.'],
      table: [['Phase', 'Points to'], ['RequestQueueTimeMs', 'I/O threads saturated'], ['LocalTimeMs', 'Disk / log append cost'], ['RemoteTimeMs', 'Slow followers (acks=all) or idle fetch wait'], ['ResponseQueueTimeMs', 'Network threads saturated'], ['ResponseSendTimeMs', 'Slow clients / network']],
      c: ['key', 'TotalTime = queue + local + remote + throttle + response queue + send.'],
      o: { note: { t: 'Produce p99: queue 2 · local 3 · remote 18 · respQueue 0.5 · send 0.5 = 24 ms' } }, m: ['3', '62%', '24 ms'] },
    { tag: 'CASE', n: 'Saturation', h: 'Case: saturated request handlers',
      p: ['During a traffic peak, produce p99 rises to 400 ms. `RequestHandlerAvgIdlePercent` drops to 5% and `RequestQueueTimeMs` dominates TotalTime. The 8 I/O threads are all busy; requests wait in the queue.', 'Options: raise `num.io.threads` (if CPU and disks have headroom), reduce request count (larger producer batches, higher fetch.min.bytes), add brokers or spread partitions. If `NetworkProcessorAvgIdlePercent` is low instead, raise `num.network.threads`.'],
      c: ['warn', 'Idle % below ~20–30% sustained means threads are the bottleneck; check queue time first.'],
      o: { io: { s: 'bad', badge: '5% IDLE' }, rq: { c: ['P', 'P', 'F', 'P', 'F', 'P', 'M', 'P'], hl: [0, 1, 2, 3, 4, 5, 6, 7] }, note: { t: 'RequestQueueTimeMs p99 = 360 ms of 400 ms total' } }, m: ['!480', '!5%', '!400 ms'] },
    { tag: 'TRADE-OFF', n: 'Tuning', h: 'Trade-off: tuning threads and queues',
      p: ['More I/O threads help when requests wait in the queue and CPU/disks are not saturated; past that, they only add contention. A common rule is I/O threads ≈ number of disks or a bit more, and network threads ≈ enough to keep `NetworkProcessorAvgIdlePercent` above ~30%.', 'A larger `queued.max.requests` absorbs bursts but uses more memory and hides overload; a smaller one pushes back on clients sooner. `queued.max.request.bytes` can bound memory directly. Both thread counts can be changed dynamically with `kafka-configs.sh --entity-type brokers --alter`.'],
      c: ['tip', 'Tune by measurement: idle percentages and queue time, not by guesswork.'],
      o: { io: { s: 'good', badge: null, sub: 'num.io.threads=16' }, rq: { c: ['P', 'F'], hl: [] }, note: { t: 'After: idle 45%, produce p99 30 ms' } }, m: ['12', '45%', '30 ms'] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: the request path',
      table: [['Stage', 'Detail'], ['Acceptor', 'Accepts connections per listener'], ['Network threads', 'Read requests, send responses; mute per connection'], ['Request queue', 'queued.max.requests (500)'], ['I/O threads', 'num.io.threads (8), run API logic'], ['Purgatory', 'Delayed produce/fetch'], ['Metrics', 'Queue / local / remote / response / send times, idle %']],
      c: ['key', 'Read the time breakdown to see which stage is slow before changing any thread count.'],
      o: { io: { badge: null }, note: { t: 'Module 03 complete: controllers, ZooKeeper era, KRaft, operations, request path.' } } },
  ],
  code: { title: 'PYTHON · ANALYSE REQUEST TIME BREAKDOWN FROM JMX SAMPLES', src: `# Values as you would scrape from kafka.network:type=RequestMetrics,name=*,request=Produce (p99, ms)
samples = {
    "RequestQueueTimeMs": 360.0,
    "LocalTimeMs": 12.0,
    "RemoteTimeMs": 20.0,
    "ThrottleTimeMs": 0.0,
    "ResponseQueueTimeMs": 4.0,
    "ResponseSendTimeMs": 4.0,
}
idle = {"RequestHandlerAvgIdlePercent": 0.05, "NetworkProcessorAvgIdlePercent": 0.60}

HINTS = {
    "RequestQueueTimeMs": "I/O threads saturated: raise num.io.threads or reduce request rate",
    "LocalTimeMs": "slow log append/read: check disks and page cache",
    "RemoteTimeMs": "waiting on followers (acks=all) or fetch.max.wait",
    "ThrottleTimeMs": "client quota throttling",
    "ResponseQueueTimeMs": "network threads saturated: raise num.network.threads",
    "ResponseSendTimeMs": "slow clients or network",
}

total = sum(samples.values())
worst = max(samples, key=samples.get)
print(f"TotalTimeMs ~ {total:.0f} ms; dominant phase {worst} = {samples[worst] / total:.0%}")
print("hint:", HINTS[worst])
for name, value in idle.items():
    if value < 0.3:
        print(f"{name} = {value:.0%} -> under 30%, threads are a bottleneck")` },
  quiz: [
    ['What does num.network.threads control?', ['Disk threads', 'Network processor threads per listener', 'Producer threads', 'Partitions'], 1, 'Default 3.'],
    ['Why are responses on one connection always in order?', ['TCP alone', 'The broker mutes a connection while one of its requests is being processed', 'Clients sort them', 'Only one thread exists'], 1, 'Muting.'],
    ['High RemoteTimeMs for Produce usually means…', ['Slow disk on leader', 'Waiting for followers to replicate (acks=all)', 'Too few network threads', 'Quotas'], 1, 'Purgatory wait.'],
  ],
},
};
