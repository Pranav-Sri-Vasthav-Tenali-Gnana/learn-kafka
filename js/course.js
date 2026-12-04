// Syllabus: tracks (g), modules and lesson outlines. Lesson content lives in js/lessons/<id>.js,
// question banks in js/tests/<id>.js. `r` = further reading (chapter references only; all text is original).
// KDG = Kafka: The Definitive Guide, 2nd ed. (Shapira, Palino, Sivaram, Petty) · DEDS = Designing Event-Driven Systems (Stopford)
// DDIA = Designing Data-Intensive Applications (Kleppmann) · Docs = Apache Kafka documentation (kafka.apache.org/documentation) · KIP-n = Kafka Improvement Proposal n
export const MODULES = [
  { g: 'Foundations', id: 'm01', t: 'Kafka Fundamentals', c: '#fbbf24', lv: 'Beginner', r: 'KDG ch.1–2 · DDIA ch.11 · DEDS ch.3', d: 'Why a distributed log, and the vocabulary of everything that follows: topics, partitions, offsets, records, brokers and clients.', ls: [
    ['why-kafka', 'Why Kafka: The Log as a Backbone', 'Point-to-point integrations, queues vs pub/sub vs logs, and what Kafka is used for.'],
    ['core-concepts', 'Topics, Partitions, Offsets & Records', 'The record anatomy, ordering per partition, and offsets as consumer positions.'],
    ['brokers-clients', 'Brokers, Clusters & Clients', 'Bootstrap servers, metadata requests, leaders and how clients find partitions.'],
    ['first-pipeline', 'Your First Producer & Consumer', 'A local KRaft cluster, the CLI tools, and Python with confluent-kafka.'],
    ['kafka-vs-queues', 'Kafka vs Message Queues', 'RabbitMQ, SQS, Pulsar and Kafka’s own queues (share groups): picking the right tool.'] ] },
  { g: 'Foundations', id: 'm02', t: 'Storage Internals', c: '#2dd4bf', lv: 'Intermediate', r: 'KDG ch.6 · Docs: Design §4.1–4.8, Implementation', d: 'What a partition looks like on disk: segments, indexes, the batch format, the page cache, retention and compaction.', ls: [
    ['log-segments', 'The Partition Log on Disk: Segments', 'Directory layout, the active segment, rolling, and why appends are cheap.'],
    ['offset-indexes', 'Offset & Time Indexes', 'Sparse .index and .timeindex files and how a fetch finds its bytes.'],
    ['record-batches', 'Record Batches, Page Cache & Zero-Copy', 'The v2 batch format, CRCs, the OS page cache and sendfile.'],
    ['retention', 'Retention & Deleting Data', 'Time and size retention, segment granularity, log start offset and DeleteRecords.'],
    ['log-compaction', 'Log Compaction', 'Keep the latest value per key: the cleaner, dirty ratio, tombstones and compact+delete.'] ] },

  { g: 'The Cluster', id: 'm03', t: 'Controllers & KRaft', c: '#60a5fa', lv: 'Intermediate', r: 'KDG ch.6 · Docs: KRaft, Operations · KIP-500, KIP-595, KIP-631', d: 'Who decides leaders and holds metadata: the controller, the ZooKeeper era, KRaft quorums and what happens inside a broker.', ls: [
    ['controller', 'The Controller’s Job', 'Cluster metadata, leader election on failure, and propagating changes to brokers.'],
    ['zookeeper-era', 'The ZooKeeper Era & Why It Ended', 'Znodes, controller epochs, slow failover and the partition ceiling.'],
    ['kraft', 'KRaft: Metadata as a Raft Log', '__cluster_metadata, the quorum, leader election, snapshots and broker heartbeats.'],
    ['kraft-ops', 'Running KRaft: Roles, Quorums & Migration', 'process.roles, combined vs dedicated controllers, dynamic quorums and ZK → KRaft.'],
    ['request-processing', 'Inside a Broker: Request Processing', 'Network threads, the request queue, I/O threads, purgatory and request metrics.'] ] },
  { g: 'The Cluster', id: 'm04', t: 'Replication & Durability', c: '#4ade80', lv: 'Advanced', r: 'KDG ch.6–7 · Docs: Design §4.7 Replication · KIP-101, KIP-966', d: 'How Kafka keeps copies: followers fetching, the in-sync replica set, the high watermark, acks and what can still go wrong.', ls: [
    ['leaders-followers', 'Leaders, Followers & Fetch Replication', 'Replicas pull from the leader; replication factor, preferred leaders and rack awareness.'],
    ['isr-high-watermark', 'ISR, High Watermark & Log End Offset', 'Who is in sync, when a record becomes committed and visible.'],
    ['acks-min-isr', 'acks & min.insync.replicas', 'acks=0/1/all, NotEnoughReplicas and the durability–availability dial.'],
    ['leader-epochs', 'Leader Election, Epochs & Truncation', 'Leader epochs, divergent logs and why high-watermark truncation lost data.'],
    ['unclean-election', 'Unclean Election & Durability Trade-offs', 'Choosing availability over data, fsync, ELR and designing for no data loss.'] ] },

  { g: 'Clients', id: 'm05', t: 'Producers in Depth', c: '#f472b6', lv: 'Intermediate', r: 'KDG ch.3 · Docs: Producer configs · KIP-98, KIP-480, KIP-679', d: 'Everything between send() and a committed record: serialisers, partitioners, batching, compression, retries, ordering and idempotence.', ls: [
    ['producer-anatomy', 'Producer Anatomy: From send() to Broker', 'Serialiser, partitioner, record accumulator, sender thread and callbacks.'],
    ['batching-compression', 'Batching, linger.ms & Compression', 'batch.size, linger, compression codecs and the throughput–latency trade-off.'],
    ['partitioners', 'Keys & Partitioners', 'murmur2 hashing, the sticky partitioner, custom partitioners and hot keys.'],
    ['retries-ordering', 'Retries, Timeouts & Ordering', 'delivery.timeout.ms, retriable errors and max.in.flight.requests.per.connection.'],
    ['idempotent-producer', 'The Idempotent Producer', 'Producer IDs, epochs and sequence numbers: no duplicates, ordering kept.'],
    ['producer-tuning', 'Producer Tuning & Error Handling', 'buffer.memory, max.block.ms, back-pressure, error classes and producer metrics.'] ] },
  { g: 'Clients', id: 'm06', t: 'Consumers in Depth', c: '#a78bfa', lv: 'Intermediate', r: 'KDG ch.4 · Docs: Consumer configs · KIP-345, KIP-429, KIP-848', d: 'Consumer groups, the poll loop, offset commits, rebalancing protocols old and new, and lag.', ls: [
    ['consumer-groups', 'Consumer Groups & Partition Assignment', 'One partition, one consumer per group; the group coordinator and assignors.'],
    ['poll-loop', 'The Poll Loop', 'Fetch sizing, max.poll.records, heartbeats, session and poll timeouts.'],
    ['offset-commits', 'Committing Offsets', '__consumer_offsets, auto vs manual, sync vs async, and where duplicates come from.'],
    ['rebalancing', 'Rebalancing: Eager vs Cooperative', 'Stop-the-world rebalances, incremental cooperative rebalancing and listeners.'],
    ['static-new-protocol', 'Static Membership & the New Group Protocol', 'group.instance.id, and KIP-848’s broker-driven reconciliation.'],
    ['consumer-lag', 'Lag, Scaling & Parallel Processing', 'Measuring lag, adding partitions and consumers, and processing in parallel safely.'] ] },

  { g: 'Guarantees', id: 'm07', t: 'Delivery Semantics & Exactly-Once', c: '#fb923c', lv: 'Advanced', r: 'KDG ch.7–8 · Docs: Design §4.6 · KIP-98, KIP-447, KIP-890', d: 'At-most, at-least and exactly once; Kafka transactions inside out; and exactly-once with the outside world.', ls: [
    ['delivery-semantics', 'At-Most, At-Least & Exactly Once', 'Where loss and duplicates come from on the produce and consume sides.'],
    ['transactions', 'Kafka Transactions', 'transactional.id, the transaction coordinator, markers, two-phase commit and fencing.'],
    ['read-committed', 'Read Committed & the Last Stable Offset', 'isolation.level, the LSO, aborted transactions and hanging transactions.'],
    ['eos-pipeline', 'Exactly-Once Consume–Transform–Produce', 'sendOffsetsToTransaction, group metadata fencing and EOS v2.'],
    ['eos-external', 'Exactly-Once with External Systems', 'Idempotent sinks, dedup keys, storing offsets with results, and the limits of EOS.'] ] },
  { g: 'Guarantees', id: 'm08', t: 'Schemas & Data Contracts', c: '#38bdf8', lv: 'Intermediate', r: 'KDG ch.3 · DEDS ch.13 · DDIA ch.4', d: 'Encoding events so many teams can evolve them safely: formats, Schema Registry, compatibility and event design.', ls: [
    ['serialization', 'Serialisation Formats: JSON, Avro, Protobuf', 'Size, speed, schemas and how each format handles change.'],
    ['schema-registry', 'Schema Registry', 'The wire format, schema IDs, subjects and naming strategies.'],
    ['compatibility', 'Compatibility Modes & Schema Evolution', 'Backward, forward, full and transitive, and safe upgrade order.'],
    ['event-design', 'Event Design & Data Contracts', 'Event types, keys, envelopes, topic design and contracts between teams.'] ] },

  { g: 'Ecosystem', id: 'm09', t: 'Kafka Connect & CDC', c: '#facc15', lv: 'Intermediate', r: 'KDG ch.9 · Docs: Kafka Connect · Debezium docs', d: 'Move data in and out without writing consumers: Connect workers, connectors, transforms, error handling and change data capture.', ls: [
    ['connect-architecture', 'Kafka Connect Architecture', 'Workers, connectors, tasks, converters and distributed mode.'],
    ['source-sink', 'Source & Sink Connectors', 'JDBC, S3 and Elasticsearch connectors, offsets and delivery guarantees.'],
    ['smts-errors', 'Single Message Transforms & Error Handling', 'SMT chains, predicates, errors.tolerance and dead-letter topics.'],
    ['debezium-cdc', 'Change Data Capture with Debezium', 'Reading the binlog/WAL, snapshots, the change event envelope and pitfalls.'] ] },
  { g: 'Ecosystem', id: 'm10', t: 'Kafka Streams & ksqlDB', c: '#34d399', lv: 'Advanced', r: 'KDG ch.14 · DEDS ch.6, 14–15 · DDIA ch.11', d: 'Stream processing as a library: topologies, KTables, state stores, windows, joins, repartitioning and ksqlDB.', ls: [
    ['streams-basics', 'Kafka Streams: Topologies & KStreams', 'Sources, processors and sinks, stateless operations, tasks and threads.'],
    ['ktables', 'KTables, GlobalKTables & Stream–Table Duality', 'Changelog semantics, aggregations and when to use a GlobalKTable.'],
    ['state-stores', 'State Stores, Changelogs & Standbys', 'RocksDB stores, changelog topics, restoration and interactive queries.'],
    ['windowing', 'Windowing & Time', 'Event time, tumbling/hopping/session windows, grace periods and suppression.'],
    ['joins-repartition', 'Joins & Repartitioning', 'Stream–stream, stream–table and table–table joins, co-partitioning and foreign-key joins.'],
    ['ksqldb-alternatives', 'ksqlDB, Flink & Python Options', 'SQL over streams, persistent queries, and when to use Flink or a Python framework.'] ] },

  { g: 'Production', id: 'm11', t: 'Security', c: '#f87171', lv: 'Advanced', r: 'KDG ch.11 · Docs: Security §7', d: 'Encrypt, authenticate, authorise and limit: listeners, TLS, SASL mechanisms, ACLs and quotas.', ls: [
    ['tls-listeners', 'Listeners & Encryption with TLS', 'Listener names, advertised listeners, TLS and mutual TLS.'],
    ['sasl', 'Authentication with SASL', 'PLAIN, SCRAM, OAUTHBEARER and GSSAPI, and how to choose.'],
    ['acls', 'Authorisation with ACLs', 'Principals, resources, operations, prefixed ACLs and least privilege.'],
    ['quotas', 'Quotas & Multi-Tenancy', 'Produce/fetch byte-rate and request quotas, throttling and tenant isolation.'] ] },
  { g: 'Production', id: 'm12', t: 'Operations & Performance', c: '#c084fc', lv: 'Advanced', r: 'KDG ch.2, 10, 12–13 · Docs: Operations §6 · KIP-405', d: 'Size, tune, monitor, scale and upgrade a cluster, and move old data to tiered storage.', ls: [
    ['sizing', 'Cluster Sizing & Partition Count', 'Throughput, disk, network and the right number of partitions.'],
    ['broker-tuning', 'Broker, JVM & OS Tuning', 'Threads, log flush, page cache, file descriptors, GC and disks.'],
    ['monitoring', 'Monitoring: Metrics That Matter', 'Under-replicated partitions, request latency, lag and alerting.'],
    ['reassignment', 'Reassigning Partitions & Scaling Out', 'kafka-reassign-partitions, throttles, Cruise Control and decommissioning.'],
    ['upgrades', 'Rolling Restarts & Upgrades', 'Controlled shutdown, metadata.version, feature flags and client compatibility.'],
    ['tiered-storage', 'Tiered Storage', 'Local vs remote segments, the remote log manager and when tiering pays off.'] ] },
  { g: 'Production', id: 'm13', t: 'Multi-Cluster & Disaster Recovery', c: '#22d3ee', lv: 'Advanced', r: 'KDG ch.10 · Docs: Geo-replication (MirrorMaker 2)', d: 'More than one cluster: architectures, MirrorMaker 2, offset translation and failing over without losing your place.', ls: [
    ['multi-cluster', 'Multi-Cluster Architectures', 'Hub-and-spoke, active-passive, active-active and stretch clusters.'],
    ['mirrormaker2', 'MirrorMaker 2', 'Source and checkpoint connectors, replication policies, offset syncs and loops.'],
    ['disaster-recovery', 'Disaster Recovery & Failover', 'RPO/RTO, failing over consumers, failback and testing DR.'] ] },

  { g: 'Patterns & Project', id: 'm14', t: 'Event-Driven Patterns', c: '#fdba74', lv: 'Advanced', r: 'DEDS ch.5, 7, 9, 11–12 · DDIA ch.11–12', d: 'Designing systems around Kafka: events vs commands, outbox, event sourcing and CQRS, retries and DLQs, and sagas.', ls: [
    ['event-driven', 'Events, Commands & Event-Driven Architecture', 'Notification vs state transfer, choreography vs orchestration.'],
    ['outbox', 'The Transactional Outbox', 'Avoiding dual writes with an outbox table and CDC.'],
    ['event-sourcing-cqrs', 'Event Sourcing & CQRS', 'Events as the source of truth, projections and read models.'],
    ['retries-dlq', 'Retry Topics & Dead-Letter Queues', 'Blocking vs non-blocking retries, backoff topics and poison pills.'],
    ['sagas', 'Sagas & Distributed Workflows', 'Long-running transactions with compensation, choreographed or orchestrated.'] ] },
  { g: 'Patterns & Project', id: 'm15', t: 'Capstone: An Order Pipeline', c: '#e879f9', lv: 'Project', r: 'KDG ch.3–4, 7–9, 14 · DEDS ch.15', d: 'A guided end-to-end project: design, build, harden and defend a Kafka-based order pipeline.', ls: [
    ['capstone-design', 'Project 1: Design the Pipeline', 'Requirements, topics, keys, partitions, schemas and data flow.'],
    ['capstone-build', 'Project 2: Build Producers, Consumers & Streams', 'Outbox + Debezium, an EOS enrichment service and a sink.'],
    ['capstone-production', 'Project 3: Harden for Production', 'Security, monitoring, failure drills, capacity and runbooks.'],
    ['kafka-interview', 'Kafka Interview Questions & Troubleshooting', 'The questions you will be asked, and how to debug lag, loss and rebalances.'] ] },
];

// Modules whose lessons and question banks are written. Others show as "coming soon".
export const READY = new Set(['m01', 'm02', 'm03', 'm04', 'm05', 'm06', 'm07', 'm08', 'm09', 'm10', 'm11', 'm12', 'm13', 'm14', 'm15']);

export const LESSONS = [];
MODULES.forEach((m, mi) => m.ls.forEach(([id, t, sub], li) => LESSONS.push({ id, t, sub, m, mi, li })));
export const byId = Object.fromEntries(LESSONS.map(l => [l.id, l]));
export const files = m => m.f || [m.id];
