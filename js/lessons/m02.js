// Module 02 · Storage Internals (KDG ch.6, Docs §4–5). Original text; books cited as further reading.
export default {
'log-segments': {
  min: 18, ref: 'KDG ch.6 (Physical Storage: Partition Allocation, File Management) · Docs: Implementation §5.4 Log',
  learn: ['Read a partition directory: .log, .index, .timeindex, .snapshot and checkpoint files', 'Explain segments, the active segment and the base-offset file names', 'Know every reason a segment rolls (size, time, index full)', 'Understand why closed segments are immutable and why that matters', 'Explain flushing, page cache and recovery after an unclean shutdown'],
  met: ['Segments', 'Active segment', 'Open files'],
  nodes: {
    dir: { k: 'doc', x: 140, y: 110, l: '/data/kafka/orders-0/', i: 'folder', sub: 'one directory per partition', w: 230 },
    s0: { k: 'chips', x: 520, y: 110, w: 330, l: 'segment 00000000000000000000', c: ['.log', '.index', '.timeindex'] },
    s1: { k: 'chips', x: 520, y: 210, w: 330, l: 'segment 00000000000000368769', c: ['.log', '.index', '.timeindex'] },
    s2: { k: 'chips', x: 520, y: 310, w: 330, l: 'segment 00000000000000737538 (active)', c: ['.log', '.index', '.timeindex'] },
    prod: { x: 880, y: 310, l: 'Appends', i: 'play', sub: 'produce requests', w: 150 },
    chk: { k: 'doc', x: 140, y: 300, l: 'Checkpoints', i: 'doc', sub: 'recovery-point · HW · log-start', w: 220 },
    note: { k: 'text', x: 520, y: 440, w: 460, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Directory', h: 'A partition is a directory',
      p: ['Each broker has one or more log directories (`log.dirs`, e.g. `/data/kafka`). Every partition replica the broker hosts gets its own sub-directory named `<topic>-<partition>`, such as `orders-0`. Nothing else in Kafka is more “physical” than this: the log is a set of files in that directory.', 'Inside you find **segments** (groups of three files with the same name), a `.snapshot` file per segment holding producer state for idempotence, `leader-epoch-checkpoint` (offsets where each leader epoch began) and `partition.metadata` (the topic id).'],
      c: ['key', 'Partition = directory <topic>-<n> on each replica broker; its log is a sequence of segment files.'],
      show: ['dir', 'note'], o: { note: { t: '$ ls /data/kafka/orders-0/  → 00000000000000000000.log .index .timeindex .snapshot leader-epoch-checkpoint partition.metadata' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Segments', h: 'The log is split into segments',
      p: ['One huge file per partition would make deletion and compaction painful, so the log is split into **segments**. Each segment is named after its **base offset**, the offset of its first record, zero-padded to 20 digits: `00000000000000368769.log` starts at offset 368,769.', 'Each segment has a `.log` file (the record batches), a sparse `.index` (offset → byte position) and a `.timeindex` (timestamp → offset). To find offset 500,000 the broker picks the segment with the largest base offset ≤ 500,000, here the second one.'],
      c: ['key', 'Segment file names are base offsets; finding the right segment is a floor lookup on base offsets.'],
      add: ['s0', 's1', 's2'], o: { note: { t: 'Offset 500,000 → segment with largest base ≤ 500,000 → 00000000000000368769' } }, m: ['3', '?', '9'] },
    { tag: 'CONCEPT', n: 'Active segment', h: 'Only the active segment is written',
      p: ['New batches are always appended to the newest segment, the **active segment**. All earlier segments are **closed** and never modified again (except by compaction, which writes new files). An append is just a write at the end of one file, sequential I/O.', 'Because closed segments are immutable, retention can delete them as whole files, the cleaner can rewrite them in the background, tiered storage can copy them to object storage, and readers need no locks to read them.'],
      c: ['key', 'Appends touch only the active segment; closed segments are immutable, so deleting, copying and cleaning are cheap and safe.'],
      add: ['prod'], f: [['prod', 's2', 'acc2', 'append']], o: { s2: { hl: [0, 1, 2] }, s0: { dim: [0, 1, 2] }, s1: { dim: [0, 1, 2] }, note: { t: 'Active: 737538 (writable) · closed: 0 and 368769 (immutable)' } }, m: ['3', '737538', '9'] },
    { tag: 'CONCEPT', n: 'Rolling', h: 'When does a segment roll?',
      p: ['The broker closes the active segment and starts a new one when: the segment reaches `segment.bytes` (`log.segment.bytes`, default 1 GiB); the segment is older than `segment.ms` (`log.roll.hours`, default 7 days) measured from its first record’s timestamp; its offset or time index is full (`segment.index.bytes`, default 10 MB); or an offset would not fit as a 32-bit delta from the base offset.', 'The new segment’s base offset is the next offset to be written. Small `segment.bytes` makes retention more precise but creates many files; very large segments delay deletion.'],
      table: [['Trigger', 'Config (topic / broker)', 'Default'], ['Size', 'segment.bytes / log.segment.bytes', '1 GiB'], ['Age', 'segment.ms / log.roll.ms (hours)', '7 days'], ['Index full', 'segment.index.bytes / log.index.size.max.bytes', '10 MB'], ['Offset overflow', 'relative offset > 2³¹−1', '—']],
      c: ['tip', 'Segments roll on size, age, a full index or offset overflow; the new base offset = next offset.'],
      o: { s2: { l: 'segment 00000000000000737538 (closed)', hl: [], dim: [0, 1, 2] }, note: { t: '1 GiB reached → roll → new active segment starts at the next offset' } }, m: ['3 → 4', 'rolling…', '9 → 12'] },
    { tag: 'THEORY', n: 'Why it is cheap', h: 'Theory: appends, page cache and no fsync',
      p: ['Kafka writes into the operating system’s **page cache** and returns; the kernel flushes dirty pages to disk in the background. By default Kafka does **not** call fsync per message (`flush.messages` and `flush.ms` are effectively infinite). Durability comes from **replication**: a record acknowledged with `acks=all` is in the memory of several brokers, which is very unlikely to be lost at the same moment.', 'Reads of recent data hit the page cache, so a broker with lots of RAM free for the OS serves most consumers from memory. This is why the JVM heap is kept modest (around 6 GB) and the rest of the RAM is left to the page cache.'],
      c: ['warn', 'Kafka trusts replication, not fsync, for durability. Forcing fsync per write costs a lot of throughput.'],
      o: { note: { t: 'write() → page cache → OS flush later · durability = copies on several brokers' } } },
    { tag: 'CONCEPT', n: 'Checkpoint files', h: 'Checkpoint files in the log directory',
      p: ['At the root of each log directory the broker keeps small checkpoint files: **recovery-point-offset-checkpoint** (per partition, the offset up to which data is known flushed to disk), **replication-offset-checkpoint** (each partition’s high watermark), **log-start-offset-checkpoint** (first offset still readable, after deletions) and **cleaner-offset-checkpoint** (how far compaction has cleaned). `meta.properties` holds the cluster id and node id written by `kafka-storage format`.', 'These let a restarting broker know what to verify and where each partition’s readable range begins.'],
      c: ['tip', 'Checkpoints record recovery point, high watermark, log start offset and cleaner progress per partition.'],
      add: ['chk'], f: [['chk', 'dir', 'dim', '']], o: { note: { t: 'recovery-point-offset-checkpoint: orders 0 737538 · replication-offset-checkpoint: orders 0 741020' } } },
    { tag: 'CASE', n: 'Recovery', h: 'Recovery after an unclean shutdown',
      p: ['On a clean shutdown the broker flushes everything and leaves a clean-shutdown marker, so the next start is quick. After a crash or power loss, the broker scans every segment **after the recovery point**: it validates each batch’s CRC, rebuilds the indexes for those segments and **truncates** any torn or corrupt tail. Then the partition rejoins replication and catches up from the leader.', 'With thousands of partitions this scan can take long; `num.recovery.threads.per.data.dir` (default 1) controls the parallelism, and raising it shortens restarts after crashes.'],
      c: ['key', 'Unclean restart: re-validate segments after the recovery point, rebuild indexes, truncate a torn tail, then catch up from the leader.'],
      o: { s2: { bad: [0], hl: [], dim: [1, 2] }, note: { t: 'Crash → scan from recovery point, CRC check, truncate torn batch, rebuild .index' } }, m: ['4', 'recovering', '12'] },
    { tag: 'CONCEPT', n: 'File handles', h: 'Open files and memory maps',
      p: ['A broker keeps every segment’s log and index files open, and **memory-maps** index files. With 2,000 partition replicas and 50 segments each, that is 100,000 segments, around 300,000 file handles and 200,000 memory maps. Raise the OS limits: open files (`ulimit -n`, often 100,000+) and `vm.max_map_count` (often 262,144 or more).', 'Running out of file descriptors or maps produces confusing errors (“Too many open files”, `Map failed`) and can crash a broker, so this belongs on every provisioning checklist.'],
      c: ['warn', 'Partitions × segments × 3 files: set a high open-file limit and vm.max_map_count before going to production.'],
      o: { s2: { bad: [], dim: [] }, note: { t: '2,000 replicas × 50 segments × 3 files ≈ 300,000 handles; 2 index maps per segment ≈ 200,000 maps' } }, m: ['50 / partition', '1 per partition', '!≈ 300k'] },
    { tag: 'CASE', n: 'Several disks', h: 'Multiple log directories (JBOD)',
      p: ['`log.dirs` can list several disks (JBOD). New partitions go to the directory with the fewest partitions (not the least bytes), so imbalance can grow; `kafka-reassign-partitions` can move a replica between directories of one broker. If one disk fails, KRaft clusters (3.7+, KIP-858) mark that directory offline and move leadership for its partitions elsewhere while the broker keeps serving the rest.', 'The alternative is RAID 10 under a single directory: simpler failure handling, at the cost of capacity.'],
      c: ['tip', 'JBOD gives capacity and parallel disks; plan for per-directory balance and disk-failure handling.'],
      o: { dir: { sub: 'log.dirs=/data1,/data2,/data3' }, note: { t: 'Partition placement by count of partitions per dir, not by bytes used' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: segments',
      table: [['Concept', 'Takeaway'], ['Directory', '<topic>-<partition> per replica'], ['Segment', '.log + .index + .timeindex, named by base offset'], ['Active segment', 'Only file written; others immutable'], ['Roll', 'Size 1 GiB, age 7 d, index full, offset overflow'], ['Durability', 'Page cache + replication, no fsync per write'], ['Recovery', 'Rescan after recovery point, truncate tail'], ['Limits', 'File handles and mmaps scale with segments']],
      c: ['key', 'A partition is an append-only series of immutable segment files plus small checkpoints; that layout explains retention, compaction and recovery.'],
      o: { s2: { bad: [], dim: [], hl: [0, 1, 2] }, note: { t: 'Next: how .index and .timeindex find a byte position.' } } },
  ],
  code: { title: 'PYTHON · A SEGMENTED LOG WITH ROLLING AND FLOOR LOOKUP', src: `import bisect

class Segment:
    def __init__(self, base_offset):
        self.base_offset, self.records, self.size = base_offset, [], 0
    @property
    def name(self):
        return f"{self.base_offset:020d}.log"          # zero-padded base offset

class PartitionLog:
    def __init__(self, segment_bytes=1000):
        self.segment_bytes = segment_bytes
        self.segments = [Segment(0)]
        self.next_offset = 0

    def append(self, value: bytes):
        active = self.segments[-1]
        if active.size + len(value) > self.segment_bytes:   # roll on size
            active = Segment(self.next_offset)
            self.segments.append(active)
        active.records.append(value); active.size += len(value)
        self.next_offset += 1
        return self.next_offset - 1

    def segment_for(self, offset):
        bases = [s.base_offset for s in self.segments]
        return self.segments[bisect.bisect_right(bases, offset) - 1]  # floor lookup

    def read(self, offset):
        seg = self.segment_for(offset)
        return seg.records[offset - seg.base_offset]

log = PartitionLog(segment_bytes=300)
for i in range(20):
    log.append(f"order-{i}:".encode() + b"x" * 40)
print([s.name for s in log.segments])
print("offset 13 lives in", log.segment_for(13).name, "->", log.read(13)[:9])` },
  quiz: [
    ['What is segment 00000000000000368769.log?', ['The 368,769th segment', 'The segment whose first record has offset 368,769', 'A file of 368,769 bytes', 'A checkpoint'], 1, 'Named by base offset.'],
    ['Which segment files are modified by normal appends?', ['All of them', 'Only the active segment', 'Only the oldest', 'The index files of every segment'], 1, 'Closed segments are immutable.'],
    ['By default, how does Kafka make acknowledged data durable?', ['fsync after every batch', 'Replication to several brokers; the OS flushes the page cache later', 'Writing to ZooKeeper', 'Battery-backed RAM only'], 1, 'Replication, not fsync.'],
  ],
},

'offset-indexes': {
  min: 17, ref: 'KDG ch.6 (Indexes) · Docs: Implementation §5.4 · KIP-33 (time index)',
  learn: ['Describe the .index entry format: relative offset + file position', 'Explain why the index is sparse and how log.index.interval.bytes controls it', 'Walk through a fetch: segment floor lookup, index binary search, forward scan', 'Describe the .timeindex and how offsetsForTimes and time retention use it', 'Know index sizing, memory mapping and rebuild behaviour'],
  met: ['Lookup step', 'Bytes scanned', 'Index entries'],
  nodes: {
    req: { x: 110, y: 90, l: 'Fetch offset 368,900', i: 'search', w: 200 },
    segs: { k: 'chips', x: 520, y: 90, w: 380, l: 'segments (base offsets)', c: ['0', '368769', '737538'] },
    idx: { k: 'chips', x: 520, y: 220, w: 420, l: '.index (relative offset → position)', c: ['0→0', '52→4120', '104→8233', '157→12301', '209→16450'], mono: true },
    log: { k: 'chips', x: 520, y: 340, w: 420, l: '.log (batches by byte position)', c: ['@0', '@4120', '@8233', '@12301', '@14280', '@16450'], mono: true },
    tidx: { k: 'chips', x: 160, y: 340, w: 230, l: '.timeindex (ts → rel. offset)', c: ['09:00→0', '09:05→104', '09:10→209'], mono: true },
    note: { k: 'text', x: 520, y: 455, w: 460, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'The problem', h: 'Finding offset N inside a 1 GiB file',
      p: ['A consumer asks for offset 368,900 of `orders-0`. The broker must return the bytes of the batch containing that offset. Scanning a gigabyte file from the start for every fetch would be hopeless, and keeping a full offset → position map in memory for billions of records would be too large.', 'Kafka’s answer has three levels: a floor lookup among **segments**, a binary search in a small **sparse index**, and a short **forward scan** in the log file.'],
      c: ['key', 'Three-level lookup: segment by base offset → sparse index binary search → short forward scan.'],
      show: ['req', 'segs', 'note'], o: { note: { t: 'Goal: byte position of the batch containing offset 368,900' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Pick the segment', h: 'Step 1: floor lookup on base offsets',
      p: ['The broker keeps each partition’s segments in a sorted in-memory map keyed by base offset. The segment for offset 368,900 is the one with the largest base offset ≤ 368,900: **368769**. The relative offset inside it is 368,900 − 368,769 = **131**.', 'Offsets outside [log start offset, log end offset) are rejected with `OFFSET_OUT_OF_RANGE`, and the consumer then applies its `auto.offset.reset` policy.'],
      c: ['key', 'Segment = floor(base offsets ≤ target); relative offset = target − base offset.'],
      f: [['req', 'segs', 'acc2', 'floor']], o: { segs: { hl: [1] }, note: { t: 'Segment 368769 · relative offset 131' } }, m: ['segment', '0', '–'] },
    { tag: 'CONCEPT', n: 'Index format', h: 'The offset index: 8 bytes per entry',
      p: ['Each `.index` entry is **8 bytes**: a 4-byte offset **relative** to the segment’s base offset and a 4-byte **physical position** in the `.log` file. Relative offsets are why a segment cannot span more than 2³¹ offsets, and why a full index rolls the segment.', 'The index is **sparse**: the broker adds an entry only after roughly `log.index.interval.bytes` (default **4096**) bytes of batches have been appended since the last entry, and always at batch boundaries. A 1 GiB segment therefore has about 262,000 entries, about 2 MB.'],
      table: [['Field', 'Size', 'Example'], ['Relative offset', '4 bytes', '104'], ['Position in .log', '4 bytes', '8233'], ['Entry interval', '~4096 B of log', 'log.index.interval.bytes']],
      c: ['key', 'Index entry = (relative offset, byte position), one per ~4 KB of log: small enough to binary-search in memory.'],
      add: ['idx'], o: { note: { t: '1 GiB ÷ 4 KiB ≈ 262,144 entries × 8 B ≈ 2 MiB index' } }, m: ['index', '0', '≈ 262k'] },
    { tag: 'CONCEPT', n: 'Binary search', h: 'Step 2: binary search the index',
      p: ['The broker binary-searches the memory-mapped index for the **largest entry with relative offset ≤ 131**: that is `104 → 8233`. It now knows the batch holding offset 104 starts at byte 8,233, and offset 131 is somewhere at or after it.', 'Index files are memory-mapped, so a hot index lives in the page cache. Kafka also optimises the search to stay within the most recently used tail of the index (the entries consumers near the head touch), which keeps those pages warm.'],
      c: ['tip', 'Binary search gives the closest indexed position at or before the target; never past it.'],
      f: [['segs', 'idx', 'acc2', 'search']], o: { idx: { hl: [2], dim: [0, 1, 3, 4] }, note: { t: 'largest entry ≤ 131 → (104 → 8233)' } }, m: ['index', '0', '≈ 262k'] },
    { tag: 'CONCEPT', n: 'Forward scan', h: 'Step 3: scan forward in the log',
      p: ['From byte 8,233 the broker reads batch headers (base offset and length) and skips forward until it finds the batch whose offset range contains 131. Because index entries are at most about 4 KB apart, this scan reads only a few kilobytes.', 'It then returns data **from the start of that batch** up to the fetch size limit. The batch may contain records before 131; the consumer client discards them. This is why a fetch response can contain “earlier” records and why clients always filter by offset.'],
      c: ['key', 'Kafka serves whole batches; the client drops records before the requested offset.'],
      add: ['log'], f: [['idx', 'log', 'acc2', '@8233']], o: { log: { hl: [3], dim: [0, 1] }, note: { t: 'Scan @8233 → @12301 contains 128–140 → send from @12301' } }, m: ['scan', '≈ 4 KB', '≈ 262k'] },
    { tag: 'THEORY', n: 'Why sparse', h: 'Theory: dense vs sparse indexes',
      p: ['A dense index (one entry per record) for a segment of 10 million small records would be 80 MB; a sparse one is about 2 MB. Sparse indexes trade a few kilobytes of sequential scanning, which is nearly free when the data is in the page cache, for a 40× smaller index that stays in memory.', 'This is the same idea as the sparse index over sorted SSTable files in LSM-tree databases (DDIA ch.3): the data is sorted by key (here, offset), so one entry per block is enough.'],
      table: [['', 'Dense', 'Sparse (Kafka)'], ['Entries / 1 GiB of 100 B records', '~10.7 million', '~262,000'], ['Index size', '~86 MB', '~2 MB'], ['Extra scan per lookup', '0', '≤ ~4 KB']],
      c: ['key', 'Sorted data needs only a sparse index: a tiny scan buys a much smaller, cache-resident index.'],
      o: { note: { t: 'Offsets are sorted within a segment → one entry per ~4 KB suffices' } } },
    { tag: 'CONCEPT', n: 'Time index', h: 'The time index: 12 bytes per entry',
      p: ['`.timeindex` entries are **12 bytes**: an 8-byte timestamp and a 4-byte relative offset. Entries are added at the same sparse interval and store the **maximum timestamp seen so far**, so the index is monotonic even when record timestamps are not.', 'It answers two questions: **ListOffsets by time** (`offsetsForTimes`, `--reset-offsets --to-datetime`): find the earliest offset whose timestamp ≥ T, via segment max timestamps, binary search, then scan. And **time-based retention**: a segment’s largest timestamp (the last time index entry) decides when the whole segment expires.'],
      c: ['key', 'Time index: (max timestamp so far, relative offset); used for seek-by-time and time-based retention.'],
      add: ['tidx'], f: [['tidx', 'log', 'acc2', 'ts → offset']], o: { tidx: { hl: [1] }, note: { t: 'offsetsForTimes(09:04) → entry 09:05 → offset ~104 → scan for first ts ≥ 09:04' } }, m: ['time lookup', 'few KB', '+ timeindex'] },
    { tag: 'PROBLEM', n: 'Bad timestamps', h: 'Problem: a producer with a broken clock',
      p: ['With CreateTime, a producer whose clock is a year in the future writes records with future timestamps. The segment’s max timestamp jumps a year ahead, so **time-based retention will not delete that segment for a year**, and later records appear “older” than the max, making seek-by-time land early.', 'Defences: use `LogAppendTime` on topics where producer clocks cannot be trusted, or set the broker bounds `log.message.timestamp.before.max.ms` / `after.max.ms` (KIP-937) so records with timestamps too far from the broker’s clock are rejected.'],
      c: ['warn', 'A future timestamp pins a segment until that time passes. Bound timestamps or use LogAppendTime.'],
      o: { tidx: { c: ['09:00→0', '2027!→104', '2027→209'], bad: [1, 2], hl: [] }, note: { t: 'Max timestamp 2027 → segment survives retention for a year' } } },
    { tag: 'CASE', n: 'Rebuild & sizing', h: 'Index rebuild, preallocation and sizing',
      p: ['Index files are **preallocated** to `segment.index.bytes` (10 MB) for the active segment and trimmed to their real size when the segment rolls. If an index is missing or corrupt (after a crash past the recovery point), the broker **rebuilds** it by scanning the `.log` file, which costs startup time but never data.', 'Raising `log.index.interval.bytes` makes indexes smaller but scans longer; lowering it does the opposite. The default suits almost everyone; leave it alone unless profiling says otherwise.'],
      c: ['tip', 'Indexes are derived data: preallocated, trimmed on roll, rebuildable from the log.'],
      o: { tidx: { c: ['09:00→0', '09:05→104', '09:10→209'], bad: [], hl: [] }, note: { t: 'Missing .index → rebuilt from .log on startup' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: indexes',
      table: [['Concept', 'Takeaway'], ['Lookup', 'Segment floor → index binary search → scan'], ['.index entry', '4 B relative offset + 4 B position'], ['Sparse', '~1 entry per 4 KB (log.index.interval.bytes)'], ['Whole batches', 'Client skips records before its offset'], ['.timeindex', '8 B max-timestamp + 4 B relative offset'], ['Uses of time index', 'offsetsForTimes, time retention'], ['Indexes', 'Derived, memory-mapped, rebuildable']],
      c: ['key', 'Two small sparse indexes per segment make offset and time lookups cheap on huge logs.'],
      o: { note: { t: 'Next: what a record batch looks like on disk, the page cache and zero-copy.' } } },
  ],
  code: { title: 'PYTHON · SPARSE INDEX LOOKUP LIKE A KAFKA SEGMENT', src: `import bisect, random

INDEX_INTERVAL = 4096                 # log.index.interval.bytes

def build_segment(base_offset, n_batches):
    """Return (batches, index). batches: list of (first_rel_offset, last_rel_offset, position, size)."""
    batches, index, pos, rel, since_last = [], [], 0, 0, INDEX_INTERVAL
    for _ in range(n_batches):
        count = random.randint(5, 40)
        size = 61 + count * random.randint(60, 120)        # 61-byte v2 batch header + records
        if since_last >= INDEX_INTERVAL:                   # sparse: one entry per ~4 KB
            index.append((rel, pos)); since_last = 0
        batches.append((rel, rel + count - 1, pos, size))
        pos += size; rel += count; since_last += size
    return batches, index

def lookup(base_offset, batches, index, target):
    rel = target - base_offset
    i = bisect.bisect_right([e[0] for e in index], rel) - 1     # largest entry <= rel
    start_pos = index[i][1]
    scanned = 0
    for first, last, pos, size in batches:                      # forward scan from start_pos
        if pos < start_pos:
            continue
        if first <= rel <= last:
            return pos, scanned
        scanned += size
    raise KeyError(target)

random.seed(7)
base = 368769
batches, index = build_segment(base, 2000)
pos, scanned = lookup(base, batches, index, base + 15000)
print(f"{len(index)} index entries ({len(index) * 8} bytes) for {batches[-1][2] // 1024} KiB of log")
print(f"offset {base + 15000}: batch at byte {pos}, scanned {scanned} bytes after the index hit")` },
  quiz: [
    ['How big is one .index entry?', ['4 bytes', '8 bytes: relative offset + position', '12 bytes', '16 bytes'], 1, '4 + 4.'],
    ['Why can a fetch response contain records before the requested offset?', ['Bug', 'The broker returns whole batches; the client skips earlier records', 'Replication lag', 'Compaction'], 1, 'Batches are indivisible.'],
    ['What can a producer with a clock far in the future break?', ['Partitioning', 'Time-based retention and seek-by-time for that segment', 'Replication', 'ACLs'], 1, 'Max timestamp jumps ahead.'],
  ],
},

'record-batches': {
  min: 18, ref: 'KDG ch.6 (File Format) · Docs: Implementation §5.3 Message Format · KIP-98 (v2 format)',
  learn: ['Read the v2 record batch header field by field', 'Explain varint deltas inside records and why per-record overhead is tiny', 'Know what the attributes bits mean (compression, timestamp type, transactional, control)', 'Explain end-to-end batch compression and when the broker recompresses', 'Explain page cache reads and zero-copy sendfile, and why TLS loses zero-copy'],
  met: ['Header', 'Per record', 'Copies to socket'],
  nodes: {
    hdr: { k: 'chips', x: 500, y: 100, w: 560, l: 'record batch header (61 bytes)', c: ['baseOffset 8', 'length 4', 'leaderEpoch 4', 'magic 1', 'crc 4', 'attrs 2', 'lastOffsetDelta 4', 'baseTs 8', 'maxTs 8', 'producerId 8', 'epoch 2', 'baseSeq 4', 'count 4'] },
    rec: { k: 'chips', x: 500, y: 250, w: 560, l: 'each record (varints)', c: ['length', 'attrs 1', 'tsDelta', 'offsetDelta', 'keyLen', 'key', 'valueLen', 'value', 'headers'] },
    disk: { k: 'db', x: 140, y: 400, l: 'Page cache', i: 'layers', sub: 'segment bytes', w: 170 },
    jvm: { x: 500, y: 400, l: 'Broker JVM', i: 'server', w: 160 },
    sock: { x: 860, y: 400, l: 'Socket → consumer', i: 'globe', w: 190 },
    note: { k: 'text', x: 500, y: 490, w: 520, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Batches, not records', h: 'The record batch is the unit of storage',
      p: ['Since Kafka 0.11 (message format **v2**, “magic 2”), records travel and are stored inside **record batches**. A producer builds one batch per partition; the broker appends the batch as it arrived (after validation) and consumers receive the same bytes. One batch can hold one record or thousands.', 'Everything shared by the records in a batch is stored once in a **61-byte header**; each record stores only what differs, as compact variable-length integers.'],
      c: ['key', 'v2 format: a 61-byte batch header shared by all its records; records store small deltas.'],
      show: ['hdr', 'note'], o: { note: { t: 'One produce request → batches per partition → appended to the log as is' } }, m: ['61 B', '?', '–'] },
    { tag: 'CONCEPT', n: 'Header fields', h: 'Batch header, field by field',
      p: ['**baseOffset** (8): offset of the first record (assigned by the broker). **batchLength** (4). **partitionLeaderEpoch** (4): the leader epoch when appended. **magic** (1) = 2. **crc** (4): CRC-32C over everything after it. **attributes** (2). **lastOffsetDelta** (4): last offset − base offset. **baseTimestamp** and **maxTimestamp** (8 each). **producerId** (8), **producerEpoch** (2), **baseSequence** (4): for idempotence and transactions. **records count** (4).', 'Consumers verify the CRC (`check.crcs`) to detect corruption on disk or in transit; brokers validate it on append.'],
      c: ['tip', 'Offsets, timestamps, producer id/epoch/sequence and CRC live once per batch.'],
      o: { hdr: { hl: [0, 4, 9, 10, 11] }, note: { t: 'producerId + epoch + baseSequence → idempotent dedup per batch (module 05)' } } },
    { tag: 'CONCEPT', n: 'Attributes', h: 'The attributes bits',
      p: ['The 16-bit **attributes** field packs: bits 0–2 the **compression codec** (0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd); bit 3 the **timestamp type** (CreateTime or LogAppendTime); bit 4 **isTransactional**; bit 5 **isControl** (the batch is a transaction commit/abort marker, not user data); bit 6 **hasDeleteHorizonMs** (set by compaction to remember when tombstones may be removed).', 'Control batches are why offsets in a transactional topic have “gaps” from a consumer’s view: markers occupy offsets but are never returned to applications.'],
      table: [['Bits', 'Meaning'], ['0–2', 'compression: none/gzip/snappy/lz4/zstd'], ['3', 'timestamp type'], ['4', 'transactional'], ['5', 'control batch (commit/abort marker)'], ['6', 'delete horizon set (compaction)']],
      c: ['key', 'Attributes say how to decode the batch: codec, timestamp type, transactional, control marker.'],
      o: { hdr: { hl: [5] }, note: { t: 'attrs=0x0013 → lz4 (3) + transactional (bit 4)' } } },
    { tag: 'CONCEPT', n: 'Records', h: 'Records are tiny: varint deltas',
      p: ['Each record stores: **length** (varint), **attributes** (1 byte, unused), **timestampDelta** (varlong, from baseTimestamp), **offsetDelta** (varint, from baseOffset), **keyLength** + key, **valueLength** + value, and a **header count** with each header’s key and value lengths and bytes. Lengths of −1 mean null (a null value is a **tombstone**).', 'Varints use zig-zag encoding: small numbers take one byte. A record with a 10-byte key and 100-byte value typically carries under 10 bytes of overhead, compared with 30+ bytes per message in the old v0/v1 formats.'],
      c: ['key', 'Per-record overhead is a few bytes thanks to deltas and varints; null value = tombstone.'],
      add: ['rec'], o: { rec: { hl: [2, 3] }, note: { t: 'tsDelta=+3 ms (1 byte) · offsetDelta=7 (1 byte) · keyLen=10 (1 byte)' } }, m: ['61 B', '≈ 7–10 B', '–'] },
    { tag: 'CONCEPT', n: 'Compression', h: 'Compression is per batch, end to end',
      p: ['When the producer compresses (`compression.type`), the **records section** of the batch is compressed as one block; the header stays uncompressed so brokers can read offsets and producer ids. Similar records compress well together, so bigger batches mean better ratios. The broker stores the compressed batch and consumers decompress it: compression saves network, disk and page cache everywhere.', 'The broker **recompresses** only if the topic’s `compression.type` differs from the producer’s codec (the default topic value `producer` means “keep whatever the producer used”). Recompression costs broker CPU; avoid it by aligning settings.'],
      c: ['tip', 'Keep topic compression.type=producer and compress in producers: compressed once, stored and sent compressed.'],
      o: { rec: { hl: [], dim: [] }, note: { t: 'zstd batch: 64 KB of JSON → ~12 KB on the wire, on disk and in page cache' } } },
    { tag: 'THEORY', n: 'Why relative offsets', h: 'Theory: no recompression to assign offsets',
      p: ['The producer does not know final offsets. In the old v1 format each inner message carried absolute offsets, so a broker sometimes had to decompress, rewrite offsets and recompress. In v2, records store only **offsetDelta**; the broker sets **baseOffset** in the uncompressed header, rewrites the header CRC, and leaves the compressed records untouched.', 'The broker still validates batches (CRC, sequence numbers, sizes, and for compacted topics that records have keys) but avoids the expensive recompress step. Kafka 4.0 removed the old v0/v1 formats entirely (KIP-724).'],
      c: ['key', 'baseOffset in the header + deltas in records = the broker assigns offsets without touching compressed bytes.'],
      o: { hdr: { hl: [0, 4] }, note: { t: 'Broker writes baseOffset=737540 and new CRC; compressed records unchanged' } } },
    { tag: 'CONCEPT', n: 'Page cache read', h: 'Serving reads from the page cache',
      p: ['A follower or consumer near the head of the log asks for bytes that were written seconds ago. Those pages are still in the OS **page cache**, so the read costs memory bandwidth, not disk. A broker with 64 GB of RAM and a 6 GB heap can hold tens of GB of recent data.', 'A classic read-then-send path copies data four times: disk → kernel buffer → user-space buffer → socket buffer → NIC, plus two system calls and context switches.'],
      c: ['tip', 'Most fetches are served from the page cache; the naive read/send path still copies through user space.'],
      add: ['disk', 'jvm', 'sock'], f: [['disk', 'jvm', 'hot', 'copy to heap'], ['jvm', 'sock', 'hot', 'copy to socket']], o: { note: { t: 'read(): kernel → user · write(): user → kernel socket buffer' } }, m: ['61 B', '≈ 7–10 B', '!2 user copies'] },
    { tag: 'CONCEPT', n: 'Zero-copy', h: 'Zero-copy with sendfile',
      p: ['Because the broker serves batches in exactly the on-disk format, it does not need to look inside them. It uses `FileChannel.transferTo`, which maps to the **sendfile** system call: the kernel moves bytes from the page cache to the socket without copying them into the JVM. This saves CPU, memory bandwidth and garbage collection, and is a key reason one broker can serve many consumers.', 'Zero-copy requires that the on-disk format equals the wire format, which is why down-conversion for old clients was expensive and why it was removed along with old formats.'],
      c: ['key', 'Same bytes on disk and on the wire → sendfile from page cache to socket, no JVM copies.'],
      f: [['disk', 'sock', 'good', 'sendfile']], o: { jvm: { s: '', badge: 'BYPASSED' }, note: { t: 'transferTo → sendfile: page cache → socket inside the kernel' } }, m: ['61 B', '≈ 7–10 B', '+0 user copies'] },
    { tag: 'TRADE-OFF', n: 'TLS', h: 'Trade-off: TLS disables zero-copy',
      p: ['With TLS, bytes must be encrypted per connection in user space (the JVM’s SSL engine), so the broker reads data into memory, encrypts and writes it: zero-copy is lost and broker CPU use rises noticeably for fetch-heavy workloads. Modern CPUs with AES-NI and newer JDKs keep the cost manageable, and security usually wins.', 'Kernel TLS (kTLS) could restore zero-copy with encryption but Kafka’s JVM does not use it by default. Plan broker CPU headroom when enabling TLS everywhere.'],
      c: ['warn', 'Encryption in transit costs broker CPU because zero-copy no longer applies; budget for it.'],
      o: { jvm: { badge: 'TLS ENCRYPT', s: 'bad' }, note: { t: 'TLS: page cache → JVM (encrypt) → socket' } }, f: [['disk', 'jvm', 'hot', 'read'], ['jvm', 'sock', 'hot', 'encrypted']], m: ['61 B', '≈ 7–10 B', '!copy + encrypt'] },
    { tag: 'CASE', n: 'Inspect', h: 'Inspect a segment with kafka-dump-log',
      p: ['`kafka-dump-log.sh --files /data/kafka/orders-0/00000000000000368769.log --print-data-log` prints every batch: baseOffset, lastOffset, count, producerId, producerEpoch, baseSequence, isTransactional, isControl, compresscodec, crc, CreateTime, size, and with `--print-data-log` each record’s key and payload.', 'It also verifies indexes (`--index-sanity-check`, `--verify-index-only` on `.index` files) and decodes `__consumer_offsets` and `__cluster_metadata` with the right decoder options. It is the best way to see what is really on disk when debugging.'],
      c: ['tip', 'kafka-dump-log shows batches, producer ids, codecs and records exactly as stored.'],
      o: { jvm: { badge: null, s: '' }, note: { t: 'baseOffset: 368900 lastOffset: 368911 count: 12 producerId: 7 isTransactional: false compresscodec: lz4' } }, f: [] },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: batches and zero-copy',
      table: [['Concept', 'Takeaway'], ['v2 batch header', '61 B: offsets, timestamps, producer state, CRC, attributes'], ['Records', 'Varint deltas, a few bytes overhead'], ['Attributes', 'Codec, timestamp type, transactional, control'], ['Compression', 'Per batch, end to end; avoid broker recompression'], ['Offsets', 'Assigned in header, no recompress'], ['Zero-copy', 'sendfile page cache → socket'], ['TLS', 'Loses zero-copy; costs CPU']],
      c: ['key', 'Storing batches in wire format makes Kafka’s storage compact and its reads nearly free.'],
      o: { note: { t: 'Next: retention, log start offset and deleting data.' } } },
  ],
  code: { title: 'PYTHON · ZIG-ZAG VARINTS AND THE COST OF A RECORD', src: `def zigzag(n: int) -> int:
    return (n << 1) ^ (n >> 63)               # small negatives become small positives

def varint(n: int) -> bytes:
    n = zigzag(n)
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)

def record_size(ts_delta, offset_delta, key: bytes, value: bytes, headers=()):
    body = (b"\\x00" + varint(ts_delta) + varint(offset_delta)
            + varint(len(key)) + key + varint(len(value)) + value + varint(len(headers)))
    for hk, hv in headers:
        body += varint(len(hk)) + hk + varint(len(hv)) + hv
    return len(varint(len(body))) + len(body)

key, value = b"order-0042", b"x" * 100
size = record_size(3, 7, key, value)
print("record bytes:", size, "overhead:", size - len(key) - len(value))
batch = 61 + sum(record_size(i, i, key, value) for i in range(100))
print("100-record batch:", batch, "bytes ->", round((batch - 100 * 110) / 100, 2), "bytes overhead per record")
print("varint(-1) for a null value length:", varint(-1).hex())` },
  quiz: [
    ['Where are producerId, producerEpoch and baseSequence stored?', ['In every record', 'Once in the batch header', 'In __consumer_offsets', 'In ZooKeeper'], 1, 'Per batch.'],
    ['When must a broker recompress a producer’s batch?', ['Always', 'When the topic compression.type differs from the producer’s codec', 'Never', 'When the batch is transactional'], 1, 'Default topic setting “producer” avoids it.'],
    ['Why does TLS remove the zero-copy optimisation?', ['TLS disables batching', 'Data must be encrypted in user space per connection', 'TLS compresses data', 'Kafka forbids it'], 1, 'sendfile cannot encrypt.'],
  ],
},

'retention': {
  min: 16, ref: 'KDG ch.6 (Retention), ch.12 (Topic configuration) · Docs: Topic configs retention.ms / retention.bytes',
  learn: ['Configure time and size retention at broker and topic level', 'Explain why deletion happens per segment and how that affects precision', 'Understand the log start offset and OffsetOutOfRange behaviour', 'Delete records explicitly with DeleteRecords', 'Know how committed offsets themselves expire'],
  met: ['Retention', 'Log start offset', 'Disk'],
  nodes: {
    log: { k: 'chips', x: 500, y: 150, w: 600, l: 'orders-0 segments (oldest → newest)', c: ['seg 0 · Mon', 'seg 1 · Tue', 'seg 2 · Wed', 'seg 3 · Thu', 'seg 4 · Fri', 'seg 5 · Sat (active)'] },
    task: { x: 150, y: 330, l: 'Retention check', i: 'clock', sub: 'every 5 min', w: 170 },
    cons: { x: 850, y: 330, l: 'Slow consumer', i: 'gear', sub: 'committed: seg 0', w: 180 },
    note: { k: 'text', x: 500, y: 450, w: 500, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Not a queue', h: 'Data is deleted by policy, not by reading',
      p: ['Kafka deletes data when a **retention policy** says so, independently of whether anyone has read it. The default `cleanup.policy=delete` uses two limits: **time** (`retention.ms`, broker default `log.retention.hours=168`, 7 days) and **size** (`retention.bytes`, per partition, default −1 = unlimited). Whichever is hit first triggers deletion.', 'Topic-level configs override broker defaults: `kafka-configs.sh --alter --entity-type topics --entity-name orders --add-config retention.ms=259200000`.'],
      c: ['key', 'cleanup.policy=delete removes data by age or per-partition size, regardless of consumers.'],
      show: ['log', 'note'], o: { note: { t: 'retention.ms=604800000 (7 d) · retention.bytes=-1 (unlimited)' } }, m: ['7 d', '0', '6 segs'] },
    { tag: 'CONCEPT', n: 'Per segment', h: 'Deletion happens a whole segment at a time',
      p: ['Every `log.retention.check.interval.ms` (default 5 minutes) a background task looks at each partition’s **closed** segments from the oldest. A segment is deleted when its **largest timestamp** is older than `now − retention.ms`. The active segment is never deleted by retention.', 'So data lives **at least** retention.ms and possibly longer: a record written at the start of a segment survives until the segment’s newest record expires. Smaller `segment.ms` / `segment.bytes` make retention more precise.'],
      c: ['key', 'A segment is deleted only when its newest record is older than retention; data can outlive retention by up to one segment’s span.'],
      add: ['task'], f: [['task', 'log', 'acc2', 'check']], o: { log: { bad: [0] }, note: { t: 'seg 0 max timestamp older than now − 7 d → eligible' } } },
    { tag: 'CONCEPT', n: 'Delete safely', h: 'How a segment is removed',
      p: ['An expired segment is first removed from the in-memory segment list (so no new reads use it) and its files are renamed with a `.deleted` suffix. After `file.delete.delay.ms` (default 60 s) they are deleted from disk, giving in-flight reads time to finish.', 'The partition’s **log start offset** advances to the base offset of the new oldest segment. Offsets below it no longer exist.'],
      c: ['tip', 'Rename to .deleted, unlink after file.delete.delay.ms; log start offset moves forward.'],
      o: { log: { c: ['(deleted)', 'seg 1 · Tue', 'seg 2 · Wed', 'seg 3 · Thu', 'seg 4 · Fri', 'seg 5 · Sat (active)'], dim: [0], bad: [] }, note: { t: '00000000000000000000.log → .log.deleted → removed after 60 s' } }, m: ['7 d', '+seg 1 base', '5 segs'] },
    { tag: 'PROBLEM', n: 'Fell behind', h: 'A consumer whose position was deleted',
      p: ['The slow consumer had committed an offset inside segment 0. When it fetches, the broker answers `OFFSET_OUT_OF_RANGE`. The consumer then applies **auto.offset.reset**: `earliest` jumps to the new log start offset (data in between is **silently skipped**), `latest` jumps to the end (skipping even more), `none` raises an error so the application can decide.', 'This is data loss from the consumer’s point of view. Alert on consumer lag measured in **time** relative to retention, long before the gap is reached.'],
      c: ['warn', 'If a consumer falls behind retention, records are gone and auto.offset.reset hides the gap. Alert on lag well before that.'],
      add: ['cons'], f: [['log', 'cons', 'hot', 'OFFSET_OUT_OF_RANGE']], o: { cons: { s: 'bad', badge: 'SKIPPED DATA' }, note: { t: 'committed offset < log start offset → reset to earliest → records in between lost' } } },
    { tag: 'CONCEPT', n: 'Size retention', h: 'Size-based retention',
      p: ['With `retention.bytes` set, the oldest segments are deleted while the partition’s total size minus the oldest segment’s size is still ≥ retention.bytes. It applies **per partition**, so a topic’s total cap is retention.bytes × partitions (× replication factor in raw disk).', 'Size limits protect disks from traffic spikes: with only time retention, a 10× spike fills disks 10× faster. Many teams set both: time for the contract, size as a safety cap sized to the disk.'],
      table: [['Setting', 'Scope', 'Default'], ['retention.ms', 'Per topic (all partitions)', '7 days'], ['retention.bytes', 'Per partition', '−1 (unlimited)'], ['log.retention.check.interval.ms', 'Broker', '5 min'], ['file.delete.delay.ms', 'Per topic', '60 s']],
      c: ['tip', 'retention.bytes is per partition; multiply by partitions and RF for disk usage.'],
      o: { cons: { s: '', badge: null }, note: { t: 'retention.bytes=50 GB × 24 partitions × RF 3 = 3.6 TB raw' } }, f: [] },
    { tag: 'CONCEPT', n: 'DeleteRecords', h: 'Deleting records on demand',
      p: ['`kafka-delete-records.sh --offset-json-file del.json` (Admin API `deleteRecords`) moves a partition’s **log start offset** forward to a given offset. Records below it become unreadable at once; whole segments below it are deleted by the next retention run, and the rest of a partially covered segment is hidden.', 'Use cases: dropping already-processed data from a repartition or staging topic (Kafka Streams does this automatically for its repartition topics), or removing a range of bad data. It cannot delete a single record in the middle of a partition.'],
      c: ['tip', 'DeleteRecords truncates from the front only: it advances log start offset; no deleting from the middle.'],
      o: { log: { dim: [0, 1], c: ['(deleted)', 'seg 1 · hidden', 'seg 2 · Wed', 'seg 3 · Thu', 'seg 4 · Fri', 'seg 5 · Sat (active)'] }, note: { t: '{"partitions":[{"topic":"orders","partition":0,"offset":482000}]} → log start offset 482000' } }, m: ['7 d', '+482000', '4 segs'] },
    { tag: 'THEORY', n: 'Infinite retention', h: 'Theory: keeping data forever',
      p: ['`retention.ms=-1` keeps data forever. That is reasonable for a modest, important topic (an event-sourced ledger, a CDC history) if the disks or **tiered storage** can hold it. For entity state, **compaction** keeps only the latest value per key instead of the full history (next lesson).', 'Long retention changes the role of Kafka from transport to **system of record**, so backups, schema evolution over the whole history, and replay times (how long does reading 2 years take?) become design questions.'],
      c: ['key', 'Infinite retention makes Kafka a system of record; pair it with tiered storage or compaction and plan replay time.'],
      o: { log: { dim: [], c: ['seg 0', 'seg 1', 'seg 2', 'seg 3', 'seg 4', 'seg 5 (active)'] }, note: { t: 'retention.ms=-1 + tiered storage: hot local days, years in S3' } }, m: ['∞', '0', 'grows'] },
    { tag: 'CONCEPT', n: 'Offset expiry', h: 'Committed offsets expire too',
      p: ['Consumer group offsets live in `__consumer_offsets` (a compacted topic). When a group becomes **empty** (no members), its committed offsets are removed after `offsets.retention.minutes` (default 10,080 = 7 days). A group that is down for longer than that loses its position and restarts by `auto.offset.reset`.', 'For batch-style consumers that run weekly, either raise `offsets.retention.minutes`, or store offsets externally, or accept the reset policy deliberately.'],
      c: ['warn', 'An empty group’s offsets expire after 7 days by default; a weekly job may silently start over or skip.'],
      o: { cons: { s: 'bad', badge: 'OFFSETS EXPIRED', sub: 'empty for 8 days' }, note: { t: 'offsets.retention.minutes=10080 → group offsets gone → auto.offset.reset applies' } } },
    { tag: 'CASE', n: 'Choosing values', h: 'Case: choosing retention',
      p: ['Ask: how long can a consumer be broken before it is fixed (a long weekend → at least 3–4 days)? Does anyone need to replay or bootstrap from history? Are there legal limits (privacy deletion deadlines) or legal minimums (audit)? How big is the disk?', 'Typical: 3–7 days for event streams, hours for high-volume metrics or intermediate topics, compaction for state, infinite + tiered storage for ledgers. Document the choice per topic and alert on lag in time.'],
      table: [['Topic kind', 'Retention'], ['Business events', '3–7 days (+ archive to lake)'], ['Metrics / logs', '6–48 hours'], ['Repartition / internal', 'Short; DeleteRecords after processing'], ['Entity state / CDC', 'Compacted'], ['Ledger / event store', 'Infinite + tiered storage']],
      c: ['tip', 'Retention = longest tolerated consumer outage + replay needs, bounded by law and disk.'],
      o: { cons: { s: '', badge: null, sub: 'lag alert at 50% of retention' }, note: { t: 'Alert when lag-in-time > half of retention' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: retention',
      table: [['Concept', 'Takeaway'], ['Policy', 'delete by time and/or size per partition'], ['Granularity', 'Whole closed segments'], ['Log start offset', 'Advances on deletion; earlier offsets are out of range'], ['Falling behind', 'auto.offset.reset silently skips'], ['DeleteRecords', 'Front truncation on demand'], ['Offsets expiry', 'Empty group offsets go after 7 days']],
      c: ['key', 'Retention deletes whole segments by age or size; consumers that fall behind it lose data, and idle groups lose offsets.'],
      o: { note: { t: 'Next: log compaction, keeping the latest value per key.' } } },
  ],
  code: { title: 'PYTHON · SIMULATE TIME AND SIZE RETENTION OVER SEGMENTS', src: `from dataclasses import dataclass

@dataclass
class Seg:
    base: int
    size_mb: int
    max_ts_h: float            # newest record timestamp, in hours since start

def run_retention(segments, now_h, retention_h=168, retention_mb=None):
    """Delete closed segments (never the last/active one), oldest first."""
    closed, active = segments[:-1], segments[-1]
    kept = list(closed)
    while kept and kept[0].max_ts_h < now_h - retention_h:          # time retention
        kept.pop(0)
    if retention_mb is not None:                                    # size retention (per partition)
        total = sum(s.size_mb for s in kept) + active.size_mb
        while kept and total - kept[0].size_mb >= retention_mb:
            total -= kept.pop(0).size_mb
    log_start = (kept[0] if kept else active).base
    return kept + [active], log_start

segs = [Seg(i * 1000, 1024, max_ts_h=(i + 1) * 24) for i in range(10)]   # one segment per day
kept, start = run_retention(segs, now_h=10 * 24, retention_h=168)
print("time only  ->", len(kept), "segments, log start offset", start)
kept, start = run_retention(segs, now_h=10 * 24, retention_h=168, retention_mb=3 * 1024)
print("time+size  ->", len(kept), "segments, log start offset", start)

committed = 1500
if committed < start:
    print(f"consumer at {committed} < log start {start}: OFFSET_OUT_OF_RANGE -> auto.offset.reset")` },
  quiz: [
    ['Is retention.bytes a limit per topic or per partition?', ['Per topic', 'Per partition', 'Per broker', 'Per cluster'], 1, 'Multiply by partitions.'],
    ['A consumer’s committed offset is below the log start offset. What happens with auto.offset.reset=earliest?', ['Error', 'It silently jumps to the oldest available offset, skipping deleted records', 'It waits', 'It reads deleted data'], 1, 'Alert on lag before this happens.'],
    ['Can DeleteRecords remove one record in the middle of a partition?', ['Yes', 'No; it only advances the log start offset', 'Only on compacted topics', 'Only with transactions'], 1, 'Front truncation only.'],
  ],
},

'log-compaction': {
  min: 20, ref: 'KDG ch.6 (Compaction) · Docs: Design §4.8 Log Compaction · DDIA ch.11 (log compaction, CDC)',
  learn: ['Explain what compaction guarantees: at least the latest value per key', 'Describe the cleaner: head vs tail, dirty ratio, offset map, rewriting segments', 'Use tombstones correctly and understand delete.retention.ms', 'Tune min/max compaction lag and combine compact with delete', 'Know the use cases: __consumer_offsets, changelogs, CDC, configuration'],
  met: ['Records', 'Dirty ratio', 'Keys kept'],
  nodes: {
    before: { k: 'chips', x: 500, y: 110, w: 620, l: 'before cleaning (offset:key=value)', c: ['0:A=1', '1:B=1', '2:A=2', '3:C=1', '4:B=2', '5:A=3', '6:C=∅', '7:D=1', '8:B=3'], mono: true },
    after: { k: 'chips', x: 500, y: 260, w: 620, l: 'after cleaning', c: ['5:A=3', '6:C=∅', '7:D=1', '8:B=3'], mono: true },
    cleaner: { x: 140, y: 400, l: 'Log cleaner', i: 'filter', sub: 'background threads', w: 180 },
    map: { k: 'doc', x: 480, y: 400, l: 'Offset map', i: 'key', sub: 'hash(key) → last offset', w: 210 },
    cons: { x: 840, y: 400, l: 'New consumer', i: 'gear', sub: 'reads from offset 0', w: 180 },
    note: { k: 'text', x: 500, y: 490, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'State, not history', h: 'When you only need the latest value',
      p: ['Some topics represent **state**: the current address of each customer, the current config of each device, the last committed offset of each consumer group. Keeping every update forever wastes space; deleting by time would also delete keys that simply have not changed recently.', '**Log compaction** (`cleanup.policy=compact`) keeps **at least the latest record for each key** and discards older records for the same key, without a time limit. The topic becomes a durable, replayable snapshot of a table.'],
      c: ['key', 'Compaction keeps (at least) the latest value per key forever: a table as a log.'],
      show: ['before', 'note'], o: { note: { t: 'cleanup.policy=compact · 9 records, 4 distinct keys' } }, m: ['9', '–', '4 keys'] },
    { tag: 'CONCEPT', n: 'Guarantees', h: 'What compaction guarantees',
      p: ['A consumer that reads a compacted partition from the start sees the **final value of every key** (as of the point it reads to). **Offsets never change**: surviving records keep their original offsets, so the log just has gaps. **Order is preserved**: the remaining records are still in offset order.', 'Compaction does **not** guarantee that old values are removed promptly, or that a consumer never sees two values for a key: the head of the log is never cleaned, and cleaning happens in the background.'],
      c: ['key', 'Latest value per key, original offsets, original order. Old values may linger for a while.'],
      add: ['after'], f: [['before', 'after', 'acc2', 'clean']], o: { before: { dim: [0, 1, 2, 3, 4] }, after: { hl: [0, 2, 3], bad: [1] }, note: { t: 'Offsets 5, 6, 7, 8 survive with the same offsets; 0–4 superseded' } }, m: ['9 → 4', '–', '4 keys'] },
    { tag: 'CONCEPT', n: 'Head and tail', h: 'The cleaner: clean tail, dirty head',
      p: ['Each compacted partition has a **cleaner point** (in `cleaner-offset-checkpoint`). Records before it form the **clean tail** (already compacted, each key at most once); records after it form the **dirty head**. The **active segment** is never cleaned.', 'The **dirty ratio** = dirty bytes ÷ total bytes. The cleaner picks the partition with the highest ratio, as long as it is ≥ `min.cleanable.dirty.ratio` (default **0.5**). A lower ratio cleans more often (more I/O, less wasted space); a higher one cleans less often.'],
      table: [['Setting', 'Default', 'Meaning'], ['min.cleanable.dirty.ratio', '0.5', 'Clean when ≥ 50% of the log is dirty'], ['log.cleaner.threads', '1', 'Cleaner threads per broker'], ['log.cleaner.dedupe.buffer.size', '128 MB', 'Memory for offset maps'], ['segment.ms / segment.bytes', '7 d / 1 GiB', 'Active segment is never cleaned']],
      c: ['tip', 'The cleaner works on the dirtiest partition first, once at least half of it is dirty (by default).'],
      add: ['cleaner'], f: [['cleaner', 'before', 'acc2', 'pick dirtiest']], o: { note: { t: 'dirty ratio = dirty bytes / (clean + dirty bytes) ≥ 0.5 → clean' } }, m: ['9', '0.56', '4 keys'] },
    { tag: 'THEORY', n: 'Algorithm', h: 'Theory: two passes with an offset map',
      p: ['Pass 1: scan the dirty head and build an **offset map** from a 16-byte hash of each key (MD5) to the **latest offset** of that key, 24 bytes per entry, in the dedupe buffer. Pass 2: rewrite segments from the start of the log up to the head: copy a record **only if** its offset ≥ the map’s offset for its key (or its key is not in the map). Write the copies to `.cleaned` files, then swap them in atomically (`.swap`), merging small segments together.', 'If the dirty head has more keys than fit in the buffer, the cleaner processes as much as fits and continues in a later round. Hash collisions could, in theory, drop a record; MD5 makes that astronomically unlikely.'],
      c: ['key', 'Build hash(key) → latest offset over the head, then rewrite older segments keeping only records that are still latest.'],
      add: ['map'], f: [['cleaner', 'map', 'acc2', 'pass 1'], ['map', 'after', 'good', 'pass 2']], o: { map: { sub: 'A→5 · B→8 · C→6 · D→7' }, note: { t: '24 B per key in a 128 MB buffer ≈ 5.6 million keys per round' } }, m: ['9 → 4', '0.56 → 0', '4 keys'] },
    { tag: 'CONCEPT', n: 'Tombstones', h: 'Deleting a key: tombstones',
      p: ['To delete a key, produce a record with that key and a **null value**: a **tombstone**. Compaction then removes all earlier values of the key. The tombstone itself is kept for `delete.retention.ms` (default **24 hours**) after the segment containing it was cleaned, so consumers that are reading the topic have time to see the delete, and then it is removed too.', 'A consumer that rebuilds state from offset 0 but takes longer than delete.retention.ms can **miss a tombstone** and keep a deleted key forever: size that setting above your slowest full rebuild.'],
      c: ['warn', 'Tombstone = key + null value. It disappears after delete.retention.ms; slow rebuilds can resurrect deleted keys.'],
      o: { after: { bad: [1], hl: [] }, note: { t: 'C=∅ is a tombstone: earlier C values removed; tombstone dropped 24 h after cleaning' } } },
    { tag: 'CONCEPT', n: 'Lag settings', h: 'min and max compaction lag',
      p: ['`min.compaction.lag.ms` (default 0) protects recent records from compaction: a record is not compacted until it is at least that old, guaranteeing consumers a window to see every update (useful for CDC consumers that need intermediate states).', '`max.compaction.lag.ms` (default infinite) forces a partition to be eligible for cleaning once any dirty record is that old, even if the dirty ratio is low. Combined with a short `segment.ms` it bounds how long a superseded value or a deleted key can survive: important for privacy deletion via tombstones.'],
      c: ['tip', 'min.compaction.lag.ms guarantees visibility of updates; max.compaction.lag.ms (+ segment.ms) bounds how long old values survive.'],
      o: { note: { t: 'Privacy: tombstone + max.compaction.lag.ms=24h + segment.ms=1h → old values gone within ~1 day' } } },
    { tag: 'CONCEPT', n: 'compact,delete', h: 'Compact and delete together',
      p: ['`cleanup.policy=compact,delete` compacts the log **and** deletes segments older than `retention.ms`. Use it for windowed state where old keys are useless after a while, for example Kafka Streams windowed-store changelogs, or session state that should not grow forever.', 'Plain `compact` topics never expire keys: a topic keyed by request id or session id grows without bound unless tombstones are written. Choose keys with a bounded cardinality for pure compaction.'],
      c: ['warn', 'Pure compaction keeps every key forever: bounded key space, or tombstones, or compact,delete.'],
      o: { note: { t: 'cleanup.policy=compact,delete · retention.ms=3d → latest per key, but nothing older than 3 days' } } },
    { tag: 'CASE', n: 'Rebuilding state', h: 'Case: bootstrap a service from a compacted topic',
      p: ['A new pricing service needs the current price of 2 million products. Instead of a database dump it reads the compacted `product-prices` topic from offset 0 into a local store, then keeps consuming updates. After compaction the topic holds roughly one record per product, so the rebuild reads about 2 million records rather than years of history.', 'Kafka itself relies on this: `__consumer_offsets` is compacted (key = group, topic, partition), Kafka Streams KTables and state stores are backed by compacted **changelog** topics, and Kafka Connect stores configs, offsets and status in compacted topics. CDC topics (Debezium) are commonly compacted per primary key.'],
      c: ['key', 'Compacted topics are durable tables: bootstrap and restore state by reading them from the start.'],
      add: ['cons'], f: [['after', 'cons', 'good', 'replay → state']], o: { note: { t: 'Read product-prices from 0 → 2 M keys → local store → continue with updates' } }, m: ['≈ 1 per key', '–', '2 M keys'] },
    { tag: 'TRADE-OFF', n: 'Operations', h: 'Operational pitfalls',
      p: ['The cleaner is single-threaded per partition and can **die** (for example on a corrupt record or an old bug); compaction then silently stops and the topic grows. Monitor `max-dirty-percent`, `time-since-last-run-ms` and the cleaner thread being alive (`uncleanable-partitions-count`).', 'Compaction costs disk I/O and memory; very large or very many compacted partitions need more cleaner threads and a bigger dedupe buffer. Records in compacted topics **must have keys** (null keys are rejected). And compaction rewrites segments, so it interacts with tiered storage (tiered storage does not support compacted topics).'],
      c: ['warn', 'Monitor the cleaner: if it stops, compacted topics grow unbounded without any error to producers.'],
      o: { cleaner: { s: 'bad', badge: 'THREAD DIED' }, note: { t: 'Watch: max-dirty-percent, time-since-last-run-ms, uncleanable-partitions-count' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: compaction',
      table: [['Concept', 'Takeaway'], ['Guarantee', 'Latest value per key; offsets and order kept'], ['Cleaner', 'Dirty ratio ≥ 0.5; offset map; rewrite and swap'], ['Never cleaned', 'Active segment'], ['Tombstone', 'Null value; kept delete.retention.ms (24 h)'], ['Lag settings', 'min = visibility window; max = upper bound'], ['compact,delete', 'Latest per key within retention'], ['Uses', 'Offsets, changelogs, CDC, configs']],
      c: ['key', 'Compaction turns a topic into a replayable table; tune lags and tombstone retention, and watch the cleaner.'],
      o: { cleaner: { s: '', badge: null }, note: { t: 'Next module: controllers and KRaft.' } } },
  ],
  code: { title: 'PYTHON · COMPACTION WITH AN OFFSET MAP AND TOMBSTONES', src: `import hashlib

def compact(log, delete_tombstones=False):
    """log: list of (offset, key, value); value None = tombstone. Returns the cleaned log."""
    offset_map = {}                                   # hash(key) -> latest offset (pass 1)
    for off, key, _ in log:
        offset_map[hashlib.md5(key.encode()).digest()] = off
    cleaned = []
    for off, key, value in log:                       # pass 2: keep only the latest per key
        if offset_map[hashlib.md5(key.encode()).digest()] != off:
            continue
        if value is None and delete_tombstones:       # after delete.retention.ms
            continue
        cleaned.append((off, key, value))
    return cleaned

log = [(0, "A", 1), (1, "B", 1), (2, "A", 2), (3, "C", 1), (4, "B", 2),
       (5, "A", 3), (6, "C", None), (7, "D", 1), (8, "B", 3)]
first = compact(log)
print("after cleaning:          ", first)              # offsets are preserved, order kept
print("after delete.retention.ms:", compact(first, delete_tombstones=True))

state = {}
for _, key, value in first:                           # rebuild a table by replaying from 0
    if value is None:
        state.pop(key, None)
    else:
        state[key] = value
print("rebuilt state:", state)` },
  quiz: [
    ['What does compaction guarantee?', ['Exactly one record per key at all times', 'At least the latest value for every key is kept, with original offsets', 'Records are sorted by key', 'Old values are removed immediately'], 1, 'Old values may linger in the head.'],
    ['How do you delete a key from a compacted topic?', ['DeleteRecords', 'Produce the key with a null value (tombstone)', 'Lower retention', 'Delete the segment'], 1, 'Tombstones.'],
    ['Which segment is never compacted?', ['The oldest', 'The active segment', 'Any segment with tombstones', 'Segments over 1 GiB'], 1, 'It must roll first.'],
  ],
},
};
