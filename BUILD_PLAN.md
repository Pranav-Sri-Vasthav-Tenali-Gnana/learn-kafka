# Build plan & resume notes: Offset (Apache Kafka course)

Static site, no build step, no backend. GitHub Pages from `main` (root), behind the shared hub sign-in.
Preview locally: `node tools/serve.mjs 5195` → http://localhost:5195/dev.html (dev.html = no sign-in gate, git-ignored).
Validate: `node tools/check.mjs` (lessons) and `node tools/checktests.mjs [m01 …]` (question banks).

## User requirements (2026-12-03)
- Learn Kafka “in and out”, at production depth, as a **standalone course** (chosen over adding modules to Fanout, the system design course; Fanout m10/m11/m16 cover messaging at HLD level only).
- Same family depth as Dunder/Fanout: every lesson ≥ 10 animated steps and exactly **45 Test-yourself questions (20 m / 12 o / 10 t / 3 c)**, both checkers passing, every lesson stepped through in the browser preview.
- Original text; cite per lesson: *Kafka: The Definitive Guide* 2nd ed. (KDG), *Designing Event-Driven Systems* (DEDS), *DDIA* (ch.11 mainly), Apache Kafka docs and KIPs. Never copy text from the books.
- Code: Python with confluent-kafka (librdkafka) where code is shown, with Java client notes in prose where defaults or APIs differ (e.g. partitioner, idempotence defaults).
- Publishing each finished module (commit, push, hub card count update) is pre-approved.

## Architecture (engine copied from learn-system-design on 2026-12-03)
- `index.html` (gate) / `dev.html` (no gate, local only, git-ignored), `css/style.css`, `css/board.css`.
- `js/course.js`: 15 modules, 73 lessons, `READY` set. `js/lessons/mXX.js`: lesson content (schema below). `js/tests/mXX.js`: question banks.
- `js/app.js`: router (`#/<lesson>/<step>`, `#/board`, `#/cheatsheets/<mid|guide-board>`, `#/test/<lesson>`), lesson player, Open on board, reading badge. Fanout’s simulators (playground.js, sim-*.js) and Read & watch (resources.js) were **not** copied.
- `js/scene.js`: SVG lesson diagrams. Partition logs are drawn with `k: 'chips'` nodes (`c` = cell labels, `hl` = highlighted indexes (green), `bad` = red, `dim` = faded, `mono: true` = uniform colour).
- `js/board.js` + `board-data.js`: Design Board (unchanged from Fanout; generic components incl. `stream` = Kafka). Storage keys use the `offset:` prefix (all localStorage keys renamed from `fanout:`; the hub origin is shared by every course, so prefixes must be unique).
- `js/test.js`: Test yourself (kinds `m`, `o` (estimate with checked `calc`, optional tolerance q[6]), `t`, `c`). The design-task “Sketch it on the Design Board” starts a board with Producers → Kafka topic.
- `js/guides.js`: board guide only.

### Lesson schema (same as Fanout)
`{ min, ref, learn[], met[3], nodes{ id: {k?, x, y, w?, l, i?, sub?, t?, c?…} }, steps[{ tag, n, h, p[], c:[key|warn|tip, text], table?, show?/add?/hide?, o{ node: overrides }, f[[from, to, kind, label]], m[3] }], code{title, src}, quiz[[q, opts, ans, why]] }`. Metric values starting with `!` show red, `+` green. Canvas 1000×520.

## Gotchas
- Lesson text is in single-quoted JS strings: use ’ instead of raw apostrophes. Code tabs are template strings: escape backticks and `${`.
- Estimates: the checker rejects any other option within 25 % of the calc; for exact answers (offset arithmetic) pass a tolerance like `0.01` as q[6].
- Never write inline heredocs with backslashes; write Python patch scripts to the scratchpad.
- The app caches loaded lesson modules: reload the page after rebuilding a module before walking it.

## Workflow used
- Fragments per lesson in the session scratchpad (`frag/mXX/L<n>.js`, `T<n>.js`), concatenated by `build.py` into `js/lessons/mXX.js` / `js/tests/mXX.js`. After a module is published, edit the module files directly.
- Every Python code block is extracted and `ast.parse`d; pure-Python ones (no broker needed) are also executed. Kafka’s murmur2 in core-concepts was verified against Kafka’s own UtilsTest value (`"21"` → −973932308).
- Browser walk: a small JS routine steps every lesson (`location.hash = #/<id>/<n>`), checks the step panel renders and that no visible node leaves the 1000×520 canvas.

## Status

COMPLETE 2026-12-04: 15 modules, 73 lessons, 3,285 questions, all live.

- [x] Engine, branding (Offset, `offset:` keys), gate (shared hub login, same `js/gate.json` as other courses)
- [x] m01 Kafka Fundamentals (5 lessons, 225 questions)
- [x] m02 Storage Internals
- [x] m03 Controllers & KRaft
- [x] m04 Replication & Durability
- [x] m05 Producers in Depth
- [x] m06 Consumers in Depth
- [x] m07 Delivery Semantics & Exactly-Once
- [x] m08 Schemas & Data Contracts
- [x] m09 Kafka Connect & CDC
- [x] m10 Kafka Streams & ksqlDB
- [x] m11 Security
- [x] m12 Operations & Performance
- [x] m13 Multi-Cluster & Disaster Recovery
- [x] m14 Event-Driven Patterns
- [x] m15 Capstone: An Order Pipeline
- [ ] (optional) Kafka simulators: partition/consumer-group assignment, ISR/acks/high-watermark, rebalance protocols, compaction

When adding a module: write `js/lessons/mXX.js` (≥10 steps per lesson), `js/tests/mXX.js` (45 per lesson), add the id to `READY`, run both checkers, walk every lesson in the browser, update this file, README counts and the hub card.

## Facts worth keeping consistent across lessons (Kafka 4.x)
- ZooKeeper removed in 4.0 (KRaft only). KIP-848 consumer protocol GA in 4.0. Share groups (KIP-932) early access in 4.0, maturing after.
- Java producer defaults since 3.0: `enable.idempotence=true`, `acks=all`; `linger.ms` default 5 since 4.0 (KIP-1030); batch.size 16384; buffer.memory 32 MB; delivery.timeout.ms 120000; max.in.flight 5.
- librdkafka (confluent-kafka): `partitioner=consistent_random` (CRC32) by default, `enable.idempotence=false` by default, `acks=all` default.
- Consumer: session.timeout.ms 45000, heartbeat 3000, max.poll.interval.ms 300000, max.poll.records 500, auto.offset.reset latest, auto.commit.interval 5000.
- Broker: log.segment.bytes 1 GiB, retention 168 h, index interval 4096 B, replica.lag.time.max.ms 30000, min.insync.replicas 1, unclean election off, offsets retention 7 days.
