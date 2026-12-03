# Offset: learn Apache Kafka, one offset at a time

An interactive Apache Kafka course at production depth, built on the ideas in *Kafka: The Definitive Guide* (Shapira, Palino, Sivaram, Petty), *Designing Event-Driven Systems* (Stopford), *Designing Data-Intensive Applications* (Kleppmann) and the Apache Kafka documentation and KIPs. All text, diagrams and questions are original; each lesson names the chapters to read next.

## What's inside
- **73 lessons in 15 modules**: fundamentals · storage internals (segments, indexes, batches, retention, compaction) · controllers and KRaft · replication, ISR, high watermark and acks · producers (batching, partitioners, retries, idempotence) · consumers (groups, poll loop, commits, rebalancing protocols, lag) · delivery semantics and exactly-once · schemas and Schema Registry · Kafka Connect and Debezium CDC · Kafka Streams and ksqlDB · security · operations and tiered storage · multi-cluster and MirrorMaker 2 · event-driven patterns (outbox, event sourcing, CQRS, retries and DLQs, sagas) · a guided capstone project.
- Each lesson is an animated step-by-step story (10+ steps) with partition logs drawn offset by offset, live metrics, a recap table, a **Build it** tab with Python (confluent-kafka) code and Java notes, and a quiz.
- **Test yourself**: 45 questions per lesson (20 multiple choice, 12 estimates whose arithmetic is shown and machine-checked, 10 theory questions with model answers, 3 design tasks with rubrics).
- **Design Board** to sketch Kafka architectures, and **cheatsheets** generated from the lessons.

Modules are published as they are finished; unfinished ones show as “coming soon”.

## Run locally
```
node tools/serve.mjs 5195     # then open http://localhost:5195
node tools/check.mjs          # validate lesson data
node tools/checktests.mjs     # validate question banks and recompute every estimate
```
The site is behind the shared Learning Hub sign-in (`js/gate.js`). For local development, `dev.html` (git-ignored) loads the app without the gate.

Sister projects: learn-system-design (Fanout), learn-rest-api (Endpoint), learn-sql (Joinery), learn-python (Dunder).
