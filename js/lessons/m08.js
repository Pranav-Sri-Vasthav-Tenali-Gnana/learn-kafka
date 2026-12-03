// Module 08 · Schemas & Data Contracts (KDG ch.3, DEDS ch.3, DDIA ch.4). Original text; books cited as further reading.
export default {
'serialization': {
  min: 24, ref: 'KDG ch.3 (Serializers) · DDIA ch.4 (Encoding and Evolution) · Apache Avro specification 1.11 · Protocol Buffers encoding guide · DEDS ch.3',
  learn: ['Explain why Kafka only stores bytes and where serialisation happens', 'Compare JSON, Avro and Protobuf on size, speed and schema handling', 'Read the Avro and Protobuf binary encodings at a basic level', 'Understand Avro writer/reader schema resolution and Protobuf field numbers', 'Choose a format for a given organisation and workload'],
  met: ['Bytes', 'Format', 'Schema needed'],
  nodes: {
    pr: { x: 110, y: 150, l: 'Producer app', i: 'user', sub: 'Order object', w: 170 },
    ser: { x: 330, y: 150, l: 'Serializer', i: 'gear', sub: 'object → bytes', w: 170 },
    k: { k: 'chips', x: 560, y: 150, w: 200, l: 'orders (bytes)', c: ['7b 22 6f …'], mono: true },
    de: { x: 760, y: 150, l: 'Deserializer', i: 'gear', sub: 'bytes → object', w: 170 },
    co: { x: 920, y: 280, l: 'Consumer', i: 'user', w: 130 },
    sch: { x: 330, y: 330, l: 'Schema', i: 'doc', sub: 'record Order { … }', w: 200 },
    note: { k: 'text', x: 600, y: 440, w: 560, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Bytes only', h: 'Kafka stores bytes, clients agree on meaning',
      p: ['A Kafka record’s key and value are **opaque byte arrays**. Brokers never parse them (apart from compression of whole batches). Turning objects into bytes is the job of the client’s **serializer**; turning them back is the **deserializer**’s.', 'Producer and consumer teams therefore share an implicit contract: the format and the structure of the bytes. If the producer changes either, every consumer may break. This module is about making that contract explicit and evolvable.'],
      c: ['key', 'The broker is format-agnostic; the contract lives between producers and consumers.'],
      show: ['pr', 'ser', 'k', 'de', 'co', 'note'], f: [['pr', 'ser', 'acc2', 'Order'], ['ser', 'k', 'acc2', 'bytes'], ['k', 'de', 'acc2', 'bytes'], ['de', 'co', 'acc2', 'Order']], o: { note: { t: 'Java: key.serializer / value.serializer · Python: SerializingProducer or serialize before produce()' } }, m: ['–', '?', '?'] },
    { tag: 'CONCEPT', n: 'JSON', h: 'JSON: readable and self-describing',
      p: ['Our order `{order_id:1234567, customer:"c-981", amount_cents:4999, currency:"EUR", paid:true}` is **88 bytes** of compact JSON. Every record repeats the field names, and numbers are text.', 'Pros: human-readable, universal, no schema needed to parse. Cons: no enforced structure, ambiguous types (is 1234567 an int or a float? JavaScript loses precision above 2^53), and size and parse cost several times higher than binary formats.'],
      c: ['tip', 'JSON is easy to start with and hard to evolve safely without an added schema.'],
      o: { ser: { sub: 'json.dumps' }, k: { c: ['7b 22 6f 72 64 65 72 …'] }, note: { t: 'JSON: 88 bytes · field names in every record' } }, m: ['88', 'JSON', 'no'] },
    { tag: 'CONCEPT', n: 'Avro', h: 'Avro: compact binary driven by a schema',
      p: ['Avro writes fields **in schema order with no names or tags**: integers as zig-zag varints, strings as length + bytes, booleans as one byte. The same order is **17 bytes**: `8e da 96 01` is 1234567, `0a` is length 5, then `c-981`, and so on.', 'The price: the bytes are meaningless without the exact **writer schema**. Something must deliver that schema to the reader, which is what Schema Registry does (next lesson).'],
      c: ['key', 'Avro data cannot be read without the writer’s schema.'],
      add: ['sch'], f: [['sch', 'ser', 'acc2', 'field order']], o: { ser: { sub: 'Avro writer' }, sch: { sub: 'record Order {long order_id; …}' }, k: { c: ['8e da 96 01 0a 63 …'] }, note: { t: 'Avro: 17 bytes · zig-zag varint: −2 → 03, 1234567 → 8e da 96 01' } }, m: ['17', 'Avro', 'yes'] },
    { tag: 'CONCEPT', n: 'Resolution', h: 'Avro schema resolution: writer vs reader',
      p: ['An Avro reader uses two schemas: the **writer schema** (how the bytes were written) and its own **reader schema** (what the application expects). Avro resolves them field by field by **name**: fields only in the writer are skipped; fields only in the reader take their **default**; types may be promoted (int → long, float → double).', 'This is what makes evolution possible: add a field with a default, and old and new readers both cope. A new field without a default breaks old data for new readers.'],
      c: ['key', 'Defaults are the currency of Avro evolution.'],
      o: { sch: { sub: 'writer v1 → reader v2 (+region default "EU")' }, de: { sub: 'resolve writer→reader' }, note: { t: 'Writer lacks "region" → reader fills default; writer has extra field → skipped' } } },
    { tag: 'CONCEPT', n: 'Protobuf', h: 'Protobuf: field numbers on the wire',
      p: ['Protobuf prefixes every field with a **tag**: `(field_number << 3) | wire_type`. The order is **21 bytes**: `08` = field 1 varint, `87 ad 4b` = 1234567; `12 05` = field 2, length 5, `c-981`…', 'Field **numbers**, not names, identify data, so renaming a field is safe but reusing or changing a number is not; mark removed numbers `reserved`. Unknown fields are skipped (and preserved) by old readers, so adding fields is safe. proto3 has no required fields.'],
      c: ['warn', 'Never reuse a Protobuf field number; reserve it when deleting.'],
      o: { ser: { sub: 'Protobuf' }, sch: { sub: 'message Order { int64 order_id = 1; … }' }, k: { c: ['08 87 ad 4b 12 05 …'] }, note: { t: 'Protobuf: 21 bytes · tag = field_number << 3 | wire_type' } }, m: ['21', 'Protobuf', 'for meaning'] },
    { tag: 'CONCEPT', n: 'JSON Schema', h: 'JSON Schema: structure for JSON',
      p: ['JSON Schema keeps JSON on the wire but adds a validating schema: types, required fields, enums. With Schema Registry it gives JSON a contract without changing consumers that parse JSON.', 'Evolution is trickier than Avro or Protobuf because of the **open vs closed content model** (`additionalProperties`): adding a field can be either compatible or breaking depending on that setting.'],
      c: ['tip', 'JSON Schema is a good bridge for JSON-heavy estates.'],
      o: { ser: { sub: 'JSON + validation' }, sch: { sub: '{"type":"object","required":[…]}' }, k: { c: ['7b 22 6f 72 …'] }, note: { t: 'Same 88 bytes; schema checks structure at produce time' } }, m: ['88', 'JSON Schema', 'validation'] },
    { tag: 'TRADE-OFF', n: 'Compare', h: 'Trade-off: choosing a format',
      table: [['', 'JSON', 'Avro', 'Protobuf'], ['Size (example)', '88 B', '17 B', '21 B'], ['Readable', 'Yes', 'No', 'No'], ['Schema to parse', 'No', 'Writer schema', 'For meaning; parses tags'], ['Evolution by', 'Convention', 'Names + defaults', 'Field numbers'], ['Code generation', 'Optional', 'Optional (generic records)', 'Usual'], ['Ecosystem', 'Universal', 'Kafka/Hadoop', 'gRPC, polyglot']],
      p: ['Avro is the traditional Kafka choice (dynamic generic records, strong Registry support). Protobuf suits organisations already using gRPC. JSON (ideally with JSON Schema) suits low volume and broad interoperability.'],
      c: ['tip', 'Pick one default per organisation; mixed formats multiply tooling.'],
      o: { note: { t: 'All three are supported by Confluent Schema Registry and its serializers' } } },
    { tag: 'CASE', n: 'Compression', h: 'Case: does compression close the gap?',
      p: ['Batch compression (zstd, lz4) removes much of JSON’s repeated field names, so on-disk and network size differences shrink, often to well under 2×. But the producer still serialises and the consumer still parses text, which costs CPU, and the broker’s page cache holds compressed batches only for the compressed form.', 'Measure with your data: compressed size, CPU per record on both sides, and end-to-end latency.'],
      c: ['tip', 'Compression narrows the size gap, not the parsing cost or the contract problem.'],
      o: { note: { t: 'Benchmark: 1 M records × {JSON, Avro, Protobuf} × {none, lz4, zstd}' } } },
    { tag: 'THEORY', n: 'Schema-on-read', h: 'Theory: schema-on-write vs schema-on-read',
      p: ['With schemaless JSON every consumer embeds its own idea of the structure: **schema-on-read**. Mistakes surface late, in consumers, often in production. With a registered schema checked by the serializer, invalid data is rejected **at write time**: schema-on-write.', 'Kleppmann (DDIA ch.4) frames evolution as **backward compatibility** (new code reads old data) and **forward compatibility** (old code reads new data). Kafka logs keep old data for a long time and many consumers upgrade independently, so both matter.'],
      c: ['key', 'Long-lived logs + independent teams ⇒ you need both directions of compatibility.'],
      o: { note: { t: 'Kafka topics outlive code versions: replays read years-old records' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: serialisation formats',
      table: [['Point', 'Takeaway'], ['Broker', 'Stores bytes only'], ['JSON', 'Readable, big, no contract'], ['Avro', 'Smallest, needs writer schema, defaults'], ['Protobuf', 'Field numbers, unknown fields skipped'], ['Choice', 'One default per organisation + Registry']],
      c: ['key', 'Binary formats with schemas make the producer–consumer contract explicit and evolvable.'],
      o: { note: { t: 'Next: Schema Registry and the wire format.' } } },
  ],
  code: { title: 'PYTHON · ENCODE ONE ORDER AS JSON, AVRO AND PROTOBUF BY HAND AND COMPARE BYTES', src: `
import json
import struct

def zigzag(n):
    return (n << 1) ^ (n >> 63)          # 0,-1,1,-2 -> 0,1,2,3 so small negatives stay short

def varint(n):
    out = bytearray()
    while True:
        b, n = n & 0x7F, n >> 7
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)

def avro_long(n):
    return varint(zigzag(n))

def avro_string(s):
    b = s.encode()
    return avro_long(len(b)) + b

def avro_encode(o):
    # Avro writes fields in schema order with no names or tags
    return (avro_long(o["order_id"]) + avro_string(o["customer"]) + avro_long(o["amount_cents"])
            + avro_string(o["currency"]) + bytes([1 if o["paid"] else 0]))

def pb_tag(field_number, wire_type):
    return varint((field_number << 3) | wire_type)   # wire type 0 = varint, 2 = length-delimited

def pb_string(field_number, s):
    b = s.encode()
    return pb_tag(field_number, 2) + varint(len(b)) + b

def protobuf_encode(o):
    return (pb_tag(1, 0) + varint(o["order_id"]) + pb_string(2, o["customer"])
            + pb_tag(3, 0) + varint(o["amount_cents"]) + pb_string(4, o["currency"])
            + pb_tag(5, 0) + varint(1 if o["paid"] else 0))

order = {"order_id": 1234567, "customer": "c-981", "amount_cents": 4999, "currency": "EUR", "paid": True}
encodings = {
    "JSON": json.dumps(order, separators=(",", ":")).encode(),
    "Avro": avro_encode(order),
    "Protobuf": protobuf_encode(order),
}
for name, data in encodings.items():
    print(f"{name:9s} {len(data):3d} bytes  {data[:21].hex(' ')}")
print("avro long 1234567 =", avro_long(1234567).hex(" "), "| avro long -2 =", avro_long(-2).hex(" "))
print("Schema Registry prefix (magic 0 + schema id 42) =", (bytes([0]) + struct.pack(">I", 42)).hex(" "))
` },
  quiz: [
    ['What does a Kafka broker know about the format of record values?', ['It parses JSON', 'Nothing: values are bytes', 'It requires Avro', 'It validates schemas'], 1, 'Opaque bytes.'],
    ['Why can Avro bytes not be read without a schema?', ['They are encrypted', 'Fields have no names or tags; order comes from the writer schema', 'They are compressed', 'They can'], 1, 'Schema-driven.'],
    ['What identifies a Protobuf field on the wire?', ['Its name', 'Its field number in the tag', 'Its position only', 'A UUID'], 1, 'Never reuse numbers.'],
  ],
},

'schema-registry': {
  min: 24, ref: 'Confluent Schema Registry docs (wire format, subject name strategies) · KDG ch.3 (Using Avro records with Kafka) · DEDS ch.3 · confluent-kafka-python schema_registry API',
  learn: ['Describe the Schema Registry wire format byte by byte', 'Explain schema ids, subjects and versions', 'Choose a subject naming strategy for single- and multi-type topics', 'Follow the serializer and deserializer flows and their caching', 'Run the registry safely in production (registration policy, HA, alternatives)'],
  met: ['Schema id', 'Subject', 'Version'],
  nodes: {
    pr: { x: 110, y: 120, l: 'Producer', i: 'user', sub: 'AvroSerializer', w: 170 },
    sr: { x: 470, y: 120, l: 'Schema Registry', i: 'layers', sub: 'REST :8081', w: 200 },
    st: { k: 'chips', x: 820, y: 120, w: 260, l: '_schemas (compacted)', c: ['…'], mono: true },
    k: { k: 'chips', x: 470, y: 300, w: 340, l: 'orders-3', c: ['…'], mono: true },
    co: { x: 860, y: 300, l: 'Consumer', i: 'user', sub: 'AvroDeserializer', w: 190 },
    note: { k: 'text', x: 470, y: 440, w: 700, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Problem', h: 'Who tells the reader the writer schema?',
      p: ['Avro bytes need the writer schema to decode, and Protobuf and JSON need it to be validated and understood. Embedding the whole schema in every record would erase the size advantage (a schema can be kilobytes; the record 17 bytes).', '**Schema Registry** stores schemas once, gives each a numeric **id**, and records carry only the id.'],
      c: ['key', 'Ship a 4-byte id per record, not the schema.'],
      show: ['pr', 'sr', 'k', 'co', 'note'], o: { note: { t: 'Confluent Schema Registry (also: Apicurio, Karapace, AWS Glue Schema Registry)' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Register', h: 'Registering a schema under a subject',
      p: ['Schemas are registered under a **subject** (by default `<topic>-value` or `<topic>-key`). The registry checks compatibility with the subject’s previous versions, assigns a **version** within the subject (1, 2, 3…) and a globally unique **schema id**. Registering an identical schema again returns the existing id.', 'Storage is a Kafka topic, `_schemas`: a single-partition compacted log written by the registry’s **primary** node. Other nodes forward writes to the primary and serve reads from memory.'],
      c: ['key', 'Subject → versions; each version points to a global schema id.'],
      add: ['st'], f: [['pr', 'sr', 'acc2', 'POST /subjects/orders-value/versions'], ['sr', 'st', 'acc2', 'append']], o: { st: { c: ['…', 'orders-value v1 → id 42'], hl: [1] }, sr: { sub: 'orders-value v1 = id 42' } }, m: ['42', 'orders-value', '1'] },
    { tag: 'CONCEPT', n: 'Wire format', h: 'The wire format: 5 bytes of framing',
      p: ['The serializer prepends a **magic byte 0** and the schema id as a **4-byte big-endian integer**, then the encoded payload: `00 | 00 00 00 2a | 8e da 96 01 0a …`. Protobuf adds a short list of **message indexes** after the id, identifying which message type in the .proto file was used.', 'Five bytes on a 17-byte Avro record is still far smaller than 88 bytes of JSON.'],
      c: ['key', 'Byte 0 = magic 0x00; bytes 1–4 = schema id; rest = payload.'],
      f: [['pr', 'k', 'acc2', '00 00 00 00 2a 8e da …']], o: { k: { c: ['…', '00|0000002a|8eda9601…'], hl: [1] }, note: { t: 'magic 0x00 · id 0x0000002a = 42 · Avro payload' } } },
    { tag: 'CONCEPT', n: 'Serializer', h: 'Serializer flow and caching',
      p: ['On the first record the serializer looks up (or registers) the schema and caches **schema → id**. Every later record is serialised locally with no registry call. With `auto.register.schemas=true` (the client default) any producer can register a new schema version by deploying new code.', 'In production, disable auto-registration, register schemas from CI after a compatibility check, and set `use.latest.version=true` or pin the version so producers can only write approved schemas.'],
      c: ['warn', 'auto.register.schemas=true lets any deploy change the contract; turn it off in production.'],
      f: [['pr', 'sr', 'acc2', 'lookup once']], o: { pr: { sub: 'cache: schema → 42' }, note: { t: 'auto.register.schemas=false · use.latest.version=true · CI registers + checks compatibility' } } },
    { tag: 'CONCEPT', n: 'Deserializer', h: 'Deserializer flow',
      p: ['The consumer reads the magic byte, extracts id 42, fetches `GET /schemas/ids/42` **once**, caches it and decodes the payload, using its own reader schema if configured (specific records) or the writer schema (generic records).', 'Because ids are immutable, caching is safe forever. A registry outage only affects clients that meet a **new** id they have not cached yet.'],
      c: ['tip', 'Ids are immutable, so clients cache them indefinitely.'],
      f: [['k', 'co', 'acc2', 'record (id 42)'], ['co', 'sr', 'acc2', 'GET /schemas/ids/42']], o: { co: { sub: 'cache: 42 → schema' } } },
    { tag: 'CONCEPT', n: 'Naming', h: 'Subject naming strategies',
      p: ['**TopicNameStrategy** (default): subject `<topic>-value`; one schema lineage per topic, so a topic holds one event type. **RecordNameStrategy**: subject = fully-qualified record name (`com.acme.OrderPlaced`); the same type can appear in many topics with one lineage. **TopicRecordNameStrategy**: `<topic>-<record name>`; several types per topic, each evolving separately.', 'Choose the last two when a topic carries **multiple event types** that must stay in order (e.g. all events of one order).'],
      c: ['key', 'Multiple event types in one topic ⇒ RecordName or TopicRecordName strategy.'],
      table: [['Strategy', 'Subject', 'Use when'], ['TopicName', 'orders-value', 'One type per topic'], ['RecordName', 'com.acme.OrderPlaced', 'Type reused across topics'], ['TopicRecordName', 'orders-com.acme.OrderPlaced', 'Many types per topic']],
      o: { note: { t: 'value.subject.name.strategy=io.confluent.kafka.serializers.subject.TopicRecordNameStrategy' } } },
    { tag: 'CASE', n: 'Multi-type', h: 'Case: several event types in one topic',
      p: ['An `order-events` topic carries OrderPlaced, OrderPaid and OrderShipped so per-order ordering holds. Options: TopicRecordNameStrategy with three subjects, or a single subject whose schema is an Avro **union** / Protobuf `oneof` of the three types using **schema references**.', 'Schema references let one schema import another registered schema by subject and version, so the union lists `OrderPlaced`, `OrderPaid`, `OrderShipped` without copying them.'],
      c: ['tip', 'Union with references keeps one compatibility lineage and a closed set of types.'],
      o: { st: { c: ['…', 'orders-value v1 → id 42', 'order-events v1 → id 57'], hl: [2] }, note: { t: '["com.acme.OrderPlaced","com.acme.OrderPaid","com.acme.OrderShipped"] as references' } } },
    { tag: 'CONCEPT', n: 'Operations', h: 'Running the registry in production',
      p: ['The registry is on the produce path for **new** schemas and on the consume path for **unseen** ids, so run several nodes behind a load balancer; one is elected primary for writes. Back up `_schemas` (it is the source of truth) and protect it with ACLs; deleting it loses all ids.', 'Secure the REST API (TLS, authentication, per-subject authorisation) so that only CI can register or delete. Soft deletes hide versions; hard deletes are permanent and can make old records unreadable.'],
      c: ['warn', 'Never hard-delete a schema that records in any topic still reference.'],
      o: { sr: { sub: '3 nodes · 1 primary' }, note: { t: 'Lose _schemas ⇒ every record’s id becomes meaningless' } } },
    { tag: 'THEORY', n: 'Contracts', h: 'Theory: the registry as a contract store',
      p: ['The registry does more than save bytes: it is where the producer–consumer **contract** lives, with history (versions), enforcement (compatibility checks at registration) and discovery (consumers can browse subjects). That moves data-format arguments from production incidents to code review and CI.', 'Newer registries add **data contracts**: metadata (owner, PII tags) and rules (field validation, encryption, migration) attached to schemas; lesson 4 returns to this.'],
      c: ['key', 'Schemas registered in CI turn breaking changes into failed builds.'],
      o: { note: { t: 'CI: test compatibility → register → deploy producer' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: Schema Registry',
      table: [['Concept', 'Meaning'], ['Schema id', 'Global, immutable, 4 bytes in each record'], ['Subject', 'Lineage of versions (topic-value by default)'], ['Wire format', '0x00 + id + payload'], ['Clients', 'Cache ids; call registry only for new ones'], ['Production', 'No auto-register; CI registers; HA + backups']],
      c: ['key', 'Schemas stored once, referenced by id, checked at registration.'],
      o: { note: { t: 'Next: compatibility modes and safe evolution.' } } },
  ],
  code: { title: 'PYTHON · AVRO WITH SCHEMA REGISTRY AND THE 5-BYTE HEADER (confluent-kafka)', src: `from confluent_kafka import Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

ORDER_V1 = """{
  "type": "record", "name": "OrderPlaced", "namespace": "com.acme",
  "fields": [
    {"name": "order_id", "type": "long"},
    {"name": "customer", "type": "string"},
    {"name": "amount_cents", "type": "long"},
    {"name": "currency", "type": "string"},
    {"name": "paid", "type": "boolean"}
  ]
}"""

sr = SchemaRegistryClient({"url": "http://localhost:8081"})
schema_id = sr.register_schema("orders-value", Schema(ORDER_V1, "AVRO"))   # normally done by CI
print("registered id", schema_id)

serializer = AvroSerializer(sr, ORDER_V1, conf={
    "auto.register.schemas": False,   # producers may only use registered schemas
    "use.latest.version": True,
})
deserializer = AvroDeserializer(sr)
producer = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True})

order = {"order_id": 1234567, "customer": "c-981", "amount_cents": 4999, "currency": "EUR", "paid": True}
ctx = SerializationContext("orders", MessageField.VALUE)
payload = serializer(order, ctx)

magic, sid = payload[0], int.from_bytes(payload[1:5], "big")
print(f"magic={magic} schema_id={sid} avro_bytes={len(payload) - 5} total={len(payload)}")
producer.produce("orders", key=str(order["order_id"]), value=payload)
producer.flush()

print(deserializer(payload, ctx))     # fetches schema 'sid' once, then cached
# Java: props.put("value.serializer", KafkaAvroSerializer.class);
#       props.put("schema.registry.url", "http://localhost:8081");
#       props.put("auto.register.schemas", false); props.put("use.latest.version", true);` },
  quiz: [
    ['What follows the magic byte in the Confluent wire format?', ['The schema text', 'A 4-byte big-endian schema id', 'The topic name', 'A CRC'], 1, 'Then the payload.'],
    ['Default subject for the value schema of topic orders?', ['orders', 'orders-value', 'com.acme.Order', 'value-orders'], 1, 'TopicNameStrategy.'],
    ['Why disable auto.register.schemas in production?', ['Speed', 'So only reviewed schemas registered by CI can be written', 'It is required by Avro', 'To save ids'], 1, 'Control the contract.'],
  ],
},

'compatibility': {
  min: 26, ref: 'Confluent Schema Registry docs: Schema Evolution and Compatibility · Apache Avro spec: Schema Resolution · DDIA ch.4 · DEDS ch.3 (schema evolution) · Protobuf “Updating a message type” guide',
  learn: ['Define BACKWARD, FORWARD, FULL and NONE compatibility precisely', 'Know which schema changes each mode allows', 'Understand transitive vs non-transitive checks', 'Choose the upgrade order (consumers or producers first) for each mode', 'Plan a breaking change safely with a new topic'],
  met: ['Mode', 'Change', 'Verdict'],
  nodes: {
    sr: { x: 500, y: 90, l: 'Schema Registry', i: 'layers', sub: 'orders-value: BACKWARD', w: 240 },
    old: { x: 150, y: 250, l: 'Data / code v1', i: 'doc', sub: 'order_id, amount_cents, currency', w: 250 },
    neu: { x: 850, y: 250, l: 'Data / code v2', i: 'doc', sub: 'v1 + channel (default "web")', w: 250 },
    note: { k: 'text', x: 500, y: 420, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'The question', h: 'Compatibility is about who reads what',
      p: ['When a schema changes from v1 to v2, two populations meet: **data** written with v1 and v2 (old records stay in the topic), and **code** using v1 and v2 (teams upgrade at different times). Compatibility modes say which combinations must work.', 'The registry enforces the mode when a new version is registered, rejecting incompatible schemas before any producer can use them.'],
      c: ['key', 'A mode is a promise about which code can read which data.'],
      show: ['sr', 'old', 'neu', 'note'], o: { note: { t: 'Registry default mode: BACKWARD (configurable globally and per subject)' } }, m: ['BACKWARD', '–', '–'] },
    { tag: 'CONCEPT', n: 'BACKWARD', h: 'BACKWARD: new code reads old data',
      p: ['A v2 reader must decode v1 data. Allowed: **delete fields**, **add fields with defaults**. Not allowed: add a field without a default (v1 data has nothing to fill it).', 'Upgrade order: **consumers first**. They can read both old records and anything old producers still write; then producers switch to v2. BACKWARD is the default because it lets new consumers **rewind** and read older data.'],
      c: ['key', 'BACKWARD ⇒ upgrade consumers first.'],
      f: [['old', 'neu', 'good', 'v1 data → v2 reader']], o: { sr: { sub: 'BACKWARD: new reads previous' }, note: { t: 'OK: delete field, add field with default · REJECT: add required field' } }, m: ['BACKWARD', 'add optional', 'ok'] },
    { tag: 'CONCEPT', n: 'FORWARD', h: 'FORWARD: old code reads new data',
      p: ['A v1 reader must decode v2 data. Allowed: **add fields** (old readers skip them), **delete fields that had defaults** (old readers fill the default). Not allowed: delete a required field (old readers would have nothing to put there).', 'Upgrade order: **producers first**. Old consumers keep working on new data; consumers upgrade at their own pace.'],
      c: ['key', 'FORWARD ⇒ upgrade producers first.'],
      f: [['neu', 'old', 'good', 'v2 data → v1 reader']], o: { sr: { sub: 'FORWARD: previous reads new' }, note: { t: 'OK: add field, delete optional field · REJECT: delete required field' } }, m: ['FORWARD', 'add field', 'ok'] },
    { tag: 'CONCEPT', n: 'FULL', h: 'FULL: both directions',
      p: ['FULL requires both: v2 reads v1 data and v1 reads v2 data. Allowed: **add or delete only optional fields** (fields with defaults). Producers and consumers can upgrade **in any order**.', 'NONE disables checks: any change is accepted and you are on your own. Use it only for experimental subjects.'],
      c: ['key', 'FULL ⇒ any upgrade order; only optional fields change.'],
      f: [['old', 'neu', 'good', ''], ['neu', 'old', 'good', '']], o: { sr: { sub: 'FULL: both directions' }, note: { t: 'FULL: add/delete fields that have defaults · NONE: no checks' } }, m: ['FULL', 'add optional', 'ok'] },
    { tag: 'CONCEPT', n: 'Transitive', h: 'Transitive: check against every version',
      p: ['Plain modes compare the new schema with the **latest** version only. `_TRANSITIVE` variants compare with **all** previous versions. Compatibility is not transitive by itself: v2 compatible with v1 and v3 with v2 does not make v3 compatible with v1.', 'Example: v2 adds `channel` with a default; v3 keeps `channel` but drops its default. v3 reads v2 data (channel present), so BACKWARD passes, but it cannot read v1 data, so BACKWARD_TRANSITIVE rejects it. If topics keep data from all versions (long retention, compaction), use a transitive mode.'],
      c: ['warn', 'Long-retention or compacted topics need _TRANSITIVE checks.'],
      o: { sr: { sub: 'BACKWARD_TRANSITIVE' }, old: { s: 'bad', sub: 'v1: no channel' }, neu: { sub: 'v3: channel (no default)' }, note: { t: 'v3 vs v2 ok · v3 vs v1 REJECT: channel missing in writer and no default' } }, m: ['B_TRANSITIVE', 'drop default', 'REJECT'] },
    { tag: 'CASE', n: 'Change table', h: 'Case: common changes under each mode',
      table: [['Change (Avro)', 'BACKWARD', 'FORWARD', 'FULL'], ['Add field with default', 'ok', 'ok', 'ok'], ['Add field without default', 'REJECT', 'ok', 'REJECT'], ['Delete field with default', 'ok', 'ok', 'ok'], ['Delete required field', 'ok', 'REJECT', 'REJECT'], ['int → long', 'ok', 'REJECT', 'REJECT'], ['Rename (with alias)', 'ok', 'REJECT', 'REJECT'], ['Add enum symbol', 'ok', 'only with enum default', 'only with enum default']],
      p: ['Type changes follow Avro promotion rules (int → long → float → double, string ↔ bytes) in the reading direction only. Renames work for new readers via **aliases**, but old readers do not know the new name.'],
      c: ['tip', 'Default to “add optional fields, never remove required ones”.'],
      o: { old: { s: '', sub: 'order_id, amount_cents, currency' }, neu: { sub: 'v1 + channel (default "web")' }, note: { t: 'Run the code below: it checks these changes with a simplified Avro resolver' } } },
    { tag: 'CONCEPT', n: 'Protobuf & JSON', h: 'Protobuf and JSON Schema rules',
      p: ['Protobuf: adding and removing fields is wire-compatible both ways (unknown fields are skipped, missing ones default). Breaking: changing a field number or an incompatible type. Confluent recommends **BACKWARD_TRANSITIVE** for Protobuf, because adding new message types to a file is not forward compatible.', 'JSON Schema: whether adding a property is compatible depends on the content model. Open models (`additionalProperties` allowed) accept added properties; closed models make additions breaking in one direction.'],
      c: ['tip', 'For Protobuf use BACKWARD_TRANSITIVE and never reuse field numbers.'],
      o: { note: { t: 'Protobuf: reserved 4; reserved "currency";  ⇒ number and name can never return' } } },
    { tag: 'CASE', n: 'Breaking change', h: 'Case: shipping a breaking change',
      p: ['Sometimes the model must break (split `amount` into `amount_cents` + `currency`). Do not set the subject to NONE. Create a **new topic** (`orders.v2`) with a new subject; run a translator or dual-write so both topics are fed; migrate consumers one by one; retire the old topic after its last consumer leaves and retention passes.', 'Alternative within one topic: add the new fields as optional, populate both old and new for a transition period, then deprecate the old ones; this works when the change can be expressed additively.'],
      c: ['warn', 'Breaking change ⇒ new topic + migration, not compatibility NONE.'],
      f: [['old', 'neu', 'acc2', 'translator v1 → v2 topic']], o: { neu: { sub: 'orders.v2 · new subject' }, note: { t: 'orders (v1) → translator → orders.v2 · consumers migrate · old topic retired' } } },
    { tag: 'TRADE-OFF', n: 'Choosing', h: 'Trade-off: choosing a mode',
      table: [['Mode', 'Upgrade first', 'Fits'], ['BACKWARD', 'Consumers', 'Default; consumers rewinding'], ['FORWARD', 'Producers', 'Many slow-moving consumers'], ['FULL', 'Any', 'Independent teams, safest'], ['*_TRANSITIVE', 'Same', 'Long retention / compacted'], ['NONE', '—', 'Experiments only']],
      p: ['Shared, long-lived business topics often use **FULL_TRANSITIVE** or **BACKWARD_TRANSITIVE**: strict, but every reader can process the whole history.'],
      c: ['tip', 'Set the mode per subject: PUT /config/orders-value {"compatibility": "FULL_TRANSITIVE"}.'],
      o: { sr: { sub: 'orders-value: FULL_TRANSITIVE' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: compatibility',
      table: [['Mode', 'Guarantee', 'Safe changes'], ['BACKWARD', 'New reads old', 'Delete fields, add optional'], ['FORWARD', 'Old reads new', 'Add fields, delete optional'], ['FULL', 'Both', 'Add/delete optional'], ['_TRANSITIVE', 'vs all versions', 'Same, stricter']],
      c: ['key', 'Optional fields with defaults are the safe path in every mode.'],
      o: { note: { t: 'Next: designing events and data contracts.' } } },
  ],
  code: { title: 'PYTHON · A SIMPLIFIED AVRO COMPATIBILITY CHECKER FOR EACH MODE', src: `
PROMOTIONS = {("int", "long"), ("int", "float"), ("int", "double"), ("long", "float"),
              ("long", "double"), ("float", "double"), ("string", "bytes"), ("bytes", "string")}
NO_DEFAULT = object()

def field(name, typ, default=NO_DEFAULT):
    return {"name": name, "type": typ, "default": default}

def can_read(reader, writer):
    """Simplified Avro rule for flat records: can 'reader' decode data written with 'writer'?"""
    problems = []
    w = {f["name"]: f for f in writer}
    for f in reader:
        if f["name"] in w:
            wt, rt = w[f["name"]]["type"], f["type"]
            if wt != rt and (wt, rt) not in PROMOTIONS:
                problems.append(f"{f['name']}: {wt} -> {rt}")
        elif f["default"] is NO_DEFAULT:
            problems.append(f"{f['name']}: missing in writer and no default")
    return problems                       # writer-only fields are simply skipped

def check(mode, new, history):
    targets = history if mode.endswith("TRANSITIVE") else history[-1:]
    base = mode.replace("_TRANSITIVE", "")
    problems = []
    for old in targets:
        if base in ("BACKWARD", "FULL"):
            problems += can_read(new, old)          # new consumers read old data
        if base in ("FORWARD", "FULL"):
            problems += can_read(old, new)          # old consumers read new data
    return problems

v1 = [field("order_id", "long"), field("amount_cents", "int"), field("currency", "string")]
v2 = v1 + [field("channel", "string", "web")]                     # add optional field
v3 = [f for f in v2 if f["name"] != "currency"]                     # delete a required field
v4 = [field("order_id", "long"), field("amount_cents", "long"),     # widen int -> long
      field("currency", "string", "EUR"), field("channel", "string", "web")]
v5 = v2 + [field("coupon", "string")]                               # add required field
v6 = v1 + [field("channel", "string")]                              # drop channel's default

cases = {"v2 add optional": (v2, [v1]), "v3 delete required": (v3, [v1, v2]),
         "v4 int->long + default": (v4, [v1, v2]), "v5 add required": (v5, [v1, v2]),
         "v6 drop a default": (v6, [v1, v2])}
modes = ["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FULL"]
print(f"{'change':24s}" + "".join(f"{m:>20s}" for m in modes))
for name, (new, hist) in cases.items():
    row = ["ok" if not check(m, new, hist) else "REJECT" for m in modes]
    print(f"{name:24s}" + "".join(f"{r:>20s}" for r in row))
print("why v5 fails BACKWARD:", check("BACKWARD", v5, [v1, v2]))
print("why v4 fails FORWARD:", check("FORWARD", v4, [v1, v2]))
print("why v6 fails transitively:", check("BACKWARD_TRANSITIVE", v6, [v1, v2]))
` },
  quiz: [
    ['Under BACKWARD compatibility, who upgrades first?', ['Producers', 'Consumers', 'Brokers', 'Any order'], 1, 'New readers read old data.'],
    ['Which change is allowed in FULL mode?', ['Add a required field', 'Add a field with a default', 'Change int to string', 'Delete a required field'], 1, 'Optional fields only.'],
    ['What does BACKWARD_TRANSITIVE add over BACKWARD?', ['Nothing', 'Checks against all previous versions, not just the latest', 'Forward checks', 'Skips checks'], 1, 'Whole history.'],
  ],
},

'event-design': {
  min: 26, ref: 'DEDS ch.3 (Designing events) · Fowler “What do you mean by Event-Driven?” · CloudEvents 1.0 spec + Kafka protocol binding · Confluent docs: Data Contracts · KDG ch.3 (keys and headers)',
  learn: ['Distinguish event notification, event-carried state transfer and commands', 'Choose keys for ordering, compaction and partitioning', 'Design an envelope: ids, types, time, correlation and causation, headers', 'Decide topic granularity and naming', 'Write a data contract: ownership, schema, semantics, SLOs, PII rules'],
  met: ['Event type', 'Key', 'Contract'],
  nodes: {
    svc: { x: 120, y: 120, l: 'Checkout service', i: 'user', sub: 'owner: team-checkout', w: 210 },
    ev: { x: 460, y: 120, l: 'Event', i: 'doc', sub: 'headers + key + value', w: 220 },
    t: { k: 'chips', x: 800, y: 120, w: 300, l: 'commerce.orders.order-events', c: ['…'], mono: true },
    c1: { x: 660, y: 300, l: 'Shipping', i: 'user', w: 140 },
    c2: { x: 860, y: 300, l: 'Analytics', i: 'user', w: 140 },
    ct: { x: 200, y: 300, l: 'Data contract', i: 'key', sub: 'schema · semantics · SLO · PII', w: 260 },
    note: { k: 'text', x: 500, y: 450, w: 760, l: 'NOTE', t: '—' },
  },
  steps: [
    { tag: 'SETUP', n: 'Beyond schemas', h: 'A schema is not yet a good event',
      p: ['A schema says which fields exist. Good event design also decides **what an event means**, **what it is keyed by**, **which topic** it goes to, **what metadata** travels with it, and **what the producer promises** consumers. Those choices outlive any code that uses them.', 'This lesson covers event kinds, keys, envelopes, topic design and data contracts.'],
      c: ['key', 'Events are a public API: design them deliberately.'],
      show: ['svc', 'ev', 't', 'c1', 'c2', 'note'], f: [['svc', 'ev', 'acc2', ''], ['ev', 't', 'acc2', 'produce'], ['t', 'c1', 'acc2', ''], ['t', 'c2', 'acc2', '']], o: { note: { t: 'Producer team owns the event; many consumer teams depend on it' } }, m: ['–', '–', '–'] },
    { tag: 'CONCEPT', n: 'Kinds', h: 'Notification, state transfer or command?',
      p: ['**Event notification**: a thin fact (`OrderPlaced{order_id}`); consumers call back for details. Low coupling in data, high coupling at runtime. **Event-carried state transfer**: the event carries the data consumers need (`OrderPlaced{order_id, items, address…}`), so consumers can keep local copies and stay up when the producer is down.', 'A **command** (`ShipOrder`) asks one specific receiver to do something; it can be rejected. Name events in the past tense (facts that happened); keep commands on separate topics with a single intended consumer.'],
      c: ['key', 'Events are past-tense facts; commands are requests. Do not mix them.'],
      table: [['Kind', 'Example', 'Trade-off'], ['Notification', 'OrderPlaced{id}', 'Small; consumers call back'], ['State transfer', 'OrderPlaced{id, items, …}', 'Bigger; autonomous consumers'], ['Delta vs snapshot', 'AddressChanged vs Order{full}', 'Intent vs easy compaction'], ['Command', 'ShipOrder', 'One receiver, can fail']],
      o: { ev: { sub: 'OrderPlaced (past tense)' } }, m: ['OrderPlaced', '–', '–'] },
    { tag: 'CONCEPT', n: 'Keys', h: 'Choosing the key',
      p: ['The key decides the **partition**, hence **ordering**, and in compacted topics which records **replace** each other. Key by the entity whose events must stay in order: `order_id` for order events, so OrderPlaced, OrderPaid and OrderCancelled for one order are consumed in sequence.', 'Avoid keys with heavy skew (a single big tenant), null keys where order matters, and keys that change meaning over time. The key is part of the contract: changing it, or the partition count, breaks ordering guarantees.'],
      c: ['key', 'Key = the unit of ordering and compaction.'],
      o: { t: { c: ['981: Placed', '981: Paid', '977: Placed'], hl: [0, 1] }, ev: { sub: 'key = order_id 981' }, note: { t: 'All events of order 981 → same partition → in order' } }, m: ['OrderPlaced', 'order_id', '–'] },
    { tag: 'CONCEPT', n: 'Envelope', h: 'The envelope: metadata every event needs',
      p: ['Every event should carry a unique **event id** (for dedup), a **type** and **schema version**, a **source**, an **event time** (when it happened, not when it was sent), and **correlation** and **causation** ids to trace flows: OrderPaid’s causation id is OrderPlaced’s id; both share the correlation id of the checkout.', 'The **CloudEvents** standard names these (`id`, `type`, `source`, `time`, `specversion`); its Kafka binding puts them in headers as `ce_id`, `ce_type`… so routers and tracing read them without deserialising the payload.'],
      c: ['tip', 'Put routing and tracing metadata in headers; business data in the value.'],
      o: { ev: { sub: 'ce_id, ce_type, ce_time, correlation_id' }, note: { t: 'headers: ce_specversion=1.0 ce_id=… ce_type=com.acme.OrderPlaced ce_source=/checkout-service' } } },
    { tag: 'CONCEPT', n: 'Topics', h: 'Topic granularity and naming',
      p: ['One event type per topic is simplest (one schema, one subject). But events that must be **ordered together** (an order’s lifecycle) belong in **one topic** with the same key, using multiple types (TopicRecordNameStrategy or a union). Do not split per consumer or per environment inside a cluster.', 'Adopt a naming convention such as `<domain>.<entity>.<event-or-kind>` (`commerce.orders.order-events`), reserve prefixes for internal topics (`_` or `app-id-`), and avoid version numbers unless a breaking change forces a new topic.'],
      c: ['tip', 'Same ordering needs ⇒ same topic; otherwise one type per topic.'],
      o: { t: { c: ['981: Placed', '981: Paid', '981: Cancelled'], hl: [] }, note: { t: 'commerce.orders.order-events · commerce.payments.payment-events · _internal.*' } } },
    { tag: 'CONCEPT', n: 'Size & deletes', h: 'Large payloads and deletes',
      p: ['Default maximum record size is about **1 MB** (`message.max.bytes`). Large documents (images, PDFs) go to object storage and the event carries a reference: the **claim check** pattern. Raising limits hurts memory, replication and latency for everyone.', 'Deletes in compacted topics use **tombstones** (key with null value). For personal data, plan erasure up front: keep PII out of events, pseudonymise it, or encrypt it per subject and delete the key (crypto-shredding).'],
      c: ['warn', 'Logs are hard to edit: design PII handling before the first event is written.'],
      o: { ev: { sub: 'email → hmac:049c…' }, note: { t: 'claim check: s3://docs/invoice-981.pdf in the event, not the PDF' } } },
    { tag: 'CONCEPT', n: 'Contract', h: 'Data contracts',
      p: ['A **data contract** is the producer team’s published promise: **schema** (with compatibility mode), **semantics** (what each field and event means, units, time zones), **keys and ordering**, **quality and SLOs** (freshness, completeness), **ownership** and support channel, and **policies** (PII classification, retention, access).', 'Modern registries attach metadata and rules to schemas (e.g. field must match a pattern, PII must be encrypted) and enforce them in serializers; the rest lives in a catalogue next to the schema.'],
      c: ['key', 'Contract = schema + meaning + ordering + SLOs + owner + policies.'],
      add: ['ct'], f: [['ct', 'ev', 'acc2', 'rules checked at produce']], o: { ct: { sub: 'owner team-checkout · FULL_TRANSITIVE' }, note: { t: 'freshness p99 < 5 s · PII: email pseudonymised · retention 30 d · on-call #checkout' } }, m: ['OrderPlaced', 'order_id', 'v3'] },
    { tag: 'CASE', n: 'Validation', h: 'Case: catching violations at the producer',
      p: ['A producer bug sends key 981 for an event whose body says order 982, and puts an email in clear text. Consumers would mis-order events and leak PII. A contract check in the producer library (or registry rules) rejects it before it reaches the topic.', 'The code below implements such checks: known type, key matches the declared key field, PII pseudonymised, size under the limit.'],
      c: ['tip', 'Validate at write time; consumers should not have to defend against contract breaches.'],
      f: [['ev', 't', 'bad', 'rejected']], o: { ev: { s: 'bad', sub: 'key 981 ≠ order_id 982 · email clear' }, note: { t: 'violations: key mismatch, PII in clear text → produce refused' } } },
    { tag: 'THEORY', n: 'Coupling', h: 'Theory: events and coupling',
      p: ['Events reduce **temporal** coupling (producer and consumers need not be up together) but create **data** coupling: every field you publish may be depended on forever. Publish deliberately designed **public events**, not your database rows; keep internal details out (Fowler, DEDS ch.3).', 'Domain-driven design helps: events express facts in the producer’s bounded context language, and consumers translate them into their own models (anti-corruption layer).'],
      c: ['key', 'Publish domain facts, not table rows; every field is a promise.'],
      o: { ev: { s: '', sub: 'public domain event' }, note: { t: 'CDC of raw tables leaks internals; transform to public events (outbox, module 14)' } } },
    { tag: 'RECAP', n: 'Recap', h: 'Recap: event design',
      table: [['Decision', 'Guideline'], ['Kind', 'Past-tense facts; commands separate'], ['Payload', 'Notification vs state transfer by consumer needs'], ['Key', 'Entity that needs ordering'], ['Envelope', 'id, type, version, source, time, correlation, causation'], ['Topic', 'Ordered-together types share a topic'], ['Contract', 'Schema + semantics + SLOs + owner + PII rules']],
      c: ['key', 'Treat events as a versioned public API with an owner.'],
      o: { note: { t: 'Next module: Kafka Connect and CDC.' } } },
  ],
  code: { title: 'PYTHON · BUILD A CLOUDEVENTS-STYLE ENVELOPE AND ENFORCE A DATA CONTRACT', src: `
import hashlib
import hmac
import json
import uuid
from datetime import datetime, timezone

CONTRACT = {                                  # what the owning team promises consumers
    "topic": "commerce.orders.order-events",
    "owner": "team-checkout",
    "types": {"OrderPlaced": 3, "OrderPaid": 1, "OrderCancelled": 2},   # type -> schema version
    "key": "order_id",
    "pii": {"email"},                          # must never appear in clear text
    "max_bytes": 64 * 1024,
}

PII_KEY = b"load-me-from-a-secret-store"      # keyed hash: plain SHA-256 of an email is guessable

def pseudonymise(value):
    return "hmac:" + hmac.new(PII_KEY, value.encode(), hashlib.sha256).hexdigest()[:16]

def make_event(event_type, data, causation_id=None, correlation_id=None):
    event_id = str(uuid.uuid4())
    headers = {                                # CloudEvents Kafka binding uses ce_ headers
        "ce_specversion": "1.0",
        "ce_id": event_id,
        "ce_type": f"com.acme.{event_type}",
        "ce_source": "/checkout-service",
        "ce_time": datetime.now(timezone.utc).isoformat(),
        "ce_dataschemaversion": str(CONTRACT["types"][event_type]),
        "correlation_id": correlation_id or event_id,
        "causation_id": causation_id or "",
    }
    payload = {k: (pseudonymise(v) if k in CONTRACT["pii"] else v) for k, v in data.items()}
    return str(data[CONTRACT["key"]]), headers, json.dumps(payload).encode()

def violations(key, headers, value):
    problems = []
    event_type = headers["ce_type"].rsplit(".", 1)[-1]
    if event_type not in CONTRACT["types"]:
        problems.append(f"unknown type {event_type}")
    body = json.loads(value)
    if str(body.get(CONTRACT["key"])) != key:
        problems.append("key does not match order_id: ordering per order is lost")
    for field in CONTRACT["pii"]:
        if field in body and not str(body[field]).startswith("hmac:"):
            problems.append(f"PII field {field} in clear text")
    if len(value) > CONTRACT["max_bytes"]:
        problems.append("too large: use a claim check (store blob, send reference)")
    return problems

placed_key, placed_headers, placed_value = make_event(
    "OrderPlaced", {"order_id": 981, "email": "ana@example.com", "amount_cents": 4999, "currency": "EUR"})
paid = make_event("OrderPaid", {"order_id": 981, "payment_id": "pay-77"},
                  causation_id=placed_headers["ce_id"], correlation_id=placed_headers["correlation_id"])

for key, headers, value in [(placed_key, placed_headers, placed_value), paid]:
    print(headers["ce_type"], "key", key, value.decode(), "->", violations(key, headers, value) or "ok")
print("same correlation id:", paid[1]["correlation_id"] == placed_headers["correlation_id"])
bad = ("981", dict(placed_headers), json.dumps({"order_id": 982, "email": "ana@example.com"}).encode())
print("bad event ->", violations(*bad))
# Producing it: producer.produce(CONTRACT["topic"], key=key, value=value, headers=list(headers.items()))` },
  quiz: [
    ['How should events be named?', ['Imperative (ShipOrder)', 'Past tense facts (OrderPlaced)', 'By table name', 'By consumer'], 1, 'Commands differ.'],
    ['What should the key of order lifecycle events be?', ['A random UUID', 'order_id, so one order’s events stay in order', 'The event type', 'Null'], 1, 'Unit of ordering.'],
    ['What is a claim check?', ['A schema check', 'Storing a large payload elsewhere and sending a reference', 'A consumer offset', 'An ACL'], 1, 'Large payloads.'],
  ],
},
};
