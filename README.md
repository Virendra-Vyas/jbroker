# jbroker

A message broker written from scratch in Java 21 that speaks the Kafka wire protocol, so
existing Kafka clients can produce to it and consume from it without changes.

It has no runtime dependencies: sockets, a binary protocol codec and an append-only log on disk,
all in plain JDK code.

## Status

Working today, on a single node:

| Area | What works |
|---|---|
| Protocol | ApiVersions v0–2, Metadata v1–8, Produce v3–8, Fetch v4–11, ListOffsets v1–5. A client that opens with a newer ApiVersions gets the v0 `UNSUPPORTED_VERSION` answer and negotiates down. |
| Produce | acks 0, 1 and -1; record batches (message format v2) are checked (magic, length, CRC-32C) and stored byte for byte, compressed or not; a request is written whole or not at all |
| Fetch | long polling (`max_wait_ms` / `min_bytes`, woken by appends), per-partition and per-response byte limits, always at least one batch so oversized messages still get through, `OFFSET_OUT_OF_RANGE` |
| Topics | multiple partitions, auto-creation on Metadata (can be turned off), topics created at startup with `--topic` |
| Storage | one directory per partition, segment files that roll at a size limit, optional fsync per produce request |
| Recovery | on startup every segment is scanned; a torn write or a batch failing its CRC is cut off, along with everything after it, and offsets carry on from the last good batch |

Not implemented yet: consumer groups and committed offsets (consumers use `assign()` with no
`group.id`), the idempotent and transactional producer (`InitProducerId`), replication and
leader failover, retention, flexible protocol versions, TLS and SASL.

Because the idempotent producer is not there yet, producers that default to it need it turned
off: `enable.idempotence=false` for the Java client (3.0 and later), `enable_idempotence=False`
for kafka-python 3.x. kafkajs works with its defaults.

## Build and run

```bash
./build.sh                       # needs only a JDK 21; or: mvn package
java -jar target/jbroker.jar --port 9092 --data-dir ./data --topic events:3
```

`java -jar target/jbroker.jar --help` lists every option.

Try it with kafka-python:

```python
from kafka import KafkaProducer, KafkaConsumer, TopicPartition

# The idempotent producer is not implemented yet, so turn it off explicitly.
p = KafkaProducer(bootstrap_servers="localhost:9092", enable_idempotence=False)
for i in range(5):
    p.send("events", key=b"user-1", value=f"hello {i}".encode())
p.flush()

c = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None, consumer_timeout_ms=2000)
tps = [TopicPartition("events", n) for n in range(3)]
c.assign(tps)
c.seek_to_beginning(*tps)
for m in c:
    print(m.partition, m.offset, m.key, m.value)
```

## Tests

The tests start the real broker jar as a separate process and drive it with real Kafka clients:
kafka-python for most tests, kafkajs (Node.js) for a cross-client test, and hand-built byte-level
requests for cases normal clients never send.

```bash
pip install -r tests/requirements.txt
(cd tests/node && npm install)   # optional: enables the kafkajs test
./run_tests.sh
```

23 tests, about 20 seconds. They cover:

- 10,000 messages produced and consumed back in order with exact offsets
- keys, headers, timestamps and tombstones; acks 0 / 1 / all; gzip batches; a 3 MB message read
  with a 64 KB fetch size
- 4 partitions with per-key ordering
- long-poll fetch waking within moments of an append
- out-of-range offsets resetting to earliest; ListOffsets earliest/latest
- clean restart and `kill -9`: no acknowledged message lost, offsets continue
- a torn half-batch at the end of a segment and a bit flip inside a record, both cut off at startup
- segment rolling, read back across a restart
- CRC-damaged batches rejected with `CORRUPT_MESSAGE` and nothing written
- protocol edge cases: version negotiation, unknown API keys, no response for acks=0
- kafkajs producing (plain and gzip) and kafka-python consuming the same data

`python3 tests/bench.py [messages] [bytes]` gives a rough throughput figure; with kafka-python
on both ends the Python client is the bottleneck.

## How it is put together

```
src/main/java/dev/jbroker/
  Main.java                  command-line options, startup, shutdown hook
  server/Broker.java         accept loop; one virtual thread per connection, requests answered in order
  server/RequestHandler.java decoding and encoding of each API, per version
  server/AppendSignal.java   wakes parked Fetch requests when data is appended
  protocol/                  wire primitives (Reader, Writer), API version table, error codes
  log/LogManager.java        topics and partitions under the data directory
  log/PartitionLog.java      offset assignment, segment rolling, reads, timestamp lookup
  log/Segment.java           one segment file plus its in-memory batch index; recovery scan
  log/RecordBatch.java       v2 batch header layout and CRC-32C validation
```

### On-disk format

`<data-dir>/<topic>-<partition>/<base offset, 20 digits>.log`, the same naming Kafka uses.
A segment holds record batches back to back exactly as they arrived on the wire, with only
the batch's base offset rewritten. The base offset sits outside the CRC, so stored batches
remain valid and are served to consumers unchanged.

The batch index is not stored on disk; it is rebuilt by scanning segments at startup, and
that scan is also the recovery check.

## License

MIT, see [LICENSE](LICENSE).
