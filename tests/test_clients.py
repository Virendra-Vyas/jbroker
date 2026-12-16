"""End-to-end behaviour seen through real Kafka clients (kafka-python, and kafkajs if installed)."""
import os
import shutil
import subprocess
import threading
import time
import unittest

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaTimeoutError

from harness import ROOT, BrokerTestCase


class ProduceConsumeTest(BrokerTestCase):

    def test_10k_messages_round_trip_in_order(self):
        values = [f"message-{i:05d}".encode() for i in range(10_000)]
        acks = self.produce("orders", values)
        self.assertEqual([o for _, o in acks], list(range(10_000)))

        records = self.consume("orders", expected=10_000)
        self.assertEqual(len(records), 10_000)
        self.assertEqual([r.offset for r in records], list(range(10_000)))
        self.assertEqual([r.value for r in records], values)

    def test_keys_headers_and_timestamps_survive(self):
        p = self.producer()
        p.send("meta", key=b"k1", value=b"v1", headers=[("trace", b"abc")], timestamp_ms=1_700_000_000_000)
        p.send("meta", key=b"gone", value=None)  # a tombstone
        p.flush(10)
        r = self.consume("meta", expected=2)
        self.assertEqual((r[0].key, r[0].value, r[0].headers, r[0].timestamp),
                         (b"k1", b"v1", [("trace", b"abc")], 1_700_000_000_000))
        self.assertEqual((r[1].key, r[1].value), (b"gone", None))

    def test_acks_all_and_acks_zero(self):
        # acks=all without idempotence: the idempotent producer (InitProducerId) is a later milestone.
        self.produce("acks", [b"a%d" % i for i in range(50)], acks="all", enable_idempotence=False)
        p = self.producer(acks=0)
        for i in range(50):
            p.send("acks", b"z%d" % i)
        p.flush(10)
        records = self.consume("acks", expected=100)
        self.assertEqual(len(records), 100)

    def test_gzip_compressed_batches(self):
        values = [(b"compressible " * 20) + str(i).encode() for i in range(2_000)]
        self.produce("zipped", values, compression_type="gzip")
        records = self.consume("zipped", expected=2_000)
        self.assertEqual([r.value for r in records], values)

    def test_multiple_partitions_keep_key_order(self):
        self.broker.stop()
        self.broker.extra = ["--topic", "multi:4"]
        self.broker.start()
        keys = [f"user-{i % 10}".encode() for i in range(4_000)]
        values = [f"{k.decode()}:{i}".encode() for i, k in enumerate(keys)]
        acks = self.produce("multi", values, keys=keys)
        self.assertEqual({p for p, _ in acks}, {0, 1, 2, 3})

        records = self.consume("multi", expected=4_000, partitions=[0, 1, 2, 3])
        self.assertEqual(len(records), 4_000)
        by_key = {}
        for r in sorted(records, key=lambda r: (r.partition, r.offset)):
            by_key.setdefault(r.key, []).append(int(r.value.split(b":")[1]))
        for k, seq in by_key.items():
            self.assertEqual(seq, sorted(seq), f"messages for {k} out of order")
            self.assertEqual(len({r.partition for r in records if r.key == k}), 1)

    def test_long_poll_returns_as_soon_as_data_arrives(self):
        self.produce("poll", [b"first"])
        c = KafkaConsumer(bootstrap_servers=self.broker.bootstrap, group_id=None,
                          fetch_max_wait_ms=10_000, enable_auto_commit=False)
        self._clients.append(c)
        tp = TopicPartition("poll", 0)
        c.assign([tp])
        c.seek(tp, 1)
        got = {}

        def poller():
            deadline = time.time() + 15
            while time.time() < deadline and "t" not in got:
                for batch in c.poll(timeout_ms=15_000).values():
                    if batch:
                        got["t"] = time.time()
                        got["v"] = batch[0].value

        t = threading.Thread(target=poller)
        t.start()
        time.sleep(1.0)  # the consumer's fetch is now parked in the broker
        sent = time.time()
        self.produce("poll", [b"second"])
        t.join(20)
        self.assertEqual(got.get("v"), b"second")
        self.assertLess(got["t"] - sent, 2.0, "fetch waited for its timeout instead of waking on append")

    def test_out_of_range_offset_resets_to_earliest(self):
        self.produce("range", [b"x%d" % i for i in range(10)])
        c = KafkaConsumer(bootstrap_servers=self.broker.bootstrap, group_id=None,
                          auto_offset_reset="earliest", enable_auto_commit=False, fetch_max_wait_ms=100)
        self._clients.append(c)
        tp = TopicPartition("range", 0)
        c.assign([tp])
        c.seek(tp, 1_000_000)
        records = []
        deadline = time.time() + 15
        while len(records) < 10 and time.time() < deadline:
            for batch in c.poll(timeout_ms=500).values():
                records.extend(batch)
        self.assertEqual([r.offset for r in records], list(range(10)))

    def test_list_offsets_earliest_latest(self):
        self.produce("offsets", [b"m"] * 25)
        c = KafkaConsumer(bootstrap_servers=self.broker.bootstrap, group_id=None)
        self._clients.append(c)
        tp = TopicPartition("offsets", 0)
        self.assertEqual(c.beginning_offsets([tp])[tp], 0)
        self.assertEqual(c.end_offsets([tp])[tp], 25)

    def test_large_message_bigger_than_fetch_size(self):
        big = os.urandom(3 * 1024 * 1024)
        self.produce("big", [b"small", big, b"after"], max_request_size=8 * 1024 * 1024)
        records = self.consume("big", expected=3, max_partition_fetch_bytes=64 * 1024)
        self.assertEqual([r.value for r in records], [b"small", big, b"after"])


class NoAutoCreateTest(BrokerTestCase):
    broker_args = ("--no-auto-create", "--topic", "exists:1")

    def test_unknown_topic_is_not_created(self):
        p = self.producer(max_block_ms=2_000)
        with self.assertRaises(KafkaTimeoutError):
            p.send("does-not-exist", b"x").get(5)
        self.assertFalse(os.path.exists(os.path.join(self.data_dir, "does-not-exist-0")))
        self.produce("exists", [b"ok"])


@unittest.skipUnless(shutil.which("node") and os.path.isdir(os.path.join(ROOT, "tests", "node", "node_modules", "kafkajs")),
                     "kafkajs not installed (cd tests/node && npm install)")
class CrossClientTest(BrokerTestCase):
    """A Node.js client writes, a Python client reads: two independent protocol implementations."""

    def test_kafkajs_produces_kafka_python_consumes(self):
        script = os.path.join(ROOT, "tests", "node", "produce.js")
        out = subprocess.run(["node", script, self.broker.bootstrap, "cross", "1000"],
                             capture_output=True, text=True, timeout=60)
        self.assertEqual(out.returncode, 0, out.stderr)
        records = self.consume("cross", expected=1_000)
        self.assertEqual(len(records), 1_000)
        self.assertEqual(sorted(int(r.value.split(b"-")[1]) for r in records), list(range(1_000)))
        self.assertEqual({r.key for r in records}, {b"k%d" % i for i in range(5)})


if __name__ == "__main__":
    unittest.main()
