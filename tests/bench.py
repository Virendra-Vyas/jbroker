"""Rough throughput check: python3 tests/bench.py [messages] [message_bytes]

Starts a broker on a temporary directory, produces with kafka-python, then consumes everything
back. Python is usually the bottleneck here, so treat the numbers as a floor for the broker.
"""
import os
import shutil
import sys
import tempfile
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from harness import BrokerProcess

n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
size = int(sys.argv[2]) if len(sys.argv) > 2 else 100

tmp = tempfile.mkdtemp(prefix="jbroker-bench-")
broker = BrokerProcess(os.path.join(tmp, "data"), "--topic", "bench:1").start()
try:
    payload = os.urandom(size)
    p = KafkaProducer(bootstrap_servers=broker.bootstrap, acks=1, linger_ms=20,
                      batch_size=256 * 1024, enable_idempotence=False)
    t0 = time.time()
    for _ in range(n):
        p.send("bench", payload)
    p.flush()
    produce_s = time.time() - t0
    p.close()

    c = KafkaConsumer(bootstrap_servers=broker.bootstrap, group_id=None, enable_auto_commit=False,
                      max_partition_fetch_bytes=4 * 1024 * 1024, fetch_max_bytes=16 * 1024 * 1024)
    tp = TopicPartition("bench", 0)
    c.assign([tp])
    c.seek_to_beginning(tp)
    t0 = time.time()
    got = 0
    while got < n and time.time() - t0 < 300:
        for batch in c.poll(timeout_ms=1000, max_records=100_000).values():
            got += len(batch)
    consume_s = time.time() - t0
    c.close()

    mb = n * size / 1e6
    print(f"{n:,} messages of {size} bytes ({mb:.1f} MB)")
    print(f"produce: {n / produce_s:,.0f} msg/s  ({mb / produce_s:.1f} MB/s)")
    print(f"consume: {got / consume_s:,.0f} msg/s  ({mb / consume_s:.1f} MB/s), received {got:,}")
finally:
    broker.kill()
    shutil.rmtree(tmp, ignore_errors=True)
