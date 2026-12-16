"""Test harness: runs the broker as a real process and talks to it with real Kafka clients.

The broker jar must be built first (./build.sh or mvn package). run_tests.sh does both.
"""
import os
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JAR = os.path.join(ROOT, "target", "jbroker.jar")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class BrokerProcess:
    """One broker JVM. Keeps its output so tests can check what it logged."""

    def __init__(self, data_dir, *extra_args, port=None):
        self.data_dir = data_dir
        self.extra = list(extra_args)
        self.port = port or free_port()
        self.proc = None
        self.output = []

    @property
    def bootstrap(self):
        return f"localhost:{self.port}"

    def start(self, timeout=20):
        if not os.path.exists(JAR):
            raise RuntimeError(f"{JAR} not found: run ./build.sh first")
        cmd = ["java", "-jar", JAR, "--port", str(self.port), "--data-dir", self.data_dir] + self.extra
        self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        ready = threading.Event()

        def drain(proc=self.proc):
            for line in proc.stdout:
                self.output.append(line.rstrip("\n"))
                if "jbroker listening on" in line:
                    ready.set()

        threading.Thread(target=drain, daemon=True).start()
        if not ready.wait(timeout):
            self.kill()
            raise RuntimeError("broker did not start:\n" + self.log())
        return self

    def stop(self):
        """Clean shutdown (SIGTERM): the broker flushes and closes its files."""
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(20)

    def kill(self):
        """Crash (SIGKILL): no shutdown hook, no flush."""
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(20)

    def restart(self):
        self.stop()
        self.proc = None
        return self.start()

    def log(self):
        return "\n".join(self.output)


class BrokerTestCase(unittest.TestCase):
    """Starts a fresh broker with an empty data directory for every test."""

    broker_args = ()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="jbroker-test-")
        self.data_dir = os.path.join(self.tmp, "data")
        self.broker = BrokerProcess(self.data_dir, *self.broker_args).start()
        self._clients = []

    def tearDown(self):
        for c in self._clients:
            try:
                c.close()
            except Exception:
                pass
        self.broker.kill()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- clients ------------------------------------------------------------------------------

    def producer(self, **kw):
        kw.setdefault("acks", 1)
        kw.setdefault("linger_ms", 5)
        p = KafkaProducer(bootstrap_servers=self.broker.bootstrap, **kw)
        self._clients.append(p)
        return p

    def produce(self, topic, values, keys=None, **kw):
        """Sends values and waits for every acknowledgement. Returns (partition, offset) pairs."""
        p = self.producer(**kw)
        futures = [p.send(topic, value=v, key=(keys[i] if keys else None)) for i, v in enumerate(values)]
        p.flush(30)
        out = [(f.get(30).partition, f.get(30).offset) for f in futures]
        p.close(10)
        return out

    def consume(self, topic, expected, partitions=None, timeout=30, **kw):
        """Reads from the beginning of the given partitions until `expected` records arrive."""
        kw.setdefault("fetch_max_wait_ms", 100)
        c = KafkaConsumer(bootstrap_servers=self.broker.bootstrap, group_id=None,
                          enable_auto_commit=False, auto_offset_reset="earliest", **kw)
        self._clients.append(c)
        if partitions is None:
            deadline = time.time() + 10
            parts = None
            while not parts and time.time() < deadline:
                parts = c.partitions_for_topic(topic)
                if not parts:
                    time.sleep(0.1)
            partitions = sorted(parts or [0])
        tps = [TopicPartition(topic, p) for p in partitions]
        c.assign(tps)
        c.seek_to_beginning(*tps)
        records = []
        deadline = time.time() + timeout
        while len(records) < expected and time.time() < deadline:
            for batch in c.poll(timeout_ms=500).values():
                records.extend(batch)
        c.close()
        return records

    def segment_files(self, topic, partition=0):
        d = os.path.join(self.data_dir, f"{topic}-{partition}")
        return sorted(os.path.join(d, f) for f in os.listdir(d) if f.endswith(".log"))


# -- raw protocol helpers (for requests a normal client would never send) ---------------------

def _crc32c_table():
    table = []
    for n in range(256):
        c = n
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        table.append(c)
    return table


_CRC_TABLE = _crc32c_table()


def crc32c(data):
    crc = 0xFFFFFFFF
    for b in data:
        crc = _CRC_TABLE[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def _varint(n):
    n = (n << 1) ^ (n >> 63)  # zigzag
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def record_batch(values, timestamp=None):
    """Builds an uncompressed v2 record batch by hand, exactly as the protocol defines it."""
    ts = int(time.time() * 1000) if timestamp is None else timestamp
    records = b""
    for i, v in enumerate(values):
        body = b"\x00" + _varint(0) + _varint(i) + _varint(-1) + _varint(len(v)) + v + _varint(0)
        records += _varint(len(body)) + body
    after_crc = struct.pack(">hiqqqhii", 0, len(values) - 1, ts, ts, -1, -1, -1, len(values)) + records
    crc = crc32c(after_crc)
    tail = struct.pack(">ibI", -1, 2, crc) + after_crc  # leader epoch, magic, crc
    return struct.pack(">qi", 0, len(tail)) + tail


def _string(s):
    if s is None:
        return struct.pack(">h", -1)
    b = s.encode()
    return struct.pack(">h", len(b)) + b


class RawConnection:
    """A bare TCP connection that frames requests by hand."""

    def __init__(self, port):
        self.sock = socket.create_connection(("localhost", port), timeout=10)
        self.correlation = 0

    def send(self, api_key, version, body, header_extra=b""):
        self.correlation += 1
        header = struct.pack(">hhi", api_key, version, self.correlation) + _string("raw-test") + header_extra
        msg = header + body
        self.sock.sendall(struct.pack(">i", len(msg)) + msg)
        return self.correlation

    def receive(self):
        size = struct.unpack(">i", self._read(4))[0]
        data = self._read(size)
        return struct.unpack(">i", data[:4])[0], data[4:]

    def _read(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("connection closed by broker")
            buf += chunk
        return buf

    def produce_v3(self, topic, partition, records, acks=1):
        body = (_string(None) + struct.pack(">hi", acks, 5000) + struct.pack(">i", 1) + _string(topic)
                + struct.pack(">ii", 1, partition) + struct.pack(">i", len(records)) + records)
        self.send(0, 3, body)
        _, resp = self.receive()
        # responses[1]: name, partitions[1]: index, error_code, base_offset, log_append_time
        pos = 4
        name_len = struct.unpack(">h", resp[pos:pos + 2])[0]
        pos += 2 + name_len + 4
        index, error, base_offset = struct.unpack(">ihq", resp[pos:pos + 14])
        return error, base_offset

    def close(self):
        self.sock.close()
