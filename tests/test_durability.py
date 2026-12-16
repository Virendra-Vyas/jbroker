"""What survives restarts, crashes and damaged files."""
import os
import unittest

from harness import BrokerTestCase


class DurabilityTest(BrokerTestCase):

    def test_clean_restart_keeps_data_and_continues_offsets(self):
        self.produce("durable", [b"before-%d" % i for i in range(1_000)])
        self.broker.restart()
        acks = self.produce("durable", [b"after-%d" % i for i in range(10)])
        self.assertEqual(acks[0][1], 1_000)
        records = self.consume("durable", expected=1_010)
        self.assertEqual([r.offset for r in records], list(range(1_010)))
        self.assertEqual(records[999].value, b"before-999")
        self.assertEqual(records[1_000].value, b"after-0")

    def test_kill_9_loses_no_acknowledged_message(self):
        # SIGKILL skips the shutdown hook. Acknowledged writes are already in the OS page cache,
        # so a process crash must not lose them (a power cut is what --fsync is for).
        values = [b"acked-%d" % i for i in range(5_000)]
        self.produce("crash", values)
        self.broker.kill()
        self.broker.start()
        records = self.consume("crash", expected=5_000)
        self.assertEqual([r.value for r in records], values)

    def test_torn_write_at_end_of_segment_is_cut_off(self):
        self.produce("torn", [b"good-%d" % i for i in range(100)])
        self.broker.stop()
        seg = self.segment_files("torn")[-1]
        good_size = os.path.getsize(seg)
        with open(seg, "rb") as f:
            first_batch_start = f.read(40)
        with open(seg, "ab") as f:  # half a batch, as if the process died mid-write
            f.write(first_batch_start)
        self.broker.start()
        self.assertIn("recovered", self.broker.log())
        self.assertEqual(os.path.getsize(seg), good_size)
        acks = self.produce("torn", [b"new"])
        self.assertEqual(acks[0][1], 100)
        records = self.consume("torn", expected=101)
        self.assertEqual(len(records), 101)

    def test_corrupt_batch_is_detected_by_crc_and_log_truncated_there(self):
        p = self.producer(linger_ms=0, batch_size=1)  # one record per batch
        for i in range(10):
            p.send("crc", b"record-%d" % i).get(10)
        p.close()
        self.broker.stop()
        seg = self.segment_files("crc")[0]
        data = bytearray(open(seg, "rb").read())
        idx = data.find(b"record-6")
        self.assertGreater(idx, 0)
        data[idx] ^= 0xFF  # flip bits inside record 6's payload
        open(seg, "wb").write(bytes(data))
        self.broker.start()
        self.assertIn("CRC mismatch", self.broker.log())
        records = self.consume("crc", expected=6, timeout=5)
        self.assertEqual([r.value for r in records], [b"record-%d" % i for i in range(6)])
        self.assertEqual(self.produce("crc", [b"next"])[0][1], 6)

    def test_segments_roll_and_are_read_across_restart(self):
        self.broker.stop()
        self.broker.extra = ["--segment-bytes", "65536"]
        self.broker.start()
        values = [os.urandom(900) for _ in range(1_000)]
        self.produce("rolling", values)
        self.assertGreater(len(self.segment_files("rolling")), 5)
        self.broker.restart()
        records = self.consume("rolling", expected=1_000)
        self.assertEqual([r.value for r in records], values)

    def test_fsync_mode(self):
        self.broker.stop()
        self.broker.extra = ["--fsync"]
        self.broker.start()
        self.produce("synced", [b"s%d" % i for i in range(500)])
        self.broker.kill()
        self.broker.start()
        self.assertEqual(len(self.consume("synced", expected=500)), 500)


if __name__ == "__main__":
    unittest.main()
