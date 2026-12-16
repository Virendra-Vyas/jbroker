"""Requests built byte by byte, for cases normal clients do not produce."""
import struct
import unittest

from harness import BrokerTestCase, RawConnection, record_batch


class RawProtocolTest(BrokerTestCase):
    # Produce does not create topics (only Metadata does, as in Kafka), so create them up front.
    broker_args = ("--topic", "raw", "--topic", "crcraw", "--topic", "parts", "--topic", "silent")

    def test_hand_built_batch_is_accepted_and_offsets_assigned(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        self.assertEqual(conn.produce_v3("raw", 0, record_batch([b"a", b"b", b"c"])), (0, 0))
        self.assertEqual(conn.produce_v3("raw", 0, record_batch([b"d"])), (0, 3))
        records = self.consume("raw", expected=4)
        self.assertEqual([r.value for r in records], [b"a", b"b", b"c", b"d"])

    def test_bad_crc_is_rejected_and_nothing_written(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        conn.produce_v3("crcraw", 0, record_batch([b"ok"]))
        bad = bytearray(record_batch([b"tampered"]))
        bad[-3] ^= 0x01
        error, _ = conn.produce_v3("crcraw", 0, bytes(bad))
        self.assertEqual(error, 2)  # CORRUPT_MESSAGE
        # A request mixing a good and a bad batch is rejected as a whole.
        error, _ = conn.produce_v3("crcraw", 0, record_batch([b"good"]) + bytes(bad))
        self.assertEqual(error, 2)
        self.assertEqual(conn.produce_v3("crcraw", 0, record_batch([b"next"])), (0, 1))

    def test_unknown_partition(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        conn.produce_v3("parts", 0, record_batch([b"x"]))
        error, _ = conn.produce_v3("parts", 7, record_batch([b"x"]))
        self.assertEqual(error, 3)  # UNKNOWN_TOPIC_OR_PARTITION

    def test_too_new_api_versions_gets_v0_answer_with_ranges(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        # ApiVersions v3 uses the flexible header (empty tagged fields) and a compact body.
        body = b"\x05pyraw" + b"\x041.0" + b"\x00"
        corr = conn.send(18, 3, body, header_extra=b"\x00")
        got_corr, resp = conn.receive()
        self.assertEqual(got_corr, corr)
        error, count = struct.unpack(">hi", resp[:6])
        self.assertEqual(error, 35)  # UNSUPPORTED_VERSION
        ranges = {struct.unpack(">h", resp[6 + i * 6:8 + i * 6])[0]: struct.unpack(">hh", resp[8 + i * 6:12 + i * 6])
                  for i in range(count)}
        self.assertEqual(ranges[18], (0, 2))
        self.assertEqual(ranges[0], (3, 8))

    def test_unknown_api_key_closes_connection(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        conn.send(999, 0, b"")
        with self.assertRaises(ConnectionError):
            conn.receive()

    def test_acks_zero_sends_no_response(self):
        conn = RawConnection(self.broker.port)
        self._clients.append(conn)
        conn.produce_v3("silent", 0, record_batch([b"first"]))
        body = (struct.pack(">h", -1) + struct.pack(">hi", 0, 5000) + struct.pack(">i", 1)
                + struct.pack(">h", 6) + b"silent" + struct.pack(">ii", 1, 0))
        batch = record_batch([b"fire-and-forget"])
        conn.send(0, 3, body + struct.pack(">i", len(batch)) + batch)
        # The next response on the connection must belong to the next request.
        self.assertEqual(conn.produce_v3("silent", 0, record_batch([b"third"])), (0, 2))


if __name__ == "__main__":
    unittest.main()
