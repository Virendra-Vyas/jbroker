package dev.jbroker.log;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * Helpers for Kafka record batches (message format v2, "magic 2").
 *
 * Layout of the 61-byte batch header:
 * <pre>
 *  0  baseOffset            int64
 *  8  batchLength           int32   (bytes after this field)
 * 12  partitionLeaderEpoch  int32
 * 16  magic                 int8    (must be 2)
 * 17  crc                   uint32  (CRC-32C of everything from offset 21 to the end)
 * 21  attributes            int16
 * 23  lastOffsetDelta       int32
 * 27  baseTimestamp         int64
 * 35  maxTimestamp          int64
 * 43  producerId            int64
 * 51  producerEpoch         int16
 * 53  baseSequence          int32
 * 57  recordCount           int32
 * 61  records...
 * </pre>
 * The broker never decompresses or rewrites records. It only assigns offsets by rewriting the
 * baseOffset field, which lies outside the CRC.
 */
public final class RecordBatch {
    private RecordBatch() {}

    public static final int LOG_OVERHEAD = 12;      // baseOffset + batchLength
    public static final int HEADER_SIZE = 61;
    public static final byte MAGIC_V2 = 2;

    static final int BATCH_LENGTH_OFFSET = 8;
    static final int MAGIC_OFFSET = 16;
    static final int CRC_OFFSET = 17;
    static final int ATTRIBUTES_OFFSET = 21;
    static final int LAST_OFFSET_DELTA_OFFSET = 23;
    static final int MAX_TIMESTAMP_OFFSET = 35;

    /** Result of checking one batch: its total size in bytes, or a reason it is invalid. */
    public record Check(int size, String error) {
        static Check ok(int size) { return new Check(size, null); }
        static Check bad(String error) { return new Check(-1, error); }
        public boolean valid() { return error == null; }
    }

    /** Checks the batch starting at {@code pos} in {@code buf} (absolute indexing, buffer not moved). */
    public static Check check(ByteBuffer buf, int pos, int limit) {
        if (limit - pos < LOG_OVERHEAD) return Check.bad("truncated batch header");
        int batchLength = buf.getInt(pos + BATCH_LENGTH_OFFSET);
        if (batchLength < HEADER_SIZE - LOG_OVERHEAD) return Check.bad("batch length " + batchLength + " too small");
        long total = (long) LOG_OVERHEAD + batchLength;
        if (total > limit - pos) return Check.bad("truncated batch");
        byte magic = buf.get(pos + MAGIC_OFFSET);
        if (magic != MAGIC_V2) return Check.bad("unsupported message format magic " + magic);
        long stored = Integer.toUnsignedLong(buf.getInt(pos + CRC_OFFSET));
        CRC32C crc = new CRC32C();
        ByteBuffer slice = buf.duplicate();
        slice.limit(pos + (int) total).position(pos + ATTRIBUTES_OFFSET);
        crc.update(slice);
        if (crc.getValue() != stored) return Check.bad("CRC mismatch");
        return Check.ok((int) total);
    }

    public static long baseOffset(ByteBuffer buf, int pos) { return buf.getLong(pos); }

    public static int lastOffsetDelta(ByteBuffer buf, int pos) {
        return buf.getInt(pos + LAST_OFFSET_DELTA_OFFSET);
    }

    public static long maxTimestamp(ByteBuffer buf, int pos) {
        return buf.getLong(pos + MAX_TIMESTAMP_OFFSET);
    }

    public static void setBaseOffset(ByteBuffer buf, int pos, long offset) { buf.putLong(pos, offset); }
}
