package dev.jbroker.protocol;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Reads the primitive types of the Kafka wire protocol (big-endian, non-flexible encodings). */
public final class Reader {
    private final ByteBuffer buf;

    public Reader(byte[] bytes) {
        this.buf = ByteBuffer.wrap(bytes);
    }

    public byte int8() { return buf.get(); }
    public short int16() { return buf.getShort(); }
    public int int32() { return buf.getInt(); }
    public long int64() { return buf.getLong(); }
    public boolean bool() { return buf.get() != 0; }

    /** STRING / NULLABLE_STRING: int16 length, -1 means null. */
    public String string() {
        short len = buf.getShort();
        if (len < 0) return null;
        byte[] b = new byte[len];
        buf.get(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    /** BYTES / NULLABLE_BYTES / RECORDS: int32 length, -1 means null. */
    public byte[] bytes() {
        int len = buf.getInt();
        if (len < 0) return null;
        if (len > buf.remaining()) throw new BufferUnderflowException();
        byte[] b = new byte[len];
        buf.get(b);
        return b;
    }

    /** ARRAY length: int32, -1 means null. */
    public int arrayLength() {
        int n = buf.getInt();
        if (n > buf.remaining()) throw new ProtocolException("array length " + n + " exceeds request size");
        return n;
    }

    /** UNSIGNED_VARINT, used by tagged fields in flexible headers. */
    public int unsignedVarint() {
        int value = 0;
        int shift = 0;
        while (true) {
            int b = buf.get() & 0xff;
            value |= (b & 0x7f) << shift;
            if ((b & 0x80) == 0) return value;
            shift += 7;
            if (shift > 28) throw new ProtocolException("varint too long");
        }
    }

    /** Skips a tagged-field section (flexible request headers). */
    public void skipTaggedFields() {
        int count = unsignedVarint();
        for (int i = 0; i < count; i++) {
            unsignedVarint(); // tag
            int size = unsignedVarint();
            buf.position(buf.position() + size);
        }
    }

    public int remaining() { return buf.remaining(); }
}
