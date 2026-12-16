package dev.jbroker.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** A growable big-endian buffer for building Kafka protocol responses. */
public final class Writer {
    private byte[] buf;
    private int pos;

    public Writer() { this(256); }
    public Writer(int initialCapacity) { buf = new byte[Math.max(16, initialCapacity)]; }

    private void ensure(int extra) {
        if (pos + extra > buf.length) {
            buf = Arrays.copyOf(buf, Math.max(buf.length * 2, pos + extra));
        }
    }

    public Writer int8(int v) { ensure(1); buf[pos++] = (byte) v; return this; }
    public Writer bool(boolean v) { return int8(v ? 1 : 0); }

    public Writer int16(int v) {
        ensure(2);
        buf[pos++] = (byte) (v >>> 8);
        buf[pos++] = (byte) v;
        return this;
    }

    public Writer int32(int v) {
        ensure(4);
        buf[pos++] = (byte) (v >>> 24);
        buf[pos++] = (byte) (v >>> 16);
        buf[pos++] = (byte) (v >>> 8);
        buf[pos++] = (byte) v;
        return this;
    }

    public Writer int64(long v) {
        int32((int) (v >>> 32));
        return int32((int) v);
    }

    public Writer string(String s) {
        if (s == null) return int16(-1);
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        int16(b.length);
        return raw(b, 0, b.length);
    }

    /** NULLABLE_BYTES / RECORDS. */
    public Writer bytes(byte[] b) {
        if (b == null) return int32(-1);
        int32(b.length);
        return raw(b, 0, b.length);
    }

    public Writer raw(byte[] b, int off, int len) {
        ensure(len);
        System.arraycopy(b, off, buf, pos, len);
        pos += len;
        return this;
    }

    public Writer int32Array(int... values) {
        int32(values.length);
        for (int v : values) int32(v);
        return this;
    }

    public int size() { return pos; }

    public byte[] toByteArray() { return Arrays.copyOf(buf, pos); }
}
