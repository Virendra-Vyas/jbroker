package dev.jbroker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

/**
 * One segment file of a partition log: record batches stored back to back, exactly as they
 * travel on the wire. The file is named after the first offset it holds.
 *
 * The batch index (offset ranges and file positions) is kept in memory and rebuilt by scanning
 * the file when the broker starts. The scan is also crash recovery: everything after the first
 * torn or corrupt batch is cut off.
 */
final class Segment implements AutoCloseable {
    final long baseOffset;
    final Path path;
    private final FileChannel channel;
    private long size;

    // Index: one entry per batch.
    private int count;
    private long[] firstOffsets = new long[64];
    private long[] lastOffsets = new long[64];
    private long[] positions = new long[64];
    private int[] sizes = new int[64];
    private long[] maxTimestamps = new long[64];

    static String fileName(long baseOffset) {
        return String.format("%020d.log", baseOffset);
    }

    static Segment create(Path dir, long baseOffset) throws IOException {
        Path p = dir.resolve(fileName(baseOffset));
        FileChannel ch = FileChannel.open(p, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        return new Segment(baseOffset, p, ch, 0);
    }

    /** Result of opening an existing segment. */
    record Recovered(Segment segment, long truncatedBytes, String reason) {}

    /**
     * Opens an existing segment and rebuilds its index. Batches must be valid and their offsets
     * must continue from {@code baseOffset} without gaps; the file is truncated at the first
     * batch that is not.
     */
    static Recovered open(Path p, long baseOffset) throws IOException {
        FileChannel ch = FileChannel.open(p, StandardOpenOption.READ, StandardOpenOption.WRITE);
        long fileSize = ch.size();
        Segment seg = new Segment(baseOffset, p, ch, 0);
        long pos = 0;
        long expected = baseOffset;
        String reason = null;
        ByteBuffer header = ByteBuffer.allocate(RecordBatch.LOG_OVERHEAD);
        while (pos < fileSize) {
            header.clear();
            if (readFully(ch, header, pos) < RecordBatch.LOG_OVERHEAD) {
                reason = "torn batch header at position " + pos;
                break;
            }
            int batchLength = header.getInt(RecordBatch.BATCH_LENGTH_OFFSET);
            long total = (long) RecordBatch.LOG_OVERHEAD + batchLength;
            if (batchLength < RecordBatch.HEADER_SIZE - RecordBatch.LOG_OVERHEAD
                    || total > fileSize - pos || total > Integer.MAX_VALUE) {
                reason = "torn or invalid batch at position " + pos;
                break;
            }
            ByteBuffer batch = ByteBuffer.allocate((int) total);
            readFully(ch, batch, pos);
            RecordBatch.Check check = RecordBatch.check(batch, 0, batch.capacity());
            if (!check.valid()) {
                reason = check.error() + " at position " + pos;
                break;
            }
            long first = RecordBatch.baseOffset(batch, 0);
            if (first != expected) {
                reason = "offset " + first + " where " + expected + " was expected, at position " + pos;
                break;
            }
            long last = first + RecordBatch.lastOffsetDelta(batch, 0);
            seg.addIndexEntry(first, last, pos, (int) total, RecordBatch.maxTimestamp(batch, 0));
            expected = last + 1;
            pos += total;
        }
        long truncated = fileSize - pos;
        if (truncated > 0) {
            ch.truncate(pos);
            ch.force(true);
        }
        seg.size = pos;
        return new Recovered(seg, truncated, reason);
    }

    private Segment(long baseOffset, Path path, FileChannel channel, long size) {
        this.baseOffset = baseOffset;
        this.path = path;
        this.channel = channel;
        this.size = size;
    }

    private static int readFully(FileChannel ch, ByteBuffer dst, long position) throws IOException {
        int total = 0;
        while (dst.hasRemaining()) {
            int n = ch.read(dst, position + total);
            if (n < 0) break;
            total += n;
        }
        return total;
    }

    private void addIndexEntry(long first, long last, long position, int size, long maxTs) {
        if (count == firstOffsets.length) {
            int n = count * 2;
            firstOffsets = Arrays.copyOf(firstOffsets, n);
            lastOffsets = Arrays.copyOf(lastOffsets, n);
            positions = Arrays.copyOf(positions, n);
            sizes = Arrays.copyOf(sizes, n);
            maxTimestamps = Arrays.copyOf(maxTimestamps, n);
        }
        firstOffsets[count] = first;
        lastOffsets[count] = last;
        positions[count] = position;
        sizes[count] = size;
        maxTimestamps[count] = maxTs;
        count++;
    }

    long size() { return size; }
    boolean isEmpty() { return count == 0; }

    /** Offset that the next appended batch must start at. */
    long nextOffset() { return count == 0 ? baseOffset : lastOffsets[count - 1] + 1; }

    /**
     * Appends already-validated batches whose base offsets have been assigned.
     * {@code entries} holds, per batch: first offset, last offset, size and max timestamp.
     */
    void append(ByteBuffer batches, long[][] entries) throws IOException {
        long start = size;
        ByteBuffer src = batches.duplicate();
        while (src.hasRemaining()) {
            size += channel.write(src, size);
        }
        long pos = start;
        for (long[] e : entries) {
            addIndexEntry(e[0], e[1], pos, (int) e[2], e[3]);
            pos += e[2];
        }
    }

    void flush() throws IOException { channel.force(false); }

    /** Index of the batch that contains {@code offset}, or -1 if no batch does. */
    private int findBatch(long offset) {
        int lo = 0, hi = count - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (lastOffsets[mid] < offset) lo = mid + 1;
            else if (firstOffsets[mid] > offset) hi = mid - 1;
            else return mid;
        }
        return lo < count ? lo : -1;
    }

    /**
     * Reads whole batches starting with the one that contains {@code offset}. Stops before
     * {@code maxBytes} would be exceeded, but always returns at least one batch so a consumer
     * can make progress past a batch that is larger than its fetch size.
     */
    byte[] read(long offset, int maxBytes) throws IOException {
        int i = findBatch(offset);
        if (i < 0) return new byte[0];
        long start = positions[i];
        long bytes = sizes[i];
        int j = i + 1;
        while (j < count && bytes + sizes[j] <= maxBytes) {
            bytes += sizes[j];
            j++;
        }
        ByteBuffer out = ByteBuffer.allocate((int) bytes);
        readFully(channel, out, start);
        return out.array();
    }

    /** First offset whose batch has a max timestamp at or after {@code timestamp}, or -1. */
    long offsetForTimestamp(long timestamp) {
        for (int i = 0; i < count; i++) {
            if (maxTimestamps[i] >= timestamp) return firstOffsets[i];
        }
        return -1;
    }

    long timestampOfLastBatch() { return count == 0 ? -1 : maxTimestamps[count - 1]; }

    @Override
    public void close() throws IOException { channel.close(); }
}
