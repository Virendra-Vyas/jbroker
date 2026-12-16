package dev.jbroker.log;

import dev.jbroker.protocol.Errors;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * The append-only log of one topic partition: a directory of segment files.
 *
 * Offsets are assigned here, under the partition's lock, so they are dense and strictly
 * increasing. All public methods are synchronized; one partition is one critical section.
 */
public final class PartitionLog implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(PartitionLog.class.getName());

    public final String topic;
    public final int partition;
    private final Path dir;
    private final long segmentBytes;
    private final boolean fsync;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();

    public record AppendResult(short error, long baseOffset, String message) {}
    public record ReadResult(short error, byte[] records, long highWatermark, long logStartOffset) {}

    public PartitionLog(String topic, int partition, Path dir, long segmentBytes, boolean fsync) throws IOException {
        this.topic = topic;
        this.partition = partition;
        this.dir = dir;
        this.segmentBytes = segmentBytes;
        this.fsync = fsync;
        Files.createDirectories(dir);
        load();
    }

    private void load() throws IOException {
        List<Path> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.filter(p -> p.getFileName().toString().matches("\\d{20}\\.log")).sorted().toList();
        }
        boolean discardRest = false;
        Long expectedBase = null;
        for (Path p : files) {
            long base = Long.parseLong(p.getFileName().toString().substring(0, 20));
            if (!discardRest && expectedBase != null && base != expectedBase) {
                LOG.warning(where() + "segment " + p.getFileName() + " does not continue from offset "
                        + expectedBase + "; discarding it and every later segment");
                discardRest = true;
            }
            if (discardRest) {
                Files.delete(p);
                continue;
            }
            Segment.Recovered r = Segment.open(p, base);
            segments.put(base, r.segment());
            expectedBase = r.segment().nextOffset();
            if (r.truncatedBytes() > 0) {
                LOG.warning(where() + "recovered " + p.getFileName() + ": cut " + r.truncatedBytes()
                        + " bytes (" + r.reason() + ")");
                discardRest = true; // anything after a damaged segment cannot be trusted
            }
        }
        if (segments.isEmpty()) {
            segments.put(0L, Segment.create(dir, 0L));
        }
    }

    private String where() { return "[" + topic + "-" + partition + "] "; }

    private Segment active() { return segments.lastEntry().getValue(); }

    public synchronized long logStartOffset() { return segments.firstKey(); }

    /** The offset the next record will get. With one replica this is also the high watermark. */
    public synchronized long nextOffset() { return active().nextOffset(); }

    /**
     * Validates the batches in {@code records}, assigns them consecutive offsets and appends them.
     * Either every batch in the request is written or none is.
     */
    public synchronized AppendResult append(byte[] records) {
        if (records == null || records.length == 0) {
            return new AppendResult(Errors.CORRUPT_MESSAGE, -1, "empty record set");
        }
        ByteBuffer buf = ByteBuffer.wrap(records);
        List<long[]> entries = new ArrayList<>();
        long next = nextOffset();
        long firstOffset = next;
        int pos = 0;
        while (pos < records.length) {
            RecordBatch.Check check = RecordBatch.check(buf, pos, records.length);
            if (!check.valid()) {
                short code = check.error().startsWith("unsupported message format")
                        ? Errors.UNSUPPORTED_FOR_MESSAGE_FORMAT : Errors.CORRUPT_MESSAGE;
                return new AppendResult(code, -1, check.error());
            }
            int lastDelta = RecordBatch.lastOffsetDelta(buf, pos);
            if (lastDelta < 0) return new AppendResult(Errors.CORRUPT_MESSAGE, -1, "negative lastOffsetDelta");
            RecordBatch.setBaseOffset(buf, pos, next);
            entries.add(new long[]{next, next + lastDelta, check.size(), RecordBatch.maxTimestamp(buf, pos)});
            next += lastDelta + 1L;
            pos += check.size();
        }
        try {
            Segment seg = active();
            if (!seg.isEmpty() && seg.size() + records.length > segmentBytes) {
                seg.flush();
                seg = Segment.create(dir, seg.nextOffset());
                segments.put(seg.baseOffset, seg);
            }
            seg.append(buf, entries.toArray(new long[0][]));
            if (fsync) seg.flush();
        } catch (IOException e) {
            LOG.severe(where() + "append failed: " + e);
            return new AppendResult(Errors.KAFKA_STORAGE_ERROR, -1, e.toString());
        }
        return new AppendResult(Errors.NONE, firstOffset, null);
    }

    /** Reads batches starting with the one that holds {@code offset}. */
    public synchronized ReadResult read(long offset, int maxBytes) {
        long start = logStartOffset();
        long end = nextOffset();
        if (offset < start || offset > end) {
            return new ReadResult(Errors.OFFSET_OUT_OF_RANGE, null, end, start);
        }
        if (offset == end) return new ReadResult(Errors.NONE, new byte[0], end, start);
        Map.Entry<Long, Segment> e = segments.floorEntry(offset);
        try {
            return new ReadResult(Errors.NONE, e.getValue().read(offset, maxBytes), end, start);
        } catch (IOException ex) {
            LOG.severe(where() + "read failed: " + ex);
            return new ReadResult(Errors.KAFKA_STORAGE_ERROR, null, end, start);
        }
    }

    /**
     * ListOffsets lookup. {@code -2} means earliest, {@code -1} latest; otherwise the first offset
     * whose batch has a timestamp at or after the given one (-1 if there is none).
     */
    public synchronized long[] offsetForTimestamp(long timestamp) {
        if (timestamp == -2L) return new long[]{-1L, logStartOffset()};
        if (timestamp == -1L) return new long[]{-1L, nextOffset()};
        for (Segment s : segments.values()) {
            long o = s.offsetForTimestamp(timestamp);
            if (o >= 0) return new long[]{timestamp, o};
        }
        return new long[]{-1L, -1L};
    }

    public synchronized int segmentCount() { return segments.size(); }

    public synchronized void flush() throws IOException { active().flush(); }

    @Override
    public synchronized void close() throws IOException {
        for (Segment s : segments.values()) {
            s.flush();
            s.close();
        }
    }
}
