package dev.jbroker.log;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Owns every partition log under the data directory. Partition {@code p} of topic {@code t}
 * lives in {@code <dataDir>/<t>-<p>/}, the same layout Kafka uses.
 */
public final class LogManager implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(LogManager.class.getName());
    private static final Pattern DIR_NAME = Pattern.compile("(.+)-(\\d+)");
    private static final Pattern VALID_TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

    private final Path dataDir;
    private final long segmentBytes;
    private final boolean fsync;
    private final Map<String, PartitionLog[]> topics = new ConcurrentHashMap<>();

    public LogManager(Path dataDir, long segmentBytes, boolean fsync) throws IOException {
        this.dataDir = dataDir;
        this.segmentBytes = segmentBytes;
        this.fsync = fsync;
        Files.createDirectories(dataDir);
        loadExisting();
    }

    private void loadExisting() throws IOException {
        Map<String, TreeMap<Integer, Path>> found = new TreeMap<>();
        try (Stream<Path> s = Files.list(dataDir)) {
            for (Path p : s.filter(Files::isDirectory).toList()) {
                Matcher m = DIR_NAME.matcher(p.getFileName().toString());
                if (m.matches() && isValidTopicName(m.group(1))) {
                    found.computeIfAbsent(m.group(1), k -> new TreeMap<>()).put(Integer.parseInt(m.group(2)), p);
                }
            }
        }
        for (Map.Entry<String, TreeMap<Integer, Path>> e : found.entrySet()) {
            TreeMap<Integer, Path> parts = e.getValue();
            int n = parts.lastKey() + 1;
            if (parts.size() != n) {
                LOG.warning("topic " + e.getKey() + " is missing partition directories; creating empty ones");
            }
            PartitionLog[] logs = new PartitionLog[n];
            for (int i = 0; i < n; i++) {
                logs[i] = new PartitionLog(e.getKey(), i, dataDir.resolve(e.getKey() + "-" + i), segmentBytes, fsync);
            }
            topics.put(e.getKey(), logs);
            LOG.info("loaded topic " + e.getKey() + " with " + n + " partition(s)");
        }
    }

    public static boolean isValidTopicName(String name) {
        return name != null && VALID_TOPIC.matcher(name).matches() && !name.equals(".") && !name.equals("..");
    }

    /** Returns the topic's partitions, or null if it does not exist. */
    public PartitionLog[] topic(String name) { return topics.get(name); }

    public PartitionLog partition(String topic, int partition) {
        PartitionLog[] logs = topics.get(topic);
        if (logs == null || partition < 0 || partition >= logs.length) return null;
        return logs[partition];
    }

    /** Creates the topic if it does not exist yet. Returns its partitions either way. */
    public synchronized PartitionLog[] createTopic(String name, int partitions) throws IOException {
        PartitionLog[] existing = topics.get(name);
        if (existing != null) return existing;
        if (!isValidTopicName(name)) throw new IllegalArgumentException("invalid topic name: " + name);
        if (partitions < 1) throw new IllegalArgumentException("partitions must be at least 1");
        PartitionLog[] logs = new PartitionLog[partitions];
        for (int i = 0; i < partitions; i++) {
            logs[i] = new PartitionLog(name, i, dataDir.resolve(name + "-" + i), segmentBytes, fsync);
        }
        topics.put(name, logs);
        LOG.info("created topic " + name + " with " + partitions + " partition(s)");
        return logs;
    }

    public List<String> topicNames() { return new ArrayList<>(new TreeMap<>(topics).keySet()); }

    @Override
    public synchronized void close() throws IOException {
        for (PartitionLog[] logs : topics.values()) {
            for (PartitionLog l : logs) l.close();
        }
    }
}
