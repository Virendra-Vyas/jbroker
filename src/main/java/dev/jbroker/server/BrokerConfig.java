package dev.jbroker.server;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Broker settings, filled from the command line by {@link dev.jbroker.Main}. */
public final class BrokerConfig {
    public int nodeId = 0;
    public String bindHost = "0.0.0.0";
    public int port = 9092;
    /** Host name clients are told to connect to in Metadata responses. */
    public String advertisedHost = "localhost";
    public Path dataDir = Path.of("data");
    /** Partitions given to topics that are created automatically. */
    public int defaultPartitions = 1;
    public boolean autoCreateTopics = true;
    public long segmentBytes = 128L * 1024 * 1024;
    /** fsync after every produce request. Off by default, like Kafka. */
    public boolean fsync = false;
    /** Requests larger than this close the connection. */
    public int maxRequestBytes = 100 * 1024 * 1024;
    /** Upper bound on how long a Fetch may wait for data, whatever the client asks for. */
    public int maxFetchWaitMs = 30_000;
    public boolean verbose = false;
    /** Topics to create at startup: name to partition count. */
    public final Map<String, Integer> topics = new LinkedHashMap<>();
    public String clusterId = "jbroker-cluster";
}
