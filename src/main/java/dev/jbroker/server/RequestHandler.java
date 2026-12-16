package dev.jbroker.server;

import dev.jbroker.log.LogManager;
import dev.jbroker.log.PartitionLog;
import dev.jbroker.protocol.ApiKeys;
import dev.jbroker.protocol.Errors;
import dev.jbroker.protocol.Reader;
import dev.jbroker.protocol.Writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Decodes requests and builds responses for each supported API. Field order and per-version
 * presence follow the Kafka protocol's message definitions.
 */
final class RequestHandler {
    private static final Logger LOG = Logger.getLogger(RequestHandler.class.getName());
    private static final int AUTHORIZED_OPERATIONS_OMITTED = Integer.MIN_VALUE;

    private final BrokerConfig config;
    private final LogManager logs;
    private final AppendSignal appendSignal;
    private final int advertisedPort;

    RequestHandler(BrokerConfig config, LogManager logs, AppendSignal appendSignal, int advertisedPort) {
        this.config = config;
        this.logs = logs;
        this.appendSignal = appendSignal;
        this.advertisedPort = advertisedPort;
    }

    /** Returns the response body, or null when the request expects no response (acks=0). */
    byte[] handle(ApiKeys api, short version, Reader in) throws InterruptedException {
        return switch (api) {
            case API_VERSIONS -> apiVersions(version, Errors.NONE);
            case METADATA -> metadata(version, in);
            case PRODUCE -> produce(version, in);
            case FETCH -> fetch(version, in);
            case LIST_OFFSETS -> listOffsets(version, in);
        };
    }

    // ---- ApiVersions (key 18) ---------------------------------------------------------------

    /**
     * Also used, at version 0, to answer an ApiVersions request whose version is too new: the
     * client reads the list and retries with a version both sides support.
     */
    byte[] apiVersions(short version, short error) {
        Writer w = new Writer();
        w.int16(error);
        ApiKeys[] keys = ApiKeys.values();
        w.int32(keys.length);
        for (ApiKeys k : keys) {
            w.int16(k.id).int16(k.minVersion).int16(k.maxVersion);
        }
        if (version >= 1) w.int32(0); // throttle_time_ms
        return w.toByteArray();
    }

    // ---- Metadata (key 3) -------------------------------------------------------------------

    private byte[] metadata(short v, Reader in) {
        int n = in.arrayLength();
        List<String> requested = null; // null = all topics
        if (n >= 0) {
            requested = new ArrayList<>(n);
            for (int i = 0; i < n; i++) requested.add(in.string());
        }
        boolean allowAutoCreate = v < 4 || in.bool();
        // v8+: include_cluster_authorized_operations, include_topic_authorized_operations (ignored)

        Writer w = new Writer();
        if (v >= 3) w.int32(0); // throttle_time_ms
        w.int32(1); // brokers
        w.int32(config.nodeId).string(config.advertisedHost).int32(advertisedPort);
        w.string(null); // rack
        if (v >= 2) w.string(config.clusterId);
        w.int32(config.nodeId); // controller_id

        List<String> names = requested != null ? requested : logs.topicNames();
        w.int32(names.size());
        for (String name : names) {
            PartitionLog[] parts = logs.topic(name);
            short error = Errors.NONE;
            if (parts == null) {
                if (!LogManager.isValidTopicName(name)) {
                    error = Errors.INVALID_TOPIC_EXCEPTION;
                } else if (allowAutoCreate && config.autoCreateTopics && requested != null) {
                    try {
                        parts = logs.createTopic(name, config.defaultPartitions);
                    } catch (IOException e) {
                        LOG.severe("could not create topic " + name + ": " + e);
                        error = Errors.KAFKA_STORAGE_ERROR;
                    }
                } else {
                    error = Errors.UNKNOWN_TOPIC_OR_PARTITION;
                }
            }
            w.int16(error).string(name).bool(false); // is_internal
            if (parts == null) {
                w.int32(0);
            } else {
                w.int32(parts.length);
                for (int p = 0; p < parts.length; p++) {
                    w.int16(Errors.NONE).int32(p).int32(config.nodeId);
                    if (v >= 7) w.int32(-1); // leader_epoch: unknown, so clients skip epoch validation
                    w.int32Array(config.nodeId); // replicas
                    w.int32Array(config.nodeId); // isr
                    if (v >= 5) w.int32Array(); // offline_replicas
                }
            }
            if (v >= 8) w.int32(AUTHORIZED_OPERATIONS_OMITTED);
        }
        if (v >= 8) w.int32(AUTHORIZED_OPERATIONS_OMITTED);
        return w.toByteArray();
    }

    // ---- Produce (key 0) --------------------------------------------------------------------

    private record PartitionAppend(int partition, PartitionLog.AppendResult result) {}

    private byte[] produce(short v, Reader in) {
        in.string(); // transactional_id: transactions are not supported yet
        short acks = in.int16();
        in.int32(); // timeout_ms: there are no followers to wait for
        Map<String, List<PartitionAppend>> results = new LinkedHashMap<>();
        boolean appended = false;
        int topicCount = in.arrayLength();
        for (int t = 0; t < topicCount; t++) {
            String topic = in.string();
            List<PartitionAppend> list = results.computeIfAbsent(topic, k -> new ArrayList<>());
            int partCount = in.arrayLength();
            for (int p = 0; p < partCount; p++) {
                int partition = in.int32();
                byte[] records = in.bytes();
                PartitionAppend r;
                if (acks != 0 && acks != 1 && acks != -1) {
                    r = new PartitionAppend(partition,
                            new PartitionLog.AppendResult(Errors.INVALID_REQUIRED_ACKS, -1, "acks must be -1, 0 or 1"));
                } else {
                    PartitionLog log = logs.partition(topic, partition);
                    if (log == null) {
                        r = new PartitionAppend(partition,
                                new PartitionLog.AppendResult(Errors.UNKNOWN_TOPIC_OR_PARTITION, -1, null));
                    } else {
                        r = new PartitionAppend(partition, log.append(records));
                        appended |= r.result().error() == Errors.NONE;
                    }
                }
                if (r.result().error() != Errors.NONE) {
                    LOG.warning("produce to " + topic + "-" + partition + " failed with error "
                            + r.result().error() + (r.result().message() != null ? ": " + r.result().message() : ""));
                }
                list.add(r);
            }
        }
        if (appended) appendSignal.bump();
        if (acks == 0) return null;

        Writer w = new Writer();
        w.int32(results.size());
        for (Map.Entry<String, List<PartitionAppend>> e : results.entrySet()) {
            w.string(e.getKey());
            w.int32(e.getValue().size());
            for (PartitionAppend pa : e.getValue()) {
                PartitionLog log = logs.partition(e.getKey(), pa.partition());
                w.int32(pa.partition()).int16(pa.result().error()).int64(pa.result().baseOffset());
                w.int64(-1L); // log_append_time_ms: -1 because topics use CreateTime
                if (v >= 5) w.int64(log != null ? log.logStartOffset() : -1L);
                if (v >= 8) {
                    w.int32(0); // record_errors
                    w.string(pa.result().message());
                }
            }
        }
        w.int32(0); // throttle_time_ms
        return w.toByteArray();
    }

    // ---- Fetch (key 1) ----------------------------------------------------------------------

    private record FetchPartition(int partition, long offset, int maxBytes) {}
    private record FetchTopic(String topic, List<FetchPartition> partitions) {}

    private byte[] fetch(short v, Reader in) throws InterruptedException {
        in.int32(); // replica_id: consumers send -1; there are no followers yet
        int maxWaitMs = in.int32();
        int minBytes = in.int32();
        int maxBytes = in.int32();
        in.int8(); // isolation_level: without transactions, read_committed equals read_uncommitted
        if (v >= 7) {
            in.int32(); // session_id
            in.int32(); // session_epoch
        }
        List<FetchTopic> topics = new ArrayList<>();
        int topicCount = in.arrayLength();
        for (int t = 0; t < topicCount; t++) {
            String topic = in.string();
            int partCount = in.arrayLength();
            List<FetchPartition> parts = new ArrayList<>(partCount);
            for (int p = 0; p < partCount; p++) {
                int partition = in.int32();
                if (v >= 9) in.int32(); // current_leader_epoch
                long offset = in.int64();
                if (v >= 5) in.int64(); // log_start_offset (followers only)
                int partMax = in.int32();
                parts.add(new FetchPartition(partition, offset, partMax));
            }
            topics.add(new FetchTopic(topic, parts));
        }
        // v7+: forgotten_topics_data and (v11) rack_id follow. With session_id 0 in every
        // response the client never opens a fetch session, so there is nothing to forget.

        long deadline = System.currentTimeMillis() + Math.max(0, Math.min(maxWaitMs, config.maxFetchWaitMs));
        while (true) {
            long seen = appendSignal.version();
            List<List<PartitionLog.ReadResult>> results = new ArrayList<>();
            long total = 0;
            boolean anyError = false;
            for (FetchTopic ft : topics) {
                List<PartitionLog.ReadResult> rs = new ArrayList<>();
                for (FetchPartition fp : ft.partitions()) {
                    PartitionLog log = logs.partition(ft.topic(), fp.partition());
                    PartitionLog.ReadResult r;
                    if (log == null) {
                        r = new PartitionLog.ReadResult(Errors.UNKNOWN_TOPIC_OR_PARTITION, null, -1, -1);
                    } else {
                        // Respect the response-wide limit, but let the first non-empty partition
                        // return at least one batch so consumers always make progress.
                        int budget = (int) Math.max(0, Math.min(fp.maxBytes(), maxBytes - total));
                        if (budget == 0 && total > 0) {
                            r = new PartitionLog.ReadResult(Errors.NONE, new byte[0], log.nextOffset(), log.logStartOffset());
                        } else {
                            r = log.read(fp.offset(), Math.max(budget, 1));
                        }
                    }
                    if (r.error() != Errors.NONE) anyError = true;
                    if (r.records() != null) total += r.records().length;
                    rs.add(r);
                }
                results.add(rs);
            }
            long left = deadline - System.currentTimeMillis();
            if (total >= minBytes || anyError || left <= 0) {
                return encodeFetch(v, topics, results);
            }
            appendSignal.awaitChange(seen, left);
        }
    }

    private byte[] encodeFetch(short v, List<FetchTopic> topics, List<List<PartitionLog.ReadResult>> results) {
        Writer w = new Writer(1024);
        w.int32(0); // throttle_time_ms
        if (v >= 7) {
            w.int16(Errors.NONE); // top-level error_code
            w.int32(0);           // session_id 0: no incremental fetch session
        }
        w.int32(topics.size());
        for (int t = 0; t < topics.size(); t++) {
            FetchTopic ft = topics.get(t);
            w.string(ft.topic());
            w.int32(ft.partitions().size());
            for (int p = 0; p < ft.partitions().size(); p++) {
                PartitionLog.ReadResult r = results.get(t).get(p);
                w.int32(ft.partitions().get(p).partition());
                w.int16(r.error());
                w.int64(r.highWatermark());
                w.int64(r.highWatermark()); // last_stable_offset: no open transactions
                if (v >= 5) w.int64(r.logStartOffset());
                w.int32(0); // aborted_transactions
                if (v >= 11) w.int32(-1); // preferred_read_replica
                w.bytes(r.records() != null ? r.records() : new byte[0]);
            }
        }
        return w.toByteArray();
    }

    // ---- ListOffsets (key 2) ----------------------------------------------------------------

    private byte[] listOffsets(short v, Reader in) {
        in.int32(); // replica_id
        if (v >= 2) in.int8(); // isolation_level
        Writer w = new Writer();
        if (v >= 2) w.int32(0); // throttle_time_ms
        int topicCount = in.arrayLength();
        w.int32(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String topic = in.string();
            w.string(topic);
            int partCount = in.arrayLength();
            w.int32(partCount);
            for (int p = 0; p < partCount; p++) {
                int partition = in.int32();
                if (v >= 4) in.int32(); // current_leader_epoch
                long timestamp = in.int64();
                PartitionLog log = logs.partition(topic, partition);
                w.int32(partition);
                if (log == null) {
                    w.int16(Errors.UNKNOWN_TOPIC_OR_PARTITION).int64(-1L).int64(-1L);
                } else {
                    long[] found = log.offsetForTimestamp(timestamp);
                    w.int16(Errors.NONE).int64(found[0]).int64(found[1]);
                }
                if (v >= 4) w.int32(-1); // leader_epoch
            }
        }
        return w.toByteArray();
    }
}
