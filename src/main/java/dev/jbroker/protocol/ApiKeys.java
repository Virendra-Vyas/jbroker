package dev.jbroker.protocol;

/**
 * The APIs this broker implements and the version range of each.
 *
 * Only non-flexible versions are advertised for now, so every request apart from a client's
 * first ApiVersions probe uses the classic encoding (int16 string lengths, no tagged fields).
 * Clients pick the highest version both sides support, so these ranges cover the Java client,
 * kafka-python, kafkajs and librdkafka.
 */
public enum ApiKeys {
    PRODUCE(0, 3, 8),
    FETCH(1, 4, 11),
    LIST_OFFSETS(2, 1, 5),
    METADATA(3, 1, 8),
    API_VERSIONS(18, 0, 2);

    public final short id;
    public final short minVersion;
    public final short maxVersion;

    ApiKeys(int id, int min, int max) {
        this.id = (short) id;
        this.minVersion = (short) min;
        this.maxVersion = (short) max;
    }

    public boolean supports(short version) {
        return version >= minVersion && version <= maxVersion;
    }

    public static ApiKeys forId(short id) {
        for (ApiKeys k : values()) if (k.id == id) return k;
        return null;
    }
}
