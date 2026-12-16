package dev.jbroker.protocol;

/** Kafka protocol error codes used by this broker. */
public final class Errors {
    private Errors() {}

    public static final short NONE = 0;
    public static final short OFFSET_OUT_OF_RANGE = 1;
    public static final short CORRUPT_MESSAGE = 2;
    public static final short UNKNOWN_TOPIC_OR_PARTITION = 3;
    public static final short MESSAGE_TOO_LARGE = 10;
    public static final short INVALID_TOPIC_EXCEPTION = 17;
    public static final short INVALID_REQUIRED_ACKS = 21;
    public static final short UNSUPPORTED_VERSION = 35;
    public static final short INVALID_REQUEST = 42;
    public static final short UNSUPPORTED_FOR_MESSAGE_FORMAT = 43;
    public static final short KAFKA_STORAGE_ERROR = 56;
}
