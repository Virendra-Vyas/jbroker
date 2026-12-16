package dev.jbroker.protocol;

/** A request that cannot be decoded. The connection that sent it is closed. */
public final class ProtocolException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProtocolException(String message) { super(message); }
}
