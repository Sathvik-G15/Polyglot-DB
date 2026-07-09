package com.polyglotdb.replication.exception;

/**
 * Thrown when a write is rejected due to backpressure.
 *
 * <p>This indicates that one or more peers have lag exceeding
 * the configured maximum, and the write cannot be accepted
 * until replication catches up.
 */
public class ReplicationBackpressureException extends ReplicationException {

    private final String peerId;
    private final long currentLag;
    private final long maxLag;
    private final long retryDelayMs;

    public ReplicationBackpressureException(String peerId, long currentLag,
                                            long maxLag, long retryDelayMs) {
        super("Replication backpressure on peer " + peerId +
              ". Lag=" + currentLag + " exceeds max=" + maxLag +
              ". Retry after " + retryDelayMs + "ms.");
        this.peerId = peerId;
        this.currentLag = currentLag;
        this.maxLag = maxLag;
        this.retryDelayMs = retryDelayMs;
    }

    public String peerId() {
        return peerId;
    }

    public long currentLag() {
        return currentLag;
    }

    public long maxLag() {
        return maxLag;
    }

    public long retryDelayMs() {
        return retryDelayMs;
    }
}