package com.polyglotdb.replication.exception;

/**
 * Thrown when a gap is detected in the sequence of entries
 * received from a source node.
 *
 * <p>This indicates entries are missing and must be repaired
 * via pull before replication can continue.
 */
public class GapDetectedException extends ReplicationException {

    private final long expectedSeq;
    private final long receivedSeq;

    public GapDetectedException(long expectedSeq, long receivedSeq) {
        super("Gap detected: expected seq=" + expectedSeq + ", received seq=" + receivedSeq);
        this.expectedSeq = expectedSeq;
        this.receivedSeq = receivedSeq;
    }

    public long expectedSeq() {
        return expectedSeq;
    }

    public long receivedSeq() {
        return receivedSeq;
    }
}