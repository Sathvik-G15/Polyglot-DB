package com.polyglotdb.replication.exception;

/**
 * Thrown when replication protocol version mismatch is detected.
 *
 * <p>All replication endpoints require the header:
 * <pre>X-Replication-Version: 1</pre>
 */
public class ProtocolVersionException extends ReplicationException {

    private final int expectedVersion;
    private final int receivedVersion;

    public ProtocolVersionException(int expectedVersion, int receivedVersion) {
        super("Protocol version mismatch: expected=" + expectedVersion +
              ", received=" + receivedVersion);
        this.expectedVersion = expectedVersion;
        this.receivedVersion = receivedVersion;
    }

    public int expectedVersion() {
        return expectedVersion;
    }

    public int receivedVersion() {
        return receivedVersion;
    }
}