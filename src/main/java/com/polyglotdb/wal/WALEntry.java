package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;

/**
 * Represents a single immutable entry in the Write-Ahead Log.
 *
 * <p>Each entry captures one mutation operation (PUT or DELETE)
 * along with metadata needed for recovery and ordering.
 *
 * <p>The value array is defensively copied on construction to
 * preserve immutability of the record.
 *
 * @param sequenceNumber monotonically increasing number assigned
 *                       by the WAL, used to order entries
 * @param operation      the type of operation (PUT or DELETE)
 * @param key            the key this operation targets
 * @param value          the value bytes for PUT, empty array for DELETE
 * @param timestampNanos wall-clock time at write time in nanoseconds
 * @param sourceNodeId   the node that originated this entry (for replication)
 * @param leaderEpoch    the leader-elevation vector under which the entry
 *                       was appended. A stale leader cannot bypass fencing.
 */
public record WALEntry(
    long sequenceNumber,
    OperationType operation,
    String key,
    byte[] value,
    long timestampNanos,
    String sourceNodeId,
    long leaderEpoch
) {

    /** Default epoch for code paths that don't yet wire fencing. */
    public static final long DEFAULT_EPOCH = 0L;

    /**
     * Compact constructor - validates fields and defensively copies
     * the value array so the record is truly immutable.
     * Defaults sourceNodeId to "local" if null or empty.
     */
    public WALEntry {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Key cannot be null or empty");
        }
        if (operation == null) {
            throw new IllegalArgumentException("Operation cannot be null");
        }
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            sourceNodeId = "local";
        }
        if (leaderEpoch < 0L) {
            throw new IllegalArgumentException("leaderEpoch cannot be negative");
        }
        value = value != null ? value.clone() : new byte[0];
    }

    /**
     * Backward-compatible constructors for single-node usage.
     * Defaults {@code sourceNodeId} to {@code "local"} and {@code leaderEpoch}
     * to {@link #DEFAULT_EPOCH}.
     */
    public WALEntry(long sequenceNumber, OperationType operation,
                    String key, byte[] value, long timestampNanos) {
        this(sequenceNumber, operation, key, value, timestampNanos, "local", DEFAULT_EPOCH);
    }

    public WALEntry(long sequenceNumber, OperationType operation,
                    String key, byte[] value, long timestampNanos,
                    String sourceNodeId) {
        this(sequenceNumber, operation, key, value, timestampNanos, sourceNodeId, DEFAULT_EPOCH);
    }

    /** Returns a copy with {@code newEpoch} preserving all other fields. */
    public WALEntry withEpoch(long newEpoch) {
        if (newEpoch < 0L) {
            throw new IllegalArgumentException("leaderEpoch cannot be negative");
        }
        return new WALEntry(sequenceNumber, operation, key, value, timestampNanos, sourceNodeId, newEpoch);
    }

    /**
     * Check if this entry is a DELETE operation.
     */
    public boolean isDelete() {
        return operation == OperationType.DELETE;
    }

    /**
     * Check if this entry is a PUT operation.
     */
    public boolean isPut() {
        return operation == OperationType.PUT;
    }
}
