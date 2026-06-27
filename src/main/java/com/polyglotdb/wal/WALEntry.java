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
 */
public record WALEntry(
    long sequenceNumber,
    OperationType operation,
    String key,
    byte[] value,
    long timestampNanos
) {

    /**
     * Compact constructor - validates fields and defensively copies
     * the value array so the record is truly immutable.
     */
    public WALEntry {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Key cannot be null or empty");
        }
        if (operation == null) {
            throw new IllegalArgumentException("Operation cannot be null");
        }
        value = value != null ? value.clone() : new byte[0];
    }

    /**
     * Check if this entry is a DELETE operation.
     *
     * @return true if this is a DELETE
     */
    public boolean isDelete() {
        return operation == OperationType.DELETE;
    }

    /**
     * Check if this entry is a PUT operation.
     *
     * @return true if this is a PUT
     */
    public boolean isPut() {
        return operation == OperationType.PUT;
    }
}