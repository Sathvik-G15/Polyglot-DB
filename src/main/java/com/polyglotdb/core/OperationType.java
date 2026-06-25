package com.polyglotdb.core;

/**
 * Types of operations stored in the Write-Ahead Log (WAL).
 * 
 * <p>Each operation type has a unique byte code for efficient serialization
 * to the WAL file. Using byte codes instead of strings saves space and
 * improves serialization/deserialization performance.
 * 
 * @see com.polyglotdb.wal.WALEntry
 */
public enum OperationType {
    /**
     * Put operation - inserts or updates a key-value pair.
     * Byte code: 1
     */
    PUT((byte) 1),
    
    /**
     * Delete operation - removes a key-value pair.
     * Creates a tombstone in the WAL.
     * Byte code: 2
     */
    DELETE((byte) 2);
    
    private final byte code;
    
    /**
     * Constructor for OperationType.
     * @param code the unique byte code for this operation type
     */
    OperationType(byte code) {
        this.code = code;
    }
    
    /**
     * Get the byte code for this operation type.
     * Used when serializing operations to the WAL file.
     * 
     * @return the byte code (1 for PUT, 2 for DELETE)
     */
    public byte getCode() {
        return code;
    }
    
    /**
     * Convert a byte code back to an OperationType.
     * Used when deserializing operations from the WAL file.
     * 
     * @param code the byte code to convert
     * @return the corresponding OperationType
     * @throws IllegalArgumentException if the code is not recognized
     */
    public static OperationType fromCode(byte code) {
        return switch (code) {
            case 1 -> PUT;
            case 2 -> DELETE;
            default -> throw new IllegalArgumentException("Unknown code: " + code);
        };
    }
}