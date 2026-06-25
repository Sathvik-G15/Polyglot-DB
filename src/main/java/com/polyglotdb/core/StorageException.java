package com.polyglotdb.core;

/**
 * Thrown when a storage engine operation fails.
 *
 * <p>Extends {@link RuntimeException} so callers are not forced
 * to declare it. However, callers should handle it at the
 * coordinator or API boundary.
 */
public class StorageException extends RuntimeException {

    /**
     * Create an exception with a message.
     *
     * @param message description of what failed
     */
    public StorageException(String message) {
        super(message);
    }

    /**
     * Create an exception with a message and root cause.
     *
     * @param message description of what failed
     * @param cause   the underlying exception
     */
    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}