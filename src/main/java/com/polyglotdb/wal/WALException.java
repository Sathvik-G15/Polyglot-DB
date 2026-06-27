package com.polyglotdb.wal;

/**
 * Thrown when a WAL operation fails.
 *
 * <p>Common causes:
 * <ul>
 *   <li>CRC mismatch - file is corrupt</li>
 *   <li>Truncated entry - crash during write</li>
 *   <li>File I/O failure - disk error</li>
 * </ul>
 */
public class WALException extends RuntimeException {

    /**
     * Create an exception with a message.
     *
     * @param message description of what failed
     */
    public WALException(String message) {
        super(message);
    }

    /**
     * Create an exception with a message and root cause.
     *
     * @param message description of what failed
     * @param cause   the underlying exception
     */
    public WALException(String message, Throwable cause) {
        super(message, cause);
    }
}