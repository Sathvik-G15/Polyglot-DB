package com.polyglotdb.replication.exception;

/**
 * Base exception for all replication-related errors.
 */
public class ReplicationException extends RuntimeException {

    public ReplicationException(String message) {
        super(message);
    }

    public ReplicationException(String message, Throwable cause) {
        super(message, cause);
    }
}