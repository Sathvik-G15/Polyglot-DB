package com.polyglotdb.replication.control;

/** Signals that {@link EpochStore} could not satisfy a read or write. */
public class EpochStoreException extends Exception {
    private static final long serialVersionUID = 1L;
    public EpochStoreException(String message) { super(message); }
    public EpochStoreException(String message, Throwable cause) { super(message, cause); }
}
