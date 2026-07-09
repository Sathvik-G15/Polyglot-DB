package com.polyglotdb.replication;

public enum ReplicationState {
    UNINITIALIZED,
    SYNCING,
    STEADY,
    LAGGING,
    PULL_REPAIR,
    FAILED,
    /** Set when the peer's pulled-entries request falls below the WAL GC floor. */
    STALE_RESYNC
}