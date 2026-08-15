package com.polyglotdb.replication;

public enum ReplicationState {
    UNINITIALIZED,
    SYNCING,
    STEADY,
    LAGGING,
    PULL_REPAIR,
    FAILED,
    /** Set when the peer's pulled-entries request falls below the WAL GC floor. */
    STALE_RESYNC,
    /** Phase-4 I12: peer recovered via a full snapshot install (RocksDBSnapshotTransfer). */
    SYNCED
}