package com.polyglotdb.core;

/**
 * Types of storage engines supported.
 */
public enum EngineType {
    /**
     * LSM-Tree based engine (RocksDB).
     * Best for: Writes, bulk inserts
     */
    LSM_TREE,
    
    /**
     * B-Tree based engine (LMDB).
     * Best for: Range scans, ordered reads
     */
    B_TREE,
    
    /**
     * Hash table based engine (Chronicle Map).
     * Best for: Point lookups
     */
    HASH_TABLE
}