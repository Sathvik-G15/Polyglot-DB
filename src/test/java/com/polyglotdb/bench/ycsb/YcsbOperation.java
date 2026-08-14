package com.polyglotdb.bench.ycsb;

/**
 * Operations exercised by the YCSB workload drivers.
 *
 * <p>The canonical YCSB spec defines the operation alphabet as
 * {@code read}, {@code update}, {@code insert}, {@code scan}, and
 * {@code delete}. Each driver uses only the subset named in its
 * workload profile (see {@link YcsbWorkload}).
 */
public enum YcsbOperation {
    READ,
    UPDATE,
    INSERT,
    SCAN,
    DELETE
}
