package com.polyglotdb.core;

/**
 * Stores runtime metrics for the database engine.
 *
 * @param readCount           Number of read operations.
 * @param writeCount          Number of write operations.
 * @param deleteCount         Number of delete operations.
 * @param avgReadLatencyMs    Average time in milliseconds for read operations.
 * @param avgWriteLatencyMs   Average time in milliseconds for write operations.
 * @param avgDeleteLatencyMs  Average time in milliseconds for delete operations.
 * @param cacheHits           Number of cache hits.
 * @param cacheMisses         Number of cache misses.
 */
public record EngineMetrics(
    long readCount,
    long writeCount,
    long deleteCount,
    double avgReadLatencyMs,
    double avgWriteLatencyMs,
    double avgDeleteLatencyMs,
    long cacheHits,
    long cacheMisses
) {
    /**
     * Calculate the cache hit ratio.
     * Returns 0.0 if no cache lookups have been made yet.
     *
     * @return ratio between 0.0 and 1.0
     */
    public double cacheHitRatio() {
        long total = cacheHits + cacheMisses;
        return total == 0 ? 0.0 : (double) cacheHits / total;
    }
}