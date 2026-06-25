package com.polyglotdb.core;

/**
 * Stores runtime metrics for the database engine.
 * @param readCount Number of read operations.
 * @param writeCount Number of write operations.
 * @param deleteCount Number of delete operations.
 * @param avgReadLatencyMs Average time in milliseconds for read operations.
 * @param avgWriteLatencyMs Average time in milliseconds for write operations.
 * @param cacheHits Number of cache hits.
 * @param cacheMisses Number of cache misses.
 */
public record EngineMetrics(
    long readCount,
    long writeCount,
    long deleteCount,
    double avgReadLatencyMs,
    double avgWriteLatencyMs,
    long cacheHits,
    long cacheMisses
) {
    public double cacheHitRatio() {
        long total = cacheHits + cacheMisses;
        return total == 0 ? 0.0 : (double) cacheHits / total;
    }
}