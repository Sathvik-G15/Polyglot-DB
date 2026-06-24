package com.polyglotdb.core;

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