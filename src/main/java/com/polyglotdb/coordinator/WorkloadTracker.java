package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineType;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * Tracks workload statistics for routing decisions and observability.
 *
 * <p>Thread-safe using LongAdder for all counters. All record* methods
 * may be called concurrently from multiple threads.
 *
 * <p>Metrics are collected into an immutable snapshot only when
 * {@link #getProfile()} is called, providing consistent views without
 * locking.
 *
 * <p>Tracking rules:
 * <ol>
 *   <li>recordUserRead() counts every user-initiated read for ratio calculations</li>
 *   <li>WAL hits are tracked separately via recordWALHit() - NOT attributed to any engine</li>
 *   <li>Only record what actually happened - each engine called gets its own recordRead()</li>
 *   <li>Latencies are tracked in nanoseconds for precision, reported in milliseconds</li>
 * </ol>
 */
public class WorkloadTracker {

    private static final List<EngineType> TRACKED_ENGINES = List.of(
        EngineType.HASH_TABLE,
        EngineType.B_TREE,
        EngineType.LSM_TREE
    );

    private final LongAdder walHitCount = new LongAdder();
    private final LongAdder walHitNanos = new LongAdder();

    private final LongAdder totalWriteCount = new LongAdder();
    private final LongAdder totalDeleteCount = new LongAdder();

    private final LongAdder totalReadCount = new LongAdder();

    private final LongAdder[] readCounts;
    private final LongAdder[] readNanos;
    private final LongAdder[] writeCounts;
    private final LongAdder[] writeNanos;
    private final LongAdder[] deleteCounts;
    private final LongAdder[] deleteNanos;
    private final LongAdder[] hitCounts;
    private final LongAdder[] missCounts;

    public WorkloadTracker() {
        int engineCount = EngineType.values().length;
        this.readCounts = new LongAdder[engineCount];
        this.readNanos = new LongAdder[engineCount];
        this.writeCounts = new LongAdder[engineCount];
        this.writeNanos = new LongAdder[engineCount];
        this.deleteCounts = new LongAdder[engineCount];
        this.deleteNanos = new LongAdder[engineCount];
        this.hitCounts = new LongAdder[engineCount];
        this.missCounts = new LongAdder[engineCount];

        for (int i = 0; i < engineCount; i++) {
            readCounts[i] = new LongAdder();
            readNanos[i] = new LongAdder();
            writeCounts[i] = new LongAdder();
            writeNanos[i] = new LongAdder();
            deleteCounts[i] = new LongAdder();
            deleteNanos[i] = new LongAdder();
            hitCounts[i] = new LongAdder();
            missCounts[i] = new LongAdder();
        }
    }

    /**
     * Record that a user-initiated read occurred.
     * Called once per user read (before any routing decision) for accurate ratio calculation.
     * Includes WAL hits and engine reads.
     */
    public void recordUserRead() {
        totalReadCount.increment();
    }

    /**
     * Record a read operation on an engine.
     *
     * @param engine the engine type that was queried
     * @param latencyNanos time taken for the get() call
     * @param hit true if the engine returned a non-null value
     */
    public void recordRead(EngineType engine, long latencyNanos, boolean hit) {
        int idx = engine.ordinal();
        readCounts[idx].increment();
        readNanos[idx].add(latencyNanos);
        if (hit) {
            hitCounts[idx].increment();
        } else {
            missCounts[idx].increment();
        }
    }

    /**
     * Record a WAL hit (read-your-writes consistency hit).
     *
     * @param latencyNanos time taken for the WALIndex check
     */
    public void recordWALHit(long latencyNanos) {
        walHitCount.increment();
        walHitNanos.add(latencyNanos);
    }

    /**
     * Record a write operation on an engine.
     *
     * @param engine the engine type that received the put()
     * @param latencyNanos time taken for the put() call
     */
    public void recordWrite(EngineType engine, long latencyNanos) {
        int idx = engine.ordinal();
        writeCounts[idx].increment();
        writeNanos[idx].add(latencyNanos);
        totalWriteCount.increment();
    }

    /**
     * Record a delete operation on an engine.
     *
     * @param engine the engine type that received the delete()
     * @param latencyNanos time taken for the delete() call
     */
    public void recordDelete(EngineType engine, long latencyNanos) {
        int idx = engine.ordinal();
        deleteCounts[idx].increment();
        deleteNanos[idx].add(latencyNanos);
        totalDeleteCount.increment();
    }

    /**
     * Get an immutable snapshot of the current workload profile.
     *
     * <p>The snapshot captures all counters atomically at a single point in time.
     *
     * @return never null
     */
    public WorkloadProfile getProfile() {
        long totalReads = totalReadCount.sum();
        long totalWrites = totalWriteCount.sum();
        long totalDeletes = totalDeleteCount.sum();
        long walHits = walHitCount.sum();

        Map<EngineType, EngineStats> perEngine = new EnumMap<>(EngineType.class);

        for (EngineType et : TRACKED_ENGINES) {
            int idx = et.ordinal();
            long reads = readCounts[idx].sum();
            long writes = writeCounts[idx].sum();
            long deletes = deleteCounts[idx].sum();
            long readNs = readNanos[idx].sum();
            long writeNs = writeNanos[idx].sum();
            long hits = hitCounts[idx].sum();
            long misses = missCounts[idx].sum();

            double avgReadLatencyMs = reads > 0 ? (double) readNs / reads / 1_000_000.0 : 0.0;
            double avgWriteLatencyMs = writes > 0 ? (double) writeNs / writes / 1_000_000.0 : 0.0;
            double hitRatio = (hits + misses) > 0 ? (double) hits / (hits + misses) : 0.0;

            perEngine.put(et, new EngineStats(reads, writes, deletes, avgReadLatencyMs, avgWriteLatencyMs, hitRatio));
        }

        long totalOps = totalReads + totalWrites + totalDeletes;
        double readRatio = totalOps > 0 ? (double) totalReads / totalOps : 0.0;
        double writeRatio = totalOps > 0 ? (double) totalWrites / totalOps : 0.0;
        double deleteRatio = totalOps > 0 ? (double) totalDeletes / totalOps : 0.0;
        double walHitRatio = totalReads > 0 ? (double) walHits / totalReads : 0.0;

        return new WorkloadProfile(readRatio, writeRatio, deleteRatio, totalOps, walHits, walHitRatio, Collections.unmodifiableMap(perEngine));
    }

    public record WorkloadProfile(
        double readRatio,
        double writeRatio,
        double deleteRatio,
        long totalOps,
        long walHits,
        double walHitRatio,
        Map<EngineType, EngineStats> perEngine
    ) {}

    public record EngineStats(
        long reads,
        long writes,
        long deletes,
        double avgReadLatencyMs,
        double avgWriteLatencyMs,
        double hitRatio
    ) {}
}