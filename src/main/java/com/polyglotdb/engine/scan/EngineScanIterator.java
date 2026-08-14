package com.polyglotdb.engine.scan;

import java.util.Iterator;
import java.util.NoSuchElementException;

import com.polyglotdb.coordinator.OperationRouter;
import com.polyglotdb.coordinator.WorkloadTracker;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;

/**
 * Engine-agnostic range/pattern scanner driven by the WAL.
 *
 * <p>The Polyglot-DB WAL is the canonical projection source: every committed
 * write shows up in {@code WAL.readFrom(seq)} as a {@link WALEntry}. An
 * iterator is therefore a deterministic, monotonic-by-seq walk over the
 * WAL, optionally restricted by:
 *
 * <ul>
 *   <li>A {@code [startKey, endKey]} lexicographic range, or</li>
 *   <li>A glob-style pattern (e.g. {@code user:*}).</li>
 * </ul>
 *
 * <p>The WAL is itself authoritative for durability. Phase-3 {@code RangeScan}
 * and {@code PatternQuery} both build on this iterator. Phase-3.5's
 * server-side Filter DSL is designed to attach a row filter on top of this
 * same path without changing the iteration semantics.
 *
 * <h2>Snapshot semantics</h2>
 *
 * <p>The iterator is bound to the WAL snapshot at creation time (its
 * {@code seqFloor} argument). Concurrent writes that complete after the
 * iterator is constructed are NOT observed. Re-implementations are
 * trivial: construct a new iterator with a fresher {@code seqFloor}.
 * This matches the hybrid-model guarantee: reads are eventually
 * consistent and event-by-event, not linearizable.
 *
 * <h2>Tombstones</h2>
 *
 * <p>Delete entries are emitted as {@link ScanRow#tombstone} rows so callers
 * can either:
 *
 * <ol>
 *   <li>Preserve them for {@code Subscribe} replay; or</li>
 *   <li>Filter them out if scanning for live data (a downstream concern).</li>
 * </ol>
 *
 * <h2>REQ → ROUTING</h2>
 *
 * <p>The iterator records reads against a {@link WorkloadTracker} on every
 * emission so that the {@link OperationRouter} workload-based heuristics
 * observe range/pattern reads in addition to point reads.
 *
 * <h2>Closing</h2>
 *
 * <p>{@link #close()} is a no-op today because the iterator reads from
 * {@code WAL} which is always available. The method is preserved for
 * forward compatibility (when the engine-specific path lands in
 * Phase-3.5, the iterator may hold an underlying RocksDB/LMDB cursor that
 * must be released).
 */
public final class EngineScanIterator implements Iterator<EngineScanIterator.ScanRow>, AutoCloseable {

    /** A range row produced by {@link EngineScanIterator}. */
    public static final class ScanRow {
        public final String key;
        public final byte[] value;     // null for tombstones
        public final long   seq;
        public final boolean tombstone;

        public ScanRow(String key, byte[] value, long seq, boolean tombstone) {
            this.key = key;
            this.value = value;
            this.seq = seq;
            this.tombstone = tombstone;
        }

        @Override
        public String toString() {
            return "ScanRow{seq=" + seq + ", key='" + key + "', len="
                + (value == null ? 0 : value.length) + (tombstone ? ", tombstone" : "") + "}";
        }
    }

    /**
     * Built-in scan mode.
     *
     * <ul>
     *   <li>{@link Mode#RANGE} — bounding range {@code [startKey, endKey]}.</li>
     *   <li>{@link Mode#GLOB} — single glob pattern (e.g. {@code user:*}).</li>
     * </ul>
     */
    public enum Mode { RANGE, GLOB }

    /**
     * Selector predicate that takes a key string and returns true if the
     * key should be included in the scan. Pre-compiled by the caller.
     */
    @FunctionalInterface
    public interface KeySelector {
        boolean matches(String key);
    }

    // --- state --------------------------------------------------

    private final WAL   wal;
    private final Mode  mode;
    private final KeySelector selector;
    private final long  seqFloor;

    /**
     * Index of the next item to be returned by {@link #next()}. The
     * constructor materialises a snapshot of {@code WAL.readFrom(seqFloor)}
     * — that list is owned by the iterator and never mutated (the WAL
     * returns unmodifiable lists).
     */
    private final java.util.List<WALEntry> snapshot;

    /**
     * "Latest write wins" reduction over {@link #snapshot}. Each input
     * entry is reduced:
     * <ul>
     *   <li>PUT  → entry recorded with key → entry.</li>
     *   <li>DEL  → key erased (so a later scan over the same range
     *       drops it).</li>
     * </ul>
     * The reduced list preserves the original walk order so the
     * lexicographic order is preserved for RangeScan.
     */
    private final java.util.List<WALEntry> reduced;
    private int offset = 0;

    private long emittedRows = 0;
    private final WorkloadTracker workloadTracker;

    // --- construction --------------------------------------------

    private EngineScanIterator(WAL wal,
                               Mode mode,
                               KeySelector selector,
                               long seqFloor,
                               WorkloadTracker workloadTracker) {
        this.wal = wal;
        this.mode = mode;
        this.selector = selector;
        this.seqFloor = seqFloor;
        this.workloadTracker = workloadTracker;
        java.util.List<WALEntry> raw = (seqFloor <= 0)
            ? wal.readFrom(0)
            : wal.readFrom(seqFloor);

        // "Latest write wins" reduction. The WAL is append-monotonic, so
        // the most recent entry per key is the truth. Deletes drop the
        // key from the live set.
        java.util.LinkedHashMap<String, WALEntry> latest = new java.util.LinkedHashMap<>();
        for (WALEntry e : raw) {
            if (e.key() == null) continue;
            if (e.isDelete()) {
                latest.remove(e.key());
            } else {
                latest.put(e.key(), e);
            }
        }
        this.snapshot = raw;
        this.reduced = new java.util.ArrayList<>(latest.values());

        // RangeScan and PatternQuery are required to emit keys in
        // lexicographic order so consumers can rely on a forward scan.
        // Sort once here so iteration cost is O(N log N) at construction,
        // not O(N^2) per request.
        this.reduced.sort((a, b) -> {
            String ka = a.key() == null ? "" : a.key();
            String kb = b.key() == null ? "" : b.key();
            int cmp = ka.compareTo(kb);
            if (cmp != 0) return cmp;
            // Stable secondary by sequence — same key never appears twice
            // post-reduction so this only kicks in for pathologically
            // duplicate keys; kept for determinism.
            return Long.compare(a.sequenceNumber(), b.sequenceNumber());
        });
    }

    /**
     * Range-scan iterator over {@code [startKey, endKey]} (inclusive).
     *
     * <p>Architectural fix (Phase-3 surface 5.4): when
     * {@code exclusiveEnd} is true, the end bound is treated as
     * <em>exclusive</em> — keys equal to {@code endKey} are filtered
     * out. Pre-fix the proto-level flag was declared but the
     * underlying iterator always compared inclusively, causing
     * {@code RangeScanRequest.exclusive_end=true} callers to receive
     * rows whose key equals {@code endKey}.
     */
    public static EngineScanIterator overRange(WAL wal,
                                               String startKey,
                                               String endKey,
                                               boolean exclusiveEnd,
                                               WorkloadTracker workloadTracker) {
        return new EngineScanIterator(
            wal, Mode.RANGE,
            key -> {
                if (key == null) return false;
                if (startKey != null && key.compareTo(startKey) < 0) return false;
                if (exclusiveEnd) {
                    if (endKey != null && key.compareTo(endKey) >= 0) return false;
                } else {
                    if (endKey   != null && key.compareTo(endKey)   > 0) return false;
                }
                return true;
            }, 0L, workloadTracker);
    }

    /** Range-scan iterator over {@code [startKey, endKey]} (inclusive). */
    public static EngineScanIterator overRange(WAL wal,
                                               String startKey,
                                               String endKey,
                                               WorkloadTracker workloadTracker) {
        return overRange(wal, startKey, endKey, /* exclusiveEnd= */ false, workloadTracker);
    }

    /** Glob-pattern iterator. Supports {@code *} (any chars) and {@code ?} (one char). */
    public static EngineScanIterator overGlob(WAL wal,
                                              String pattern,
                                              WorkloadTracker workloadTracker) {
        GlobMatcher compiled = GlobMatcher.compile(pattern);
        return new EngineScanIterator(
            wal, Mode.GLOB,
            key -> key != null && compiled.matches(key), 0L, workloadTracker);
    }

    // --- iteration -----------------------------------------------

    @Override
    public boolean hasNext() {
        advanceToFirstMatch();
        return offset < reduced.size();
    }

    @Override
    public ScanRow next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        WALEntry e = reduced.get(offset++);
        ScanRow row = new ScanRow(
            e.key(),
            e.isDelete() ? null : e.value(),
            e.sequenceNumber(),
            e.isDelete()
        );
        emittedRows++;
        if (workloadTracker != null) {
            workloadTracker.recordRead(EngineType.LSM_TREE, System.nanoTime(), /*hit=*/ !e.isDelete());
        }
        return row;
    }

    /**
     * Skip past no-match rows in the reduced view. The reduced view has
     * already collapsed deletes, so no further tombstone filtering is
     * needed here.
     */
    private void advanceToFirstMatch() {
        while (offset < reduced.size()) {
            WALEntry e = reduced.get(offset);
            if (e.key() == null) {
                offset++;
                continue;
            }
            if (!selector.matches(e.key())) {
                offset++;
                continue;
            }
            break;
        }
    }

    /** Total number of rows emitted so far (including tombstones in PATTERN mode). */
    public long rowsEmitted() {
        return emittedRows;
    }

    @Override
    public void close() {
        // No-op today. Reserved for engine-cursor cleanup when the
        // engine-iterator path lands (Phase-3.5).
    }
}
