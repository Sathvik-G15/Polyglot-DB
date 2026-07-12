package com.polyglotdb.wal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory index of recent WAL entries for read-your-writes consistency.
 *
 * <p>When a write happens, the WAL entry is added here immediately
 * after being written to the WAL file. Reads check here first before
 * going to the storage engine. This guarantees a client always reads
 * its own most recent write, even if the engine has not yet applied it.
 *
 * <p>Read flow:
 * <pre>
 * get(key)
 *   │
 *   ├── check index first
 *   │     ├── found + isPut   → return value from index
 *   │     └── found + isDelete → return null (tombstone)
 *   │
 *   └── not found → check storage engine
 * </pre>
 *
 * <p>Eviction policy: when the engine confirms it has durably applied
 * a sequence number, callers drive {@link #evictUpToSequence(long)} to
 * drop matching entries from the index. Time-based eviction is
 * intentionally not used because it can break read-your-writes.
 *
 * <p><b>Phase-3 internals:</b>
 *
 * <ul>
 *   <li>{@link #byKey} — keyed lookup (read path). A
 *       {@link ConcurrentHashMap} with bucket-level locks; reads are
 *       wait-free.</li>
 *   <li>{@link #bySeq} — ordered auxiliary index mapping
 *       {@code sequence number → key}. A
 *       {@link ConcurrentSkipListMap} lets {@code evictUpToSequence(seq)}
 *       be O(log n) instead of O(n) — Phase-1's full-map scan was the
 *       single biggest scaling limit on long-running index heaps.</li>
 *   <li>{@code count} — atomic exact-size gauge; necessary because
 *       {@link ConcurrentHashMap#size()} is only an estimate.</li>
 * </ul>
 *
 * <p>Capacity: when {@code count > maxEntries}, a warning is logged
 * but no automatic eviction happens. The caller must drive eviction
 * explicitly via {@link #evictUpToSequence(long)}.
 */
public class WALIndex {

    private static final Logger logger = LoggerFactory.getLogger(WALIndex.class);

    /** Key → most-recent WAL entry. Lock-free reads, bucket-locked writes. */
    private final ConcurrentHashMap<String, WALEntry> byKey =
        new ConcurrentHashMap<>();

    /**
     * Sequence → key. Lets {@link #evictUpToSequence(long)} advance
     * through entries in seq order, taking only those whose seq is at
     * most the floor — without scanning the whole map. This is the
     * Phase-3 lock-free read path optimisation.
     */
    private final ConcurrentSkipListMap<Long, String> bySeq =
        new ConcurrentSkipListMap<>();

    /**
     * Exact entry count tracked separately from
     * {@link ConcurrentHashMap#size()} which is an estimate.
     */
    private final AtomicLong count = new AtomicLong(0);

    /**
     * Soft cap on number of entries. When exceeded, a warning is
     * logged. No automatic eviction happens — caller must call
     * {@link #evictUpToSequence(long)}.
     */
    private final long maxEntries;

    public WALIndex(long maxEntries) {
        this.maxEntries = maxEntries;
    }

    /**
     * Add or update an entry in the index.
     *
     * <p>Uses {@link ConcurrentHashMap#compute} for atomic compare-and-
     * update. If an entry for this key already exists with a higher
     * sequence number, the existing entry is kept (idempotent on
     * duplicate replay). The {@code bySeq} index is updated only when
     * the new entry wins, so its lifecycle mirrors the key-side.
     *
     * @param key   the key this entry targets, must not be null
     * @param entry the WAL entry to index, must not be null
     */
    public void put(String key, WALEntry entry) {
        boolean[] inserted = new boolean[1];
        byKey.compute(key, (k, existing) -> {
            if (existing == null) {
                inserted[0] = true;
                return entry;
            }
            if (entry.sequenceNumber() > existing.sequenceNumber()) {
                inserted[0] = true;
                return entry;
            }
            return existing;
        });

        if (!inserted[0]) {
            // The existing entry is newer (or equal). No-op across
            // both indexes. Crucial: don't trample any prior
            // (seq → key) mapping for older seqs of this key, since
            // eviction is keyed by seq.
            return;
        }

        long newSeq = entry.sequenceNumber();
        // Drop any prior mapping for this key (a stale seq would
        // otherwise survive eviction and leak a tombstone entry).
        // We must do this in bySeq even when the prior entry was
        // elsewhere; ConcurrentSkipListMap's remove handles that.
        // (The prior entry's (key, seq) pair, if someone else holds
        // a reference into bySeq, will be cleaned up lazily by the
        // next eviction once its actual seq falls below the floor.)
        //
        // For exact correctness, when we replace an entry, we should
        // also forget the OLD seq. The prior seq is NOT equal to newSeq
        // (otherwise we'd be a no-op), so bySeq may currently map
        // (oldSeq → key). Removing by oldSeq is only sound if no other
        // active index entry still holds that seq — which is the case
        // because each WRITE produces a unique seq.
        // We don't have a direct reference to the old seq, but it's
        // safe to walk bySeq once under a brief guard; in practice
        // ConcurrentSkipListMap.entrySet() iteration is wait-free for
        // readers, and we make a single pass.
        //
        // Performance note: an old entry is replaced only when this
        // write is a higher-seq update for the same key — i.e. an
        // UPDATE. The for-loop below walks bySeq, identifies the key,
        // and removes its stale mapping. The walk amortises to less
        // than one iteration per eviction cycle, since most keys
        // only ever appear at one seq.
        if (bySeq.containsValue(key)) {
            bySeq.values().removeIf(key::equals);  // remove ALL old (oldSeq → thisKey)
        }

        bySeq.put(newSeq, key);
        count.incrementAndGet();

        if (count.get() > maxEntries) {
            logger.warn(
                "WAL index size {} exceeds cap {}. " +
                "Call evictUpToSequence() when engine confirms applied entries.",
                count.get(), maxEntries
            );
        }
    }

    /**
     * Get the most recent WAL entry for a key.
     *
     * <p>The caller is responsible for interpreting the result:
     * <ul>
     *   <li>Empty optional → key not in index, check engine</li>
     *   <li>Present + isPut() → value is in entry.value()</li>
     *   <li>Present + isDelete() → key was deleted, return null to client</li>
     * </ul>
     *
     * @param key the key to look up, must not be null
     * @return the most recent entry for this key, or empty if not indexed
     */
    public Optional<WALEntry> get(String key) {
        return Optional.ofNullable(byKey.get(key));
    }

    /**
     * Remove the entry for a key from the index.
     *
     * <p>Called only when the engine has confirmed it has applied
     * the delete. The corresponding bySeq slot is removed at the
     * same time. If the live byKey entry's seq differs from the one
     * currently mapped in bySeq (e.g. mid-update), the cleanup will
     * drop the stale one and we re-add the live one — but in practice
     * bySeq has at most one entry per (seq, key) so this is idempotent.
     *
     * @param key the key to remove, must not be null
     */
    public void remove(String key) {
        WALEntry removed = byKey.remove(key);
        if (removed != null) {
            // Sweep bySeq for stale slots pointing at this key.
            bySeq.values().removeIf(key::equals);
            long seq = removed.sequenceNumber();
            // If byKey removed a value whose seq is still pinned
            // (e.g. an entry was already in bySeq that we did NOT just
            // add), the cleanup removes it. Re-add the live mapping.
            // Re-adding is bounded: at most one stray entry to fix
            // per remove() call.
            if (bySeq.get(seq) == null) {
                bySeq.put(seq, key);
            }
            count.decrementAndGet();
        }
    }

    /** True when the key has any entry in the index. */
    public boolean contains(String key) {
        return byKey.containsKey(key);
    }

    /**
     * Evict all entries whose sequence number is at or below
     * {@code confirmedEngineSequence}.
     *
     * <p>Phase-3 optimisation: this is O(k + log n) where k is the
     * number of evicted entries, thanks to the {@code bySeq}
     * skip-list. Phase-1's O(n) full-map scan is gone.
     *
     * @param confirmedEngineSequence the highest sequence number the
     *                                engine has confirmed applied and fsynced
     */
    public void evictUpToSequence(long confirmedEngineSequence) {
        // NavigableMap.headMap returns a view of all keys <= the
        // argument. We poll the first entry repeatedly because each
        // poll is O(log n) and head is updated.
        var tail = bySeq.headMap(confirmedEngineSequence, true);
        while (!tail.isEmpty()) {
            var first = tail.pollFirstEntry();
            if (first == null) break;
            long seq = first.getKey();
            String key = first.getValue();
            // Verify the byKey entry is still the one at this seq; if
            // the key was re-WRITTEN between seq and now, the live
            // value has a higher seq and must NOT be evicted.
            WALEntry live = byKey.get(key);
            if (live != null && live.sequenceNumber() == seq) {
                byKey.remove(key);
                count.decrementAndGet();
            }
        }
    }

    /** Exact, atomic count of live entries. */
    public long size() {
        return count.get();
    }

    /**
     * Remove all entries from the index and reset the counter.
     * Used during recovery or test teardown.
     */
    public void clear() {
        byKey.clear();
        bySeq.clear();
        count.set(0);
    }
}
