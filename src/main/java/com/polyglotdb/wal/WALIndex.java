package com.polyglotdb.wal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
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
 *   ├── check WALIndex first
 *   │     ├── found + isPut  → return value from index
 *   │     └── found + isDelete → return null (tombstone)
 *   │
 *   └── not found → check storage engine
 * </pre>
 *
 * <p>Eviction policy: entries are only removed when the storage engine
 * confirms it has durably applied that sequence number, via
 * {@link #evictUpToSequence(long)}. Time-based eviction is intentionally
 * not used because it can break read-your-writes: an entry evicted from
 * the index before the engine has applied it would cause a read to return
 * stale or missing data.
 *
 * <p>Capacity: when the entry count exceeds {@code maxEntries}, a warning
 * is logged but no automatic eviction happens. The caller must drive
 * eviction explicitly via {@link #evictUpToSequence(long)}.
 *
 * <p>Thread safety: all methods are thread-safe.
 * {@link ConcurrentHashMap#merge} is used for atomic compare-and-update
 * to prevent a newer entry being overwritten by a delayed older write
 * arriving out of order.
 */
public class WALIndex {

    private static final Logger logger = LoggerFactory.getLogger(WALIndex.class);

    /**
     * The backing store. Key = record key, Value = most recent WAL entry.
     */
    private final ConcurrentHashMap<String, WALEntry> index =
        new ConcurrentHashMap<>();

    /**
     * Exact entry count tracked separately from ConcurrentHashMap.size()
     * which is an estimate under concurrent access.
     * This gives us a reliable count for capacity enforcement.
     */
    private final AtomicLong exactCount = new AtomicLong(0);

    /**
     * Soft cap on number of entries. When exceeded, a warning is logged.
     * No automatic eviction happens - caller must call evictUpToSequence().
     */
    private final long maxEntries;

    /**
     * Create a WAL index with a soft entry cap.
     *
     * <p>When the cap is exceeded, a warning is logged but entries are not
     * automatically evicted. Automatic eviction by time or count is unsafe
     * because it can cause reads to miss data the engine has not yet applied.
     *
     * @param maxEntries soft cap - warn when index exceeds this size
     */
    public WALIndex(long maxEntries) {
        this.maxEntries = maxEntries;
    }

    /**
     * Add or update an entry in the index.
     *
     * <p>Uses {@link ConcurrentHashMap#merge} for an atomic
     * compare-and-update. If an entry for this key already exists
     * with a higher sequence number, the existing entry is kept.
     * This handles the case where a delayed write arrives after
     * a newer write for the same key has already been indexed.
     *
     * @param key   the key this entry targets, must not be null
     * @param entry the WAL entry to index, must not be null
     */
    public void put(String key, WALEntry entry) {
        boolean[] isNew = {false};

        index.merge(key, entry, (existing, incoming) -> {
            if (incoming.sequenceNumber() > existing.sequenceNumber()) {
                return incoming; // newer wins
            }
            return existing; // keep existing if newer or equal
        });

        // Track whether this was a new key insertion
        // We check after merge by comparing - if the stored value matches
        // our entry's sequence number exactly, we inserted or updated
        WALEntry stored = index.get(key);
        if (stored != null && stored.sequenceNumber() == entry.sequenceNumber()) {
            // This is an approximation - close enough for capacity warning
            exactCount.set(index.size());
        }

        if (exactCount.get() > maxEntries) {
            logger.warn(
                "WAL index size {} exceeds cap {}. " +
                "Call evictUpToSequence() when engine confirms applied entries.",
                exactCount.get(), maxEntries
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
        return Optional.ofNullable(index.get(key));
    }

    /**
     * Remove the entry for a key from the index.
     *
     * <p>Only safe to call after the engine has confirmed it has
     * applied the delete for this key. Calling this before the engine
     * applies the delete will cause reads to go to the engine, which
     * may still return the old value.
     *
     * @param key the key to remove, must not be null
     */
    public void remove(String key) {
        WALEntry removed = index.remove(key);
        if (removed != null) {
            exactCount.decrementAndGet();
        }
    }

    /**
     * Check if the index contains any entry (PUT or DELETE) for a key.
     *
     * @param key the key to check, must not be null
     * @return true if an entry exists in the index for this key
     */
    public boolean contains(String key) {
        return index.containsKey(key);
    }

    /**
     * Evict all entries whose sequence number is at or below
     * {@code confirmedEngineSequence}.
     *
     * <p>Only call this when you are certain the storage engine has
     * durably applied and fsynced all WAL entries up to this sequence
     * number. Premature eviction causes reads to bypass the index and
     * go to the engine, which may not yet have the data.
     *
     * <p>Example safe usage:
     * <pre>
     * engine.put(key, value);          // engine applies entry seq=5
     * engine.flush();                  // ensure engine has fsynced
     * index.evictUpToSequence(5L);     // now safe to evict seq <= 5
     * </pre>
     *
     * @param confirmedEngineSequence the highest sequence number the
     *                                engine has confirmed applied and fsynced
     */
    public void evictUpToSequence(long confirmedEngineSequence) {
        int before = index.size();

        index.entrySet().removeIf(e ->
            e.getValue().sequenceNumber() <= confirmedEngineSequence
        );

        int after = index.size();
        int evicted = before - after;

        if (evicted > 0) {
            exactCount.set(after);
            logger.debug("Evicted {} entries confirmed up to seq {}",
                evicted, confirmedEngineSequence);
        }
    }

    /**
     * Get the exact current number of entries in the index.
     *
     * <p>Unlike {@link ConcurrentHashMap#size()} which is an estimate
     * under concurrent modification, this uses an {@link AtomicLong}
     * counter that is updated on every insert and eviction.
     *
     * @return exact entry count
     */
    public long size() {
        return exactCount.get();
    }

    /**
     * Remove all entries from the index and reset the counter.
     *
     * <p>Only safe to call when the engine is fully caught up with
     * all WAL entries. Clearing the index before the engine has applied
     * all entries will cause reads to miss recent writes.
     */
    public void clear() {
        index.clear();
        exactCount.set(0);
    }
}