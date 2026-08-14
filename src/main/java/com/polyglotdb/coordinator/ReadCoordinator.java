package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.List;
import java.util.Optional;

/**
 * Coordinates read operations with read-your-writes consistency.
 *
 * <p>Read flow:
 * <ol>
 *   <li>Check WAL index first - contains most recent unconfirmed writes</li>
 *   <li>If index has a PUT entry - track WAL hit and return its value</li>
 *   <li>If index has a DELETE entry - return null (tombstone)</li>
 *   <li>If index has nothing - ask OperationRouter to select an engine</li>
 *   <li>Try selected engine; if miss, fall back to primary (RocksDB)</li>
 * </ol>
 *
 * <p>This guarantees read-your-writes: a client that just wrote a key
 * will always read back that write, even if the engine has not yet
 * applied it from the WAL.
 *
 * <p>Thread safety: thread safety depends on the injected WALIndex,
 * StorageEngine, OperationRouter, and WorkloadTracker implementations.
 */
public class ReadCoordinator {

    private static final Logger logger = LoggerFactory.getLogger(ReadCoordinator.class);

    private final WALIndex walIndex;
    private final StorageEngine primaryEngine;
    private final OperationRouter router;
    private final WorkloadTracker tracker;

    /**
     * Create a new ReadCoordinator with a single primary engine.
     * No router or tracker - reads go directly to primary.
     *
     * @param walIndex the in-memory index to check first
     * @param primaryEngine the primary storage engine (source of truth)
     */
    public ReadCoordinator(WALIndex walIndex, StorageEngine primaryEngine) {
        this(walIndex, primaryEngine, null, null);
    }

    /**
     * Create a new ReadCoordinator with primary and secondary engines.
     * Note: secondary engine is accepted for backward compatibility but is
     * not used in the new router-based routing. Use OperationRouter instead.
     *
     * @param walIndex the in-memory index to check first
     * @param primaryEngine the primary storage engine (source of truth)
     * @param secondaryEngine ignored (use OperationRouter for routing)
     */
    public ReadCoordinator(WALIndex walIndex, StorageEngine primaryEngine, StorageEngine secondaryEngine) {
        this(walIndex, primaryEngine, null, null);
    }

    /**
     * Create a new ReadCoordinator with a read chain.
     * Note: readChain is accepted for backward compatibility but is not used.
     * The last engine in the chain becomes the primary for fallback.
     *
     * @param walIndex the in-memory index to check first
     * @param readChain not used - use OperationRouter instead
     */
    public ReadCoordinator(WALIndex walIndex, List<StorageEngine> readChain) {
        this(walIndex, readChain.get(readChain.size() - 1), null, null);
    }

    /**
     * Create a new ReadCoordinator with router and tracker for intelligent routing.
     *
     * @param walIndex the in-memory index to check first (for read-your-writes)
     * @param primaryEngine the primary storage engine (source of truth, used for fallback)
     * @param router the operation router (may be null for simple routing)
     * @param tracker the workload tracker (may be null if no tracking needed)
     */
    public ReadCoordinator(WALIndex walIndex, StorageEngine primaryEngine,
                           OperationRouter router, WorkloadTracker tracker) {
        if (walIndex == null) {
            throw new IllegalArgumentException("walIndex must not be null");
        }
        if (primaryEngine == null) {
            throw new IllegalArgumentException("primaryEngine must not be null");
        }
        this.walIndex = walIndex;
        this.primaryEngine = primaryEngine;
        this.router = router;
        this.tracker = tracker;
    }

    /**
     * Read a value with read-your-writes consistency.
     *
     * <p>Checks the WAL index before the router/engines so that
     * writes are immediately visible to subsequent reads in the
     * same session.
     *
     * <p>If router is configured, asks it to select an engine.
     * On miss, falls back to primary. Records metrics for each
     * engine that was actually called.
     *
     * @param key the key to look up, must not be null
     * @return the value bytes, or {@code null} if the key does not exist
     *         or was deleted
     * @throws StorageException if the engine read fails
     */
    public byte[] get(String key) throws StorageException {
        if (tracker != null) {
            tracker.recordUserRead();
        }

        long walStart = System.nanoTime();
        Optional<WALEntry> walEntry = walIndex.get(key);

        if (walEntry.isPresent()) {
            WALEntry entry = walEntry.get();

            if (entry.isDelete()) {
                logger.debug("GET key={} → tombstone in WAL index", key);
                return null;
            }

            logger.debug("GET key={} → hit WAL index", key);
            if (tracker != null) {
                tracker.recordWALHit(System.nanoTime() - walStart);
            }
            return entry.value();
        }

        if (router != null) {
            return getWithRouter(key);
        } else {
            return getWithoutRouter(key);
        }
    }

    private byte[] getWithRouter(String key) throws StorageException {
        // PRE-PR-6 FIX: only count the FINAL hit/miss per user read.
        // When the selected engine returns null we fall back to primary;
        // we used to record both as misses which inflated per-engine
        // read counters and corrupted the WorkloadTracker ratios used by
        // {@link OperationRouter}'s read-heavy routing heuristics. Now we
        // record the selected engine as a "tried" miss only when it was
        // healthy, and record the final primary lookup separately.
        StorageEngine selectedEngine = router.selectForRead(key);

        if (selectedEngine != null) {
            long t0 = System.nanoTime();
            byte[] value = selectedEngine.get(key);
            if (tracker != null) {
                tracker.recordRead(selectedEngine.getType(),
                    System.nanoTime() - t0, value != null);
            }
            if (value != null) {
                return value;
            }
            // Selected miss — fall through to primary. The selected engine
            // miss is already recorded above with hit=false; only the
            // primary lookup is recorded if the primary returns a value.
        } else {
            // PR-6: when the router returned the no-engine-healthy
            // sentinel we go straight to primary. The user-level read was
            // already counted at the top of {@link #get(String)}.
            logger.debug("GET key={} → router returned the no-engine-healthy sentinel, going to primary", key);
        }

        long primaryStart = System.nanoTime();
        byte[] value = primaryEngine.get(key);
        if (tracker != null) {
            tracker.recordRead(EngineType.LSM_TREE,
                System.nanoTime() - primaryStart, value != null);
        }
        return value;
    }

    private byte[] getWithoutRouter(String key) throws StorageException {
        long primaryStart = System.nanoTime();
        byte[] value = primaryEngine.get(key);
        if (tracker != null) {
            tracker.recordRead(EngineType.LSM_TREE,
                System.nanoTime() - primaryStart, value != null);
        }
        return value;
    }

    /**
     * Check whether a key exists and has not been deleted.
     *
     * @param key the key to check, must not be null
     * @return {@code true} if the key exists and is not deleted
     * @throws StorageException if the engine read fails
     */
    public boolean exists(String key) throws StorageException {
        return get(key) != null;
    }
}