package com.polyglotdb.coordinator;

import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/**
 * Coordinates read operations with read-your-writes consistency.
 *
 * <p>Read flow:
 * <ol>
 *   <li>Check WAL index first - contains most recent unconfirmed writes</li>
 *   <li>If index has a PUT entry - return its value</li>
 *   <li>If index has a DELETE entry - return null (tombstone)</li>
 *   <li>If index has nothing - fall through to storage engine</li>
 * </ol>
 *
 * <p>This guarantees read-your-writes: a client that just wrote a key
 * will always read back that write, even if the engine has not yet
 * applied it from the WAL.
 *
 * <p>Thread safety: thread safety depends on the injected WALIndex
 * and StorageEngine implementations.
 */
public class ReadCoordinator {

    private static final Logger logger =
        LoggerFactory.getLogger(ReadCoordinator.class);

    private final WALIndex walIndex;
    private final StorageEngine engine;

    /**
     * Create a new ReadCoordinator.
     *
     * @param walIndex the in-memory index to check first
     * @param engine   the storage engine to fall back to
     */
    public ReadCoordinator(WALIndex walIndex, StorageEngine engine) {
        this.walIndex = walIndex;
        this.engine = engine;
    }

    /**
     * Read a value with read-your-writes consistency.
     *
     * <p>Checks the WAL index before the storage engine so that
     * writes are immediately visible to subsequent reads in the
     * same session.
     *
     * @param key the key to look up, must not be null
     * @return the value bytes, or {@code null} if the key does not exist
     *         or was deleted
     * @throws StorageException if the engine read fails
     */
    public byte[] get(String key) throws StorageException {
        Optional<WALEntry> walEntry = walIndex.get(key);

        if (walEntry.isPresent()) {
            WALEntry entry = walEntry.get();

            if (entry.isDelete()) {
                logger.debug("GET key={} → tombstone in WAL index", key);
                return null;
            }

            logger.debug("GET key={} → hit WAL index", key);
            return entry.value();
        }

        logger.debug("GET key={} → miss WAL index, checking engine", key);
        return engine.get(key);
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