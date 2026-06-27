package com.polyglotdb.coordinator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALException;
import com.polyglotdb.wal.WALIndex;

/**
 * Coordinates write operations across the WAL, WAL index, and storage engine.
 *
 * <p>Every write follows this exact order:
 * <ol>
 *   <li>Append to WAL file</li>
 *   <li>fsync WAL to disk</li>
 *   <li>Add to WAL index for read-your-writes</li>
 *   <li>Write to storage engine</li>
 * </ol>
 *
 * <p>If a crash happens after step 2 but before step 4, the WAL
 * entry exists on disk and will be replayed on next startup.
 * This guarantees no acknowledged write is ever lost.
 *
 * <p>Thread safety: depends on the thread safety of the
 * injected WAL, WALIndex, and StorageEngine.
 */
public class WriteCoordinator {

    private static final Logger logger =
        LoggerFactory.getLogger(WriteCoordinator.class);

    private final WAL wal;
    private final WALIndex walIndex;
    private final StorageEngine engine;

    /**
     * Create a new WriteCoordinator.
     *
     * @param wal      the write-ahead log for durability
     * @param walIndex the in-memory index for read-your-writes
     * @param engine   the storage engine to write to
     */
    public WriteCoordinator(WAL wal, WALIndex walIndex, StorageEngine engine) {
        this.wal = wal;
        this.walIndex = walIndex;
        this.engine = engine;
    }

    /**
     * Execute a PUT operation in the correct order.
     *
     * <p>Order: WAL append → WAL sync → WAL index → engine
     *
     * @param key   the key to write, must not be null or empty
     * @param value the value to write, must not be null
     * @throws StorageException if any step fails
     */
    public void put(String key, byte[] value) throws StorageException {
        try {
            // Step 1 - WAL append
            long seq = wal.append(OperationType.PUT, key, value);

            // Step 2 - fsync
            wal.sync();

            // Step 3 - WAL index for read-your-writes
            WALEntry entry = new WALEntry(
                seq,
                OperationType.PUT,
                key,
                value,
                System.nanoTime()
            );
            walIndex.put(key, entry);

            // Step 4 - storage engine
            engine.put(key, value);

            logger.debug("PUT key={} seq={}", key, seq);

        } catch (WALException e) {
            throw new StorageException("PUT failed for key: " + key, e);
        }
    }

    /**
     * Execute a DELETE operation in the correct order.
     *
     * <p>A tombstone entry is written to the WAL index so that
     * reads immediately after this call return null, even before
     * the engine has applied the delete.
     *
     * <p>Order: WAL append → WAL sync → WAL index tombstone → engine
     *
     * @param key the key to delete, must not be null or empty
     * @throws StorageException if any step fails
     */
    public void delete(String key) throws StorageException {
        try {
            // Step 1 - WAL append
            long seq = wal.append(OperationType.DELETE, key, new byte[0]);

            // Step 2 - fsync
            wal.sync();

            // Step 3 - WAL index tombstone
            WALEntry tombstone = new WALEntry(
                seq,
                OperationType.DELETE,
                key,
                new byte[0],
                System.nanoTime()
            );
            walIndex.put(key, tombstone);

            // Step 4 - storage engine
            engine.delete(key);

            logger.debug("DELETE key={} seq={}", key, seq);

        } catch (WALException e) {
            throw new StorageException("DELETE failed for key: " + key, e);
        }
    }
}