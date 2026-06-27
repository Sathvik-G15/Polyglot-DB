package com.polyglotdb;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.coordinator.ReadCoordinator;
import com.polyglotdb.coordinator.WriteCoordinator;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;

/**
 * Single-node key-value store.
 *
 * <p>Connects the WAL, WAL index, and storage engine together
 * through the read and write coordinators. Handles crash recovery
 * on startup by replaying unconfirmed WAL entries to the engine.
 *
 * <p>Component layout:
 * <pre>
 * KVStore
 *   ├── WriteCoordinator → WAL → WALIndex → RocksDBEngine
 *   └── ReadCoordinator  → WALIndex → RocksDBEngine
 * </pre>
 *
 * <p>Startup sequence:
 * <ol>
 *   <li>Open WAL file</li>
 *   <li>Open storage engine</li>
 *   <li>Read checkpoint to find last confirmed sequence</li>
 *   <li>Replay WAL entries after checkpoint to engine</li>
 *   <li>Write new checkpoint</li>
 *   <li>Ready to serve requests</li>
 * </ol>
 *
 * <p>Thread safety: not thread-safe. Use external synchronization
 * if multiple threads share one KVStore instance.
 */
public class KVStore implements AutoCloseable {

    private static final Logger logger =
        LoggerFactory.getLogger(KVStore.class);

    private final Path dataDir;
    private final WAL wal;
    private final WALIndex walIndex;
    private final RocksDBEngine engine;
    private final WriteCoordinator writeCoordinator;
    private final ReadCoordinator readCoordinator;

    /**
     * Open or create a KVStore at the given directory.
     *
     * <p>If the directory does not exist it is created.
     * If a previous instance crashed, unconfirmed WAL entries
     * are replayed to bring the engine back to a consistent state.
     *
     * @param dataDir root directory for all data files
     * @throws StorageException if any component fails to initialize
     *                          or recovery fails
     */
    public KVStore(Path dataDir) throws StorageException {
        this.dataDir = dataDir;
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException(
                "Failed to create data directory: " + dataDir, e);
        }

        logger.info("Opening KVStore at: {}", dataDir);

        this.wal = new WAL(dataDir.resolve("wal.log"));
        this.walIndex = new WALIndex(100_000);
        this.engine = new RocksDBEngine(dataDir.resolve("rocksdb"));
        this.writeCoordinator = new WriteCoordinator(wal, walIndex, engine);
        this.readCoordinator = new ReadCoordinator(walIndex, engine);

        recover();
        logger.info("KVStore ready at: {}", dataDir);
    }

    /**
     * Store a key-value pair.
     *
     * <p>The write is durable as soon as this method returns -
     * the entry is fsynced to the WAL before the engine is written.
     *
     * @param key   the key, must not be null or empty
     * @param value the value, must not be null
     * @throws IllegalArgumentException if key is null/empty or value is null
     * @throws StorageException         if the write fails
     */
    public void put(String key, byte[] value) throws StorageException {
        validateKey(key);
        if (value == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }
        writeCoordinator.put(key, value);
    }

    /**
     * Retrieve the value for a key.
     *
     * <p>Checks the WAL index before the engine to guarantee
     * read-your-writes consistency.
     *
     * @param key the key to look up, must not be null or empty
     * @return the value bytes, or {@code null} if the key does not exist
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException         if the read fails
     */
    public byte[] get(String key) throws StorageException {
        validateKey(key);
        return readCoordinator.get(key);
    }

    /**
     * Delete a key-value pair.
     *
     * <p>No-op if the key does not exist.
     * Writes a tombstone to the WAL index immediately so subsequent
     * reads return null before the engine applies the delete.
     *
     * @param key the key to delete, must not be null or empty
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException         if the delete fails
     */
    public void delete(String key) throws StorageException {
        validateKey(key);
        writeCoordinator.delete(key);
    }

    /**
     * Check whether a key exists and has not been deleted.
     *
     * @param key the key to check, must not be null or empty
     * @return {@code true} if the key exists and is not deleted
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException         if the check fails
     */
    public boolean exists(String key) throws StorageException {
        validateKey(key);
        return readCoordinator.exists(key);
    }

    /**
     * Replay unconfirmed WAL entries to the storage engine on startup.
     *
     * <p>Reads the last checkpoint sequence number from disk.
     * Replays only entries after that sequence number so already-applied
     * entries are not written twice. Writes a new checkpoint after
     * replay completes so the next startup skips these entries.
     *
     * <p>Replaying an already-applied entry is safe because:
     * <ul>
     *   <li>PUT is idempotent - overwrites with the same value</li>
     *   <li>DELETE is idempotent - deleting a missing key is a no-op</li>
     * </ul>
     *
     * @throws StorageException if any entry fails to replay
     */
    private void recover() throws StorageException {
        long checkpointSeq = wal.readCheckpoint();
        logger.info("Starting recovery from seq: {}", checkpointSeq);

        List<WALEntry> entries = wal.readFrom(checkpointSeq + 1);
        logger.info("Found {} entries to replay", entries.size());

        int replayed = 0;
        for (WALEntry entry : entries) {
            try {
                if (entry.isPut()) {
                    engine.put(entry.key(), entry.value());
                } else if (entry.isDelete()) {
                    engine.delete(entry.key());
                }
                replayed++;
            } catch (Exception e) {
                logger.error("Failed to replay entry seq={} key={}",
                    entry.sequenceNumber(), entry.key(), e);
                throw new StorageException(
                    "Recovery failed at seq=" + entry.sequenceNumber(), e);
            }
        }

        if (!entries.isEmpty()) {
            long lastSeq = entries.get(entries.size() - 1).sequenceNumber();
            wal.markCheckpoint(lastSeq);
            logger.info("Recovery complete: replayed={} checkpoint={}",
                replayed, lastSeq);
        } else {
            logger.info("Recovery complete: nothing to replay");
        }
    }

    /**
     * Validate that a key is not null or empty.
     *
     * @param key the key to validate
     * @throws IllegalArgumentException if the key is null or empty
     */
    private void validateKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Key cannot be null or empty");
        }
    }

    /**
     * Close all components and flush pending writes to disk.
     *
     * <p>Closes in this order:
     * <ol>
     *   <li>Storage engine - flushes memtable to disk</li>
     *   <li>WAL - fsyncs and closes file channel</li>
     * </ol>
     *
     * <p>WALIndex has no resources to close.
     * Safe to call multiple times.
     */
    @Override
    public void close() {
        logger.info("Closing KVStore at: {}", dataDir);
        try {
            if (engine.isHealthy()) engine.close();
        } catch (Exception e) {
            logger.error("Error closing engine", e);
        }
        try {
            wal.close();
        } catch (Exception e) {
            logger.error("Error closing WAL", e);
        }
        logger.info("KVStore closed");
    }
}