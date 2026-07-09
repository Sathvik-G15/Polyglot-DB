package com.polyglotdb.core;

/**
 * Core contract that all storage engines must implement.
 *
 * <p>Implementations are responsible for their own thread safety.
 * All methods may throw {@link StorageException} on failure.
 *
 * <p>Typical usage:
 * <pre>{@code
 * StorageEngine engine = new RocksDBEngine(path);
 * engine.put("key", "value".getBytes());
 * byte[] value = engine.get("key");
 * engine.close();
 * }</pre>
 */
public interface StorageEngine {

    /**
     * Store a key-value pair. Overwrites existing value if key exists.
     *
     * @param key   the key, must not be null or empty
     * @param value the value, must not be null
     * @throws StorageException    if the write fails
     * @throws IllegalArgumentException if key is null or empty
     */
    void put(String key, byte[] value) throws StorageException;

    /**
     * Retrieve the value associated with a key.
     *
     * @param key the key to look up, must not be null
     * @return the value bytes, or {@code null} if the key does not exist
     * @throws StorageException if the read fails
     */
    byte[] get(String key) throws StorageException;

    /**
     * Delete a key-value pair. No-op if key does not exist.
     *
     * @param key the key to delete, must not be null
     * @throws StorageException if the delete fails
     */
    void delete(String key) throws StorageException;

    /**
     * Apply a batch of operations atomically or efficiently.
     * 
     * <p>The default implementation simply loops over the batch and calls put/delete.
     * Engines should override this to use native batching mechanisms (e.g. WriteBatch).
     *
     * @param batch the operations to apply
     * @throws StorageException if the batch apply fails
     */
    default void applyBatch(java.util.List<com.polyglotdb.wal.WALEntry> batch) throws StorageException {
        for (com.polyglotdb.wal.WALEntry entry : batch) {
            if (entry.isPut()) {
                put(entry.key(), entry.value());
            } else if (entry.isDelete()) {
                delete(entry.key());
            }
        }
    }

    /**
     * Apply a batch of WAL entries and atomically bump the applied sequence
     * number to the last entry's sequence.
     *
     * <p>Phase 1 implementation calls {@link #applyBatch} and then persists
     * the sequence floor via {@link com.polyglotdb.engine.EnginePersistenceContract#setAppliedSeq(long)}.
     * Engines that override this method must also override {@code appliedSeq()}
     * and {@code setAppliedSeq(long)} to make the bump durable.
     *
     * <p>The default implementation calls {@link #applyBatch} only — engines
     * that implement {@link com.polyglotdb.engine.EnginePersistenceContract}
     * override this to also call {@code applyBatchAndBumpSeq}.
     *
     * @param batch the operations to apply
     * @throws StorageException if the batch apply fails
     */
    default void applyBatchAndBumpSeq(java.util.List<com.polyglotdb.wal.WALEntry> batch) throws StorageException {
        applyBatch(batch);
    }

    /**
     * Shut down the engine and release all resources.
     * After this call, all other methods throw {@link StorageException}.
     *
     * @throws StorageException if shutdown fails
     */
    void close() throws StorageException;

    /**
     * Get the type of this storage engine.
     *
     * @return the engine type, never null
     */
    EngineType getType();

    /**
     * Get a snapshot of current performance metrics.
     * Calling this method is always safe, even under high load.
     *
     * @return current metrics, never null
     */
    EngineMetrics getMetrics();

    /**
     * Check whether this engine is open and operational.
     *
     * @return {@code true} if the engine can serve requests
     */
    boolean isHealthy();

    /**
     * Flush all in-memory data (memtable) to durable storage.
     *
     * <p>After this call returns, all previously acknowledged writes
     * are durable in the storage engine's SST files.
     *
     * <p>This must be called before {@link WALIndex#evictUpToSequence(long)}
     * to ensure the engine has durableated writes before the WAL index
     * releases those entries.
     *
     * @throws StorageException if the flush fails
     */
    void flush() throws StorageException;
}