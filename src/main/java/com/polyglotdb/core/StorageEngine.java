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
}