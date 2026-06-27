package com.polyglotdb;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WAL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link KVStore}.
 *
 * <p>Covers basic operations, persistence across restarts,
 * and crash recovery from WAL.
 */
class KVStoreTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    /**
     * Open a fresh KVStore before each test.
     */
    @BeforeEach
    void setUp() {
        store = new KVStore(tempDir);
    }

    /**
     * Close the store after each test if still open.
     */
    @AfterEach
    void tearDown() {
        if (store != null) {
            store.close();
            store = null;
        }
    }

    /**
     * Verify basic put and get round trip.
     */
    @Test
    void testPutAndGet() {
        store.put("key1", "value1".getBytes());

        assertArrayEquals("value1".getBytes(), store.get("key1"));
    }

    /**
     * Verify get returns null for a key never written.
     */
    @Test
    void testGetNonExistent() {
        assertNull(store.get("non-existent"));
    }

    /**
     * Verify delete removes the key from both index and engine.
     */
    @Test
    void testDelete() {
        store.put("key1", "value1".getBytes());
        assertTrue(store.exists("key1"));

        store.delete("key1");

        assertFalse(store.exists("key1"));
        assertNull(store.get("key1"));
    }

    /**
     * Verify second put overwrites the first value.
     */
    @Test
    void testOverwrite() {
        store.put("key1", "value1".getBytes());
        store.put("key1", "value2".getBytes());

        assertArrayEquals("value2".getBytes(), store.get("key1"));
    }

    /**
     * Verify data survives a clean close and reopen.
     * This confirms RocksDB persistence is working.
     */
    @Test
    void testPersistenceAcrossRestart() {
        store.put("key1", "value1".getBytes());
        store.put("key2", "value2".getBytes());
        store.close();
        store = null;

        KVStore store2 = new KVStore(tempDir);
        try {
            assertArrayEquals("value1".getBytes(), store2.get("key1"));
            assertArrayEquals("value2".getBytes(), store2.get("key2"));
        } finally {
            store2.close();
        }
    }

    /**
     * Verify crash recovery.
     *
     * <p>Writes directly to WAL only - simulates a crash after WAL
     * write but before engine write. Confirms KVStore replays the
     * WAL entry to the engine on next startup.
     */
    @Test
    void testCrashRecovery() throws Exception {
        store.close();
        store = null;

        // Write to WAL only - engine has nothing
        WAL wal = new WAL(tempDir.resolve("wal.log"));
        wal.append(OperationType.PUT, "key1", "value1".getBytes());
        wal.sync();
        wal.close();

        // Recovery should replay WAL entry to engine
        KVStore recovered = new KVStore(tempDir);
        try {
            assertArrayEquals("value1".getBytes(), recovered.get("key1"));
        } finally {
            recovered.close();
        }
    }

    /**
     * Verify null key throws IllegalArgumentException.
     */
    @Test
    void testNullKey() {
        assertThrows(IllegalArgumentException.class, () ->
            store.put(null, "value".getBytes())
        );
    }

    /**
     * Verify empty key throws IllegalArgumentException.
     */
    @Test
    void testEmptyKey() {
        assertThrows(IllegalArgumentException.class, () ->
            store.put("", "value".getBytes())
        );
    }

    /**
     * Verify null value throws IllegalArgumentException.
     */
    @Test
    void testNullValue() {
        assertThrows(IllegalArgumentException.class, () ->
            store.put("key", null)
        );
    }

    /**
     * Verify exists() returns false before write, true after write,
     * and false after delete.
     */
    @Test
    void testExistsLifecycle() {
        assertFalse(store.exists("key1"));

        store.put("key1", "value1".getBytes());
        assertTrue(store.exists("key1"));

        store.delete("key1");
        assertFalse(store.exists("key1"));
    }
}