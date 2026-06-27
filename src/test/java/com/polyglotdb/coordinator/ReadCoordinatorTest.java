package com.polyglotdb.coordinator;

import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;

/**
 * Tests for {@link ReadCoordinator}.
 *
 * <p>Verifies read-your-writes consistency, tombstone handling,
 * and correct fallthrough to the storage engine.
 */
class ReadCoordinatorTest {

    @TempDir
    Path tempDir;

    private WALIndex walIndex;
    private RocksDBEngine engine;
    private ReadCoordinator coordinator;

    /**
     * Set up components before each test.
     * WALIndex has no resources to close so no teardown needed for it.
     */
    @BeforeEach
    void setUp() {
        walIndex = new WALIndex(1000);
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
        coordinator = new ReadCoordinator(walIndex, engine);
    }

    /**
     * Close engine after each test if still open.
     */
    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) engine.close();
    }

    /**
     * Verify that a value in the engine is returned when not in WAL index.
     */
    @Test
    void testReadFromEngine() {
        engine.put("key1", "value1".getBytes());

        byte[] result = coordinator.get("key1");

        assertArrayEquals("value1".getBytes(), result);
    }

    /**
     * Verify that a value in the WAL index is returned without hitting engine.
     */
    @Test
    void testReadFromWALIndex() {
        WALEntry entry = new WALEntry(
            1L, OperationType.PUT, "key1", "wal-value".getBytes(), System.nanoTime()
        );
        walIndex.put("key1", entry);

        byte[] result = coordinator.get("key1");

        assertArrayEquals("wal-value".getBytes(), result);
    }

    /**
     * Verify WAL index value wins over engine value for the same key.
     * This is the read-your-writes guarantee.
     */
    @Test
    void testWALIndexOverridesEngine() {
        engine.put("key1", "old-value".getBytes());

        WALEntry entry = new WALEntry(
            2L, OperationType.PUT, "key1", "new-value".getBytes(), System.nanoTime()
        );
        walIndex.put("key1", entry);

        byte[] result = coordinator.get("key1");

        assertArrayEquals("new-value".getBytes(), result);
    }

    /**
     * Verify that a DELETE tombstone in WAL index returns null
     * even when the engine still has the old value.
     */
    @Test
    void testTombstoneInWALIndex() {
        engine.put("key1", "value1".getBytes());

        WALEntry tombstone = new WALEntry(
            2L, OperationType.DELETE, "key1", new byte[0], System.nanoTime()
        );
        walIndex.put("key1", tombstone);

        byte[] result = coordinator.get("key1");

        assertNull(result);
        assertFalse(coordinator.exists("key1"));
    }

    /**
     * Verify null is returned for a key that was never written.
     */
    @Test
    void testNonExistentKey() {
        assertNull(coordinator.get("non-existent"));
        assertFalse(coordinator.exists("non-existent"));
    }

    /**
     * Verify exists() returns true when value is in engine only.
     */
    @Test
    void testExistsInEngineOnly() {
        engine.put("key1", "value1".getBytes());

        assertTrue(coordinator.exists("key1"));
    }

    /**
     * Verify exists() returns true when value is in WAL index only.
     */
    @Test
    void testExistsInWALIndexOnly() {
        WALEntry entry = new WALEntry(
            1L, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime()
        );
        walIndex.put("key1", entry);

        assertTrue(coordinator.exists("key1"));
    }
}