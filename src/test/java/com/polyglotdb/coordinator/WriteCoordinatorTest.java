package com.polyglotdb.coordinator;

import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALIndex;

/**
 * Tests for {@link WriteCoordinator}.
 *
 * <p>Verifies that writes reach all three components in the correct
 * order and that WAL entries are created with the right operation type.
 */
class WriteCoordinatorTest {

    @TempDir
    Path tempDir;

    private WAL wal;
    private WALIndex walIndex;
    private RocksDBEngine engine;
    private WriteCoordinator coordinator;

    /**
     * Set up all components before each test.
     */
    @BeforeEach
    void setUp() {
        wal = new WAL(tempDir.resolve("wal.log"));
        walIndex = new WALIndex(1000);
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
        coordinator = new WriteCoordinator(wal, walIndex, engine);
    }

    /**
     * Close engine and WAL after each test.
     * WALIndex has no resources to close.
     */
    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) engine.close();
        if (wal != null) {
            try { wal.close(); } catch (Exception e) { /* ignore */ }
        }
    }

    /**
     * Verify put() writes to both WAL index and engine.
     */
    @Test
    void testPut() {
        coordinator.put("key1", "value1".getBytes());

        assertTrue(walIndex.contains("key1"));
        assertArrayEquals("value1".getBytes(), engine.get("key1"));
    }

    /**
     * Verify put() creates a PUT entry in the WAL index with correct value.
     */
    @Test
    void testPutCreatesCorrectWALIndexEntry() {
        coordinator.put("key1", "value1".getBytes());

        var entry = walIndex.get("key1");
        assertTrue(entry.isPresent());
        assertTrue(entry.get().isPut());
        assertArrayEquals("value1".getBytes(), entry.get().value());
    }

    /**
     * Verify delete() removes from engine and adds tombstone to WAL index.
     */
    @Test
    void testDelete() {
        coordinator.put("key1", "value1".getBytes());
        coordinator.delete("key1");

        assertNull(engine.get("key1"));

        var entry = walIndex.get("key1");
        assertTrue(entry.isPresent());
        assertTrue(entry.get().isDelete());
    }

    /**
     * Verify that consecutive put() calls assign strictly increasing
     * sequence numbers.
     */
    @Test
    void testSequenceNumbersIncreasing() {
        coordinator.put("key1", "v1".getBytes());
        coordinator.put("key2", "v2".getBytes());

        long seq1 = walIndex.get("key1").get().sequenceNumber();
        long seq2 = walIndex.get("key2").get().sequenceNumber();

        assertTrue(seq2 > seq1);
    }

    /**
     * Verify 10 keys all written correctly to engine.
     */
    @Test
    void testMultiplePuts() {
        for (int i = 0; i < 10; i++) {
            coordinator.put("key-" + i, ("value-" + i).getBytes());
        }

        for (int i = 0; i < 10; i++) {
            assertArrayEquals(
                ("value-" + i).getBytes(),
                engine.get("key-" + i)
            );
        }
    }

    /**
     * Verify that WAL file contains a PUT entry for every put() call.
     */
    @Test
    void testWALHasEntryForEveryPut() {
        coordinator.put("key1", "v1".getBytes());
        coordinator.put("key2", "v2".getBytes());

        var entries = wal.readAll();
        assertEquals(2, entries.size());
        assertEquals(OperationType.PUT, entries.get(0).operation());
        assertEquals(OperationType.PUT, entries.get(1).operation());
    }

    /**
     * Verify that WAL file contains a DELETE entry after delete() call.
     */
    @Test
    void testWALHasEntryForDelete() {
        coordinator.put("key1", "v1".getBytes());
        coordinator.delete("key1");

        var entries = wal.readAll();
        assertEquals(2, entries.size());
        assertEquals(OperationType.PUT, entries.get(0).operation());
        assertEquals(OperationType.DELETE, entries.get(1).operation());
    }
}