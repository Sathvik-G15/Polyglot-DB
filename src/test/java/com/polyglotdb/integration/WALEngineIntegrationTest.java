package com.polyglotdb.integration;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests verifying WAL, WALIndex, and RocksDBEngine work together.
 *
 * <p>These tests simulate real write and recovery scenarios
 * that span multiple components.
 */
class WALEngineIntegrationTest {

    @TempDir
    Path tempDir;

    private WAL wal;
    private WALIndex walIndex;
    private RocksDBEngine engine;

    /**
     * Set up all three components before each test.
     */
    @BeforeEach
    void setUp() {
        wal = new WAL(tempDir.resolve("wal.log"));
        walIndex = new WALIndex(1000);
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
    }

    /**
     * Close all components after each test.
     */
    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) {
            try { engine.close(); } catch (StorageException e) { /* ignore */ }
        }
        if (wal != null) {
            try { wal.close(); } catch (Exception e) { /* ignore */ }
        }
    }

    /**
     * Verify the correct write order: WAL first, then index, then engine.
     */
    @Test
    void testWriteOrderWALThenIndexThenEngine() throws StorageException {
        String key = "test-key";
        byte[] value = "test-value".getBytes();

        // Step 1 - WAL first
        long seq = wal.append(OperationType.PUT, key, value);
        wal.sync();

        // Step 2 - index
        WALEntry entry = new WALEntry(seq, OperationType.PUT, key, value, System.nanoTime());
        walIndex.put(key, entry);

        // Step 3 - engine
        engine.put(key, value);

        // All three should have the data
        assertTrue(walIndex.get(key).isPresent());
        assertArrayEquals(value, engine.get(key));
    }

    /**
     * Verify WAL index serves a write before it reaches the engine.
     * This is the read-your-writes guarantee.
     */
    @Test
    void testWALIndexServesWriteBeforeEngine() throws StorageException {
        String key = "recent-key";
        byte[] value = "recent-value".getBytes();

        // Write to WAL and index but NOT to engine yet
        long seq = wal.append(OperationType.PUT, key, value);
        wal.sync();
        WALEntry entry = new WALEntry(seq, OperationType.PUT, key, value, System.nanoTime());
        walIndex.put(key, entry);

        // Index has it
        assertTrue(walIndex.get(key).isPresent());
        assertArrayEquals(value, walIndex.get(key).get().value());

        // Engine does not have it yet
        assertNull(engine.get(key));
    }

    /**
     * Verify that WAL entries can be replayed to the engine after a crash.
     * Simulates: write to WAL → crash → restart → replay WAL → engine has data.
     */
    @Test
    void testRecoveryFromWAL() throws StorageException {
        // Write to WAL only - do not write to engine (simulating crash after WAL write)
        wal.append(OperationType.PUT, "key1", "value1".getBytes());
        wal.append(OperationType.PUT, "key2", "value2".getBytes());
        wal.sync();
        wal.close();

        // Simulate restart - open WAL and replay to engine
        WAL recoveryWal = new WAL(tempDir.resolve("wal.log"));
        List<WALEntry> entries = recoveryWal.readAll();

        for (WALEntry entry : entries) {
            if (entry.isPut()) {
                engine.put(entry.key(), entry.value());
            } else if (entry.isDelete()) {
                engine.delete(entry.key());
            }
        }

        // Engine should now have the data
        assertEquals(2, entries.size());
        assertArrayEquals("value1".getBytes(), engine.get("key1"));
        assertArrayEquals("value2".getBytes(), engine.get("key2"));

        recoveryWal.close();
    }

    /**
     * Verify that a DELETE in the WAL is correctly replayed during recovery.
     */
    @Test
    void testRecoveryReplayDelete() throws StorageException {
        // Write put then delete to WAL only
        wal.append(OperationType.PUT, "key1", "value1".getBytes());
        wal.append(OperationType.DELETE, "key1", new byte[0]);
        wal.sync();
        wal.close();

        // Replay
        WAL recoveryWal = new WAL(tempDir.resolve("wal.log"));
        List<WALEntry> entries = recoveryWal.readAll();

        for (WALEntry entry : entries) {
            if (entry.isPut()) {
                engine.put(entry.key(), entry.value());
            } else if (entry.isDelete()) {
                engine.delete(entry.key());
            }
        }

        // Delete should win
        assertNull(engine.get("key1"));

        recoveryWal.close();
    }

    /**
     * Verify that WAL index eviction after engine confirmation
     * does not cause data loss - engine still serves the read.
     */
    @Test
    void testEvictionAfterEngineConfirmation() throws StorageException {
        String key = "key1";
        byte[] value = "value1".getBytes();

        long seq = wal.append(OperationType.PUT, key, value);
        wal.sync();
        WALEntry entry = new WALEntry(seq, OperationType.PUT, key, value, System.nanoTime());
        walIndex.put(key, entry);
        engine.put(key, value);

        // Engine confirmed - safe to evict from index
        walIndex.evictUpToSequence(seq);

        // Index no longer has it
        assertFalse(walIndex.get(key).isPresent());

        // Engine still serves it
        assertArrayEquals(value, engine.get(key));
    }
}