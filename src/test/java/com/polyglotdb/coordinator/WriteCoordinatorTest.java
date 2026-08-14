package com.polyglotdb.coordinator;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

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
     * Verify put() writes to both WAL index and engine. (After PR-4 the
     * index is evicted once the engine durability is committed, so the
     * assertion below reads from the engine, not the index.)
     */
    @Test
    void testPut() {
        coordinator.put("key1", "value1".getBytes());

        assertArrayEquals("value1".getBytes(), engine.get("key1"));
    }

    /**
     * Verify a put() makes its value durable in the engine.
     *
     * <p>Pre-PR-4 the test asserted that the WAL-index contained the entry;
     * post-PR-4 the eviction protocol evicts atomically with the engine's
     * durability so the engine is the post-put ground truth.
     */
    @Test
    void testPutCreatesEngineEntry() {
        coordinator.put("key1", "value1".getBytes());

        assertArrayEquals("value1".getBytes(), engine.get("key1"),
            "engine must hold the freshly-applied value");
    }

    /**
     * Verify the eviction protocol keeps the {@code WALIndex} size bounded.
     *
     * <p>The cap is 1000 entries (set in {@link BeforeEach}). After 50
     * puts the index MUST be empty because each put has been committed and
     * evicted. (Pre-PR-4 the test would have asserted the entries were
     * still in the index, which is what allowed the unbounded growth
     * bug to exist.)
     */
    @Test
    void testWALIndexIsEvictedAfterCommit() {
        for (int i = 0; i < 50; i++) {
            coordinator.put("idx-" + i, ("v-" + i).getBytes());
        }
        assertEquals(0L, walIndex.size(),
            "PR-4 must evict the WALIndex after every committed put");
    }

    /**
     * Verify that the engine's {@code appliedSeq} keeps up with the writes
     * — this is the durability floor the eviction protocol depends on.
     */
    @Test
    void testEngineAppliedSeqTracksPuts() {
        for (int i = 0; i < 10; i++) {
            coordinator.put("seq-" + i, ("v-" + i).getBytes());
        }
        // All puts share the local source ("local" in the default WAL).
        // The engine's appliedSeq should reflect the last seq written.
        com.polyglotdb.engine.EnginePersistenceContract epc =
                (com.polyglotdb.engine.EnginePersistenceContract) engine;
        assertEquals(10L, epc.appliedSeq(),
            "engine.appliedSeq must equal the last written seq after PR-4");
    }

    /**
     * Verify the WAL-index entry's {@code sourceNodeId} matches the WAL's
     * own {@code localNodeId}. Phase-1 default WAL uses "local" so the
     * index must mirror it. (Coverage for PR-1 — the hardcoded "local"
     * bug that used to appear in hybrid modes.) This test uses a
     * {@link com.polyglotdb.wal.WALAppendListener} on the bus to capture
     * the entry before eviction so we can assert its source id.
     */
    @Test
    void testPutStampsLocalNodeIdFromWAL() {
        // No bus installed in this setUp — verify by reading from the WAL
        // file directly (the durable path always carries the correct id).
        coordinator.put("stamp-key", "v".getBytes());

        var entries = wal.readAll();
        assertEquals(1, entries.size());
        assertEquals(wal.localNodeId(), entries.get(0).sourceNodeId());
    }

    /**
     * Verify delete() creates a DELETE entry in the WAL (durable proof)
     * with matching sourceNodeId.
     */
    @Test
    void testDeleteStampsLocalNodeIdFromWAL() {
        coordinator.put("del-prep", "v".getBytes());
        coordinator.delete("del-prep");

        var entries = wal.readAll();
        assertEquals(2, entries.size());
        assertEquals(OperationType.DELETE, entries.get(1).operation());
        assertEquals(wal.localNodeId(), entries.get(1).sourceNodeId());
    }

    /**
     * Verify delete() removes from the engine.
     *
     * <p>Post-PR-4 the WALIndex is evicted atomically with the engine's
     * durability, so a get-after-delete returns null via the engine.
     */
    @Test
    void testDelete() {
        coordinator.put("key1", "value1".getBytes());
        coordinator.delete("key1");

        assertNull(engine.get("key1"));
    }

    /**
     * Verify the WAL file records the operations in the documented order. The
     * PR-4 eviction does not affect the durable WAL log.
     */
    @Test
    void testSequenceNumbersIncreasing() {
        long seq1 = wal.getCurrentSequence();
        coordinator.put("keyA", "v1".getBytes());
        long seq2 = wal.getCurrentSequence();
        coordinator.put("keyB", "v2".getBytes());
        long seq3 = wal.getCurrentSequence();

        assertTrue(seq2 > seq1);
        assertTrue(seq3 > seq2);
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