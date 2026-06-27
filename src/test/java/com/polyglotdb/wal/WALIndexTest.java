package com.polyglotdb.wal;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.polyglotdb.core.OperationType;

/**
 * Tests for {@link WALIndex}.
 *
 * <p>Verifies read-your-writes behaviour, sequence-based ordering,
 * and safe eviction.
 */
class WALIndexTest {

    private WALIndex index;

    /**
     * Create a fresh index before each test.
     */
    @BeforeEach
    void setUp() {
        index = new WALIndex(100);
    }

    /**
     * Verify that a put entry can be retrieved by key.
     */
    @Test
    void testPutAndGet() {
        WALEntry entry = new WALEntry(
            1L, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime()
        );

        index.put("key1", entry);
        Optional<WALEntry> retrieved = index.get("key1");

        assertTrue(retrieved.isPresent());
        assertEquals(entry.sequenceNumber(), retrieved.get().sequenceNumber());
        assertArrayEquals(entry.value(), retrieved.get().value());
    }

    /**
     * Verify that get returns empty for a key that was never added.
     */
    @Test
    void testGetNonExistent() {
        Optional<WALEntry> result = index.get("non-existent");
        assertFalse(result.isPresent());
    }

    /**
     * Verify that a newer entry overwrites an older entry for the same key.
     */
    @Test
    void testNewerEntryOverwritesOlder() {
        WALEntry older = new WALEntry(
            1L, OperationType.PUT, "key1", "old".getBytes(), System.nanoTime()
        );
        WALEntry newer = new WALEntry(
            2L, OperationType.PUT, "key1", "new".getBytes(), System.nanoTime()
        );

        index.put("key1", older);
        index.put("key1", newer);

        Optional<WALEntry> result = index.get("key1");
        assertTrue(result.isPresent());
        assertEquals(2L, result.get().sequenceNumber());
        assertArrayEquals("new".getBytes(), result.get().value());
    }

    /**
     * Verify that an older entry does not overwrite a newer entry.
     */
    @Test
    void testOlderEntryDoesNotOverwriteNewer() {
        WALEntry newer = new WALEntry(
            2L, OperationType.PUT, "key1", "new".getBytes(), System.nanoTime()
        );
        WALEntry older = new WALEntry(
            1L, OperationType.PUT, "key1", "old".getBytes(), System.nanoTime()
        );

        index.put("key1", newer);
        index.put("key1", older);

        Optional<WALEntry> result = index.get("key1");
        assertTrue(result.isPresent());
        assertEquals(2L, result.get().sequenceNumber());
        assertArrayEquals("new".getBytes(), result.get().value());
    }

    /**
     * Verify that remove deletes the entry for a key.
     */
    @Test
    void testRemove() {
        WALEntry entry = new WALEntry(
            1L, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime()
        );
        index.put("key1", entry);

        index.remove("key1");

        assertFalse(index.get("key1").isPresent());
        assertFalse(index.contains("key1"));
    }

    /**
     * Verify that size reflects the number of distinct keys.
     */
    @Test
    void testSize() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));
        index.put("key2", new WALEntry(
            2L, OperationType.PUT, "key2", "v2".getBytes(), System.nanoTime()));

        assertEquals(2L, index.size());
    }

    /**
     * Verify that clear removes all entries and resets size to zero.
     */
    @Test
    void testClear() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));
        index.put("key2", new WALEntry(
            2L, OperationType.PUT, "key2", "v2".getBytes(), System.nanoTime()));

        index.clear();

        assertEquals(0L, index.size());
        assertFalse(index.contains("key1"));
        assertFalse(index.contains("key2"));
    }

    /**
     * Verify that evictUpToSequence removes only entries at or below
     * the confirmed sequence number and leaves higher entries intact.
     */
    @Test
    void testEvictUpToSequence() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));
        index.put("key2", new WALEntry(
            2L, OperationType.PUT, "key2", "v2".getBytes(), System.nanoTime()));
        index.put("key3", new WALEntry(
            3L, OperationType.PUT, "key3", "v3".getBytes(), System.nanoTime()));

        index.evictUpToSequence(2L);

        assertFalse(index.get("key1").isPresent()); // seq 1 - evicted
        assertFalse(index.get("key2").isPresent()); // seq 2 - evicted
        assertTrue(index.get("key3").isPresent());  // seq 3 - kept
        assertEquals(1L, index.size());
    }

    /**
     * Verify that evictUpToSequence(0) evicts nothing since
     * all sequence numbers are at least 1.
     */
    @Test
    void testEvictUpToSequenceZeroEvictsNothing() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));

        index.evictUpToSequence(0L);

        assertTrue(index.get("key1").isPresent());
        assertEquals(1L, index.size());
    }

    /**
     * Verify that remove decrements the size counter correctly.
     */
    @Test
    void testSizeAfterRemove() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));
        index.put("key2", new WALEntry(
            2L, OperationType.PUT, "key2", "v2".getBytes(), System.nanoTime()));

        assertEquals(2L, index.size());

        index.remove("key1");

        assertEquals(1L, index.size());
    }

    /**
     * Verify that removing a non-existent key does not affect size.
     */
    @Test
    void testRemoveNonExistentKeyDoesNotAffectSize() {
        index.put("key1", new WALEntry(
            1L, OperationType.PUT, "key1", "v1".getBytes(), System.nanoTime()));

        index.remove("does-not-exist");

        assertEquals(1L, index.size());
    }
}