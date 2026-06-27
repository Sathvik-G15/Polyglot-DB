package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link WAL}.
 *
 * <p>Each test gets its own temp directory so WAL files
 * are fully isolated between tests.
 */
class WALTest {

    @TempDir
    Path tempDir;

    private WAL wal;
    private Path walPath;

    /**
     * Open a fresh WAL before each test.
     */
    @BeforeEach
    void setUp() {
        walPath = tempDir.resolve("test.wal");
        wal = new WAL(walPath);
    }

    /**
     * Close the WAL after each test if still open.
     */
    @AfterEach
    void tearDown() {
        if (wal != null) {
            try {
                wal.close();
            } catch (Exception e) {
                // ignore - test may have already closed it
            }
        }
    }

    /**
     * Verify that appended entries can be read back in order.
     */
    @Test
    void testAppendAndReadAll() {
        long seq1 = wal.append(OperationType.PUT, "key1", "value1".getBytes());
        long seq2 = wal.append(OperationType.PUT, "key2", "value2".getBytes());
        wal.sync();

        List<WALEntry> entries = wal.readAll();

        assertEquals(2, entries.size());
        assertEquals(seq1, entries.get(0).sequenceNumber());
        assertEquals("key1", entries.get(0).key());
        assertArrayEquals("value1".getBytes(), entries.get(0).value());
        assertEquals(seq2, entries.get(1).sequenceNumber());
        assertEquals("key2", entries.get(1).key());
    }

    /**
     * Verify that sequence numbers are monotonically increasing.
     */
    @Test
    void testSequenceNumbers() {
        long seq1 = wal.append(OperationType.PUT, "k1", "v1".getBytes());
        long seq2 = wal.append(OperationType.PUT, "k2", "v2".getBytes());
        long seq3 = wal.append(OperationType.PUT, "k3", "v3".getBytes());

        assertEquals(1L, seq1);
        assertEquals(2L, seq2);
        assertEquals(3L, seq3);
        assertEquals(3L, wal.getCurrentSequence());
    }

    /**
     * Verify that entries survive closing and reopening the WAL file.
     * This simulates a clean shutdown followed by restart.
     */
    @Test
    void testPersistenceAcrossRestart() {
        wal.append(OperationType.PUT, "key1", "value1".getBytes());
        wal.append(OperationType.DELETE, "key2", new byte[0]);
        wal.sync();
        wal.close();

        // Reopen
        WAL wal2 = new WAL(walPath);
        List<WALEntry> entries = wal2.readAll();

        assertEquals(2, entries.size());
        assertEquals(OperationType.PUT, entries.get(0).operation());
        assertEquals("key1", entries.get(0).key());
        assertEquals(OperationType.DELETE, entries.get(1).operation());
        assertEquals("key2", entries.get(1).key());

        wal2.close();
    }

    /**
     * Verify that sequence number is correctly restored after reopening.
     */
    @Test
    void testSequenceRestoredAfterRestart() {
        wal.append(OperationType.PUT, "k1", "v1".getBytes());
        wal.append(OperationType.PUT, "k2", "v2".getBytes());
        wal.sync();
        wal.close();

        WAL wal2 = new WAL(walPath);

        // Next append should continue from 3, not restart at 1
        long seq = wal2.append(OperationType.PUT, "k3", "v3".getBytes());
        assertEquals(3L, seq);

        wal2.close();
    }

    /**
     * Verify readFrom returns only entries at or after the given sequence.
     */
    @Test
    void testReadFrom() {
        wal.append(OperationType.PUT, "k1", "v1".getBytes());
        wal.append(OperationType.PUT, "k2", "v2".getBytes());
        wal.append(OperationType.PUT, "k3", "v3".getBytes());
        wal.sync();

        List<WALEntry> entries = wal.readFrom(2L);

        assertEquals(2, entries.size());
        assertEquals("k2", entries.get(0).key());
        assertEquals("k3", entries.get(1).key());
    }

    /**
     * Verify checkpoint is written and read back correctly.
     */
    @Test
    void testCheckpoint() {
        wal.append(OperationType.PUT, "k1", "v1".getBytes());
        wal.append(OperationType.PUT, "k2", "v2".getBytes());
        wal.sync();

        wal.markCheckpoint(2L);

        assertEquals(2L, wal.readCheckpoint());
    }

    /**
     * Verify readCheckpoint returns 0 when no checkpoint exists.
     */
    @Test
    void testCheckpointDefaultsToZero() {
        assertEquals(0L, wal.readCheckpoint());
    }

    /**
     * Verify that appending after close throws WALException.
     */
    @Test
    void testAppendAfterClose() {
        wal.close();

        assertThrows(WALException.class, () ->
            wal.append(OperationType.PUT, "key", "value".getBytes())
        );
    }

    /**
     * Verify that 100 entries all survive a write/read round trip.
     */
    @Test
    void testManyEntries() {
        for (int i = 0; i < 100; i++) {
            wal.append(OperationType.PUT, "key-" + i, ("value-" + i).getBytes());
        }
        wal.sync();

        List<WALEntry> entries = wal.readAll();

        assertEquals(100, entries.size());
        for (int i = 0; i < 100; i++) {
            assertEquals("key-" + i, entries.get(i).key());
            assertArrayEquals(("value-" + i).getBytes(), entries.get(i).value());
        }
    }
}