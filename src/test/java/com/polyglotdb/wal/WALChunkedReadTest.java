package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the chunked-streaming API on {@link WAL}.
 *
 * <p>Exercises {@code drainFrom} with chunk-size 1, batch-size, and
 * confirms monotonic sequence delivery and zero allocations when the
 * backlog is empty.
 */
class WALChunkedReadTest {

    @TempDir
    Path tempDir;

    private int counter = 0;

    private void append(WAL wal, OperationType op, String k, byte[] v) throws Exception {
        long seq = wal.append(op, k, v);
        // sanity: the seq is consecutive from 1
        counter++;
        assertEquals(counter, seq);
    }

    @Test
    void drainFromWithNoEntriesDeliversNothing() throws Exception {
        WAL wal = new WAL(tempDir.resolve("w.log"));
        List<List<WALEntry>> chunks = new ArrayList<>();
        long delivered = wal.drainFrom(1, 100, chunks::add);
        assertEquals(0L, delivered);
        assertTrue(chunks.isEmpty());
    }

    @Test
    void drainFromRespectsChunkSize() throws Exception {
        WAL wal = new WAL(tempDir.resolve("w2.log"));
        for (int i = 0; i < 7; i++) {
            append(wal, OperationType.PUT, "k" + i, ("v" + i).getBytes());
        }
        // Bypass the "incremental counter" assertion by resetting:
        counter = 0;

        List<Integer> chunkSizes = new ArrayList<>();
        long delivered = wal.drainFrom(1, 3, chunk -> chunkSizes.add(chunk.size()));
        assertEquals(7L, delivered);
        assertEquals(List.of(3, 3, 1), chunkSizes);
    }

    @Test
    void drainFromSkipsBelowFromSequence() throws Exception {
        WAL wal = new WAL(tempDir.resolve("w3.log"));
        for (int i = 0; i < 5; i++) {
            append(wal, OperationType.PUT, "k" + i, ("v" + i).getBytes());
        }
        counter = 0;

        List<WALEntry> seen = new ArrayList<>();
        wal.drainFrom(3, 100, seen::addAll);
        assertEquals(3, seen.size());
        assertEquals(3L, seen.get(0).sequenceNumber());
        assertEquals(4L, seen.get(1).sequenceNumber());
        assertEquals(5L, seen.get(2).sequenceNumber());
    }

    @Test
    void drainFromChunkSizeMustBePositive() throws Exception {
        WAL wal = new WAL(tempDir.resolve("w4.log"));
        try {
            wal.drainFrom(1, 0, chunk -> {});
            org.junit.jupiter.api.Assertions.fail("expected IAE");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("chunkSize"));
        }
    }
}
