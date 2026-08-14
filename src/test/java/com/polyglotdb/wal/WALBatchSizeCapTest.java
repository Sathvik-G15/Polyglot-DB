package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the WAL batch-size hard cap (PR-5, finding P1.1).
 *
 * <p>Before this change, a single 100+ MiB entry would silently OOM the
 * producer heap during {@code WALSerializer.serializeBatch}; the peer
 * would only see the failure when {@code BinaryMessage.validateFrame}
 * rejected the frame on the receiving side. PR-5 enforces the producer-
 * side cap so the failure happens well-formed in the same process.
 *
 * <p>The cap is the same value {@link WAL} already uses on the receive
 * loop, {@code MAX_BATCH_SIZE = 100 * 1024 * 1024}.
 */
class WALBatchSizeCapTest {

    @TempDir
    Path tempDir;

    @Test
    void modestBatchIsAccepted() throws Exception {
        Path walPath = tempDir.resolve("cap-ok.wal");
        try (WAL wal = new WAL(walPath)) {
            // 50 entries of 100 KiB each — well under the cap.
            byte[] payload = new byte[100 * 1024];
            for (int i = 0; i < 50; i++) {
                wal.append(OperationType.PUT, "k-" + i, payload);
            }
            wal.sync();
            assertEquals(50L, wal.getCurrentSequence());
        }
    }

    @Test
    void oversizedSingleEntryIsRejected() {
        Path walPath = tempDir.resolve("cap-bad.wal");
        try (WAL wal = new WAL(walPath)) {
            // One entry just past 100 MiB — must throw.
            // We avoid allocating the full 100 MiB until we have to; use
            // a List<WALEntry> directly so we can prove the cap triggers.
            byte[] tooBig = new byte[(100 * 1024 * 1024) + 1];
            List<com.polyglotdb.wal.WALEntry> oneEntry = new ArrayList<>();
            oneEntry.add(new com.polyglotdb.wal.WALEntry(
                1L, OperationType.PUT, "k", tooBig,
                System.nanoTime()));
            WALException re = assertThrows(WALException.class,
                    () -> wal.appendBatch(oneEntry));
            assertTrue(re.getMessage().toLowerCase().contains("too large")
                            || re.getMessage().toLowerCase().contains("cap"),
                    "exception must explain the batch cap; got: " + re.getMessage());
        }
    }
}
