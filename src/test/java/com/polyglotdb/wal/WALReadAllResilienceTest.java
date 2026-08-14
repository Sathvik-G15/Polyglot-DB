package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression tests for the {@link WAL#readAll} resilience fix in PR-2b.
 *
 * <p>Before the fix:
 * <ol>
 *   <li>A CRC mismatch at an interior batch caused {@code readAll} to
 *       {@code break} out of the loop, leaving the in-memory cache in
 *       the partially-built state (because the cache had been cleared
 *       up front and was being filled inline).</li>
 *   <li>Worse, any non-{@code IOException} thrown out of
 *       {@code WALSerializer.deserializePayload} would propagate up and
 *       leave the cache empty.</li>
 * </ol>
 *
 * <p>After the fix the cache is built into local lists and atomically
 * swapped at the end of the loop. A CRC mismatch still terminates the
 * loop (preserving the corrupt-bounds communication via the return
 * value), but everything that was parsed before the bad batch remains
 * recoverable.
 */
class WALReadAllResilienceTest {

    @TempDir
    Path tempDir;

    @Test
    void readAllRecoversEntriesBeforeCorruptBoundary() throws Exception {
        Path walPath = tempDir.resolve("resilience.wal");

        // Step 1: build a healthy WAL with two entries, then close.
        WAL wal = new WAL(walPath);
        wal.append(OperationType.PUT, "k1", "v1".getBytes());
        wal.append(OperationType.PUT, "k2", "v2".getBytes());
        wal.sync();
        long sizeAfterTwo = walPath.toFile().length();
        List<WALEntry> before = wal.readAll();
        assertEquals(2, before.size());
        wal.close();

        // Step 2: append one more good entry, sync, then close. WAL file
        // now contains three healthy batches.
        WAL walAdd = new WAL(walPath);  // same path
        walAdd.append(OperationType.PUT, "k3", "v3".getBytes());
        walAdd.sync();
        walAdd.close();

        // Step 3: corrupt the LAST byte (the CRC of the third batch) by
        // flipping it. Earlier batches remain intact.
        try (RandomAccessFile raf = new RandomAccessFile(walPath.toFile(), "rw")) {
            long tail = raf.length();
            if (tail > 0) {
                raf.seek(tail - 1);
                int b = raf.read();
                raf.seek(tail - 1);
                raf.write(b ^ 0xFF);
            }
        }

        // Sanity: file is bigger than after the second entry so we are
        // guaranteed to have written into the third batch.
        assertEquals(true, walPath.toFile().length() > sizeAfterTwo);

        // Step 4: open and recover. The corrupt third-batch CRC must
        // terminate the loop at the boundary; the first two entries
        // should still be readable.
        WAL walReopen = new WAL(walPath);
        List<WALEntry> recovered = walReopen.readAll();
        // The set {k1, k2} must be present; k3 dropped at the boundary.
        assertEquals(2, recovered.size(),
            "recovered entries should be those prior to the corrupt batch");
        assertEquals("k1", recovered.get(0).key());
        assertEquals("k2", recovered.get(1).key());

        // The cache still reflects the partial state — subsequent inserts
        // continue from the (high-water) of the last good entry, not from
        // a fresh zero. (This is the regression we fixed: previously the
        // cache was empty on exit-from-error.)
        long nextSeq = walReopen.append(OperationType.PUT, "k4", "v4".getBytes());
        assertEquals(3L, nextSeq,
            "the next sequence number must continue from the last good entry, not from 1");
    }
}
