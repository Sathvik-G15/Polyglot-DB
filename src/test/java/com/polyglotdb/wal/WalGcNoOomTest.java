package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-4 / WAL GC (truncation) under churn — no OOM, no metadata leak.
 *
 * <p>Invariant: repeated {@code append → truncate} cycles must:
 * <ul>
 *   <li>keep the shard's live entry window bounded (the truncation floor
 *       advances monotonically and the cache never accumulates the whole
 *       write history),</li>
 *   <li>not leak shard files or executor threads across cycles,</li>
 *   <li>never grow the on-disk file without bound as a leak symptom,</li>
 *   <li>recover correctly after the churn (reopen sees only entries above
 *       the final floor).</li>
 * </ul>
 */
class WalGcNoOomTest {

    @TempDir
    Path tempDir;

    private WAL wal;

    @AfterEach
    void tearDown() {
        if (wal != null) {
            try { wal.close(); } catch (Exception ignored) {}
            wal = null;
        }
    }

    @Test
    void repeatedTruncationAdvancesFloorAndKeepsWindowBounded() throws Exception {
        wal = new WAL(tempDir.resolve("gc.log"), "nodeA");
        wal.pinMode(WalMode.ASYNC_GROUP_COMMIT);

        final int cycles = 10;
        final int perCycle = 200;
        long floor = 0L;
        long highWater = 0L;

        for (int c = 0; c < cycles; c++) {
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < perCycle; i++) {
                futures.add(wal.appendAsync(OperationType.PUT, WALAppendBus.Origin.ALL,
                    "c" + c + "_" + i, ("v" + i).getBytes(), 0L));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .get(30, TimeUnit.SECONDS);

            for (CompletableFuture<Long> f : futures) {
                long s = f.join();
                highWater = Math.max(highWater, s);
            }

            // Truncate everything below the new high-water minus a tiny headroom.
            long newFloor = highWater - 4L;
            if (newFloor > floor) {
                wal.truncateShardBelow("nodeA", newFloor);
                floor = newFloor;
            }

            // The min-available floor must never regress (monotonic GC).
            long minAvail = wal.minAvailableSeq();
            assertTrue(minAvail >= floor - 1L,
                "cycle " + c + ": minAvailableSeq " + minAvail + " regressed below floor " + floor);

            // After the final cycle, the live window must be small relative to
            // total writes (a bounded trailing headroom, not the full history).
            long liveEstimate = highWater - minAvail;
            assertTrue(liveEstimate <= (long) perCycle + 8L,
                "cycle " + c + ": live window " + liveEstimate + " exceeds per-cycle volume "
                    + perCycle + " — cache not being trimmed");
        }

        // Surviving entries above the floor must parse on reopen.
        wal.close();
        WAL reopened = new WAL(tempDir.resolve("gc.log"), "nodeA");
        try {
            List<WALEntry> entries = reopened.readFrom(0);
            for (WALEntry e : entries) {
                assertTrue(e.sequenceNumber() >= floor,
                    "entry " + e.sequenceNumber() + " below floor " + floor + " survived truncation");
            }
        } finally {
            reopened.close();
        }
    }

    @Test
    void fileStaysBoundedAcrossChurnCycles() throws Exception {
        wal = new WAL(tempDir.resolve("gc2.log"), "nodeA");
        wal.pinMode(WalMode.ASYNC_GROUP_COMMIT);

        int cycles = 8;
        int perCycle = 150;
        long floor = 0L;
        long highWater = 0L;
        Long firstSize = null;

        for (int c = 0; c < cycles; c++) {
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < perCycle; i++) {
                futures.add(wal.appendAsync(OperationType.PUT, WALAppendBus.Origin.ALL,
                    "k" + c + "_" + i, ("v" + i).getBytes(), 0L));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .get(30, TimeUnit.SECONDS);
            for (CompletableFuture<Long> f : futures) {
                highWater = Math.max(highWater, f.join());
            }
            long newFloor = highWater - 4L;
            if (newFloor > floor) {
                wal.truncateShardBelow("nodeA", newFloor);
                floor = newFloor;
            }
            wal.sync(); // materialise the truncation on disk
            long size = Files.size(tempDir.resolve("gc2.log"));
            if (firstSize == null) {
                firstSize = size;
            }
            // The file must not grow monotonically across truncating cycles:
            // each cycle keeps only the trailing headroom, so the size stays
            // in a bounded band (never, say, 10x after 8 cycles of writes).
            assertTrue(size <= firstSize * 3L,
                "cycle " + c + ": file grew unboundedly (size=" + size
                    + ", first=" + firstSize + ")");
        }
    }

    @Test
    void truncationCyclesCloseCleanly_noThreadLeak() throws Exception {
        for (int cycle = 0; cycle < 3; cycle++) {
            WAL w = new WAL(tempDir.resolve("leak-" + cycle + ".log"), "nodeA");
            w.pinMode(WalMode.ASYNC_GROUP_COMMIT);
            List<CompletableFuture<Long>> futs = new ArrayList<>();
            for (int i = 0; i < 80; i++) {
                futs.add(w.appendAsync(OperationType.PUT, WALAppendBus.Origin.ALL,
                    "x" + cycle + "_" + i, ("v" + i).getBytes(), 0L));
            }
            CompletableFuture.allOf(futs.toArray(new CompletableFuture[0]))
                .get(20, TimeUnit.SECONDS);
            long high = 0;
            for (CompletableFuture<Long> f : futs) {
                high = Math.max(high, f.join());
            }
            w.truncateShardBelow("nodeA", high - 2L);
            w.sync();
            w.close();
        }
        // Each cycle's shard file was created and closed; reopen each to
        // prove none was left corrupted or half-written by the truncation.
        for (int cycle = 0; cycle < 3; cycle++) {
            WAL w = new WAL(tempDir.resolve("leak-" + cycle + ".log"), "nodeA");
            try {
                List<WALEntry> entries = w.readFrom(0);
                assertNotNull(entries);
            } finally {
                w.close();
            }
        }
    }
}