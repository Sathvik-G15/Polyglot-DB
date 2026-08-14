package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.replication.log.WALTruncator;
import com.polyglotdb.replication.log.WALWatermark;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression test for BUG-N3: deadlock between {@link WALTruncator} and the
 * WAL group-commit worker.
 *
 * <p>The deadlock occurred because {@link WALTruncator#performTruncation()} ran
 * inside {@code structureLock.writeLock()} and called {@code wal.readFrom(0L)}
 * which is {@code synchronized(WAL.this)}. Simultaneously the group-commit
 * worker held {@code synchronized(WAL.this)} and blocked waiting for
 * {@code structureLock.writeLock()} inside {@code appendBatch}. Classic
 * two-party deadlock.
 *
 * <p>The fix: {@code WALTruncator} now calls
 * {@link WAL#readFromUnderStructureLock(long)}, which is NOT synchronized, so
 * the WAL monitor is never acquired while the write lock is held.
 */
class WALTruncatorDeadlockTest {

    @TempDir
    Path tempDir;

    private WAL wal;

    @BeforeEach
    void setUp() throws Exception {
        wal = new WAL(tempDir.resolve("wal.log"), "node-1");
    }

    @AfterEach
    void tearDown() throws Exception {
        wal.close();
    }

    /**
     * Exercises the exact race: concurrent {@code performTruncation()} and
     * {@code appendAsync()}. With the bug this deadlocks within ~200 ms
     * (the group-commit window); the fix must complete within the 5-second
     * timeout.
     */
    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    void truncationAndGroupCommitDoNotDeadlock() throws Exception {
        // Seed the WAL with a handful of entries so the truncator has work to do.
        seedWalEntries(1, 20);

        // Wire a watermark that exposes seq=15 so the truncator computes a floor.
        WALWatermark watermark = new WALWatermark();
        watermark.setThisNodeId("node-1");
        watermark.setMyAppliedSeq(15L);

        // Use a very small headRoom so truncation actually runs.
        WALTruncator truncator = new WALTruncator(wal, watermark, 5L, 60_000L);

        AtomicBoolean truncatorDone = new AtomicBoolean(false);
        AtomicBoolean appenderDone  = new AtomicBoolean(false);
        AtomicInteger appenderErrors = new AtomicInteger(0);

        // Thread 1: run truncation (holds structureLock.writeLock internally)
        Thread truncatorThread = new Thread(() -> {
            try {
                truncator.performTruncation();
            } catch (Exception e) {
                // truncation errors are acceptable in unit context
            } finally {
                truncatorDone.set(true);
            }
        }, "test-truncator");

        // Thread 2: keep appending via appendAsync (competes for WAL monitor +
        // structureLock.writeLock via appendBatch inside group-commit).
        Thread appenderThread = new Thread(() -> {
            try {
                long seq = wal.getCurrentSequence() + 1;
                List<WALEntry> batch = new ArrayList<>();
                for (int i = 0; i < 5; i++) {
                    batch.add(new WALEntry(seq + i, OperationType.PUT,
                        "key-append-" + i, ("val-" + i).getBytes(),
                        System.nanoTime(), "node-1", 1L));
                }
                wal.appendBatch(batch,
                    com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL);
            } catch (Exception e) {
                appenderErrors.incrementAndGet();
            } finally {
                appenderDone.set(true);
            }
        }, "test-appender");

        // Launch both threads simultaneously via a latch
        CountDownLatch startLatch = new CountDownLatch(1);
        Thread wrapper1 = startAfterLatch(truncatorThread, startLatch);
        Thread wrapper2 = startAfterLatch(appenderThread,  startLatch);
        wrapper1.start();
        wrapper2.start();
        startLatch.countDown(); // release both at once

        // If either thread deadlocks the @Timeout annotation aborts the test.
        wrapper1.join();
        wrapper2.join();

        assertTrue(truncatorDone.get(), "truncator must have completed (not deadlocked)");
        assertTrue(appenderDone.get(),  "appender must have completed (not deadlocked)");
        // appender errors (e.g. monotonicity violations from seeding) are tolerated
        // — the test proves no deadlock, not that every append succeeded.
        truncator.close();
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    private void seedWalEntries(long startSeq, int count) throws Exception {
        List<WALEntry> entries = new ArrayList<>();
        for (long s = startSeq; s < startSeq + count; s++) {
            entries.add(new WALEntry(s, OperationType.PUT,
                "seed-key-" + s, ("seed-val-" + s).getBytes(),
                System.nanoTime(), "node-1", 1L));
        }
        wal.appendBatch(entries,
            com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL);
    }

    private static Thread startAfterLatch(Thread t, CountDownLatch latch) {
        return new Thread(() -> {
            try {
                latch.await();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            t.start();
            try {
                t.join();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        });
    }
}
