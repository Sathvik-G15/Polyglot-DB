package com.polyglotdb.replication.log;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link WALTruncator} + {@link WAL} lock cooperation (PR-3).
 *
 * <p>Before the fix, {@code performTruncation} read the WAL cache and
 * wrote a new tmp file on separate threads — a concurrent
 * {@code WAL.appendBatch} could lose entries in the gap. PR-3 serialises
 * the whole truncation pass through {@link WAL#runUnderTruncateLock}.
 *
 * <p>These tests do NOT start the periodic scheduler; the appender-side
 * test asserts cache invariants under manual truncation passes driven
 * inline.
 */
@Timeout(value = 30, unit = java.util.concurrent.TimeUnit.SECONDS)
class WALTruncatorLockCooperationTest {

    @TempDir
    Path tempDir;

    @Test
    void concurrentAppendAndTruncateIsSafe() throws Exception {
        Path walPath = tempDir.resolve("trunc-coop.wal");
        WAL wal = new WAL(walPath);

        // Seed with 50 entries so the truncator has work to do.
        for (int i = 1; i <= 50; i++) {
            wal.append(OperationType.PUT, "key-" + i, ("v-" + i).getBytes());
        }
        wal.sync();

        WALWatermark watermark = new WALWatermark();
        watermark.setMyAppliedSeq(50);

        // Manual-mode truncator: drive performTruncation directly.
        WALTruncator truncator = new WALTruncator(wal, watermark,
                1L /* HEAD_ROOM */, 50L);

        try {
            int writes = 80;
            CountDownLatch appenderDone = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread appender = new Thread(() -> {
                try {
                    for (int i = 51; i <= 50 + writes; i++) {
                        wal.append(OperationType.PUT,
                                "key-" + i, ("v-" + i).getBytes());
                    }
                    wal.sync();
                } catch (Throwable t) {
                    failure.set(t);
                } finally {
                    appenderDone.countDown();
                }
            }, "test-concurrent-appender");
            appender.start();

            // Drive a few manual truncation passes concurrently.
            for (int i = 0; i < 6; i++) {
                Thread.sleep(40);
                truncator.performTruncation();
            }

            assertTrue(appenderDone.await(15, java.util.concurrent.TimeUnit.SECONDS),
                    "appender did not finish in time");
            assertNull(failure.get(), "appender thread failure: " + failure);

            truncator.performTruncation();

            var entries = wal.readFrom(0L);
            AtomicLong maxSeq = new AtomicLong();
            for (WALEntry e : entries) {
                if (e.sequenceNumber() > maxSeq.get()) {
                    maxSeq.set(e.sequenceNumber());
                }
            }
            assertEquals(50 + writes, (int) maxSeq.get(),
                    "all appender entries must remain in the WAL cache "
                            + "after concurrent truncation passes");
        } finally {
            truncator.close();
            wal.close();
        }
    }
}
