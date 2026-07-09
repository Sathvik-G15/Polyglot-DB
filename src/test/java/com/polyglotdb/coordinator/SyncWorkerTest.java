package com.polyglotdb.coordinator;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.testutil.FailingStorageEngine;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link SyncWorker}.
 *
 * <p>Verifies that the sync worker correctly applies WAL entries
 * from the queue to the target storage engine.
 */
class SyncWorkerTest {

    @TempDir
    Path tempDir;

    private BlockingQueue<WALEntry> queue;
    private RocksDBEngine targetEngine;
    private SyncWorker worker;
    private Thread workerThread;

    @BeforeEach
    void setUp() {
        queue = new LinkedBlockingQueue<>();
        targetEngine = new RocksDBEngine(tempDir.resolve("target-engine"));
        worker = new SyncWorker("test-sync", queue, targetEngine);
        workerThread = new Thread(worker, "test-sync-worker");
        workerThread.start();
    }

    @AfterEach
    void tearDown() {
        if (worker != null) {
            worker.stop();
        }
        if (workerThread != null) {
            try {
                workerThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (targetEngine != null && targetEngine.isHealthy()) {
            targetEngine.close();
        }
    }

    @Test
    void testSyncPutEntry() throws Exception {
        WALEntry entry = new WALEntry(
                1L, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime()
        );

        queue.put(entry);

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertEquals(1, worker.getSyncedCount());
                    assertEquals(1L, worker.getLastSyncedSequence());
                });
        assertArrayEquals("value1".getBytes(), targetEngine.get("key1"));
    }

    @Test
    void testSyncDeleteEntry() throws Exception {
        // First put a value
        targetEngine.put("key1", "value1".getBytes());
        assertArrayEquals("value1".getBytes(), targetEngine.get("key1"));

        // Then queue a delete
        WALEntry deleteEntry = new WALEntry(
                2L, OperationType.DELETE, "key1", new byte[0], System.nanoTime()
        );
        queue.put(deleteEntry);

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertEquals(1, worker.getSyncedCount());
                    assertEquals(2L, worker.getLastSyncedSequence());
                    assertNull(targetEngine.get("key1"));
                });
    }

    @Test
    void testSyncMultipleEntries() throws Exception {
        for (int i = 1; i <= 10; i++) {
            WALEntry entry = new WALEntry(
                    (long) i,
                    OperationType.PUT,
                    "key-" + i,
                    ("value-" + i).getBytes(),
                    System.nanoTime()
            );
            queue.put(entry);
        }

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertEquals(10, worker.getSyncedCount());
                    assertEquals(10L, worker.getLastSyncedSequence());
                });

        // Verify all entries made it
        for (int i = 1; i <= 10; i++) {
            assertArrayEquals(("value-" + i).getBytes(), targetEngine.get("key-" + i));
        }
    }

    @Test
    void testWorkerStopsGracefully() throws Exception {
        // Queue some entries
        for (int i = 1; i <= 5; i++) {
            WALEntry entry = new WALEntry(
                    (long) i,
                    OperationType.PUT,
                    "key-" + i,
                    ("value-" + i).getBytes(),
                    System.nanoTime()
            );
            queue.put(entry);
        }

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertEquals(5, worker.getSyncedCount()));

        // Stop the worker
        worker.stop();
        workerThread.join(5000);

        assertFalse(worker.isRunning());
        // All queued entries should have been processed
        assertEquals(5, worker.getSyncedCount());
    }

    @Test
    void testWorkerName() {
        assertEquals("test-sync", worker.getName());
    }

    @Test
    void testRetryOnTransientFailure() throws Exception {
        BlockingQueue<WALEntry> retryQueue = new LinkedBlockingQueue<>();
        FailingStorageEngine retryFailingEngine = new FailingStorageEngine(targetEngine, 1);
        SyncWorker retryWorker = new SyncWorker("retry-test", retryQueue, retryFailingEngine);
        Thread retryThread = new Thread(retryWorker, "retry-sync-worker");

        try {
            retryThread.start();

            WALEntry entry = new WALEntry(
                    1L, OperationType.PUT, "retry-key", "retry-value".getBytes(), System.nanoTime()
            );
            retryQueue.put(entry);

            await().atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> assertEquals(1, retryWorker.getSyncedCount()));

            assertArrayEquals("retry-value".getBytes(), targetEngine.get("retry-key"));
        } finally {
            retryWorker.stop();
            retryThread.join(5000);
        }
    }

    @Test
    void testRetryOnPersistentFailure() throws Exception {
        BlockingQueue<WALEntry> failQueue = new LinkedBlockingQueue<>();
        FailingStorageEngine alwaysFailingEngine = new FailingStorageEngine(targetEngine, Integer.MAX_VALUE);
        SyncWorker persistentWorker = new SyncWorker("persistent-fail", failQueue, alwaysFailingEngine);
        Thread persistentThread = new Thread(persistentWorker, "persistent-fail-worker");

        try {
            persistentThread.start();

            WALEntry entry = new WALEntry(
                    1L, OperationType.PUT, "persist-key", "persist-value".getBytes(), System.nanoTime()
            );
            failQueue.put(entry);

            await().atMost(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertEquals(0, persistentWorker.getSyncedCount());
                        assertEquals(0, persistentWorker.getLastSyncedSequence());
                        assertTrue(alwaysFailingEngine.getCallCount() > 0);
                    });
        } finally {
            persistentWorker.stop();
            persistentThread.join(5000);
        }
    }

    @Test
    void testOrderingPreserved() throws Exception {
        int count = 100;
        for (int i = 1; i <= count; i++) {
            WALEntry entry = new WALEntry(
                    (long) i,
                    OperationType.PUT,
                    "key-" + i,
                    ("value-" + i).getBytes(),
                    System.nanoTime()
            );
            queue.put(entry);
        }

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertEquals(count, worker.getSyncedCount()));

        assertEquals(count, worker.getLastSyncedSequence());

        for (int i = 1; i <= count; i++) {
            assertArrayEquals(
                    ("value-" + i).getBytes(),
                    targetEngine.get("key-" + i),
                    "Entry with key-" + i + " should have preserved value"
            );
        }
    }
}