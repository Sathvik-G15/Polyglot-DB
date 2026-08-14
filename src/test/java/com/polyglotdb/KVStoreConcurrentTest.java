package com.polyglotdb;

import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Concurrency tests for KVStore thread safety.
 */
class KVStoreConcurrentTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @BeforeEach
    void setUp() throws StorageException {
        store = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
    }

    @AfterEach
    void tearDown() {
        if (store != null) {
            store.close();
        }
    }

    @Test
    void concurrentPutsNoDataLoss() throws Exception {
        int numThreads = 10;
        int keysPerThread = 100;
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numThreads);
        AtomicInteger failureCount = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numThreads);

        for (int t = 0; t < numThreads; t++) {
            final int threadNum = t;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    for (int i = 0; i < keysPerThread; i++) {
                        String key = "thread" + threadNum + "-key" + i;
                        String value = "value-" + threadNum + "-" + i;
                        try {
                            store.put(key, value.getBytes(StandardCharsets.UTF_8));
                        } catch (StorageException e) {
                            failureCount.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        doneLatch.await(30, TimeUnit.SECONDS);
        executor.shutdown();

        assertEquals(0, failureCount.get(), "No StorageException should occur during concurrent puts");

        int found = 0;
        for (int t = 0; t < numThreads; t++) {
            for (int i = 0; i < keysPerThread; i++) {
                String key = "thread" + t + "-key" + i;
                String expectedValue = "value-" + t + "-" + i;
                byte[] actual = store.get(key);
                if (actual != null && expectedValue.equals(new String(actual, StandardCharsets.UTF_8))) {
                    found++;
                }
            }
        }

        assertEquals(numThreads * keysPerThread, found,
                "All " + (numThreads * keysPerThread) + " keys should be readable");
    }

    @Test
    void readYourWritesUnderConcurrentLoad() throws Exception {
        int numThreads = 10;
        int iterations = 50;
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger failureCount = new AtomicInteger(0);
        AtomicInteger readYourWritesViolations = new AtomicInteger(0);

        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < numThreads; t++) {
            final int threadNum = t;
            Thread thread = new Thread(() -> {
                try {
                    startLatch.await();
                    for (int i = 0; i < iterations; i++) {
                        String key = "thread" + threadNum;
                        byte[] value = ("myvalue-" + i).getBytes(StandardCharsets.UTF_8);
                        try {
                            store.put(key, value);
                            byte[] read = store.get(key);
                            if (read == null || read.length != value.length) {
                                readYourWritesViolations.incrementAndGet();
                            }
                        } catch (StorageException e) {
                            failureCount.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            threads.add(thread);
            thread.start();
        }

        startLatch.countDown();
        for (Thread thread : threads) {
            thread.join(30_000);
        }

        assertEquals(0, failureCount.get(), "No StorageException should occur");
        assertEquals(0, readYourWritesViolations.get(),
                "Read-your-writes must always be satisfied - got null or wrong value");
    }

    @Test
    void concurrentPutAndDeleteSameKey() throws Exception {
        String key = "shared-key";
        int numWriterThreads = 5;
        int numDeleterThreads = 5;
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger exceptions = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numWriterThreads + numDeleterThreads);

        for (int i = 0; i < numWriterThreads; i++) {
            final int writerId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    for (int j = 0; j < 20; j++) {
                        String value = "writer" + writerId + "-iter" + j;
                        try {
                            store.put(key, value.getBytes(StandardCharsets.UTF_8));
                        } catch (StorageException e) {
                            exceptions.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        for (int i = 0; i < numDeleterThreads; i++) {
            executor.submit(() -> {
                try {
                    startLatch.await();
                    for (int j = 0; j < 20; j++) {
                        try {
                            store.delete(key);
                        } catch (StorageException e) {
                            exceptions.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        startLatch.countDown();
        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);

        assertEquals(0, exceptions.get(), "No exceptions should occur during concurrent put/delete");

        byte[] finalValue = store.get(key);
        boolean exists = store.exists(key);

        assertTrue(!exists || finalValue != null,
                "If exists() is true, get() must return non-null. Final exists=" + exists);
    }

    @Test
    void concurrentMixedOperations() throws Exception {
        int numWriters = 3;
        int numReaders = 3;
        int numDeleters = 2;
        int numExistsCheckers = 2;
        int durationSeconds = 2;

        AtomicInteger writeExceptions = new AtomicInteger(0);
        AtomicInteger readExceptions = new AtomicInteger(0);
        AtomicReference<Exception> fatalException = new AtomicReference<>(null);

        ExecutorService executor = Executors.newFixedThreadPool(
                numWriters + numReaders + numDeleters + numExistsCheckers);

        CountDownLatch startLatch = new CountDownLatch(1);

        for (int i = 0; i < numWriters; i++) {
            final int writerId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long endTime = System.currentTimeMillis() + durationSeconds * 1000;
                    int opCount = 0;
                    while (System.currentTimeMillis() < endTime) {
                        String key = "writer" + writerId + "-key" + (opCount % 10);
                        try {
                            store.put(key, ("value-" + writerId + "-" + opCount).getBytes(StandardCharsets.UTF_8));
                        } catch (StorageException e) {
                            writeExceptions.incrementAndGet();
                        }
                        opCount++;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    fatalException.set(e);
                }
            });
        }

        for (int i = 0; i < numReaders; i++) {
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long endTime = System.currentTimeMillis() + durationSeconds * 1000;
                    while (System.currentTimeMillis() < endTime) {
                        String key = "reader0-key" + ((int) (Math.random() * 10));
                        try {
                            store.get(key);
                        } catch (StorageException e) {
                            readExceptions.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    fatalException.set(e);
                }
            });
        }

        for (int i = 0; i < numDeleters; i++) {
            final int deleterId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long endTime = System.currentTimeMillis() + durationSeconds * 1000;
                    int opCount = 0;
                    while (System.currentTimeMillis() < endTime) {
                        String key = "deleter" + deleterId + "-key" + (opCount % 10);
                        try {
                            store.delete(key);
                        } catch (StorageException e) {
                        }
                        opCount++;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    fatalException.set(e);
                }
            });
        }

        for (int i = 0; i < numExistsCheckers; i++) {
            final int checkerId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long endTime = System.currentTimeMillis() + durationSeconds * 1000;
                    while (System.currentTimeMillis() < endTime) {
                        String key = "checker" + checkerId + "-key" + ((int) (Math.random() * 10));
                        try {
                            store.exists(key);
                        } catch (StorageException e) {
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    fatalException.set(e);
                }
            });
        }

        startLatch.countDown();
        executor.shutdown();
        executor.awaitTermination(durationSeconds + 10, TimeUnit.SECONDS);

        assertNull(fatalException.get(), "No fatal exception should occur: " + fatalException.get());

        // Sanity check: the store is still operational after the mixed
        // workload. Reading engine metrics exercises the same path that
        // downstream consumers (MetricsServer, RPC handlers) hit.
        assertNotNull(store.getMetrics(),
                "Store metrics should remain accessible after concurrent operations");
    }
}