package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-4 / WAL back-pressure behaviour.
 *
 * <p>Invariant: the {@code appendAsync} path is <b>nonblocking for the
 * caller</b> even when a shard's group-commit worker is saturated. A large
 * burst of concurrent appends must:
 * <ul>
 *   <li>return a {@link CompletableFuture} promptly (no caller stall, no
 *       unbounded blocking),</li>
 *   <li>complete every future eventually (nothing is silently dropped),</li>
 *   <li>produce a contiguous, gap-free sequence-number range,</li>
 *   <li>survive reopen (all written entries recoverable).</li>
 * </ul>
 */
class WalBackpressureTest {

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
    void burstOfConcurrentAppends_neverStallsCaller_andLosesNothing() throws Exception {
        wal = new WAL(tempDir.resolve("wal.log"), "nodeA");
        wal.pinMode(WalMode.ASYNC_GROUP_COMMIT);

        int writers = 8;
        int perWriter = 500;
        int total = writers * perWriter;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers);
        List<CompletableFuture<Long>> futures = java.util.Collections.synchronizedList(new ArrayList<>());
        List<Long> callerLatencies = java.util.Collections.synchronizedList(new ArrayList<>());

        try {
            for (int w = 0; w < writers; w++) {
                final int writerId = w;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perWriter; i++) {
                            long t0 = System.nanoTime();
                            var f = wal.appendAsync(OperationType.PUT, WALAppendBus.Origin.ALL,
                                "k" + writerId + "_" + i,
                                ("v" + i).getBytes(), 0L);
                            callerLatencies.add((System.nanoTime() - t0) / 1_000_000L);
                            futures.add(f);
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS), "writers did not finish");

            // All futures must complete — nothing dropped under saturation.
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .get(30, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        // Sequence numbers must be unique, contiguous, covering [1..total].
        List<Long> seqs = new ArrayList<>();
        for (CompletableFuture<Long> f : futures) {
            seqs.add(f.join());
        }
        assertEquals(total, seqs.size(), "every append must yield a sequence number");
        java.util.Set<Long> unique = new java.util.HashSet<>(seqs);
        assertEquals(total, unique.size(), "sequence numbers must be unique (gap-free)");
        for (int i = 1; i <= total; i++) {
            assertTrue(unique.contains((long) i), "missing sequence " + i
                + " — append was lost under back-pressure");
        }

        // Caller-latency bound: enqueue must be non-blocking. A saturation
        // spike on the group-commit worker must not translate into a blocked
        // caller. We allow generous CPU scheduling slack (500ms) but a value
        // in the seconds-range would indicate a synchronous stall.
        if (!callerLatencies.isEmpty()) {
            long p99 = callerLatencies.stream().sorted()
                .skip((long) (callerLatencies.size() * 0.99)).findFirst().orElse(0L);
            assertTrue(p99 < 500L,
                "caller enqueue latency p99=" + p99 + "ms — appendAsync blocked the caller");
        }
    }

    @Test
    void synchronousMode_callerWaitsButCompletes() throws Exception {
        wal = new WAL(tempDir.resolve("wal-sync.log"), "nodeA");
        wal.pinMode(WalMode.SYNCHRONOUS);
        for (int i = 0; i < 200; i++) {
            long seq = wal.append(OperationType.PUT, WALAppendBus.Origin.ALL,
                "sk" + i, ("v" + i).getBytes(), 0L);
            assertTrue(seq > 0);
        }
        assertEquals(200, wal.getCurrentSequence("nodeA"));
    }

    @Test
    void saturatedShard_thenReopenRecoversEveryEntry() throws Exception {
        wal = new WAL(tempDir.resolve("wal-saturate.log"), "nodeA");
        wal.pinMode(WalMode.ASYNC_GROUP_COMMIT);
        int total = 2000;
        List<CompletableFuture<Long>> futures = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            futures.add(wal.appendAsync(OperationType.PUT, WALAppendBus.Origin.ALL,
                "r" + i, ("v" + i).getBytes(), 0L));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .get(30, TimeUnit.SECONDS);
        wal.close();

        WAL reopened = new WAL(tempDir.resolve("wal-saturate.log"), "nodeA");
        try {
            List<WALEntry> entries = reopened.readFrom(0);
            assertEquals(total, entries.size(), "no entry may be lost across reopen");
            for (int i = 0; i < entries.size(); i++) {
                assertEquals("r" + i, entries.get(i).key());
            }
        } finally {
            reopened.close();
        }
    }
}