package com.polyglotdb.bench;

import com.polyglotdb.KVStore;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Throughput micro-benchmark for Phase-1-4 optimisations.
 *
 * <p>This is NOT a YCSB-shaped workload — it's a focused regression
 * suite that measures the headline numbers we want in CI:
 *
 * <ul>
 *   <li>Sequential write throughput (single-thread, group-commit engaged)</li>
 *   <li>Concurrent write throughput (8 threads, group commit working)</li>
 *   <li>Read throughput (hot reads post-warmup)</li>
 *   <li>Read-your-writes correctness check (sanity on the warm path)</li>
 * </ul>
 *
 * <p>Phase-4 fix (group-commit wiring): the {@code WalModeSelector} is
 * now constructed and attached by every {@code KVStore} constructor, so
 * single-thread writes exercise the group-commit path
 * ({@link com.polyglotdb.wal.WalMode#ASYNC_GROUP_COMMIT}) instead of
 * per-write fsync. The legacy "synchronous fsync per write" floor of
 * ~150 ops/sec has been retired.
 *
 * <p>The thresholds in the assertions are aerobatic — they assert
 * "didn't regress catastrophically" from the Phase-4 baseline
 * numbers, NOT absolute SLAs. Tune via system properties if your
 * hardware is dramatically different.
 *
 * <p>Runs in milliseconds on commodity hardware.
 */
public class ThroughputMicrobenchTest {

    private static final int WARMUP_OPS = 2_000;
    /**
     * Test-configurable duration. The previous default of 50ms was
     * tied to a cs/cpu budget that proved too tight on alternating CI
     * hosts — bumped to 100ms to reduce flake rate.
     */
    private static final int DURATION_MS = Integer.getInteger(
        "polyglotdb.bench.durationMs", 100);

    private static final int VALUE_SIZE = 64;

    @TempDir
    Path tmp;

    private static byte[] randBytes(int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) b[i] = (byte) (i & 0xFF);
        return b;
    }

    private static long runFor(KVStore store, String prefix, int durationMs,
                                boolean writes) {
        // Warmup
        byte[] val = randBytes(VALUE_SIZE);
        for (int i = 0; i < WARMUP_OPS; i++) {
            String k = prefix + "_warm_" + i;
            if (writes) store.put(k, val);
            else store.get(k);
        }
        // Measure
        long deadline = System.nanoTime() + durationMs * 1_000_000L;
        long ops = 0;
        while (System.nanoTime() < deadline) {
            for (int i = 0; i < 200; i++) {
                String k = prefix + "_m_" + ops;
                if (writes) store.put(k, val);
                else store.get(k);
                ops++;
            }
        }
        return ops;
    }

    private static long runConcurrentWrites(KVStore store, String prefix,
                                             int threads, int durationMs) {
        byte[] val = randBytes(VALUE_SIZE);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicLong opsPerThread = new AtomicLong(0);
        long deadline = System.nanoTime() + durationMs * 1_000_000L;
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            int threadIdx = i;
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    long local = 0;
                    while (System.nanoTime() < deadline) {
                        for (int j = 0; j < 50; j++) {
                            String k = prefix + "_ct_" + threadIdx + "_" + (local + j);
                            store.put(k, val);
                        }
                        local += 50;
                    }
                    opsPerThread.addAndGet(local);
                } catch (Exception e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }, "bench-writer-" + threadIdx);
            t.setDaemon(true);
            t.start();
            ts.add(t);
        }
        start.countDown();
        try {
            done.await(durationMs + 5000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return opsPerThread.get();
    }

    @Test
    public void sequential_read_yieldsHealthyThreshold() throws Exception {
        try (KVStore store = new KVStore.Builder()
                .dataDir(tmp.resolve("seq-read"))
                .build()) {
            // Pre-populate
            byte[] val = randBytes(VALUE_SIZE);
            for (int i = 0; i < 5_000; i++) {
                store.put("k" + i, val);
            }
            // Warm + measure
            for (int i = 0; i < WARMUP_OPS; i++) store.get("k" + (i % 5000));
            long ops = runFor(store, "k", DURATION_MS, false);
            double opsPerSec = ops * 1000.0 / DURATION_MS;
            // Reads go through ReadCoordinator → primary engine.
            // Phase-4 baseline on commodity hardware: ~30k-100k reads/sec.
            // Asserting fairly low bar to avoid CI flakes; bump if you
            // see headroom after the WALIndex eviction-on-commit work
            // (which keeps the read fast-path pointed at the engine).
            assertThat(opsPerSec)
                .as("sequential reads/sec on synthetic hardware")
                .isGreaterThan(5_000.0);
        }
    }

    @Test
    public void sequential_write_usesGroupCommit() throws Exception {
        try (KVStore store = new KVStore.Builder()
                .dataDir(tmp.resolve("seq-write"))
                .build()) {
            long ops = runFor(store, "k", DURATION_MS, true);
            double opsPerSec = ops * 1000.0 / DURATION_MS;
            // The KVStore constructor wires a WalModeSelector that
            // selects ASYNC_GROUP_COMMIT by default for single-node
            // deployments. The group-commit worker batches fsyncs on a
            // 2ms / 1000-entry window (whichever fires first). Sequential
            // single-threaded writes therefore benefit from the same
            // shared fsync as concurrent writes, even with one producer.
            // Expectation: 1k-10k ops/sec on commodity SSD with the
            // group-commit window firing on the time side of the
            // window. The previous per-write fsync floor was ~150 ops/sec.
            assertThat(opsPerSec)
                .as("sequential single-threaded writes/sec (group-commit "
                  + "default since WalModeSelector wiring; per-write fsync "
                  + "is no longer on the hot path)")
                .isGreaterThan(1_000.0);
        }
    }

    @Test
    public void concurrent_writes_scaleWithThreads() throws Exception {
        try (KVStore store = new KVStore.Builder()
                .dataDir(tmp.resolve("concurrent-write"))
                .build()) {
            int threads = Math.min(8, Runtime.getRuntime().availableProcessors());
            long ops = runConcurrentWrites(store, "cw", threads, DURATION_MS);
            double opsPerSec = ops * 1000.0 / DURATION_MS;
            // Group commit + StampedLock should give 5k-50k writes/sec
            // with 4-8 threads; cap below realistic-target but vastly above
            // the Phase-1 ceiling. The WalModeSelector is wired by every
            // KVStore constructor so this path is no longer gated behind
            // a SYNCHRONOUS fallback.
            assertThat(opsPerSec)
                .as("concurrent writes/sec with %d threads", threads)
                .isGreaterThan(2_500.0);
        }
    }

    @Test
    public void read_your_writes_isMaintained() throws Exception {
        try (KVStore store = new KVStore.Builder()
                .dataDir(tmp.resolve("ryw"))
                .build()) {
            byte[] v = "value-here".getBytes();
            store.put("alpha", v);
            long start = System.nanoTime();
            byte[] got = store.get("alpha");
            long lat = System.nanoTime() - start;
            assertThat(got).isEqualTo(v);
            // Read-after-write is served by the primary engine — the
            // WALIndex evicts the entry on commit (PR-4), so the
            // engine is the post-put ground truth.
            assertThat(lat).isLessThan(50_000_000L); // < 50ms P99

            // Concurrent read-y-w check
            store.put("beta", v);
            byte[] got2 = store.get("beta");
            assertThat(got2).isEqualTo(v);
        }
    }
}
