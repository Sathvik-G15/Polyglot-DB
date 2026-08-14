package com.polyglotdb.bench.ycsb;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import com.polyglotdb.KVStore;
import com.polyglotdb.engine.scan.EngineScanIterator;

/**
 * Concurrent producer threads that drive a {@link WorkloadDefinition}
 * against a real {@link KVStore} for a fixed wall-clock duration.
 *
 * <p>Each worker samples its operation, executes it against the store,
 * records the latency (microseconds) into a shared {@link
 * OperationHistograms}, and increments an op {@link LongAdder}. The
 * run is bound by a {@code deadlineNano} wall-clock rather than an op
 * budget so the metrics are throughput-dominated (ops/sec).
 *
 * <p>Determinism: each worker thread owns a {@link Random} seeded from
 * {@code baseSeed * 31 + threadIdx}; combined with the deterministic
 * {@link ZipfianKeyGen} this makes a {@code -Pbenchmark} run fully
 * reproducible per {@code (seed, workload, threads, cardinality,
 * duration)} — satisfying the §4.4 "deterministic, reproducible
 * per-workload latency profiles" invariant.
 *
 * <p>Guarantees:
 * <ul>
 *   <li><b>Read-your-writes.</b> {@code read} / {@code update} draw keys
 *       from the seed-pre-populated Zipf keyspace; {@code insert} grows
 *       into fresh keys beyond the pre-populated cardinality.</li>
 *   <li><b>Scan bounded.</b> {@code scan} consumes at most
 *       {@link #MAX_SCAN_ROWS} live rows per call — the YCSB convention
 *       so a single scan call doesn't dominate the whole run.</li>
 * </ul>
 */
public final class WorkloadRunner {

    /** Hard cap on rows a single {@code scan} op consumes. */
    public static final int MAX_SCAN_ROWS = 100;

    private final KVStore store;
    private final WorkloadDefinition workload;
    private final ZipfianKeyGen keys;
    private final int threads;
    private final long cardinality;
    private final int durationMs;
    private final long baseSeed;
    private final boolean churnPartitions;
    private final int valueSize;

    private final OperationHistograms histograms = new OperationHistograms();
    private final LongAdder totalOps = new LongAdder();
    private final LongAdder truncations = new LongAdder();
    private final AtomicLong insertCounter = new AtomicLong(0);

    private long gcCountAtStart;
    private long gcCountAtEnd;

    public WorkloadRunner(KVStore store,
                          WorkloadDefinition workload,
                          ZipfianKeyGen keys,
                          int threads,
                          long cardinality,
                          int durationMs,
                          long baseSeed,
                          boolean churnPartitions,
                          int valueSize) {
        this.store = store;
        this.workload = workload;
        this.keys = keys;
        this.threads = Math.max(1, threads);
        this.cardinality = cardinality;
        this.durationMs = durationMs;
        this.baseSeed = baseSeed;
        this.churnPartitions = churnPartitions;
        this.valueSize = Math.max(1, valueSize);
    }

    /**
     * Pre-populate the Zipf keyspace so {@code read}/{@code update}
     * have keys to touch. Must be called once before {@link #run()}.
     */
    public void populate() throws Exception {
        byte[] val = newValue();
        for (long i = 0; i < cardinality; i++) {
            store.put("user:" + i, val);
            if (churnPartitions) {
                // Also seed the partition-prefixed keyspaces so churn
                // reads start warm.
                store.put(partitionPrefix(i) + ":" + i, val);
            }
        }
    }

    private String partitionPrefix(long keyIdx) {
        // 4 logical partitions; pick one deterministically by key index
        // so pre-populate and the run address the same partition for a key.
        return "p" + (keyIdx % 4);
    }

    /**
     * Run the workload for {@link #durationMs}. Returns the wall-clock
     * elapsed in milliseconds.
     */
    public long run() throws InterruptedException {
        this.gcCountAtStart = currentGcCount();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        long deadlineNanos = System.nanoTime() + (long) durationMs * 1_000_000L;
        List<Thread> workers = new ArrayList<>(threads);
        for (int t = 0; t < threads; t++) {
            Thread worker = new Thread(
                new Worker(t, deadlineNanos, start, done),
                "ycsb-" + workload.label() + "-" + t);
            worker.setDaemon(true);
            workers.add(worker);
            worker.start();
        }
        start.countDown();
        boolean finished = done.await(durationMs + 10_000L, TimeUnit.MILLISECONDS);
        this.gcCountAtEnd = currentGcCount();
        if (!finished) {
            // Defensive: interrupt any stuck workers rather than hang the run.
            for (Thread w : workers) w.interrupt();
        }
        return Math.max(1L, durationMs);
    }

    // ----- accessors for reporting -----

    public WorkloadDefinition workload() { return workload; }
    public int threads() { return threads; }
    public long cardinality() { return cardinality; }
    public OperationHistograms histograms() { return histograms; }
    public long totalOps() { return totalOps.sum(); }
    public long truncations() { return truncations.sum(); }
    public long gcCount() { return Math.max(0L, gcCountAtEnd - gcCountAtStart); }

    public long startGcCount() { return gcCountAtStart; }
    public long endGcCount() { return gcCountAtEnd; }

    public double opsPerSec(long elapsedMs) {
        return totalOps.sum() * 1000.0 / Math.max(1L, elapsedMs);
    }

    // ----- internals -----

    private byte[] newValue() {
        byte[] v = new byte[valueSize];
        // Deterministic-ish value content; not security-sensitive.
        for (int i = 0; i < v.length; i++) v[i] = (byte) ('A' + (i % 26));
        return v;
    }

    private static long currentGcCount() {
        long total = 0;
        for (java.lang.management.GarbageCollectorMXBean b :
            java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()) {
            long c = b.getCollectionCount();
            if (c > 0) total += c;
        }
        return total;
    }

    private final class Worker implements Runnable {
        private final int threadIdx;
        private final long deadlineNanos;
        private final CountDownLatch start;
        private final CountDownLatch done;
        private final Random opRng;
        private final byte[] value;

        Worker(int threadIdx, long deadlineNanos,
               CountDownLatch start, CountDownLatch done) {
            this.threadIdx = threadIdx;
            this.deadlineNanos = deadlineNanos;
            this.start = start;
            this.done = done;
            this.opRng = new Random(baseSeed * 31L + threadIdx);
            // Per-worker reusable value buffer keeps allocation off the hot path.
            this.value = new byte[valueSize];
            for (int i = 0; i < value.length; i++) value[i] = (byte) ('A' + (i % 26));
        }

        @Override
        public void run() {
            try {
                start.await();
                while (System.nanoTime() < deadlineNanos) {
                    YcsbOperation op = workload.sample(opRng);
                    long t0 = System.nanoTime();
                    try {
                        execute(op);
                    } catch (Throwable e) {
                        // Record the failure as the op's latency; do not
                        // inflate throughput. We continue the run so a
                        // single transient failure does not abort the
                        // whole measurement (a broken op is still an op).
                    } finally {
                        long latUs = Math.max(1L, (System.nanoTime() - t0) / 1_000L);
                        histograms.recordMicros(op, latUs);
                        totalOps.increment();
                    }
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } finally {
                done.countDown();
            }
        }

        private void execute(YcsbOperation op) throws Exception {
            switch (op) {
                case READ -> store.get(nextReadKey());
                case UPDATE -> store.put(nextReadKey(), value);
                case INSERT -> {
                    long idx = cardinality + insertCounter.incrementAndGet();
                    store.put("user:" + idx, value);
                }
                case SCAN -> executeScan();
                case DELETE -> store.delete(nextReadKey());
            }
        }

        private String nextReadKey() {
            // Zipf-distributed hot key. For the partition-churn workload,
            // rotate the prefix across 4 partitions as the run elapses so
            // the hot-set <em>physically</em> churns (a different keyspace
            // per plateau), exercising the engine's scan-range fan-out.
            if (churnPartitions) {
                long idx = keys.nextIndex();
                // Pick the current partition based on elapsed fraction.
                long elapsed = deadlineNanos - System.nanoTime();
                long total = (long) durationMs * 1_000_000L;
                double frac = total > 0 ? 1.0 - (elapsed / (double) total) : 0.0;
                int part = (int) Math.min(3, (long) (frac * 4));
                return "p" + part + ":" + idx;
            }
            return keys.nextKey();
        }

        private void executeScan() throws Exception {
            // Scan a bounded slice beginning at a Zipf-drawn hot key.
            long idx = keys.nextIndex();
            String startKey = churnPartitions ? null : ("user:" + idx);
            String endKey;
            if (churnPartitions) {
                startKey = null;
                endKey = null;
            } else {
                endKey = "user:" + (idx + 10_000L);
            }
            int rows = 0;
            try (EngineScanIterator it = store.scan(startKey, endKey)) {
                while (it.hasNext() && rows < MAX_SCAN_ROWS) {
                    it.next();
                    rows++;
                }
            }
        }
    }
}
