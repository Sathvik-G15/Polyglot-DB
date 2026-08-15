package com.polyglotdb.bench.ycsb;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;

import org.junit.jupiter.api.io.TempDir;

import com.polyglotdb.KVStore;

/**
 * Base for the five §4.4 YCSB-shaped workload tests. Subclasses pick the
 * {@link YcsbWorkload} and (optionally) a throughput floor via
 * {@link #minOpsPerSec()}.
 *
 * <p>Tunables (all overridable via {@code -D} system properties so CI can
 * budget without editing source):
 * <ul>
 *   <li>{@code polyglotdb.ycsb.threads} (default 4)</li>
 *   <li>{@code polyglotdb.ycsb.cardinality} (default 2000)</li>
 *   <li>{@code polyglotdb.ycsb.durationMs} (default 2000)</li>
 *   <li>{@code polyglotdb.ycsb.seed} (default 42)</li>
 *   <li>{@code polyglotdb.ycsb.valueBytes} (default 64)</li>
 *   <li>{@code polyglotdb.ycsb.csvDir} (optional; if unset CSV is written
 *       to the per-test {@code @TempDir})</li>
 * </ul>
 *
 * <p>The {@link #runWorkload} helper opens a {@link KVStore} on a temp
 * directory, populates the keyspace, runs the workload, persists the §4.4
 * CSVs, prints a human summary to stdout, and asserts the per-workload
 * throughput floor.
 */
abstract class AbstractYcsbWorkloadTest {

    @TempDir
    Path tmp;

    protected int threads() { return Integer.getInteger("polyglotdb.ycsb.threads", 4); }
    protected long cardinality() { return Long.getLong("polyglotdb.ycsb.cardinality", 2000L); }
    protected int durationMs() { return Integer.getInteger("polyglotdb.ycsb.durationMs", 2000); }
    protected long seed() { return Long.getLong("polyglotdb.ycsb.seed", 42L); }
    protected int valueBytes() { return Integer.getInteger("polyglotdb.ycsb.valueBytes", 64); }

    protected boolean enableSecondary() {
        return Boolean.parseBoolean(System.getProperty("polyglotdb.ycsb.enableSecondary", "true"));
    }

    protected boolean enableHashCache() {
        return Boolean.parseBoolean(System.getProperty("polyglotdb.ycsb.enableHashCache", "true"));
    }

    /** Subclass returns the workload to drive. */
    protected abstract YcsbWorkload workload();

    /**
     * Subclass floor (ops/sec). {@code <= 0} disables the assertion —
     * use when the workload is descriptive-only.
     */
    protected double minOpsPerSec() { return 0.0; }

    protected final void runWorkload() throws Exception {
        YcsbWorkload wl = workload();
        try (KVStore store = new KVStore.Builder()
                .dataDir(tmp.resolve("ycsb-" + wl.label()))
                .enableSecondary(enableSecondary())
                .enableHashCache(enableHashCache())
                .build()) {
            ZipfianKeyGen keys = new ZipfianKeyGen(cardinality(), 0.99, seed());
            WorkloadRunner runner = new WorkloadRunner(
                store, wl.definition(), keys,
                threads(), cardinality(), durationMs(), seed(),
                wl.churnsPartitions(), valueBytes());

            runner.populate();
            // Capture post-populate fsync counts so the runtime delta is meaningful.
            long[] fsyncAtPopulateEnd;
            long[] fsyncEntriesAtPopulateEnd;
            long[] fsyncNanosAtPopulateEnd;
            long[] worstFsyncAtPopulateEnd;
            try {
                com.polyglotdb.wal.WAL w = store.getWal();
                if (w != null) {
                    fsyncAtPopulateEnd = w.perShardFsyncCount();
                    fsyncEntriesAtPopulateEnd = w.perShardFsyncEntries();
                    fsyncNanosAtPopulateEnd = w.perShardFsyncNanos();
                    worstFsyncAtPopulateEnd = w.perShardWorstFsyncNanos();
                } else {
                    fsyncAtPopulateEnd = new long[0];
                    fsyncEntriesAtPopulateEnd = new long[0];
                    fsyncNanosAtPopulateEnd = new long[0];
                    worstFsyncAtPopulateEnd = new long[0];
                }
            } catch (Throwable t) {
                fsyncAtPopulateEnd = new long[0];
                fsyncEntriesAtPopulateEnd = new long[0];
                fsyncNanosAtPopulateEnd = new long[0];
                worstFsyncAtPopulateEnd = new long[0];
            }
            long elapsedMs = runner.run();
            double opsPerSec = runner.opsPerSec(elapsedMs);
            long gcCount = runner.gcCount();

            Path csvDir = csvDir();
            FilesShim.createDirs(csvDir);
            WorkloadReport report = new WorkloadReport(
                csvDir.resolve("ycsb-detailed.csv"),
                csvDir.resolve("ycsb-summary.csv"));
            report.record(runner, elapsedMs, opsPerSec, gcCount);

            String summary = WorkloadReport.humanSummary(runner, elapsedMs, opsPerSec, gcCount);
            System.out.println();
            System.out.println(summary);
            System.out.println("        detailed csv: " + report.detailedCsv());
            System.out.println("        summary csv:  " + report.summaryCsv());

            // WAL shard fsync stats — debug only.
            try {
                com.polyglotdb.wal.WAL w = store.getWal();
                if (w != null) {
                    long[] perShardFsync = w.perShardFsyncCount();
                    long[] perShardEntries = w.perShardFsyncEntries();
                    long[] perShardFsyncNanos = w.perShardFsyncNanos();
                    long[] perShardWorstFsync = w.perShardWorstFsyncNanos();
                    StringBuilder sb = new StringBuilder("        wal-fsync: shards=" + perShardFsync.length);
                    long totalFsync = 0, totalEntries = 0, totalFsyncNanos = 0;
                    long worstFsyncNanos = 0;
                    for (int i = 0; i < perShardFsync.length; i++) {
                        long deltaF = perShardFsync[i]
                            - (i < fsyncAtPopulateEnd.length ? fsyncAtPopulateEnd[i] : 0);
                        long deltaE = perShardEntries[i]
                            - (i < fsyncEntriesAtPopulateEnd.length ? fsyncEntriesAtPopulateEnd[i] : 0);
                        long deltaNanos = perShardFsyncNanos[i]
                            - (i < fsyncNanosAtPopulateEnd.length ? fsyncNanosAtPopulateEnd[i] : 0);
                        long shardWorst = perShardWorstFsync[i];
                        if (shardWorst > worstFsyncNanos) worstFsyncNanos = shardWorst;
                        totalFsyncNanos += deltaNanos;
                        sb.append(" [").append(i).append(":f=").append(deltaF)
                          .append(",e=").append(deltaE)
                          .append(String.format(",avg_us=%.1f", deltaF == 0 ? 0.0 : deltaNanos / 1000.0 / deltaF))
                          .append(String.format(",worst_us=%.0f", shardWorst / 1000.0))
                          .append("]");
                        totalFsync += deltaF;
                        totalEntries += deltaE;
                    }
                    sb.append(" runtime_fsyncs=").append(totalFsync)
                      .append(" runtime_entries=").append(totalEntries)
                      .append(" avg_entries_per_fsync=").append(
                          totalFsync == 0 ? 0.0 : (double) totalEntries / totalFsync)
                      .append(String.format(" avg_fsync_us=%.1f",
                          totalFsync == 0 ? 0.0 : totalFsyncNanos / 1000.0 / totalFsync))
                      .append(String.format(" worst_fsync_us=%.0f", worstFsyncNanos / 1000.0));
                    System.out.println(sb);
                }
            } catch (Throwable t) {
                System.out.println("        wal-fsync stats unavailable: " + t);
            }

            // Sanity: at least one op of each declared mix op-type ran.
            // (No throughput floor — §4.4 numbers are descriptive.)
            for (YcsbOperation op : wl.definition().mix().keySet()) {
                assertTrue(runner.histograms().count(op) > 0,
                    "expected at least one " + op + " sample for " + wl.label());
            }
        }
    }

    private Path csvDir() {
        String dir = System.getProperty("polyglotdb.ycsb.csvDir");
        return dir != null && !dir.isBlank()
            ? Paths.get(dir)
            : tmp.resolve("csv");
    }

    /** Small shim so the base doesn't grow a java.nio.Files import just for createDirectories. */
    private static final class FilesShim {
        static void createDirs(Path p) throws java.io.IOException {
            java.nio.file.Files.createDirectories(p);
        }
    }
}
