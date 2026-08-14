package com.polyglotdb.bench.ycsb;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

/**
 * Emits the §4.4 CSV report — a detailed (per-op) CSV and a
 * one-row-per-run summary CSV — and a human-readable stdout summary.
 *
 * <p>Spec column order (locked in
 * {@code docs/invariants-phase4.md §4.4}):
 *
 * <ul>
 *   <li><b>Detailed:</b> {@code workload,threads,cardinality,duration_ms,
 *       op,count,total_ops,ops_per_sec,truncations,gc_count,p50_us,p95_us,
 *       p99_us,max_us}</li>
 *   <li><b>Summary:</b> {@code timestamp,workload,threads,cardinality,
 *       duration_ms,total_ops,ops_per_sec,truncations,gc_count}</li>
 * </ul>
 *
 * <p>The detailed CSV appends one row per {@link WorkloadDefinition}
 * × {@link YcsbOperation} completion; the summary CSV appends one row
 * per workload completion. Both files are created lazily on first
 * append and carry a header line.
 */
public final class WorkloadReport {

    /** Detailed (per-op) CSV header — locked by §4.4. */
    public static final String DETAILED_HEADER =
        "workload,threads,cardinality,duration_ms,op,count,total_ops,"
        + "ops_per_sec,truncations,gc_count,p50_us,p95_us,p99_us,max_us";

    /** Summary (per-run) CSV header — locked by §4.4. */
    public static final String SUMMARY_HEADER =
        "timestamp,workload,threads,cardinality,duration_ms,total_ops,"
        + "ops_per_sec,truncations,gc_count";

    private final Path detailedCsv;
    private final Path summaryCsv;

    public WorkloadReport(Path detailedCsv, Path summaryCsv) {
        this.detailedCsv = detailedCsv;
        this.summaryCsv = summaryCsv;
    }

    /**
     * Append the per-op detailed rows and the one-row summary for the
     * completed {@link WorkloadRunner} run.
     */
    public void record(WorkloadRunner runner, long durationMs,
                       double opsPerSec, long gcCount) throws IOException {
        Map<YcsbOperation, Long> counts = new EnumMap<>(YcsbOperation.class);
        Map<YcsbOperation, Double> p50 = new EnumMap<>(YcsbOperation.class);
        Map<YcsbOperation, Double> p95 = new EnumMap<>(YcsbOperation.class);
        Map<YcsbOperation, Double> p99 = new EnumMap<>(YcsbOperation.class);
        Map<YcsbOperation, Long> maxUs = new EnumMap<>(YcsbOperation.class);
        for (YcsbOperation op : YcsbOperation.values()) {
            counts.put(op, runner.histograms().count(op));
            p50.put(op, runner.histograms().p50Us(op));
            p95.put(op, runner.histograms().p95Us(op));
            p99.put(op, runner.histograms().p99Us(op));
            maxUs.put(op, runner.histograms().maxUs(op));
        }
        long totalOps = runner.totalOps();
        long truncations = runner.truncations();

        ensureHeader(detailedCsv, DETAILED_HEADER);
        try (BufferedWriter w = Files.newBufferedWriter(detailedCsv,
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND, StandardOpenOption.CREATE)) {
            for (YcsbOperation op : YcsbOperation.values()) {
                long c = counts.get(op);
                if (c == 0) {
                    // The spec table expects a row per op only when that
                    // op ran in the workload; skip ops with zero samples
                    // so the file isn't padded with statistical noise.
                    continue;
                }
                w.append(formatRow(runner, durationMs, opsPerSec, truncations,
                    gcCount, op, c, totalOps,
                    p50.get(op), p95.get(op), p99.get(op), maxUs.get(op)));
                w.append('\n');
            }
        }

        ensureHeader(summaryCsv, SUMMARY_HEADER);
        try (BufferedWriter w = Files.newBufferedWriter(summaryCsv,
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND, StandardOpenOption.CREATE)) {
            w.append(formatSummaryRow(runner, durationMs, totalOps, opsPerSec,
                truncations, gcCount));
            w.append('\n');
        }
    }

    /**
     * Build a one-line human summary Suitable for CI logs.
     */
    public static String humanSummary(WorkloadRunner runner, long durationMs,
                                      double opsPerSec, long gcCount) {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format(Locale.ROOT,
            "[ycsb] %-18s threads=%d card=%d dur=%dms total=%d ops/sec=%.0f gc=%d truncs=%d%n",
            runner.workload().label(), runner.threads(), runner.cardinality(),
            durationMs, runner.totalOps(), opsPerSec, gcCount, runner.truncations()));

        for (YcsbOperation op : YcsbOperation.values()) {
            long c = runner.histograms().count(op);
            if (c == 0) continue;
            sb.append(String.format(Locale.ROOT,
                "        %-7s count=%-8d p50=%6.0f p95=%6.0f p99=%6.0f max=%7d us%n",
                op.name(), c,
                runner.histograms().p50Us(op),
                runner.histograms().p95Us(op),
                runner.histograms().p99Us(op),
                runner.histograms().maxUs(op)));
        }
        return sb.toString().trim();
    }

    private static String formatRow(WorkloadRunner r, long durationMs,
                                    double opsPerSec, long truncations,
                                    long gcCount, YcsbOperation op,
                                    long count, long totalOps,
                                    double p50, double p95, double p99,
                                    long maxUs) {
        return String.join(",",
            r.workload().label(),
            Integer.toString(r.threads()),
            Long.toString(r.cardinality()),
            Long.toString(durationMs),
            op.name(),
            Long.toString(count),
            Long.toString(totalOps),
            String.format(Locale.ROOT, "%.2f", opsPerSec),
            Long.toString(truncations),
            Long.toString(gcCount),
            String.format(Locale.ROOT, "%.0f", p50),
            String.format(Locale.ROOT, "%.0f", p95),
            String.format(Locale.ROOT, "%.0f", p99),
            Long.toString(maxUs));
    }

    private static String formatSummaryRow(WorkloadRunner r, long durationMs,
                                           long totalOps, double opsPerSec,
                                           long truncations, long gcCount) {
        return String.join(",",
            Instant.now().toString(),
            r.workload().label(),
            Integer.toString(r.threads()),
            Long.toString(r.cardinality()),
            Long.toString(durationMs),
            Long.toString(totalOps),
            String.format(Locale.ROOT, "%.2f", opsPerSec),
            Long.toString(truncations),
            Long.toString(gcCount));
    }

    private static void ensureHeader(Path file, String header) throws IOException {
        if (Files.notExists(file) || Files.size(file) == 0L) {
            Files.writeString(file, header + System.lineSeparator(),
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        }
    }

    public Path detailedCsv() { return detailedCsv; }
    public Path summaryCsv() { return summaryCsv; }
}
