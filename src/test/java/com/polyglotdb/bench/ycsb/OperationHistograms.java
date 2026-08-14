package com.polyglotdb.bench.ycsb;

import java.util.EnumMap;
import java.util.Map;

import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/**
 * One {@link Histogram} per {@link YcsbOperation}, recorded under a
 * thread-safe {@link ConcurrentHistogram} so multiple bench-worker
 * threads can record latencies without external locking.
 *
 * <p>Latency is captured in <b>microseconds</b>; percentiles are reported
 * in the same unit (the CSV columns are {@code p50_us / p95_us /
 * p99_us / max_us}). The histogram is configured with
 * {@code numberOfSignificantValueDigits = 3}, giving ~0.1% precision
 * across a wide value range — adequate for a regression-grade view
 * without the memory blow-up of a full-precision histogram.
 *
 * <p>{@link #reset()} is exposed so a WorkloadRunner can discard the
 * warm-up samples before the measured phase.
 */
public final class OperationHistograms {

    private static final int SIG_FIG = 3;
    private static final long MIN_NON_ZERO_US = 1L;

    private final Map<YcsbOperation, Histogram> histograms =
        new EnumMap<>(YcsbOperation.class);

    public OperationHistograms() {
        for (YcsbOperation op : YcsbOperation.values()) {
            histograms.put(op, new ConcurrentHistogram(MIN_NON_ZERO_US,
                Long.MAX_VALUE, SIG_FIG));
        }
    }

    /** Record one latency sample (microseconds) for {@code op}. */
    public void recordMicros(YcsbOperation op, long latencyMicros) {
        Histogram h = histograms.get(op);
        if (h == null) return;
        if (latencyMicros < MIN_NON_ZERO_US) latencyMicros = MIN_NON_ZERO_US;
        try {
            h.recordValue(latencyMicros);
        } catch (ArrayIndexOutOfBoundsException tolerated) {
            // Pathologically large latency — clamp to the histogram's
            // highest-equivalent value rather than dropping the sample.
            h.recordValue(h.getHighestTrackableValue());
        }
    }

    /** Discard all samples (used to drop warm-up before measuring). */
    public void reset() {
        for (Histogram h : histograms.values()) h.reset();
    }

    /** Total number of samples recorded across every op. */
    public long totalCount() {
        long t = 0;
        for (Histogram h : histograms.values()) t += h.getTotalCount();
        return t;
    }

    /** Sample count for a single op. */
    public long count(YcsbOperation op) {
        return histograms.get(op).getTotalCount();
    }

    /** p50 latency (microseconds) for a single op. */
    public double p50Us(YcsbOperation op) {
        return percentile(op, 50.0);
    }

    /** p95 latency (microseconds) for a single op. */
    public double p95Us(YcsbOperation op) {
        return percentile(op, 95.0);
    }

    /** p99 latency (microseconds) for a single op. */
    public double p99Us(YcsbOperation op) {
        return percentile(op, 99.0);
    }

    /** Max latency (microseconds) for a single op. */
    public long maxUs(YcsbOperation op) {
        return histograms.get(op).getMaxValue();
    }

    private double percentile(YcsbOperation op, double pct) {
        Histogram h = histograms.get(op);
        if (h.getTotalCount() == 0) return 0.0;
        return h.getValueAtPercentile(pct);
    }
}
