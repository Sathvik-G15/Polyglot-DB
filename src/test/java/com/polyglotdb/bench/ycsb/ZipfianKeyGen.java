package com.polyglotdb.bench.ycsb;

import java.util.Random;

/**
 * Power-law (Zipf) key selector with a deterministic seed.
 *
 * <p>Used by the YCSB workload drivers to draw keys from a skewed
 * distribution that models real locality of reference. YCSB's canonical
 * default is {@code s = 0.99}; we keep that as the default but expose
 * the exponent so skewed-scan and partition-churn workloads can dial it.
 *
 * <p>The sampler precomputes the inverse CDF over {@code N} keys, so a
 * draw is O(1) after construction. The cumulative weights are computed
 * in {@code double} precision; for the cardinalities the harness uses
 * (≤ a few hundred thousand) the cumulative error is well below the
 * {@code double} epsilon at the chosen bin boundary.
 *
 * <p>Determinism is exact per-seed: two harness runs with the same
 * seed and cardinality produce the same key sequence, which is what the
 * §4.4 invariant ("deterministic, reproducible per-workload latency
 * profiles") requires.
 */
public final class ZipfianKeyGen {

    private final long cardinality;
    private final double exponent;
    private final double[] cdf;
    private final Random rng;

    /**
     * Build a sampler over {@code cardinality} keys with the supplied
     * Zipf exponent and deterministic seed.
     *
     * @param cardinality number of distinct keys in the keyspace, ≥ 1
     * @param exponent    Zipf exponent {@code s}; 1.0 is harmonic, >1 is
     *                    more skewed, ~0.99 is the YCSB default
     * @param seed        deterministic RNG seed
     */
    public ZipfianKeyGen(long cardinality, double exponent, long seed) {
        if (cardinality < 1L) {
            throw new IllegalArgumentException("cardinality must be ≥ 1, got " + cardinality);
        }
        if (cardinality > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("cardinality too large for precomputed CDF");
        }
        this.cardinality = cardinality;
        this.exponent = exponent;
        this.rng = new Random(seed);
        int n = (int) cardinality;
        this.cdf = new double[n];
        double cumulative = 0.0;
        for (int k = 1; k <= n; k++) {
            cumulative += 1.0 / Math.pow(k, exponent);
            cdf[k - 1] = cumulative;
        }
        // Normalise so the last CDF entry is exactly 1.0 (avoids a
        // boundary miss from accumulated floating error).
        double total = cdf[n - 1];
        if (total > 0.0) {
            for (int i = 0; i < n; i++) cdf[i] /= total;
        }
        cdf[n - 1] = 1.0;
    }

    /** Number of keys in the keyspace. */
    public long cardinality() {
        return cardinality;
    }

    /** Zipf exponent in use. */
    public double exponent() {
        return exponent;
    }

    /**
     * Draw the next key index (a zero-based long in {@code [0, cardinality)}).
     * The Zipf skew concentrates draws toward the low-indexed "hot" keys.
     */
    public long nextIndex() {
        double u = rng.nextDouble();
        // Binary search for the smallest cdf entry ≥ u.
        int lo = 0, hi = cdf.length - 1;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (cdf[mid] < u) lo = mid + 1;
            else hi = mid;
        }
        return lo;
    }

    /**
     * Draw a key formatted as {@code "user:<idx>"} — the canonical YCSB
     * Composite Name Service key shape. The prefix keeps the bench keys
     * namespaced away from the harness's own control rows.
     */
    public String nextKey() {
        return "user:" + nextIndex();
    }

    /**
     * Draw a key under a custom partition prefix. Partition-churn workload
     * uses this to shift the hot-set across logical partitions over time.
     */
    public String nextKey(String prefix) {
        return prefix + ":" + nextIndex();
    }
}
