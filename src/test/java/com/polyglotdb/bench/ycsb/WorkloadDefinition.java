package com.polyglotdb.bench.ycsb;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Random;

/**
 * Per-workload operation-distribution mix (§4.4 of the Phase-4 invariant).
 *
 * <p>Each workload names the percentage of the run that should fall to
 * each {@link YcsbOperation}. The triplet form in the spec
 * ({@code (read/update/insert)} or, for the range workload,
 * {@code read/update/scan}) is materialised here as an explicit
 * {@link EnumMap} so there is no ambiguity about which slot is which op.
 *
 * <h2>Locked mixes</h2>
 * <ul>
 *   <li><b>{@link #MIXED}</b> — {@code read=50 / update=35 / insert=15}.
 *       This is the locked §4.4 mix. Do not change without raising a
 *       spec amendment; the invariant asserts that two {@code -Pbenchmark}
 *       runs of {@code MIXED} with the same seed produce identical
 *       per-op throughput profiles.</li>
 *   <li>{@link #WRITE_HEAVY} — {@code read=10 / update=85 / insert=5}
 *       ({@code 90%} writes).</li>
 *   <li>{@link #READ_HEAVY} — {@code read=85 / insert=10 / update=5}.</li>
 *   <li>{@link #RANGE_HEAVY} — {@code scan=60 / read=30 / update=10}.</li>
 *   <li>{@link #PARTITION_CHURN} — same-la as {@code MIXED}
 *       {@code (read=50 / update=35 / insert=15)}, but the keyspace is
 *       partitioned and the hot partition churns during the run; the
 *       standalone variant tags the workload separately so the report
 *       distinguishes it from plain {@code MIXED}.</li>
 * </ul>
 *
 * <p>{@link #sample(Random)} draws an op from the distribution in O(n)
 * time ({@code n ≤ 5}). For the harness run lengths this is negligible;
 * for a fuzzer-grade fast path it could be replaced by the alias method,
 * but the per-op sto outnumber it by orders of magnitude.
 */
public enum WorkloadDefinition {

    WRITE_HEAVY(mix(YcsbOperation.READ, 10,
                    YcsbOperation.UPDATE, 85,
                    YcsbOperation.INSERT, 5),
                false),

    READ_HEAVY(mix(YcsbOperation.READ, 85,
                   YcsbOperation.INSERT, 10,
                   YcsbOperation.UPDATE, 5),
               false),

    RANGE_HEAVY(mix(YcsbOperation.SCAN, 60,
                    YcsbOperation.READ, 30,
                    YcsbOperation.UPDATE, 10),
                false),

    /** §4.4 <b>locked</b> mix: read=50 / update=35 / insert=15. */
    MIXED(mix(YcsbOperation.READ, 50,
              YcsbOperation.UPDATE, 35,
              YcsbOperation.INSERT, 15),
          true),

    /**
     * Same op distribution as {@link #MIXED} but the hot partition churns
     * (the harness rotates the partition prefix during the run). Tagged
     * separately in the report.
     */
    PARTITION_CHURN(mix(YcsbOperation.READ, 50,
                        YcsbOperation.UPDATE, 35,
                        YcsbOperation.INSERT, 15),
                    false);

    private final Map<YcsbOperation, Double> mix;
    private final boolean locked;
    private final double totalWeight;

    WorkloadDefinition(Map<YcsbOperation, Double> mix, boolean locked) {
        // Defensive copy, unmodifiable.
        this.mix = Collections.unmodifiableMap(new EnumMap<>(mix));
        this.locked = locked;
        double t = 0.0;
        for (double w : this.mix.values()) t += w;
        this.totalWeight = t;
        if (Math.abs(totalWeight - 100.0) > 0.001) {
            throw new AssertionError(
                "workload " + name() + " weights must total 100, got " + totalWeight);
        }
    }

    /** Unmodifiable view of the op → percentage map. */
    public Map<YcsbOperation, Double> mix() {
        return mix;
    }

    /** {@code true} iff this mix is locked by the §4.4 spec (only {@link #MIXED}). */
    public boolean isLocked() {
        return locked;
    }

    /**
     * Sample one {@link YcsbOperation} for this mix using the supplied
     * (deterministic) RNG. Walks the cumulative weight table.
     */
    public YcsbOperation sample(Random rng) {
        double u = rng.nextDouble() * totalWeight;
        double acc = 0.0;
        YcsbOperation last = null;
        for (Map.Entry<YcsbOperation, Double> e : mix.entrySet()) {
            acc += e.getValue();
            last = e.getKey();
            if (u < acc) return e.getKey();
        }
        // Floating tail — return the last seen op.
        return last;
    }

    /** Pretty label used in CSV rows. */
    public String label() {
        return name().toLowerCase(java.util.Locale.ROOT);
    }

    private static Map<YcsbOperation, Double> mix(Object... kv) {
        EnumMap<YcsbOperation, Double> m = new EnumMap<>(YcsbOperation.class);
        for (int i = 0; i < kv.length; i += 2) {
            m.put((YcsbOperation) kv[i], ((Number) kv[i + 1]).doubleValue());
        }
        return m;
    }
}
