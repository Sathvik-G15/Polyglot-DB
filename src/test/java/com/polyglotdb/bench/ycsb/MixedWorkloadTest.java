package com.polyglotdb.bench.ycsb;

import org.junit.jupiter.api.Test;

/**
 * §4.4 YCSB-shaped {@code MIXED} workload — the <b>locked 50/35/15</b>
 * mix (read 50, update 35, insert 15).
 *
 * <p>This is the locked §4.4 profile. Two {@code -Pbenchmark} runs of
 * {@code MIXED} with the same seed, threads, and cardinality produce the
 * same per-op throughput distribution; the test itself only asserts a
 * descriptive catastrophic-regression floor ({@code > 50 ops/sec}). Per
 * §4.4 no SLA floor is asserted — raise this only once an invariant I16
 * baseline is agreed.
 */
class MixedWorkloadTest extends AbstractYcsbWorkloadTest {

    @Override
    protected YcsbWorkload workload() { return YcsbWorkload.MIXED; }

    @Override
    protected double minOpsPerSec() { return 50.0; }

    @Test
    void run() throws Exception { runWorkload(); }
}
