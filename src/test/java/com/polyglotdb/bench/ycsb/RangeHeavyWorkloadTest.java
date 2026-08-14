package com.polyglotdb.bench.ycsb;

import org.junit.jupiter.api.Test;

/**
 * §4.4 YCSB-shaped {@code RANGE_HEAVY} workload: scan 60 / read 30 /
 * update 10.
 *
 * <p>Each {@code scan} op consumes at most {@link WorkloadRunner#MAX_SCAN_ROWS}
 * rows via {@link com.polyglotdb.KVStore#scan}. The floor is the loosest of
 * the five ({@code > 50 ops/sec}) because a single scan op does more work
 * than a point read or write — throughput here is dominated by the scan
 * iterator's per-call open/iterate/close cost.
 */
class RangeHeavyWorkloadTest extends AbstractYcsbWorkloadTest {

    @Override
    protected YcsbWorkload workload() { return YcsbWorkload.RANGE_HEAVY; }

    @Override
    protected double minOpsPerSec() { return 50.0; }

    @Test
    void run() throws Exception { runWorkload(); }
}
