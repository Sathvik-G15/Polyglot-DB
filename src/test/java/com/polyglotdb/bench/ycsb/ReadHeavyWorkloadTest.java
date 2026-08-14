package com.polyglotdb.bench.ycsb;

import org.junit.jupiter.api.Test;

/**
 * §4.4 YCSB-shaped {@code READ_HEAVY} workload: 85/5/10 (read 85,
 * update 5, insert 10).
 *
 * <p>Floor: reads route through {@code ReadCoordinator → primary engine}
 * (post-WAL-index eviction). Per §4.4 <b>no SLA floor is asserted —
 * numbers are descriptive</b>; the floor here is a catastrophic-regression
 * guard only.
 */
class ReadHeavyWorkloadTest extends AbstractYcsbWorkloadTest {

    @Override
    protected YcsbWorkload workload() { return YcsbWorkload.READ_HEAVY; }

    @Override
    protected double minOpsPerSec() { return 100.0; }

    @Test
    void run() throws Exception { runWorkload(); }
}
