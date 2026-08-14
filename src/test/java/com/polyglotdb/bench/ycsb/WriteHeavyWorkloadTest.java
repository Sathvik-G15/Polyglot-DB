package com.polyglotdb.bench.ycsb;

import org.junit.jupiter.api.Test;

/**
 * §4.4 YCSB-shaped {@code WRITE_HEAVY} workload: 10/85/5 = 90% writes
 * (read 10, update 85, insert 5).
 *
 * <p>Floor: writes are single-store {@code put} on the group-commit path
 * (ASYNC_GROUP_COMMIT default). Per §4.4 <b>no SLA floor is asserted —
 * numbers are descriptive</b>; the floor here is a catastrophic-regression
 * guard only (a store that drops below ~50 writes/sec is functionally
 * broken, not slow). Raise via {@code -D} overrides once a CI baseline is
 * established and the team opts to introduce invariant I16.
 */
class WriteHeavyWorkloadTest extends AbstractYcsbWorkloadTest {

    @Override
    protected YcsbWorkload workload() { return YcsbWorkload.WRITE_HEAVY; }

    @Override
    protected double minOpsPerSec() { return 50.0; }

    @Test
    void run() throws Exception { runWorkload(); }
}
