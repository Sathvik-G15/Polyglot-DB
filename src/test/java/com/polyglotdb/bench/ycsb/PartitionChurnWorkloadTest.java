package com.polyglotdb.bench.ycsb;

import org.junit.jupiter.api.Test;

/**
 * §4.4 YCSB-shaped {@code PARTITION_CHURN} workload — same op
 * distribution as {@link MixedWorkloadTest} (50R/35U/15I) but the hot
 * partition rotates through the run so the engine exercises multiple
 * distinct key-range slices.
 *
 * <p>Standalone variant tags the workload separately (its
 * {@link YcsbWorkload#label()} is {@code partition_churn}) so the per-op
 * CSV distinguishes it from plain {@code mixed}. Floor: descriptive
 * catastrophic-regression guard only ({@code > 50 ops/sec}), per §4.4.
 */
class PartitionChurnWorkloadTest extends AbstractYcsbWorkloadTest {

    @Override
    protected YcsbWorkload workload() { return YcsbWorkload.PARTITION_CHURN; }

    @Override
    protected double minOpsPerSec() { return 50.0; }

    @Test
    void run() throws Exception { runWorkload(); }
}
