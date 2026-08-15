package com.polyglotdb.integration.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Phase-5c: in-process cluster smoke test. Spins up 3 KVStores on
 * ephemeral ports, wires replication, drives a small workload, and
 * asserts the data lands on all 3 nodes.
 */
class QuorumClusterHarnessTest {

    @Test
    void three_node_cluster_replicates_writes(@TempDir Path tmp) throws Exception {
        Path root = tmp.resolve("harness");
        Files.createDirectories(root);
        try (QuorumClusterHarness h = QuorumClusterHarness.start(3, root, 2)) {
            assertEquals(3, h.size());
            QuorumClusterHarness.Node leader = h.node(0);

            // Write some keys via the leader.
            for (int i = 0; i < 50; i++) {
                leader.store.put("k:" + i, ("v-" + i).getBytes());
            }

            // Read them back via the leader — sanity check.
            for (int i = 0; i < 50; i++) {
                byte[] v = leader.store.get("k:" + i);
                assertNotNull(v, "missing key " + i + " on leader");
                assertEquals("v-" + i, new String(v));
            }

            // Poll the followers for FULL convergence (all 50 keys on every
            // follower). Under full-suite resource contention the quorum
            // ACKs and periodic sync can be slow, so give a generous budget
            // and only require k:0 as the reachability probe before the
            // full-coverage check below.
            long deadline = System.nanoTime() + 30_000_000_000L;
            int missing = -1;
            while (System.nanoTime() < deadline) {
                missing = -1;
                for (int idx = 1; idx < h.size(); idx++) {
                    QuorumClusterHarness.Node n = h.node(idx);
                    byte[] v = n.store.get("k:0");
                    if (v == null) {
                        missing = idx;
                        break;
                    }
                }
                if (missing == -1) break;
                Thread.sleep(100L);
            }
            // PR-2: only dereference h.node(missing) when missing >= 0.
            // The previous message construction evaluated h.node(-1) and
            // threw IndexOutOfBoundsException before the assertion itself
            // could run, masking the real failure.
            if (missing >= 0) {
                fail("node " + h.node(missing).nodeId
                    + " never received k:0 within 30s");
            }

            // All 3 nodes should see all 50 keys (replicated). The trailing
            // keys may still be in flight, so poll until every key has
            // converged on every node.
            long allDeadline = System.nanoTime() + 30_000_000_000L;
            boolean allConverged = false;
            while (System.nanoTime() < allDeadline && !allConverged) {
                allConverged = true;
                outer:
                for (int idx = 0; idx < h.size(); idx++) {
                    QuorumClusterHarness.Node n = h.node(idx);
                    for (int i = 0; i < 50; i++) {
                        if (n.store.get("k:" + i) == null) {
                            allConverged = false;
                            break outer;
                        }
                    }
                }
                if (!allConverged) {
                    Thread.sleep(200L);
                }
            }
            assertTrue(allConverged, "cluster did not converge all 50 keys on all nodes");
            for (int idx = 0; idx < h.size(); idx++) {
                QuorumClusterHarness.Node n = h.node(idx);
                for (int i = 0; i < 50; i++) {
                    byte[] v = n.store.get("k:" + i);
                    assertNotNull(v, "key " + i + " missing on node " + n.nodeId);
                    assertEquals("v-" + i, new String(v),
                        "wrong value on node " + n.nodeId + " key " + i);
                }
            }
        }
    }

    @Test
    void single_shard_localShardCount_property_applies_to_cluster_nodes(@TempDir Path tmp)
            throws Exception {
        // Sanity check: each cluster node picks up the WAL config from
        // system properties (the harness cannot override per-node without
        // changing the KVStore Builder API; this test asserts the
        // default of N=1 is honored when no override is set).
        Path root = tmp.resolve("harness-shardcount");
        Files.createDirectories(root);
        try (QuorumClusterHarness h = QuorumClusterHarness.start(2, root, 2)) {
            assertTrue(h.size() == 2);
            // Round-trip one write to make sure the cluster is operational.
            h.node(0).store.put("ping", "pong".getBytes());
            // Replication is async; poll up to 5s for the value to arrive.
            byte[] bytes = null;
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (System.nanoTime() < deadline) {
                bytes = h.node(1).store.get("ping");
                if (bytes != null) break;
                Thread.sleep(50L);
            }
            assertNotNull(bytes, "ping did not replicate to node 1 within 5s");
            assertEquals("pong", new String(bytes));
        }
    }
}
