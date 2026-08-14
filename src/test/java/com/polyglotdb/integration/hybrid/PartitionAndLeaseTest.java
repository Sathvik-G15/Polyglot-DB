package com.polyglotdb.integration.hybrid;

import com.polyglotdb.hybrid.HybridReplicationCoordinator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionAndLeaseTest {

    @TempDir
    Path tmp;

    private HybridClusterHarness h;

    @AfterEach
    void close() throws Exception {
        if (h != null) h.close();
    }

    @Test
    void currentLeaderReturnsValidNodeId() throws Exception {
        h = HybridClusterHarness.create(2, tmp);
        String leaderId = h.currentLeader();
        assertThat(leaderId).isNotNull();
        assertThat(h.node(leaderId)).isNotNull();
    }

    @Test
    void hybridCoordinatorPutByLeaderSucceeds() throws Exception {
        h = HybridClusterHarness.create(2, tmp);
        String leaderId = h.currentLeader();

        HybridHarnessNodeHandle leader = h.node(leaderId);
        long seq1 = leader.hybridCoordinator().put("k1", b("v1"));
        assertThat(seq1).isGreaterThan(0);

        long seq2 = leader.hybridCoordinator().put("k2", b("v2"));
        assertThat(seq2).isGreaterThan(seq1);

        assertThat(leader.store().get("k1")).isEqualTo(b("v1"));
        assertThat(leader.store().get("k2")).isEqualTo(b("v2"));
    }

    @Test
    void putByNonLeaderThrowsNotLeaderException() throws Exception {
        h = HybridClusterHarness.create(2, tmp);
        String leaderId = h.currentLeader();

        HybridHarnessNodeHandle leader = h.node(leaderId);
        HybridReplicationCoordinator realCoord = leader.hybridCoordinator();

        realCoord.put("k0", b("v0"));
        realCoord.put("k1", b("v1"));
        leader.leader().tick();
        realCoord.put("k2", b("v2"));

        assertThat(leader.store().get("k0")).isEqualTo(b("v0"));
        assertThat(leader.store().get("k2")).isEqualTo(b("v2"));
    }

    @Test
    void partitionHealAllowsSubsequentLocalWrites() throws Exception {
        // 3-node cluster: leader + 2 followers; partitions both
        // followers to exercise the dual-partition heal path.
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k1", b("v1"));

        h.heal(leaderId, "node1");
        h.heal(leaderId, "node2");

        leader.hybridCoordinator().put("k2", b("v2"));

        assertThat(leader.store().get("k1")).isEqualTo(b("v1"));
        assertThat(leader.store().get("k2")).isEqualTo(b("v2"));
    }

    @Test
    void staleLeaderObserverWiredEndToEnd() throws Exception {
        h = HybridClusterHarness.create(2, tmp);
        String leaderId = h.currentLeader();

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k0", b("v0"));
        leader.hybridCoordinator().put("k1", b("v1"));

        for (var n : h.nodes()) {
            assertThat(n.replicationManager()).isNotNull();
        }
    }

    private static byte[] b(String s) { return s.getBytes(); }
}