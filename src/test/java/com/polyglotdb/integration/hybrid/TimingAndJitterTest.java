package com.polyglotdb.integration.hybrid;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class TimingAndJitterTest {

    @TempDir
    Path tmp;

    private HybridClusterHarness h;

    @AfterEach
    void close() throws Exception {
        if (h != null) h.close();
    }

    @Test
    void epochAdvanceIsMonotonic() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        HybridHarnessNodeHandle leader = h.node(leaderId);

        long epochStart = leader.leader().currentEpoch();

        for (int i = 0; i < 10; i++) leader.leader().tick();

        long epochEnd = leader.leader().currentEpoch();
        assertThat(epochEnd).isGreaterThan(epochStart);
        assertThat(epochEnd).isEqualTo(epochStart + 10);
    }

    @Test
    void leaseRemainsValidDespiteTicks() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        HybridHarnessNodeHandle leader = h.node(leaderId);

        assertThat(leader.leader().ownsLease()).isTrue();

        for (int i = 0; i < 50; i++) leader.leader().tick();

        assertThat(leader.leader().ownsLease()).isTrue();
        assertThat(leader.leader().currentLeaderId()).isEqualTo(leaderId);
    }

    @Test
    void writesContinueAfterPartitionHeal() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k0", b("v0"));

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        leader.hybridCoordinator().put("k1", b("v1"));
        leader.hybridCoordinator().put("k2", b("v2"));

        h.healAll();

        long seq = leader.hybridCoordinator().put("k3", b("v3"));
        assertThat(seq).isGreaterThan(0);

        assertThat(leader.store().get("k0")).isEqualTo(b("v0"));
        assertThat(leader.store().get("k3")).isEqualTo(b("v3"));
    }

    private static byte[] b(String s) { return s.getBytes(); }
}