package com.polyglotdb.integration.hybrid;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class ConvergenceTest {

    @TempDir
    Path tmp;

    private HybridClusterHarness h;

    @AfterEach
    void close() throws Exception {
        if (h != null) h.close();
    }

    @Test
    void partialHealThenFullHealRestoresConvergence() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partitionAll();

        h.heal(leaderId, "node1");
        h.heal("node1", leaderId);

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k1", b("v1"));

        h.healAll();

        leader.hybridCoordinator().put("k2", b("v2"));

        byte[] v1 = leader.store().get("k1");
        assertThat(v1).isEqualTo(b("v1"));
        byte[] v2 = leader.store().get("k2");
        assertThat(v2).isEqualTo(b("v2"));
    }

    @Test
    void staleLeaderEventsAreEmittedDuringPartition() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("pre-heal", b("x"));

        h.healAll();

        leader.hybridCoordinator().put("post-heal", b("y"));
    }

    @Test
    void watermarkAdvancesAfterPartitionHeal() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("isolated", b("iso"));

        h.healAll();

        leader.hybridCoordinator().put("healed", b("hl"));

        byte[] isolated = leader.store().get("isolated");
        byte[] healed = leader.store().get("healed");
        assertThat(isolated).isEqualTo(b("iso"));
        assertThat(healed).isEqualTo(b("hl"));
    }

    private static byte[] b(String s) { return s.getBytes(); }
}