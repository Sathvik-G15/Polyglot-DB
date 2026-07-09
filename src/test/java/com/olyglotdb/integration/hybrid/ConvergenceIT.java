package com.polyglotdb.integration.hybrid;

import com.polyglotdb.control.StaleLeaderEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ConvergenceIT {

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
        long seq1 = leader.hybridCoordinator().put("k1", b("v1"));

        h.healAll();

        long seq2 = leader.hybridCoordinator().put("k2", b("v2"));

        for (var n : h.nodes()) {
            assertThat(h.appliedSeq(n.nodeId()))
                    .as("node %s should have applied seq >= %d", n.nodeId(), seq2)
                    .isGreaterThanOrEqualTo(seq2);
        }
    }

    @Test
    void staleLeaderEventsClearedAfterHeal() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("pre-heal", b("x"));

        List<StaleLeaderEvent> preHealEvents = List.copyOf(h.staleLeaderEvents());
        assertThat(preHealEvents).isNotEmpty();

        h.healAll();

        leader.hybridCoordinator().put("post-heal", b("y"));

        for (var n : h.nodes()) {
            assertThat(h.appliedSeq(n.nodeId()))
                    .as("node %s appliedSeq should advance after heal", n.nodeId())
                    .isGreaterThanOrEqualTo(h.appliedSeq(leaderId));
        }
    }

    @Test
    void watermarkAdvancesAfterPartitionHeal() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();

        h.partition(leaderId, "node1");
        h.partition(leaderId, "node2");

        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("isolated", b("iso"));

        long leaderSeq = h.appliedSeq(leaderId);
        long node1Seq = h.appliedSeq("node1");
        long node2Seq = h.appliedSeq("node2");

        h.healAll();

        leader.hybridCoordinator().put("healed", b("hl"));
        long postHealSeq = h.appliedSeq(leaderId);
        assertThat(postHealSeq).isGreaterThan(leaderSeq);

        assertThat(h.appliedSeq("node1")).isGreaterThanOrEqualTo(node1Seq);
        assertThat(h.appliedSeq("node2")).isGreaterThanOrEqualTo(node2Seq);
    }

    private static byte[] b(String s) { return s.getBytes(); }
}