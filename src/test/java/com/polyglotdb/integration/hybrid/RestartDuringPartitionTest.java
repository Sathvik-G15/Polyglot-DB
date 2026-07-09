package com.polyglotdb.integration.hybrid;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class RestartDuringPartitionTest {

    @TempDir
    Path tmp;

    private HybridClusterHarness h;

    @AfterEach
    void close() throws Exception {
        if (h != null) h.close();
    }

    @Test
    void restartDuringPartitionThenHeal() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k0", b("v0"));

        h.partitionAll();

        String otherNodeId = h.nodes().stream()
                .map(n -> n.nodeId())
                .filter(id -> !id.equals(leaderId))
                .findFirst()
                .orElseThrow();

        h.restartNode(otherNodeId);

        h.healAll();

        HybridHarnessNodeHandle restarted = h.node(otherNodeId);
        long seq = restarted.hybridCoordinator().put("new1", b("new1"));
        assertThat(seq).isGreaterThan(0);

        assertThat(restarted.store().get("new1")).isEqualTo(b("new1"));
    }

    @Test
    void partitionedNodeCannotReceivePushes() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        String other = h.nodes().stream()
                .map(n -> n.nodeId())
                .filter(id -> !id.equals(leaderId))
                .findFirst()
                .orElseThrow();

        h.partition(leaderId, other);

        HybridHarnessNodeHandle isolated = h.node(other);
        isolated.hybridCoordinator().put("p1", b("partitioned"));

        assertThat(isolated.store().get("p1")).isEqualTo(b("partitioned"));
    }

    private static byte[] b(String s) { return s.getBytes(); }
}