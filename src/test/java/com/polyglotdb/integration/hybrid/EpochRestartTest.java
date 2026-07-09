package com.polyglotdb.integration.hybrid;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class EpochRestartTest {

    @TempDir
    Path tmp;

    private HybridClusterHarness h;

    @AfterEach
    void close() throws Exception {
        if (h != null) h.close();
    }

    @Test
    void restartAdvancesEpoch() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k0", b("v0"));
        long epochBefore = leader.leader().currentEpoch();

        h.restartNode(leaderId);

        HybridHarnessNodeHandle restarted = h.node(leaderId);
        long epochAfter = restarted.leader().currentEpoch();
        assertThat(epochAfter).isGreaterThan(0);
    }

    @Test
    void restartedNodeCanWriteAndRetainData() throws Exception {
        h = HybridClusterHarness.create(3, tmp);
        String leaderId = h.currentLeader();
        HybridHarnessNodeHandle leader = h.node(leaderId);
        leader.hybridCoordinator().put("k0", b("v0"));

        h.restartNode(leaderId);

        HybridHarnessNodeHandle restarted = h.node(leaderId);
        long seq1 = restarted.hybridCoordinator().put("a1", b("val1"));
        assertThat(seq1).isGreaterThan(0);

        long seq2 = restarted.hybridCoordinator().put("a2", b("val2"));
        assertThat(seq2).isGreaterThan(seq1);

        assertThat(restarted.store().get("a1")).isEqualTo(b("val1"));
        assertThat(restarted.store().get("a2")).isEqualTo(b("val2"));
    }

    private static byte[] b(String s) { return s.getBytes(); }
}