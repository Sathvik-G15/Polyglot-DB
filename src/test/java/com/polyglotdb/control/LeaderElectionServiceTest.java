package com.polyglotdb.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link LeaderElectionService} and its delegates.
 *
 * <p>Focus: synthetic (single-node) mode. Multi-node mode requires a real
 * Ratis cluster and is tested in integration tests.
 */
class LeaderElectionServiceTest {

    @TempDir
    Path tempDir;

    private List<PeerInfo> singlePeer(String nodeId, int port) {
        return List.of(new PeerInfo(nodeId, "127.0.0.1", port));
    }

    @Test
    void syntheticModeEpochStartsAt1() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            assertTrue(svc.isSynthetic());
            assertEquals(1, svc.currentEpoch());
        }
    }

    @Test
    void syntheticModeEpochIsMonotonic() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            long first = svc.currentEpoch();
            svc.tick();
            long second = svc.currentEpoch();
            assertTrue(second > first, "epoch should advance on tick");
            svc.tick();
            long third = svc.currentEpoch();
            assertTrue(third > second);
        }
    }

    @Test
    void syntheticModeLeaderIsSelf() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("myNode")
            .controlPort(9300)
            .peers(singlePeer("myNode", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            assertEquals("myNode", svc.currentLeaderId());
            assertTrue(svc.isLeader());
            assertTrue(svc.ownsLease());
        }
    }

    @Test
    void syntheticModeLeaseAlwaysValid() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            for (int i = 0; i < 10; i++) {
                assertTrue(svc.ownsLease(), "lease should always be valid in synthetic mode");
                svc.tick();
            }
        }
    }

    @Test
    void syntheticModeIsSynthetic() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            assertTrue(svc.isSynthetic());
        }
    }

    @Test
    void closeIsIdempotent() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        var svc = LeaderElectionService.start(config);
        svc.close();
        svc.close(); // second call should not throw
    }

    @Test
    void getLastAppliedIndexReturnsZeroInSyntheticMode() throws Exception {
        var config = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();

        try (var svc = LeaderElectionService.start(config)) {
            assertEquals(0L, svc.getLastAppliedIndex());
        }
    }
}