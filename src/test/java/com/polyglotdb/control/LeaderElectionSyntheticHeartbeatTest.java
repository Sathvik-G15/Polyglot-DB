package com.polyglotdb.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the synthetic heartbeat that PR-2 introduced.
 *
 * <p>Before PR-2 the {@link SyntheticLeaderElection#tick()} method was
 * never invoked by any production code path, so {@code currentEpoch()}
 * stayed at {@code 1} forever. Phase-2 fence semantics on a single-node
 * deployment could not be exercised. The {@link LeaderElectionService}
 * heartbeat fixes that by scheduling a {@code tick()} call at every
 * {@link ControlPlaneProperties#HEARTBEAT_INTERVAL_MS}.
 *
 * <p>These tests construct a real {@link LeaderElectionService} in
 * single-node mode with a 50 ms heartbeat interval (the smallest value
 * the property setter will accept without distorting real timing) and
 * assert the epoch actually progresses.
 */
class LeaderElectionSyntheticHeartbeatTest {

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    void syntheticHeartbeatAdvancesEpochOverTime() throws Exception {
        ControlPlaneProperties props = ControlPlaneProperties.defaults();
        props.setHeartbeatInterval(50L);

        ControlPlaneConfig config = ControlPlaneConfig.builder()
                .nodeId("hb-node-1")
                .controlPort(19_000)
                .peers(java.util.List.of(new PeerInfo("hb-node-1", "127.0.0.1", 19_000)))
                .dataDir(tempDir)
                .properties(props)
                .build();

        LeaderElectionService svc = LeaderElectionService.start(config);
        try {
            long initialEpoch = svc.currentEpoch();
            // Wait for at least 5 heartbeat intervals (5 * 50 = 250 ms).
            TimeUnit.MILLISECONDS.sleep(300);
            long laterEpoch = svc.currentEpoch();
            assertTrue(laterEpoch > initialEpoch,
                    "synthetic heartbeat must advance epoch: was=" + initialEpoch +
                            ", later=" + laterEpoch);
        } finally {
            svc.close();
        }
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    void closeStopsSyntheticHeartbeat() throws Exception {
        ControlPlaneProperties props = ControlPlaneProperties.defaults();
        props.setHeartbeatInterval(50L);

        ControlPlaneConfig config = ControlPlaneConfig.builder()
                .nodeId("hb-node-2")
                .controlPort(19_001)
                .peers(java.util.List.of(new PeerInfo("hb-node-2", "127.0.0.1", 19_001)))
                .dataDir(tempDir)
                .properties(props)
                .build();

        LeaderElectionService svc = LeaderElectionService.start(config);
        // Allow at least one tick to confirm the heartbeat is live.
        TimeUnit.MILLISECONDS.sleep(120);
        long epochAtClose = svc.currentEpoch();
        svc.close();

        // After close, no further ticks should happen — sample multiple
        // times and assert non-monotonic (no extension) across the window.
        long firstSample = svc.currentEpoch();
        TimeUnit.MILLISECONDS.sleep(150);
        long secondSample = svc.currentEpoch();
        assertEquals(epochAtClose, firstSample, "no tick after close (sampling once)");
        assertEquals(firstSample, secondSample, "no tick after close (over 150ms window)");
        assertTrue(secondSample > 0L, "epoch should be > 0 even just after start");
    }
}
