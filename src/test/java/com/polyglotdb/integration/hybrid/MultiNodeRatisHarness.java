package com.polyglotdb.integration.hybrid;

import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.ControlPlaneProperties;
import com.polyglotdb.control.ControlPlaneServer;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.control.PeerInfo;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.server.RaftServer;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Multi-node Ratis harness for hybrid-cluster integration tests.
 *
 * <p>Spins up N controllers ({@link ControlPlaneConfig}s) in the SAME JVM,
 * each pointing at a fresh {@link Path} for storage and a random port for
 * its control-plane port. Centralises:
 * <ul>
 *   <li>port allocation so two parallel tests do not collide;</li>
 *   <li>cluster identity (a single UUID stamped into every node's
 *       {@code .ratis-group-id} so they actually form one Ratis
 *       group, not three);</li>
 *   <li>shutdown of every {@link LeaderElectionService} on close.</li>
 * </ul>
 *
 * <p>The harness is intentionally light: it does NOT spawn the data plane
 * (RocksDB engines, replication managers). It is the control-plane-only
 * analogue of {@link HybridClusterHarness}. Multi-node DATA-plane tests
 * remain under {@code integration/hybrid/} and use this harness via its
 * public {@link LeaderElectionService} handles.
 *
 * <p>Created by PR-7 to address the Phase-2 plan claim of "15 multi-node
 * tests under the hybrid-tests profile": we have a real Ratis harness so
 * future multi-node tests can attach.
 */
public class MultiNodeRatisHarness implements AutoCloseable {

    /**
     * One controller's wiring inside this harness.
     */
    public static final class Node {
        public final String nodeId;
        public final int controlPort;
        public final Path dataDir;
        public final LeaderElectionService service;

        Node(String nodeId, int controlPort, Path dataDir, LeaderElectionService service) {
            this.nodeId = nodeId;
            this.controlPort = controlPort;
            this.dataDir = dataDir;
            this.service = service;
        }

        @Override
        public String toString() {
            return "Node{" + nodeId + " @ 127.0.0.1:" + controlPort + "}";
        }
    }

    private final List<Node> nodes = new ArrayList<>();

    /**
     * Construct a harness with {@code size} controllers laid out under
     * {@code root}. Each node picks a fresh random port.
     *
     * @param size  number of nodes to start (must be {@code >= 3} for a real
     *              Raft quorum — the harness refuses to build a 1- or
     *              2-node group because {@code ControlPlaneConfig.isSingleNode()}
     *              would route them to synthetic instead of Ratis)
     * @param root  parent directory under which each node's data dir is created
     */
    public MultiNodeRatisHarness(int size, Path root) throws IOException {
        if (size < 3) {
            throw new IllegalArgumentException(
                    "MultiNodeRatisHarness requires >=3 nodes; got: " + size);
        }
        Files.createDirectories(root);

        // Same Raft group identity across all nodes so they actually form
        // one cluster group rather than three isolated clusters.
        String groupUuid = UUID.randomUUID().toString();

        // Allocate ports first so each node's PeerInfo references real
        // ports even before the Ratis server binds.
        int[] ports = new int[size];
        for (int i = 0; i < size; i++) {
            ports[i] = findFreePort();
        }

        // Phase 1 — construct (but do not start) every ControlPlaneConfig.
        ControlPlaneConfig[] configs = new ControlPlaneConfig[size];
        for (int i = 0; i < size; i++) {
            String nodeId = "node-" + i;
            Path nodeDir = root.resolve(nodeId);
            Files.createDirectories(nodeDir);

            List<PeerInfo> peers = new ArrayList<>();
            for (int j = 0; j < size; j++) {
                peers.add(new PeerInfo("node-" + j, "127.0.0.1", ports[j]));
            }
            // ControlPlaneProperties tuned for quick tests: tight
            // election windows so convergence happens in ~250-300 ms
            // rather than the production-default 1500-3000 ms.
            ControlPlaneProperties props = new ControlPlaneProperties();
            props.setElectionTimeoutMin(300);
            props.setElectionTimeoutMax(600);
            props.setLeaseTimeout(150);
            props.setHeartbeatInterval(50);

            configs[i] = ControlPlaneConfig.builder()
                    .nodeId(nodeId)
                    .controlPort(ports[i])
                    .peers(peers)
                    .dataDir(nodeDir)
                    .groupId(groupUuid)
                    .properties(props)
                    .build();
        }

        // Phase 2 — start every LeaderElectionService via the public factory.
        // The first leader emerges shortly after the first heartbeat tick
        // (50 ms in test mode, but Ratis itself usually takes ~250 ms to
        // elect).
        for (int i = 0; i < size; i++) {
            ControlPlaneConfig cfg = configs[i];
            LeaderElectionService svc;
            try {
                svc = LeaderElectionService.start(cfg);
            } catch (IOException io) {
                // Roll back anything already started before we propagate.
                close();
                throw new IOException("Failed to start Ratis for " + cfg.nodeId(), io);
            }
            nodes.add(new Node(cfg.nodeId(), ports[i],
                    root.resolve(cfg.nodeId()), svc));
        }
    }

    public List<Node> nodes() {
        return List.copyOf(nodes);
    }

    /**
     * Identify the currently-leading node by polling
     * {@link LeaderElectionService#isLeader()}. Returns {@code null} if
     * none has yet become leader (very early after construction).
     */
    public Node currentLeader() {
        for (Node n : nodes) {
            if (n.service.isLeader()) {
                return n;
            }
        }
        return null;
    }

    @Override
    public void close() {
        for (Node n : nodes) {
            try {
                n.service.close();
            } catch (Exception e) {
                // best-effort; log and continue
                System.err.println("Failed to close " + n + ": " + e.getMessage());
            }
        }
        nodes.clear();
    }

    /**
     * Find an unused TCP port in the test machine's ephemeral range.
     * Used to keep parallel surefire forks from bonding the same port.
     */
    private static int findFreePort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0)) {
            return ss.getLocalPort();
        }
    }
}
