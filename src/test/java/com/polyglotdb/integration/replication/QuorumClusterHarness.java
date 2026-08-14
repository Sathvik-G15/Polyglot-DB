package com.polyglotdb.integration.replication;

import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.KVStore;
import com.polyglotdb.replication.ReplicationConfig;

/**
 * In-process 3-node (or N-node) PolyglotDB cluster harness for testing
 * the QUORUM_REPLICATED WAL mode end-to-end without real network sockets.
 *
 * <p>Each node gets:
 * <ul>
 *   <li>its own {@link Path dataDir}</li>
 *   <li>a {@link ReplicationConfig} wired to point at the other nodes'</li>
 *   <li>a {@link KVStore} opened in replication mode (single-node
 *       constructor; the hybrid + Ratis paths are not invoked)</li>
 * </ul>
 *
 * <p>Ports are allocated via {@link ServerSocket} bind-then-close to
 * find a free ephemeral port, so two harnesses can co-exist in the same
 * JVM without collision.
 *
 * <p>The harness wires up a real Netty replication server + per-peer
 * replication client per node (KVStore's replication-mode constructor
 * does this internally), so each {@code put()} on any node flows:
 *
 * <pre>
 *   Writer → KVStore.put → WAL.appendAsync → Buffered write →
 *   replicate to N-1 peers (parallel via Netty PUSH) →
 *   wait M-of-N peer ACKs (in-process netty loop, low RTT) →
 *   background fsync thread closes durability gap.
 * </pre>
 *
 * <p>Phase-5c work product. Used by the YCSB benchmarks to measure
 * real cluster throughput with replicated-quorum durability.
 */
public final class QuorumClusterHarness implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(QuorumClusterHarness.class);

    /** A single node in the in-process cluster. */
    public static final class Node implements AutoCloseable {
        public final String nodeId;
        public final int port;
        public final Path dataDir;
        public final ReplicationConfig replicationConfig;
        public final KVStore store;

        Node(String nodeId, int port, Path dataDir,
             ReplicationConfig replicationConfig, KVStore store) {
            this.nodeId = nodeId;
            this.port = port;
            this.dataDir = dataDir;
            this.replicationConfig = replicationConfig;
            this.store = store;
        }

        @Override
        public void close() {
            try { store.close(); } catch (Exception e) {
                logger.warn("Error closing node {} store: {}", nodeId, e.toString());
            }
        }
    }

    private final List<Node> nodes;
    private final int size;

    private QuorumClusterHarness(List<Node> nodes) {
        this.nodes = nodes;
        this.size = nodes.size();
    }

    public List<Node> nodes() { return nodes; }
    public Node node(int idx) { return nodes.get(idx); }
    public Node node(String nodeId) {
        for (Node n : nodes) {
            if (n.nodeId.equals(nodeId)) return n;
        }
        throw new IllegalArgumentException("Unknown node: " + nodeId);
    }

    /**
     * True if every node has reported HELLO_ACK from every peer.
     * Public so throughput tests can wait for full cluster convergence
     * before driving the measured workload.
     */
    public boolean checkAllConnected() {
        for (Node n : nodes) {
            com.polyglotdb.replication.ReplicationManager mgr =
                n.store.getReplicationManager();
            if (mgr == null) return false;
            for (Node peer : nodes) {
                if (peer == n) continue;
                com.polyglotdb.replication.ReplicationPeerState state =
                    mgr.getPeerState(peer.nodeId);
                if (state == null) return false;
                if (state.state() == com.polyglotdb.replication.ReplicationState.FAILED) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * PR-2: poll {@link #checkAllConnected()} for up to {@code timeoutMs}
     * milliseconds, returning true on convergence and false on timeout.
     * Throughput tests use this to ensure the cluster is warm before
     * driving the measured workload — without warm-up, the leader's
     * first batch of writes pays the full {@code writeQuorumTimeoutMs}
     * waiting for peer ACKs that never arrive (the per-peer push queue
     * is populated only after {@code onPeerConnected} fires).
     */
    public boolean waitForConvergence(long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (checkAllConnected()) return true;
            Thread.sleep(100L);
        }
        return false;
    }
    public int size() { return size; }

    /**
     * Build an N-node in-process cluster rooted at {@code baseDataDir}.
     * The harness allocates free ports, writes a {@code cluster.conf}
     * shape via {@link ReplicationConfig#load(Properties)} per node,
     * and opens the KVStore for each.
     *
     * @param size           cluster size (>= 2)
     * @param baseDataDir    parent directory; node data dirs are
     *                        created as {@code baseDataDir/node-<i>/}
     * @param writeQuorumSize M for QUORUM_REPLICATED (typically 2)
     */
    public static QuorumClusterHarness start(int size, Path baseDataDir,
                                             int writeQuorumSize) throws Exception {
        if (size < 2) {
            throw new IllegalArgumentException("Cluster size must be >= 2, got: " + size);
        }

        // Step 1: allocate free ports.
        Map<String, Integer> ports = new HashMap<>();
        Map<String, URI> urls = new HashMap<>();
        List<Node> nodes = new ArrayList<>(size);

        for (int i = 0; i < size; i++) {
            String nodeId = "node" + (char) ('A' + i);
            int port = findFreePort();
            ports.put(nodeId, port);
            urls.put(nodeId, URI.create("http://127.0.0.1:" + port));
        }

        // Step 2: build ReplicationConfig + KVStore for each node.
        for (int i = 0; i < size; i++) {
            String nodeId = "node" + (char) ('A' + i);
            int port = ports.get(nodeId);
            Path dataDir = baseDataDir.resolve(nodeId);
            dataDir.toFile().mkdirs();

            Properties props = new Properties();
            props.setProperty("node.id", nodeId);
            props.setProperty("node.http.port", String.valueOf(port));
            props.setProperty("node.data.dir", dataDir.toString());
            StringBuilder peers = new StringBuilder();
            for (int j = 0; j < size; j++) {
                if (j > 0) peers.append(',');
                peers.append("node").append((char) ('A' + j));
            }
            props.setProperty("cluster.nodes", peers.toString());
            for (Map.Entry<String, URI> e : urls.entrySet()) {
                props.setProperty(e.getKey() + ".url", e.getValue().toString());
            }
            // Phase-5: tight quorum timing so the harness test is fast.
            // The 200ms write-quorum timeout caps the worst-case writer
            // stall when peer ACKs are slow; the inline-fsync fallback in
            // WALShard.GroupCommitWorker ensures durability either way.
            // The 10ms periodic fsync cadence ensures the follower's
            // background durability gap is bounded.
            //
            // PR-2: throughput tests call h.waitForConvergence() before
            // measuring, so the cluster is warm and peer ACKs arrive
            // in microseconds. 200ms is enough headroom for an
            // occasional slow ack; in steady-state the QUORUM path
            // returns in ~1ms.
            props.setProperty("replication.write.quorum.size", String.valueOf(writeQuorumSize));
            props.setProperty("replication.write.quorum.timeout.ms", "200");
            props.setProperty("replication.periodic.peer.sync.interval.ms", "10");

            ReplicationConfig cfg = ReplicationConfig.load(props);
            logger.info("Harness: starting {} on port {} (dataDir={})", nodeId, port, dataDir);

            KVStore store = new KVStore.Builder()
                .dataDir(dataDir)
                .replicationConfig(cfg)
                .build();

            logger.info("Harness: {} opened; replication server localUrl={}",
                nodeId, cfg.localNodeUrl());
            nodes.add(new Node(nodeId, port, dataDir, cfg, store));
        }

        // Step 3: poll for cluster convergence. The Netty client's
        // connect() retries with exponential backoff (1s, 2s, 4s, ...)
        // on connection-refused, so we poll every 200ms for up to 30s.
        QuorumClusterHarness harness = new QuorumClusterHarness(nodes);
        long deadline = System.nanoTime() + 30_000_000_000L;
        boolean converged = false;
        while (System.nanoTime() < deadline) {
            converged = harness.checkAllConnected();
            if (converged) break;
            Thread.sleep(200L);
        }
        if (!converged) {
            logger.warn("Harness: cluster did not fully converge within 30s; continuing");
        } else {
            logger.info("Harness: cluster converged");
        }
        return harness;
    }

    /** Find a free ephemeral port by binding then closing a ServerSocket. */
    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Override
    public void close() {
        for (Node n : nodes) {
            try { n.close(); } catch (Exception e) {
                logger.warn("Error closing harness node {}: {}", n.nodeId, e.toString());
            }
        }
    }
}
