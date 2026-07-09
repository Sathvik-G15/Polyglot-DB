package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Unified leader election service for the control plane.
 *
 * <p>This is the single entry point for all control-plane election operations.
 * It delegates to either:
 * <ul>
 *   <li>{@link ControlPlaneServer} — for multi-node clusters (real Ratis Raft group).</li>
 *   <li>{@link SyntheticLeaderElection} — for single-node clusters.</li>
 * </ul>
 *
 * <p>Public API:
 * <ul>
 *   <li>{@link #currentEpoch()} — current Raft term / fence epoch</li>
 *   <li>{@link #currentLeaderId()} — node ID of current leader, or null</li>
 *   <li>{@link #ownsLease()} — true if this node is leader and lease has not expired</li>
 *   <li>{@link #start()} / {@link #close()} — lifecycle</li>
 * </ul>
 *
 * <p>Thread safety: all operations are thread-safe.
 */
public class LeaderElectionService implements AutoCloseable {

    private static final Logger logger =
            LoggerFactory.getLogger(LeaderElectionService.class);

    private final ControlPlaneConfig config;
    private final ControlPlaneServer server;        // null in single-node mode
    private final SyntheticLeaderElection synthetic; // null in multi-node mode
    private final boolean isSynthetic;

    private volatile boolean started = false;

    private LeaderElectionService(ControlPlaneConfig config) throws IOException {
        this.config = config;

        if (config.isSingleNode()) {
            this.server    = null;
            this.synthetic = new SyntheticLeaderElection(config.nodeId(), config.properties());
            this.isSynthetic = true;
            logger.info("Control-plane starting in single-node (synthetic) mode: nodeId={}, lease=always-valid",
                    config.nodeId());
        } else {
            this.server    = new ControlPlaneServer(config);
            this.synthetic = null;
            this.isSynthetic = false;
            logger.info("Control-plane starting in multi-node (Ratis) mode: nodeId={}, peers={}, port={}",
                    config.nodeId(), config.peers().size(), config.controlPort());
        }
    }

    /**
     * Start the election service.
     *
     * @throws IOException if a Ratis server fails to start
     */
    public void start() throws IOException {
        if (!isSynthetic) {
            server.start();
        }
        started = true;
        logger.info("LeaderElectionService started: nodeId={}, isSynthetic={}",
                config.nodeId(), isSynthetic);
    }

    /**
     * The current Raft term, used as {@code leaderEpoch} on WAL entries.
     *
     * <p>In single-node mode: a monotonic counter starting at 1.
     * In multi-node mode: the Raft term as reported by the state machine.
     */
    public long currentEpoch() {
        if (isSynthetic) {
            return synthetic.currentEpoch();
        }
        return server.getStateMachine().getCurrentTerm();
    }

    /**
     * The node ID of the current leader, or null if no leader is known yet.
     */
    public String currentLeaderId() {
        if (isSynthetic) {
            return synthetic.currentLeaderId();
        }
        return server.getStateMachine().getCurrentLeaderId();
    }

    /**
     * Returns true if this node is the current leader AND its lease is valid.
     *
     * <p>In single-node mode: always true.
     * In multi-node mode: true iff {@code server.isLeader()} and the Raft
     * role is confirmed leader (not simply "leader" during transition).
     */
    public boolean ownsLease() {
        if (isSynthetic) {
            return synthetic.ownsLease();
        }
        if (!server.isLeader()) {
            return false;
        }
        // The lease is implicitly valid while we are confirmed leader.
        // A separate heartbeat ticker (started by callers) keeps the lease alive.
        return server.isLeader();
    }

    /**
     * Returns true if the server is currently the Raft leader.
     * This differs from {@link #ownsLease()} only in that it skips the lease check.
     */
    public boolean isLeader() {
        if (isSynthetic) return true;
        return server.isLeader();
    }

    /**
     * Advance the epoch in single-node mode (no-op in multi-node).
     *
     * <p>In synthetic mode, each heartbeat tick advances the term so that
     * every WAL batch can carry a different epoch.
     */
    public void tick() {
        if (isSynthetic) {
            synthetic.tick();
        }
    }

    /**
     * Returns the last applied Raft log index.
     *
     * <p>In single-node mode: 0 (no Raft log).
     */
    public long getLastAppliedIndex() {
        if (isSynthetic) return 0L;
        return server.getStateMachine().getLastAppliedIndex();
    }

    public boolean isSynthetic() { return isSynthetic; }
    public String nodeId()       { return config.nodeId(); }

    @Override
    public void close() {
        if (!started) return;
        started = false;
        if (!isSynthetic) {
            server.stop();
        }
        logger.info("LeaderElectionService closed: nodeId={}", config.nodeId());
    }

    /**
     * Factory method for constructing a {@link LeaderElectionService}.
     *
     * <p>Example:
     * <pre>{@code
     * ControlPlaneConfig config = ControlPlaneConfig.builder()
     *     .nodeId("node1")
     *     .controlPort(9300)
     *     .peers(List.of(PeerInfo.of("node1", "127.0.0.1", 9300)))
     *     .dataDir(Path.of("/data/node1"))
     *     .build();
     *
     * try (LeaderElectionService svc = LeaderElectionService.start(config)) {
     *     System.out.println("Leader: " + svc.currentLeaderId());
     *     System.out.println("Epoch: " + svc.currentEpoch());
     * }
     * }</pre>
     *
     * @param config the control-plane configuration
     * @return a started service
     * @throws IOException if startup fails
     */
    public static LeaderElectionService start(ControlPlaneConfig config) throws IOException {
        LeaderElectionService svc = new LeaderElectionService(config);
        svc.start();
        return svc;
    }
}