package com.polyglotdb.control;

import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Thin wrapper around a Ratis {@link RaftServer} for the control-plane group.
 *
 * <p>This class is NOT instantiated for single-node clusters (use
 * {@link SyntheticLeaderElection} instead).
 *
 * <p>Lifecycle:
 * <pre>{@code
 * ControlPlaneServer server = new ControlPlaneServer(config);
 * server.start();
 * // use server...
 * server.stop();
 * }</pre>
 *
 * <p>Thread safety: this class is thread-safe. All Raft operations are handled
 * by the Ratis thread pool.
 */
public class ControlPlaneServer {

    private static final Logger logger =
            LoggerFactory.getLogger(ControlPlaneServer.class);

    private final ControlPlaneConfig config;
    private final Path snapshotRoot;
    private final RaftServer server;
    private final LeaderOnlyStateMachine stateMachine;
    /** Phase-3 audit fix: idempotency gate so a double-stop is safe. */
    private final java.util.concurrent.atomic.AtomicBoolean stopped =
        new java.util.concurrent.atomic.AtomicBoolean(false);

    public ControlPlaneServer(ControlPlaneConfig config) {
        this.config = config;

        Path storageDir = config.storageDir();
        this.snapshotRoot = storageDir.resolve("snapshots");
        try {
            Files.createDirectories(storageDir);
        } catch (IOException e) {
            throw new UncheckedIOException(
                "Failed to create control-plane storage dir: " + storageDir, e);
        }

        RaftProperties properties = new RaftProperties();
        GrpcConfigKeys.Server.setPort(properties, config.controlPort());
        properties.set("raft.server.storage.dir", storageDir.toString());

        properties.setLong("raft.server.snapshot.auto.trigger.threshold.entry_count",
                config.properties().getSnapshotTriggerCount());

        this.stateMachine = new LeaderOnlyStateMachine(snapshotRoot);
        try {
            this.server = RaftServer.newBuilder()
                    .setGroup(config.raftGroup())
                    .setServerId(RaftPeerId.valueOf(config.nodeId()))
                    .setStateMachine(stateMachine)
                    .setProperties(properties)
                    .build();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to build RaftServer", e);
        }
    }

    public void start() throws IOException {
        server.start();
        logger.info("Control-plane Raft server started: nodeId={} port={} groupId={}",
                config.nodeId(), config.controlPort(), config.groupId());
    }

    public void stop() {
        // Phase-3 audit fix: idempotent stop. Pre-fix a second call
        // re-invoked server.close() which Ratis rejects with an
        // IllegalStateException ("RaftServer is closed"). The wrapper
        // KVStore.close() calls stop() exactly once but the
        // LeaderElectionService.close() does NOT also call
        // ControlPlaneServer.stop() (only multi-node branch does), and
        // shutdown handlers can race; idempotency costs nothing.
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        if (server != null) {
            try {
                server.close();
                logger.info("Control-plane Raft server stopped: nodeId={}", config.nodeId());
            } catch (IOException e) {
                logger.error("Error stopping control-plane Raft server", e);
            }
        }
    }

    public RaftServer getRaftServer()                      { return server; }
    public LeaderOnlyStateMachine getStateMachine()        { return stateMachine; }
    public String getNodeId()                               { return config.nodeId(); }

    public boolean isLeader() {
        try {
            for (RaftGroupId gid : server.getGroupIds()) {
                return server.getDivision(gid).getInfo().isLeader();
            }
            return false;
        } catch (Exception e) {
            logger.warn("Error checking leadership for nodeId={}", config.nodeId(), e);
            return false;
        }
    }

    /**
     * Phase-3 audit fix P0-4: read the current leader id directly from
     * Ratis's authoritative source ({@code getDivision(gid).getInfo()})
     * rather than the state-machine's {@link LeaderOnlyStateMachine
     * #currentLeaderId} field. Pre-fix, the SM field was only set on
     * snapshot load (no Ratis callback updates it), so the value
     * returned by this method would become stale as soon as the leader
     * rotated after startup. Stale leader ids propagated into the
     * {@code x-polyglotdb-leader} gRPC trailer and into the
     * {@code NotLeaderException} leader-id, sending clients to a dead
     * (or pre-rotation) leader indefinitely.
     */
    public String getCurrentLeaderId() {
        try {
            for (RaftGroupId gid : server.getGroupIds()) {
                org.apache.ratis.protocol.RaftPeerId leaderId =
                    server.getDivision(gid).getInfo().getLeaderId();
                if (leaderId == null) return null;
                return leaderId.toString();
            }
            return null;
        } catch (Exception e) {
            logger.warn("Error fetching current leader for nodeId={}", config.nodeId(), e);
            return stateMachine.getCurrentLeaderId();
        }
    }

    public long getCurrentTerm() {
        return stateMachine.getCurrentTerm();
    }

    public long getLastAppliedIndex() {
        return stateMachine.getLastAppliedIndex();
    }

    public String getRole() {
        try {
            for (RaftGroupId gid : server.getGroupIds()) {
                return server.getDivision(gid).getInfo().getCurrentRole().toString();
            }
            return "NO_GROUP";
        } catch (Exception e) {
            return "ERROR: " + e.getMessage();
        }
    }
}