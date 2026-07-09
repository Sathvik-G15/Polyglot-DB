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

    public String getCurrentLeaderId() {
        return stateMachine.getCurrentLeaderId();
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