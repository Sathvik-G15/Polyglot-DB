package com.polyglotdb.control;

import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * Configuration for the control-plane Raft group.
 *
 * <p>The control-plane Raft group is responsible ONLY for leader election —
 * it does NOT replicate data. Its state machine stores {@code {leaderId, term}}.
 *
 * <p>Identity: each cluster is identified by a UUID. This UUID is persisted
 * in {@code dataDir/.ratis-group-id} and verified on every restart.
 *
 * <p>Usage:
 * <pre>{@code
 * ControlPlaneConfig config = ControlPlaneConfig.builder()
 *     .nodeId("node1")
 *     .controlPort(9300)
 *     .peers(List.of(
 *         PeerInfo.of("node1", "127.0.0.1", 9300),
 *         PeerInfo.of("node2", "127.0.0.1", 9301)
 *     ))
 *     .dataDir(Path.of("/data/node1"))
 *     .build();
 * }</pre>
 *
 * <p>Single-node mode (synthetic election): provide exactly one peer.
 * See {@link ControlPlaneConfig#isSingleNode()}.
 */
public class ControlPlaneConfig {

    private static final Logger logger =
            LoggerFactory.getLogger(ControlPlaneConfig.class);

    private final String nodeId;
    private final List<PeerInfo> peers;
    private final int controlPort;
    private final String groupId;
    private final Path dataDir;
    private final ControlPlaneProperties properties;

    private RaftGroup raftGroup;
    private RaftPeer localRaftPeer;

    private ControlPlaneConfig(Builder b) {
        this.nodeId         = b.nodeId;
        this.peers          = List.copyOf(b.peers);
        this.controlPort    = b.controlPort;
        this.groupId        = b.groupId != null ? ClusterIdentity.validateUuid(b.groupId) : ClusterIdentity.generateNew();
        this.dataDir        = b.dataDir;
        this.properties     = b.properties != null ? b.properties : ControlPlaneProperties.defaults();

        validate();
        initRaftGroup();
    }

    private void validate() {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId is required");
        }
        if (peers.isEmpty()) {
            throw new IllegalArgumentException("peers list cannot be empty");
        }
        if (controlPort < 1 || controlPort > 65535) {
            throw new IllegalArgumentException("controlPort must be in [1, 65535], got: " + controlPort);
        }
        if (dataDir == null) {
            throw new IllegalArgumentException("dataDir is required");
        }
        if (peers.stream().noneMatch(p -> p.nodeId().equals(nodeId))) {
            throw new IllegalArgumentException(
                "nodeId '" + nodeId + "' must appear in the peers list");
        }
        if (isSingleNode() && peers.size() != 1) {
            throw new IllegalArgumentException(
                "Single-node mode requires exactly 1 peer, got " + peers.size());
        }
        properties.validate();
    }

    private void initRaftGroup() {
        List<RaftPeer> raftPeers = peers.stream()
            .map(p -> RaftPeer.newBuilder()
                .setId(p.nodeId())
                .setAddress(p.address())
                .build())
            .toList();

        RaftGroupId groupIdObj = RaftGroupId.valueOf(
            java.util.UUID.fromString(this.groupId));

        this.raftGroup = RaftGroup.valueOf(groupIdObj, raftPeers);

        this.localRaftPeer = raftPeers.stream()
            .filter(p -> p.getId().toString().equals(nodeId))
            .findFirst()
            .orElseThrow(() -> new IllegalStateException(
                "Local peer not found: " + nodeId));
    }

    /**
     * Returns true if this node is the only member of the cluster.
     * In this mode, no Raft server is started — a synthetic monotonic
     * epoch source is used instead.
     */
    public boolean isSingleNode() {
        return peers.size() == 1;
    }

    /**
     * Persist / verify cluster identity against the on-disk marker.
     *
     * @throws IOException on I/O failure
     * @throws ClusterIdentity.IdentityDriftException if identity does not match
     */
    public void assertAndPersistIdentity() throws IOException {
        ClusterIdentity.assertAndPersist(dataDir, groupId);
    }

    // -- accessors --

    public String nodeId()                    { return nodeId; }
    public List<PeerInfo> peers()             { return peers; }
    public int controlPort()                  { return controlPort; }
    public String groupId()                   { return groupId; }
    public Path dataDir()                     { return dataDir; }
    public ControlPlaneProperties properties(){ return properties; }
    public RaftGroup raftGroup()              { return raftGroup; }
    public RaftPeer localPeer()               { return localRaftPeer; }
    public RaftPeerId localPeerId()          { return localRaftPeer.getId(); }

    /** Directory for Ratis server-side storage (inside dataDir). */
    public Path storageDir() {
        return dataDir.resolve("control-plane-storage");
    }

    // -- Builder --

    public static Builder builder() { return new Builder(); }

    public static class Builder {
        private String nodeId;
        private List<PeerInfo> peers = List.of();
        private int controlPort;
        private String groupId;       // null means generate on first build
        private Path dataDir;
        private ControlPlaneProperties properties;

        public Builder nodeId(String nodeId)              { this.nodeId = nodeId; return this; }
        public Builder peers(List<PeerInfo> peers)        { this.peers = peers; return this; }
        public Builder controlPort(int port)              { this.controlPort = port; return this; }
        public Builder groupId(String uuid)               { this.groupId = uuid; return this; }
        public Builder dataDir(Path path)                { this.dataDir = path; return this; }
        public Builder properties(ControlPlaneProperties p) { this.properties = p; return this; }

        public ControlPlaneConfig build() {
            return new ControlPlaneConfig(this);
        }
    }
}