package com.polyglotdb.ratis;

import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

/**
 * Cluster configuration for Ratis mode.
 *
 * <p>Identity invariants:
 * <ul>
 *   <li>{@code groupId} must be explicit. Loading from a properties file
 *       is allowed only if the file has a real {@code ratis.group.id} entry.</li>
 *   <li>The {@code nodeId} is supplied by the caller (the Builder). It is
 *       never silently derived from a path leaf.</li>
 *   <li>Cluster identity is persisted in {@code dataDir/.ratis-group-id}.
 *       On restart, if the persisted file disagrees with the current config,
 *       startup must fail hard.</li>
 * </ul>
 */
public class RatisClusterConfig {

    private static final Logger logger =
            LoggerFactory.getLogger(RatisClusterConfig.class);

    /** File inside the data dir that pins the Raft group identity. */
    public static final String GROUP_ID_MARKER = ".ratis-group-id";

    private final RaftGroupId groupId;
    private final String groupIdUuidString;
    private final List<RaftPeer> peers;
    private final String localNodeId;

    public RatisClusterConfig(RaftGroupId groupId, List<RaftPeer> peers, String localNodeId) {
        if (groupId == null) {
            throw new IllegalArgumentException("groupId cannot be null");
        }
        if (peers == null || peers.isEmpty()) {
            throw new IllegalArgumentException("peers cannot be null or empty");
        }
        if (localNodeId == null || localNodeId.isEmpty()) {
            throw new IllegalArgumentException("localNodeId cannot be null or empty");
        }
        this.groupId = groupId;
        this.groupIdUuidString = groupId.toString();
        this.peers = List.copyOf(peers);
        this.localNodeId = localNodeId;

        if (this.peers.stream().noneMatch(p -> p.getId().toString().equals(localNodeId))) {
            throw new IllegalArgumentException(
                "localNodeId '" + localNodeId + "' must appear in the peers list");
        }
    }

    /**
     * Build a config from explicit inputs.
     *
     * @param groupIdStr UUID-formatted string for the Raft group
     * @param peers      full peer list (must include the local node)
     * @param localNodeId identity of this node
     */
    public static RatisClusterConfig create(String groupIdStr, List<RaftPeer> peers, String localNodeId) {
        if (groupIdStr == null || groupIdStr.isEmpty()) {
            throw new IllegalArgumentException("groupId string cannot be null or empty");
        }
        UUID uuid;
        try {
            uuid = UUID.fromString(groupIdStr);
        } catch (IllegalArgumentException iae) {
            throw new IllegalArgumentException("groupId must be a UUID string, got: " + groupIdStr, iae);
        }
        return new RatisClusterConfig(RaftGroupId.valueOf(uuid), peers, localNodeId);
    }

    /**
     * Load config from a properties file.
     *
     * @param configFile properties file path
     * @param nodeId     identity of this node (must equal entry under {@code cluster.nodes})
     * @return loaded configuration
     * @throws IOException if file read fails
     * @throws IllegalArgumentException if config is malformed or {@code ratis.group.id} is missing
     */
    public static RatisClusterConfig load(Path configFile, String nodeId) throws IOException {
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId cannot be null or empty");
        }

        Properties props = new Properties();
        try (InputStream is = new FileInputStream(configFile.toFile())) {
            props.load(is);
        }

        // FAIL HARD on missing ratis.group.id rather than generating a random one.
        // Cluster identity must not drift across restarts.
        String groupIdStr = props.getProperty("ratis.group.id");
        if (groupIdStr == null || groupIdStr.isEmpty()) {
            throw new IllegalArgumentException(
                "ratis.group.id is required in " + configFile +
                ". Add a UUID-formatted value and retry.");
        }
        UUID parsed;
        try {
            parsed = UUID.fromString(groupIdStr);
        } catch (IllegalArgumentException iae) {
            throw new IllegalArgumentException(
                "ratis.group.id must be a UUID string, got: " + groupIdStr, iae);
        }
        RaftGroupId groupId = RaftGroupId.valueOf(parsed);

        List<RaftPeer> peers = parsePeers(props);

        if (peers.isEmpty()) {
            throw new IllegalArgumentException("No Ratis peers configured in " + configFile);
        }

        logger.info("Loaded Ratis cluster config: groupId={}, peers={}, localNodeId={}",
                groupId, peers.size(), nodeId);

        return new RatisClusterConfig(groupId, peers, nodeId);
    }

    private static List<RaftPeer> parsePeers(Properties props) {
        List<RaftPeer> peers = new ArrayList<>();

        // Preferred format: ratis.peers=node1:host1:9001,node2:host2:9002
        String peersStr = props.getProperty("ratis.peers", "");
        if (peersStr != null && !peersStr.isEmpty()) {
            for (String peer : peersStr.split(",")) {
                String[] parts = peer.trim().split(":");
                if (parts.length >= 3) {
                    String id = parts[0].trim();
                    String host = parts[1].trim();
                    int port = Integer.parseInt(parts[2].trim());
                    peers.add(RaftPeer.newBuilder()
                            .setId(id)
                            .setAddress(host + ":" + port)
                            .build());
                }
            }
            return peers;
        }

        // Alternate format: cluster.nodes=node1,node2,node3 + nodeX.url=http://host:port
        String clusterNodes = props.getProperty("cluster.nodes", "");
        if (clusterNodes == null || clusterNodes.isEmpty()) {
            return peers;
        }
        for (String node : clusterNodes.split(",")) {
            node = node.trim();
            String url = props.getProperty(node + ".url", "http://localhost:808" + (peers.size() + 1));
            String host = extractHost(url);
            int port = extractPort(url);
            peers.add(RaftPeer.newBuilder()
                    .setId(node)
                    .setAddress(host + ":" + port)
                    .build());
        }
        return peers;
    }

    private static String extractHost(String url) {
        if (url.startsWith("http://")) {
            url = url.substring(7);
        } else if (url.startsWith("https://")) {
            url = url.substring(8);
        }
        int colonIdx = url.indexOf(':');
        return colonIdx > 0 ? url.substring(0, colonIdx) : url;
    }

    private static int extractPort(String url) {
        if (url.startsWith("http://")) {
            url = url.substring(7);
        } else if (url.startsWith("https://")) {
            url = url.substring(8);
        }
        int colonIdx = url.indexOf(':');
        int slashIdx = url.indexOf('/');
        String portStr = url.substring(colonIdx + 1, slashIdx > 0 ? slashIdx : url.length());
        return Integer.parseInt(portStr);
    }

    public RaftGroup getRaftGroup() {
        return RaftGroup.valueOf(groupId, peers);
    }

    public RaftGroupId getGroupId() {
        return groupId;
    }

    /** UUID string form of the group id, used for persistence. */
    public String getGroupIdUuidString() {
        return groupIdUuidString;
    }

    public List<RaftPeer> getPeers() {
        return peers;
    }

    public String getLocalNodeId() {
        return localNodeId;
    }

    public RaftPeer getLocalPeer() {
        return peers.stream()
                .filter(p -> p.getId().toString().equals(localNodeId))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(
                    "Local peer '" + localNodeId + "' not found in peers " + peers));
    }

    public int getLocalPort() {
        String address = getLocalPeer().getAddress();
        int colonIdx = address.lastIndexOf(':');
        return Integer.parseInt(address.substring(colonIdx + 1));
    }

    public Path getStorageDir(Path dataDir) {
        return dataDir.resolve("ratis-storage");
    }

    /**
     * Persist the current group id into {@code dataDir/.ratis-group-id} so that
     * subsequent restarts can detect identity drift.
     *
     * <p>If the file already exists, its contents must equal the current
     * groupId — otherwise this method throws {@link IllegalStateException}.
     *
     * <p>The write is atomic (write-temp + rename).
     */
    public void assertAndPersistGroupId(Path dataDir) throws IOException {
        Path marker = dataDir.resolve(GROUP_ID_MARKER);
        if (Files.exists(marker)) {
            String existing = Files.readString(marker, StandardCharsets.UTF_8).trim();
            if (!existing.equals(groupIdUuidString)) {
                throw new IllegalStateException(
                    "Ratis group identity drift detected: dataDir was bound to group "
                    + existing + " but config says " + groupIdUuidString
                    + ". Refusing to start to prevent cluster split.");
            }
            // Already in sync — nothing to do.
            return;
        }
        Path tmp = dataDir.resolve(GROUP_ID_MARKER + ".tmp");
        try (OutputStream out = new FileOutputStream(tmp.toFile())) {
            out.write(groupIdUuidString.getBytes(StandardCharsets.UTF_8));
        }
        Files.move(tmp, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        logger.info("Persisted Ratis group id marker at {} (groupId={})", marker, groupIdUuidString);
    }
}
