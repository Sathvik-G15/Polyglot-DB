package com.polyglotdb.hybrid;

import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.PeerInfo;
import com.polyglotdb.replication.ReplicationConfig;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

/**
 * Bundles the {@link ControlPlaneConfig} (Raft group) and
 * {@link ReplicationConfig} (mesh data plane) for hybrid mode.
 *
 * <p>Phase-3 audit fix: {@link #validate()} enforces cross-config
 * consistency so the two views of the cluster agree at startup. The
 * pre-fix constructor only null-checked its arguments, allowing
 * silently misconfigured deployments (different local node IDs,
 * disjoint peer sets, port collisions, mismatched data dirs) to
 * boot and corrupt Phase-2 invariants I1/I4/I7 at runtime.
 */
public final class HybridConfig {

    private final ControlPlaneConfig controlPlaneConfig;
    private final ReplicationConfig replicationConfig;

    public HybridConfig(ControlPlaneConfig controlPlaneConfig,
                        ReplicationConfig replicationConfig) {
        this.controlPlaneConfig = Objects.requireNonNull(controlPlaneConfig, "controlPlaneConfig");
        this.replicationConfig  = Objects.requireNonNull(replicationConfig,  "replicationConfig");
    }

    public ControlPlaneConfig controlPlaneConfig() {
        return controlPlaneConfig;
    }

    public ReplicationConfig replicationConfig() {
        return replicationConfig;
    }

    /**
     * Throw {@link IllegalStateException} if the two configs disagree
     * on any cross-cutting invariant. Invoked from
     * {@code KVStore.Builder.build()} before the hybrid ctor runs.
     */
    public void validate() {
        String ctrlNode = controlPlaneConfig.nodeId();
        String replNode = replicationConfig.localNodeId();
        if (!Objects.equals(ctrlNode, replNode)) {
            throw new IllegalStateException(
                "HybridConfig nodeId mismatch: control-plane nodeId=" + ctrlNode
                + " but replication localNodeId=" + replNode
                + ". The local node must identify itself identically on both planes.");
        }

        Path ctrlData = controlPlaneConfig.dataDir();
        Path replData = replicationConfig.dataDir();
        if (ctrlData == null || replData == null) {
            throw new IllegalStateException(
                "HybridConfig dataDir must be non-null on both planes (ctrl="
                + ctrlData + ", repl=" + replData + ")");
        }
        // Allow the two planes to live in the same dir, in sibling
        // subdirectories of the same parent, or in a parent-child
        // relationship (e.g. controlPlane=dataDir, replication=dataDir/repl).
        // Reject only completely disjoint roots, which would silently
        // split identity-drift detection and truncate-window correctness
        // between the two planes.
        Path ctrlRoot = ctrlData.toAbsolutePath().normalize();
        Path replRoot = replData.toAbsolutePath().normalize();
        Path ctrlParent = ctrlRoot.getParent();
        Path replParent = replRoot.getParent();
        boolean sameDir  = ctrlRoot.equals(replRoot);
        boolean siblings = ctrlParent != null && ctrlParent.equals(replParent);
        boolean nestedCtrl = ctrlParent != null && ctrlParent.equals(replRoot);
        boolean nestedRepl = replParent != null && replParent.equals(ctrlRoot);
        if (!sameDir && !siblings && !nestedCtrl && !nestedRepl) {
            throw new IllegalStateException(
                "HybridConfig dataDir root mismatch: control-plane=" + ctrlRoot
                + " and replication=" + replRoot
                + " must be the same directory, siblings under the same parent, "
                + "or one nested under the other.");
        }

        Set<String> replPeers = replicationConfig.clusterNodes().keySet();
        for (PeerInfo p : controlPlaneConfig.peers()) {
            if (!replPeers.contains(p.nodeId())) {
                throw new IllegalStateException(
                    "HybridConfig peer set mismatch: control-plane peer '" + p.nodeId()
                    + "' is not present in replicationConfig.clusterNodes="
                    + replPeers + ". The Raft group must be a subset of the mesh peer set.");
            }
        }

        int ctrlPort = controlPlaneConfig.controlPort();
        int replPort = replicationConfig.httpPort();
        if (ctrlPort == replPort) {
            throw new IllegalStateException(
                "HybridConfig port collision: controlPort=" + ctrlPort
                + " and httpPort=" + replPort + " must be distinct.");
        }
    }

    // ---------- Phase-3 properties-file loader (CLI bridge) ----------

    /**
     * Load a {@link HybridConfig} from a {@code cluster.conf}-style properties file.
     *
     * <p>Recognised keys:
     * <ul>
     *   <li>{@code node.id}, {@code node.http.port}, {@code node.data.dir} —
     *       replication local node identity (also used as the control-plane
     *       local {@code nodeId}).</li>
     *   <li>{@code cluster.nodes} + {@code <nodeId>.url = http://host:port} —
     *       replication mesh membership.</li>
     *   <li>{@code ratis.peers = id1:host1:port1,id2:host2:port2,...} —
     *       control-plane Raft group. The local entry's port becomes
     *       {@code controlPort}; the rest become {@link PeerInfo}s.</li>
     *   <li>All {@code replication.*} tuning keys are forwarded to
     *       {@link ReplicationConfig#load(Properties)}.</li>
     *   <li>{@code ratis.group.id} (optional) is forwarded to the
     *       control-plane builder; if absent a fresh UUID is generated on
     *       first build (via {@link ControlPlaneConfig.Builder#groupId(String)}).</li>
     * </ul>
     *
     * <p>The two configs are constructed, {@link #validate()}d, and returned.
     *
     * @throws IllegalArgumentException on any parse or validation error
     */
    public static HybridConfig load(Path configPath) {
        Objects.requireNonNull(configPath, "configPath");
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(configPath)) {
            props.load(in);
        } catch (IOException ioe) {
            throw new IllegalArgumentException(
                "Failed to read hybrid config from " + configPath, ioe);
        }
        return load(props);
    }

    /** Properties overload — see {@link #load(Path)} for the key schema. */
    public static HybridConfig load(Properties props) {
        Objects.requireNonNull(props, "props");

        ReplicationConfig repl = ReplicationConfig.load(props);
        ControlPlaneConfig  ctrl = buildControlPlaneConfig(props, repl);

        HybridConfig hc = new HybridConfig(ctrl, repl);
        hc.validate();
        return hc;
    }

    private static ControlPlaneConfig buildControlPlaneConfig(Properties props,
                                                              ReplicationConfig repl) {
        String ratisPeersRaw = props.getProperty("ratis.peers");
        if (ratisPeersRaw == null || ratisPeersRaw.isBlank()) {
            throw new IllegalArgumentException(
                "HybridConfig: ratis.peers is required (format: id:host:port,...)");
        }

        List<PeerInfo> peers = new ArrayList<>();
        int localCtrlPort = -1;
        String localNodeId = repl.localNodeId();
        boolean localFound = false;
        for (String entry : ratisPeersRaw.split(",")) {
            String token = entry.trim();
            if (token.isEmpty()) continue;
            int c1 = token.indexOf(':');
            int c2 = token.lastIndexOf(':');
            if (c1 < 0 || c1 == c2) {
                throw new IllegalArgumentException(
                    "HybridConfig: malformed ratis.peers entry '" + token
                    + "' (expected id:host:port)");
            }
            String id   = token.substring(0, c1);
            String host = token.substring(c1 + 1, c2);
            int port    = Integer.parseInt(token.substring(c2 + 1));
            if (id.isBlank() || host.isBlank() || port < 1 || port > 65535) {
                throw new IllegalArgumentException(
                    "HybridConfig: invalid ratis.peers entry '" + token + "'");
            }
            peers.add(new PeerInfo(id, host, port));
            if (id.equals(localNodeId)) {
                localCtrlPort = port;
                localFound = true;
            }
        }
        if (!localFound) {
            throw new IllegalArgumentException(
                "HybridConfig: ratis.peers does not contain local nodeId '"
                + localNodeId + "' (entries: " + peers + ")");
        }

        ControlPlaneConfig.Builder b = ControlPlaneConfig.builder()
            .nodeId(localNodeId)
            .controlPort(localCtrlPort)
            .peers(peers)
            .dataDir(repl.dataDir());

        String groupId = props.getProperty("ratis.group.id");
        if (groupId != null && !groupId.isBlank()) {
            b.groupId(groupId.trim());
        }
        return b.build();
    }
}
