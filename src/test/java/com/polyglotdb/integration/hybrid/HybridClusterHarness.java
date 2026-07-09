package com.polyglotdb.integration.hybrid;

import com.polyglotdb.KVStore;
import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.control.PeerInfo;
import com.polyglotdb.control.StaleLeaderEvent;
import com.polyglotdb.control.StaleLeaderObserver;
import com.polyglotdb.hybrid.HybridConfig;
import com.polyglotdb.hybrid.HybridReplicationCoordinator;
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManagerImpl;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public final class HybridClusterHarness implements AutoCloseable {

    private static final AtomicInteger PORT_BASE = new AtomicInteger(
            20000 + new Random().nextInt(20000));
    private static final int NODES_PER_CLUSTER = 16;
    private static final int CONTROL_PORT_OFFSET = 50;

    private final String groupId;
    private final Path baseDir;
    private final int clusterSize;
    private final int portBase;
    private final List<HybridHarnessNodeHandle> nodesOrdered = new ArrayList<>();
    private final Map<String, HybridHarnessNodeHandle> nodesById = new LinkedHashMap<>();
    private final PartitionMap partitionMap = new PartitionMap();
    private final List<StaleLeaderEvent> staleLeaderEvents = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, StaleLeaderObserver> observersByNodeId = new ConcurrentHashMap<>();

    private HybridClusterHarness(String groupId, Path baseDir, int clusterSize, int portBase) {
        this.groupId = groupId;
        this.baseDir = baseDir;
        this.clusterSize = clusterSize;
        this.portBase = portBase;
    }

    public static HybridClusterHarness create(int nodeCount, Path baseDir) throws Exception {
        if (nodeCount < 1) {
            throw new IllegalArgumentException("nodeCount must be >= 1, got: " + nodeCount);
        }
        Files.createDirectories(baseDir);

        String id = "550e8400-e29b-41d4-a716-" + String.format("%012d",
                (long) (Math.random() * 1_000_000_000_000L)).substring(0, 12);
        int clusterPortBase = PORT_BASE.getAndAdd(NODES_PER_CLUSTER);
        HybridClusterHarness h = new HybridClusterHarness(id, baseDir, nodeCount, clusterPortBase);

        for (int i = 0; i < nodeCount; i++) {
            String nodeId = "node" + i;
            int controlPort = clusterPortBase + CONTROL_PORT_OFFSET + i;
            int httpPort = clusterPortBase + i;
            Path nodeDataDir = baseDir.resolve(nodeId);
            h.spawnNode(nodeId, controlPort, httpPort, nodeDataDir);
        }
        return h;
    }

    private void spawnNode(String nodeId, int controlPort, int httpPort, Path dataDir) throws Exception {
        Files.createDirectories(dataDir);

        ControlPlaneConfig ctrl = ControlPlaneConfig.builder()
                .nodeId(nodeId)
                .controlPort(controlPort)
                .peers(List.of(new PeerInfo(nodeId, "127.0.0.1", controlPort)))
                .dataDir(dataDir)
                .groupId(groupId)
                .build();

        Properties replProps = new Properties();
        replProps.setProperty("node.id", nodeId);
        replProps.setProperty("node.http.port", String.valueOf(httpPort));
        replProps.setProperty("node.data.dir", dataDir.resolve("repl").toString());

        StringBuilder peersCsv = new StringBuilder();
        for (int j = 0; j < clusterSize; j++) {
            if (peersCsv.length() > 0) peersCsv.append(',');
            peersCsv.append("node" + j);
        }
        for (int j = 0; j < clusterSize; j++) {
            replProps.setProperty("node" + j + ".url", "http://127.0.0.1:" + (portBase + j));
        }
        replProps.setProperty("cluster.nodes", peersCsv.toString());
        ReplicationConfig repl = ReplicationConfig.load(replProps);

        HybridConfig cfg = new HybridConfig(ctrl, repl);
        KVStore store = new KVStore.Builder()
                .dataDir(dataDir)
                .hybridReplication(cfg)
                .build();

        ReflectionBridge bridge = new ReflectionBridge(store);

        LeaderElectionService leaderSvc = bridge.leaderElectionService();
        HybridReplicationCoordinator hybridCoordinator = bridge.hybridReplicationCoordinator();
        ReplicationManagerImpl replicationManager = bridge.replicationManager();
        PeerConnectionManager peerConnMgr = bridge.peerConnectionManager();

        StaleLeaderObserver capturingObserver = event -> staleLeaderEvents.add(event);
        replicationManager.addStaleLeaderObserver(capturingObserver);
        observersByNodeId.put(nodeId, capturingObserver);

        peerConnMgr.setPartitionGate(partitionMap);

        HybridHarnessNodeHandle handle = new HybridHarnessNodeHandle(
                nodeId, store, leaderSvc, hybridCoordinator, replicationManager, peerConnMgr,
                ctrl, httpPort, dataDir, bridge.enginePersistence());
        nodesOrdered.add(handle);
        nodesById.put(nodeId, handle);
    }

    public HybridHarnessNodeHandle node(String nodeId) {
        HybridHarnessNodeHandle h = nodesById.get(nodeId);
        if (h == null) throw new IllegalArgumentException("unknown node: " + nodeId);
        return h;
    }

    public List<HybridHarnessNodeHandle> nodes() {
        return Collections.unmodifiableList(nodesOrdered);
    }

    public int nodeCount() { return nodesOrdered.size(); }
    public String groupId() { return groupId; }
    public Path baseDir()   { return baseDir; }

    public void partition(String from, String to) { partitionMap.partition(from, to); }
    public void heal(String from, String to)       { partitionMap.heal(from, to); }

    public void partitionAll() {
        List<String> ids = new ArrayList<>(nodesById.keySet());
        for (String from : ids) {
            for (String to : ids) {
                if (!from.equals(to)) partitionMap.partition(from, to);
            }
        }
    }

    public void healAll() { partitionMap.healAll(); }
    public PartitionMap partitionMap() { return partitionMap; }

    public String currentLeader() {
        for (HybridHarnessNodeHandle n : nodesOrdered) {
            if (n.leader() != null && n.leader().ownsLease()) return n.nodeId();
        }
        return null;
    }

    public long appliedSeq(String nodeId) {
        HybridHarnessNodeHandle h = node(nodeId);
        var engine = h.enginePersistence();
        if (engine != null) {
            return engine.appliedSeq();
        }
        ReplicationManagerImpl rm = h.replicationManager();
        return (rm != null) ? rm.getLatestLocalSeq() : 0L;
    }

    public long highestSeenEpoch(String nodeId) {
        HybridHarnessNodeHandle h = node(nodeId);
        if (h.replicationManager() != null) {
            return h.replicationManager().getHighestSeenEpochForSource("*");
        }
        return 0L;
    }

    public void restartNode(String nodeId) throws Exception {
        HybridHarnessNodeHandle old = node(nodeId);
        int idx = nodesOrdered.indexOf(old);
        old.replicationManager().removeStaleLeaderObserver(observersByNodeId.remove(nodeId));
        old.close();
        nodesOrdered.remove(idx);
        nodesById.remove(nodeId);

        ControlPlaneConfig ctrl = old.cachedControlConfig();
        Path dataDir = old.cachedDataDir();
        int httpPort = old.cachedHttpPort();
        Files.createDirectories(dataDir);

        ctrl = ControlPlaneConfig.builder()
                .nodeId(nodeId)
                .controlPort(portBase + CONTROL_PORT_OFFSET + idx)
                .peers(List.of(new PeerInfo(nodeId, "127.0.0.1", portBase + CONTROL_PORT_OFFSET + idx)))
                .dataDir(dataDir)
                .groupId(groupId)
                .build();

        Properties replProps = new Properties();
        replProps.setProperty("node.id", nodeId);
        replProps.setProperty("node.http.port", String.valueOf(httpPort));
        replProps.setProperty("node.data.dir", dataDir.resolve("repl").toString());
        StringBuilder peersCsv = new StringBuilder();
        for (int j = 0; j < clusterSize; j++) {
            if (peersCsv.length() > 0) peersCsv.append(',');
            peersCsv.append("node" + j);
        }
        for (int j = 0; j < clusterSize; j++) {
            replProps.setProperty("node" + j + ".url", "http://127.0.0.1:" + (portBase + j));
        }
        replProps.setProperty("cluster.nodes", peersCsv.toString());
        ReplicationConfig repl = ReplicationConfig.load(replProps);

        HybridConfig cfg = new HybridConfig(ctrl, repl);
        KVStore store = new KVStore.Builder()
                .dataDir(dataDir)
                .hybridReplication(cfg)
                .build();

        ReflectionBridge bridge = new ReflectionBridge(store);
        ReplicationManagerImpl newRm = bridge.replicationManager();

        StaleLeaderObserver capturingObserver = event -> staleLeaderEvents.add(event);
        newRm.addStaleLeaderObserver(capturingObserver);

        bridge.peerConnectionManager().setPartitionGate(partitionMap);

        HybridHarnessNodeHandle newHandle = new HybridHarnessNodeHandle(
                nodeId, store, bridge.leaderElectionService(),
                bridge.hybridReplicationCoordinator(), newRm,
                bridge.peerConnectionManager(),
                ctrl, httpPort, dataDir, bridge.enginePersistence());
        nodesOrdered.add(idx, newHandle);
        nodesById.put(nodeId, newHandle);
    }

    public List<StaleLeaderEvent> staleLeaderEvents() {
        return Collections.unmodifiableList(staleLeaderEvents);
    }

    @Override
    public void close() {
        for (HybridHarnessNodeHandle n : nodesOrdered) {
            try { n.replicationManager().removeStaleLeaderObserver(null); } catch (Exception ignored) {}
            try { n.close(); } catch (Exception ignored) {}
        }
        nodesById.clear();
    }
}