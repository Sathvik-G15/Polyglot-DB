package com.polyglotdb.hybrid;

import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.PeerInfo;
import com.polyglotdb.replication.ReplicationConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class HybridConfigTest {

    @TempDir
    Path tempDir;

    private ControlPlaneConfig buildControlPlaneConfig(Path dataDir) throws Exception {
        Files.createDirectories(dataDir);
        return ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(List.of(new PeerInfo("node1", "127.0.0.1", 9300)))
            .dataDir(dataDir)
            .build();
    }

    private ReplicationConfig buildReplicationConfig(Path dataDir) throws Exception {
        Files.createDirectories(dataDir);
        Properties props = new Properties();
        props.setProperty("node.id", "node1");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", dataDir.toString());
        props.setProperty("cluster.nodes", "node1,node2");
        props.setProperty("node1.url", "http://127.0.0.1:8080");
        props.setProperty("node2.url", "http://127.0.0.1:8081");
        return ReplicationConfig.load(props);
    }

    @Test
    void nullControlPlaneRejected() throws Exception {
        Path replDir = tempDir.resolve("repl");
        ReplicationConfig replConfig = buildReplicationConfig(replDir);
        assertThrows(NullPointerException.class,
            () -> new HybridConfig(null, replConfig));
    }

    @Test
    void nullReplicationConfigRejected() throws Exception {
        Path ctrlDir = tempDir.resolve("ctrl");
        ControlPlaneConfig ctrlConfig = buildControlPlaneConfig(ctrlDir);
        assertThrows(NullPointerException.class,
            () -> new HybridConfig(ctrlConfig, null));
    }

    @Test
    void bothConfigsStored() throws Exception {
        Path ctrlDir = tempDir.resolve("ctrl");
        Path replDir = tempDir.resolve("repl");
        Files.createDirectories(ctrlDir);
        Files.createDirectories(replDir);

        ControlPlaneConfig ctrlConfig = buildControlPlaneConfig(ctrlDir);
        ReplicationConfig replConfig = buildReplicationConfig(replDir);

        HybridConfig hybrid = new HybridConfig(ctrlConfig, replConfig);
        assertEquals(ctrlConfig, hybrid.controlPlaneConfig());
        assertEquals(replConfig, hybrid.replicationConfig());
    }

    // -------- Phase-3 audit fixes: HybridConfig.validate() cross-checks --------

    @Test
    void validatePassesForConsistentConfig() throws Exception {
        Path dir = tempDir.resolve("consistent");
        HybridConfig cfg = new HybridConfig(
            buildControlPlaneConfig(dir),
            buildReplicationConfig(dir.resolve("repl")));
        assertDoesNotThrow(cfg::validate);
    }

    @Test
    void validateRejectsNodeIdMismatch() throws Exception {
        Path dir = tempDir.resolve("mismatch");
        ControlPlaneConfig ctrl = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(List.of(new PeerInfo("node1", "127.0.0.1", 9300)))
            .dataDir(dir)
            .build();
        Properties props = new Properties();
        props.setProperty("node.id", "differentNode");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", dir.toString());
        props.setProperty("cluster.nodes", "differentNode,otherNode");
        props.setProperty("differentNode.url", "http://127.0.0.1:8080");
        props.setProperty("otherNode.url", "http://127.0.0.1:8081");
        ReplicationConfig repl = ReplicationConfig.load(props);

        HybridConfig cfg = new HybridConfig(ctrl, repl);
        assertThrows(IllegalStateException.class, cfg::validate);
    }

    @Test
    void validateRejectsPeerSetMismatch() throws Exception {
        Path dir = tempDir.resolve("peer-mismatch");
        ControlPlaneConfig ctrl = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(List.of(
                new PeerInfo("node1", "127.0.0.1", 9300),
                new PeerInfo("nodeRogue", "127.0.0.1", 9301))) // not in repl set
            .dataDir(dir)
            .build();
        HybridConfig cfg = new HybridConfig(ctrl, buildReplicationConfig(dir.resolve("repl")));
        assertThrows(IllegalStateException.class, cfg::validate);
    }

    @Test
    void validateRejectsPortCollision() throws Exception {
        Path dir = tempDir.resolve("port-collide");
        ControlPlaneConfig ctrl = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(8080) // collides with repl httpPort below
            .peers(List.of(new PeerInfo("node1", "127.0.0.1", 8080)))
            .dataDir(dir)
            .build();
        HybridConfig cfg = new HybridConfig(ctrl, buildReplicationConfig(dir.resolve("repl")));
        assertThrows(IllegalStateException.class, cfg::validate);
    }

    @Test
    void validateAcceptsParentChildDataDir() throws Exception {
        // controlPlane=dataDir, replication=dataDir/repl — should pass
        Path dir = tempDir.resolve("parent-child");
        Files.createDirectories(dir.resolve("repl"));
        ControlPlaneConfig ctrl = buildControlPlaneConfig(dir);
        ReplicationConfig repl = buildReplicationConfig(dir.resolve("repl"));
        HybridConfig cfg = new HybridConfig(ctrl, repl);
        assertDoesNotThrow(cfg::validate);
    }

    // -------- Phase-3 CLI bridge: HybridConfig.load(Properties) --------

    private static Properties minimalHybridProps(Path dataDir) {
        Properties p = new Properties();
        p.setProperty("node.id", "node1");
        p.setProperty("node.http.port", "8080");
        p.setProperty("node.data.dir", dataDir.toString());
        p.setProperty("cluster.nodes", "node1,node2");
        p.setProperty("node1.url", "http://127.0.0.1:8080");
        p.setProperty("node2.url", "http://127.0.0.1:8081");
        p.setProperty("ratis.peers",
            "node1:127.0.0.1:9300,node2:127.0.0.1:9301");
        return p;
    }

    @Test
    void loadFromPropertiesBuildsBothConfigs() throws Exception {
        Path dataDir = tempDir.resolve("load-ok");
        Files.createDirectories(dataDir);
        HybridConfig hc = HybridConfig.load(minimalHybridProps(dataDir));

        assertEquals("node1", hc.controlPlaneConfig().nodeId());
        assertEquals(9300, hc.controlPlaneConfig().controlPort());
        assertEquals(2, hc.controlPlaneConfig().peers().size());
        assertTrue(hc.controlPlaneConfig().peers().stream()
            .anyMatch(p -> p.nodeId().equals("node1") && p.host().equals("127.0.0.1")
                        && p.port() == 9300));
        assertTrue(hc.controlPlaneConfig().peers().stream()
            .anyMatch(p -> p.nodeId().equals("node2") && p.port() == 9301));

        assertEquals("node1", hc.replicationConfig().localNodeId());
        assertEquals(8080, hc.replicationConfig().httpPort());
        assertEquals(2, hc.replicationConfig().clusterNodes().size());
    }

    @Test
    void loadFromPropertiesForwardsRatisGroupId() throws Exception {
        Path dataDir = tempDir.resolve("load-groupid");
        Files.createDirectories(dataDir);
        Properties p = minimalHybridProps(dataDir);
        String fixed = "11111111-2222-3333-4444-555555555555";
        p.setProperty("ratis.group.id", fixed);
        HybridConfig hc = HybridConfig.load(p);
        assertEquals(fixed, hc.controlPlaneConfig().groupId());
    }

    @Test
    void loadFromPropertiesRequiresRatisPeers() {
        Path dataDir = tempDir.resolve("load-nopeers");
        Properties p = minimalHybridProps(dataDir);
        p.remove("ratis.peers");
        assertThrows(IllegalArgumentException.class, () -> HybridConfig.load(p));
    }

    @Test
    void loadFromPropertiesRejectsRogueLocalId() throws Exception {
        Path dataDir = tempDir.resolve("load-rogue");
        Files.createDirectories(dataDir);
        Properties p = minimalHybridProps(dataDir);
        // local nodeId is "node1" per replication, but ratis.peers omits it
        p.setProperty("ratis.peers", "node2:127.0.0.1:9301,node3:127.0.0.1:9302");
        assertThrows(IllegalArgumentException.class, () -> HybridConfig.load(p));
    }

    @Test
    void loadFromPropertiesPropagatesValidationFailures() throws Exception {
        Path dataDir = tempDir.resolve("load-fail");
        Files.createDirectories(dataDir);
        Properties p = minimalHybridProps(dataDir);
        // Use the same port for control-plane and replication → port collision
        p.setProperty("ratis.peers", "node1:127.0.0.1:8080,node2:127.0.0.1:8081");
        assertThrows(IllegalStateException.class, () -> HybridConfig.load(p));
    }

    @Test
    void loadFromPathReadsFileAndBuildsConfig() throws Exception {
        Path dataDir = tempDir.resolve("load-path");
        Files.createDirectories(dataDir);
        Path cfg = tempDir.resolve("hybrid.conf");
        Files.writeString(cfg, """
            node.id = node1
            node.http.port = 8080
            node.data.dir = %s
            cluster.nodes = node1,node2
            node1.url = http://127.0.0.1:8080
            node2.url = http://127.0.0.1:8081
            ratis.peers = node1:127.0.0.1:9300,node2:127.0.0.1:9301
            """.formatted(dataDir.toString().replace("\\", "/")));

        HybridConfig hc = HybridConfig.load(cfg);
        assertEquals("node1", hc.controlPlaneConfig().nodeId());
        assertEquals(9300, hc.controlPlaneConfig().controlPort());
    }

    @Test
    void loadFromMissingPathThrows() {
        assertThrows(IllegalArgumentException.class,
            () -> HybridConfig.load(tempDir.resolve("does-not-exist.conf")));
    }
}