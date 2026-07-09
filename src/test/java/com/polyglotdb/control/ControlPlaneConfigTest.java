package com.polyglotdb.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ControlPlaneConfigTest {

    @TempDir
    Path tempDir;

    private List<PeerInfo> singlePeer(String nodeId, int port) {
        return List.of(new PeerInfo(nodeId, "127.0.0.1", port));
    }

    private List<PeerInfo> twoPeers() {
        return List.of(
            new PeerInfo("node1", "127.0.0.1", 9300),
            new PeerInfo("node2", "127.0.0.1", 9301)
        );
    }

    @Test
    void singleNodeDetectedCorrectly() {
        var cfg = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("n1"))
            .build();
        assertTrue(cfg.isSingleNode());
    }

    @Test
    void multiNodeDetectedCorrectly() {
        var cfg = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(twoPeers())
            .dataDir(tempDir.resolve("n1"))
            .build();
        assertFalse(cfg.isSingleNode());
    }

    @Test
    void identityPersistedOnFirstStart() throws IOException {
        Path dataDir = tempDir.resolve("persist-test");
        Files.createDirectories(dataDir);

        var multiCfg = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(twoPeers())
            .dataDir(dataDir)
            .groupId("550e8400-e29b-41d4-a716-446655440000")
            .build();

        assertFalse(multiCfg.isSingleNode());

        multiCfg.assertAndPersistIdentity();
        multiCfg.assertAndPersistIdentity();
    }

    @Test
    void identityDriftDetected() throws IOException {
        Path dirA = tempDir.resolve("driftA");
        Path dirB = tempDir.resolve("driftB");
        Files.createDirectories(dirA);
        Files.createDirectories(dirB);

        var cfgA = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(twoPeers())
            .dataDir(dirA)
            .groupId("550e8400-e29b-41d4-a716-446655440000")
            .build();

        var cfgB = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(twoPeers())
            .dataDir(dirB)
            .groupId("550e8400-e29b-41d4-a716-446655440001")
            .build();

        cfgA.assertAndPersistIdentity();

        Files.writeString(
            dirB.resolve(ClusterIdentity.MARKER_FILE),
            "550e8400-e29b-41d4-a716-446655440000",
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        assertThrows(ClusterIdentity.IdentityDriftException.class,
            cfgB::assertAndPersistIdentity);
    }

    @Test
    void nodeIdMustBeInPeersList() {
        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .nodeId("node1")
                .controlPort(9300)
                .peers(List.of(new PeerInfo("node2", "127.0.0.1", 9301)))
                .dataDir(tempDir.resolve("n1"))
                .build());
    }

    @Test
    void controlPortRangeValidated() {
        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .nodeId("node1")
                .controlPort(0)
                .peers(singlePeer("node1", 0))
                .dataDir(tempDir.resolve("n1"))
                .build());

        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .nodeId("node1")
                .controlPort(70000)
                .peers(singlePeer("node1", 70000))
                .dataDir(tempDir.resolve("n1"))
                .build());
    }

    @Test
    void dataDirIsRequired() {
        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .nodeId("node1")
                .controlPort(9300)
                .peers(singlePeer("node1", 9300))
                .build());
    }

    @Test
    void nodeIdIsRequired() {
        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .controlPort(9300)
                .peers(singlePeer("node1", 9300))
                .dataDir(tempDir.resolve("n1"))
                .build());
    }

    @Test
    void peersCannotBeEmpty() {
        assertThrows(IllegalArgumentException.class, () ->
            ControlPlaneConfig.builder()
                .nodeId("node1")
                .controlPort(9300)
                .peers(List.of())
                .dataDir(tempDir.resolve("n1"))
                .build());
    }

    @Test
    void localPeerIdReturned() {
        var cfg = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(twoPeers())
            .dataDir(tempDir.resolve("n1"))
            .build();

        assertNotNull(cfg.localPeerId());
        assertEquals("node1", cfg.localPeerId().toString());
    }

    @Test
    void storageDirIsInsideDataDir() {
        var cfg = ControlPlaneConfig.builder()
            .nodeId("node1")
            .controlPort(9300)
            .peers(singlePeer("node1", 9300))
            .dataDir(tempDir.resolve("mynode"))
            .build();

        Path sd = cfg.storageDir();
        assertTrue(sd.startsWith(tempDir.resolve("mynode")));
    }
}