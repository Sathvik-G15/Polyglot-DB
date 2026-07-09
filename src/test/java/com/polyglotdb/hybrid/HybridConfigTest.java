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
}