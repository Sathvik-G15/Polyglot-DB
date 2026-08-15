package com.polyglotdb.integration;

import com.polyglotdb.KVStore;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.replication.ReplicationPeerState;
import com.polyglotdb.replication.ReplicationState;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration tests for multi-node replication.
 * Validates that Phase 4 active-replica implementation works correctly.
 */
class ReplicationEndToEndTest {

    @TempDir
    Path tempDir;

    private KVStore nodeA;
    private KVStore nodeB;
    private int portA = 19101;
    private int portB = 19102;

    @BeforeEach
    void setUp() throws Exception {
        Path nodeAPath = tempDir.resolve("nodeA");
        Path nodeBPath = tempDir.resolve("nodeB");

        ReplicationConfig configA = createConfig("nodeA", portA, portA, portB);
        ReplicationConfig configB = createConfig("nodeB", portB, portA, portB);

        nodeA = new KVStore.Builder().dataDir(nodeAPath).replicationConfig(configA).build();
        nodeB = new KVStore.Builder().dataDir(nodeBPath).replicationConfig(configB).build();
    }

    @AfterEach
    void tearDown() {
        if (nodeA != null) {
            try { nodeA.close(); } catch (Exception e) { /* ignore */ }
        }
        if (nodeB != null) {
            try { nodeB.close(); } catch (Exception e) { /* ignore */ }
        }
    }

    private ReplicationConfig createConfig(String nodeId, int port, int peerAPort, int peerBPort) {
        Properties props = new Properties();
        props.setProperty("node.id", nodeId);
        props.setProperty("node.http.port", String.valueOf(port));
        props.setProperty("node.data.dir", tempDir.resolve(nodeId).toString());
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://127.0.0.1:" + peerAPort);
        props.setProperty("nodeB.url", "http://127.0.0.1:" + peerBPort);
        return ReplicationConfig.load(props);
    }

    @Test
    void testWriteReplicatesToReplica() throws Exception {
        nodeA.put("key1", "value1".getBytes());

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() -> {
                byte[] val = nodeB.get("key1");
                return val != null;
            });

        byte[] replicated = nodeB.get("key1");
        assertThat(replicated).isNotNull();
        assertThat(new String(replicated)).isEqualTo("value1");
    }

    @Test
    void testReplicaServesReadWithoutRestart() throws Exception {
        nodeA.put("liveKey", "liveValue".getBytes());

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() -> nodeB.get("liveKey") != null);

        byte[] val = nodeB.get("liveKey");
        assertThat(new String(val)).isEqualTo("liveValue");
    }

    @Test
    void testReplicationStateTransitionsToSteady() throws Exception {
        nodeA.put("steadyKey", "steadyValue".getBytes());

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() -> nodeB.get("steadyKey") != null);

        ReplicationManager rmA = nodeA.getReplicationManager();
        assertThat(rmA).isNotNull();

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() -> {
                ReplicationPeerState peerState = rmA.getPeerState("nodeB");
                return peerState != null && peerState.state() == ReplicationState.STEADY;
            });

        ReplicationPeerState peerState = rmA.getPeerState("nodeB");
        assertThat(peerState).isNotNull();
        assertThat(peerState.state()).isEqualTo(ReplicationState.STEADY);
    }

    @Test
    void testReplicationLagClearsAfterWrite() throws Exception {
        for (int i = 0; i < 10; i++) {
            nodeA.put("lagKey" + i, ("lagValue" + i).getBytes());
        }

        Awaitility.await()
            .atMost(Duration.ofSeconds(10))
            .until(() -> {
                ReplicationManager rm = nodeA.getReplicationManager();
                if (rm == null) return false;
                long lag = rm.getPeerLag("nodeB");
                return lag == 0;
            });

        ReplicationManager rmA = nodeA.getReplicationManager();
        assertThat(rmA.getPeerLag("nodeB")).isEqualTo(0);
        assertThat(rmA.getPeerState("nodeB").state()).isEqualTo(ReplicationState.STEADY);
    }

    @Test
    void testMultipleWritesReplicate() throws Exception {
        String[] keys = {"a", "b", "c", "d", "e"};
        String[] values = {"1", "2", "3", "4", "5"};

        for (int i = 0; i < keys.length; i++) {
            nodeA.put(keys[i], values[i].getBytes());
        }

        for (int i = 0; i < keys.length; i++) {
            final String key = keys[i];
            Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .until(() -> nodeB.get(key) != null);

            assertThat(new String(nodeB.get(key))).isEqualTo(values[i]);
        }
    }
}