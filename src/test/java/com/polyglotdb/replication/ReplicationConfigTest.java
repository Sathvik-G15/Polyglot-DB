package com.polyglotdb.replication;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Properties;

import static org.assertj.core.api.Assertions.*;

class ReplicationConfigTest {

    @TempDir
    Path tempDir;

    @Test
    void testValidMinimalConfig() {
        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", "/data/nodeA");
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://10.0.0.1:8080");
        props.setProperty("nodeB.url", "http://10.0.0.2:8080");

        ReplicationConfig config = ReplicationConfig.load(props);

        assertThat(config.localNodeId()).isEqualTo("nodeA");
        assertThat(config.httpPort()).isEqualTo(8080);
        assertThat(config.peers().keySet()).containsExactly("nodeB");
        assertThat(config.peers().get("nodeB").toString()).isEqualTo("http://10.0.0.2:8080");
    }

    @Test
    void testMissingNodeId() {
        Properties props = minimalProps();
        props.remove("node.id");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.id is required");
    }

    @Test
    void testEmptyNodeId() {
        Properties props = minimalProps();
        props.setProperty("node.id", "   ");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.id cannot be empty");
    }

    @Test
    void testNodeIdNotInCluster() {
        Properties props = minimalProps();
        props.setProperty("node.id", "nodeZ");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.id 'nodeZ' must be in cluster.nodes");
    }

    @Test
    void testInvalidPort() {
        Properties props = minimalProps();
        props.setProperty("node.http.port", "70000");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.http.port must be 1-65535");
    }

    @Test
    void testNegativePort() {
        Properties props = minimalProps();
        props.setProperty("node.http.port", "-1");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.http.port must be 1-65535");
    }

    @Test
    void testSingleNodeCluster() {
        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", "/data/nodeA");
        props.setProperty("cluster.nodes", "nodeA");
        props.setProperty("nodeA.url", "http://10.0.0.1:8080");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("cluster.nodes must have at least 2 nodes");
    }

    @Test
    void testMissingPeerUrl() {
        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", "/data/nodeA");
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://10.0.0.1:8080");
        // nodeB.url is missing

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("nodeB.url is required");
    }

    @Test
    void testInvalidUrlScheme() {
        Properties props = minimalProps();
        props.setProperty("nodeB.url", "ftp://10.0.0.2:8080");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("nodeB.url must use HTTP scheme");
    }

    @Test
    void testDefaultValuesApplied() {
        Properties props = minimalProps();

        ReplicationConfig config = ReplicationConfig.load(props);

        assertThat(config.batchSize()).isEqualTo(1000);
        assertThat(config.pullBatchSize()).isEqualTo(500);
        assertThat(config.maxReplicationLag()).isEqualTo(10_000);
        assertThat(config.sendIntervalMs()).isEqualTo(10);
        assertThat(config.pollIntervalMs()).isEqualTo(100);
        assertThat(config.connectTimeoutMs()).isEqualTo(5000);
        assertThat(config.readTimeoutMs()).isEqualTo(30_000);
        assertThat(config.maxPayloadBytes()).isEqualTo(10 * 1024 * 1024);
        assertThat(config.httpThreadPoolSize()).isEqualTo(8);
        assertThat(config.circuitBreakerThreshold()).isEqualTo(5);
        assertThat(config.circuitBreakerCooldownMs()).isEqualTo(30_000);
    }

    @Test
    void testCustomValuesApplied() {
        Properties props = minimalProps();
        props.setProperty("replication.batch.size", "500");
        props.setProperty("replication.max.outbound.lag", "20000");
        props.setProperty("replication.circuit.breaker.threshold", "10");

        ReplicationConfig config = ReplicationConfig.load(props);

        assertThat(config.batchSize()).isEqualTo(500);
        assertThat(config.maxReplicationLag()).isEqualTo(20_000);
        assertThat(config.circuitBreakerThreshold()).isEqualTo(10);
    }

    @Test
    void testPeersExcludesSelf() {
        Properties props = minimalProps();

        ReplicationConfig config = ReplicationConfig.load(props);

        assertThat(config.peers()).doesNotContainKey("nodeA");
        assertThat(config.clusterNodes()).containsKey("nodeA");
    }

    @Test
    void testThreeNodeCluster() {
        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", "/data/nodeA");
        props.setProperty("cluster.nodes", "nodeA,nodeB,nodeC");
        props.setProperty("nodeA.url", "http://10.0.0.1:8080");
        props.setProperty("nodeB.url", "http://10.0.0.2:8080");
        props.setProperty("nodeC.url", "http://10.0.0.3:8080");

        ReplicationConfig config = ReplicationConfig.load(props);

        assertThat(config.peers()).hasSize(2);
        assertThat(config.peers()).containsKeys("nodeB", "nodeC");
    }

    @Test
    void testMaxPayloadBytesValidation() {
        Properties props = minimalProps();
        props.setProperty("replication.max.payload.bytes", "500"); // below 1KB minimum

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replication.max.payload.bytes must be 1KB-100MB");
    }

    @Test
    void testLoadFromPath() throws Exception {
        Path configFile = tempDir.resolve("cluster.conf");
        Properties props = minimalProps();
        try (var fos = java.nio.file.Files.newOutputStream(configFile)) {
            props.store(fos, null);
        }

        ReplicationConfig config = ReplicationConfig.load(configFile);

        assertThat(config.localNodeId()).isEqualTo("nodeA");
        assertThat(config.peers()).hasSize(1);
    }

    @Test
    void testPortMismatch() {
        Properties props = minimalProps();
        props.setProperty("node.http.port", "9090"); // different from URL

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node.http.port 9090 must match port");
    }

    @Test
    void testNegativeBatchSize() {
        Properties props = minimalProps();
        props.setProperty("replication.batch.size", "-1");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replication.batch.size must be positive");
    }

    @Test
    void testZeroMaxReplicationLag() {
        Properties props = minimalProps();
        props.setProperty("replication.max.outbound.lag", "0");

        assertThatThrownBy(() -> ReplicationConfig.load(props))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("replication.max.outbound.lag must be positive");
    }

    private Properties minimalProps() {
        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", "/data/nodeA");
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://10.0.0.1:8080");
        props.setProperty("nodeB.url", "http://10.0.0.2:8080");
        return props;
    }
}