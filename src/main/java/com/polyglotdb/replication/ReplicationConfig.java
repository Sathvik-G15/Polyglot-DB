package com.polyglotdb.replication;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * Immutable configuration for the replication layer.
 *
 * <p>All values are validated at construction time. Fail-fast
 * on any invalid or missing required fields.
 *
 * <p>Configuration is loaded from a Properties file (cluster.conf).
 *
 * <p>Example cluster.conf:
 * <pre>
 * node.id = nodeA
 * node.http.port = 8080
 * node.data.dir = /data/nodeA
 *
 * cluster.nodes = nodeA,nodeB,nodeC
 * nodeA.url = http://10.0.0.1:8080
 * nodeB.url = http://10.0.0.2:8080
 * nodeC.url = http://10.0.0.3:8080
 *
 * replication.batch.size = 1000
 * replication.max.outbound.lag = 10000
 * </pre>
 */
public final class ReplicationConfig {

    private static final int MAX_PAYLOAD_BYTES = 100 * 1024 * 1024;
    private static final int MIN_PAYLOAD_BYTES = 1024;

    private final String localNodeId;
    private final URI localNodeUrl;
    private final int httpPort;
    private final Path dataDir;

    private final Map<String, URI> clusterNodes;
    private final Map<String, URI> peers;

    private final int batchSize;
    private final int pullBatchSize;
    private final long maxReplicationLag;
    private final long sendIntervalMs;
    private final long pollIntervalMs;

    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private final int maxPayloadBytes;
    private final int httpThreadPoolSize;

    private final int circuitBreakerThreshold;
    private final long circuitBreakerCooldownMs;

    private final int writeQuorumSize;
    private final long writeQuorumTimeoutMs;
    private final long periodicPeerSyncIntervalMs;

    private ReplicationConfig(Builder builder) {
        this.localNodeId = builder.localNodeId;
        this.localNodeUrl = builder.localNodeUrl;
        this.httpPort = builder.httpPort;
        this.dataDir = builder.dataDir;
        this.clusterNodes = Collections.unmodifiableMap(new HashMap<>(builder.clusterNodes));
        this.peers = Collections.unmodifiableMap(derivePeers());
        this.batchSize = builder.batchSize;
        this.pullBatchSize = builder.pullBatchSize;
        this.maxReplicationLag = builder.maxReplicationLag;
        this.sendIntervalMs = builder.sendIntervalMs;
        this.pollIntervalMs = builder.pollIntervalMs;
        this.connectTimeoutMs = builder.connectTimeoutMs;
        this.readTimeoutMs = builder.readTimeoutMs;
        this.maxPayloadBytes = builder.maxPayloadBytes;
        this.httpThreadPoolSize = builder.httpThreadPoolSize;
        this.circuitBreakerThreshold = builder.circuitBreakerThreshold;
        this.circuitBreakerCooldownMs = builder.circuitBreakerCooldownMs;

        this.writeQuorumSize = builder.writeQuorumSize;
        this.writeQuorumTimeoutMs = builder.writeQuorumTimeoutMs;
        this.periodicPeerSyncIntervalMs = builder.periodicPeerSyncIntervalMs;
    }

    private Map<String, URI> derivePeers() {
        Map<String, URI> result = new HashMap<>(clusterNodes);
        result.remove(localNodeId);
        return result;
    }

    public static ReplicationConfig load(Path configPath) {
        Properties props = new Properties();
        try (var stream = Files.newInputStream(configPath)) {
            props.load(stream);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to load config from: " + configPath, e);
        }
        return load(props);
    }

    public static ReplicationConfig load(Properties props) {
        return new Builder().load(props).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String localNodeId() {
        return localNodeId;
    }

    public URI localNodeUrl() {
        return localNodeUrl;
    }

    public int httpPort() {
        return httpPort;
    }

    public Path dataDir() {
        return dataDir;
    }

    public Map<String, URI> clusterNodes() {
        return clusterNodes;
    }

    public Map<String, URI> peers() {
        return peers;
    }

    public int batchSize() {
        return batchSize;
    }

    public int pullBatchSize() {
        return pullBatchSize;
    }

    public long maxReplicationLag() {
        return maxReplicationLag;
    }

    public long sendIntervalMs() {
        return sendIntervalMs;
    }

    public long pollIntervalMs() {
        return pollIntervalMs;
    }

    public int connectTimeoutMs() {
        return connectTimeoutMs;
    }

    public int readTimeoutMs() {
        return readTimeoutMs;
    }

    public int maxPayloadBytes() {
        return maxPayloadBytes;
    }

    public int httpThreadPoolSize() {
        return httpThreadPoolSize;
    }

    public int circuitBreakerThreshold() {
        return circuitBreakerThreshold;
    }

    public long circuitBreakerCooldownMs() {
        return circuitBreakerCooldownMs;
    }

    /**
     * Quorum size for QUORUM_REPLICATED mode. Local writer blocks on
     * {@code awaitQuorum(seq, M, timeout)} before completing the
     * appendAsync future. Default 2 of N — survives any single node
     * failure. Operators can raise to {@code ceil(N/2)+1} (strict majority)
     * for stricter durability; lower to 1 to disable quorum-wait (pure
     * ack-after-buffer with no durability win).
     */
    public int writeQuorumSize() {
        return writeQuorumSize;
    }

    /**
     * Maximum time the local writer will wait for {@code M} peer ACKs
     * before falling back to inline local fsync. Default 1000ms; should
     * be tuned to the cluster's typical PUSH/ACK RTT plus headroom.
     * A timeout fires a local fsync and the put still completes — but
     * slower, so the throughput win is bounded by the cluster's RTT
     * distribution.
     */
    public long writeQuorumTimeoutMs() {
        return writeQuorumTimeoutMs;
    }

    /**
     * How often each peer fsyncs its own buffered WAL writes. Provides
     * the durability floor for the QUORUM_REPLICATED mode: a peer that
     * survives {@code periodicPeerSyncIntervalMs} after receiving a PUSH
     * is guaranteed to have the entry on stable storage.
     *
     * <p>Default 10ms — close enough to a single fsync latency to keep
     * the "all peers die simultaneously" RPO window tight, far enough
     * apart to avoid fsync storms under sustained write load.
     */
    public long periodicPeerSyncIntervalMs() {
        return periodicPeerSyncIntervalMs;
    }

    public static class Builder {

        private String localNodeId;
        private URI localNodeUrl;
        private int httpPort;
        private Path dataDir;
        private Map<String, URI> clusterNodes = new HashMap<>();

        private int batchSize = 1000;
        private int pullBatchSize = 500;
        private long maxReplicationLag = 10_000;
        private long sendIntervalMs = 10;
        private long pollIntervalMs = 100;

        private int connectTimeoutMs = 5000;
        private int readTimeoutMs = 30_000;
        private int maxPayloadBytes = 10 * 1024 * 1024;
        private int httpThreadPoolSize = 8;

        private int circuitBreakerThreshold = 5;
        private long circuitBreakerCooldownMs = 30_000;

        private int writeQuorumSize = 2;
        private long writeQuorumTimeoutMs = 1_000;
        private long periodicPeerSyncIntervalMs = 10;

        public Builder load(Properties props) {
            requireNonNull(props.get("node.id"), "node.id is required");
            requireNonNull(props.get("node.http.port"), "node.http.port is required");
            requireNonNull(props.get("node.data.dir"), "node.data.dir is required");
            requireNonNull(props.get("cluster.nodes"), "cluster.nodes is required");

            this.localNodeId = props.getProperty("node.id").trim();
            requireFalse(localNodeId.isEmpty(), "node.id cannot be empty");

            this.httpPort = Integer.parseInt(props.getProperty("node.http.port").trim());
            requireTrue(httpPort > 0 && httpPort < 65536,
                "node.http.port must be 1-65535, got: " + httpPort);

            this.dataDir = Path.of(props.getProperty("node.data.dir").trim());

            String[] nodeNames = props.getProperty("cluster.nodes").split(",");
            requireTrue(nodeNames.length >= 2,
                "cluster.nodes must have at least 2 nodes, got: " + nodeNames.length);

            clusterNodes.clear();
            for (String name : nodeNames) {
                name = name.trim();
                requireFalse(clusterNodes.containsKey(name),
                    "duplicate node in cluster.nodes: '" + name + "'");
                String urlKey = name + ".url";
                String urlStr = props.getProperty(urlKey);
                requireNonNull(urlStr, urlKey + " is required for node: " + name);

                URI url = URI.create(urlStr.trim());
                requireEquals("http", url.getScheme(),
                    urlKey + " must use HTTP scheme");
                requireNonNull(url.getHost(),
                    urlKey + " must have valid host");

                clusterNodes.put(name, url);
            }

            requireTrue(clusterNodes.containsKey(localNodeId),
                "node.id '" + localNodeId + "' must be in cluster.nodes. " +
                "Available: " + clusterNodes.keySet());

            this.localNodeUrl = clusterNodes.get(localNodeId);
            requireEquals(httpPort, localNodeUrl.getPort(),
                "node.http.port " + httpPort + " must match port in " +
                localNodeId + ".url (" + localNodeUrl + ")");

            this.batchSize = getInt(props, "replication.batch.size", 1000);
            requireTrue(batchSize > 0, "replication.batch.size must be positive");

            this.pullBatchSize = getInt(props, "replication.pull.batch.size", 500);
            requireTrue(pullBatchSize > 0, "replication.pull.batch.size must be positive");

            this.maxReplicationLag = getLong(props, "replication.max.outbound.lag", 10_000L);
            requireTrue(maxReplicationLag > 0,
                "replication.max.outbound.lag must be positive");

            this.sendIntervalMs = getLong(props, "replication.send.interval.ms", 10L);
            requireTrue(sendIntervalMs >= 0,
                "replication.send.interval.ms must be non-negative");

            this.pollIntervalMs = getLong(props, "replication.poll.interval.ms", 100L);
            requireTrue(pollIntervalMs > 0,
                "replication.poll.interval.ms must be positive");

            this.connectTimeoutMs = getInt(props, "replication.connect.timeout.ms", 5000);
            requireTrue(connectTimeoutMs > 0,
                "replication.connect.timeout.ms must be positive");

            this.readTimeoutMs = getInt(props, "replication.read.timeout.ms", 30000);
            requireTrue(readTimeoutMs > 0,
                "replication.read.timeout.ms must be positive");

            this.maxPayloadBytes = getInt(props, "replication.max.payload.bytes",
                10 * 1024 * 1024);
            requireTrue(maxPayloadBytes >= MIN_PAYLOAD_BYTES && maxPayloadBytes <= MAX_PAYLOAD_BYTES,
                "replication.max.payload.bytes must be 1KB-100MB");

            this.httpThreadPoolSize = getInt(props, "replication.http.thread.pool.size", 8);
            requireTrue(httpThreadPoolSize > 0,
                "replication.http.thread.pool.size must be positive");

            this.circuitBreakerThreshold =
                getInt(props, "replication.circuit.breaker.threshold", 5);
            requireTrue(circuitBreakerThreshold > 0,
                "replication.circuit.breaker.threshold must be positive");

            this.circuitBreakerCooldownMs =
                getLong(props, "replication.circuit.breaker.cooldown.ms", 30_000L);
            requireTrue(circuitBreakerCooldownMs > 0,
                "replication.circuit.breaker.cooldown.ms must be positive");

            this.writeQuorumSize =
                getInt(props, "replication.write.quorum.size", 2);
            requireTrue(writeQuorumSize >= 1,
                "replication.write.quorum.size must be >= 1, got: " + writeQuorumSize);

            this.writeQuorumTimeoutMs =
                getLong(props, "replication.write.quorum.timeout.ms", 1_000L);
            requireTrue(writeQuorumTimeoutMs > 0,
                "replication.write.quorum.timeout.ms must be positive");

            this.periodicPeerSyncIntervalMs =
                getLong(props, "replication.periodic.peer.sync.interval.ms", 10L);
            requireTrue(periodicPeerSyncIntervalMs > 0,
                "replication.periodic.peer.sync.interval.ms must be positive");

            return this;
        }

        public Builder dataDir(Path path) {
            this.dataDir = path;
            return this;
        }

        public ReplicationConfig build() {
            return new ReplicationConfig(this);
        }

        private void requireNonNull(Object value, String message) {
            if (value == null) throw new IllegalArgumentException(message);
        }

        private void requireFalse(boolean condition, String message) {
            if (condition) throw new IllegalArgumentException(message);
        }

        private void requireTrue(boolean condition, String message) {
            if (!condition) throw new IllegalArgumentException(message);
        }

        private void requireEquals(Object a, Object b, String message) {
            if (!Objects.equals(a, b)) throw new IllegalArgumentException(message);
        }

        private int getInt(Properties props, String key, int defaultVal) {
            String val = props.getProperty(key);
            return val == null ? defaultVal : Integer.parseInt(val.trim());
        }

        private long getLong(Properties props, String key, long defaultVal) {
            String val = props.getProperty(key);
            return val == null ? defaultVal : Long.parseLong(val.trim());
        }
    }
}