package com.polyglotdb.network;

import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

public class PeerConnectionManager {
    private static final Logger logger = LoggerFactory.getLogger(PeerConnectionManager.class);

    private final ReplicationConfig config;
    private final ReplicationManager replicationManager;
    private final String localNodeId;
    private final Executor replicationExecutor;
    private final EventLoopGroup clientGroup;
    private final Timer timer;

    private final Map<String, ConnectionState> connectionStates = new ConcurrentHashMap<>();
    private final Map<String, NettyReplicationClient> clients = new ConcurrentHashMap<>();

    private NettyReplicationServer server;

    /**
     * Test-only partition seam. Defaults to {@link PartitionGate#ALLOW_ALL}
     * and is only set by integration tests via
     * {@link #setPartitionGate(PartitionGate)}.
     */
    private volatile PartitionGate partitionGate = PartitionGate.ALLOW_ALL;

    public PeerConnectionManager(
            ReplicationConfig config,
            ReplicationManager replicationManager,
            String localNodeId,
            Executor replicationExecutor) {
        this.config = config;
        this.replicationManager = replicationManager;
        this.localNodeId = localNodeId;
        this.replicationExecutor = replicationExecutor;
        this.clientGroup = new NioEventLoopGroup(
            config.httpThreadPoolSize(),
            new DefaultThreadFactory("replication-client"));
        this.timer = new HashedWheelTimer(
            new DefaultThreadFactory("replication-timer"));

        for (String peerId : config.peers().keySet()) {
            connectionStates.put(peerId, new ConnectionState());
        }
    }

    public void start() throws InterruptedException {
        ReplicationChannelHandler handler = new ReplicationChannelHandler(
            replicationManager, config, localNodeId, replicationExecutor);

        server = new NettyReplicationServer(config, replicationManager, localNodeId, replicationExecutor);
        server.start();

        for (String peerId : config.peers().keySet()) {
            NettyReplicationClient client = new NettyReplicationClient(
                config, peerId, handler, timer, clientGroup, replicationManager);
            clients.put(peerId, client);
            client.connect();
        }
    }

    public void stop() {
        logger.info("Stopping PeerConnectionManager...");
        clients.values().forEach(NettyReplicationClient::stop);
        clients.clear();

        if (server != null) {
            server.stop();
        }

        clientGroup.shutdownGracefully();
        try {
            clientGroup.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        timer.stop();
        logger.info("PeerConnectionManager stopped");
    }

    public void sendToPeer(String peerId, byte[] frame) {
        // Test seam: a PartitionGate may short-circuit an outgoing frame to
        // simulate a one-way network drop. Production behavior is unchanged
        // because the default gate permits all traffic.
        if (partitionGate != null && !partitionGate.isLinkAllowed(localNodeId, peerId)) {
            return;
        }
        NettyReplicationClient client = clients.get(peerId);
        if (client != null) {
            client.sendFrame(frame);
        }
    }

    /**
     * Inject a {@link PartitionGate}. Used only by integration tests via the
     * {@code HybridClusterHarness}. Passing {@code null} reverts to the
     * default behavior (always allow).
     */
    public void setPartitionGate(PartitionGate gate) {
        this.partitionGate = gate;
    }

    /** @return the current {@link PartitionGate}, never {@code null} (default permits all). */
    public PartitionGate getPartitionGate() {
        return partitionGate;
    }

    public ConnectionState getConnectionState(String peerId) {
        return connectionStates.get(peerId);
    }

    public Map<String, ConnectionState> allConnectionStates() {
        return connectionStates;
    }
}