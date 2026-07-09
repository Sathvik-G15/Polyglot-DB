package com.polyglotdb.integration;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.network.BinaryMessage;
import com.polyglotdb.network.ConnectionState;
import com.polyglotdb.network.NettyReplicationClient;
import com.polyglotdb.network.NettyReplicationServer;
import com.polyglotdb.network.ReplicationChannelHandler;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.replication.ReplicationPeerState;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALSerializer;
import io.netty.channel.Channel;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.*;

class ReplicationIntegrationTest {

    @TempDir
    Path tempDir;

    private NettyReplicationServer server;
    private TestReplicationManager serverManager;
    private TestReplicationManager clientManager;
    private EventLoopGroup clientGroup;
    private Timer timer;
    private int serverPort = 18765;

    @BeforeEach
    void setUp() throws Exception {
        serverManager = new TestReplicationManager();
        clientManager = new TestReplicationManager();

        ReplicationConfig serverConfig = createConfig("nodeA", serverPort, serverPort, 18766);
        server = new NettyReplicationServer(serverConfig, serverManager, "nodeA", Runnable::run);
        server.start();

        serverPort = ((InetSocketAddress) server.serverChannel().localAddress()).getPort();

        clientGroup = new NioEventLoopGroup(1);
        timer = new HashedWheelTimer();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop();
        }
        if (clientGroup != null) {
            clientGroup.shutdownGracefully();
        }
        if (timer != null) {
            timer.stop();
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
    void testClientConnectsAndHandshakeCompletes() throws Exception {
        CountDownLatch connectedLatch = new CountDownLatch(1);
        serverManager.onPeerConnectedCallback = peerId -> connectedLatch.countDown();

        ReplicationConfig clientConfig = createConfig("nodeB", 18766, serverPort, 18766);
        ReplicationChannelHandler clientHandler = new ReplicationChannelHandler(
            clientManager, clientConfig, "nodeB", Runnable::run);

        NettyReplicationClient client = new NettyReplicationClient(
            clientConfig, "nodeA", clientHandler, timer, clientGroup, clientManager);
        client.connect();

        boolean connected = connectedLatch.await(3, TimeUnit.SECONDS);
        assertThat(connected).isTrue();
        assertThat(serverManager.peerConnectedCount).isEqualTo(1);
        assertThat(serverManager.lastPeerId).isEqualTo("nodeB");
    }

    @Test
void testPushMessageDeliveredToServer() throws Exception {
    CountDownLatch serverConnectedLatch = new CountDownLatch(1);
    CountDownLatch clientConnectedLatch = new CountDownLatch(1);
    CountDownLatch pushLatch = new CountDownLatch(1);

    serverManager.onPeerConnectedCallback = peerId -> serverConnectedLatch.countDown();
    clientManager.onPeerConnectedCallback = peerId -> clientConnectedLatch.countDown();

    serverManager.onPushCallback = (sourceId, batch) -> {
        pushLatch.countDown();
    };

    ReplicationConfig clientConfig = createConfig("nodeB", 18766, serverPort, 18766);

    ReplicationChannelHandler clientHandler = new ReplicationChannelHandler(
        clientManager, clientConfig, "nodeB", Runnable::run
    );

    NettyReplicationClient client = new NettyReplicationClient(
        clientConfig, "nodeA", clientHandler, timer, clientGroup, clientManager
    );

    client.connect();

    // ✅ Wait for BOTH sides handshake complete
    assertThat(serverConnectedLatch.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(clientConnectedLatch.await(3, TimeUnit.SECONDS)).isTrue();

    WALEntry entry = new WALEntry(
        1L, OperationType.PUT, "test-key", new byte[]{1, 2, 3, 4}, System.nanoTime(), "nodeB"
    );
    byte[] serializedBatch = WALSerializer.serializePayloadOnly(List.of(entry));

    byte[] pushFrame = BinaryMessage.encodePush("nodeB", 0L, serializedBatch);
    client.sendFrame(pushFrame);

    boolean pushReceived = pushLatch.await(3, TimeUnit.SECONDS);
    assertThat(pushReceived).isTrue();
}

    @Test
void testAckMessageDelivered() throws Exception {
    CountDownLatch serverConnectedLatch = new CountDownLatch(1);
    CountDownLatch clientConnectedLatch = new CountDownLatch(1);
    CountDownLatch ackLatch = new CountDownLatch(1);

    serverManager.onPeerConnectedCallback = peerId -> serverConnectedLatch.countDown();
    clientManager.onPeerConnectedCallback = peerId -> clientConnectedLatch.countDown();

    serverManager.onAckCallback = (peerId, highestSeq) -> ackLatch.countDown();

    ReplicationConfig clientConfig = createConfig("nodeB", 18766, serverPort, 18766);

    ReplicationChannelHandler clientHandler = new ReplicationChannelHandler(
        clientManager, clientConfig, "nodeB", Runnable::run
    );

    NettyReplicationClient client = new NettyReplicationClient(
        clientConfig, "nodeA", clientHandler, timer, clientGroup, clientManager
    );

    client.connect();

    // ✅ Wait for BOTH sides handshake complete
    assertThat(serverConnectedLatch.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(clientConnectedLatch.await(3, TimeUnit.SECONDS)).isTrue();

    byte[] ackFrame = BinaryMessage.encodeAck("nodeB", 42L);
    client.sendFrame(ackFrame);

    boolean ackReceived = ackLatch.await(3, TimeUnit.SECONDS);
    assertThat(ackReceived).isTrue();
    assertThat(serverManager.lastAckSourceId).isEqualTo("nodeB");
    assertThat(serverManager.lastAckSeq).isEqualTo(42L);
}

    private static class TestReplicationManager implements ReplicationManager {
        String lastPeerId;
        int peerConnectedCount = 0;
        int channelInactiveCount = 0;
        byte[] lastPushBatch;
        String lastPullSourceId;
        long lastPullFromSeq;
        int lastPullLimit;
        byte[] lastPullResponseBatch;
        String lastAckSourceId;
        long lastAckSeq;

        Consumer<String> onPeerConnectedCallback = peerId -> {};
        Runnable onChannelInactiveCallback = () -> {};
        java.util.function.BiConsumer<String, byte[]> onPushCallback = (id, batch) -> {};
        java.util.function.BiConsumer<String, Long> onAckCallback = (id, seq) -> {};

        private final Map<io.netty.channel.ChannelId, ConnectionState> states = new ConcurrentHashMap<>();

        @Override
        public ConnectionState getOrCreateState(Channel channel) {
            return states.computeIfAbsent(channel.id(), id -> new ConnectionState());
        }

        @Override
        public void onPeerConnected(String peerId) {
            lastPeerId = peerId;
            peerConnectedCount++;
            onPeerConnectedCallback.accept(peerId);
        }

        @Override
        public void onChannelInactive(Channel channel) {
            channelInactiveCount++;
            onChannelInactiveCallback.run();
        }

        @Override
        public void onPushReceived(String sourceNodeId, byte[] walBatch) {
            lastPushBatch = walBatch;
            onPushCallback.accept(sourceNodeId, walBatch);
        }

        @Override
        public void onPullRequest(String sourceNodeId, long fromSeq, int limit) {
        }

        @Override
        public void onPullResponse(String sourceNodeId, byte[] walBatch) {
        }

        @Override
        public void onAck(String peerId, long highestSeq) {
            lastAckSourceId = peerId;
            lastAckSeq = highestSeq;
            onAckCallback.accept(peerId, highestSeq);
        }

        @Override
        public void onError(com.polyglotdb.network.ErrorCode code, String message) {
        }

        @Override
        public void onBackpressure(String peerId) {
        }

        @Override
        public void onStalePeerNotice(String sourceNodeId, long floorSeq) {
        }

        @Override
        public boolean isBackpressureNeeded() {
            return false;
        }

        @Override
        public long getPeerLag(String peerId) {
            return 0;
        }

        @Override
        public ReplicationPeerState getPeerState(String peerId) {
            return null;
        }

        @Override
        public void markPeerFailed(String peerId) {
        }
         
        @Override
        public long getCurrentSequenceForPeer(String sourceNodeId) {
            return 0L;  // For testing, return 0 or mock as needed
        }

        @Override
        public void markLocalAndPush(WALEntry entry) {
            // no-op for legacy-mesh test stub; full hybrid logic in M2 Step 3
        }

        @Override
        public com.polyglotdb.replication.control.EpochGuard.Decision verifyIncomingEpoch(
                String sourceNodeId, long incomingEpoch,
                com.polyglotdb.replication.control.EpochGuard.BootMode mode) {
            // For Phase-1 legacy-mesh tests: admit everything (return WARM-ACCEPT)
            return new com.polyglotdb.replication.control.EpochGuard.Decision(
                com.polyglotdb.replication.control.EpochGuard.Action.ACCEPT_AND_BUMP,
                incomingEpoch, "test-stub: accept all");
        }
    }
}