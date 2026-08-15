package com.polyglotdb.grpc;

import com.google.protobuf.ByteString;
import com.polyglotdb.KVStore;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-3 gRPC end-to-end coverage over a real TCP socket (not the
 * in-process channel used by {@link Phase3RpcTest}).
 *
 * <p>Wires the production {@link GrpcServer} on an ephemeral port and
 * connects via a real {@link NettyChannelBuilder} to
 * {@code 127.0.0.1:<bound>}. Exercises all eight wire-level RPCs
 * (Put, Get, Delete, Exists, ClusterStatus, RangeScan, PatternQuery,
 * Subscribe) and the sticky-read redirect path which surfaces a
 * {@link KVStoreServiceImpl#LEADER_HINT_KEY} trailer when the cluster
 * has not converged past the requested {@code lastAckSeq}.
 */
class GrpcTcpE2ETest {

    @TempDir
    Path tempDir;

    private KVStore store;
    private GrpcServer server;
    private ManagedChannel channel;
    private KVStoreGrpc.KVStoreFutureStub futureStub;
    private KVStoreGrpc.KVStoreStub stub;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
        server = new GrpcServer(0, store); // ephemeral port
        server.start();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
            .usePlaintext()
            .build();
        futureStub = KVStoreGrpc.newFutureStub(channel);
        stub = KVStoreGrpc.newStub(channel);
    }

    @AfterEach
    void tearDown() {
        if (channel != null) channel.shutdownNow();
        if (server != null) server.stop();
        if (store != null) { try { store.close(); } catch (Exception ignored) {} }
    }

    @Test
    void putGetExistsDelete_roundtrip_overRealTcp() throws Exception {
        futureStub.put(PutRequest.newBuilder()
            .setKey("alpha").setValue(ByteString.copyFromUtf8("a-val")).build()).get(5, TimeUnit.SECONDS);

        var got = futureStub.get(GetRequest.newBuilder().setKey("alpha").build()).get(5, TimeUnit.SECONDS);
        assertTrue(got.getFound());
        assertEquals("a-val", got.getValue().toStringUtf8());

        var exists = futureStub.exists(ExistsRequest.newBuilder().setKey("alpha").build())
            .get(5, TimeUnit.SECONDS);
        assertTrue(exists.getExists());

        futureStub.delete(DeleteRequest.newBuilder().setKey("alpha").build()).get(5, TimeUnit.SECONDS);

        var after = futureStub.exists(ExistsRequest.newBuilder().setKey("alpha").build())
            .get(5, TimeUnit.SECONDS);
        assertFalse(after.getExists());
    }

    @Test
    void clusterStatus_returnsSingleNodeState() throws Exception {
        futureStub.put(PutRequest.newBuilder()
            .setKey("k1").setValue(ByteString.copyFromUtf8("v1")).build()).get(5, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder()
            .setKey("k2").setValue(ByteString.copyFromUtf8("v2")).build()).get(5, TimeUnit.SECONDS);

        var status = futureStub.clusterStatus(ClusterStatusRequest.newBuilder().build())
            .get(5, TimeUnit.SECONDS);
        assertNotNull(status);
        assertEquals("single_node", status.getReplicationState());
        assertTrue(status.getLocalAppliedSeq() >= 2L);
    }

    @Test
    void rangeScan_streamsLexicographically_overTcp() throws Exception {
        seed();
        List<KeyValueEntry> seen = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        Throwable[] err = new Throwable[1];
        stub.rangeScan(RangeScanRequest.newBuilder()
            .setStartKey("u").setEndKey("z").setChunkSize(8).build(),
            new RecordingObserver<>(seen, done, err));
        assertTrue(done.await(5, TimeUnit.SECONDS), "rangeScan never completed");
        assertNull(err[0], "rangeScan errored: " + err[0]);
        assertFalse(seen.isEmpty(), "expected at least one row");
        for (int i = 1; i < seen.size(); i++) {
            String prev = seen.get(i - 1).getKey();
            String curr = seen.get(i).getKey();
            assertTrue(prev.compareTo(curr) <= 0,
                "out-of-order: " + prev + " > " + curr + " list=" + seen);
        }
    }

    @Test
    void patternQuery_matchesGlob_overTcp() throws Exception {
        seed();
        List<KeyValueEntry> seen = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        Throwable[] err = new Throwable[1];
        stub.patternQuery(PatternQueryRequest.newBuilder()
            .setGlob("user:*").setLimit(32).setChunkSize(16).build(),
            new RecordingObserver<>(seen, done, err));
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertNull(err[0]);
        for (KeyValueEntry e : seen) {
            assertTrue(e.getKey().startsWith("user:"), "off-pattern: " + e.getKey());
        }
    }

    @Test
    void subscribe_replayAndLive_overTcp() throws Exception {
        seed();
        List<SubscribeEvent> events = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        Throwable[] err = new Throwable[1];
        var observer = new StreamObserver<SubscribeEvent>() {
            @Override public void onNext(SubscribeEvent v) { events.add(v); }
            @Override public void onError(Throwable t) { err[0] = t; done.countDown(); }
            @Override public void onCompleted() { done.countDown(); }
        };
        stub.subscribe(SubscribeRequest.newBuilder()
            .setPattern("user:*").setChunkSize(8).build(), observer);
        // Wait briefly for replay phase, then write a live entry.
        Thread.sleep(500);
        futureStub.put(PutRequest.newBuilder()
            .setKey("user:live").setValue(ByteString.copyFromUtf8("L")).build())
            .get(5, TimeUnit.SECONDS);
        Thread.sleep(800);
        assertNull(err[0], "subscribe errored: " + err[0]);
        long live = events.stream().filter(e -> e.getKey().startsWith("user:")).count();
        assertTrue(live >= 3, "expected >=3 user:* events (seed+live), got " + live);
    }

    /**
     * Sticky-read redirect over real TCP: ask for a {@code lastAckSeq}
     * the cluster has not yet converged to and verify the server returns
     * {@link Status#FAILED_PRECONDITION} carrying the
     * {@code x-polyglotdb-leader} trailer.
     */
    @Test
    void stickyReadRedirect_carriesLeaderTrailer() throws Exception {
        futureStub.put(PutRequest.newBuilder()
            .setKey("seed").setValue(ByteString.copyFromUtf8("seed")).build()).get(5, TimeUnit.SECONDS);

        // Capture trailers via a client interceptor.
        TrailerCapture cap = new TrailerCapture();
        ManagedChannel captured = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
            .usePlaintext()
            .intercept(cap)
            .build();
        try {
            KVStoreGrpc.KVStoreFutureStub stub2 = KVStoreGrpc.newFutureStub(captured);
            var req = GetRequest.newBuilder()
                .setKey("seed")
                .setLastAckSeq(Long.MAX_VALUE / 2) // far above local_applied_seq
                .build();
            var got = stub2.get(req);
            try {
                got.get(5, TimeUnit.SECONDS);
                fail("expected FAILED_PRECONDITION sticky-read redirect");
            } catch (java.util.concurrent.ExecutionException ex) {
                assertTrue(ex.getCause() instanceof io.grpc.StatusRuntimeException,
                    "expected StatusRuntimeException, got " + ex.getCause());
                var sre = (io.grpc.StatusRuntimeException) ex.getCause();
                assertEquals(Status.Code.FAILED_PRECONDITION, sre.getStatus().getCode());
                Metadata trailers = sre.getTrailers();
                assertNotNull(trailers, "FAILED_PRECONDITION must carry trailers");
                Metadata.Key<String> key = Metadata.Key.of("x-polyglotdb-leader",
                    Metadata.ASCII_STRING_MARSHALLER);
                String leaderId = trailers.get(key);
                assertNotNull(leaderId, "x-polyglotdb-leader trailer missing");
                assertFalse(leaderId.isEmpty(), "leader id is empty");
            }
        } finally {
            captured.shutdownNow();
        }
    }

    // ----------------------------------------------------------------
    // helpers
    // ----------------------------------------------------------------

    private void seed() throws Exception {
        futureStub.put(PutRequest.newBuilder().setKey("user:1").setValue(ByteString.copyFromUtf8("alice")).build()).get(5, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("user:2").setValue(ByteString.copyFromUtf8("bob")).build()).get(5, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("user:3").setValue(ByteString.copyFromUtf8("carol")).build()).get(5, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("other:1").setValue(ByteString.copyFromUtf8("delta")).build()).get(5, TimeUnit.SECONDS);
    }

    /** Generic observer that records each onNext and signals the latch on terminal. */
    private static final class RecordingObserver<V> implements StreamObserver<V> {
        private final List<V> collected;
        private final CountDownLatch done;
        private final Throwable[] err;

        RecordingObserver(List<V> collected, CountDownLatch done, Throwable[] err) {
            this.collected = collected;
            this.done = done;
            this.err = err;
        }

        @Override public void onNext(V v) { collected.add(v); }
        @Override public void onError(Throwable t) { err[0] = t; done.countDown(); }
        @Override public void onCompleted() { done.countDown(); }
    }

    /** Client interceptor that captures the trailing metadata of the response. */
    private static final class TrailerCapture implements ClientInterceptor {
        @Override public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method, CallOptions callOptions,
            io.grpc.Channel next) {
            return new ClientCall<ReqT, RespT>() {
                private ClientCall<ReqT, RespT> delegate;

                @Override public void start(Listener<RespT> responseListener, Metadata headers) {
                    Metadata captured = new Metadata();
                    Listener<RespT> wrapper = new ForwardingSimpleListener(responseListener) {
                        @Override public void onClose(io.grpc.Status status, Metadata trailers) {
                            if (status.getCode() != Status.Code.OK) {
                                for (String k : trailers.keys()) {
                                    if ("x-polyglotdb-leader".equals(k)) {
                                        captured.put(Metadata.Key.of(k,
                                            Metadata.ASCII_STRING_MARSHALLER),
                                            trailers.get(Metadata.Key.of(k,
                                                Metadata.ASCII_STRING_MARSHALLER)));
                                    }
                                }
                            }
                            super.onClose(status, trailers);
                        }
                    };
                    delegate = next.newCall(method, callOptions);
                    delegate.start(wrapper, headers);
                }

                @Override public void request(int numMessages) { delegate.request(numMessages); }
                @Override public void cancel(String message, Throwable cause) { delegate.cancel(message, cause); }
                @Override public void halfClose() { delegate.halfClose(); }
                @Override public void sendMessage(ReqT message) { delegate.sendMessage(message); }
            };
        }
    }

    /** Minimal forwarder so TrailerCapture can wrap the response listener. */
    private abstract static class ForwardingSimpleListener<RespT>
        extends ClientCall.Listener<RespT> {
        protected final ClientCall.Listener<RespT> delegate;
        ForwardingSimpleListener(ClientCall.Listener<RespT> delegate) {
            this.delegate = delegate;
        }
        @Override public void onHeaders(Metadata headers) { delegate.onHeaders(headers); }
        @Override public void onMessage(RespT message) { delegate.onMessage(message); }
        @Override public void onClose(io.grpc.Status status, Metadata trailers) {
            delegate.onClose(status, trailers);
        }
        @Override public void onReady() { delegate.onReady(); }
    }
}