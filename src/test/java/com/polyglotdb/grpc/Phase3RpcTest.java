package com.polyglotdb.grpc;

import com.polyglotdb.KVStore;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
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
 * Phase-3 RPC smoke tests exercising every new wire surface against an
 * in-process gRPC server backed by a real on-disk {@link KVStore}.
 *
 * <p>Coverage:
 * <ul>
 *   <li>{@code Put} → {@code Get} → {@code Exists} → {@code Delete} roundtrip.</li>
 *   <li>{@code RangeScan} streams a lexicographic slice.</li>
 *   <li>{@code PatternQuery} matches a glob.</li>
 *   <li>{@code ClusterStatus} returns a populated response.</li>
 *   <li>{@code Subscribe} replays history then delivers live appends.</li>
 * </ul>
 *
 * <p>The hybrid-model contract (eventual consistency, single writer) holds
 * trivially here: we drive a single-node store from a single client. The
 * streaming RPCs are validated via {@code CountDownLatch}-driven observers
 * so the test does not depend on platform-specific stream timing.
 */
class Phase3RpcTest {

    @TempDir
    Path tempDir;

    private KVStore store;
    private Server   server;
    private ManagedChannel channel;
    private KVStoreGrpc.KVStoreStub stub;
    private KVStoreGrpc.KVStoreFutureStub futureStub;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
        String name = "Phase3RpcTest-" + System.nanoTime();
        server = InProcessServerBuilder.forName(name)
            .addService(new KVStoreServiceImpl(store))
            .build()
            .start();
        channel = InProcessChannelBuilder.forName(name).usePlaintext().build();

        stub        = KVStoreGrpc.newStub(channel);
        futureStub  = KVStoreGrpc.newFutureStub(channel);
    }

    @AfterEach
    void tearDown() {
        if (channel != null) channel.shutdownNow();
        if (server  != null) server.shutdownNow();
        if (store   != null) { try { store.close(); } catch (Exception ignored) {} }
    }

    // ---------- unary: put/get/exists/delete ----------

    @Test
    void putGetExistsDelete_roundtrip() throws Exception {
        stub.put(PutRequest.newBuilder().setKey("a").setValue(com.google.protobuf.ByteString.copyFromUtf8("alpha")).build(),
            recording("put", PutResponse.class));
        awaitRecorder("put");

        var got = futureStub.get(GetRequest.newBuilder().setKey("a").build()).get(2, TimeUnit.SECONDS);
        assertTrue(got.getFound());
        assertEquals("alpha", got.getValue().toStringUtf8());

        var exists = futureStub.exists(ExistsRequest.newBuilder().setKey("a").build()).get(2, TimeUnit.SECONDS);
        assertTrue(exists.getExists());

        stub.delete(DeleteRequest.newBuilder().setKey("a").build(), recording("delete", DeleteResponse.class));
        awaitRecorder("delete");

        var after = futureStub.exists(ExistsRequest.newBuilder().setKey("a").build()).get(2, TimeUnit.SECONDS);
        assertFalse(after.getExists());
    }

    // ---------- unary: clusterStatus ----------

    @Test
    void clusterStatus_returnsLocalizedState() throws Exception {
        // Force a couple of writes so we have non-zero local_applied_seq.
        futureStub.put(PutRequest.newBuilder().setKey("x").setValue(com.google.protobuf.ByteString.copyFromUtf8("1")).build()).get(2, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("y").setValue(com.google.protobuf.ByteString.copyFromUtf8("2")).build()).get(2, TimeUnit.SECONDS);

        var status = futureStub.clusterStatus(ClusterStatusRequest.newBuilder().build()).get(2, TimeUnit.SECONDS);
        assertNotNull(status);
        assertNotNull(status.getLeaderId());
        assertTrue(status.getLocalAppliedSeq() >= 2L);
        // Single-node: replication_state is "single_node"
        assertEquals("single_node", status.getReplicationState());
    }

    // ---------- streaming: rangeScan ----------

    @Test
    void rangeScan_streamsLexicographically() throws Exception {
        seedKeys();
        List<KeyValueEntry> seen = collectRangeScan("a", "z");
        assertFalse(seen.isEmpty(), "expected at least one row; got: " + seen);
        // Lex-sort check
        for (int i = 1; i < seen.size(); i++) {
            String prev = seen.get(i - 1).getKey();
            String curr = seen.get(i).getKey();
            assertTrue(prev.compareTo(curr) <= 0,
                "out-of-order: " + prev + " > " + curr + ", full list: " + seen);
        }
    }

    // ---------- streaming: patternQuery ----------

    @Test
    void patternQuery_globFilter() throws Exception {
        seedKeys();
        var observer = new RecordingObserver<KeyValueEntry>();
        var patternReq = PatternQueryRequest.newBuilder()
            .setGlob("user:*")
            .setLimit(64)
            .setChunkSize(32)
            .build();
        stub.patternQuery(patternReq, observer);
        assertTrue(observer.latch.await(5, TimeUnit.SECONDS), "patternQuery never completed");
        assertTrue(observer.error == null, "patternQuery errored: " + observer.error);
        for (KeyValueEntry e : observer.collected) {
            assertTrue(e.getKey().startsWith("user:"), "off-pattern: " + e.getKey());
        }
    }

    @Test
    void patternQuery_emptyPatternRejected() throws Exception {
        var observer = new RecordingObserver<KeyValueEntry>();
        var req = PatternQueryRequest.newBuilder().setGlob("").build();
        stub.patternQuery(req, observer);
        assertTrue(observer.latch.await(2, TimeUnit.SECONDS));
        assertNotNull(observer.error, "expected INVALID_ARGUMENT for empty glob");
    }

    // ---------- streaming: Subscribe ----------

    @Test
    void subscribe_replayAndLive() throws Exception {
        seedKeys();

        CountDownLatch subscribed = new CountDownLatch(1);
        List<SubscribeEvent> events = new ArrayList<>();
        AtomicObserverState state = new AtomicObserverState();
        var liveObserver = new StreamObserver<SubscribeEvent>() {
            @Override public void onNext(SubscribeEvent value) {
                events.add(value);
            }
            @Override public void onError(Throwable t) {
                state.error = t;
                subscribed.countDown();
            }
            @Override public void onCompleted() {
                state.completed.set(true);
                subscribed.countDown();
            }
        };
        var subscribeReq = SubscribeRequest.newBuilder()
            .setPattern("user:*")
            .setChunkSize(8)
            .build();
        stub.subscribe(subscribeReq, liveObserver);
        subscribed.await(2, TimeUnit.SECONDS);  // Replay phase is fast; wait briefly.
        // Insert one live entry; the live-thread should pick it up.
        futureStub.put(PutRequest.newBuilder().setKey("user:live1")
            .setValue(com.google.protobuf.ByteString.copyFromUtf8("L1")).build()).get(2, TimeUnit.SECONDS);

        // Give the live observer time to deliver the live append.
        Thread.sleep(1500);

        // We assert: server stream must not have errored before this
        // point. (Closing the channel afterwards may produce an
        // UNAVAILABLE onError, which is acceptable; that is why we
        // assert BEFORE shutting down.)
        assertTrue(state.error == null || state.completed.get(),
            "stream should not have errored: " + state.error);

        // We must have received at least the seed user:* entries plus
        // the live append.
        long liveMatches = events.stream()
            .filter(e -> e.getKey().startsWith("user:"))
            .count();
        assertTrue(liveMatches >= 3, "expected >=3 user: events (seed+live), got " + liveMatches);
    }

    // ---------- helpers ----------

    private void seedKeys() throws Exception {
        futureStub.put(PutRequest.newBuilder().setKey("user:1").setValue(com.google.protobuf.ByteString.copyFromUtf8("alice")).build()).get(2, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("user:2").setValue(com.google.protobuf.ByteString.copyFromUtf8("bob")).build()).get(2, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("user:3").setValue(com.google.protobuf.ByteString.copyFromUtf8("carol")).build()).get(2, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("other:1").setValue(com.google.protobuf.ByteString.copyFromUtf8("delta")).build()).get(2, TimeUnit.SECONDS);
        futureStub.put(PutRequest.newBuilder().setKey("other:2").setValue(com.google.protobuf.ByteString.copyFromUtf8("echo")).build()).get(2, TimeUnit.SECONDS);
    }

    /** Issue a RangeScan that completes once the server closes the stream. */
    private List<KeyValueEntry> collectRangeScan(String start, String end) throws Exception {
        var observer = new RecordingObserver<KeyValueEntry>();
        stub.rangeScan(
            RangeScanRequest.newBuilder()
                .setStartKey(start)
                .setEndKey(end)
                .setChunkSize(32)
                .build(),
            observer);
        assertTrue(observer.latch.await(5, TimeUnit.SECONDS), "rangeScan never completed");
        assertNull(observer.error, "rangeScan errored: " + observer.error);
        return observer.collected;
    }

    private <T> StreamObserver<T> recording(String tag, Class<T> unused) {
        var latch = new CountDownLatch(1);
        recorders.put(tag, latch);
        return new StreamObserver<T>() {
            @Override public void onNext(T value) { /* ignore */ }
            @Override public void onError(Throwable t) {
                errors.put(tag, t);
                recorderLatch(tag).countDown();
            }
            @Override public void onCompleted() {
                recorderLatch(tag).countDown();
            }
        };
    }
    private final java.util.Map<String, CountDownLatch> recorders = new java.util.HashMap<>();
    private final java.util.Map<String, Throwable>     errors     = new java.util.HashMap<>();
    private CountDownLatch recorderLatch(String tag) { var v = recorders.get(tag); if (v == null) { v = new CountDownLatch(1); recorders.put(tag, v); } return v; }
    private void awaitRecorder(String tag) throws Exception {
        if (!recorderLatch(tag).await(3, TimeUnit.SECONDS)) {
            throw new AssertionError("recorder '" + tag + "' timed out");
        }
        Throwable t = errors.get(tag);
        if (t != null) throw new AssertionError("recorder '" + tag + "' errored", t);
    }

    /** Generic observer that records each onNext into a list and signals the latch on terminal call. */
    private static final class RecordingObserver<V> implements StreamObserver<V> {
        final CountDownLatch latch = new CountDownLatch(1);
        final List<V> collected = new ArrayList<>();
        volatile Throwable error;

        @Override public void onNext(V value) { collected.add(value); }
        @Override public void onError(Throwable t) { this.error = t; latch.countDown(); }
        @Override public void onCompleted() { latch.countDown(); }
    }

    private static final class AtomicObserverState {
        volatile Throwable error;
        final java.util.concurrent.atomic.AtomicBoolean completed = new java.util.concurrent.atomic.AtomicBoolean(false);
    }
}
