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
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-3.5 integration tests exercising the {@code FilterExpr} wiring on
 * {@code RangeScan} against an in-process gRPC server backed by a real
 * on-disk {@link KVStore}.
 *
 * <p>Each test issues a {@code RangeScanRequest} carrying a {@link FilterExpr}
 * and asserts on the streamed {@link KeyValueEntry} set, the short-circuit
 * semantics, and the {@code value_as_string} gate.
 */
class FilterRangeScanTest {

    @TempDir
    Path tempDir;

    private KVStore store;
    private Server server;
    private ManagedChannel channel;
    private KVStoreGrpc.KVStoreStub stub;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
        String name = "FilterRangeScanTest-" + System.nanoTime();
        server = InProcessServerBuilder.forName(name)
            .addService(new KVStoreServiceImpl(store))
            .build()
            .start();
        channel = InProcessChannelBuilder.forName(name).usePlaintext().build();
        stub = KVStoreGrpc.newStub(channel);
    }

    @AfterEach
    void tearDown() {
        if (channel != null) channel.shutdownNow();
        if (server  != null) server.shutdownNow();
        if (store   != null) { try { store.close(); } catch (Exception ignored) {} }
    }

    private void seed() throws Exception {
        put("user:1", "alice");   // 5 bytes
        put("user:2", "bob");     // 3 bytes
        put("user:3", "carol");   // 5 bytes
        put("other:1", "delta");
        put("other:2", "echo");   // 4 bytes
    }

    private void put(String key, String val) throws Exception {
        var latch = new CountDownLatch(1);
        var err = new AtomicReference<Throwable>();
        stub.put(
            PutRequest.newBuilder()
                .setKey(key)
                .setValue(com.google.protobuf.ByteString.copyFromUtf8(val))
                .build(),
            new StreamObserver<PutResponse>() {
                @Override public void onNext(PutResponse value) { }
                @Override public void onError(Throwable t) { err.set(t); latch.countDown(); }
                @Override public void onCompleted() { latch.countDown(); }
            });
        if (!latch.await(2, TimeUnit.SECONDS)) {
            throw new AssertionError("put never completed for key=" + key);
        }
        if (err.get() != null) throw new AssertionError("put errored", err.get());
    }

    private List<KeyValueEntry> scan(String start, String end, String expr, boolean utf8) throws Exception {
        var req = RangeScanRequest.newBuilder()
            .setStartKey(start)
            .setEndKey(end)
            .setChunkSize(32);
        if (expr != null) {
            req.setFilterExpr(FilterExpr.newBuilder().setExpr(expr).setValueIsUtf8(utf8).build());
        }
        return collect(req.build());
    }

    private List<KeyValueEntry> collect(RangeScanRequest req) throws Exception {
        var obs = new RecordingObserver();
        stub.rangeScan(req, obs);
        assertTrue(obs.latch.await(5, TimeUnit.SECONDS), "rangeScan never completed");
        if (obs.error != null) throw new AssertionError("rangeScan errored", obs.error);
        return obs.collected;
    }

    // ---------- tests ----------

    @Test
    void blankFilter_returnsAllRows() throws Exception {
        seed();
        var seen = scan("a", "zz", "", false);
        assertEquals(5, seen.size(), "blank filter is identity");
    }

    @Test
    void noFilterField_returnsAllRows() throws Exception {
        seed();
        var req = RangeScanRequest.newBuilder().setStartKey("a").setEndKey("zz").build();
        var seen = collect(req);
        assertEquals(5, seen.size());
    }

    @Test
    void keyEq_returnsSingleMatch() throws Exception {
        seed();
        var seen = scan("a", "zz", "key == \"user:2\"", false);
        assertEquals(List.of("user:2"), keys(seen));
    }

    @Test
    void keyNe_excludesMatch() throws Exception {
        seed();
        var seen = scan("a", "zz", "key != \"user:2\"", false);
        assertFalse(keys(seen).contains("user:2"));
        assertEquals(4, seen.size());
    }

    @Test
    void keyRangeFilter_narrowsToPrefix() throws Exception {
        seed();
        var seen = scan("a", "zz", "key >= \"user:1\" AND key <= \"user:2\"", false);
        assertEquals(List.of("user:1", "user:2"), keys(seen));
    }

    @Test
    void keyLe_filter() throws Exception {
        seed();
        var seen = scan("a", "zz", "key <= \"user:1\"", false);
        // keys lexicographically <= "user:1": "other:1", "other:2", "user:1"
        assertEquals(List.of("other:1", "other:2", "user:1"), keys(seen));
    }

    @Test
    void seqFilter_narrowsBySequence() throws Exception {
        seed();
        var seen = scan("a", "zz", "seq <= 2", false);
        // Entries 1..2 by WAL order.
        assertEquals(2, seen.size());
        for (KeyValueEntry e : seen) assertTrue(e.getSeq() <= 2);
    }

    @Test
    void valueSizeFilter() throws Exception {
        seed();
        var seen = scan("a", "zz", "value.size == 3", false);
        assertEquals(List.of("user:2"), keys(seen));
    }

    @Test
    void orFilter_combines() throws Exception {
        seed();
        var seen = scan("a", "zz", "key == \"user:1\" OR key == \"user:3\"", false);
        assertEquals(List.of("user:1", "user:3"), keys(seen));
    }

    @Test
    void notFilter_inverts() throws Exception {
        seed();
        var seen = scan("a", "zz", "NOT key == \"other:1\"", false);
        assertFalse(keys(seen).contains("other:1"));
        assertEquals(4, seen.size());
    }

    @Test
    void valueAsString_withUtf8True_matches() throws Exception {
        seed();
        var seen = scan("a", "zz", "value_as_string == \"bob\"", true);
        assertEquals(List.of("user:2"), keys(seen));
    }

    @Test
    void valueAsString_gateViolation_withUtf8False_yieldsInvalidArgument() throws Exception {
        seed();
        var req = RangeScanRequest.newBuilder()
            .setStartKey("a").setEndKey("zz")
            .setFilterExpr(FilterExpr.newBuilder()
                .setExpr("value_as_string == \"bob\"")
                .setValueIsUtf8(false).build())
            .build();
        var obs = new RecordingObserver();
        stub.rangeScan(req, obs);
        assertTrue(obs.latch.await(5, TimeUnit.SECONDS));
        assertNotNull(obs.error, "gate violation must fail the RPC");
        var status = io.grpc.Status.fromThrowable(obs.error);
        assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT, status.getCode());
        assertNotNull(status.getDescription());
        assertTrue(status.getDescription().startsWith("filter: "));
    }

    // ---------- malformed filters ----------

    @Test
    void malformedFilter_invalidArgument_beforeAnyRow() throws Exception {
        seed();
        var req = RangeScanRequest.newBuilder()
            .setStartKey("a").setEndKey("zz")
            .setFilterExpr(FilterExpr.newBuilder()
                .setExpr("key == ").setValueIsUtf8(false).build())
            .build();
        var obs = new RecordingObserver();
        stub.rangeScan(req, obs);
        assertTrue(obs.latch.await(5, TimeUnit.SECONDS));
        assertNotNull(obs.error);
        var status = io.grpc.Status.fromThrowable(obs.error);
        assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT, status.getCode());
    }

    @Test
    void unknownField_invalidArgument() throws Exception {
        seed();
        var req = RangeScanRequest.newBuilder()
            .setStartKey("a").setEndKey("zz")
            .setFilterExpr(FilterExpr.newBuilder()
                .setExpr("nope == \"x\"").setValueIsUtf8(false).build())
            .build();
        var obs = new RecordingObserver();
        stub.rangeScan(req, obs);
        assertTrue(obs.latch.await(5, TimeUnit.SECONDS));
        assertNotNull(obs.error);
        var status = io.grpc.Status.fromThrowable(obs.error);
        assertEquals(io.grpc.Status.Code.INVALID_ARGUMENT, status.getCode());
    }

    // ---------- helpers ----------

    private static List<String> keys(List<KeyValueEntry> entries) {
        var out = new java.util.ArrayList<String>();
        for (KeyValueEntry e : entries) out.add(e.getKey());
        return out;
    }

    private static final class RecordingObserver implements StreamObserver<KeyValueEntry> {
        final CountDownLatch latch = new CountDownLatch(1);
        final List<KeyValueEntry> collected = new ArrayList<>();
        volatile Throwable error;

        @Override public void onNext(KeyValueEntry value) { collected.add(value); }
        @Override public void onError(Throwable t) { this.error = t; latch.countDown(); }
        @Override public void onCompleted() { latch.countDown(); }
    }
}
