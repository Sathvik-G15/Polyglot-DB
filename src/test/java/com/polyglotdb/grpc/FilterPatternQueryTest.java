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
 * Phase-3.5 integration tests for {@code PatternQuery} + {@link FilterExpr}.
 *
 * <p>The filter runs AFTER the glob match, on the candidates. These tests
 * assert that interplay: the filter can only narrow the glob result set,
 * never widen it.
 */
class FilterPatternQueryTest {

    @TempDir
    Path tempDir;

    private KVStore store;
    private Server server;
    private ManagedChannel channel;
    private KVStoreGrpc.KVStoreStub stub;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
        String name = "FilterPatternQueryTest-" + System.nanoTime();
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
        put("user:1", "alice");
        put("user:2", "bob");
        put("user:3", "carol");
        put("admin:1", "dave");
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

    private List<KeyValueEntry> pattern(String glob, String expr, boolean utf8) throws Exception {
        var req = PatternQueryRequest.newBuilder()
            .setGlob(glob)
            .setLimit(64)
            .setChunkSize(32);
        if (expr != null) {
            req.setFilterExpr(FilterExpr.newBuilder().setExpr(expr).setValueIsUtf8(utf8).build());
        }
        var obs = new RecordingObserver();
        stub.patternQuery(req.build(), obs);
        assertTrue(obs.latch.await(5, TimeUnit.SECONDS), "patternQuery never completed");
        if (obs.error != null) throw new AssertionError("patternQuery errored", obs.error);
        return obs.collected;
    }

    @Test
    void blankFilter_returnsAllGlobMatches() throws Exception {
        seed();
        var seen = pattern("user:*", "", false);
        assertEquals(List.of("user:1", "user:2", "user:3"), keys(seen));
    }

    @Test
    void keyFilter_appliedAfterGlob_narrowsResult() throws Exception {
        seed();
        var seen = pattern("user:*", "key == \"user:2\"", false);
        assertEquals(List.of("user:2"), keys(seen));
    }

    @Test
    void valueSizeAndSeq_filterAppliedAfterGlob() throws Exception {
        seed();
        // value.size == 3 ("bob") AND seq <= 3 -> just user:2.
        var seen = pattern("user:*", "value.size == 3 AND seq <= 3", false);
        assertEquals(List.of("user:2"), keys(seen));
    }

    @Test
    void valueAsString_filterAppliedAfterGlob_withUtf8() throws Exception {
        seed();
        var seen = pattern("user:*", "value_as_string == \"carol\"", true);
        assertEquals(List.of("user:3"), keys(seen));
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
