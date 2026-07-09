package com.polyglotdb.replication;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.replication.control.EpochGuard;
import com.polyglotdb.replication.exception.ReplicationException;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for {@link ReplicationManagerImpl} active-replica behavior.
 * Verifies that push/pull responses apply to both WAL and engine immediately.
 */
class ReplicationManagerImplTest {

    @TempDir
    Path tempDir;

    private ReplicationConfig config;
    private WAL wal;
    private RocksDBEngine engine;
    private ExecutorService executor;
    private ReplicationManagerImpl rm;
    private Path nodeDir;

    @BeforeEach
    void setUp() throws Exception {
        nodeDir = tempDir.resolve("nodeA");
        java.nio.file.Files.createDirectories(nodeDir);

        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "8080");
        props.setProperty("node.data.dir", nodeDir.toString());
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://127.0.0.1:8080");
        props.setProperty("nodeB.url", "http://127.0.0.1:8081");

        config = ReplicationConfig.load(props);

        wal = new WAL(nodeDir.resolve("wal.log"));
        engine = new RocksDBEngine(nodeDir.resolve("rocksdb"));
        executor = Executors.newSingleThreadExecutor();

        rm = new ReplicationManagerImpl(config, wal, engine, "nodeA", executor);

        wal.appendBatch(List.of(
            new WALEntry(1L, OperationType.PUT, "__init__", new byte[0], System.nanoTime(), "nodeA")
        ));

        rm.start();
    }

    @AfterEach
    void tearDown() {
        rm.stop();
        if (engine != null && engine.isHealthy()) {
            try { engine.close(); } catch (Exception e) { /* ignore */ }
        }
        if (wal != null) {
            try { wal.close(); } catch (Exception e) { /* ignore */ }
        }
        executor.shutdown();
    }

    private List<WALEntry> createTestEntries() {
        return List.of(
            new WALEntry(1L, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime(), "nodeA"),
            new WALEntry(2L, OperationType.PUT, "key2", "value2".getBytes(), System.nanoTime(), "nodeA")
        );
    }

    private byte[] serializePayload(List<WALEntry> entries) {
        int size = 4;
        for (WALEntry e : entries) {
            size += 8;
            size += 2 + e.sourceNodeId().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            size += 1;
            size += 4 + e.key().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            size += 4 + e.value().length;
            size += 8;
            size += 8; // leaderEpoch
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putInt(entries.size());
        for (WALEntry e : entries) {
            buf.putLong(e.sequenceNumber());
            byte[] sourceIdBytes = e.sourceNodeId().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            buf.putShort((short) sourceIdBytes.length);
            buf.put(sourceIdBytes);
            buf.put(e.operation().getCode());
            byte[] keyBytes = e.key().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            buf.putInt(keyBytes.length);
            buf.put(keyBytes);
            buf.putInt(e.value().length);
            buf.put(e.value());
            buf.putLong(e.timestampNanos());
            buf.putLong(e.leaderEpoch());
        }
        return buf.array();
    }

    @Test
    void onPushReceived_appliesToEngine() throws Exception {
        List<WALEntry> entries = createTestEntries();
        byte[] payload = serializePayload(entries);

        rm.onPushReceived("nodeB", payload);

        assertThat(engine.get("key1")).isEqualTo("value1".getBytes());
        assertThat(engine.get("key2")).isEqualTo("value2".getBytes());
    }

    @Test
    void onPullResponse_appliesToEngine() throws Exception {
        List<WALEntry> entries = createTestEntries();
        byte[] payload = serializePayload(entries);

        rm.onPullResponse("nodeB", payload);

        assertThat(engine.get("key1")).isEqualTo("value1".getBytes());
        assertThat(engine.get("key2")).isEqualTo("value2".getBytes());
    }

    @Test
    void onPushReceived_walContainsEntries() throws Exception {
        List<WALEntry> entries = createTestEntries();
        byte[] payload = serializePayload(entries);

        rm.onPushReceived("nodeB", payload);

        assertThat(wal.readFrom(0)).hasSize(2);
    }

    @Test
    void markPeerFailed_transitionsToFailed() throws Exception {
        rm.onPeerConnected("nodeB");

        rm.markPeerFailed("nodeB");

        ReplicationPeerState state = rm.allPeerStates().get("nodeB");
        assertThat(state.state()).isEqualTo(ReplicationState.FAILED);
    }

    @Test
    void markPeerFailed_recordsFailure() throws Exception {
        rm.onPeerConnected("nodeB");

        rm.markPeerFailed("nodeB");

        ReplicationPeerState state = rm.allPeerStates().get("nodeB");
        assertThat(state.consecutiveFailures()).isEqualTo(1);
    }

    @Test
    void markPeerFailed_unknownPeer_noException() {
        rm.markPeerFailed("unknown-peer");
    }

    // =============================
    // M2 Step 3: markLocalAndPush tests
    // =============================

    @Test
    void markLocalAndPush_updatesLatestLocalSeq() {
        long seqBefore = rm.getLatestLocalSeq();

        WALEntry entry = new WALEntry(
            seqBefore + 100L,
            OperationType.PUT,
            "k1",
            "v1".getBytes(),
            System.nanoTime(),
            "nodeA",
            5L);

        rm.markLocalAndPush(entry);

        assertThat(rm.getLatestLocalSeq()).isEqualTo(seqBefore + 100L);
    }

    @Test
    void markLocalAndPush_updatesLatestEpoch() {
        WALEntry entry = new WALEntry(
            42L,
            OperationType.PUT,
            "k1",
            "v1".getBytes(),
            System.nanoTime(),
            "nodeA",
            9L);

        rm.markLocalAndPush(entry);

        assertThat(rm.getLatestEpoch()).isEqualTo(9L);
    }

    @Test
    void markLocalAndPush_nonLocalSourceDoesNotPush() {
        // ConnectionManager is not set in this test, so we cannot verify a
        // real sendToPeer call. Instead verify the watermark does advance for
        // bookkeeping, but the scheduler work is skipped.
        long seqBefore = rm.getLatestLocalSeq();
        long epochBefore = rm.getLatestEpoch();

        WALEntry entry = new WALEntry(
            seqBefore + 1L,
            OperationType.PUT,
            "k1",
            "v1".getBytes(),
            System.nanoTime(),
            "nodeB", // not local
            7L);

        rm.markLocalAndPush(entry);

        // Watermark still updated locally — useful for telemetry, but the
        // outbound scheduler.run() path is gated to local-sourceNodeId only.
        assertThat(rm.getLatestLocalSeq()).isEqualTo(seqBefore + 1L);
        assertThat(rm.getLatestEpoch()).isEqualTo(epochBefore);
    }

    @Test
    void markLocalAndPush_idempotentForSameSeq() {
        WALEntry first = new WALEntry(
            100L, OperationType.PUT, "k1", "v1".getBytes(),
            System.nanoTime(), "nodeA", 3L);
        WALEntry second = new WALEntry(
            100L, OperationType.PUT, "k1", "v2".getBytes(),
            System.nanoTime(), "nodeA", 4L);

        rm.markLocalAndPush(first);
        assertThat(rm.getLatestLocalSeq()).isEqualTo(100L);
        assertThat(rm.getLatestEpoch()).isEqualTo(3L);

        rm.markLocalAndPush(second);
        // smaller seq or smaller epoch must NOT regress the watermark
        assertThat(rm.getLatestLocalSeq()).isEqualTo(100L);
        // epoch higher → bump
        assertThat(rm.getLatestEpoch()).isEqualTo(4L);
    }

    @Test
    void markLocalAndPush_nullEntry_noException() {
        rm.markLocalAndPush(null);
    }

    // =============================
    // M2 Step 4: receive-side epoch-fencing gate tests
    // =============================

    @Test
    void verifyIncomingEpoch_warm_higherBumpsLocalHigh() {
        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "nodeB", 5L, EpochGuard.BootMode.WARM);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.ACCEPT_AND_BUMP);
        assertThat(d.newLocalHigh()).isEqualTo(5L);
        assertThat(rm.getHighestSeenEpochForSource("nodeB")).isEqualTo(5L);
    }

    @Test
    void verifyIncomingEpoch_warm_equalAcceptsAndDoesNotBump() {
        rm.verifyIncomingEpoch("nodeB", 5L, EpochGuard.BootMode.WARM);
        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "nodeB", 5L, EpochGuard.BootMode.WARM);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.ACCEPT_AND_BUMP);
        assertThat(d.newLocalHigh()).isEqualTo(5L);
        // watermark stayed at 5
        assertThat(rm.getHighestSeenEpochForSource("nodeB")).isEqualTo(5L);
    }

    @Test
    void verifyIncomingEpoch_warm_lowerRejectsAndKeepsLocalHigh() {
        rm.verifyIncomingEpoch("nodeB", 5L, EpochGuard.BootMode.WARM);

        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "nodeB", 3L, EpochGuard.BootMode.WARM);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(d.accepted()).isFalse();
        // watermark unchanged at 5
        assertThat(rm.getHighestSeenEpochForSource("nodeB")).isEqualTo(5L);
    }

    @Test
    void verifyIncomingEpoch_warm_repeatedStaleStaysRejected() {
        rm.verifyIncomingEpoch("nodeC", 5L, EpochGuard.BootMode.WARM);

        // Rejection of stale: should NOT advance watermark
        EpochGuard.Decision r1 = rm.verifyIncomingEpoch(
            "nodeC", 4L, EpochGuard.BootMode.WARM);
        EpochGuard.Decision r2 = rm.verifyIncomingEpoch(
            "nodeC", 1L, EpochGuard.BootMode.WARM);

        assertThat(r1.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(r2.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(rm.getHighestSeenEpochForSource("nodeC")).isEqualTo(5L);
    }

    @Test
    void verifyIncomingEpoch_cold_firstEpochZeroAcceptedAsBootstrap() {
        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "newcomer", 0L, EpochGuard.BootMode.COLD_BOOT);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.ACCEPT_BOOTSTRAP);
        assertThat(d.newLocalHigh()).isEqualTo(0L);
    }

    @Test
    void verifyIncomingEpoch_cold_firstEpochNonZeroRejected() {
        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "newcomer", 7L, EpochGuard.BootMode.COLD_BOOT);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.REJECT_UNTRUSTED_BOOT);
        assertThat(d.accepted()).isFalse();
    }

    @Test
    void verifyIncomingEpoch_distinctPerSource() {
        rm.verifyIncomingEpoch("nodeB", 5L, EpochGuard.BootMode.WARM);
        rm.verifyIncomingEpoch("nodeC", 11L, EpochGuard.BootMode.WARM);

        // Should not interfere
        EpochGuard.Decision dB = rm.verifyIncomingEpoch(
            "nodeB", 4L, EpochGuard.BootMode.WARM);
        EpochGuard.Decision dC = rm.verifyIncomingEpoch(
            "nodeC", 10L, EpochGuard.BootMode.WARM);

        assertThat(dB.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(dC.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(rm.getHighestSeenEpochForSource("nodeB")).isEqualTo(5L);
        assertThat(rm.getHighestSeenEpochForSource("nodeC")).isEqualTo(11L);
    }

    @Test
    void verifyIncomingEpoch_unknownSource_defaultsLocalHighToZero() {
        // First-ever arrival from a new source: localHigh = 0
        EpochGuard.Decision d = rm.verifyIncomingEpoch(
            "fresh-node", 1L, EpochGuard.BootMode.WARM);

        assertThat(d.action()).isEqualTo(EpochGuard.Action.ACCEPT_AND_BUMP);
        assertThat(d.newLocalHigh()).isEqualTo(1L);
        assertThat(rm.getHighestSeenEpochForSource("fresh-node")).isEqualTo(1L);
    }
}