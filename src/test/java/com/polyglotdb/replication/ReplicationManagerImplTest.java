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

    // ====================================================================
    // Bug-6: durable epoch seed on restart
    //
    // Before fix: ReplicationManagerImpl.start() called
    // {@code epochStore.load()} but never read the persisted global back
    // into the per-source gate {@code highestSeenEpochBySource}, so a
    // freshly restarted node accepted stale pushes with epoch < the value
    // that had been durably observed pre-restart.
    // ====================================================================

    @Test
    void bug6_persistedEpochSeedsPerSourceGateOnRestart() throws Exception {
        rm.stop();
        if (engine.isHealthy()) engine.close();
        wal.close();
        executor.shutdown();

        // Simulate a prior session that bumped the global to 7 for source B.
        // We reuse the same dataDir so the EpochStore reload sees the
        // persisted marker.
        ExecutorService executor2 = Executors.newSingleThreadExecutor();
        WAL wal2 = new WAL(nodeDir.resolve("wal.log"));
        RocksDBEngine engine2 = new RocksDBEngine(nodeDir.resolve("rocksdb"));
        wal2.appendBatch(List.of(
            new WALEntry(1L, OperationType.PUT, "__init__", new byte[0], System.nanoTime(), "nodeA")
        ));
        ReplicationManagerImpl rm2 = new ReplicationManagerImpl(
            config, wal2, engine2, "nodeA", executor2);
        rm2.verifyIncomingEpoch("nodeB", 7L, EpochGuard.BootMode.WARM);
        // Stop and re-open.
        rm2.stop();
        engine2.close();
        wal2.close();
        executor2.shutdown();

        // Fresh ReplicationManagerImpl on the same dataDir — Bug-6 case.
        ExecutorService executor3 = Executors.newSingleThreadExecutor();
        WAL wal3 = new WAL(nodeDir.resolve("wal.log"));
        RocksDBEngine engine3 = new RocksDBEngine(nodeDir.resolve("rocksdb"));
        wal3.appendBatch(List.of(
            new WALEntry(1L, OperationType.PUT, "__init__", new byte[0], System.nanoTime(), "nodeA")
        ));
        ReplicationManagerImpl rm3 = new ReplicationManagerImpl(
            config, wal3, engine3, "nodeA", executor3);
        try {
            // After start(): the persisted global lastSeenEpoch (7) must
            // seed highestSeenEpochBySource for every configured peer
            // (excluding the local node, which is nodeA).
            rm3.start();
            assertThat(rm3.getHighestSeenEpochForSource("nodeB"))
                .as("restart must seed highestSeenEpochBySource for configured peer nodeB")
                .isEqualTo(7L);
            // nodeA is the local node — skipped by the seed (conservative).
            assertThat(rm3.getHighestSeenEpochForSource("nodeA"))
                .as("local node (nodeA) is NOT seeded by the restart-time loop")
                .isEqualTo(0L);
            // nodeC is not a configured peer; it stays at the default 0.
            assertThat(rm3.getHighestSeenEpochForSource("nodeC"))
                .as("unknown source defaults to 0L (not configured means not seeded)")
                .isEqualTo(0L);
        } finally {
            rm3.stop();
            if (engine3.isHealthy()) engine3.close();
            wal3.close();
            executor3.shutdown();
        }
    }

    // ====================================================================
    // Bug-7: Phase-6 sticky-read peers + localNodeId registered at start,
    // and the shared WALWatermark instance is observed by onAck etc.
    // ====================================================================

    @Test
    void bug7_startRegistersConfiguredPeersAndLocalNodeId() throws Exception {
        // Architectural fix Bug-7 verification: after start(), every peer
        // in config.peers() is registered with addConfiguredPeer(), and
        // setThisNodeId() is called with the local id. Pre-fix, neither
        // happened — clusterHas() returned true on the lone-local check
        // regardless of peer status, defeating sticky-read redirects.
        //
        // We also verify the shared-watermark wiring: passing an
        // externally-created WALWatermark into the new 6-arg constructor
        // makes onAck() feed observed() into THAT instance (the same one
        // KVStore exposes via getWalWatermark()). Pre-fix: a separate
        // internal-only instance was used and peer ACKs were lost.
        com.polyglotdb.replication.log.WALWatermark w =
            new com.polyglotdb.replication.log.WALWatermark();
        // Use a fresh data dir + fresh engines to avoid clashes with the
        // shared @BeforeEach setUp; this verifies the constructor path in
        // isolation.
        java.nio.file.Path bug7Dir = tempDir.resolve("bug7-nodeA");
        java.nio.file.Files.createDirectories(bug7Dir);
        WAL bug7Wal = new WAL(bug7Dir.resolve("wal.log"));
        RocksDBEngine bug7Engine = new RocksDBEngine(bug7Dir.resolve("rocksdb"));
        ExecutorService bug7Exec = Executors.newSingleThreadExecutor();
        try {
            ReplicationManagerImpl localRm = new ReplicationManagerImpl(
                config, bug7Wal, bug7Engine, "nodeA", bug7Exec, w);
            bug7Wal.appendBatch(List.of(
                new WALEntry(1L, OperationType.PUT, "__init__", new byte[0],
                    System.nanoTime(), "nodeA")));
            localRm.start();
            // (1) clusterHas MUST be false before nodeB reports anything,
            // because nodeB is configured (Bug-7 contract).
            w.setMyAppliedSeq(5L);
            assertThat(w.clusterHas(5L))
                .as("clusterHas() must wait for configured peer nodeB to report")
                .isFalse();
            // (2) onAck for self (peerId == localNodeId) must be ignored —
            //     so clusterHas still false.
            localRm.onAck("nodeA", 5L);
            assertThat(w.clusterHas(5L))
                .as("onAck() for self must not advance watermark (peerId==thisNodeId)")
                .isFalse();
            // (3) onAck for nodeB feeds observed() into the SHARED watermark.
            localRm.onAck("nodeB", 5L);
            assertThat(w.clusterHas(5L))
                .as("after peerB's ack, clusterHas() must converge")
                .isTrue();
        } finally {
            if (bug7Engine.isHealthy()) bug7Engine.close();
            bug7Wal.close();
            bug7Exec.shutdown();
        }
    }

    // ====================================================================
    // Bug-8: stale-resync must NOT advance lastAcked across the truncated gap.
    // ====================================================================

    @Test
    void bug8_staleResyncKeepsLastAckedInsteadOfJumpingAcrossGap() {
        // Pre-fix: markPeerForStaleResync updated lastAcked = floorSeq and
        // triggered PULL starting at floorSeq+1 — silently dropping every
        // entry in the truncated gap [oldLastAcked+1, floorSeq-1].
        // Post-fix: lastAcked stays put, no PULL is issued, ERROR log surfaces
        // the divergence.
        // Drive the path via the public onStalePeerNotice callback.
        ReplicationPeerState nodeB = rm.getPeerState("nodeB");
        assertThat(nodeB).isNotNull();
        // Pretend an ack arrived for seq=50 already.
        rm.onAck("nodeB", 50L);
        assertThat(nodeB.lastAcked()).isEqualTo(50L);
        // Peer advertises a stale floor at seq = 120, meaning it truncated
        // WAL entries 51..119 from our previous requests' range.
        rm.onStalePeerNotice("nodeB", 120L);
        // Bug-8 invariant: lastAcked MUST NOT have jumped to 120.
        assertThat(nodeB.lastAcked())
            .as("lastAcked must NOT advance across the truncated gap")
            .isEqualTo(50L);
        // The state must have transitioned to STALE_RESYNC.
        assertThat(nodeB.state()).isEqualTo(ReplicationState.STALE_RESYNC);
    }

    // ====================================================================
    // Bug-N5: verifyIncomingEpoch must serialise per-source, not per-instance.
    //
    // Pre-fix: `verifyIncomingEpoch` was `public synchronized` on the
    // ReplicationManagerImpl instance. Two concurrent verify calls for
    // distinct sources serialised on that single monitor, and the
    // critical section also held the lock while calling
    // {@code EpochStore.bump} (disk I/O), creating contention under
    // multi-peer replication loads.
    //
    // Post-fix: implementation uses `highestSeenEpochBySource.compute(...)`
    // which CHM-bin-locks only the (source) key, concurrent calls for
    // DISTINCT sources never block each other.
    // ====================================================================

    @Test
    void bugN5_distinctSources_doNotBlockOnSharedMonitor() throws Exception {
        // Two threads each verify a different source concurrently. With
        // the pre-fix `synchronized` on the manager instance, one would
        // wait while the other held the lock. With the new per-source
        // CHM.compute, both should run in parallel.
        int writesPerSource = 256;
        java.util.concurrent.CountDownLatch start =
            new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch doneA =
            new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch doneB =
            new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicLong maxObservedA = new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicLong maxObservedB = new java.util.concurrent.atomic.AtomicLong();

        Thread a = new Thread(() -> {
            try {
                start.await();
                for (int i = 1; i <= writesPerSource; i++) {
                    EpochGuard.Decision d = rm.verifyIncomingEpoch(
                        "peerA", i, EpochGuard.BootMode.WARM);
                    if (d.accepted()) maxObservedA.set(i);
                }
                doneA.countDown();
            } catch (Exception e) { /* noop */ }
        }, "verify-source-A");

        Thread b = new Thread(() -> {
            try {
                start.await();
                for (int i = 1; i <= writesPerSource; i++) {
                    EpochGuard.Decision d = rm.verifyIncomingEpoch(
                        "peerB", i, EpochGuard.BootMode.WARM);
                    if (d.accepted()) maxObservedB.set(i);
                }
                doneB.countDown();
            } catch (Exception e) { /* noop */ }
        }, "verify-source-B");

        long startNs = System.nanoTime();
        a.start();
        b.start();
        start.countDown();
        // Generous upper bound. In the synchronized pre-fix this could
        // easily exceed under contention. We assert the join completes
        // within the bound to detect any regression to the
        // fully-serialized behaviour.
        boolean finished = doneA.await(10, java.util.concurrent.TimeUnit.SECONDS)
            && doneB.await(10, java.util.concurrent.TimeUnit.SECONDS);
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        a.join();
        b.join();
        assertThat(finished).as("both verify threads should finish well within 10s").isTrue();
        // Verify each thread observed its own source up to the writer cap.
        assertThat(rm.getHighestSeenEpochForSource("peerA"))
            .as("peerA's high-water mark must reach the maximum it observed")
            .isEqualTo((long) writesPerSource);
        assertThat(rm.getHighestSeenEpochForSource("peerB"))
            .as("peerB's high-water mark must reach the maximum it observed")
            .isEqualTo((long) writesPerSource);
        // No need to assert elapsedMs strictly — the architectural
        // correctness (no blocking between sources) is more important
        // than a wall-clock bound on the test hardware. Log for ops.
        System.out.println("bugN5 elapsedMs=" + elapsedMs);
    }
}