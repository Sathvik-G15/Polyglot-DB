package com.polyglotdb.hybrid;

import com.polyglotdb.coordinator.WriteCoordinator;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaderSource;
import com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaderSnapshot;
import com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaseStatus;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import io.netty.channel.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class HybridReplicationCoordinatorTest {

    @TempDir
    Path tempDir;

    private WAL wal;
    private WALIndex walIndex;
    private RocksDBEngine engine;
    private WriteCoordinator writeCoordinator;
    private FakeLeaderSource leader;
    private FakeReplicationManager replication;
    private HybridReplicationCoordinator coord;

    @BeforeEach
    void setUp() throws Exception {
        wal = new WAL(tempDir.resolve("wal.log"), "nodeA");
        walIndex = new WALIndex(1000);
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
        replication = new FakeReplicationManager();
        writeCoordinator = new WriteCoordinator(wal, walIndex, engine, replication);
        leader = new FakeLeaderSource(7L, "nodeA", true);
        coord = new HybridReplicationCoordinator(
            (LeaderSource) leader,
            writeCoordinator,
            replication,
            "nodeA");
    }

    @AfterEach
    void tearDown() {
        try { engine.close(); } catch (Exception e) { /* ignore */ }
        try { wal.close(); } catch (Exception e) { /* ignore */ }
    }

    @Test
    void writeSucceedsWhenLeaseHeld() throws Exception {
        long seq = coord.executeWrite(OperationType.PUT, "k1", "v1".getBytes());

        assertEquals(1L, seq);
        assertEquals(1, replication.pushed.size());

        WALEntry pushedEntry = replication.pushed.get(0);
        assertEquals(1L, pushedEntry.sequenceNumber());
        assertEquals(OperationType.PUT, pushedEntry.operation());
        assertEquals("k1", pushedEntry.key());
        assertEquals(7L, pushedEntry.leaderEpoch(),
            "epoch must come from leader.currentEpoch()");
        assertEquals("nodeA", pushedEntry.sourceNodeId());
    }

    @Test
    void writeRejectedWhenLeaseNotHeld() {
        leader.ownsLease = false;
        leader.leaderId.set("other-node");

        NotLeaderException ex = assertThrows(NotLeaderException.class,
            () -> coord.executeWrite(OperationType.PUT, "k1", "v1".getBytes()));

        assertEquals("other-node", ex.leaderId());
        // WriteCoordinator.put() is NOT called → no entry in WAL, none pushed
        assertEquals(0, wal.getCurrentSequence("nodeA"));
        assertTrue(replication.pushed.isEmpty(), "no entry may be pushed on rejected write");
    }

    @Test
    void deleteRejectedWhenLeaseNotHeld() {
        leader.ownsLease = false;

        assertThrows(NotLeaderException.class,
            () -> coord.executeWrite(OperationType.DELETE, "k1", new byte[0]));
        assertEquals(0, wal.getCurrentSequence("nodeA"));
    }

    @Test
    void leaseLossAfterPriorWritesNowRejects() throws Exception {
        assertDoesNotThrow(() -> coord.executeWrite(OperationType.PUT, "k1", "v1".getBytes()));

        leader.ownsLease = false;
        leader.leaderId.set("other-node");

        assertThrows(NotLeaderException.class,
            () -> coord.executeWrite(OperationType.PUT, "k2", "v2".getBytes()));
    }

    @Test
    void epochPropagatesToPushedEntry() throws Exception {
        coord.executeWrite(OperationType.PUT, "k1", "v1".getBytes());
        assertEquals(7L, replication.pushed.get(0).leaderEpoch());

        leader.epoch.set(43L);
        coord.executeWrite(OperationType.PUT, "k2", "v2".getBytes());
        assertEquals(43L, replication.pushed.get(1).leaderEpoch());
    }

    @Test
    void sequentialWritesIncrementSequence() throws Exception {
        long s1 = coord.executeWrite(OperationType.PUT, "a", "1".getBytes());
        long s2 = coord.executeWrite(OperationType.PUT, "b", "2".getBytes());
        long s3 = coord.executeWrite(OperationType.DELETE, "c", new byte[0]);

        assertEquals(1L, s1);
        assertEquals(2L, s2);
        assertEquals(3L, s3);

        assertEquals(3, replication.pushed.size());
        assertEquals(1L, replication.pushed.get(0).sequenceNumber());
        assertEquals(2L, replication.pushed.get(1).sequenceNumber());
        assertEquals(3L, replication.pushed.get(2).sequenceNumber());
    }

    @Test
    void hybridWriteCarriesStampedEpochOnTheDurableWAL() throws Exception {
        coord.executeWrite(OperationType.PUT, "k1", "v1".getBytes());

        // The durability-side proof of stamping: after the PR-4 eviction
        // protocol the WALIndex is empty, so we read from the WAL itself
        // (which is the authoritative durability boundary the writes path
        // fsyncs).
        var entries = wal.readAll();
        assertEquals(1, entries.size(),
                "WAL must contain exactly the entry written");
        assertEquals(7L, entries.get(0).leaderEpoch(),
                "epoch on the durable WAL entry must match leader.currentEpoch()");
    }

    @Test
    void snapshotReflectsCurrentState() {
        String snap = coord.snapshot();
        assertTrue(snap.contains("node=nodeA"));
        assertTrue(snap.contains("epoch=7"));
        assertTrue(snap.contains("ownsLease=true"));
        assertTrue(snap.contains("leader=nodeA"));
    }

    @Test
    void constructorRejectsNulls() {
        assertThrows(NullPointerException.class,
            () -> new HybridReplicationCoordinator(
                (LeaderSource) null, writeCoordinator, replication, "nodeA"));
        assertThrows(NullPointerException.class,
            () -> new HybridReplicationCoordinator(
                (LeaderSource) leader, null, replication, "nodeA"));
        assertThrows(NullPointerException.class,
            () -> new HybridReplicationCoordinator(
                (LeaderSource) leader, writeCoordinator, null, "nodeA"));
        assertThrows(NullPointerException.class,
            () -> new HybridReplicationCoordinator(
                (LeaderSource) leader, writeCoordinator, replication, null));
    }

    // =============================
    // Test fakes
    // =============================

    static class FakeLeaderSource implements LeaderSource {
        private final AtomicLong epoch;
        private final AtomicReference<String> leaderId;
        volatile boolean ownsLease;

        FakeLeaderSource(long epoch, String leaderId, boolean ownsLease) {
            this.epoch = new AtomicLong(epoch);
            this.leaderId = new AtomicReference<>(leaderId);
            this.ownsLease = ownsLease;
        }

        @Override public boolean ownsLease()       { return ownsLease; }
        @Override public long currentEpoch()       { return epoch.get(); }
        @Override public String currentLeaderId()  { return leaderId.get(); }
        @Override
        public LeaderSnapshot snapshot() {
            LeaseStatus status = ownsLease ? LeaseStatus.HELD : LeaseStatus.LOST;
            return new LeaderSnapshot(status, epoch.get(), leaderId.get());
        }
    }

    static class FakeReplicationManager implements ReplicationManager {
        final List<WALEntry> pushed = new ArrayList<>();

        @Override public void markLocalAndPush(WALEntry entry) { pushed.add(entry); }
        @Override public boolean isBackpressureNeeded() { return false; }
        @Override public com.polyglotdb.network.ConnectionState getOrCreateState(Channel channel) { return null; }
        @Override public void onPeerConnected(String peerId) {}
        @Override public void onChannelInactive(Channel channel) {}
        @Override public void onPushReceived(String sourceNodeId, byte[] walBatch) {}
        @Override public void onPullRequest(String sourceNodeId, long fromSeq, int limit) {}
        @Override public void onPullResponse(String sourceNodeId, byte[] walBatch) {}
        @Override public void onAck(String peerId, long highestSeq) {}
        @Override public void onError(com.polyglotdb.network.ErrorCode code, String message) {}
        @Override public void onStalePeerNotice(String sourceNodeId, long floorSeq) {}
        @Override public void onBackpressure(String peerId) {}
        @Override public long getPeerLag(String peerId) { return 0; }
        @Override public com.polyglotdb.replication.ReplicationPeerState getPeerState(String peerId) { return null; }
        @Override public void markPeerFailed(String peerId) {}
        @Override public long getCurrentSequenceForPeer(String sourceNodeId) { return 0L; }
        @Override
        public com.polyglotdb.replication.control.EpochGuard.Decision verifyIncomingEpoch(
                String sourceNodeId, long incomingEpoch,
                com.polyglotdb.replication.control.EpochGuard.BootMode mode) {
            return new com.polyglotdb.replication.control.EpochGuard.Decision(
                com.polyglotdb.replication.control.EpochGuard.Action.ACCEPT_AND_BUMP,
                incomingEpoch, "test-stub: accept all");
        }
    }
}