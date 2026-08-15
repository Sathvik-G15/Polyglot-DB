package com.polyglotdb.integration.replication;

import com.polyglotdb.KVStore;
import com.polyglotdb.network.PartitionGate;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.replication.ReplicationPeerState;
import com.polyglotdb.replication.ReplicationState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-4 / invariant I12 — end-to-end snapshot transfer over the real
 * Netty mesh.
 *
 * <p>Where {@link StalePeerResyncCrashTest} verifies the 2-node recovery
 * path with a manual {@code STALE_PEER_NOTICE} injection, this test
 * exercises the full {@code SNAPSHOT_REQUEST → checkpoint → SNAPSHOT_CHUNK
 * → SNAPSHOT_DONE → install} pipeline on a <b>multi-node cluster</b>
 * with <b>genuinely partitioned links</b> (via {@link PartitionGate}):
 *
 * <ul>
 *   <li><b>multi-blind one-healthy one-stale</b>: a single stale node that
 *       was fully isolated during an outage recovers via a real snapshot
 *       transfer from the healthy node once the partition heals.</li>
 *   <li><b>multi-blind two-stale</b>: two nodes isolated during an outage
 *       both recover — each installing its own checkpoint from the healthy
 *       node.</li>
 * </ul>
 *
 * <p>The stale notice is triggered through the same seam the production
 * network path uses ({@code markPeerForStaleResync}); everything after
 * that point — checkpoint creation, chunk framing, staging, engine swap,
 * WAL advance, and the {@code STALE_RESYNC → SYNCED} transition — runs over
 * the real in-process Netty mesh.
 */
class SnapshotTransferIntegrationTest {

    @TempDir
    Path tmp;

    /**
     * A simple bidirectional partition map consulted by every node's
     * {@code PeerConnectionManager}. A {@code false} verdict drops the
     * frame silently — equivalent to the link being physically severed.
     */
    private static final class MapGate implements PartitionGate {
        private final Map<String, Boolean> blocked = new ConcurrentHashMap<>();

        void block(String from, String to) {
            blocked.put(pair(from, to), Boolean.TRUE);
        }

        void healAll() {
            blocked.clear();
        }

        private static String pair(String from, String to) {
            return from + "\u0001" + to;
        }

        @Override
        public boolean isLinkAllowed(String fromNode, String toNode) {
            return !Boolean.TRUE.equals(blocked.get(pair(fromNode, toNode)));
        }
    }

    @Test
    void multiBlind_oneHealthyOneStale_healsViaSnapshotTransfer() throws Exception {
        MapGate gate = new MapGate();
        try (QuorumClusterHarness h = QuorumClusterHarness.start(3, tmp.resolve("cluster"), 1)) {
            QuorumClusterHarness.Node a = h.node("nodeA");
            QuorumClusterHarness.Node b = h.node("nodeB");
            QuorumClusterHarness.Node c = h.node("nodeC");
            wireGate(a, gate);
            wireGate(b, gate);
            wireGate(c, gate);

            // 1) Baseline: B converges with A on the first 10 keys.
            for (int i = 0; i < 10; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            assertTrue(waitForKey(b.store, "k9", 8_000), "k9 missing on B (baseline)");

            // 2) Blind every link incident to B (B fully isolated during outage).
            gate.block("nodeA", "nodeB");
            gate.block("nodeB", "nodeA");
            gate.block("nodeC", "nodeB");
            gate.block("nodeB", "nodeC");

            // 3) Outage writes land on the healthy nodes (A and C) but B
            //    never sees them. Truncate A's WAL floor past B's last seq.
            for (int i = 10; i < 50; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            assertTrue(waitForKey(c.store, "k49", 8_000), "k49 missing on C (healthy peer)");
            assertNull(b.store.get("k49"), "B must not see outage writes while isolated");

            long truncFloor = 20L;
            a.store.getWal().truncateShardBelow(
                a.replicationConfig.localNodeId(), truncFloor);

            // 4) Heal the partition. Now frames flow again; B is STALE
            //    (lastAcked=9 < floor=20) and must request a real snapshot.
            gate.healAll();
            Thread.sleep(500); // let the mesh re-settle

            // Trigger through the exact seam the wire path uses.
            ReplicationManagerImpl bMgr =
                (ReplicationManagerImpl) b.store.getReplicationManager();
            bMgr.onStalePeerNotice(a.nodeId, truncFloor);

            // 5) The real transfer converges B to the full applied state.
            boolean converged = waitForKey(b.store, "k49", 30_000);
            assertTrue(converged, "stale B must recover k49 via snapshot transfer");
            assertEquals("v49", new String(b.store.get("k49")));

            ReplicationPeerState after = bMgr.getPeerState(a.nodeId);
            assertTrue(after.state() == ReplicationState.SYNCED
                    || after.state() == ReplicationState.STEADY,
                "peer A must return to SYNCED/STEADY after the snapshot install on B, was "
                    + after.state());
        }
    }

    @Test
    void multiBlind_twoStale_bothHealViaSnapshotTransfer() throws Exception {
        MapGate gate = new MapGate();
        try (QuorumClusterHarness h = QuorumClusterHarness.start(3, tmp.resolve("cluster"), 1)) {
            QuorumClusterHarness.Node a = h.node("nodeA");
            QuorumClusterHarness.Node b = h.node("nodeB");
            QuorumClusterHarness.Node c = h.node("nodeC");
            wireGate(a, gate);
            wireGate(b, gate);
            wireGate(c, gate);

            // 1) Baseline: B and C converge on the first 10 keys.
            for (int i = 0; i < 10; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            assertTrue(waitForKey(b.store, "k9", 8_000), "k9 missing on B (baseline)");
            assertTrue(waitForKey(c.store, "k9", 8_000), "k9 missing on C (baseline)");

            // 2) Isolate BOTH B and C; only A keeps writing.
            gate.block("nodeA", "nodeB");
            gate.block("nodeB", "nodeA");
            gate.block("nodeA", "nodeC");
            gate.block("nodeC", "nodeA");

            // 3) Outage writes land only on A. Truncate A's floor past the
            //    stale peers' last acked seq.
            for (int i = 10; i < 50; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            assertNull(b.store.get("k49"), "B must not see outage writes while isolated");
            assertNull(c.store.get("k49"), "C must not see outage writes while isolated");

            long truncFloor = 20L;
            a.store.getWal().truncateShardBelow(
                a.replicationConfig.localNodeId(), truncFloor);

            // 4) Heal; both stale peers must independently fetch and install
            //    a checkpoint from A.
            gate.healAll();
            Thread.sleep(500);

            ReplicationManagerImpl bMgr =
                (ReplicationManagerImpl) b.store.getReplicationManager();
            ReplicationManagerImpl cMgr =
                (ReplicationManagerImpl) c.store.getReplicationManager();
            bMgr.onStalePeerNotice(a.nodeId, truncFloor);
            cMgr.onStalePeerNotice(a.nodeId, truncFloor);

            // 5) Both converge to the full applied state via their own
            //    snapshot transfers.
            boolean bConverged = waitForKey(b.store, "k49", 30_000);
            boolean cConverged = waitForKey(c.store, "k49", 30_000);
            assertTrue(bConverged, "stale B must recover k49 via snapshot transfer");
            assertTrue(cConverged, "stale C must recover k49 via snapshot transfer");
            assertEquals("v49", new String(b.store.get("k49")));
            assertEquals("v49", new String(c.store.get("k49")));

            assertTrue(bMgr.getPeerState(a.nodeId).state() == ReplicationState.SYNCED
                    || bMgr.getPeerState(a.nodeId).state() == ReplicationState.STEADY,
                "peer A must be SYNCED/STEADY on B after install, was "
                    + bMgr.getPeerState(a.nodeId).state());
            assertTrue(cMgr.getPeerState(a.nodeId).state() == ReplicationState.SYNCED
                    || cMgr.getPeerState(a.nodeId).state() == ReplicationState.STEADY,
                "peer A must be SYNCED/STEADY on C after install, was "
                    + cMgr.getPeerState(a.nodeId).state());
        }
    }

    private static void wireGate(QuorumClusterHarness.Node node, PartitionGate gate) {
        ReplicationManagerImpl mgr =
            (ReplicationManagerImpl) node.store.getReplicationManager();
        mgr.getConnectionManager().setPartitionGate(gate);
    }

    private static boolean waitForKey(KVStore store, String key, long timeoutMs)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        long lastErr = 0;
        while (System.nanoTime() < deadline) {
            try {
                byte[] v = store.get(key);
                if (v != null) {
                    if (System.currentTimeMillis() - lastErr < 3000) {
                        System.err.println("waitForKey(" + key + ") recovered, value=" + new String(v));
                    }
                    return true;
                }
                if (System.currentTimeMillis() - lastErr > 3000) {
                    System.err.println("waitForKey(" + key + ") null at "
                        + (System.currentTimeMillis() / 1000));
                    lastErr = System.currentTimeMillis();
                }
            } catch (Exception transientInstall) {
                // The install window swaps the engine directory — a read in
                // that gap may hit a closed engine. Retry.
                if (System.currentTimeMillis() - lastErr > 3000) {
                    System.err.println("waitForKey(" + key + ") exception: "
                        + transientInstall.getClass().getSimpleName() + ": " + transientInstall.getMessage());
                    lastErr = System.currentTimeMillis();
                }
            }
            Thread.sleep(100L);
        }
        return false;
    }
}