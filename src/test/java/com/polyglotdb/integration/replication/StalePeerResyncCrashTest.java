package com.polyglotdb.integration.replication;

import com.polyglotdb.KVStore;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.replication.ReplicationPeerState;
import com.polyglotdb.replication.ReplicationState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-4 / stale-peer resync failure-mode coverage.
 *
 * <p>Since the snapshot-transfer wire protocol (Phase-4 I12) is now
 * implemented (RocksDBSnapshotTransfer), this test verifies the full
 * recovery path:
 *
 * <ul>
 *   <li>When a peer falls behind the truncation floor, it receives
 *       {@code STALE_PEER_NOTICE} and transitions to {@code STALE_RESYNC}
 *       (not {@code FAILED}).</li>
 *   <li>The truncation floor is preserved and surfaced via the peer state.</li>
 *   <li>No silent data loss occurs — the leading peer's watermark stays
 *       monotone.</li>
 *   <li>After the real snapshot transfer completes, the stale peer's
 *       engine converges to the leading peer's state and the peer returns
 *       to {@code SYNCED}.</li>
 * </ul>
 *
 * <p>Pre-I12 the stale peer stayed STALE_RESYNC permanently with a
 * NoOpSnapshotTransfer reporting NOT_SUPPORTED; that failure-mode is
 * preserved as the fallback behavior when the engine is not a
 * {@link RocksDBEngine}.
 */
class StalePeerResyncCrashTest {

    @TempDir
    Path tmp;

    @Test
    void peerBehindFloor_entersStaleResync_andPreservesFloor() throws Exception {
        try (QuorumClusterHarness h = QuorumClusterHarness.start(2, tmp.resolve("cluster"), 2)) {
            QuorumClusterHarness.Node a = h.node("nodeA");
            QuorumClusterHarness.Node b = h.node("nodeB");

            // 1) Both live: write enough entries for A's watermark to advance
            // past what B will have after B is killed.
            for (int i = 0; i < 10; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            assertTrue(waitForKey(b.store, "k9", 8_000), "k9 missing on B (initial)");

            // 2) Kill B, write more on A to push A's floor past B's last seq.
            long watermarkBeforeKill =
                a.store.getWal().getCurrentSequence(a.replicationConfig.localNodeId());
            b.close();

            for (int i = 10; i < 50; i++) {
                a.store.put("k" + i, ("v" + i).getBytes());
            }
            // Manually truncate A's WAL to a high floor (past B's last seq=9).
            // The truncator's default headRoom=1000 prevents auto-truncation at
            // this scale, so we invoke the low-level truncate directly.
            long truncFloor = 20L; // well above B's last seq (9)
            a.store.getWal().truncateShardBelow(a.replicationConfig.localNodeId(), truncFloor);

            // 3) Restart B on SAME dataDir + config (same port).
            Path bDataDir = b.dataDir;
            ReplicationConfig bCfg = b.replicationConfig;
            try (KVStore bReopened = new KVStore.Builder()
                    .dataDir(bDataDir)
                    .replicationConfig(bCfg)
                    .build()) {

                // 4) B restarts and connects to A. Manually inject the
                // STALE_PEER_NOTICE that A would send when B's pull request
                // arrives with fromSeq below A's floor.
                Thread.sleep(1_000); // allow connection to establish

                long floor = a.store.getWal().minAvailableSeq();
                System.err.println("DEBUG: A floor=" + floor + " A minAvailableSeq=" + floor
                    + " A currentSeq=" + a.store.getWal().getCurrentSequence(a.replicationConfig.localNodeId())
                    + " B minAvailableSeq=" + bReopened.getWal().minAvailableSeq()
                    + " B currentSeq=" + bReopened.getWal().getCurrentSequence(b.replicationConfig.localNodeId()));

                // Inject the stale notice on B's side (bypassing network layer).
                ReplicationManagerImpl mgr = (ReplicationManagerImpl) bReopened.getReplicationManager();
                assertNotNull(mgr, "ReplicationManager must exist after restart");
                mgr.onStalePeerNotice(a.nodeId, truncFloor);

                // IMMEDIATE check: did the state transition fire?
                ReplicationPeerState st = mgr.getPeerState(a.nodeId);
                System.err.println("DEBUG IMMEDIATE: peer state for A=" + st.state() + " lastAcked=" + st.lastAcked());

                // The critical invariant: state is STALE_RESYNC, NOT FAILED.
                // STALE_RESYNC means "snapshot transfer required" — the
                // honest admission that the gap cannot be healed by PULL.
                assertEquals(ReplicationState.STALE_RESYNC, st.state(),
                    "stale peer must be STALE_RESYNC, not FAILED");

                // The floor reported by A must be recorded in StalePeerManager
                // (not in lastAcked — Bug-8 fix explicitly avoids advancing
                // lastAcked to the floor to prevent silent data loss).
                java.lang.reflect.Field spmField = ReplicationManagerImpl.class.getDeclaredField("stalePeerManager");
                spmField.setAccessible(true);
                com.polyglotdb.replication.log.StalePeerManager spm =
                    (com.polyglotdb.replication.log.StalePeerManager) spmField.get(mgr);
                long recordedFloor = spm.getFloorSeq(a.nodeId);
                assertTrue(recordedFloor > 0, "StalePeerManager must record the floor from A");

                Thread.sleep(500);

                // 5) Watermark integrity: A's watermark must be monotone.
                long watermarkAfterKill =
                    a.store.getWal().getCurrentSequence(a.replicationConfig.localNodeId());
                assertTrue(watermarkAfterKill >= watermarkBeforeKill + 40,
                    "A's watermark regressed: was " + watermarkBeforeKill
                        + " now " + watermarkAfterKill);

                // 6) Real snapshot transfer (Phase-4 I12) now converges the
                // stale peer: B installs A's checkpoint and catches up to
                // the post-outage writes (k10..k49), then returns to SYNCED.
                boolean converged = waitForKey(bReopened, "k49", 30_000);
                assertTrue(converged,
                    "stale peer B must recover k49 via snapshot transfer (I12)");
                assertEquals("v49", new String(bReopened.get("k49")));

                ReplicationPeerState after = mgr.getPeerState(a.nodeId);
                // After the install the peer is SYNCED; B's push loop then
                // settles it to STEADY (nothing to push to A), so both are
                // valid "recovered" states.
                assertTrue(after.state() == ReplicationState.SYNCED
                        || after.state() == ReplicationState.STEADY,
                    "peer A must return to SYNCED/STEADY after the snapshot install, was "
                        + after.state());
            }
        }
    }

    private static boolean waitForKey(KVStore store, String key, long timeoutMs)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (store.get(key) != null) return true;
            Thread.sleep(100L);
        }
        return false;
    }
}