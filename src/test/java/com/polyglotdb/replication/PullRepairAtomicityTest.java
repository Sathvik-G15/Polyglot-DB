package com.polyglotdb.replication;

import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.testutil.FailingStorageEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the engine-apply-failure atomicity of Fix 2.
 *
 * <p>When {@link com.polyglotdb.core.StorageEngine#applyBatch(java.util.List)}
 * throws, the peer state must transition to PULL_REPAIR rather than silently
 * leaving the WAL and engine divergent.
 */
class PullRepairAtomicityTest {

    @TempDir
    Path tempDir;

    private RocksDBEngine realRocks;
    private WAL wal;
    private FailingStorageEngine wrapper;

    @BeforeEach
    void setUp() throws Exception {
        realRocks = new RocksDBEngine(tempDir.resolve("rocks"));
        wal = new WAL(tempDir.resolve("wal.log"));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (wrapper != null) wrapper.close();
        if (realRocks != null) realRocks.close();
        if (wal != null) wal.close();
    }

    @Test
    void pullResponseFailureTransitionsPeerToPullRepair() throws Exception {
        // Pretend to be a peer that fails on applyBatch for 2 calls, then succeeds.
        wrapper = new FailingStorageEngine(realRocks, 2);
        ReplicationManagerImpl rm = new ReplicationManagerImpl(
            ReplicationConfig.builder().build(),
            wal,
            wrapper,
            "node-local",
            Executors.newSingleThreadExecutor()
        );
        rm.start();

        // Manually seed a peer state
        rm.allPeerStates();
        // Seed entries into the local WAL (so a pull response can be built).
        for (int i = 0; i < 3; i++) {
            wal.append(OperationType.PUT, "k" + i, ("v" + i).getBytes());
        }

        // Wrap and invoke onPullResponse — first call should throw inside rm
        // and transition peer-to-sourceNodeId "peerA" to PULL_REPAIR.
        // Need to register the peer first.
        // (Easier: directly synthesize the WAL batch and call onPullResponse
        //  touching the registered peer name "peerA".)
        // We do this by having the rm build the peer state via push path:
        rm.onPeerConnected("peerA");
        // Build a pull-response payload referencing local entries we just wrote
        // We hand-craft: fetch entries, serialize, then call onPullResponse.
        var entries = wal.readRange("local", 1, 3);
        byte[] payload = com.polyglotdb.wal.WALSerializer.serializePayloadOnly(entries);

        boolean threw = false;
        try {
            rm.onPullResponse("peerA", payload);
        } catch (Exception expected) {
            threw = true;
        }
        assertTrue(threw, "first pull response should throw because applyBatch fails");

        ReplicationPeerState state = rm.getPeerState("peerA");
        assertNotNull(state);
        assertEquals(ReplicationState.PULL_REPAIR, state.state(),
            "peer must transition to PULL_REPAIR after engine failure");

        // Cleanup
        rm.stop();
    }

    @Test
    void successfulPullAfterFailureClearsPullRepairState() throws Exception {
        wrapper = new FailingStorageEngine(realRocks, 1);
        ReplicationManagerImpl rm = new ReplicationManagerImpl(
            ReplicationConfig.builder().build(),
            wal,
            wrapper,
            "node-local",
            Executors.newSingleThreadExecutor()
        );
        rm.start();

        // Seed
        for (int i = 0; i < 2; i++) {
            wal.append(OperationType.PUT, "k" + i, ("v" + i).getBytes());
        }
        rm.onPeerConnected("peerB");

        // 1st response fails
        var entries1 = wal.readRange("local", 1, 2);
        byte[] payload1 = com.polyglotdb.wal.WALSerializer.serializePayloadOnly(entries1);
        try { rm.onPullResponse("peerB", payload1); } catch (Exception ignored) {}
        assertEquals(ReplicationState.PULL_REPAIR, rm.getPeerState("peerB").state());

        // 2nd response succeeds
        var entries2 = wal.readRange("local", 1, 2);
        byte[] payload2 = com.polyglotdb.wal.WALSerializer.serializePayloadOnly(entries2);
        rm.onPullResponse("peerB", payload2);
        assertEquals(ReplicationState.SYNCING, rm.getPeerState("peerB").state(),
            "successful pull should clear PULL_REPAIR into SYNCING");

        rm.stop();
    }
}
