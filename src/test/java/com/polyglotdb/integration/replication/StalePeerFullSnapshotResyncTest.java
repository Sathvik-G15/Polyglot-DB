package com.polyglotdb.integration.replication;

import com.polyglotdb.KVStore;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.testutil.FaultHook;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALSerializer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Phase-4 / invariant I12 — snapshot-transfer crash window.
 *
 * <p>Exercises the {@link
 * FaultHook.Window#SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP} window
 * threaded through {@code ReplicationManagerImpl.onPushReceived}: after
 * the WAL has durably appended a replicated batch but before the storage
 * engine applies it, a crash must leave the system in a recoverable
 * state — the WAL contains the entries and a fresh {@link KVStore} must
 * replay them on reopen so no pushed write is lost.
 *
 * <p>Two flavours:
 * <ul>
 *   <li><b>CRASH</b> (in-process): throws {@link FaultHook.CrashException};
 *       the WAL has the batch, the live engine does not, then a reopened
 *       KVStore recovers the missing entries via WAL replay.</li>
 *   <li><b>baseline</b> (RECORD_ONLY): the apply path completes normally and
 *       the entries are present in the live engine.</li>
 * </ul>
 */
class StalePeerFullSnapshotResyncTest {

    @TempDir
    Path tempDir;

    private Path nodeDir;
    private WAL wal;
    private com.polyglotdb.engine.RocksDBEngine engine;
    private ExecutorService executor;
    private ReplicationManagerImpl rm;

    @BeforeEach
    void setUp() throws Exception {
        nodeDir = tempDir.resolve("nodeA");
        java.nio.file.Files.createDirectories(nodeDir);

        int portA = findFreePort();
        int portB = findFreePort();

        Properties props = new Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", String.valueOf(portA));
        props.setProperty("node.data.dir", nodeDir.toString());
        props.setProperty("cluster.nodes", "nodeA,nodeB");
        props.setProperty("nodeA.url", "http://127.0.0.1:" + portA);
        props.setProperty("nodeB.url", "http://127.0.0.1:" + portB);

        ReplicationConfig config = ReplicationConfig.load(props);
        wal = new WAL(nodeDir.resolve("wal.log"), "nodeA");
        engine = new com.polyglotdb.engine.RocksDBEngine(nodeDir.resolve("rocksdb"));
        executor = Executors.newSingleThreadExecutor();
        // Shared-watermark ctor so the WAL + engine appliedSeq sidecar are
        // visible on the same watermark the recovery path queries.
        com.polyglotdb.replication.log.WALWatermark wm = new com.polyglotdb.replication.log.WALWatermark();
        rm = new ReplicationManagerImpl(config, wal, engine, "nodeA", executor, wm);
        rm.start();
        FaultHook.reset();
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @AfterEach
    void tearDown() {
        FaultHook.reset();
        try { rm.stop(); } catch (Exception ignored) {}
        try { engine.close(); } catch (Exception ignored) {}
        try { wal.close(); } catch (Exception ignored) {}
        executor.shutdownNow();
    }

    @Test
    void crashMidApply_reopenReplaysPushedBatch() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        FaultHook.install(
            FaultHook.Window.SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP,
            FaultHook.Action.CRASH);

        List<WALEntry> batch = List.of(
            new WALEntry(1L, OperationType.PUT, "pushedA", "valA".getBytes(),
                System.nanoTime(), "nodeB", 0L),
            new WALEntry(2L, OperationType.PUT, "pushedB", "valB".getBytes(),
                System.nanoTime(), "nodeB", 0L));
        byte[] payload = WALSerializer.serializePayloadOnly(batch);

        // The window wake must throw a CrashException (propagated from the
        // push thread): the WAL has the entries, the engine does not.
        assertThrows(FaultHook.CrashException.class,
            () -> rm.onPushReceived("nodeB", payload));

        // WAL must hold the pushed entries; the live engine must NOT have them
        // yet (the in-mem apply was pre-empted by the crash).
        var walEntries = wal.readFrom(0);
        assertTrue(walEntries.size() >= 2, "WAL must hold the pushed batch after crash");
        assertNull(engine.get("pushedA"),
            "enjine must NOT have applied pushedA before the crash window");

        // Close the live components so the reopen path replays the WAL.
        rm.stop();
        engine.close();
        wal.close();

        try (KVStore reopened = new KVStore.Builder().dataDir(nodeDir).build()) {
            byte[] a = reopened.get("pushedA");
            byte[] b = reopened.get("pushedB");
            assertNotNull(a, "pushedA lost: WAL replay did not recover the pushed batch");
            assertNotNull(b, "pushedB lost: WAL replay did not recover the pushed batch");
            assertEquals("valA", new String(a));
            assertEquals("valB", new String(b));
        }
    }

    @Test
    void baseline_noCrash_appliesPushedBatchToEngine() throws Exception {
        List<WALEntry> batch = List.of(
            new WALEntry(1L, OperationType.PUT, "cleanA", "ca".getBytes(),
                System.nanoTime(), "nodeB", 0L));
        byte[] payload = WALSerializer.serializePayloadOnly(batch);

        rm.onPushReceived("nodeB", payload);

        assertArrayEquals("ca".getBytes(), engine.get("cleanA"));
        // Reopen still works.
        rm.stop();
        engine.close();
        wal.close();
        try (KVStore reopened = new KVStore.Builder().dataDir(nodeDir).build()) {
            assertArrayEquals("ca".getBytes(), reopened.get("cleanA"));
        }
    }
}