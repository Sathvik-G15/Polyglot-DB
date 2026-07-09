package com.polyglotdb;

import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.PeerInfo;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.hybrid.HybridConfig;
import com.polyglotdb.replication.ReplicationConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests for the hybrid (Raft-leader + fenced mesh) Builder wiring.
 *
 * <p>Each test makes a fresh KVStore built via {@link KVStore.Builder#hybridReplication(HybridConfig)}
 * and asserts the contract end-to-end:
 * <ul>
 *   <li>Construction succeeds in synthetic single-node mode (no Ratis ports).</li>
 *   <li>{@link KVStore#put} succeeds (lease held by construction in synthetic mode).</li>
 *   <li>{@link KVStore#close} releases all resources cleanly.</li>
 * </ul>
 *
 * <p>We deliberately avoid multi-node hybrid tests here: spinning up a real
 * Ratis group on real ports is the right place for the integration vault,
 * not the unit suite. Single-node (synthetic) exercises the same wiring.
 */
class KVStoreHybridBuilderTest {

    @TempDir
    Path tempDir;

    private HybridConfig buildHybridConfig(Path dataDir) throws Exception {
        Files.createDirectories(dataDir);

        ControlPlaneConfig ctrl = ControlPlaneConfig.builder()
            .nodeId("nodeA")
            .controlPort(19700) // high to reduce chance of port conflicts; synthetic mode does not bind
            .peers(List.of(new PeerInfo("nodeA", "127.0.0.1", 19700)))
            .dataDir(dataDir)
            .groupId("550e8400-e29b-41d4-a716-446655440001")
            .build();

        Properties replProps = new Properties();
        replProps.setProperty("node.id", "nodeA");
        replProps.setProperty("node.http.port", "8080");
        replProps.setProperty("node.data.dir", dataDir.resolve("repl").toString());
        replProps.setProperty("cluster.nodes", "nodeA,nodeB");
        replProps.setProperty("nodeA.url", "http://127.0.0.1:8080");
        replProps.setProperty("nodeB.url", "http://127.0.0.1:8081");

        return new HybridConfig(ctrl, ReplicationConfig.load(replProps));
    }

    @Test
    void hybridBuilder_buildsAndStarts() throws Exception {
        Path dataDir = tempDir.resolve("hybrid-build");
        HybridConfig cfg = buildHybridConfig(dataDir);

        KVStore store = new KVStore.Builder()
            .dataDir(dataDir)
            .hybridReplication(cfg)
            .build();

        assertNotNull(store);

        store.close();
    }

    @Test
    void hybridBuilder_putAndGet() throws Exception {
        Path dataDir = tempDir.resolve("hybrid-putget");
        HybridConfig cfg = buildHybridConfig(dataDir);

        KVStore store = new KVStore.Builder()
            .dataDir(dataDir)
            .hybridReplication(cfg)
            .build();

        // Synthetic single-node: lease is always valid. Put succeeds.
        store.put("k1", "v1".getBytes());
        store.put("k2", "v2".getBytes());

        assertArrayEquals("v1".getBytes(), store.get("k1"));
        assertArrayEquals("v2".getBytes(), store.get("k2"));

        store.close();
    }

    @Test
    void hybridBuilder_closeIsIdempotent() throws Exception {
        Path dataDir = tempDir.resolve("hybrid-close");
        HybridConfig cfg = buildHybridConfig(dataDir);

        KVStore store = new KVStore.Builder()
            .dataDir(dataDir)
            .hybridReplication(cfg)
            .build();

        store.close();
        // A second close must not throw.
        assertDoesNotThrow(() -> store.close());
    }

    @Test
    void hybridBuilder_rejectsLegacyReplication() throws Exception {
        Path dataDir = tempDir.resolve("hybrid-mirror");
        HybridConfig cfg = buildHybridConfig(dataDir);

        Properties replProps = new Properties();
        replProps.setProperty("node.id", "nodeA");
        replProps.setProperty("node.http.port", "8082");
        replProps.setProperty("node.data.dir", dataDir.resolve("legacy").toString());
        replProps.setProperty("cluster.nodes", "nodeA,nodeB");
        replProps.setProperty("nodeA.url", "http://127.0.0.1:8082");
        replProps.setProperty("nodeB.url", "http://127.0.0.1:8083");

        assertThrows(IllegalStateException.class, () -> {
            new KVStore.Builder()
                .dataDir(dataDir)
                .replicationConfig(ReplicationConfig.load(replProps))
                .hybridReplication(cfg)
                .build();
        });
    }

    @Test
    void hybridBuilder_holdsLeadershipInSyntheticMode() throws Exception {
        Path dataDir = tempDir.resolve("hybrid-leader");
        HybridConfig cfg = buildHybridConfig(dataDir);

        KVStore store = new KVStore.Builder()
            .dataDir(dataDir)
            .hybridReplication(cfg)
            .build();

        // The synthetic leader has a deterministic, monotonic epoch source.
        // We can't access leaderElectionService via public API yet, so the
        // next-best assertion is that put() always succeeds across many writes.
        for (int i = 0; i < 25; i++) {
            store.put("k" + i, ("v" + i).getBytes());
        }
        for (int i = 0; i < 25; i++) {
            assertArrayEquals(("v" + i).getBytes(), store.get("k" + i));
        }

        store.close();
    }
}