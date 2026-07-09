package com.polyglotdb;

import com.polyglotdb.replication.ReplicationConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Exhaustive checks of {@link KVStore.Builder} mode-exclusivity invariants.
 *
 * <p>Any combination that would put two write-owners in charge of the
 * same data is rejected with an {@link IllegalStateException}.
 */
class KVStoreBuilderValidationTest {

    @TempDir
    Path tempDir;

    private ReplicationConfig baseReplicationConfig() {
        Properties p = new Properties();
        p.setProperty("node.id", "nodeA");
        p.setProperty("node.http.port", "19101");
        p.setProperty("node.data.dir", tempDir.resolve("a").toString());
        p.setProperty("cluster.nodes", "nodeA,nodeB");
        p.setProperty("nodeA.url", "http://127.0.0.1:19101");
        p.setProperty("nodeB.url", "http://127.0.0.1:19102");
        return ReplicationConfig.load(p);
    }

    private KVStore.Builder baseBuilder() {
        return new KVStore.Builder().dataDir(tempDir.resolve("d"));
    }

    @Test
    void legacyReplicationCannotCombineWithSecondary() {
        KVStore.Builder b = baseBuilder()
            .replicationConfig(baseReplicationConfig())
            .enableSecondary(true);

        assertThrows(IllegalStateException.class, b::build);
    }

    @Test
    void legacyReplicationCannotCombineWithHashCache() {
        KVStore.Builder b = baseBuilder()
            .replicationConfig(baseReplicationConfig())
            .enableHashCache(true);

        assertThrows(IllegalStateException.class, b::build);
    }

    @Test
    void localOnlyEnginesArePermitted() throws Exception {
        KVStore store = baseBuilder()
            .enableSecondary(true)
            .enableHashCache(true)
            .build();
        try {
            store.put("k", "v".getBytes());
            assertNotNull(store.get("k"));
        } finally {
            store.close();
        }
    }

    @Test
    void dataDirIsRequired() {
        assertThrows(IllegalStateException.class, () -> new KVStore.Builder().build());
    }

    @Test
    void outOfRangeMetricsPortIsRejected() {
        assertThrows(IllegalArgumentException.class,
            () -> baseBuilder().metricsPort(70_000).build());
        assertThrows(IllegalArgumentException.class,
            () -> baseBuilder().metricsPort(-1).build());
    }
}