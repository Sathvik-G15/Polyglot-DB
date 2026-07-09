package com.polyglotdb.integration;

import com.polyglotdb.KVStore;
import com.polyglotdb.coordinator.OperationRouter;
import com.polyglotdb.coordinator.RouteDecision;
import com.polyglotdb.coordinator.WorkloadTracker;
import com.polyglotdb.core.EngineType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for routing functionality.
 */
class RoutingIntegrationTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @BeforeEach
    void setUp() {
        store = new KVStore.Builder()
                .dataDir(tempDir)
                .enableHashCache(true)
                .build();
    }

    @AfterEach
    void tearDown() {
        if (store != null) {
            store.close();
        }
    }

    @Test
    void prefixRoutingPutAndGetHashKeyFallsBackToPrimary() throws Exception {
        store.put("hash:testkey", "value1".getBytes());

        byte[] result = store.get("hash:testkey");

        assertNotNull(result);
        assertEquals("value1", new String(result));
    }

    @Test
    void prefixRoutingPutAndGetBtreeKey() throws Exception {
        store.put("btree:testkey", "value2".getBytes());

        byte[] result = store.get("btree:testkey");

        assertNotNull(result);
        assertEquals("value2", new String(result));
    }

    @Test
    void workloadTrackerRecordsOperations() throws Exception {
        // Use different keys for each operation to avoid WAL index optimization
        store.put("key1", "value1".getBytes());
        store.put("key2", "value2".getBytes());
        store.put("key3", "value3".getBytes());

        WorkloadTracker.WorkloadProfile profile = store.getWorkloadProfile();

        assertNotNull(profile);
        assertTrue(profile.totalOps() >= 3);
    }

    @Test
    void workloadTrackerRecordsWrites() throws Exception {
        store.put("key1", "value1".getBytes());
        store.put("key2", "value2".getBytes());
        store.delete("key1");

        WorkloadTracker.WorkloadProfile profile = store.getWorkloadProfile();

        assertTrue(profile.totalOps() >= 3);
        WorkloadTracker.EngineStats lsmStats = profile.perEngine().get(EngineType.LSM_TREE);
        assertTrue(lsmStats.writes() >= 2);
    }

    @Test
    void getRouteDecisionReturnsEngineForHashPrefix() throws Exception {
        RouteDecision decision = store.getRouteDecision("hash:user:123");

        assertEquals(EngineType.HASH_TABLE, decision.selectedEngine());
        assertTrue(decision.reason().contains("prefix") || decision.reason().contains("hash"));
    }

    @Test
    void getRouteDecisionReturnsDefaultForUnprefixedKey() throws Exception {
        RouteDecision decision = store.getRouteDecision("user:123");

        assertNotNull(decision.selectedEngine());
        assertEquals(RouteDecision.REASON_DEFAULT, decision.reason());
    }

    @Test
    void workloadProfileHasPerEngineStats() throws Exception {
        store.put("key1", "value1".getBytes());

        WorkloadTracker.WorkloadProfile profile = store.getWorkloadProfile();

        assertNotNull(profile.perEngine());
        assertNotNull(profile.perEngine().get(EngineType.LSM_TREE));
        assertNotNull(profile.perEngine().get(EngineType.HASH_TABLE));
    }

    @Test
    void existsCheckWorks() throws Exception {
        store.put("existskey", "value".getBytes());

        boolean exists = store.exists("existskey");

        assertTrue(exists);
    }
}