package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link OperationRouter}.
 */
class OperationRouterTest {

    private WorkloadTracker tracker;
    private FakeStorageEngine lmdbEngine;
    private FakeStorageEngine rocksdbEngine;
    private OperationRouter router;

    @BeforeEach
    void setUp() {
        tracker = new WorkloadTracker();
        lmdbEngine = new FakeStorageEngine(true, EngineType.B_TREE);
        rocksdbEngine = new FakeStorageEngine(true, EngineType.LSM_TREE);
        router = new OperationRouter(tracker, null, lmdbEngine, rocksdbEngine);
    }

    @Test
    void prefixHashRoutesToLmdbWhenHashEngineIsNull() {
        StorageEngine selected = router.selectForRead("hash:user:123");
        assertEquals(lmdbEngine, selected);
    }

    @Test
    void prefixBtreeRoutesToLmdb() {
        StorageEngine selected = router.selectForRead("btree:session:abc");
        assertEquals(lmdbEngine, selected);
    }

    @Test
    void prefixLsmRoutesToRocksdb() {
        StorageEngine selected = router.selectForRead("lsm:data:xyz");
        assertEquals(rocksdbEngine, selected);
    }

    @Test
    void unhealthyLmdbFallsBackToRocksdbForPrefixRouting() {
        lmdbEngine.healthy = false;

        StorageEngine selected = router.selectForRead("btree:user:123");
        assertEquals(rocksdbEngine, selected);
    }

    @Test
    void selectForWriteAlwaysReturnsRocksdb() {
        StorageEngine selected = router.selectForWrite();
        assertEquals(rocksdbEngine, selected);
    }

    @Test
    void selectForDeleteAlwaysReturnsRocksdb() {
        StorageEngine selected = router.selectForDelete("any:key");
        assertEquals(rocksdbEngine, selected);
    }

    @Test
    void explainReadRoutingReturnsCorrectReasonForPrefix() {
        RouteDecision decision = router.explainReadRouting("btree:user:123");

        assertEquals(EngineType.B_TREE, decision.selectedEngine());
        assertTrue(decision.reason().contains("btree"));
    }

    @Test
    void explainReadRoutingReturnsCorrectReasonForDefault() {
        RouteDecision decision = router.explainReadRouting("some:key");

        assertEquals(EngineType.B_TREE, decision.selectedEngine());
        assertEquals(RouteDecision.REASON_DEFAULT, decision.reason());
    }

    @Test
    void whenLmdbNotConfiguredPrefixBtreeFallsBackToRocksdb() {
        router = new OperationRouter(tracker, null, null, rocksdbEngine);

        StorageEngine selected = router.selectForRead("btree:user:123");
        assertEquals(rocksdbEngine, selected);
    }

    @Test
    void noPrefixAndLowReadRatioDefaultsToLmdb() {
        for (int i = 0; i < 50; i++) {
            tracker.recordRead(EngineType.B_TREE, 100_000, true);
        }
        for (int i = 0; i < 50; i++) {
            tracker.recordWrite(EngineType.LSM_TREE, 100_000);
        }

        StorageEngine selected = router.selectForRead("user:123");
        assertEquals(lmdbEngine, selected);
    }

    static class FakeStorageEngine implements StorageEngine {
        boolean healthy;
        EngineType type;

        FakeStorageEngine(boolean healthy, EngineType type) {
            this.healthy = healthy;
            this.type = type;
        }

        @Override
        public void put(String key, byte[] value) throws StorageException {}

        @Override
        public byte[] get(String key) throws StorageException {
            return null;
        }

        @Override
        public void delete(String key) throws StorageException {}

        @Override
        public void close() throws StorageException {}

        @Override
        public EngineType getType() {
            return type;
        }

        @Override
        public EngineMetrics getMetrics() {
            return new EngineMetrics(0, 0, 0, 0.0, 0.0, 0.0, 0, 0);
        }

        @Override
        public boolean isHealthy() {
            return healthy;
        }

        @Override
        public void flush() throws StorageException {}
    }
}