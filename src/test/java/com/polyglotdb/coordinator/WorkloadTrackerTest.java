package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineType;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link WorkloadTracker}.
 */
class WorkloadTrackerTest {

    @Test
    void recordReadUpdatesPerEngineStats() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 200_000, false);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 150_000, true);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        WorkloadTracker.EngineStats hashStats = profile.perEngine().get(EngineType.HASH_TABLE);
        assertEquals(2, hashStats.reads());
        assertEquals(0.5, hashStats.hitRatio(), 0.01);

        WorkloadTracker.EngineStats btreeStats = profile.perEngine().get(EngineType.B_TREE);
        assertEquals(1, btreeStats.reads());
        assertEquals(1.0, btreeStats.hitRatio(), 0.01);
    }

    @Test
    void recordWriteUpdatesPerEngineStats() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordWrite(EngineType.LSM_TREE, 50_000);
        tracker.recordWrite(EngineType.LSM_TREE, 60_000);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        WorkloadTracker.EngineStats stats = profile.perEngine().get(EngineType.LSM_TREE);
        assertEquals(2, stats.writes());
    }

    @Test
    void recordDeleteUpdatesPerEngineStats() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordDelete(EngineType.LSM_TREE, 30_000);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        WorkloadTracker.EngineStats stats = profile.perEngine().get(EngineType.LSM_TREE);
        assertEquals(1, stats.deletes());
    }

    @Test
    void recordWALHitTracksSeparately() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordUserRead();
        tracker.recordWALHit(10_000);
        tracker.recordUserRead();
        tracker.recordWALHit(20_000);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 50_000, true);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        assertEquals(2, profile.walHits());
        // walHitRatio = walHits / totalUserReads = 2 / 3 = 0.667
        assertEquals(0.667, profile.walHitRatio(), 0.01);

        WorkloadTracker.EngineStats btreeStats = profile.perEngine().get(EngineType.B_TREE);
        assertEquals(1, btreeStats.reads());
    }

    @Test
    void getProfileReturnsImmutableSnapshot() {
        WorkloadTracker tracker = new WorkloadTracker();
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 100_000, true);

        WorkloadTracker.WorkloadProfile profile1 = tracker.getProfile();

        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 100_000, true);

        WorkloadTracker.WorkloadProfile profile2 = tracker.getProfile();

        assertEquals(1, profile1.perEngine().get(EngineType.B_TREE).reads());
        assertEquals(2, profile2.perEngine().get(EngineType.B_TREE).reads());
    }

    @Test
    void readWriteDeleteRatiosSumToOne() {
        WorkloadTracker tracker = new WorkloadTracker();

        // 3 reads
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 100_000, true);
        // 1 write
        tracker.recordWrite(EngineType.LSM_TREE, 100_000);
        // 1 delete
        tracker.recordDelete(EngineType.LSM_TREE, 100_000);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        // totalOps = 3 + 1 + 1 = 5
        assertEquals(0.6, profile.readRatio(), 0.01);   // 3/5
        assertEquals(0.2, profile.writeRatio(), 0.01);  // 1/5
        assertEquals(0.2, profile.deleteRatio(), 0.01); // 1/5
        assertEquals(1.0, profile.readRatio() + profile.writeRatio() + profile.deleteRatio(), 0.01);
    }

    @Test
    void hitRatioCalculationCorrect() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, false);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        WorkloadTracker.EngineStats stats = profile.perEngine().get(EngineType.HASH_TABLE);
        assertEquals(2.0 / 3.0, stats.hitRatio(), 0.01);
    }

    @Test
    void avgLatencyMsCalculationCorrect() {
        WorkloadTracker tracker = new WorkloadTracker();

        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 1_000_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 3_000_000, true);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        WorkloadTracker.EngineStats stats = profile.perEngine().get(EngineType.B_TREE);
        assertEquals(2.0, stats.avgReadLatencyMs(), 0.01);
    }

    @Test
    void concurrentUpdatesThreadSafe() throws InterruptedException {
        WorkloadTracker tracker = new WorkloadTracker();
        int threadCount = 10;
        int opsPerThread = 1000;
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicBoolean failed = new AtomicBoolean(false);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int t = 0; t < threadCount; t++) {
            executor.submit(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        tracker.recordUserRead();
                        tracker.recordRead(EngineType.HASH_TABLE, 100_000, i % 2 == 0);
                        tracker.recordWrite(EngineType.LSM_TREE, 100_000);
                    }
                } catch (Exception e) {
                    failed.set(true);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        executor.shutdown();

        assertFalse(failed.get());

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();
        WorkloadTracker.EngineStats hashStats = profile.perEngine().get(EngineType.HASH_TABLE);
        WorkloadTracker.EngineStats lsmStats = profile.perEngine().get(EngineType.LSM_TREE);

        assertEquals(threadCount * opsPerThread, hashStats.reads());
        assertEquals(threadCount * opsPerThread, lsmStats.writes());
    }

    @Test
    void profileReflectsAccurateCountsAfterMixedOperations() {
        WorkloadTracker tracker = new WorkloadTracker();

        // WAL hit
        tracker.recordUserRead();
        tracker.recordWALHit(10_000);
        // 2 reads from hash engine
        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, true);
        tracker.recordUserRead();
        tracker.recordRead(EngineType.HASH_TABLE, 100_000, false);
        // 1 read from btree engine
        tracker.recordUserRead();
        tracker.recordRead(EngineType.B_TREE, 150_000, true);
        // 1 write, 1 delete
        tracker.recordWrite(EngineType.LSM_TREE, 200_000);
        tracker.recordDelete(EngineType.LSM_TREE, 100_000);

        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();

        assertEquals(1, profile.walHits());
        assertEquals(0.25, profile.walHitRatio(), 0.01); // 1 WAL / 4 user reads

        WorkloadTracker.EngineStats hashStats = profile.perEngine().get(EngineType.HASH_TABLE);
        assertEquals(2, hashStats.reads());

        WorkloadTracker.EngineStats btreeStats = profile.perEngine().get(EngineType.B_TREE);
        assertEquals(1, btreeStats.reads());

        WorkloadTracker.EngineStats lsmStats = profile.perEngine().get(EngineType.LSM_TREE);
        assertEquals(1, lsmStats.writes());
        assertEquals(1, lsmStats.deletes());

        // totalOps = 4 reads + 1 write + 1 delete = 6
        assertEquals(6, profile.totalOps());
        assertEquals(4.0 / 6.0, profile.readRatio(), 0.01);
        assertEquals(1.0 / 6.0, profile.writeRatio(), 0.01);
        assertEquals(1.0 / 6.0, profile.deleteRatio(), 0.01);
    }
}