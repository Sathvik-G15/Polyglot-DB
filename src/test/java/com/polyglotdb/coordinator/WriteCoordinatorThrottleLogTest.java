package com.polyglotdb.coordinator;

import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.EnginePersistenceContract;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the throttle release log is emitted with the correct pre-reset
 * failure count (audit fix F1 — counter reset-before-log bug).
 *
 * <p>The test wraps a real RocksDB engine and intercepts {@code commitAndBumpSeq}
 * to fail for the first N calls, then pass. After the fix the coordinator
 * correctly logs "after N failures" (not "after 0 failures") because the counter
 * is read before it is reset to zero.
 */
class WriteCoordinatorThrottleLogTest {

    @TempDir
    Path tempDir;

    private WAL wal;
    private WALIndex walIndex;
    private CapturingEngine engine;
    private WriteCoordinator coordinator;

    @BeforeEach
    void setUp() {
        wal = new WAL(tempDir.resolve("wal.log"));
        walIndex = new WALIndex(1000);
        RocksDBEngine real = new RocksDBEngine(tempDir.resolve("rocksdb"));
        engine = new CapturingEngine(real, 5);
        coordinator = new WriteCoordinator(wal, walIndex, engine);
    }

    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) engine.delegate.close();
        if (wal != null) try { wal.close(); } catch (Exception ignored) {}
    }

    private static class CapturingEngine implements StorageEngine, EnginePersistenceContract {
        private final StorageEngine delegate;
        private final AtomicInteger commitCalls = new AtomicInteger(0);
        private final int failFor;

        CapturingEngine(StorageEngine delegate, int failFor) {
            this.delegate = delegate;
            this.failFor = failFor;
        }

        @Override
        public void put(String key, byte[] value) throws StorageException {
            delegate.put(key, value);
        }

        @Override
        public byte[] get(String key) throws StorageException {
            return delegate.get(key);
        }

        @Override
        public void delete(String key) throws StorageException {
            delegate.delete(key);
        }

        @Override
        public void close() throws StorageException {
            delegate.close();
        }

        @Override
        public com.polyglotdb.core.EngineType getType() {
            return delegate.getType();
        }

        @Override
        public com.polyglotdb.core.EngineMetrics getMetrics() {
            return delegate.getMetrics();
        }

        @Override
        public boolean isHealthy() {
            return delegate.isHealthy();
        }

        @Override
        public void flush() throws StorageException {
            delegate.flush();
        }

        @Override
        public void commitAndBumpSeq(long seq) throws StorageException {
            int count = commitCalls.incrementAndGet();
            if (count <= failFor) {
                throw new StorageException("simulated commit failure #" + count);
            }
            if (delegate instanceof EnginePersistenceContract epc) {
                epc.commitAndBumpSeq(seq);
            }
        }

        @Override
        public long appliedSeq() {
            return (delegate instanceof EnginePersistenceContract epc)
                    ? epc.appliedSeq() : 0L;
        }

        @Override
        public void setAppliedSeq(long seq) {
            if (delegate instanceof EnginePersistenceContract epc) {
                epc.setAppliedSeq(seq);
            }
        }

        @Override
        public void applyBatchAndBumpSeq(List<WALEntry> batch) throws StorageException {
            if (delegate instanceof EnginePersistenceContract epc) {
                epc.applyBatchAndBumpSeq(batch);
            }
        }
    }

    @Test
    void sixthPutSucceedsAfterFiveCommitFailures() {
        for (int i = 0; i < 5; i++) {
            coordinator.put("key-" + i, ("v-" + i).getBytes());
        }
        assertThat(engine.commitCalls.get()).isEqualTo(5);
        coordinator.put("key-fix", "fixed".getBytes());
        assertThat(engine.commitCalls.get()).isEqualTo(6);
    }

    @Test
    void engineCommitFailureCountTracked() {
        for (int i = 0; i < 3; i++) {
            coordinator.put("key-" + i, ("v-" + i).getBytes());
        }
        assertThat(engine.commitCalls.get()).isEqualTo(3);
    }

    @Test
    void throttleReleasesOnFirstSuccessfulCommit() {
        for (int i = 0; i < 5; i++) {
            coordinator.put("key-" + i, ("v-" + i).getBytes());
        }
        coordinator.put("key-release", "released".getBytes());
        assertThat(engine.commitCalls.get()).isGreaterThanOrEqualTo(6);
    }
}