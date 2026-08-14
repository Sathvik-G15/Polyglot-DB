package com.polyglotdb.engine;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link EngineSidecarCommitter}, focusing on the throttle
 * machinery around {@link EnginePersistenceContract#persistAppliedSeq()}.
 *
 * <p>This class is the spiritual successor to the pre-async-commit
 * {@code WriteCoordinatorThrottleLogTest} (audit fix F1 —
 * counter-reset-before-log bug). The per-write durability barrier moved
 * from the synchronous {@code WriteCoordinator.commitAndEvictUpTo} path
 * to the background {@link EngineSidecarCommitter} thread, so the
 * throttle-release coverage migrates with it.
 *
 * <p>The test wraps a real {@link RocksDBEngine} in a
 * {@link CapturingEngine} and intercepts {@code persistAppliedSeq} to
 * fail the first {@code N} calls, then pass. After the fix the
 * committer correctly logs "after N consecutive failures" (not
 * "after 0 failures") because the counter is read before it is reset
 * to zero.
 */
class EngineSidecarCommitterThrottleTest {

    @TempDir
    Path tempDir;

    private Logger committerLogger;
    private ListAppender<ILoggingEvent> listAppender;

    private CapturingEngine engine;
    private EngineSidecarCommitter committer;

    @BeforeEach
    void setUp() {
        committerLogger = (Logger) LoggerFactory.getLogger(EngineSidecarCommitter.class);
        // logback-test.xml sets com.polyglotdb to WARN, which would filter
        // the committer's INFO throttle-release log before it reaches the
        // ListAppender. Bump the committer logger to INFO for this test so
        // the capture works.
        committerLogger.setLevel(Level.INFO);
        listAppender = new ListAppender<>();
        listAppender.start();
        committerLogger.addAppender(listAppender);

        RocksDBEngine real = new RocksDBEngine(tempDir.resolve("rocksdb"));
        // 5 consecutive persist failures, then success.
        engine = new CapturingEngine(real, 5);
    }

    @AfterEach
    void tearDown() {
        if (committer != null) {
            try { committer.close(); } catch (Exception ignored) {}
        }
        if (engine != null && engine.isHealthy()) {
            try { engine.delegate.close(); } catch (Exception ignored) {}
        }
        if (committerLogger != null && listAppender != null) {
            committerLogger.detachAppender(listAppender);
        }
    }

    /**
     * The first persist-spawn cycle hits the simulated failures and
     * accumulates consecutivePersistFailures; the next successful cycle
     * emits the throttle-release log with the F1-correct pre-reset count.
     *
     * <p>Drives the {@link EngineSidecarCommitter#persistOnce()} cycle
     * synchronously (without starting the background thread) so the test
     * is deterministic regardless of scheduler timing / test-machine load.
     */
    @Test
    void sixthPersistSucceedsAfterFiveFailuresThenReleasesThrottle() throws Exception {
        committer = new EngineSidecarCommitter(engine, 10L);
        // NOTE: deliberately NOT calling committer.start() — we drive
        // persistOnce synchronously for determinism.

        // Phase 1: 5 persist attempts all fail.
        for (int i = 1; i <= 5; i++) {
            committer.persistOnce();
            assertThat(committer.consecutivePersistFailures())
                .as("after " + i + " failed persist(s), counter == " + i)
                .isEqualTo((long) i);
        }

        // Phase 2: the 6th attempt succeeds (failFor=5) → counter resets
        // to 0 and the throttle-release log fires with the F1-correct
        // pre-reset count (=5).
        committer.persistOnce();
        assertThat(committer.consecutivePersistFailures())
            .as("counter resets to 0 after the 6th successful persist")
            .isEqualTo(0L);

        long releaseCount = listAppender.list.stream()
            .filter(e -> e.getLevel() == Level.INFO)
            .filter(e -> e.getFormattedMessage().contains("throttle released"))
            .filter(e -> e.getFormattedMessage().contains("5 consecutive"))
            .count();
        assertThat(releaseCount)
            .as("F1 audit fix: throttle-release log carries pre-reset failure count")
            .isGreaterThanOrEqualTo(1L);
    }

    /**
     * Consecutive failures accumulate monotonically when persist keeps
     * failing — there is no surprise reset back to 0 mid-stream.
     */
    @Test
    void consecutiveFailuresAccumulateBeforeRelease() {
        // Persist always fails so the counter only ever climbs.
        engine.setFailFor(Integer.MAX_VALUE);

        committer = new EngineSidecarCommitter(engine, 10L);
        // NOTE: deliberately NOT calling committer.start() — synchronous.

        for (int i = 1; i <= 5; i++) {
            committer.persistOnce();
        }
        assertThat(committer.consecutivePersistFailures())
            .as("after 5 persist failures, no success yet — failures accumulate")
            .isEqualTo(5L);
    }

    /**
     * Engine-side {@link EnginePersistenceContract} shim that fails the
     * first {@code failFor} {@code persistAppliedSeq()} calls and then
     * delegates the rest to the real RocksDB engine.
     */
    private static final class CapturingEngine implements EnginePersistenceContract {
        private final RocksDBEngine delegate;
        private final AtomicInteger persistCalls = new AtomicInteger(0);
        private volatile int failFor;

        CapturingEngine(RocksDBEngine delegate, int failFor) {
            this.delegate = delegate;
            this.failFor = failFor;
            // Needle the in-memory appliedSeq so persistAppliedSeq actually
            // does work (otherwise the real RocksDBEngine would early-out
            // for appliedSeq == 0).
            this.delegate.setAppliedSeq(1L);
        }

        /** Update the persisted-failure threshold mid-test. */
        public void setFailFor(int failFor) { this.failFor = failFor; }

        @Override public long appliedSeq() { return delegate.appliedSeq(); }
        @Override public void setAppliedSeq(long seq) { delegate.setAppliedSeq(seq); }
        @Override public void advanceAppliedSeq(long seq) {
            if (seq > delegate.appliedSeq()) {
                delegate.setAppliedSeq(seq);
            }
        }
        @Override public void applyBatchAndBumpSeq(List<WALEntry> batch) throws StorageException {
            delegate.applyBatchAndBumpSeq(batch);
        }
        @Override public void commitAndBumpSeq(long seq) throws StorageException {
            delegate.commitAndBumpSeq(seq);
        }
        @Override public void persistAppliedSeq() throws StorageException {
            int n = persistCalls.incrementAndGet();
            if (n <= failFor) {
                throw new StorageException("simulated sidecar persist failure #" + n);
            }
            delegate.persistAppliedSeq();
        }
        // StorageEngine convenience surface used by this test
        public void put(String k, byte[] v) throws StorageException { delegate.put(k, v); }
        public byte[] get(String k) throws StorageException { return delegate.get(k); }
        public void delete(String k) throws StorageException { delegate.delete(k); }
        public boolean isHealthy() { return delegate.isHealthy(); }
        public void close() throws StorageException { delegate.close(); }
        public void flush() throws StorageException { delegate.flush(); }
        public com.polyglotdb.core.EngineType getType() { return delegate.getType(); }
        public com.polyglotdb.core.EngineMetrics getMetrics() { return delegate.getMetrics(); }
    }
}
