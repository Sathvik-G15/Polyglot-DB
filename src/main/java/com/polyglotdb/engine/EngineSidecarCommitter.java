package com.polyglotdb.engine;

import com.polyglotdb.core.StorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Background committer that periodically persists the in-memory
 * {@link EnginePersistenceContract#appliedSeq()} of a primary engine
 * to its sidecar file on a fixed cadence.
 *
 * <p><b>Rationale.</b> In the async-engine-commit model the per-write
 * {@link com.polyglotdb.coordinator.WriteCoordinator#commitAndEvictUpToPublic}
 * path only advances the engine's in-memory sequence floor
 * ({@link EnginePersistenceContract#advanceAppliedSeq(long)}) — it no
 * longer blocks each put on an {@code raf.getFD().sync()} + atomic
 * rename of {@code applied_seq.meta}. That sidecar persists is now
 * off-loaded to this daemon so the per-write fsync is amortised across
 * the configured commit interval (default 100ms).
 *
 * <p><b>Durability semantics.</b> Crash recovery is safe regardless of
 * the sidecar's freshness: {@code KVStore.recover()} replays the WAL
 * from {@code wal.readCheckpoint() + 1} (the durable WAL frontier), not
 * from the engine's applied-seq sidecar. The sidecar is <em>secondary</em>
 * — it is a floor used by the WAL garbage collector to bound what is
 * known-durable-from-engine. Losing a few milliseconds of sidecar
 * progress on a crash simply means a longer WAL replay next restart,
 * never any data loss.
 *
 * <p><b>Throttle-release log (audit fix F1).</b> If
 * {@link EnginePersistenceContract#persistAppliedSeq()} fails, the
 * committer counts consecutive failures and emits a warning per second.
 * When the next call succeeds the committer emits the
 * {@code "after N consecutive failures — throttle released"} log line,
 * reading the counter <em>before</em> it is reset so the pre-reset count
 * is the value the message carries (the F1 audit fix: the counter was
 * originally reset before being logged, printing "after 0 failures").
 *
 * <p><b>Thread safety.</b> Lifecycle methods ({@link #close()}) are
 * thread-safe; the run loop executes on a single dedicated thread.
 */
public class EngineSidecarCommitter implements Runnable, AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(EngineSidecarCommitter.class);

    /** Default cadence for sidecar persistence in milliseconds. */
    public static final long DEFAULT_COMMIT_INTERVAL_MS = 100L;

    private final EnginePersistenceContract engine;
    private final long intervalMs;
    private final Thread thread;

    private volatile boolean running = true;

    /** Consecutive persist failures since the last successful persist. */
    private final AtomicLong consecutivePersistFailures = new AtomicLong(0);
    private volatile long lastFailureWarningAt = 0L;

    /**
     * Sequence number of the most recent successful sidecar persist.
     * Zero until the first persist succeeds.
     */
    private volatile long lastPersistedSeq = 0L;

    public EngineSidecarCommitter(EnginePersistenceContract engine) {
        this(engine, DEFAULT_COMMIT_INTERVAL_MS, "engine-sidecar-committer");
    }

    public EngineSidecarCommitter(EnginePersistenceContract engine, long intervalMs) {
        this(engine, intervalMs, "engine-sidecar-committer");
    }

    public EngineSidecarCommitter(EnginePersistenceContract engine,
                                  long intervalMs,
                                  String threadName) {
        if (engine == null) {
            throw new IllegalArgumentException("engine must not be null");
        }
        if (intervalMs <= 0L) {
            throw new IllegalArgumentException("intervalMs must be > 0");
        }
        this.engine = engine;
        this.intervalMs = intervalMs;
        this.thread = new Thread(this, threadName);
        this.thread.setDaemon(true);
    }

    /** Start the background committer thread. Idempotent. */
    public void start() {
        this.thread.start();
        logger.info("EngineSidecarCommitter started (intervalMs={}, engine={})",
                intervalMs, engine.getClass().getSimpleName());
    }

    /** Current value of {@link #lastPersistedSeq} for tests/observability. */
    public long lastPersistedSeq() {
        return lastPersistedSeq;
    }

    public long consecutivePersistFailures() {
        return consecutivePersistFailures.get();
    }

    @Override
    public void run() {
        while (running) {
            try {
                if (!Thread.interrupted()) {
                    Thread.sleep(intervalMs);
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                if (!running) {
                    break;
                }
                // interrupted for another reason — fall through and persist now
            }
            if (!running) {
                break;
            }
            persistOnce();
        }
        // Final flush on shutdown so the sidecar reflects the last-known
        // in-memory applied seq. Important for recovery time (WAL replay
        // fairness) though not for correctness — see class javadoc.
        persistOnce();
    }

    /**
     * Run one persist cycle synchronously. Exposed at package-private
     * visibility so tests can drive the throttle state machine
     * deterministically without relying on background-thread timing.
     *
     * <p>Production callers ({@link #run()}) invoke this on a daemon
     * thread every {@link #intervalMs}.
     */
    void persistOnce() {
        try {
            long before = engine.appliedSeq();
            if (before == 0L) {
                // Nothing applied yet; nothing to persist.
                consecutivePersistFailures.set(0);
                return;
            }
            engine.persistAppliedSeq();
            long after = engine.appliedSeq();
            boolean wasThrottled = consecutivePersistFailures.get() != 0L;
            long prior = consecutivePersistFailures.getAndSet(0);
            lastPersistedSeq = after;
            if (wasThrottled) {
                logger.info("Sidecar persist succeeded after {} consecutive failures — throttle released",
                        prior);
            }
            logger.debug("Sidecar persisted appliedSeq={} (prev target={})", after, before);
        } catch (StorageException e) {
            long n = consecutivePersistFailures.incrementAndGet();
            long now = System.nanoTime();
            if (now - lastFailureWarningAt > TimeUnit.SECONDS.toNanos(1)) {
                logger.warn("Engine persistAppliedSeq() failed (consecutive={}): {} — sidecar persist paused",
                        n, e.getMessage());
                lastFailureWarningAt = now;
            }
        } catch (RuntimeException e) {
            long n = consecutivePersistFailures.incrementAndGet();
            logger.warn("Engine persistAppliedSeq() threw (consecutive={}): {} — sidecar persist paused",
                    n, e.toString());
        }
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            thread.join(5000);
            if (thread.isAlive()) {
                logger.warn("EngineSidecarCommitter thread did not terminate within 5s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Interrupted while waiting for EngineSidecarCommitter thread");
        }
        // Best-effort final sidecar persist on shutdown so the next
        // startup sees a fresh applied-seq floor.
        try {
            engine.persistAppliedSeq();
        } catch (Exception e) {
            logger.warn("Final persistAppliedSeq() on close failed: {}", e.toString());
        }
    }
}
