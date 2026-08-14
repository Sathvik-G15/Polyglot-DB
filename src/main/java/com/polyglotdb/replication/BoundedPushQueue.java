package com.polyglotdb.replication;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Phase-2 audit Action 5: a small bounded-queue helper for the
 * replication push loop. Wraps a {@link LinkedBlockingQueue} with a
 * capacity bound and exposes {@link #offer(Object)} semantics that
 * never block the producer — on overflow the offer returns false and
 * a rate-limited WARN is logged.
 *
 * <p>Used by {@link ReplicationManagerImpl#start()} to decouple the
 * per-peer feeder (which runs on the scheduler thread) from the
 * actual push work, so a slow peer cannot stall other peers.
 *
 * <p>Thread safety: all operations are thread-safe; the backing queue
 * is itself thread-safe.
 */
public final class BoundedPushQueue<T> {

    private static final Logger logger =
            LoggerFactory.getLogger(BoundedPushQueue.class);

    private final BlockingQueue<T> queue;
    private final int capacity;
    private final String peerId;
    private final AtomicLong dropped = new AtomicLong(0L);
    private final AtomicLong lastWarnNanos = new AtomicLong(0L);

    public BoundedPushQueue(String peerId, int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be >= 1, got: " + capacity);
        }
        this.peerId = peerId;
        this.capacity = capacity;
        this.queue = new LinkedBlockingQueue<>(capacity);
    }

    /**
     * Non-blocking offer. On overflow, increments the drop counter and
     * emits a rate-limited WARN log (at most once per second per queue).
     *
     * @return true if the item was enqueued, false on overflow.
     */
    public boolean offer(T item) {
        boolean accepted = queue.offer(item);
        if (!accepted) {
            long total = dropped.incrementAndGet();
            long now = System.nanoTime();
            long prev = lastWarnNanos.get();
            long minIntervalNanos = TimeUnit.SECONDS.toNanos(1L);
            if (prev == 0L || (now - prev) >= minIntervalNanos) {
                if (lastWarnNanos.compareAndSet(prev, now)) {
                    logger.warn("PUSH_BACKPRESSURE peer={} queue capacity={} dropped={} (total)",
                            peerId, capacity, total);
                }
            }
        }
        return accepted;
    }

    /**
     * Blocking poll with a timeout. Returns {@code null} on timeout.
     */
    public T poll(long timeoutMs) throws InterruptedException {
        return queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /** Non-blocking poll. */
    public T poll() {
        return queue.poll();
    }

    /** Approximate size (drained under contention; advisory only). */
    public int size() {
        return queue.size();
    }

    public int capacity() {
        return capacity;
    }

    /** Total number of items dropped due to overflow since construction. */
    public long dropped() {
        return dropped.get();
    }

    /**
     * Drain all remaining items and pass them to {@code sink}.
     * Used by the worker pool's main loop to process any pending
     * jobs after a {@code stop()} signal.
     */
    public void drainTo(Consumer<T> sink) {
        T item;
        while ((item = queue.poll()) != null) {
            sink.accept(item);
        }
    }
}
