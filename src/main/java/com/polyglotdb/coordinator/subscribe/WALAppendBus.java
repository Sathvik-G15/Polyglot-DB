package com.polyglotdb.coordinator.subscribe;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.polyglotdb.wal.WALEntry;

/**
 * In-process publication bus for WAL appends.
 *
 * <p>Listeners registered via {@link #register(WALAppendListener)} are
 * invoked synchronously from {@link com.polyglotdb.wal.WAL#appendBatch}
 * after the batch is fsynced to disk. {@code WALAppendBus} is the
 * publication mechanism that powers {@code Subscription.Subscribe} (server-
 * streaming RPC, Phase-3) and would also be reused by Phase-4 fault hooks
 * if they needed to attach write-side observers.
 *
 * <h2>Threading model</h2>
 *
 * <p>Listeners are invoked on the same thread that called
 * {@link com.polyglotdb.wal.WAL#appendBatch} (which is, transitively, the
 * thread that wrote the entry to the WAL). All listeners must therefore
 * be non-blocking and tolerant of being called under the WAL's
 * instance-lock.
 *
 * <p>Listener exceptions are caught and logged; they never propagate back
 * into the WAL append path. This protects durability — a misbehaving
 * listener must not cost a fsync.
 *
 * <h2>Origin tagging</h2>
 *
 * <p>Phase-3 listeners ({@code Subscription.Subscribe}) want to know whether
 * each entry originated locally or was applied as a replicated batch from
 * another node. PR-8 introduces an optional two-arg listener that
 * carries an {@link Origin}, and a paired {@link #publish(Origin, List)}
 * so producers can tag their batch. Existing single-arg listeners are
 * preserved (they get {@link Origin#ALL} as a fallback).
 *
 * <h2>Synchronization</h2>
 *
 * <p>The listener list is a {@link CopyOnWriteArrayList}: registrations and
 * removals can race with appends safely, and iteration over the listener
 * set never throws {@code ConcurrentModificationException}.
 *
 * <h2>Ordering</h2>
 *
 * <p>Listeners are invoked in registration order. The bus does not provide
 * its own queueing or backpressure — if a listener wants to send events
 * across a thread or async boundary, it must do so itself (typically by
 * writing to a {@code BlockingQueue} and letting the consumer thread
 * drain it).
 */
public final class WALAppendBus {

    /**
     * Provenance of a WAL append batch.
     *
     * <p>{@link #LOCAL} means the batch was appended on the local node by
     * its own write path. {@link #REPLICATED} means the batch arrived via
     * {@code ReplicationManagerImpl.onPushReceived}/{@code onPullResponse}
     * and so represents another node's writes. {@link #ALL} is a wildcard
     * used only by listeners that opt out of origin tagging.
     */
    public enum Origin { LOCAL, REPLICATED, ALL }

    /**
     * Single-method observer interface. Implementations must be non-blocking
     * and tolerant of exceptions.
     */
    @FunctionalInterface
    public interface WALAppendListener {
        /**
         * Notification that the given entries have just been fsynced to the
         * WAL on this node. The list is never null and never empty; entries
         * arrive in the order they were appended (which is also WAL-monotonic).
         *
         * <p>This method carries no origin tag. Implementations that need
         * origin information should implement {@link OriginAwareListener}
         * directly, or wrap their delegate in an adapter (see {@link
         * WALAppendBus#publish(Origin, List)}).
         *
         * @param entries the entries newly fsynced by the batch write
         */
        void onWALAppended(List<WALEntry> entries);
    }

    /**
     * Two-arg listener with origin. Listeners that want to filter by
     * local-vs-replicated must implement this interface (preferred over
     * the single-arg adapter for new code).
     */
    public interface OriginAwareListener extends WALAppendListener {
        /**
         * Notification of an append with the originating side tagged.
         */
        void onWALAppended(Origin origin, List<WALEntry> entries);

        /**
         * Default impl falls back to the no-origin variant for callers
         * that only depend on the legacy contract.
         */
        @Override
        default void onWALAppended(List<WALEntry> entries) {
            onWALAppended(Origin.ALL, entries);
        }
    }

    private final CopyOnWriteArrayList<WALAppendListener> listeners = new CopyOnWriteArrayList<>();

    /** Register a listener. Idempotent for the same listener instance. */
    public void register(WALAppendListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null");
        }
        listeners.addIfAbsent(listener);
    }

    /** Unregister a previously-registered listener. No-op if not present. */
    public void unregister(WALAppendListener listener) {
        if (listener != null) {
            listeners.remove(listener);
        }
    }

    /**
     * Number of currently-registered listeners. Primarily for tests.
     */
    public int listenerCount() {
        return listeners.size();
    }

    /**
     * Publish an append with origin tagging — preferred entry point.
     */
    public void publish(Origin origin, List<WALEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        if (origin == null) {
            origin = Origin.ALL;
        }
        for (WALAppendListener listener : listeners) {
            try {
                if (listener instanceof OriginAwareListener ol) {
                    ol.onWALAppended(origin, entries);
                } else {
                    listener.onWALAppended(entries);
                }
            } catch (RuntimeException re) {
                org.slf4j.LoggerFactory.getLogger(WALAppendBus.class)
                    .warn("WALAppendBus listener {} threw, swallowing to protect the WAL append path",
                        listener.getClass().getName(), re);
            }
        }
    }

    /**
     * Legacy publish with no origin tag. Calls listeners with
     * {@link Origin#ALL} so existing single-arg listeners see a
     * deterministic value.
     */
    public void publish(List<WALEntry> entries) {
        publish(Origin.ALL, entries);
    }
}
