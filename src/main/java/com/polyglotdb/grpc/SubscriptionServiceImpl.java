package com.polyglotdb.grpc;

import com.google.protobuf.ByteString;
import com.polyglotdb.KVStore;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.engine.scan.GlobMatcher;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase-3 server-streaming {@code Subscribe} RPC.
 *
 * <p>Each client opens a long-lived gRPC stream. The handler:
 *
 * <ol>
 *   <li>Drains historical WAL entries from
 *       {@code WAL.readFrom(last_resume_seq + 1)} that match the
 *       requested glob pattern.</li>
 *   <li>Registers a {@link WALAppendBus.WALAppendListener} on the local
 *       node's WAL publication bus for live appends.</li>
 *   <li>Filters live appends by the same glob pattern and pushes them
 *       down the stream.</li>
 * </ol>
 *
 * <p>Resume semantics: the client supplies {@code last_resume_seq} from
 * the last {@link SubscribeEvent} it received. Entries with WAL
 * sequence &le; {@code last_resume_seq} are skipped. This is resilient
 * to disconnects.
 *
 * <p><b>Hybrid-model contract:</b> the stream is eventually consistent.
 * A leader failover or partition can cause live appends from another
 * leader to arrive via the same stream on the new leader only after
 * the subscription reconnects.
 *
 * <p><b>Failure handling:</b> the bus callback is fire-and-forget and
 * enqueues events into a bounded {@link LinkedBlockingQueue} sized 4096.
 * If the gRPC consumer falls behind, the bus listener drops oldest
 * entries — Phase-3 deliberately does not surface backpressure errors
 * over the wire.
 *
 * <p>Like {@link QueryServiceImpl}, this class is intentionally not a
 * {@link io.grpc.BindableService}. {@link KVStoreServiceImpl} delegates
 * to {@link #subscribe} for that RPC only, so we never register two
 * competing {@code ServerServiceDefinition}s for the same service name.
 */
public class SubscriptionServiceImpl {

    private static final Logger logger = LoggerFactory.getLogger(SubscriptionServiceImpl.class);

    /** Above this depth we drop oldest to keep memory bounded. */
    private static final int LIVE_QUEUE_CAPACITY = 4096;

    private final KVStore kvStore;

    public SubscriptionServiceImpl(KVStore kvStore) {
        this.kvStore = kvStore;
    }

    /**
     * Server-streaming {@code Subscribe} RPC. Returns events with seq >
     * {@code last_resume_seq} matching the glob pattern, then continues
     * streaming live appends.
     */
    public void subscribe(SubscribeRequest request,
                          StreamObserver<SubscribeEvent> responseObserver) {
        final String glob = (request.getPattern() == null) ? "" : request.getPattern();
        final long   startSeq = request.getLastResumeSeq();
        final int    chunkSize = request.getChunkSize() <= 0 ? 256 : request.getChunkSize();

        final GlobMatcher matcher = (glob.isEmpty()) ? null : GlobMatcher.compile(glob);
        final LinkedBlockingQueue<WALEntry> live =
            new LinkedBlockingQueue<>(LIVE_QUEUE_CAPACITY);
        final AtomicBoolean closed = new AtomicBoolean(false);
        final AtomicBoolean cancelled = new AtomicBoolean(false);

        final WALAppendBus bus = kvStore.getWalAppendBus();
        final WALAppendBus.OriginAwareListener listener =
            (origin, entries) -> {
                if (closed.get()) return;
                // PR-8 contract: a subscription on node N is expected to
                // surface writes that N has authored — replicated entries
                // arrive on every node that receives them via PUSH/PULL,
                // which would fan out duplicates to every subscriber of
                // every node. Filter so only LOCAL writes flow downstream.
                if (origin != WALAppendBus.Origin.LOCAL) {
                    return;
                }
                for (WALEntry e : entries) {
                    if (closed.get()) return;
                    if (!matches(matcher, e.key())) continue;
                    if (!live.offer(e)) {
                        live.poll();
                        live.offer(e);
                    }
                }
            };
        bus.register(listener);

        final ServerCallStreamObserver<SubscribeEvent> serverObs =
            (responseObserver instanceof ServerCallStreamObserver<SubscribeEvent> s)
                ? s : null;
        if (serverObs != null) {
            serverObs.setOnCancelHandler(() -> {
                cancelled.set(true);
                closed.set(true);
                bus.unregister(listener);
            });
        }

        Thread pump = new Thread(() -> pump(startSeq, chunkSize, matcher,
            kvStore, live, responseObserver, closed, cancelled,
            bus, listener), "subscribe-pump");
        pump.setDaemon(true);
        pump.start();
    }

    private static boolean matches(GlobMatcher matcher, String key) {
        if (matcher == null) return true;
        if (key == null) return false;
        return matcher.matches(key);
    }

    private void pump(long startSeq,
                      int chunkSize,
                      GlobMatcher matcher,
                      KVStore store,
                      LinkedBlockingQueue<WALEntry> live,
                      StreamObserver<SubscribeEvent> responseObserver,
                      AtomicBoolean closed,
                      AtomicBoolean cancelled,
                      WALAppendBus bus,
                      WALAppendBus.WALAppendListener listener) {
        // Architectural fix (Phase-1 bug 3.6 / Phase-3 replay-vs-live
        // duplicate race): track the highest WAL sequence we have
        // already emitted so a write that lands in both the replay
        // window and the live tail (i.e. while we're calling
        // wal.readFrom) is delivered exactly once. Pre-fix, the bus
        // listener would register BEFORE the replay snapshot began, so
        // any entry appended between register and snapshot would
        // appear in BOTH and double-emit. The fix is monotonic
        // dedup: each emitted seq is recorded, and a live entry whose
        // seq is less-than-or-equal-to {@code lastEmittedSeq} is
        // dropped from the live queue before the consumer sees it.
        //
        // Reading the entry from {@code live} happens on the pump
        // thread; we use a local here without any extra publishing.
        long lastEmittedSeq = startSeq;
        try {
            // ---- Phase 1: replay history (entries strictly > startSeq) ------
            WAL wal = store.getWal();
            List<WALEntry> hist = wal.readFrom(startSeq + 1);
            int count = 0;
            for (WALEntry e : hist) {
                if (cancelled.get() || closed.get()) return;
                if (!matches(matcher, e.key())) continue;
                if (e.sequenceNumber() <= lastEmittedSeq) {
                    // Dedup: already covered (defensive — the
                    // wal.readFrom snapshot start key excludes
                    // anything <= startSeq, so this branch only
                    // fires under future reader implementations).
                    continue;
                }
                responseObserver.onNext(toProto(e));
                lastEmittedSeq = Math.max(lastEmittedSeq, e.sequenceNumber());
                count++;
                if (count % chunkSize == 0) {
                    // gRPC auto-flow-controls; safe to keep going.
                }
            }

            // ---- Phase 2: live tail ------------------------------------------
            while (!cancelled.get() && !closed.get()) {
                WALEntry entry = live.poll(50, TimeUnit.MILLISECONDS);
                if (entry == null) continue;
                if (entry.sequenceNumber() <= lastEmittedSeq) {
                    // Dedup: already covered by replay snapshot.
                    continue;
                }
                responseObserver.onNext(toProto(entry));
                lastEmittedSeq = Math.max(lastEmittedSeq, entry.sequenceNumber());
            }
            if (!cancelled.get()) {
                responseObserver.onCompleted();
            }
        } catch (Exception e) {
            logger.warn("Subscribe stream failed", e);
            try {
                responseObserver.onError(
                    io.grpc.Status.INTERNAL
                        .withDescription(e.getMessage())
                        .asRuntimeException());
            } catch (Exception ignored) { /* may already be closed */ }
        } finally {
            closed.set(true);
            bus.unregister(listener);
        }
    }

    private static SubscribeEvent toProto(WALEntry e) {
        return SubscribeEvent.newBuilder()
            .setSeq(e.sequenceNumber())
            .setKey(e.key() == null ? "" : e.key())
            .setValue(e.isDelete() ? ByteString.EMPTY : ByteString.copyFrom(e.value()))
            .setIsDelete(e.isDelete())
            .setTimestampNs(e.timestampNanos())
            .build();
    }
}
