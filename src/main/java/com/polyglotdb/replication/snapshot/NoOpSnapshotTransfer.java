package com.polyglotdb.replication.snapshot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Default {@link SnapshotTransferService} for Phase-2 builds.
 *
 * <p>Logs each request once per peer per minute (rate-limited) and
 * returns {@link Outcome#NOT_SUPPORTED}. The pre-existing inline
 * ERROR log inside
 * {@code ReplicationManagerImpl.markPeerForStaleResync} is now
 * routed here so the gap becomes greppable as coming from the
 * snapshot-transfer stub rather than as scattered log lines.
 *
 * <p>Phase-3 audit fix: the rate-limit is now per-PEAR (one
 * {@link AtomicLong} per peer id in a {@link ConcurrentHashMap}),
 * not per-class. The pre-fix single AtomicLong silently dropped
 * WARNs for every peer after the first in a multi-peer partition —
 * operators could not tell which peers had been marked STALE_RESYNC.
 *
 * <p>Phase-4 I12 will replace this with a real implementation that
 * streams a local engine checkpoint over a gRPC streaming RPC and
 * transitions the peer back from {@code STALE_RESYNC} to
 * {@code SYNCED}.
 */
public final class NoOpSnapshotTransfer implements SnapshotTransferService {

    private static final Logger logger =
            LoggerFactory.getLogger(NoOpSnapshotTransfer.class);

    /** Rate-limit: at most one WARN log per peer per 60 s. */
    private static final long MIN_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1L);

    private final ConcurrentHashMap<String, AtomicLong> lastLogNanosByPeer =
        new ConcurrentHashMap<>();

    @Override
    public Outcome requestSnapshotTransfer(String peerId,
                                           long oldLastAcked,
                                           long peerFloorSeq) {
        long now = System.nanoTime();
        AtomicLong perPeerClock = lastLogNanosByPeer.computeIfAbsent(
            peerId, k -> new AtomicLong(0L));
        long prev = perPeerClock.get();
        boolean shouldLog = prev == 0L || (now - prev) >= MIN_INTERVAL_NANOS;
        if (shouldLog && perPeerClock.compareAndSet(prev, now)) {
            logger.warn(
                "STALE_RESYNC peer {} — gap unrecoverable via PULL: "
                    + "oldLastAcked={} peerFloorSeq={} (gap [{}, {}]). "
                    + "SnapshotTransferService not yet implemented (NoOp); "
                    + "local engine remains diverged until snapshot-transfer "
                    + "support lands (Phase-4 I12).",
                peerId, oldLastAcked, peerFloorSeq,
                Math.max(1L, oldLastAcked + 1L),
                Math.max(1L, peerFloorSeq - 1L));
        }
        return Outcome.NOT_SUPPORTED;
    }

    /**
     * Phase-3 audit fix: package-private test accessor so the
     * per-peer rate-limit can be unit-tested.
     */
    long lastLogNanosForTest(String peerId) {
        AtomicLong v = lastLogNanosByPeer.get(peerId);
        return v == null ? 0L : v.get();
    }
}
