package com.polyglotdb.replication.log;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * Tracks the highest known epoch for each peer and drives the stale-peer
 * recovery workflow.
 *
 * <p>When a peer detects that its local WAL floor has advanced past the
 * sequence number a remote peer is requesting, it sends a
 * {@code STALE_PEER_NOTICE} frame. The recipient (peer) uses this class
 * to:
 * <ol>
 *   <li>Record the floor sequence number reported by the remote peer.</li>
 *   <li>Trigger a full resync (RocksDB snapshot + replay) for that peer.</li>
 * </ol>
 *
 * <p>Thread-safe: all public methods are thread-safe.
 *
 * <p>Phase-3 audit fix:
 * <ul>
 *   <li>Validates {@code floorSeq} is non-negative and non-constant
 *       ({@link Long#MAX_VALUE}); previously a buggy peer could
 *       trigger infinite resync attempts by sending {@code -1} or
 *       {@link Long#MAX_VALUE} repeatedly.</li>
 *   <li>Rate-limits resync triggers: at most once per peer per
 *       {@link #RESYNC_COOLDOWN_NANOS} (10 s). Repeated notices within
 *       the cooldown are still recorded (so {@link #getFloorSeq}
 *       stays accurate) but the resync trigger is suppressed.</li>
 * </ul>
 */
public class StalePeerManager {

    private static final Logger logger = LoggerFactory.getLogger(StalePeerManager.class);

    /** Per-peer cooldown between resync triggers (10 seconds). */
    public static final long RESYNC_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(10L);

    private final Map<String, Long> peerFloorSeq = new ConcurrentHashMap<>();
    private final Map<String, Long> lastTriggerNanos = new ConcurrentHashMap<>();

    private final BiConsumer<String, Long> resyncTrigger;

    public StalePeerManager(BiConsumer<String, Long> resyncTrigger) {
        this.resyncTrigger = resyncTrigger;
    }

    /**
     * Called when a peer receives a STALE_PEER_NOTICE from another peer.
     * Records the floor and triggers a full resync for that peer.
     *
     * @param peerId   the peer that reported the stale condition
     * @param floorSeq the peer's current WAL minimum sequence number
     * @throws IllegalArgumentException if {@code floorSeq} is out of
     *         range [>= 0, {@link Long#MAX_VALUE})
     */
    public void onStalePeerNotice(String peerId, long floorSeq) {
        if (peerId == null || peerId.isEmpty()) {
            throw new IllegalArgumentException("peerId must be non-null and non-empty");
        }
        if (floorSeq < 0L) {
            throw new IllegalArgumentException("floorSeq must be >= 0, got: " + floorSeq);
        }
        if (floorSeq == Long.MAX_VALUE) {
            throw new IllegalArgumentException("floorSeq must be < Long.MAX_VALUE, got: " + floorSeq);
        }
        peerFloorSeq.put(peerId, floorSeq);
        long now = System.nanoTime();
        Long prev = lastTriggerNanos.get(peerId);
        boolean firstTrigger = (prev == null);
        boolean cooldownElapsed = !firstTrigger && (now - prev) >= RESYNC_COOLDOWN_NANOS;
        if (firstTrigger || cooldownElapsed) {
            lastTriggerNanos.put(peerId, now);
            logger.info("Peer {} reported stale WAL floor={} — initiating full resync",
                    peerId, floorSeq);
            triggerResync(peerId, floorSeq);
        } else {
            logger.debug("Peer {} stale-notice floor={} within cooldown ({}ns since last trigger); "
                    + "suppressing duplicate resync", peerId, floorSeq, now - prev);
        }
    }

    /**
     * Returns the last reported floor sequence for a peer, or 0 if unknown.
     */
    public long getFloorSeq(String peerId) {
        return peerFloorSeq.getOrDefault(peerId, 0L);
    }

    /**
     * Phase-3 audit: test-only accessor for the cooldown timestamp of
     * a peer. Returns 0L if no trigger has fired yet.
     */
    public long lastTriggerNanosForTest(String peerId) {
        Long v = lastTriggerNanos.get(peerId);
        return v == null ? 0L : v;
    }

    private void triggerResync(String peerId, long floorSeq) {
        try {
            resyncTrigger.accept(peerId, floorSeq);
        } catch (Exception e) {
            logger.error("Resync trigger failed for peer {}: {}", peerId, e.getMessage(), e);
        }
    }
}
