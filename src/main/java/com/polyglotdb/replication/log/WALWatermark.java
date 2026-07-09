package com.polyglotdb.replication.log;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks the cluster watermark: the minimum sequence number that is guaranteed
 * to be durable on all live replicas.
 *
 * <p>The watermark is computed as the minimum across:
 * <ul>
 *   <li>This node's own applied sequence</li>
 *   <li>All peers' last-acknowledged applied sequences</li>
 * </ul>
 *
 * <p>This is the floor for safe WAL truncation — no entry below this
 * watermark can be needed by any live replica for recovery.
 *
 * <p>Thread-safe: all public methods are thread-safe.
 */
public class WALWatermark {

    private static final Logger logger = LoggerFactory.getLogger(WALWatermark.class);

    private final Map<String, AtomicLong> peerAppliedSeq = new ConcurrentHashMap<>();

    private final AtomicLong myAppliedSeq = new AtomicLong(0L);

    public WALWatermark() {}

    /**
     * Record that a particular peer has applied up to and including
     * sequence {@code seq} on its side.
     *
     * @param peerId  unique peer identifier
     * @param seq     the highest sequence number this peer has confirmed applied
     */
    public void observed(String peerId, long seq) {
        peerAppliedSeq.computeIfAbsent(peerId, k -> new AtomicLong(0L))
                .set(seq);
        logger.trace("Peer {} appliedSeq updated to {}", peerId, seq);
    }

    /**
     * Record this node's own applied sequence (after engine confirms durability).
     *
     * @param seq this node's own applied sequence
     */
    public void setMyAppliedSeq(long seq) {
        myAppliedSeq.set(seq);
    }

    public long getMyAppliedSeq() {
        return myAppliedSeq.get();
    }

    /**
     * Returns the cluster watermark: the minimum sequence number that is
     * guaranteed durable on all live replicas.
     *
     * <p>If no peers have reported yet, returns this node's own applied seq.
     * If this node has never applied anything, returns 0.
     *
     * @return the cluster watermark (may be 0 if nothing is known)
     */
    public long currentWatermark() {
        long min = myAppliedSeq.get();
        for (AtomicLong seq : peerAppliedSeq.values()) {
            long v = seq.get();
            if (v < min) {
                min = v;
            }
        }
        return min;
    }

    /**
     * Remove a peer that has been confirmed dead or removed.
     * The watermark is recomputed from the remaining peers on the next call
     * to {@link #currentWatermark()}.
     */
    public void removePeer(String peerId) {
        AtomicLong removed = peerAppliedSeq.remove(peerId);
        if (removed != null) {
            logger.info("Peer {} removed from watermark tracking", peerId);
        }
    }

    /**
     * Returns a snapshot of all peer sequences currently tracked.
     * Useful for debugging and metrics.
     */
    public Map<String, Long> peerSnapshots() {
        Map<String, Long> result = new ConcurrentHashMap<>();
        peerAppliedSeq.forEach((k, v) -> result.put(k, v.get()));
        return result;
    }
}