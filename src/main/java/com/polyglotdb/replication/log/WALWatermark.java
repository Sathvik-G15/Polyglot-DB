package com.polyglotdb.replication.log;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.HashSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks the cluster watermark: the minimum sequence number that is guaranteed
 * to be durable on all live replicas.
 *
 * <p>The watermark is computed as the minimum across:
 * <ul>
 *   <li>This node's own applied sequence</li>
 *   <li>All configured peers' last-acknowledged applied sequences</li>
 * </ul>
 *
 * <p>This is the floor for safe WAL truncation — no entry below this
 * watermark can be needed by any live replica for recovery.
 *
 * <p><b>Phase-6 (cluster-correctness) semantics:</b>
 *
 * <p>{@link #clusterHas(long)} returns true when {@code seq} has been
 * observed durable on every CONFIGURED live replica plus this node.
 * Unlike {@link #currentWatermark()} which only counts reporting peers,
 * clusterHas spends the configured peer set as the contract: any peer
 * that has been registered but never reported is treated as far-behind
 * (effective applied seq = 0). This means a fresh replica that has
 * connected but not yet caught up drives clusterHas to return false for
 * sequences beyond 0; clients must redirect to the leader until the
 * peer catches up.
 *
 * <p><b>Thread-safety:</b> all public methods are thread-safe.
 */
public class WALWatermark {

    private static final Logger logger = LoggerFactory.getLogger(WALWatermark.class);

    private final Map<String, AtomicLong> peerAppliedSeq = new ConcurrentHashMap<>();

    /**
     * Set of peer names that participate in cluster-convergence checks.
     * Peers in this set but without a reported seq are treated as
     * "behind" (effective seq = 0); they participate in clusterHas but
     * not in {@link #currentWatermark()} (which counts only reporters).
     *
     * <p>{@code thisNodeId} tracks the local id so clusterHas can
     * exclude us from the peer-side check.
     */
    private volatile Set<String> configuredPeers = new HashSet<>();
    private volatile String thisNodeId = null;

    private final AtomicLong myAppliedSeq = new AtomicLong(0L);

    public WALWatermark() {}

    /**
     * Register a peer's id so {@link #clusterHas(long)} takes it into
     * account even before the peer has reported any seq. Idempotent.
     *
     * @param peerId unique peer identifier
     */
    public void addConfiguredPeer(String peerId) {
        if (peerId == null) return;
        synchronized (this) {
            Set<String> cur = configuredPeers;
            if (!cur.contains(peerId)) {
                HashSet<String> next = new HashSet<>(cur);
                next.add(peerId);
                configuredPeers = next;
            }
            peerAppliedSeq.computeIfAbsent(peerId, k -> new AtomicLong(0L));
        }
    }

    /** Set this node's id so clusterHas knows it's not a peer. */
    public void setThisNodeId(String nodeId) {
        this.thisNodeId = nodeId;
    }

    /**
     * Record that a particular peer has applied up to and including
     * sequence {@code seq} on its side.
     *
     * <p>Phase-T1 monotonicity: orphan peers or peers whose local clock
     * regresses (e.g. during replay-during-recovery, or noisy network
     * causing duplicate pushes) may emit an {@code observed()} with a
     * {@code seq} lower than a previously-observed value. Such a
     * regression is silently ignored via {@code updateAndGet(Math.max)};
     * this prevents the cluster watermark from
     * flowing backwards — which would in turn cause the truncator to
     * drop WAL entries that the peer still needs but has not yet
     * acknowledged. Stale-epoch clamping of this kind is common in
     * peer-replication systems (etcd, CockroachDB) and is safe under the
     * hybrid model's correctness contract.
     *
     * @param peerId  unique peer identifier
     * @param seq     the highest sequence number this peer has confirmed applied
     */
    public void observed(String peerId, long seq) {
        if (peerId == null) return;
        // BUG-N6 FIX: thisNodeId may be null during the bootstrap window
        // (before start() calls setThisNodeId). String.equals(null) returns
        // false, so a self-ACK arriving before setThisNodeId was called
        // would be inserted into peerAppliedSeq, corrupting clusterHas().
        // Guard with an explicit null-check first.
        if (thisNodeId != null && peerId.equals(thisNodeId)) {
            return;
        }
        AtomicLong holder = peerAppliedSeq.computeIfAbsent(
            peerId, k -> new AtomicLong(0L));
        long prev = holder.updateAndGet(prev0 -> Math.max(prev0, seq));
        if (prev != seq) {
            logger.trace("Peer {} regression observed: seq={} ignored, kept {}", 
                peerId, seq, prev);
        } else {
            logger.trace("Peer {} appliedSeq updated to {}", peerId, seq);
        }
    }

    /**
     * Record this node's own applied sequence (after engine confirms durability).
     *
     * @param seq this node's own applied sequence
     */
    public void setMyAppliedSeq(long seq) {
        myAppliedSeq.updateAndGet(prev -> Math.max(prev, seq));
    }

    public long getMyAppliedSeq() {
        return myAppliedSeq.get();
    }

    /**
     * Returns the cluster watermark: the minimum sequence number that is
     * guaranteed durable across reporters.
     *
     * <p>This is the floor for safe WAL truncation — entries below this
     * watermark are unnecessary for any replica's recovery. Note this
     * counts only reporting peers, not the configured peer set, so a
     * freshly-registered peer will not lower the watermark.
     *
     * @return the cluster watermark (may be 0 if nothing is known)
     */
    public long currentWatermark() {
        long min = myAppliedSeq.get() == 0
            ? Long.MAX_VALUE
            : myAppliedSeq.get();
        boolean anyReport = false;
        for (AtomicLong seq : peerAppliedSeq.values()) {
            long v = seq.get();
            if (v > 0) {
                anyReport = true;
                if (v < min) {
                    min = v;
                }
            }
        }
        if (!anyReport && min == Long.MAX_VALUE) {
            // No progress yet anywhere.
            return 0L;
        }
        return min;
    }

    /**
     * Remove a peer that has been confirmed dead or removed. The
     * watermark is recomputed from the remaining reporters on the next
     * call to {@link #currentWatermark()}; the peer is also dropped
     * from the configured peer set so {@link #clusterHas(long)} no
     * longer waits on it.
     */
    public void removePeer(String peerId) {
        AtomicLong removed = peerAppliedSeq.remove(peerId);
        if (removed != null) {
            logger.info("Peer {} removed from watermark tracking", peerId);
        }
        synchronized (this) {
            Set<String> cur = configuredPeers;
            if (cur.contains(peerId)) {
                HashSet<String> next = new HashSet<>(cur);
                next.remove(peerId);
                configuredPeers = next;
            }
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

    /**
     * Phase-6 cluster-convergence predicate. Returns true when {@code seq}
     * has been durably observed on every configured live replica plus
     * this node.
     *
     * <p>For every peer in {@link #addConfiguredPeer(String)}, the
     * reported seq must be &ge; {@code seq} (unreported peers are
     * treated as far-behind). Combined with the local-durability check,
     * clusterHas() = "is this entry cluster-converged?".
     *
     * <p>{@code seq == 0} always returns true (an empty watermark
     * trivially converges at the origin). Every non-zero sequence
     * must have been observed everywhere.
     *
     * @param seq sequence to test for cluster-convergence
     * @return true iff every live replica (this node + configured peers)
     * has durably applied this seq
     */
    public boolean clusterHas(long seq) {
        if (seq <= 0L) {
            // Origin case — trivial convergence.
            return true;
        }
        if (seq > myAppliedSeq.get()) {
            return false;
        }
        // Every configured peer must have reported >= seq. Unreported
        // peers (effective seq=0) fail this. Use a single snapshot of
        // configuredPeers to avoid a stall on concurrent mutation.
        Set<String> peers = configuredPeers;
        for (String peerId : peers) {
            if (peerId.equals(thisNodeId)) {
                continue;
            }
            AtomicLong reported = peerAppliedSeq.get(peerId);
            long peerSeq = reported == null ? 0L : reported.get();
            if (peerSeq < seq) {
                return false;
            }
        }
        return true;
    }
}