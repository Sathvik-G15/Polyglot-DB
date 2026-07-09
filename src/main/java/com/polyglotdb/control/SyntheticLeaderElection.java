package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Synthetic leader election for single-node clusters.
 *
 * <p>When a cluster has exactly one peer, there is no need to run a full
 * Ratis server. This class provides a no-op implementation:
 *
 * <ul>
 *   <li>The local node is always the leader.</li>
 *   <li>The lease is always valid.</li>
 *   <li>The epoch is a monotonic counter starting at 1.</li>
 * </ul>
 *
 * <p>The monotonic counter provides a simple {@code leaderEpoch} for WAL
 * entries even in single-node mode, so the WAL format is uniform regardless
 * of cluster size.
 *
 * <p>Thread safety: all operations are lock-free via {@link AtomicLong}.
 */
public class SyntheticLeaderElection {

    private static final Logger logger =
            LoggerFactory.getLogger(SyntheticLeaderElection.class);

    private final String nodeId;
    private final ControlPlaneProperties properties;
    private final AtomicLong currentEpoch = new AtomicLong(1L);

    public SyntheticLeaderElection(String nodeId, ControlPlaneProperties properties) {
        this.nodeId     = nodeId;
        this.properties = properties;
    }

    /**
     * Returns the current monotonic epoch.
     * Starts at 1 and increments each time {@link #tick()} is called.
     */
    public long currentEpoch() {
        return currentEpoch.get();
    }

    /**
     * Returns the node ID of the current leader. For single-node, always returns
     * the local node ID.
     */
    public String currentLeaderId() {
        return nodeId;
    }

    /**
     * Returns true unconditionally — a single node always holds the lease.
     * There is no other candidate to contest leadership.
     */
    public boolean ownsLease() {
        return true;
    }

    /**
     * Advance the epoch by one. Called by the heartbeat thread to ensure
     * a new term is recorded on each lease-renewal cycle.
     */
    public void tick() {
        long prev = currentEpoch.getAndIncrement();
        logger.trace("Synthetic epoch advance: {} -> {}", prev, currentEpoch.get());
    }

    /**
     * Returns a human-readable description of the current state.
     */
    @Override
    public String toString() {
        return "SyntheticLeaderElection{nodeId=" + nodeId
            + ", epoch=" + currentEpoch.get()
            + ", lease=always-valid}";
    }
}