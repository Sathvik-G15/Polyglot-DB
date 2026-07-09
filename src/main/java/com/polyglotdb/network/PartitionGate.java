package com.polyglotdb.network;

/**
 * Test-only seam for simulating network partitions at the data-plane layer
 * without OS-level socket work.
 *
 * <p><b>Production behavior is unchanged.</b> When {@link PeerConnectionManager}
 * is constructed without a {@code PartitionGate}, all frames are sent on every
 * {@link #sendToPeer}. The gate is consulted only when explicitly wired via
 * {@link PeerConnectionManager#setPartitionGate(PartitionGate)}.
 *
 * <p>Tests inject a {@code PartitionMap} that returns {@code false} for a
 * pair ({@code from}, {@code to}) to simulate that link being partitioned.
 * The {@link com.polyglotdb.hybrid.HybridClusterHarness} is the canonical user.
 *
 * <p>Returning {@code false} is equivalent to a "drop" — {@code sendToPeer}
 * returns without sending the frame. This is intentionally lossy and silent
 * at the call site, matching the behavior of a real partition where the
 * receiving side never sees the bytes.
 */
public interface PartitionGate {

    /**
     * Decide whether the data-plane link from {@code fromNode} to
     * {@code toNode} is currently allowed.
     *
     * @param fromNode the sender's node id
     * @param toNode   the intended recipient's node id
     * @return true if the link is up; false if the link is partitioned
     */
    boolean isLinkAllowed(String fromNode, String toNode);

    /**
     * Default gate that always permits traffic. Production default.
     */
    PartitionGate ALLOW_ALL = (from, to) -> true;
}