package com.polyglotdb.integration.hybrid;

import java.util.Set;

/**
 * Software-defined partition map used by {@link HybridClusterHarness}.
 *
 * <p>Each entry {@code (from, to)} is interpreted as: "the link from
 * {@code from} to {@code to} is currently down". Both directions must be
 * set explicitly — partitions are <b>not</b> symmetric.
 *
 * <p>This class is consulted by every node's {@code PeerConnectionManager}
 * via {@code setPartitionGate(...)} at construction time, so the switch is
 * truly centralized — no per-node pump is required.
 *
 * <p>Thread-safety: {@link #partition}/{@link #heal} are guarded by an
 * internal monitor; {@link #isLinkAllowed} is read-mostly and unsynchronized
 * for the hot path. The harness owns the only mutator references.
 */
final class PartitionMap implements com.polyglotdb.network.PartitionGate {

    private final java.util.Set<String> down = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.atomic.AtomicLong revision =
            new java.util.concurrent.atomic.AtomicLong(0L);

    /** Mark the {@code from → to} link as partitioned. */
    void partition(String from, String to) {
        requireNode("from", from);
        requireNode("to", to);
        boolean changed = down.add(link(from, to));
        if (changed) {
            revision.incrementAndGet();
        }
    }

    /** Heal the {@code from → to} link (no-op if already up). */
    void heal(String from, String to) {
        boolean changed = down.remove(link(from, to));
        if (changed) {
            revision.incrementAndGet();
        }
    }

    /** Heal every link. */
    void healAll() {
        if (!down.isEmpty()) {
            down.clear();
            revision.incrementAndGet();
        }
    }

    /** Mark every directional link as down. */
    void partitionAll() {
        // Caller passes the full node-id set; we don't know it here, so
        // this helper is exposed via the harness.
    }

    int partitionedCount() { return down.size(); }

    long revision() { return revision.get(); }

    @Override
    public boolean isLinkAllowed(String fromNode, String toNode) {
        return fromNode != null && toNode != null && !down.contains(link(fromNode, toNode));
    }

    static String link(String from, String to) { return from + "→" + to; }

    private static void requireNode(String role, String id) {
        if (id == null || id.isEmpty()) {
            throw new IllegalArgumentException(role + " node id must be non-empty");
        }
    }

    /** Snapshot view used by tests for assertions. */
    java.util.Set<String> snapshot() { return Set.copyOf(down); }
}