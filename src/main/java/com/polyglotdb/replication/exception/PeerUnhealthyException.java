package com.polyglotdb.replication.exception;

/**
 * Thrown when a peer is marked unhealthy due to consecutive failures.
 *
 * <p>When a peer is unhealthy, its lag is not counted toward
 * backpressure detection, and replication to that peer is paused
 * for the cooldown period.
 */
public class PeerUnhealthyException extends ReplicationException {

    private final String peerId;
    private final int consecutiveFailures;
    private final long cooldownMs;

    public PeerUnhealthyException(String peerId, int consecutiveFailures, long cooldownMs) {
        super("Peer " + peerId + " marked unhealthy after " +
              consecutiveFailures + " consecutive failures. " +
              "Replication paused for " + cooldownMs + "ms.");
        this.peerId = peerId;
        this.consecutiveFailures = consecutiveFailures;
        this.cooldownMs = cooldownMs;
    }

    public String peerId() {
        return peerId;
    }

    public int consecutiveFailures() {
        return consecutiveFailures;
    }

    public long cooldownMs() {
        return cooldownMs;
    }
}