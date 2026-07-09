package com.polyglotdb.replication;

public final class ReplicationPeerState {

    private final String peerId;
    private volatile ReplicationState state = ReplicationState.UNINITIALIZED;
    private volatile long lastAcked = 0;
    private volatile long lastSent = 0;
    private volatile int consecutiveFailures = 0;
    private volatile long lastPushTimeMs = 0;

    public ReplicationPeerState(String peerId) {
        this.peerId = peerId;
    }

    public String peerId() {
        return peerId;
    }

    public ReplicationState state() {
        return state;
    }

    public void transitionTo(ReplicationState newState) {
        this.state = newState;
    }

    public long lastAcked() {
        return lastAcked;
    }

    public void updateLastAcked(long seq) {
        if (seq > this.lastAcked) {
            this.lastAcked = seq;
        }
    }

    public long lastSent() {
        return lastSent;
    }

    public void updateLastSent(long seq) {
        this.lastSent = seq;
    }

    public int consecutiveFailures() {
        return consecutiveFailures;
    }

    public void recordFailure() {
        consecutiveFailures++;
    }

    public void recordSuccess() {
        consecutiveFailures = 0;
    }

    public void resetFailures() {
        this.consecutiveFailures = 0;
    }

    public long lastPushTimeMs() {
        return lastPushTimeMs;
    }

    public void updatePushTime() {
        this.lastPushTimeMs = System.currentTimeMillis();
    }

    public boolean canPush() {
        return state == ReplicationState.SYNCING || state == ReplicationState.LAGGING;
    }
}