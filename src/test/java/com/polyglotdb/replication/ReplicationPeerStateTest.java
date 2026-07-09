package com.polyglotdb.replication;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class ReplicationPeerStateTest {

    @Test
    void testInitialState() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        assertThat(state.peerId()).isEqualTo("peer1");
        assertThat(state.state()).isEqualTo(ReplicationState.UNINITIALIZED);
        assertThat(state.lastAcked()).isZero();
        assertThat(state.lastSent()).isZero();
        assertThat(state.consecutiveFailures()).isZero();
    }

    @Test
    void testStateTransitions() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        state.transitionTo(ReplicationState.SYNCING);
        assertThat(state.state()).isEqualTo(ReplicationState.SYNCING);

        state.transitionTo(ReplicationState.STEADY);
        assertThat(state.state()).isEqualTo(ReplicationState.STEADY);

        state.transitionTo(ReplicationState.LAGGING);
        assertThat(state.state()).isEqualTo(ReplicationState.LAGGING);

        state.transitionTo(ReplicationState.PULL_REPAIR);
        assertThat(state.state()).isEqualTo(ReplicationState.PULL_REPAIR);

        state.transitionTo(ReplicationState.FAILED);
        assertThat(state.state()).isEqualTo(ReplicationState.FAILED);
    }

    @Test
    void testUpdateLastAckedMonotonic() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        state.updateLastAcked(100);
        assertThat(state.lastAcked()).isEqualTo(100);

        state.updateLastAcked(50);
        assertThat(state.lastAcked()).isEqualTo(100);

        state.updateLastAcked(150);
        assertThat(state.lastAcked()).isEqualTo(150);
    }

    @Test
    void testUpdateLastSent() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        state.updateLastSent(50);
        assertThat(state.lastSent()).isEqualTo(50);

        state.updateLastSent(100);
        assertThat(state.lastSent()).isEqualTo(100);
    }

    @Test
    void testRecordFailure() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        assertThat(state.consecutiveFailures()).isZero();

        state.recordFailure();
        assertThat(state.consecutiveFailures()).isEqualTo(1);

        state.recordFailure();
        assertThat(state.consecutiveFailures()).isEqualTo(2);
    }

    @Test
    void testRecordSuccess() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        state.recordFailure();
        state.recordFailure();
        assertThat(state.consecutiveFailures()).isEqualTo(2);

        state.recordSuccess();
        assertThat(state.consecutiveFailures()).isZero();
    }

    @Test
    void testCanPush() {
        ReplicationPeerState state = new ReplicationPeerState("peer1");

        assertThat(state.canPush()).isFalse();

        state.transitionTo(ReplicationState.SYNCING);
        assertThat(state.canPush()).isTrue();

        state.transitionTo(ReplicationState.STEADY);
        assertThat(state.canPush()).isFalse();

        state.transitionTo(ReplicationState.LAGGING);
        assertThat(state.canPush()).isTrue();

        state.transitionTo(ReplicationState.PULL_REPAIR);
        assertThat(state.canPush()).isFalse();

        state.transitionTo(ReplicationState.FAILED);
        assertThat(state.canPush()).isFalse();

        state.transitionTo(ReplicationState.UNINITIALIZED);
        assertThat(state.canPush()).isFalse();
    }
}