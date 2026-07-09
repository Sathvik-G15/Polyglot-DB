package com.polyglotdb.network;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class ConnectionStateTest {

    @Test
    void testInitialStatusIsDisconnected() {
        ConnectionState state = new ConnectionState();
        assertThat(state.peerId()).isNull();
        assertThat(state.isPeerIdBound()).isFalse();
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.DISCONNECTED);
        assertThat(state.isHandshakeComplete()).isFalse();
        assertThat(state.channel()).isNull();
        assertThat(state.isHealthy()).isFalse();
    }

    @Test
    void testPeerIdBinding() {
        ConnectionState state = new ConnectionState();
        assertThat(state.isPeerIdBound()).isFalse();
        assertThat(state.peerId()).isNull();

        state.bindPeerId("node1");
        assertThat(state.isPeerIdBound()).isTrue();
        assertThat(state.peerId()).isEqualTo("node1");

        state.bindPeerId("node1");
        assertThat(state.peerId()).isEqualTo("node1");
    }

    @Test
    void testPeerIdBindingBlocksDifferentId() {
        ConnectionState state = new ConnectionState();
        state.bindPeerId("node1");

        assertThatThrownBy(() -> state.bindPeerId("node2"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("PeerId already bound");
    }

    @Test
    void testStatusTransitions() {
        ConnectionState state = new ConnectionState();

        state.status(ConnectionState.ConnectionStatus.CONNECTING);
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.CONNECTING);

        state.status(ConnectionState.ConnectionStatus.HELLO_SENT);
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.HELLO_SENT);

        state.status(ConnectionState.ConnectionStatus.CONNECTED);
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.CONNECTED);

        state.status(ConnectionState.ConnectionStatus.HEALTHY);
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.HEALTHY);
        assertThat(state.isHealthy()).isTrue();

        state.status(ConnectionState.ConnectionStatus.FAILED);
        assertThat(state.status()).isEqualTo(ConnectionState.ConnectionStatus.FAILED);
        assertThat(state.isHealthy()).isFalse();
    }

    @Test
    void testHandshakeComplete() {
        ConnectionState state = new ConnectionState();
        assertThat(state.isHandshakeComplete()).isFalse();

        state.handshakeComplete();
        assertThat(state.isHandshakeComplete()).isTrue();
    }

    @Test
    void testHeartbeat() throws InterruptedException {
        ConnectionState state = new ConnectionState();
        long before = state.lastHeartbeatMs();

        Thread.sleep(10);
        state.heartbeat();
        long after = state.lastHeartbeatMs();

        assertThat(after).isGreaterThan(before);
    }
}