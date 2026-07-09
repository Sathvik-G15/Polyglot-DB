package com.polyglotdb.network;

import io.netty.channel.Channel;
import java.util.concurrent.atomic.AtomicLong;

public final class ConnectionState {
    private volatile String peerId;
    private volatile Channel channel;
    private volatile boolean handshakeComplete;
    private final AtomicLong lastHeartbeatMs = new AtomicLong(0);
    private volatile ConnectionStatus status = ConnectionStatus.DISCONNECTED;

    public enum ConnectionStatus {
        DISCONNECTED,
        CONNECTING,
        HELLO_SENT,
        CONNECTED,
        HEALTHY,
        FAILED
    }

    public ConnectionState() {
    }

    public synchronized void bindPeerId(String peerId) {
        if (this.peerId != null && !this.peerId.equals(peerId)) {
            throw new IllegalStateException("PeerId already bound to different value");
        }
        this.peerId = peerId;
    }

    public String peerId() {
        return peerId;
    }

    public boolean isPeerIdBound() {
        return peerId != null;
    }

    public Channel channel() {
        return channel;
    }

    public void channel(Channel ch) {
        this.channel = ch;
    }

    public void handshakeComplete() {
        this.handshakeComplete = true;
    }

    public boolean isHandshakeComplete() {
        return handshakeComplete;
    }

    public long lastHeartbeatMs() {
        return lastHeartbeatMs.get();
    }

    public void heartbeat() {
        lastHeartbeatMs.set(System.currentTimeMillis());
    }

    public ConnectionStatus status() {
        return status;
    }

    public void status(ConnectionStatus s) {
        this.status = s;
    }

    public boolean isHealthy() {
        return status == ConnectionStatus.HEALTHY;
    }
}