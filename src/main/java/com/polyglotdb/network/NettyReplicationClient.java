package com.polyglotdb.network;

import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.Timeout;
import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class NettyReplicationClient {
    private static final Logger logger = LoggerFactory.getLogger(NettyReplicationClient.class);

    private static final long INITIAL_BACKOFF_MS = 1000;
    private static final long MAX_BACKOFF_MS = 60_000;
    private static final int MAX_RECONNECT_ATTEMPTS = 20;

    private final ReplicationConfig config;
    private final String peerId;
    private final ReplicationChannelHandler handler;
    private final Timer timer;
    private final EventLoopGroup group;
    private final ReplicationManager replicationManager;

    private volatile Channel channel;
    private volatile Timeout reconnectTimeout;
    private final AtomicInteger reconnectAttempts = new AtomicInteger(0);

    public NettyReplicationClient(
            ReplicationConfig config,
            String peerId,
            ReplicationChannelHandler handler,
            Timer timer,
            EventLoopGroup group,
            ReplicationManager replicationManager) {
        this.config = config;
        this.peerId = peerId;
        this.handler = handler;
        this.timer = timer;
        this.group = group;
        this.replicationManager = replicationManager;
    }

    public void connect() {
        URI peerUrl = config.peers().get(peerId);

        Bootstrap bootstrap = new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.TCP_NODELAY, true)
            .option(ChannelOption.SO_KEEPALIVE, true)
            .option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
            .handler(new ChannelInitializer<NioSocketChannel>() {
                @Override
                protected void initChannel(NioSocketChannel ch) {
                    ChannelPipeline p = ch.pipeline();
                    p.addLast(new FrameDecoder());
                    p.addLast(new FrameEncoder());
                    p.addLast(handler);
                }
            });

        bootstrap.connect(peerUrl.getHost(), peerUrl.getPort())
            .addListener(new ChannelFutureListener() {
                @Override
                public void operationComplete(ChannelFuture future) {
                    if (future.isSuccess()) {
                        channel = future.channel();
                        reconnectAttempts.set(0);
                        logger.info("Connected to peer {}", peerId);
                        sendHello();
                    } else {
                        logger.warn("Failed to connect to peer {}: {}",
                            peerId, future.cause().getMessage());
                        scheduleReconnect();
                    }
                }
            });
    }

    private void sendHello() {
        if (channel != null && channel.isActive()) {
            byte[] hello = BinaryMessage.encodeHello(config.localNodeId());
            channel.writeAndFlush(channel.alloc().buffer().writeBytes(hello));
        }
    }

    private void scheduleReconnect() {
        int attempts = reconnectAttempts.getAndIncrement();
        if (attempts >= MAX_RECONNECT_ATTEMPTS) {
            logger.error("Max reconnect attempts reached for peer {}", peerId);
            return;
        }

        long delay = Math.min(INITIAL_BACKOFF_MS * (1L << attempts), MAX_BACKOFF_MS);
        logger.info("Scheduling reconnect to peer {} in {} ms (attempt {})",
            peerId, delay, attempts + 1);

        reconnectTimeout = timer.newTimeout(new TimerTask() {
            @Override
            public void run(Timeout timeout) {
                connect();
            }
        }, delay, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (reconnectTimeout != null) {
            reconnectTimeout.cancel();
        }
        if (channel != null) {
            channel.close();
        }
    }

    public void sendFrame(byte[] frame) {
    Channel ch = this.channel;

    // If channel not ready, signal backpressure and return
    if (ch == null || !ch.isActive()) {
        replicationManager.onBackpressure(peerId);
        return;
    }

    // Allocate buffer from channel allocator
    ByteBuf buf = ch.alloc().buffer(frame.length);
    buf.writeBytes(frame);

    // Always attempt write — do NOT gate on isWritable()
    ch.writeAndFlush(buf).addListener(future -> {
        if (!future.isSuccess()) {
            // Write failed — notify replication layer
            replicationManager.onBackpressure(peerId);

            Throwable cause = future.cause();
            if (cause != null) {
                logger.warn("Failed to send frame to peer {}: {}",
                        peerId, cause.getMessage());
            }
        }
    });
}
}