package com.polyglotdb.network;

import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class NettyReplicationServer {
    private static final Logger logger = LoggerFactory.getLogger(NettyReplicationServer.class);

    private final ReplicationConfig config;
    private final ReplicationManager replicationManager;
    private final String localNodeId;
    private final Executor replicationExecutor;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    /** Phase-3 audit fix: idempotency gate so a double-stop is safe. */
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public Channel serverChannel() {
        return serverChannel;
    }

    public ReplicationConfig config() {
        return config;
    }

    public NettyReplicationServer(
            ReplicationConfig config,
            ReplicationManager replicationManager,
            String localNodeId,
            Executor replicationExecutor) {
        this.config = config;
        this.replicationManager = replicationManager;
        this.localNodeId = localNodeId;
        this.replicationExecutor = replicationExecutor;
    }

    public void start() throws InterruptedException {
        if (stopped.get()) {
            throw new IllegalStateException("NettyReplicationServer has been stopped and cannot be restarted");
        }
        bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("replication-server-boss"));
        workerGroup = new NioEventLoopGroup(
            config.httpThreadPoolSize(),
            new DefaultThreadFactory("replication-server-worker"));

        ServerBootstrap bootstrap = new ServerBootstrap()
            .group(bossGroup, workerGroup)
            .channel(NioServerSocketChannel.class)
            .option(ChannelOption.SO_BACKLOG, 100)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
            .childHandler(new ChannelInitializer<NioSocketChannel>() {
                @Override
                protected void initChannel(NioSocketChannel ch) {
                    ChannelPipeline p = ch.pipeline();
                    p.addLast(new FrameDecoder());
                    p.addLast(new FrameEncoder());
                    p.addLast(new ReplicationChannelHandler(
                        replicationManager, config, localNodeId, replicationExecutor));
                }
            });

        int port = config.localNodeUrl().getPort();
        serverChannel = bootstrap.bind(port).sync().channel();
        logger.info("Replication server started on port {}", port);
    }

    public void stop() {
        // Phase-3 audit fix: idempotent stop. Pre-fix a second call
        // re-invoked shutdownGracefully() on already-shut groups and
        // re-closed the channel; not catastrophic but pollutes logs.
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        if (serverChannel != null) {
            try {
                serverChannel.close().sync();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } finally {
                serverChannel = null;
            }
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
            try {
                bossGroup.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
            try {
                workerGroup.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        logger.info("Replication server stopped");
    }
}