package com.polyglotdb.grpc;

import com.polyglotdb.KVStore;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

public class GrpcServer {

    private static final Logger logger = LoggerFactory.getLogger(GrpcServer.class);

    private final Server server;

    /** Plaintext gRPC server. */
    public GrpcServer(int port, KVStore kvStore) {
        this(port, kvStore, null);
    }

    /**
     * Construct a gRPC server. When {@code tlsConfig} is non-null the
     * server is built with TLS:
     * <ul>
     *   <li>server cert/key from {@code certPath}/{@code keyPath},</li>
     *   <li>optional client-auth via {@code caCertPath}.</li>
     * </ul>
     */
    public GrpcServer(int port, KVStore kvStore, TlsConfig tlsConfig) {
        ServerBuilder<?> builder;
        if (tlsConfig == null) {
            builder = ServerBuilder.forPort(port);
            logger.info("gRPC server using plaintext on port {}", port);
        } else {
            try {
                SslContextBuilder ssl = SslContextBuilder.forServer(
                    java.nio.file.Files.newInputStream(tlsConfig.certPath()),
                    java.nio.file.Files.newInputStream(tlsConfig.keyPath()))
                    .protocols("TLSv1.3");
                if (tlsConfig.mTlsEnabled()) {
                    ssl.trustManager(java.nio.file.Files.newInputStream(tlsConfig.caCertPath()));
                }
                SslContext ctx = ssl.build();
                builder = NettyServerBuilder.forPort(port).sslContext(ctx);
                logger.info("gRPC server using TLS{} on port {}",
                    tlsConfig.mTlsEnabled() ? "+mTLS" : "", port);
            } catch (Exception e) {
                throw new IllegalStateException(
                    "Failed to build TLS context for port " + port, e);
            }
        }
        this.server = builder
                .addService(new KVStoreServiceImpl(kvStore))
                .permitKeepAliveWithoutCalls(true)
                .permitKeepAliveTime(30, TimeUnit.SECONDS)
                .build();
    }

    public void start() throws IOException {
        server.start();
        logger.info("gRPC server started on port {}", server.getPort());
    }

    public void stop() {
        if (server != null) {
            server.shutdown();
            logger.info("gRPC server stopped");
        }
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    /** Test-friendly: returns the bound port. */
    public int getPort() {
        return server.getPort();
    }
}
