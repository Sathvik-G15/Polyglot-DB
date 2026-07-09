package com.polyglotdb.grpc;

import com.polyglotdb.KVStore;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class GrpcServer {

    private static final Logger logger =
            LoggerFactory.getLogger(GrpcServer.class);

    private final Server server;

    public GrpcServer(int port, KVStore kvStore) {
        this.server = ServerBuilder.forPort(port)
                .addService(new KVStoreServiceImpl(kvStore))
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
}