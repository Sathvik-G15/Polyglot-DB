package com.polyglotdb.cli;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.polyglotdb.KVStore;
import com.polyglotdb.grpc.GrpcServer;
import com.polyglotdb.hybrid.HybridConfig;

/**
 * Boot a long-running gRPC server node from the CLI.
 *
 * <p>This is the Phase-3 server-side entry point. The legacy REPL is still
 * available as {@link CLI#main} when the first argument is not
 * {@code "serve"} (or when the {@code --port} flag-style backward-compat
 * path is taken there).
 *
 * <h2>Usage</h2>
 * <pre>
 * polyglotdb serve [flags]
 *   --port <int>       port the gRPC server binds to (default 7070)
 *   --data-dir <path>  directory containing the WAL + engines (default ./data)
 *   --hybrid            open the store in hybrid mode if a hybrid config is
 *                       supplied via {@code --hybrid-config}; otherwise a single-
 *                       node synthetic election is used (no behavioral change for
 *                       single-node usage)
 *   --hybrid-config <path>
 *                       properties file describing peer URLs / Ratis group id
 *   --metrics-port <int>
 *                       embed the Prometheus /metrics on this port (0 = off)
 * </pre>
 *
 * <p>On receive, install a JVM shutdown hook that stops the gRPC server, then
 * closes the KVStore. This is best-effort; SIGKILL is not handled.
 */
public final class ServeCmd {

    private static final Logger logger = LoggerFactory.getLogger(ServeCmd.class);

    private ServeCmd() { /* no instances */ }

    /**
     * Parsed form of a {@code polyglotdb serve} invocation.
     */
    public static final class Args {
        public final int grpcPort;
        public final Path dataDir;
        public final int metricsPort;
        public final boolean hybridMode;
        public final Path hybridConfigPath;

        public Args(int grpcPort, Path dataDir, int metricsPort,
                    boolean hybridMode, Path hybridConfigPath) {
            this.grpcPort = grpcPort;
            this.dataDir = dataDir;
            this.metricsPort = metricsPort;
            this.hybridMode = hybridMode;
            this.hybridConfigPath = hybridConfigPath;
        }
    }

    /** Parse the {@code args} tail of a {@code serve} invocation. */
    public static Args parseServeArgs(String[] args) {
        // args[0] == "serve"
        Map<String, String> flags = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            String a = args[i];
            if (a.startsWith("--")) {
                String body = a.substring(2);
                int eq = body.indexOf('=');
                if (eq >= 0) {
                    flags.put(body.substring(0, eq), body.substring(eq + 1));
                } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    flags.put(body, args[++i]);
                } else {
                    flags.put(body, "true");
                }
            }
        }
        int grpcPort = parseInt(flags.get("port"), 7070);
        Path dataDir = Paths.get(flags.getOrDefault("data-dir", "./data"));
        int metricsPort = parseInt(flags.get("metrics-port"), 0);
        boolean hybridMode = "true".equalsIgnoreCase(flags.getOrDefault("hybrid", "false"));
        Path hybridConfig = null;
        String hcfg = flags.get("hybrid-config");
        if (hcfg != null) {
            hybridConfig = Paths.get(hcfg);
        }
        return new Args(grpcPort, dataDir, metricsPort, hybridMode, hybridConfig);
    }

    private static int parseInt(String raw, int fallback) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException nfe) {
            throw new IllegalArgumentException("Invalid integer: " + raw, nfe);
        }
    }

    /**
     * Boot the KVStore + gRPC server and block until SIGTERM / SIGINT.
     *
     * <p>Hybrid mode is selected via {@link Args#hybridMode}. When true, the
     * store is opened via the hybrid constructor — which requires a
     * {@link com.polyglotdb.hybrid.HybridConfig} built from
     * {@link Args#hybridConfigPath} and {@link com.polyglotdb.replication.ReplicationConfig#load(Path)}.
     * When false (default), the single-node {@link KVStore.Builder} is used —
     * the same as the REPL.
     */
    public static void run(Args args) {
        logger.info("serve: grpcPort={} dataDir={} hybrid={} metricsPort={}",
            args.grpcPort, args.dataDir, args.hybridMode, args.metricsPort);

        KVStore store = openStore(args);
        GrpcServer server = new GrpcServer(args.grpcPort, store);

        try {
            server.start();
            logger.info("gRPC server bound on port {}", args.grpcPort);
        } catch (Exception e) {
            logger.error("Failed to start gRPC server", e);
            try { store.close(); } catch (Exception ignored) { /* swallow */ }
            throw new RuntimeException("Failed to start gRPC server", e);
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Caught shutdown signal — stopping gRPC server and KVStore");
            try { server.stop(); } catch (Exception e) {
                logger.warn("gRPC server stop failed", e);
            }
            try { store.close(); } catch (Exception e) {
                logger.warn("KVStore close failed", e);
            }
        }, "polyglotdb-shutdown"));

        // Block until SIGTERM/SIGINT. The shutdown hook above does the
        // teardown work; the main thread merely sleeps.
        try {
            Thread.currentThread().join();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Open the KVStore either single-node or hybrid based on
     * {@link Args#hybridMode}.
     */
    private static KVStore openStore(Args args) {
        if (!args.hybridMode) {
            return new KVStore.Builder()
                .dataDir(args.dataDir)
                .metricsPort(args.metricsPort)
                .build();
        }
        if (args.hybridConfigPath == null) {
            throw new IllegalStateException(
                "Hybrid mode selected, but no --hybrid-config=<path> was supplied.");
        }
        logger.info("Loading HybridConfig from {}", args.hybridConfigPath);
        HybridConfig hybrid = HybridConfig.load(args.hybridConfigPath);
        logger.info("Hybrid nodeId={} dataDir={} controlPort={} httpPort={} peers={}",
            hybrid.controlPlaneConfig().nodeId(),
            hybrid.replicationConfig().dataDir(),
            hybrid.controlPlaneConfig().controlPort(),
            hybrid.replicationConfig().httpPort(),
            hybrid.replicationConfig().clusterNodes().keySet());
        return new KVStore.Builder()
            .dataDir(args.dataDir)
            .metricsPort(args.metricsPort)
            .hybridReplication(hybrid)
            .build();
    }
}
