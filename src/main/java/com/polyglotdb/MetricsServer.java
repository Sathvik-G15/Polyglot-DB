package com.polyglotdb;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.coordinator.SyncWorker;
import com.polyglotdb.coordinator.WorkloadTracker;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Lightweight HTTP server exposing metrics in Prometheus text format.
 */
public class MetricsServer {
    private static final Logger logger = LoggerFactory.getLogger(MetricsServer.class);
    private final HttpServer server;
    private final KVStore kvStore;
    private final SyncWorker syncWorker;
    private final int port;
    private final ExecutorService executor;

    public MetricsServer(int port, KVStore kvStore, SyncWorker syncWorker) throws IOException {
        this.port = port;
        this.kvStore = kvStore;
        this.syncWorker = syncWorker;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.server.createContext("/metrics", new MetricsHandler());
        ThreadFactory daemonFactory = new ThreadFactory() {
            private final AtomicInteger n = new AtomicInteger();
            @Override public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "metrics-http-" + n.incrementAndGet());
                t.setDaemon(true);
                return t;
            }
        };
        this.executor = Executors.newSingleThreadExecutor(daemonFactory);
        this.server.setExecutor(this.executor);
    }

    public void start() {
        server.start();
        logger.info("MetricsServer started on port {}", port);
    }

    public void stop() {
        try {
            server.stop(1); // Wait 1 second before forcing stop
        } catch (Exception e) {
            logger.warn("MetricsServer.stop() HttpServer.stop threw: {}", e.toString());
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                logger.warn("Metrics executor did not terminate within 2s");
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
        logger.info("MetricsServer stopped");
    }

    private class MetricsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }

            StringBuilder sb = new StringBuilder();
            
            EngineMetrics primaryMetrics = kvStore.getMetrics();
            
            sb.append("# HELP polyglotdb_reads_total Total read operations on primary engine\n");
            sb.append("# TYPE polyglotdb_reads_total counter\n");
            sb.append("polyglotdb_reads_total ").append(primaryMetrics.readCount()).append("\n");

            sb.append("# HELP polyglotdb_writes_total Total write operations on primary engine\n");
            sb.append("# TYPE polyglotdb_writes_total counter\n");
            sb.append("polyglotdb_writes_total ").append(primaryMetrics.writeCount()).append("\n");

            sb.append("# HELP polyglotdb_deletes_total Total delete operations on primary engine\n");
            sb.append("# TYPE polyglotdb_deletes_total counter\n");
            sb.append("polyglotdb_deletes_total ").append(primaryMetrics.deleteCount()).append("\n");

            sb.append("# HELP polyglotdb_read_latency_ms Average read latency in ms\n");
            sb.append("# TYPE polyglotdb_read_latency_ms gauge\n");
            sb.append("polyglotdb_read_latency_ms ").append(primaryMetrics.avgReadLatencyMs()).append("\n");
            
            sb.append("# HELP polyglotdb_write_latency_ms Average write latency in ms\n");
            sb.append("# TYPE polyglotdb_write_latency_ms gauge\n");
            sb.append("polyglotdb_write_latency_ms ").append(primaryMetrics.avgWriteLatencyMs()).append("\n");

            if (syncWorker != null) {
                // Secondary engine metrics
                sb.append("# HELP polyglotdb_sync_queue_depth Secondary sync queue depth (lag proxy)\n");
                sb.append("# TYPE polyglotdb_sync_queue_depth gauge\n");
                sb.append("polyglotdb_sync_queue_depth ").append(syncWorker.getQueueDepth()).append("\n");

                sb.append("# HELP polyglotdb_sync_batches_total Total batches synced to secondary\n");
                sb.append("# TYPE polyglotdb_sync_batches_total counter\n");
                sb.append("polyglotdb_sync_batches_total ").append(syncWorker.getBatchCount()).append("\n");

                sb.append("# HELP polyglotdb_sync_failed_total Total failed sync batches/entries\n");
                sb.append("# TYPE polyglotdb_sync_failed_total counter\n");
                sb.append("polyglotdb_sync_failed_total ").append(syncWorker.getFailedCount()).append("\n");
            }

            // WorkloadProfile metrics from tracker
            WorkloadTracker.WorkloadProfile profile = kvStore.getWorkloadProfile();
            for (EngineType et : profile.perEngine().keySet()) {
                WorkloadTracker.EngineStats stats = profile.perEngine().get(et);
                String engineName = et.name();

                sb.append("# HELP polyglotdb_engine_reads_total Engine read operations\n");
                sb.append("# TYPE polyglotdb_engine_reads_total counter\n");
                sb.append("polyglotdb_engine_reads_total{engine=\"").append(engineName).append("\"} ")
                    .append(stats.reads()).append("\n");

                sb.append("# HELP polyglotdb_engine_writes_total Engine write operations\n");
                sb.append("# TYPE polyglotdb_engine_writes_total counter\n");
                sb.append("polyglotdb_engine_writes_total{engine=\"").append(engineName).append("\"} ")
                    .append(stats.writes()).append("\n");

                sb.append("# HELP polyglotdb_engine_read_latency_ms Average engine read latency in ms\n");
                sb.append("# TYPE polyglotdb_engine_read_latency_ms gauge\n");
                sb.append("polyglotdb_engine_read_latency_ms{engine=\"").append(engineName).append("\"} ")
                    .append(stats.avgReadLatencyMs()).append("\n");

                sb.append("# HELP polyglotdb_engine_hit_ratio Engine cache hit ratio\n");
                sb.append("# TYPE polyglotdb_engine_hit_ratio gauge\n");
                sb.append("polyglotdb_engine_hit_ratio{engine=\"").append(engineName).append("\"} ")
                    .append(stats.hitRatio()).append("\n");
            }

            sb.append("# HELP polyglotdb_wal_hits_total WAL index hits for read-your-writes\n");
            sb.append("# TYPE polyglotdb_wal_hits_total counter\n");
            sb.append("polyglotdb_wal_hits_total ").append(profile.walHits()).append("\n");

            sb.append("# HELP polyglotdb_wal_hit_ratio WAL index hit ratio\n");
            sb.append("# TYPE polyglotdb_wal_hit_ratio gauge\n");
            sb.append("polyglotdb_wal_hit_ratio ").append(profile.walHitRatio()).append("\n");

            String response = sb.toString();
            exchange.sendResponseHeaders(200, response.getBytes().length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(response.getBytes());
            }
        }
    }
}
