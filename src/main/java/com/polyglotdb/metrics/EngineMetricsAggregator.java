package com.polyglotdb.metrics;

import com.polyglotdb.KVStore;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.core.StorageEngine;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Aggregated observability snapshot that covers engines, the WAL bus,
 * and replication (when present). This is the canonical surface used by
 * the Prometheus exporter — accessing the underlying fields directly is
 * reserved for tests.
 *
 * <p>The class is structured so that adding a new metric does not
 * require reorganising the call sites: callers add a new
 * {@link Metric} entry to {@link #collect(KVStore)} and the exporter
 * picks it up via {@link #buildTextFormat()}.
 */
public final class EngineMetricsAggregator {

    private final java.util.List<Metric> metrics;

    private EngineMetricsAggregator(java.util.List<Metric> metrics) {
        this.metrics = metrics;
    }

    /** A single (name, value, optional labels) entry. */
    public static final class Metric {
        public final String name;
        public final double value;
        public final Map<String, String> labels;

        public Metric(String name, double value) {
            this(name, value, java.util.Collections.emptyMap());
        }

        public Metric(String name, double value, Map<String, String> labels) {
            this.name = name;
            this.value = value;
            this.labels = new LinkedHashMap<>(labels);
        }
    }

    /** Build a snapshot at the current moment. Caller may be any thread. */
    public static EngineMetricsAggregator collect(KVStore store) {
        java.util.List<Metric> ms = new java.util.ArrayList<>();
        if (store == null) {
            return new EngineMetricsAggregator(ms);
        }
        // Engines - every engine exposed
        try {
            var pm = store.getMetrics();
            ms.add(new Metric("polyglotdb_engine_reads_total",
                pm.readCount(), Map.of("engine", "primary")));
            ms.add(new Metric("polyglotdb_engine_writes_total",
                pm.writeCount(), Map.of("engine", "primary")));
            ms.add(new Metric("polyglotdb_engine_deletes_total",
                pm.deleteCount(), Map.of("engine", "primary")));
            ms.add(new Metric("polyglotdb_engine_read_latency_ms",
                pm.avgReadLatencyMs(), Map.of("engine", "primary")));
            ms.add(new Metric("polyglotdb_engine_write_latency_ms",
                pm.avgWriteLatencyMs(), Map.of("engine", "primary")));
        } catch (Exception ignored) {
            // Engine may be closed (e.g. teardown); skip.
        }

        // Workload profile - read/write/delete mix + WAL hit ratio
        try {
            var profile = store.getWorkloadProfile();
            ms.add(new Metric("polyglotdb_workload_read_ratio",
                profile.readRatio()));
            ms.add(new Metric("polyglotdb_workload_write_ratio",
                profile.writeRatio()));
            ms.add(new Metric("polyglotdb_workload_delete_ratio",
                profile.deleteRatio()));
            ms.add(new Metric("polyglotdb_workload_wal_hit_ratio",
                profile.walHitRatio()));
            ms.add(new Metric("polyglotdb_workload_total_ops",
                profile.totalOps()));
        } catch (Exception ignored) { /* skip */ }

        // WAL bus listener count = #: active subscribe streams (rough)
        try {
            WALAppendBus bus = store.getWalAppendBus();
            ms.add(new Metric("polyglotdb_wal_bus_listener_count",
                bus.listenerCount()));
        } catch (Exception ignored) { /* skip */ }

        // WAL monotonic sequence
        try {
            ms.add(new Metric("polyglotdb_wal_local_applied_seq",
                store.getWal().getCurrentSequence()));
        } catch (Exception ignored) { /* skip */ }

        // Replication lag (when running replicated or hybrid)
        try {
            var rm = store.getReplicationManager();
            if (rm instanceof com.polyglotdb.replication.ReplicationManagerImpl impl) {
                try {
                    long latest = impl.getLatestLocalSeq();
                    ms.add(new Metric("polyglotdb_replication_local_seq", latest));
                } catch (Exception ignored) { /* skip */ }
            }
        } catch (Exception ignored) { /* skip */ }

        return new EngineMetricsAggregator(ms);
    }

    /** Render as Prometheus-text exposition format. */
    public String buildTextFormat() {
        StringBuilder sb = new StringBuilder();
        // Group metrics by name for readability in /metrics output
        Map<String, java.util.List<Metric>> byName = new LinkedHashMap<>();
        for (Metric m : metrics) {
            byName.computeIfAbsent(m.name, k -> new java.util.ArrayList<>()).add(m);
        }
        for (var e : byName.entrySet()) {
            sb.append("# HELP ").append(e.getKey()).append(" ").append("polyglotdb metric\n");
            sb.append("# TYPE ").append(e.getKey()).append(" gauge\n");
            for (Metric m : e.getValue()) {
                sb.append(m.name);
                if (!m.labels.isEmpty()) {
                    sb.append('{');
                    int i = 0;
                    for (var lbl : m.labels.entrySet()) {
                        if (i++ > 0) sb.append(',');
                        sb.append(lbl.getKey()).append("=\"").append(lbl.getValue()).append('"');
                    }
                    sb.append('}');
                }
                sb.append(' ').append(m.value).append('\n');
            }
        }
        return sb.toString();
    }

    public java.util.List<Metric> metrics() {
        return metrics;
    }
}
