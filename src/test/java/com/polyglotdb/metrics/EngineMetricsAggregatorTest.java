package com.polyglotdb.metrics;

import com.polyglotdb.KVStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase-5c systematic sweep: the metrics component
 * ({@link EngineMetricsAggregator}) had no test coverage. Verifies the
 * Prometheus exposition surface reflects live engine counters, workload
 * profile, WAL bus listeners and sequence, and renders well-formed text.
 */
class EngineMetricsAggregatorTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @AfterEach
    void tearDown() {
        if (store != null) {
            store.close();
            store = null;
        }
    }

    private Map<String, List<EngineMetricsAggregator.Metric>> collect() {
        store = new KVStore(tempDir);
        EngineMetricsAggregator agg = EngineMetricsAggregator.collect(store);
        return agg.metrics().stream().collect(Collectors.groupingBy(m -> m.name));
    }

    @Test
    void engineCountersReflectLiveActivity() {
        store = new KVStore(tempDir);
        store.put("a", "1".getBytes(StandardCharsets.UTF_8));
        store.put("b", "2".getBytes(StandardCharsets.UTF_8));
        store.get("a");
        store.get("missing");
        store.delete("b");

        EngineMetricsAggregator agg = EngineMetricsAggregator.collect(store);
        Map<String, List<EngineMetricsAggregator.Metric>> byName =
            agg.metrics().stream().collect(Collectors.groupingBy(m -> m.name));

        EngineMetricsAggregator.Metric writes = byName.get("polyglotdb_engine_writes_total").get(0);
        assertEquals(2.0, writes.value, "two puts observed by engine counters");
        assertEquals("primary", writes.labels.get("engine"));

        EngineMetricsAggregator.Metric reads = byName.get("polyglotdb_engine_reads_total").get(0);
        assertTrue(reads.value >= 2.0, "at least two gets observed, got " + reads.value);

        EngineMetricsAggregator.Metric deletes = byName.get("polyglotdb_engine_deletes_total").get(0);
        assertEquals(1.0, deletes.value, "one delete observed");
    }

    @Test
    void workloadProfileMetricsPresent() {
        Map<String, List<EngineMetricsAggregator.Metric>> byName = collect();
        assertNotNull(byName.get("polyglotdb_workload_read_ratio"));
        assertNotNull(byName.get("polyglotdb_workload_write_ratio"));
        assertNotNull(byName.get("polyglotdb_workload_delete_ratio"));
        assertNotNull(byName.get("polyglotdb_workload_total_ops"));
        assertTrue(byName.get("polyglotdb_workload_total_ops").get(0).value >= 0.0);
    }

    @Test
    void walMetricsAndBusListenerCountPresent() {
        Map<String, List<EngineMetricsAggregator.Metric>> byName = collect();
        assertNotNull(byName.get("polyglotdb_wal_bus_listener_count"));
        assertNotNull(byName.get("polyglotdb_wal_local_applied_seq"));
        assertTrue(byName.get("polyglotdb_wal_local_applied_seq").get(0).value >= 0.0);
    }

    @Test
    void textFormatIsWellFormedAndIncludesMetric() {
        store = new KVStore(tempDir);
        store.put("k", "v".getBytes(StandardCharsets.UTF_8));
        String text = EngineMetricsAggregator.collect(store).buildTextFormat();

        assertTrue(text.contains("# HELP polyglotdb_engine_writes_total polyglotdb metric\n"),
            "HELP line rendered");
        assertTrue(text.contains("# TYPE polyglotdb_engine_writes_total gauge\n"),
            "TYPE gauge line rendered");
        assertTrue(text.contains("polyglotdb_engine_writes_total{engine=\"primary\"} 1"),
            "metric line with label rendered");
    }

    @Test
    void nullStoreYieldsEmptySnapshot() {
        EngineMetricsAggregator agg = EngineMetricsAggregator.collect(null);
        assertTrue(agg.metrics().isEmpty(), "null store produces no metrics");
        assertEquals("", agg.buildTextFormat(), "empty exposition for null store");
    }

    @Test
    void closedStoreIsTolerated() {
        store = new KVStore(tempDir);
        store.put("k", "v".getBytes(StandardCharsets.UTF_8));
        store.close();
        store = null;

        // Reopen fresh, close, then collect on a closed store must not throw.
        KVStore closed = new KVStore(tempDir);
        closed.close();
        EngineMetricsAggregator agg = EngineMetricsAggregator.collect(closed);
        // No exception above; the snapshot may be empty or partial.
        assertNotNull(agg);
    }
}