package com.polyglotdb.metrics;

import com.polyglotdb.KVStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase-5c systematic sweep: exercises {@code MetricsServer} end-to-end
 * through the KVStore metricsPort path. Ensures the Prometheus HTTP
 * endpoint reflects live engine counters and returns well-formed text.
 */
class MetricsServerE2ETest {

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

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    void metricsEndpointReflectsLiveCounters() throws Exception {
        int port = findFreePort();
        store = new KVStore(tempDir, false, port);

        store.put("a", "1".getBytes(StandardCharsets.UTF_8));
        store.put("b", "2".getBytes(StandardCharsets.UTF_8));
        store.get("a");

        HttpURLConnection conn = (HttpURLConnection)
            new URL("http://127.0.0.1:" + port + "/metrics").openConnection();
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        assertEquals(200, conn.getResponseCode(), "GET /metrics returns 200");

        StringBuilder sb = new StringBuilder();
        try (BufferedReader r = new BufferedReader(
                new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                sb.append(line).append('\n');
            }
        }
        conn.disconnect();

        String body = sb.toString();
        assertTrue(body.contains("polyglotdb_writes_total 2"), "write counter exposed, got:\n" + body);
        assertTrue(body.contains("polyglotdb_reads_total"), "read counter exposed");
        assertTrue(body.contains("# TYPE polyglotdb_writes_total counter"),
            "counter TYPE line rendered");
    }

    @Test
    void nonGetMethodIsRejected() throws Exception {
        int port = findFreePort();
        store = new KVStore(tempDir, false, port);

        HttpURLConnection conn = (HttpURLConnection)
            new URL("http://127.0.0.1:" + port + "/metrics").openConnection();
        conn.setRequestMethod("POST");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        int code = conn.getResponseCode();
        conn.disconnect();
        assertEquals(405, code, "non-GET rejected with 405");
    }
}