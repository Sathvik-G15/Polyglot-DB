package com.polyglotdb.engine;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link RocksDBEngine}.
 *
 * <p>Each test gets its own {@code @TempDir} so RocksDB files
 * are fully isolated - no test can affect another.
 *
 * <p>Test lifecycle:
 * <pre>
 *   @BeforeEach → open engine
 *   @Test       → run test
 *   @AfterEach  → close engine if still open
 * </pre>
 */
class RocksDBEngineTest {

    private RocksDBEngine engine;

    @TempDir
    Path tempDir;

    /**
     * Opens a fresh RocksDB engine before each test.
     */
    @BeforeEach
    void setUp() {
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
    }

    /**
     * Closes the engine after each test if it is still open.
     * Guards against double-close when a test explicitly calls close().
     */
    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) {
            engine.close();
        }
    }

    /**
     * Verify that a value written with put() can be read back with get().
     */
    @Test
    void testPutAndGet() {
        String key = "test-key";
        byte[] value = "test-value".getBytes();

        engine.put(key, value);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertArrayEquals(value, retrieved);
    }

    /**
     * Verify that get() returns null for a key that was never written.
     */
    @Test
    void testGetNonExistentKey() {
        byte[] result = engine.get("non-existent");

        assertNull(result);
    }

    /**
     * Verify that delete() removes the key so subsequent get() returns null.
     */
    @Test
    void testDelete() {
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        engine.put(key, value);

        engine.delete(key);
        byte[] retrieved = engine.get(key);

        assertNull(retrieved);
    }

    /**
     * Verify that a second put() on the same key overwrites the first value.
     */
    @Test
    void testOverwrite() {
        String key = "test-key";
        byte[] value1 = "value1".getBytes();
        byte[] value2 = "value2".getBytes();

        engine.put(key, value1);
        engine.put(key, value2);
        byte[] retrieved = engine.get(key);

        assertArrayEquals(value2, retrieved);
    }

    /**
     * Verify that the engine reports itself as LSM_TREE type.
     */
    @Test
    void testEngineType() {
        assertEquals(EngineType.LSM_TREE, engine.getType());
    }

    /**
     * Verify that metrics correctly count reads, writes, and deletes,
     * and that latency values are non-negative.
     */
    @Test
    void testMetrics() {
        engine.put("key1", "value1".getBytes());
        engine.get("key1");
        engine.delete("key1");

        EngineMetrics metrics = engine.getMetrics();

        assertEquals(1, metrics.writeCount());
        assertEquals(1, metrics.readCount());
        assertEquals(1, metrics.deleteCount());
        assertTrue(metrics.avgWriteLatencyMs() >= 0);
        assertTrue(metrics.avgReadLatencyMs() >= 0);
        assertTrue(metrics.avgDeleteLatencyMs() >= 0);
    }

    /**
     * Verify isHealthy() returns true when open and false after close().
     */
    @Test
    void testIsHealthy() {
        assertTrue(engine.isHealthy());

        engine.close();

        assertFalse(engine.isHealthy());
    }

    /**
     * Verify that put() throws StorageException after the engine is closed.
     */
    @Test
    void testOperationAfterClose() {
        engine.close();

        assertThrows(StorageException.class, () ->
            engine.put("key", "value".getBytes())
        );
    }

    /**
     * Verify that 100 keys can be written and all read back correctly.
     * Also checks boundaries: key-0, key-99, and one key outside the range.
     */
    @Test
    void testMultipleKeys() {
        int keyCount = 100;

        for (int i = 0; i < keyCount; i++) {
            engine.put("key-" + i, ("value-" + i).getBytes());
        }

        for (int i = 0; i < keyCount; i++) {
            byte[] actual = engine.get("key-" + i);
            assertNotNull(actual);
            assertEquals("value-" + i, new String(actual));
        }

        // Boundary checks
        assertArrayEquals("value-0".getBytes(), engine.get("key-0"));
        assertArrayEquals("value-99".getBytes(), engine.get("key-99"));
        assertNull(engine.get("key-100"));
    }

    /**
     * Verify that an empty byte array can be stored and retrieved.
     */
    @Test
    void testEmptyValue() {
        engine.put("key", new byte[0]);
        byte[] result = engine.get("key");

        assertNotNull(result);
        assertEquals(0, result.length);
    }

    /**
     * Verify that a 1MB value round-trips correctly.
     * Checks first and last byte to confirm no truncation.
     */
    @Test
    void testLargeValue() {
        byte[] largeValue = new byte[1024 * 1024];
        largeValue[0] = 42;
        largeValue[largeValue.length - 1] = 99;

        engine.put("large-key", largeValue);
        byte[] result = engine.get("large-key");

        assertNotNull(result);
        assertEquals(1024 * 1024, result.length);
        assertEquals(42, result[0]);
        assertEquals(99, result[result.length - 1]);
    }

    /**
     * Verify that deleting a key that does not exist does not throw.
     */
    @Test
    void testDeleteNonExistentKey() {
        assertDoesNotThrow(() -> engine.delete("does-not-exist"));
    }

    /**
     * Verify that Unicode keys are handled correctly using UTF-8 encoding.
     */
    @Test
    void testUnicodeKey() {
        String unicodeKey = "키-유니코드-テスト";
        byte[] value = "unicode-value".getBytes();

        engine.put(unicodeKey, value);
        byte[] result = engine.get(unicodeKey);

        assertArrayEquals(value, result);
    }

    /**
     * Verify that the engine is thread-safe under concurrent access.
     * Multiple threads writing and reading simultaneously should not corrupt data.
     */
    @Test
    void testConcurrentAccess() throws InterruptedException {
        int threadCount = 10;
        int keysPerThread = 100;
        Thread[] threads = new Thread[threadCount];
        Exception[] exceptions = new Exception[threadCount];

        for (int t = 0; t < threadCount; t++) {
            final int threadNum = t;
            threads[t] = new Thread(() -> {
                try {
                    for (int i = 0; i < keysPerThread; i++) {
                        String key = "concurrent-key-" + threadNum + "-" + i;
                        String value = "value-" + threadNum + "-" + i;
                        engine.put(key, value.getBytes());
                    }
                    for (int i = 0; i < keysPerThread; i++) {
                        String key = "concurrent-key-" + threadNum + "-" + i;
                        String expectedValue = "value-" + threadNum + "-" + i;
                        byte[] retrieved = engine.get(key);
                        assertArrayEquals(expectedValue.getBytes(), retrieved,
                                "Thread " + threadNum + " key " + i + " should match");
                    }
                } catch (Exception e) {
                    exceptions[threadNum] = e;
                }
            });
        }

        for (Thread thread : threads) {
            thread.start();
        }

        for (Thread thread : threads) {
            thread.join(10000);
        }

        for (Exception e : exceptions) {
            assertNull(e, "No thread should throw an exception");
        }
    }
}