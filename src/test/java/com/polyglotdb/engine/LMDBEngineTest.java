package com.polyglotdb.engine;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link LMDBEngine}.
 *
 * <p>These tests verify the basic CRUD operations and lifecycle
 * of the LMDB storage engine. The tests are similar to RocksDBEngineTest
 * to ensure both engines have consistent behavior (important for
 * our multi-engine replication strategy).
 *
 * <p>Each test gets its own temp directory for isolation.
 *
 * <p><b>Note:</b> These tests are disabled by default because lmdbjava
 * requires native library loading which may fail on some platforms
 * (e.g., Windows) due to missing or incompatible native dependencies.
 * Enable manually when testing on a supported platform.
 */
@Disabled("lmdbjava native library initialization fails on this platform")
class LMDBEngineTest {

    /**
     * LMDB requires its own directory with write permissions.
     * Each test gets a fresh directory via @TempDir.
     */
    @TempDir
    Path tempDir;

    /**
     * The engine instance under test.
     * Initialized fresh before each test.
     */
    private LMDBEngine engine;

    /**
     * Opens a fresh LMDB engine before each test.
     */
    @BeforeEach
    void setUp() {
        // Create engine in a subdirectory to avoid conflicts with other tests
        engine = new LMDBEngine(tempDir.resolve("lmdb"));
    }

    /**
     * Closes the engine after each test.
     * If the test already closed it, this is a no-op (idempotent).
     */
    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) {
            engine.close();
        }
    }

    /**
     * Verify that a value stored with put() can be retrieved with get().
     */
    @Test
    void testPutAndGet() {
        // Given - a key-value pair
        String key = "test-key";
        byte[] value = "test-value".getBytes();

        // When - put then get
        engine.put(key, value);
        byte[] retrieved = engine.get(key);

        // Then - value matches
        assertNotNull(retrieved);
        assertArrayEquals(value, retrieved);
    }

    /**
     * Verify that get() returns null for a non-existent key.
     * This tests the "key not found" path, not just empty value.
     */
    @Test
    void testGetNonExistentKey() {
        // When - get a key that was never inserted
        byte[] result = engine.get("non-existent-key");

        // Then - returns null, not exception
        assertNull(result);
    }

    /**
     * Verify that delete() removes the key-value pair.
     * After delete, get() should return null.
     */
    @Test
    void testDelete() {
        // Given - a key-value pair
        String key = "delete-me";
        byte[] value = "delete-me-value".getBytes();
        engine.put(key, value);
        assertNotNull(engine.get(key)); // verify it was stored

        // When - delete the key
        engine.delete(key);

        // Then - get returns null
        assertNull(engine.get(key));
    }

    /**
     * Verify that delete on a non-existent key does not throw.
     * LMDB's delete() returns false but doesn't throw for missing keys.
     */
    @Test
    void testDeleteNonExistentKey() {
        // When/Then - deleting a key that never existed should not throw
        assertDoesNotThrow(() -> engine.delete("never-existed"));
    }

    /**
     * Verify that put() overwrites an existing key's value.
     * The second put should replace the first value.
     */
    @Test
    void testOverwrite() {
        // Given - first value
        String key = "key";
        byte[] value1 = "first-value".getBytes();
        byte[] value2 = "second-value".getBytes();

        // When - put twice with different values
        engine.put(key, value1);
        engine.put(key, value2);

        // Then - second value is returned
        byte[] retrieved = engine.get(key);
        assertArrayEquals(value2, retrieved);
    }

    /**
     * Verify that multiple different keys can coexist.
     * Tests that the engine handles multiple distinct keys properly.
     */
    @Test
    void testMultipleKeys() {
        // Given - 100 distinct key-value pairs
        int keyCount = 100;

        // When - insert all keys
        for (int i = 0; i < keyCount; i++) {
            String key = "key-" + i;
            String value = "value-" + i;
            engine.put(key, value.getBytes());
        }

        // Then - verify all can be retrieved
        for (int i = 0; i < keyCount; i++) {
            String key = "key-" + i;
            String expectedValue = "value-" + i;
            byte[] actualValue = engine.get(key);
            assertNotNull(actualValue, "Key " + key + " should exist");
            assertEquals(expectedValue, new String(actualValue));
        }
    }

    /**
     * Verify that getType() returns B_TREE for LMDB.
     */
    @Test
    void testEngineType() {
        assertEquals(EngineType.B_TREE, engine.getType());
    }

    /**
     * Verify that metrics are tracked correctly.
     * After some operations, metrics should reflect those counts.
     */
    @Test
    void testMetrics() {
        // Given - some operations
        engine.put("key1", "value1".getBytes());
        engine.get("key1"); // 1 read
        engine.get("non-existent"); // 1 more read
        engine.delete("key1"); // 1 delete

        // When - get metrics
        EngineMetrics metrics = engine.getMetrics();

        // Then - counts should be correct
        assertEquals(2, metrics.readCount(), "Should have 2 reads");
        assertEquals(1, metrics.writeCount(), "Should have 1 write");
        assertEquals(1, metrics.deleteCount(), "Should have 1 delete");
        assertTrue(metrics.avgReadLatencyMs() >= 0, "Read latency should be non-negative");
        assertTrue(metrics.avgWriteLatencyMs() >= 0, "Write latency should be non-negative");
    }

    /**
     * Verify that isHealthy() returns true for an open engine.
     */
    @Test
    void testIsHealthyWhenOpen() {
        assertTrue(engine.isHealthy());
    }

    /**
     * Verify that isHealthy() returns false after close.
     */
    @Test
    void testIsHealthyAfterClose() {
        engine.close();
        assertFalse(engine.isHealthy());
    }

    /**
     * Verify that operations throw StorageException after close.
     * Once closed, the engine should not accept new operations.
     */
    @Test
    void testOperationsAfterClose() {
        engine.close();

        // put() should throw
        assertThrows(StorageException.class, () ->
                engine.put("key", "value".getBytes()));

        // get() should throw
        assertThrows(StorageException.class, () ->
                engine.get("key"));

        // delete() should throw
        assertThrows(StorageException.class, () ->
                engine.delete("key"));
    }

    /**
     * Verify that close() is idempotent - calling twice doesn't throw.
     */
    @Test
    void testDoubleClose() {
        // First close - should succeed
        engine.close();

        // Second close - should also succeed (idempotent)
        assertDoesNotThrow(() -> engine.close());
    }

    /**
     * Verify that empty values can be stored and retrieved.
     * Empty byte arrays are valid values (different from null).
     */
    @Test
    void testEmptyValue() {
        String key = "empty-key";
        byte[] emptyValue = new byte[0];

        engine.put(key, emptyValue);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertEquals(0, retrieved.length);
        assertArrayEquals(emptyValue, retrieved);
    }

    /**
     * Verify that binary values (non-UTF8) are stored correctly.
     * Since we store raw bytes, any binary data should round-trip.
     */
    @Test
    void testBinaryValue() {
        String key = "binary-key";
        // Create a byte array with various byte values (including 0x00, 0xFF)
        byte[] binaryValue = new byte[256];
        for (int i = 0; i < 256; i++) {
            binaryValue[i] = (byte) i;
        }

        engine.put(key, binaryValue);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertEquals(256, retrieved.length);
        assertArrayEquals(binaryValue, retrieved);
    }

    /**
     * Verify that large values (1MB) can be stored and retrieved.
     * Tests the engine's behavior with larger data sizes.
     */
    @Test
    void testLargeValue() {
        String key = "large-key";
        byte[] largeValue = new byte[1024 * 1024]; // 1 MB
        largeValue[0] = 42; // first byte
        largeValue[largeValue.length - 1] = 99; // last byte

        engine.put(key, largeValue);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertEquals(1024 * 1024, retrieved.length);
        assertEquals(42, retrieved[0]);
        assertEquals(99, retrieved[retrieved.length - 1]);
    }

    /**
     * Verify that a Unicode key survives serialization.
     * Our interface uses String keys with UTF-8 encoding.
     */
    @Test
    void testUnicodeKey() {
        String key = "ключ-키"; // Mix of Cyrillic, Korean
        byte[] value = "value".getBytes();

        engine.put(key, value);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertArrayEquals(value, retrieved);
    }

    /**
     * Verify data survives engine restart (persistence test).
     * Close and reopen the engine - data should still be there.
     */
    @Test
    void testPersistenceAcrossRestart() {
        // Given - some data
        engine.put("key1", "value1".getBytes());
        engine.put("key2", "value2".getBytes());

        // When - close and reopen
        engine.close();
        engine = new LMDBEngine(tempDir.resolve("lmdb"));

        // Then - data should persist
        assertArrayEquals("value1".getBytes(), engine.get("key1"));
        assertArrayEquals("value2".getBytes(), engine.get("key2"));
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