package com.polyglotdb.engine;

import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class HashEngineTest {

    @TempDir
    Path tempDir;

    private HashEngine engine;
    private HashEngineConfig config;

    @BeforeEach
    void setUp() {
        config = new HashEngineConfig.Builder()
                .maxEntries(1000)
                .capacityWarningThreshold(0.90)
                .capacityDropThreshold(0.99)
                .build();
        engine = new HashEngine(tempDir.resolve("hash-engine"), config);
    }

    @AfterEach
    void tearDown() {
        if (engine != null && engine.isHealthy()) {
            engine.close();
        }
    }

    @Test
    void testPutGetDelete() throws StorageException {
        String key = "test-key";
        byte[] value = "test-value".getBytes();

        engine.put(key, value);
        byte[] retrieved = engine.get(key);

        assertNotNull(retrieved);
        assertArrayEquals(value, retrieved);

        engine.delete(key);
        byte[] deleted = engine.get(key);

        assertNull(deleted);
    }

    @Test
    void testPutOverwritesExistingValue() throws StorageException {
        String key = "test-key";
        byte[] value1 = "value1".getBytes();
        byte[] value2 = "value2".getBytes();

        engine.put(key, value1);
        assertArrayEquals(value1, engine.get(key));

        engine.put(key, value2);
        assertArrayEquals(value2, engine.get(key));
    }

    @Test
    void testDeleteNonExistentKey() throws StorageException {
        engine.delete("non-existent");
        assertNull(engine.get("non-existent"));
    }

    @Test
    void testApplyBatch() throws StorageException {
        List<WALEntry> batch = List.of(
                new WALEntry(1, OperationType.PUT, "key1", "value1".getBytes(), System.nanoTime()),
                new WALEntry(2, OperationType.PUT, "key2", "value2".getBytes(), System.nanoTime()),
                new WALEntry(3, OperationType.DELETE, "key3", new byte[0], System.nanoTime())
        );

        engine.applyBatch(batch);

        assertArrayEquals("value1".getBytes(), engine.get("key1"));
        assertArrayEquals("value2".getBytes(), engine.get("key2"));
        assertNull(engine.get("key3"));
    }

    @Test
    void testGetType() {
        assertEquals(EngineType.HASH_TABLE, engine.getType());
    }

    @Test
    void testGetMetrics() throws StorageException {
        engine.put("key1", "value1".getBytes());
        engine.get("key1");
        engine.get("non-existent");

        var metrics = engine.getMetrics();

        assertEquals(2, metrics.readCount());
        assertEquals(1, metrics.writeCount());
        assertTrue(metrics.avgReadLatencyMs() >= 0);
        assertTrue(metrics.avgWriteLatencyMs() >= 0);
    }

    @Test
    void testRemove() throws StorageException {
        engine.put("key1", "value1".getBytes());
        assertNotNull(engine.get("key1"));

        engine.remove("key1");
        assertNull(engine.get("key1"));
    }

    @Test
    void testRemoveDoesNotCountAsDelete() throws StorageException {
        engine.put("key1", "value1".getBytes());
        engine.remove("key1");

        var metrics = engine.getMetrics();
        assertEquals(0, metrics.deleteCount());
    }

    @Test
    void testDeleteCountsAsDelete() throws StorageException {
        engine.put("key1", "value1".getBytes());
        engine.delete("key1");

        var metrics = engine.getMetrics();
        assertEquals(1, metrics.deleteCount());
    }

    @Test
    void testFlush() throws StorageException {
        engine.put("key1", "value1".getBytes());
        assertDoesNotThrow(() -> engine.flush());
    }

    @Test
    void testCloseIsIdempotent() throws StorageException {
        engine.close();
        engine.close();
    }

    @Test
    void testOperationsAfterClose() {
        engine.close();

        assertThrows(StorageException.class, () -> engine.put("key", "value".getBytes()));
        assertThrows(StorageException.class, () -> engine.get("key"));
        assertThrows(StorageException.class, () -> engine.delete("key"));
    }

    @Test
    void testSize() throws StorageException {
        assertEquals(0, engine.size());

        engine.put("key1", "value1".getBytes());
        assertEquals(1, engine.size());

        engine.put("key2", "value2".getBytes());
        assertEquals(2, engine.size());

        engine.delete("key1");
        assertEquals(1, engine.size());
    }

    @Test
    void testPersistence() throws StorageException {
        engine.put("key1", "value1".getBytes());
        engine.put("key2", "value2".getBytes());
        engine.close();

        HashEngine recovered = new HashEngine(tempDir.resolve("hash-engine"), config);
        try {
            assertArrayEquals("value1".getBytes(), recovered.get("key1"));
            assertArrayEquals("value2".getBytes(), recovered.get("key2"));
        } finally {
            recovered.close();
        }
    }

    // Test 1: Defensive copy on put
@Test
void testValueIsDefensivelyCopied() throws StorageException {
    byte[] value = "original".getBytes();
    engine.put("key1", value);
    
    // Mutate original array
    value[0] = 'X';
    
    // Stored value should be unchanged
    assertArrayEquals("original".getBytes(), engine.get("key1"));
}

// Test 2: Concurrent writes same key
@Test
void testConcurrentWritesSameKey() throws Exception {
    int threads = 10;
    CountDownLatch latch = new CountDownLatch(threads);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    
    for (int i = 0; i < threads; i++) {
        final int id = i;
        pool.submit(() -> {
            try {
                engine.put("shared-key", 
                    ("value-" + id).getBytes());
            } catch (StorageException e) {
                fail("Concurrent write failed: " + e);
            } finally {
                latch.countDown();
            }
        });
    }
    
    latch.await(5, TimeUnit.SECONDS);
    pool.shutdown();
    
    // Key must exist with some valid value
    byte[] result = engine.get("shared-key");
    assertNotNull(result);
    assertTrue(new String(result).startsWith("value-"));
}

// Test 3: Capacity warning threshold
@Test
void testCapacityWarningAtThreshold() throws StorageException {
    // Fill to 90% of 1000 entries
    for (int i = 0; i < 900; i++) {
        engine.put("key-" + i, "value".getBytes());
    }
    
    // Should still accept writes
    assertDoesNotThrow(() -> 
        engine.put("key-900", "value".getBytes()));
    
    // Verify size
    assertTrue(engine.size() >= 900);
}

// Test 4: Near capacity drop
@Test
void testCapacityDropAt99Percent() throws StorageException {
    // Fill to 99% of 1000 entries (i.e., 990 entries)
    for (int i = 0; i < 990; i++) {
        engine.put("key-" + i, "value".getBytes());
    }

    // At 99% (990/1000), the 991st put should throw StorageException
    StorageException ex = assertThrows(StorageException.class, () ->
        engine.put("overflow-key", "value".getBytes()));
    assertTrue(ex.getMessage().contains("capacity"));
}

// Test 5: isHealthy after close
@Test
void testIsHealthyAfterClose() throws StorageException {
    assertTrue(engine.isHealthy());
    engine.close();
    assertFalse(engine.isHealthy());
}

// Test 6: applyBatch with mixed PUT and DELETE
@Test
void testApplyBatchDeleteOverwritesPut() throws StorageException {
    // Pre-existing key
    engine.put("key1", "old-value".getBytes());
    
    // Batch: PUT then DELETE same key
    List<WALEntry> batch = List.of(
        new WALEntry(1, OperationType.PUT, 
            "key1", "new-value".getBytes(), System.nanoTime()),
        new WALEntry(2, OperationType.DELETE, 
            "key1", new byte[0], System.nanoTime())
    );
    
    engine.applyBatch(batch);
    
    // DELETE is last, so key should be gone
    assertNull(engine.get("key1"));
}

    
}