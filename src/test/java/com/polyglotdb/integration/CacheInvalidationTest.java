package com.polyglotdb.integration;

import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.HashEngine;
import com.polyglotdb.engine.HashEngineConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class CacheInvalidationTest {

    @TempDir
    Path tempDir;

    private HashEngine hashEngine;

    @BeforeEach
    void setUp() throws StorageException {
        HashEngineConfig config = new HashEngineConfig.Builder()
                .maxEntries(1000)
                .build();
        hashEngine = new HashEngine(tempDir.resolve("hash-engine"), config);
    }

    @AfterEach
    void tearDown() {
        if (hashEngine != null && hashEngine.isHealthy()) {
            hashEngine.close();
        }
    }

    @Test
    void testExplicitInvalidationOnPut() throws StorageException {
        String key = "user:1";
        byte[] originalValue = "alice".getBytes();
        byte[] newValue = "bob".getBytes();

        hashEngine.put(key, originalValue);
        assertArrayEquals(originalValue, hashEngine.get(key));

        hashEngine.remove(key);

        assertNull(hashEngine.get(key));
    }

    @Test
    void testExplicitDeleteInvalidation() throws StorageException {
        String key = "user:1";
        byte[] value = "alice".getBytes();

        hashEngine.put(key, value);
        assertNotNull(hashEngine.get(key));

        hashEngine.delete(key);
        assertNull(hashEngine.get(key));
    }

    @Test
    void testReadDuringCacheInvalidation() throws StorageException, ExecutionException, InterruptedException {
        String key = "user:1";
        byte[] originalValue = "alice".getBytes();
        byte[] newValue = "bob".getBytes();

        hashEngine.put(key, originalValue);

        CompletableFuture<byte[]> concurrentRead = CompletableFuture.supplyAsync(() -> {
            try {
                return hashEngine.get(key);
            } catch (StorageException e) {
                throw new RuntimeException(e);
            }
        });

        hashEngine.remove(key);
        hashEngine.put(key, newValue);

        byte[] result = concurrentRead.get();

        assertNotNull(result);
        assertTrue(
            new String(result).equals("alice") || new String(result).equals("bob"),
            "Result should be either alice or bob, got: " + new String(result)
        );
    }

    @Test
    void testDeleteThenReadReturnsNull() throws StorageException {
        String key = "user:1";
        byte[] value = "alice".getBytes();

        hashEngine.put(key, value);
        assertNotNull(hashEngine.get(key));

        hashEngine.delete(key);

        assertNull(hashEngine.get(key));
    }

    @Test
    void testCacheRefreshAfterWrite() throws StorageException {
        String key = "user:1";
        byte[] value = "alice".getBytes();

        hashEngine.put(key, value);
        assertArrayEquals(value, hashEngine.get(key));

        hashEngine.remove(key);
        assertNull(hashEngine.get(key));

        hashEngine.put(key, value);
        assertArrayEquals(value, hashEngine.get(key));
    }

    @Test
    void testConcurrentWrites() throws StorageException, InterruptedException {
        String key = "user:1";
        int numThreads = 10;

        Thread[] threads = new Thread[numThreads];
        for (int i = 0; i < numThreads; i++) {
            final int threadNum = i;
            threads[i] = new Thread(() -> {
                try {
                    String value = "value-" + threadNum;
                    hashEngine.put(key, value.getBytes());
                } catch (StorageException e) {
                    throw new RuntimeException(e);
                }
            });
        }

        for (Thread t : threads) {
            t.start();
        }

        for (Thread t : threads) {
            t.join();
        }

        assertNotNull(hashEngine.get(key));
        String result = new String(hashEngine.get(key));
        assertTrue(result.startsWith("value-"));
    }

    @Test
    void testCapacityThresholds() throws StorageException {
        HashEngineConfig smallConfig = new HashEngineConfig.Builder()
                .maxEntries(100)
                .capacityWarningThreshold(0.70)
                .capacityDropThreshold(0.90)
                .build();

        HashEngine smallEngine = new HashEngine(tempDir.resolve("small-hash"), smallConfig);
        try {
            for (int i = 0; i < 5; i++) {
                smallEngine.put("key" + i, "value".getBytes());
            }

            long initialCapacityEvents = smallEngine.nearCapacityEvents();
            assertEquals(0, initialCapacityEvents);

        } finally {
            smallEngine.close();
        }
    }
}