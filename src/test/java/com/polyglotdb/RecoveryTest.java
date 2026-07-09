package com.polyglotdb;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for KVStore recovery after close/reopen.
 * 
 * <p>Recovery tests use two-store pattern:
 * <ol>
 *   <li>Store1: put data, close()</li>
 *   <li>Store2: reopen same dataDir</li>
 *   <li>Verify data intact</li>
 * </ol>
 */
class RecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void recoveryAfterCleanShutdown() throws Exception {
        KVStore store1 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        store1.put("key1", "value1".getBytes());
        store1.put("key2", "value2".getBytes());
        store1.put("key3", "value3".getBytes());
        store1.close();

        KVStore store2 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        try {
            assertArrayEquals("value1".getBytes(), store2.get("key1"));
            assertArrayEquals("value2".getBytes(), store2.get("key2"));
            assertArrayEquals("value3".getBytes(), store2.get("key3"));
            assertTrue(store2.getWorkloadProfile().totalOps() >= 3);
        } finally {
            store2.close();
        }
    }

    @Test
    void recoveryPreservesDeleteTombstones() throws Exception {
        KVStore store1 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        store1.put("key1", "value1".getBytes());
        store1.put("key2", "value2".getBytes());
        store1.delete("key1");
        store1.close();

        KVStore store2 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        try {
            assertNull(store2.get("key1"));
            assertFalse(store2.exists("key1"));
            assertArrayEquals("value2".getBytes(), store2.get("key2"));
        } finally {
            store2.close();
        }
    }

    @Test
    void recoveryWithPartialWAL() throws Exception {
        KVStore store1 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        for (int i = 0; i < 5; i++) {
            store1.put("key" + i, ("value" + i).getBytes());
        }
        store1.flush();

        for (int i = 5; i < 10; i++) {
            store1.put("key" + i, ("value" + i).getBytes());
        }
        store1.close();

        KVStore store2 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        try {
            for (int i = 0; i < 10; i++) {
                assertArrayEquals(("value" + i).getBytes(),
                    store2.get("key" + i),
                    "key" + i + " should be recoverable after WAL replay");
            }
        } finally {
            store2.close();
        }
    }

    @Test
    void recoveryWithHashCacheEnabled() throws Exception {
        Path hashEnginePath = tempDir.resolve("hash-engine");

        KVStore store1 = new KVStore.Builder()
                .dataDir(tempDir)
                .enableHashCache(true)
                .build();
        store1.put("hashkey1", "hashvalue1".getBytes());
        store1.put("hashkey2", "hashvalue2".getBytes());
        store1.close();

        assertTrue(Files.exists(hashEnginePath.resolve("hash-engine.dat")),
                "HashEngine persistence file should exist after close");

        KVStore store2 = new KVStore.Builder()
                .dataDir(tempDir)
                .enableHashCache(true)
                .build();
        try {
            assertArrayEquals("hashvalue1".getBytes(), store2.get("hashkey1"));
            assertArrayEquals("hashvalue2".getBytes(), store2.get("hashkey2"));
        } finally {
            store2.close();
        }
    }

    @Test
    void emptyStoreRecovery() throws Exception {
        KVStore store1 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        store1.close();

        KVStore store2 = new KVStore.Builder()
                .dataDir(tempDir)
                .build();
        try {
            assertNull(store2.get("anykey"));
            assertFalse(store2.exists("anykey"));
            assertNotNull(store2.getWorkloadProfile());
        } finally {
            store2.close();
        }
    }
}