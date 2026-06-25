package com.polyglotdb.engine;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class RocksDBEngineTest {
    
    private RocksDBEngine engine;
    
    @TempDir
    Path tempDir;
    
    @BeforeEach
    void setUp() {
        engine = new RocksDBEngine(tempDir.resolve("rocksdb"));
    }
    
    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
    }
    
    @Test
    void testPutAndGet() {
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        
        engine.put(key, value);
        byte[] retrieved = engine.get(key);
        
        assertNotNull(retrieved);
        assertArrayEquals(value, retrieved);
    }
    
    @Test
    void testGetNonExistentKey() {
        byte[] result = engine.get("non-existent");
        
        assertNull(result);
    }
    
    @Test
    void testDelete() {
        String key = "test-key";
        byte[] value = "test-value".getBytes();
        engine.put(key, value);
        
        engine.delete(key);
        byte[] retrieved = engine.get(key);
        
        assertNull(retrieved);
    }
    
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
    
    @Test
    void testEngineType() {
        assertEquals(EngineType.LSM_TREE, engine.getType());
    }
    
    @Test
    void testMetrics() {
        engine.put("key1", "value1".getBytes());
        engine.get("key1");
        engine.delete("key1");
        
        EngineMetrics metrics = engine.getMetrics();
        
        assertEquals(1, metrics.readCount());
        assertEquals(1, metrics.writeCount());
        assertEquals(1, metrics.deleteCount());
        assertTrue(metrics.avgReadLatencyMs() >= 0);
        assertTrue(metrics.avgWriteLatencyMs() >= 0);
    }
    
    @Test
    void testIsHealthy() {
        assertTrue(engine.isHealthy());
        
        engine.close();
        
        assertFalse(engine.isHealthy());
    }
    
    @Test
    void testOperationAfterClose() {
        engine.close();
        
        assertThrows(StorageException.class, () -> {
            engine.put("key", "value".getBytes());
        });
    }
    
    @Test
    void testMultipleKeys() {
        int keyCount = 100;
        
        for (int i = 0; i < keyCount; i++) {
            String key = "key-" + i;
            String value = "value-" + i;
            engine.put(key, value.getBytes());
        }
        
        for (int i = 0; i < keyCount; i++) {
            String key = "key-" + i;
            String expectedValue = "value-" + i;
            byte[] actualValue = engine.get(key);
            assertNotNull(actualValue);
            assertEquals(expectedValue, new String(actualValue));
        }
    }
}