package com.polyglotdb.engine.scan;

import com.polyglotdb.KVStore;
import com.polyglotdb.cli.ServeCmd;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link EngineScanIterator}.
 *
 * <p>Drives the iterator against a real {@link KVStore} backed by a
 * {@code @TempDir}. Verifies range-scan and glob-scan behaviour against
 * the WAL-ordering guarantee of Phase-1.
 */
class EngineScanIteratorTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
    }

    @AfterEach
    void tearDown() {
        if (store != null) {
            try { store.close(); } catch (Exception ignored) {}
        }
    }

    @Test
    void rangeScan_lexInclusive() throws Exception {
        store.put("user:1", "alice".getBytes());
        store.put("user:2", "bob".getBytes());
        store.put("user:3", "carol".getBytes());
        store.put("other:1", "delta".getBytes());

        List<String> keys = new ArrayList<>();
        try (EngineScanIterator it = EngineScanIterator.overRange(store.getWal(), "user:1", "user:99", null)) {
            while (it.hasNext()) {
                keys.add(it.next().key);
            }
        }
        assertEquals(List.of("user:1", "user:2", "user:3"), keys);
    }

    @Test
    void patternQuery_globFilterAndExcludesTombstones() throws Exception {
        store.put("user:a", "1".getBytes());
        store.put("user:b", "2".getBytes());
        store.put("pow:c",   "3".getBytes());
        store.delete("user:b");

        List<String> liveKeys = new ArrayList<>();
        try (EngineScanIterator it = EngineScanIterator.overGlob(store.getWal(), "user:*", null)) {
            while (it.hasNext()) {
                liveKeys.add(it.next().key);
            }
        }
        // RangeScan-mode behaviour: tombstones are dropped, so 'user:b' is gone.
        assertEquals(List.of("user:a"), liveKeys);
    }

    @Test
    void patternQuery_liveKeysOnly_LikeRANGE() throws Exception {
        store.put("a", "1".getBytes());
        store.put("b", "2".getBytes());
        store.delete("b");
        store.put("c", "3".getBytes());

        List<String> keys = new ArrayList<>();
        try (EngineScanIterator it = EngineScanIterator.overRange(store.getWal(), null, null, null)) {
            while (it.hasNext()) {
                keys.add(it.next().key);
            }
        }
        assertEquals(List.of("a", "c"), keys);
    }
}
